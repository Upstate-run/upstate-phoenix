defmodule UpstatePhoenix.Settings do
  @moduledoc """
  Asks Upstate whether Error reporting is on for this environment, so an app needs no error
  switch of its own. Used while the app switch is unset (`:auto`, see
  `UpstatePhoenix.Config.errors_mode/0`). An app that forces errors on (`errors: true`) still
  asks, for the `performance` sampling level only: its error switch stays forced. An app that
  forces errors off never asks.

  `GET /ingest/v1/app-reports/settings` with the health token answers
  `{"errors": "off" | "counts" | "details", "check_after": 300}`, plus, for Signals
  environments, `"performance": "off" | "slowest" | "above_p95" | "all"`. `performance/0` is that answer; a missing or unreadable `performance` key is
  breakdown off and sampling off. The same answer may carry the `trace` block for request
  tracing (`UpstatePhoenix.Trace`); without it, or after a 401, 403 or 404, tracing is off, and
  a failed check keeps the last block. The keys in it stay in memory.

    * The answer starts as `off`. The first check runs shortly after boot in a supervised task,
      so boot and requests never wait for it; then it repeats every `check_after` seconds
      (plus or minus 10%).
    * Nothing is sent while the last answer is `off`, and nothing is captured or queued once
      Upstate has answered `off`.
    * Until the first answer the reporter holds a few errors in memory (`holding?/0`), for 30
      seconds after boot at most; `UpstatePhoenix.Reporter` sends or drops them when told.
    * A failed check (transport error, 5xx, 429, an unreadable answer) keeps the last answer
      and retries after 60 seconds, doubling up to `check_after`.
    * 401, 403 and 404 (an older Upstate without this endpoint, or a token it does not know yet)
      leave the answer `off` and ask again after 15 minutes.
    * A push answered 403 `reporting_disabled` turns the answer `off` until the next check
      (`turn_off/0`).

  The token is sent only as the bearer. Nothing from the answer is logged.
  """

  use GenServer

  alias UpstatePhoenix.Config

  @table :upstate_phoenix_settings
  @default_check_after 300
  @min_check_after 60
  @max_check_after 3_600
  @retry_base 60
  @rejected_wait 900
  @first_check_ms 2_000
  # The first check and its request timeout fit inside.
  @hold_ms 30_000
  @request_timeout 10_000
  @performance_off %{breakdown: false, sampling: :off}

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc "The last answer: `:off`, `:counts` or `:details`. `:off` when nothing was asked."
  def mode do
    case :ets.lookup(@table, :mode) do
      [{:mode, mode}] -> mode
      _ -> :off
    end
  rescue
    ArgumentError -> :off
  end

  @doc """
  Whether errors are held: Upstate has not answered yet and the wait after boot is not over.
  """
  def holding? do
    case :ets.lookup(@table, :known) do
      [{:known, false}] -> hold_remaining_ms() > 0
      _ -> false
    end
  rescue
    ArgumentError -> false
  end

  @doc false
  # Milliseconds left of the wait after boot, never below 0.
  def hold_remaining_ms do
    case :ets.lookup(@table, :hold_until) do
      [{:hold_until, at}] -> max(at - System.monotonic_time(:millisecond), 0)
      _ -> 0
    end
  rescue
    ArgumentError -> 0
  end

  @doc """
  The last performance answer: `%{breakdown: boolean, sampling: :off | :slowest | :above_p95 | :all}`.
  Everything off when nothing was asked, the answer is `off`, or performance is switched off
  in the app (`config :upstate_phoenix, performance: false` or `UPSTATE_PERFORMANCE=0`).
  """
  def performance do
    case :ets.lookup(@table, :performance) do
      [{:performance, %{} = answer}] -> answer
      _ -> @performance_off
    end
  rescue
    ArgumentError -> @performance_off
  end

  @doc """
  Whether the last answer asks for request numbers (`"requests": true`, sent for environments
  that nothing else measures). False with an Upstate that does not say.
  """
  def requests? do
    case :ets.lookup(@table, :requests) do
      [{:requests, asked?}] -> asked?
      _ -> false
    end
  rescue
    ArgumentError -> false
  end

  @doc false
  def requests_from(body) do
    with {:ok, %{"errors" => errors, "requests" => true}} when errors in ["counts", "details"] <-
           UpstatePhoenix.JSON.decode(body),
         true <- Config.requests_allowed?() do
      true
    else
      _ -> false
    end
  rescue
    _ -> false
  end

  @doc false
  # The `performance` part of an answer body (tests). Performance detail is collected only
  # while error reporting is on, because the batch is rejected otherwise.
  def performance_from(body) do
    with {:ok, %{"errors" => errors, "performance" => level}} when errors in ["counts", "details"] <-
           UpstatePhoenix.JSON.decode(body),
         true <- Config.performance_allowed?(),
         sampling when sampling in ["slowest", "above_p95", "all"] <- level do
      %{breakdown: true, sampling: String.to_existing_atom(sampling)}
    else
      _ -> @performance_off
    end
  rescue
    _ -> @performance_off
  end

  @doc false
  # The `trace` block of an answer, parsed, or `:off`. Tracing needs Error reporting on,
  # because the batch is rejected otherwise.
  def trace_from(body) do
    with {:ok, %{"errors" => errors} = map} when errors in ["counts", "details"] <-
           UpstatePhoenix.JSON.decode(body),
         true <- Config.trace_allowed?() do
      UpstatePhoenix.Trace.parse_settings(map)
    else
      _ -> :off
    end
  rescue
    _ -> :off
  end

  @doc "Whether the last answer allows capturing and sending."
  def active?, do: mode() in [:counts, :details]

  @doc "Turns the answer `off` until the next check (a push answered `reporting_disabled`)."
  def turn_off do
    # Trace state (keys, generation, held steps) changes only inside this process, so a
    # poll answer and this switch can never interleave.
    GenServer.call(__MODULE__, :turn_off)
  catch
    :exit, _ -> :ok
  end

  defp do_turn_off do
    bump_trace_generation()

    :ets.insert(@table, [
      {:mode, :off},
      {:performance, @performance_off},
      {:trace, :off},
      {:requests, false}
    ])

    UpstatePhoenix.Requests.reset()
    UpstatePhoenix.Performance.discard()
    UpstatePhoenix.Trace.Steps.clear()
    answered()
    :ok
  rescue
    ArgumentError -> :ok
  end

  # The first answer (the mode is published before this): the held errors are sent or dropped.
  defp answered do
    if :ets.lookup(@table, :known) != [{:known, true}] do
      :ets.insert(@table, {:known, true})
      GenServer.cast(UpstatePhoenix.Reporter, :answered)
    end
  end

  @doc false
  # Asks now (tests); returns after the answer is applied.
  def check_now(timeout \\ 15_000), do: GenServer.call(__MODULE__, :check_now, timeout)

  @doc false
  def state, do: GenServer.call(__MODULE__, :state)

  @doc false
  # What to do with an answer: `{:mode, mode, check_after}`, `:rejected` or `:failed`.
  def classify(200, body) do
    with {:ok, %{"errors" => value} = map} when value in ["off", "counts", "details"] <-
           UpstatePhoenix.JSON.decode(body) do
      {:mode, String.to_existing_atom(value), check_after(map["check_after"])}
    else
      _ -> :failed
    end
  rescue
    _ -> :failed
  end

  def classify(status, _body) when status in [401, 403, 404], do: :rejected
  def classify(_status, _body), do: :failed

  defp check_after(n) when is_integer(n),
    do: n |> max(@min_check_after) |> min(@max_check_after)

  defp check_after(_), do: @default_check_after

  @doc false
  # Plus or minus 10%.
  def jitter(seconds) do
    spread = max(div(seconds, 10), 1)
    seconds - spread + :rand.uniform(2 * spread + 1) - 1
  end

  ## Server

  @impl true
  def init(_opts) do
    :ets.new(@table, [:named_table, :public, :set, read_concurrency: true])
    hold_ms = Application.get_env(:upstate_phoenix, :settings_hold_ms, @hold_ms)

    :ets.insert(@table, [
      {:mode, :off},
      {:performance, @performance_off},
      {:trace, :off},
      {:requests, false},
      {:known, false},
      {:hold_until, System.monotonic_time(:millisecond) + hold_ms}
    ])

    {:ok,
     %{
       in_flight: nil,
       timer: nil,
       failures: 0,
       check_after: @default_check_after,
       waiter: nil,
       # When a node too young to name itself checks again. Fixed before the first request
       # and kept until a check starts with the node old enough.
       early_at: nil
     }, {:continue, :start}}
  end

  @impl true
  def handle_continue(:start, state) do
    if Config.errors_mode() != :off and not is_nil(Config.token()) do
      {:noreply, schedule(%{state | early_at: early_deadline()}, first_check_ms())}
    else
      {:noreply, state}
    end
  end

  @impl true
  def handle_call(:turn_off, _from, state), do: {:reply, do_turn_off(), state}

  def handle_call(:state, _from, state),
    do: {:reply, Map.take(state, [:failures, :check_after]) |> Map.put(:mode, mode()), state}

  def handle_call(:check_now, from, %{in_flight: nil} = state) do
    {:noreply, start_check(%{cancel(state) | waiter: from})}
  end

  def handle_call(:check_now, from, state), do: {:noreply, %{state | waiter: from}}

  @impl true
  def handle_info(:check, state), do: {:noreply, start_check(%{state | timer: nil})}

  def handle_info({ref, result}, %{in_flight: %{ref: ref}} = state) do
    Process.demonitor(ref, [:flush])
    {:noreply, finish(state, result)}
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{in_flight: %{ref: ref}} = state),
    do: {:noreply, finish(state, {:error, :crashed})}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, %{in_flight: %{pid: pid}}) when is_pid(pid) do
    Task.Supervisor.terminate_child(UpstatePhoenix.TaskSupervisor, pid)
    :ok
  catch
    _, _ -> :ok
  end

  def terminate(_reason, _state), do: :ok

  defp first_check_ms,
    do: Application.get_env(:upstate_phoenix, :settings_first_check_ms, @first_check_ms)

  defp schedule(state, ms), do: %{state | timer: Process.send_after(self(), :check, ms)}

  defp cancel(%{timer: nil} = state), do: state

  defp cancel(%{timer: timer} = state) do
    Process.cancel_timer(timer)
    %{state | timer: nil}
  end

  # Settings are read here, in the server, when the request starts; the task only transmits.
  defp start_check(state) do
    cond do
      Config.errors_mode() == :off or is_nil(Config.token()) ->
        # Switched off or token gone since boot: nothing is asked, and nothing is allowed.
        do_turn_off()
        reply(state)

      true ->
        request = %{
          url: Config.settings_url() <> process_query(),
          headers: [
            {~c"authorization", String.to_charlist("Bearer " <> Config.token())},
            {~c"accept", ~c"application/json"},
            {~c"user-agent", String.to_charlist("upstate-phoenix/" <> UpstatePhoenix.version())}
            | UpstatePhoenix.Running.headers()
          ],
          transport: transport()
        }

        # A node old enough to be named by this check needs no early one.
        state =
          if UpstatePhoenix.Running.early_check_ms() == 0,
            do: %{state | early_at: nil},
            else: state

        task =
          Task.Supervisor.async_nolink(UpstatePhoenix.TaskSupervisor, fn -> transmit(request) end)

        %{state | in_flight: %{ref: task.ref, pid: task.pid}}
    end
  rescue
    _ -> finish(%{state | in_flight: nil}, {:error, :start})
  end

  defp process_query do
    case UpstatePhoenix.Running.process() do
      nil -> ""
      role -> "?" <> URI.encode_query(process: role)
    end
  end

  defp reply(%{waiter: nil} = state), do: state

  defp reply(%{waiter: waiter} = state) do
    GenServer.reply(waiter, :ok)
    %{state | waiter: nil}
  end

  defp transport do
    case Application.get_env(:upstate_phoenix, :settings_transport) do
      fun when is_function(fun, 2) -> fun
      _ -> &http_get/2
    end
  end

  defp transmit(%{url: url, headers: headers, transport: transport}) do
    transport.(url, headers)
  rescue
    error -> {:error, error.__struct__}
  catch
    kind, _ -> {:error, kind}
  end

  defp http_get(url, headers) do
    _ = Application.ensure_all_started(:inets)
    _ = Application.ensure_all_started(:ssl)

    http_opts =
      [timeout: @request_timeout, connect_timeout: 5_000, autoredirect: false] ++
        UpstatePhoenix.Reporter.ssl_opts(url)

    case :httpc.request(:get, {String.to_charlist(url), headers}, http_opts, body_format: :binary) do
      {:ok, {{_, status, _}, _headers, body}} -> {:ok, status, body}
      {:error, reason} -> {:error, reason}
    end
  end

  defp finish(state, result) do
    state = %{state | in_flight: nil}

    outcome =
      case result do
        {:ok, status, body} -> classify(status, body)
        _ -> :failed
      end

    previous_performance = performance()

    performance =
      case {outcome, result} do
        {{:mode, _, _}, {:ok, _status, body}} -> performance_from(body)
        {:rejected, _} -> @performance_off
        _ -> performance()
      end

    trace =
      case {outcome, result} do
        {{:mode, _, _}, {:ok, _status, body}} -> trace_from(body)
        {:rejected, _} -> :off
        _ -> current_trace()
      end

    requests? =
      case {outcome, result} do
        {{:mode, _, _}, {:ok, _status, body}} -> requests_from(body)
        {:rejected, _} -> false
        _ -> requests?()
      end

    :ets.insert(@table, {:requests, requests?})
    if not requests?, do: UpstatePhoenix.Requests.reset()

    if trace == :off and current_trace() != :off, do: bump_trace_generation()
    :ets.insert(@table, {:trace, trace})
    if trace == :off, do: UpstatePhoenix.Trace.Steps.clear()

    # The off answer is published before the detail is discarded, so nothing that starts
    # during the discard can still see performance on.
    :ets.insert(@table, {:performance, performance})

    if performance.breakdown == false and previous_performance.breakdown,
      do: UpstatePhoenix.Performance.discard()

    # A forced-on app keeps its switch; the answer only decides the performance level.
    auto? = Config.errors_mode() == :auto

    state =
      case outcome do
        {:mode, mode, check_after} ->
          if auto?, do: :ets.insert(@table, {:mode, mode})
          wait = next_check(state.early_at, ms(check_after))
          schedule(%{state | failures: 0, check_after: check_after}, wait)

        :rejected ->
          if auto?, do: :ets.insert(@table, {:mode, :off})
          schedule(%{state | failures: 0}, ms(@rejected_wait))

        :failed ->
          failures = state.failures + 1
          wait = min(@retry_base * Integer.pow(2, min(failures - 1, 10)), state.check_after)
          schedule(%{state | failures: failures}, ms(wait))
      end

    if auto? and outcome != :failed, do: answered()

    reply(state)
  end

  defp early_deadline do
    case UpstatePhoenix.Running.early_check_ms() do
      0 -> nil
      wait -> System.monotonic_time(:millisecond) + wait
    end
  end

  # `wait`, cut short where the early check comes first.
  defp next_check(nil, wait), do: wait

  defp next_check(early_at, wait),
    do: min(wait, max(early_at - System.monotonic_time(:millisecond), 0))

  # Everything collected before tracing went off is stale from now on.
  defp bump_trace_generation, do: :ets.update_counter(@table, :trace_gen, 1, {:trace_gen, 0})

  defp current_trace do
    case :ets.lookup(@table, :trace) do
      [{:trace, trace}] -> trace
      _ -> :off
    end
  end

  defp ms(seconds), do: jitter(seconds) * 1_000
end
