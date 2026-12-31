defmodule UpstatePhoenix.Reporter do
  @moduledoc """
  Batches scrubbed error items (and, on worker-only nodes, closed minutes of `job_runs`) and
  pushes them to Upstate's `POST /ingest/v1/app-reports`. Idle unless error reporting is on
  (`UpstatePhoenix.Config.errors_enabled?/0`): forced on, or auto with Upstate's Error
  reporting setting on (`UpstatePhoenix.Settings`). While it is off nothing is queued, and
  what was queued is discarded.

  Just after boot, before Upstate has answered, at most 20 errors (64 KB) are held apart from
  the queue. They join it when the answer is on, and are dropped when it is off or there is
  none within the wait (`UpstatePhoenix.Settings.holding?/0`). The first ones are kept.

  ## Never in the way

    * `report/1` is a non-blocking cast and refused when this process is backed up.
    * Identical errors (same kind, class, scrubbed message and top in-app frames) still waiting
      to be sent are folded into one item with `count`, so a repeat costs no queue slot.
    * Past 200 items per minute per VM a repeat of an error already waiting is still counted
      (its `count` grows); only a new error over the cap is counted in `dropped.errors`.
    * The unsent queue holds at most 500 items; the oldest are dropped and counted.
    * Errors of different job runs keep their `run_id`, so they are folded only when they are the
      same run; over the per-minute cap they are folded without it.
    * Job outcomes (`job_outcomes`: a failed run that later `recovered` or `gave_up`) queue apart,
      at most 500, 100 per request, the oldest dropped and counted in `dropped.job_outcomes`.
      They go out once the errors queued before them have.
    * The HTTP request runs in a `Task` under `UpstatePhoenix.TaskSupervisor`, one at a time,
      with a 10 second timeout, so a slow Upstate never stalls the app.
    * Nothing raises into the host. Failures are logged without payloads or the token.

  ## Batching and the wire

  A batch is sent every 10 seconds or as soon as 50 items are queued, as gzip JSON
  (schema 1, the app-health contract), at most 100 errors and 256 KiB per request.
  The bearer is the health token.

  ## Responses

    * 202: done. 400, 415 and 422 `invalid_report`: the batch is dropped, not retried.
    * 401 and 422 `unsupported_schema`: stop until the VM restarts.
    * 403 `reporting_disabled`: drop the batch and pause 10 minutes (in auto, also stop
      capturing until the next settings check).
    * 413: split the batch in two and send each half once.
    * 429: wait `Retry-After`, doubling on consecutive failures up to 10 minutes.
    * 503 and transport errors: retry the same batch after `Retry-After` (10 s) with backoff.

  Steps of traced requests (`UpstatePhoenix.Trace`) ride in the same batches as an optional
  `trace` section, at most 500 steps and 128 KiB, only while Upstate has tracing on.

  Every batch carries a `batch_id` (a UUID). A retry resends the same body with the same id,
  so a request whose 202 was lost is not counted twice; a half made by a 413 gets its own new
  id, and a half that is retried keeps it.

  ## Worker-only nodes

  A node that has served no Phoenix action (or has `config :upstate_phoenix, role: "job"`)
  also sends each closed minute of `job_runs` once, so a separate worker container reaches
  the revision verdict. A polled web container's own `job_runs` win on the server.
  """

  use GenServer
  require Logger

  alias UpstatePhoenix.{Actions, Config, JobRuns}

  @table :upstate_phoenix_reporter
  @flush_every :timer.seconds(10)
  @flush_at 50
  @max_queue 500
  @max_batch 100
  @max_per_minute 200
  @max_wire_bytes 256 * 1024 - 4096
  @max_backoff_s 600
  @disabled_pause_s 600
  @max_mailbox 1_000
  @max_held 20
  @max_held_bytes 64 * 1024
  @no_held %{
    items: [],
    bytes: 0,
    dropped: 0,
    outcomes: :queue.new(),
    outcome_count: 0,
    outcomes_dropped: 0
  }
  @request_timeout 10_000

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc "Queues one error item (a wire map). Never blocks, never raises."
  def report(item) when is_map(item) do
    case admit?() do
      :ok -> GenServer.cast(__MODULE__, {:report, item})
      :over_cap -> GenServer.cast(__MODULE__, {:report_over_cap, item})
      :refused -> :ok
    end

    :ok
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  @doc "Queues what became of a failed job run (a wire map). Never blocks, never raises."
  def job_outcome(item) when is_map(item) do
    with pid when is_pid(pid) <- Process.whereis(__MODULE__),
         {:message_queue_len, backlog} when backlog < @max_mailbox <-
           Process.info(pid, :message_queue_len) do
      GenServer.cast(pid, {:job_outcome, item})
    end

    :ok
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  @doc false
  # Sends what is queued now and waits for the attempt (tests, Verify).
  def flush(timeout \\ 15_000), do: GenServer.call(__MODULE__, :flush, timeout)

  @doc false
  def state, do: GenServer.call(__MODULE__, :state)

  # Per-minute cap and mailbox guard, checked in the caller so an error storm costs the app
  # one ETS increment. Over the cap the item is still handed over (`:over_cap`) so a repeat of
  # an error that is already waiting can be counted; the reporter drops it otherwise.
  defp admit? do
    with true <- Config.errors_capturable?(),
         pid when is_pid(pid) <- Process.whereis(__MODULE__),
         true <- :ets.whereis(@table) != :undefined do
      minute = div(System.os_time(:second), 60)
      count = :ets.update_counter(@table, {:rate, minute}, 1, {{:rate, minute}, 0})
      # The first item of a minute retires the previous minute's counter.
      if count == 1, do: :ets.delete(@table, {:rate, minute - 1})
      {:message_queue_len, backlog} = Process.info(pid, :message_queue_len)

      cond do
        backlog >= @max_mailbox ->
          :ets.update_counter(@table, :dropped, 1, {:dropped, 0})
          :refused

        count <= @max_per_minute ->
          :ok

        true ->
          :over_cap
      end
    else
      _ -> :refused
    end
  end

  ## Backoff (pure)

  @doc false
  # The seconds to wait after a failure: Retry-After (or the default) doubled for each
  # consecutive failure beyond the first, never more than ten minutes.
  def backoff(base_s, failures) when is_integer(base_s) and is_integer(failures) do
    min(base_s * Integer.pow(2, max(failures - 1, 0)), @max_backoff_s)
  end

  @doc false
  # What to do with the batch after a response: :done, :drop, :stop, {:pause, s}, :split,
  # or {:retry, base_seconds}.
  def classify(202, _code, _retry_after), do: :done
  def classify(400, _code, _retry_after), do: :drop
  def classify(401, _code, _retry_after), do: :stop
  def classify(403, _code, _retry_after), do: {:pause, @disabled_pause_s}
  def classify(413, _code, _retry_after), do: :split
  def classify(415, _code, _retry_after), do: :drop
  def classify(422, "unsupported_schema", _retry_after), do: :stop
  def classify(422, _code, _retry_after), do: :drop
  def classify(429, _code, retry_after), do: {:retry, retry_after || 60}
  def classify(503, _code, retry_after), do: {:retry, retry_after || 10}
  def classify(status, _code, _retry_after) when status in 200..299, do: :done
  def classify(status, _code, _retry_after) when status in 400..499, do: :drop
  def classify(_status, _code, retry_after), do: {:retry, retry_after || 10}

  ## Server

  @impl true
  def init(_opts) do
    Process.flag(:trap_exit, true)
    Config.protect_follow_param()
    :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])

    state = %{
      queue: :queue.new(),
      size: 0,
      keys: %{},
      run_bases: %{},
      appended: 0,
      outcomes: :queue.new(),
      outcome_count: 0,
      outcomes_dropped: 0,
      dropped: 0,
      in_flight: nil,
      failures: 0,
      not_before: nil,
      stopped: false,
      last_job_minute: nil,
      last_perf_minute: nil,
      pending: nil,
      timer: nil,
      held: @no_held
    }

    {:ok, state, {:continue, :start}}
  end

  @impl true
  def handle_continue(:start, state) do
    # Forced on or auto: the handlers attach and each one checks `errors_enabled?/0` per event,
    # so nothing is captured while Upstate has error reporting off.
    if Config.errors_possible?() do
      UpstatePhoenix.Errors.attach()
      {:noreply, schedule(state)}
    else
      {:noreply, state}
    end
  end

  @impl true
  def handle_cast({:report, item}, %{stopped: true} = state) do
    _ = item
    {:noreply, state}
  end

  def handle_cast({:report_over_cap, item}, %{stopped: true} = state) do
    _ = item
    {:noreply, state}
  end

  def handle_cast({:report, item}, state) do
    cond do
      Config.errors_enabled?() ->
        state = enqueue(state, item)
        if state.size >= @flush_at, do: {:noreply, start_flush(state)}, else: {:noreply, state}

      UpstatePhoenix.Settings.holding?() ->
        {:noreply, hold_early(state, item)}

      true ->
        {:noreply, state}
    end
  end

  def handle_cast({:job_outcome, _item}, %{stopped: true} = state), do: {:noreply, state}

  def handle_cast({:job_outcome, item}, state) do
    cond do
      # With how many errors had been queued: it goes once those have left the queue.
      Config.errors_enabled?() -> {:noreply, queue_outcome(state, {state.appended, item})}
      UpstatePhoenix.Settings.holding?() -> {:noreply, hold_outcome(state, item)}
      true -> {:noreply, state}
    end
  end

  # Upstate answered for the first time: what was held is sent, or dropped if the answer is off
  # or came after the wait.
  def handle_cast(:answered, %{held: held} = state) do
    state = %{state | held: @no_held}

    if Config.errors_enabled?() and UpstatePhoenix.Settings.hold_remaining_ms() > 0 do
      state = %{state | dropped: state.dropped + held.dropped}

      state =
        held.items
        |> Enum.reverse()
        |> Enum.reduce(state, fn {_key, item}, state -> enqueue(state, item) end)

      held.outcomes
      |> :queue.to_list()
      |> Enum.reduce(state, &queue_outcome(&2, {&2.appended, &1}))
      |> Map.update!(:outcomes_dropped, &(&1 + held.outcomes_dropped))
      |> start_flush()
      |> then(&{:noreply, &1})
    else
      {:noreply, state}
    end
  end

  # Over the per-minute cap: count a repeat of an error that is already waiting, drop the rest.
  def handle_cast({:report_over_cap, item}, state) do
    if not Config.errors_enabled?() and UpstatePhoenix.Settings.holding?(),
      do: {:noreply, hold_over_cap(state, item)},
      else: {:noreply, over_cap(state, item)}
  end

  # Before the first answer an outcome waits with the held errors and goes, or not, with them.
  defp hold_outcome(%{held: held} = state, item) do
    if held.items == [] and held.outcome_count == 0, do: expire_later()
    %{state | held: queue_outcome(held, item)}
  end

  # `state` is the reporter's state, or what it holds before the first answer.
  defp queue_outcome(state, item) do
    outcomes = :queue.in(item, state.outcomes)

    if state.outcome_count >= @max_queue do
      %{state | outcomes: :queue.drop(outcomes), outcomes_dropped: state.outcomes_dropped + 1}
    else
      %{state | outcomes: outcomes, outcome_count: state.outcome_count + 1}
    end
  end

  # Over the cap a job error gives up its run, so that it can be counted with its likes.
  defp over_cap(state, item) do
    item = without_run(item)
    key = coalesce_key(item)

    case state.keys do
      %{^key => extra} ->
        %{state | keys: Map.put(state.keys, key, extra + item_count(item))}

      _ ->
        # A repeat of an error held in a failed batch is queued (the held body must not change),
        # so its occurrences are not lost; anything else over the cap is dropped.
        if queued_run?(state, key) or held?(state.pending, key) or
             held?(state.in_flight, key),
           do: enqueue(state, item),
           else: %{state | dropped: state.dropped + 1}
    end
  end

  # Errors that have left the queue. It is first in, first out, so the nth one queued is still
  # in it while n is above this.
  defp errors_gone(state, size), do: state.appended - size

  # Whether an error of a run that is `key` but for its run is still queued.
  defp queued_run?(state, key),
    do: Map.get(state.run_bases, key, 0) > errors_gone(state, state.size)

  # Per run-less key, the last queued error of a run. Entries for errors gone from the queue are
  # cleared out once there are more than the queue holds.
  defp note_run_base(state, key, size) do
    run_bases = Map.put(state.run_bases, key, state.appended)

    if map_size(run_bases) > @max_queue do
      gone = errors_gone(state, size)
      %{state | run_bases: :maps.filter(fn _, last -> last > gone end, run_bases)}
    else
      %{state | run_bases: run_bases}
    end
  end

  defp held?(nil, _key), do: false

  defp held?(%{batch: batch, rest: rest}, key) do
    Enum.any?([batch | rest], fn part ->
      Enum.any?(part.errors, &(coalesce_key(without_run(&1)) == key))
    end)
  end

  defp without_run(%{"context" => %{"run_id" => _} = context} = item),
    do: %{item | "context" => Map.drop(context, ~w(run_id attempt max_attempts retry_in))}

  defp without_run(item), do: item

  @impl true
  def handle_call(:state, _from, state) do
    view = Map.take(state, [:size, :dropped, :failures, :stopped, :not_before])

    {:reply,
     view
     |> Map.put(:queued, view.size)
     |> Map.put(:size, view.size + pending_size(state.pending)), state}
  end

  def handle_call(:flush, from, state) do
    state = %{state | not_before: nil}
    state = start_flush(state)

    case state.in_flight do
      nil -> {:reply, :ok, state}
      flight -> {:noreply, %{state | in_flight: %{flight | waiter: from}}}
    end
  end

  @impl true
  def handle_info(:expire_held, state), do: {:noreply, %{state | held: @no_held}}

  def handle_info(:tick, state) do
    state = %{state | timer: nil}
    # Off in Upstate (or the switch turned off): nothing stays queued. What is held for the
    # first answer is apart from the queue and stays.
    state = if Config.errors_enabled?(), do: start_flush(state), else: discard_all(state)
    {:noreply, schedule(state)}
  end

  def handle_info({ref, result}, %{in_flight: %{ref: ref} = flight} = state) do
    Process.demonitor(ref, [:flush])
    {:noreply, finish(state, flight, result)}
  end

  def handle_info(
        {:DOWN, ref, :process, _pid, _reason},
        %{in_flight: %{ref: ref} = flight} = state
      ) do
    {:noreply, finish(state, flight, {:error, :crashed})}
  end

  def handle_info(_message, state), do: {:noreply, state}

  # An in-flight request does not outlive its reporter.
  @impl true
  def terminate(_reason, %{in_flight: %{pid: pid}}) when is_pid(pid) do
    Task.Supervisor.terminate_child(UpstatePhoenix.TaskSupervisor, pid)
    :ok
  catch
    _, _ -> :ok
  end

  def terminate(_reason, _state), do: :ok

  defp discard_all(%{in_flight: nil} = state) do
    _ = drained_drops()
    UpstatePhoenix.Trace.Steps.clear()
    UpstatePhoenix.Requests.reset()

    %{
      state
      | queue: :queue.new(),
        size: 0,
        keys: %{},
        run_bases: %{},
        outcomes: :queue.new(),
        outcome_count: 0,
        outcomes_dropped: 0,
        dropped: 0,
        pending: nil,
        failures: 0,
        not_before: nil
    }
  end

  defp discard_all(state), do: state

  defp schedule(%{stopped: true} = state), do: state

  defp schedule(state) do
    %{state | timer: Process.send_after(self(), :tick, @flush_every)}
  end

  # A repeat of a held error is counted; past either limit a new one is dropped and counted.
  defp hold_early(%{held: held} = state, item) do
    key = coalesce_key(item)

    case List.keyfind(held.items, key, 0) do
      {^key, first} ->
        counted = put_count(first, item_count(first) + item_count(item))
        put_in(state.held.items, List.keyreplace(held.items, key, 0, {key, counted}))

      nil ->
        # With no slot left, another run of a held error is counted with it, without its run.
        case length(held.items) >= @max_held && fold_held(held.items, item) do
          items when is_list(items) -> put_in(state.held.items, items)
          _ -> %{state | held: hold_new(held, key, item)}
        end
    end
  rescue
    _ -> state
  end

  # The minute limit holds before the answer too: only a repeat of a held error is counted.
  defp hold_over_cap(%{held: held} = state, item) do
    case fold_held(held.items, item) do
      nil -> put_in(state.held.dropped, held.dropped + item_count(item))
      items -> put_in(state.held.items, items)
    end
  end

  # The held items with `item` counted on the one that is the same but for its run, which then
  # has none, or nil. A count already kept without a run is the one to add to.
  defp fold_held(items, item) do
    base = coalesce_key(without_run(item))

    index =
      Enum.find_index(items, fn {key, _} -> key == base end) ||
        Enum.find_index(items, fn {_, first} -> coalesce_key(without_run(first)) == base end)

    if index do
      List.update_at(items, index, fn {_, first} ->
        {base, put_count(without_run(first), item_count(first) + item_count(item))}
      end)
    end
  end

  defp hold_new(held, key, item) do
    bytes = held.bytes + byte_size(UpstatePhoenix.JSON.encode!(item))

    if length(held.items) < @max_held and bytes <= @max_held_bytes do
      if held.items == [] and held.outcome_count == 0, do: expire_later()
      %{held | items: [{key, item} | held.items], bytes: bytes}
    else
      %{held | dropped: held.dropped + 1}
    end
  end

  defp expire_later,
    do: Process.send_after(self(), :expire_held, UpstatePhoenix.Settings.hold_remaining_ms())

  # An error identical to one still waiting only adds to that item's count.
  defp enqueue(state, item) do
    key = coalesce_key(item)

    case state.keys do
      %{^key => extra} ->
        %{state | keys: Map.put(state.keys, key, extra + item_count(item))}

      _ ->
        queue = :queue.in(item, state.queue)
        size = state.size + 1
        state = %{state | keys: Map.put(state.keys, key, 0), appended: state.appended + 1}

        state =
          case without_run(item) do
            ^item -> state
            bare -> note_run_base(state, coalesce_key(bare), min(size, @max_queue))
          end

        if size > @max_queue do
          {{:value, old}, queue} = :queue.out(queue)
          {extra, keys} = Map.pop(state.keys, coalesce_key(old), 0)

          %{
            state
            | queue: queue,
              size: @max_queue,
              keys: keys,
              dropped: state.dropped + item_count(old) + extra
          }
        else
          %{state | queue: queue, size: size}
        end
    end
  end

  @max_count 1_000_000
  @key_frames 3

  @doc false
  # Identical means the same kind, class, scrubbed message, action or worker, hour and top
  # in-app frames.
  def coalesce_key(item) do
    # The top in-app frames, else the top frames, as the server's fingerprint does.
    all = item |> Map.get("frames", []) |> List.wrap() |> Enum.filter(&is_map/1)

    frames =
      case Enum.filter(all, &(&1["in_app"] == true)) do
        [] -> all
        in_app -> in_app
      end
      |> Enum.take(@key_frames)
      |> Enum.map(&{&1["path"], &1["fn"], &1["line"]})

    context = if is_map(item["context"]), do: item["context"], else: %{}

    {item["kind"], item["class"], item["message"], hour(item["at"]), context["controller_action"],
     context["worker"], frames, context["run_id"], context["attempt"]}
  end

  # The server books a count at the item's hour, so repeats from another hour are another item.
  defp hour(at) when is_binary(at), do: binary_part(at, 0, min(byte_size(at), 13))
  defp hour(_), do: nil

  defp item_count(%{"count" => n}) when is_integer(n) and n >= 1, do: min(n, @max_count)
  defp item_count(_item), do: 1

  # Applies the counts folded in since an item was queued.
  defp apply_counts(items, keys) do
    Enum.map_reduce(items, keys, fn item, keys ->
      key = coalesce_key(item)
      {extra, keys} = Map.pop(keys, key, 0)
      {put_count(item, item_count(item) + extra), keys}
    end)
  end

  defp put_count(item, n) do
    case min(n, @max_count) do
      total when total > 1 -> Map.put(item, "count", total)
      _ -> Map.delete(item, "count")
    end
  end

  ## Flushing

  defp start_flush(%{in_flight: flight} = state) when not is_nil(flight), do: state
  defp start_flush(%{stopped: true} = state), do: state

  defp start_flush(state) do
    now = System.monotonic_time(:second)

    cond do
      not Config.errors_enabled?() -> state
      state.not_before != nil and now < state.not_before -> state
      # A failed batch is resent exactly as it was, with the same batch id, so a lost 202
      # cannot make the server count it twice. Nothing newer is sent until it is delivered.
      state.pending != nil -> resend(state)
      true -> build_and_send(state)
    end
  end

  defp resend(%{pending: %{batch: batch, rest: rest}} = state) do
    batch = batch |> without_stale_trace() |> without_stale_requests()

    case without_stale_performance(batch) do
      %{
        errors: [],
        job_runs: [],
        outcomes: [],
        dropped: 0,
        performance: nil,
        trace: [],
        requests: nil
      } ->
        %{state | pending: nil}

      # Nothing but expired performance detail was waiting: there is nothing left to send.
      {:empty, minute} ->
        %{state | pending: nil, last_perf_minute: minute || state.last_perf_minute}

      batch ->
        %{state | pending: nil, in_flight: start_task(batch, rest)}
    end
  rescue
    error ->
      Logger.debug("upstate_phoenix: could not resend a report (#{inspect(error.__struct__)})")
      state
  end

  # Performance was switched off (even if on again since) while this batch waited for a retry:
  # its detail is dropped and the rest goes out under the same batch id: the server counts a
  # batch once per id, so a first attempt whose 202 was lost (and stored) is a duplicate and a
  # first attempt that never arrived is stored without the detail, either way once. The
  # performance cursor still moves past the dropped minutes when the batch is delivered, because
  # the first attempt may have stored them and what is left of them after a discard is partial.
  defp without_stale_performance(%{performance: nil} = batch), do: batch

  defp without_stale_performance(batch) do
    if Map.get(batch, :perf_epoch) == UpstatePhoenix.Performance.epoch() and
         UpstatePhoenix.Performance.capturing?() do
      batch
    else
      minute = Map.get(batch, :perf_minute)
      batch = %{batch | performance: nil} |> Map.put(:perf_epoch, nil)

      if batch.errors == [] and batch.job_runs == [] and batch.outcomes == [] and
           batch.dropped == 0 and
           Map.get(batch, :trace, []) == [] and is_nil(Map.get(batch, :requests)),
         do: {:empty, minute},
         else: batch
    end
  end

  # Tracing went off while the batch waited for a retry: its steps are not sent.
  defp without_stale_trace(%{trace: [_ | _]} = batch) do
    if UpstatePhoenix.Trace.allowed?() and
         Map.get(batch, :trace_gen) == UpstatePhoenix.Trace.generation(),
       do: batch,
       else: %{batch | trace: []}
  end

  defp without_stale_trace(batch), do: batch

  # Upstate stopped asking while the batch waited to go out (even if it asks again since):
  # its numbers are not sent.
  defp without_stale_requests(%{requests: nil} = batch), do: batch

  defp without_stale_requests(batch) do
    cond do
      Map.get(batch, :requests_gen) != UpstatePhoenix.Requests.generation() ->
        %{batch | requests: nil, request_minute: nil}

      UpstatePhoenix.Requests.enabled?() ->
        batch

      true ->
        UpstatePhoenix.Requests.settle(batch.request_minute)
        %{batch | requests: nil}
    end
  end

  defp pending_size(nil), do: 0

  defp pending_size(%{batch: batch, rest: rest}),
    do: length(batch.errors) + Enum.sum(Enum.map(rest, &length(&1.errors)))

  defp new_batch_id do
    <<a::32, b::16, c::16, d::16, e::48>> = :crypto.strong_rand_bytes(16)
    c = Bitwise.bor(Bitwise.band(c, 0x0FFF), 0x4000)
    d = Bitwise.bor(Bitwise.band(d, 0x3FFF), 0x8000)

    [a, b, c, d, e]
    |> Enum.zip([8, 4, 4, 4, 12])
    |> Enum.map_join("-", fn {n, w} ->
      n |> Integer.to_string(16) |> String.pad_leading(w, "0")
    end)
    |> String.downcase()
  end

  # Numbers sent and never answered for before this process started go out again, alone and
  # under the same batch id, so the server counts them once.
  defp build_and_send(state) do
    case UpstatePhoenix.Requests.claimed() do
      nil -> build_new(state)
      claim -> replay_requests(state, claim)
    end
  end

  defp replay_requests(state, {id, section, minute, generation}) do
    if UpstatePhoenix.Requests.enabled?() do
      batch = %{
        id: id,
        errors: [],
        job_runs: [],
        outcomes: [],
        outcomes_dropped: 0,
        dropped: 0,
        last_minute: nil,
        performance: nil,
        perf_minute: nil,
        perf_epoch: nil,
        trace: [],
        trace_gen: nil,
        requests: section,
        request_minute: minute,
        requests_gen: generation
      }

      launch_part(state, [batch])
    else
      UpstatePhoenix.Requests.settle(minute, generation)
      build_new(state)
    end
  end

  defp build_new(state) do
    {items, queue, size} = take(state.queue, state.size, @max_batch)
    {items, keys} = apply_counts(items, state.keys)
    {outcomes, outcomes_left, outcome_count} = take_outcomes(state, size)

    {job_runs, last_minute} = job_runs(state.last_job_minute)
    # The epoch is read before the section, so a discard during it leaves the batch stale.
    perf_epoch = UpstatePhoenix.Performance.epoch()
    {performance, perf_minute} = UpstatePhoenix.Performance.section(state.last_perf_minute)
    dropped = state.dropped + drained_drops()
    requests_gen = UpstatePhoenix.Requests.generation()
    {requests, request_minute} = UpstatePhoenix.Requests.section()
    trace_gen = UpstatePhoenix.Trace.generation()
    steps = if UpstatePhoenix.Trace.allowed?(), do: UpstatePhoenix.Trace.Steps.take(), else: []
    # Tracing went off while the steps were taken: they belong to the discarded session.
    steps = if UpstatePhoenix.Trace.generation() == trace_gen, do: steps, else: []

    if items == [] and job_runs == [] and outcomes == [] and dropped == 0 and
         is_nil(performance) and steps == [] and is_nil(requests) do
      state
    else
      batch = %{
        errors: items,
        job_runs: job_runs,
        outcomes: outcomes,
        outcomes_dropped: state.outcomes_dropped,
        dropped: dropped,
        last_minute: last_minute,
        performance: performance,
        perf_minute: perf_minute,
        perf_epoch: perf_epoch,
        trace: steps,
        trace_gen: trace_gen,
        requests: requests,
        request_minute: request_minute,
        requests_gen: requests_gen
      }

      state = %{
        state
        | queue: queue,
          size: size,
          keys: keys,
          run_bases: if(size == 0, do: %{}, else: state.run_bases),
          outcomes: outcomes_left,
          outcome_count: outcome_count,
          outcomes_dropped: 0,
          dropped: 0
      }

      launch(state, batch)
    end
  end

  defp launch(state, batch) do
    parts = batch |> split_to_fit() |> Enum.map(&Map.put(&1, :id, new_batch_id()))

    case parts do
      [first | rest] ->
        %{state | in_flight: start_task(first, rest)}
    end
  rescue
    error ->
      Logger.debug("upstate_phoenix: could not start a report (#{inspect(error.__struct__)})")
      state
  end

  # An outcome goes once the errors queued before it have, so none is sent ahead of its own.
  # `size` is what is left of the error queue.
  defp take_outcomes(state, size) do
    gone = errors_gone(state, size)

    ready =
      state.outcomes
      |> :queue.to_list()
      |> Enum.take(@max_batch)
      |> Enum.take_while(fn {after_errors, _} -> after_errors <= gone end)

    {_, rest} = :queue.split(length(ready), state.outcomes)
    {Enum.map(ready, &elem(&1, 1)), rest, state.outcome_count - length(ready)}
  end

  defp take(queue, size, count) do
    {taken, rest} = :queue.split(min(count, size), queue)
    {:queue.to_list(taken), rest, size - :queue.len(taken)}
  end

  defp drained_drops do
    case :ets.take(@table, :dropped) do
      [{:dropped, n}] -> n
      _ -> 0
    end
  end

  # Worker-only nodes send each closed minute of job runs once.
  defp job_runs(last_sent) do
    if send_job_runs?() do
      all = JobRuns.snapshot()

      fresh =
        Enum.filter(all, fn %{"minute" => minute} -> last_sent == nil or minute > last_sent end)

      case fresh do
        [] -> {[], last_sent}
        _ -> {fresh, fresh |> List.last() |> Map.fetch!("minute")}
      end
    else
      {[], last_sent}
    end
  rescue
    _ -> {[], last_sent}
  end

  @doc false
  def send_job_runs? do
    case role() do
      "web" -> false
      "job" -> true
      _ -> Actions.snapshot() == []
    end
  end

  @doc false
  # What this process is, the same on every check and report: the configured role, else "web"
  # once it has served a request, else nothing. The payload's `role` may be inferred; this not.
  def declared_role, do: role() || if(Actions.served?(), do: "web")

  @doc false
  def role do
    case Application.get_env(:upstate_phoenix, :role) || System.get_env("UPSTATE_ROLE") do
      role when is_binary(role) and role != "" ->
        String.slice(role, 0, 40)

      role when is_atom(role) and not is_nil(role) ->
        role |> Atom.to_string() |> String.slice(0, 40)

      _ ->
        nil
    end
  end

  # Halves the errors until the compressed body fits.
  # The second half carries only errors: job runs, the drop count and the job-run cursor
  # stay on the first half, so they are delivered (and the cursor moves) exactly once.
  defp halve_rest(batch, errors),
    do: %{
      batch
      | errors: errors,
        job_runs: [],
        dropped: 0,
        outcomes_dropped: 0,
        last_minute: nil,
        performance: nil,
        perf_minute: nil,
        trace: [],
        requests: nil,
        request_minute: nil
    }

  defp split_to_fit(batch) do
    {_body, wire} = encode(batch)

    if byte_size(wire) <= @max_wire_bytes or length(batch.errors) < 2 do
      [batch]
    else
      {a, b} = Enum.split(batch.errors, div(length(batch.errors), 2))

      split_to_fit(%{batch | errors: a, outcomes: []}) ++ split_to_fit(halve_rest(batch, b))
    end
  end

  @doc false
  def payload(batch) do
    %{
      "schema" => 1,
      "reporter" => %{"name" => "upstate-phoenix", "version" => UpstatePhoenix.version()},
      "hostname" => hostname(),
      "version" => app_version(),
      "errors" => batch.errors,
      "job_runs" => batch.job_runs,
      "dropped" => %{"errors" => batch.dropped}
    }
    |> put_outcomes(batch)
    |> put_batch_id(Map.get(batch, :id))
    |> put_performance(Map.get(batch, :performance))
    |> put_requests(Map.get(batch, :requests))
    |> put_trace(Map.get(batch, :trace, []))
    |> put_role(role_for_payload())
    # What Upstate counts as part of the app, by the same rule as the settings check.
    |> Map.put("process", UpstatePhoenix.Running.process())
  end

  # Absent unless there is something to say.
  defp put_outcomes(map, batch) do
    map =
      case Map.get(batch, :outcomes, []) do
        [] -> map
        outcomes -> Map.put(map, "job_outcomes", outcomes)
      end

    case Map.get(batch, :outcomes_dropped, 0) do
      0 -> map
      n -> put_in(map["dropped"]["job_outcomes"], n)
    end
  end

  defp put_performance(map, nil), do: map
  defp put_performance(map, section), do: Map.put(map, "performance", section)

  defp put_requests(map, nil), do: map
  defp put_requests(map, section), do: Map.put(map, "requests", section)

  defp put_trace(map, []), do: map
  defp put_trace(map, steps), do: Map.put(map, "trace", %{"schema" => 1, "steps" => steps})

  defp put_batch_id(map, nil), do: map
  defp put_batch_id(map, id), do: Map.put(map, "batch_id", id)

  defp role_for_payload do
    case role() do
      nil -> if send_job_runs?(), do: "job", else: "web"
      role -> role
    end
  end

  defp put_role(map, role), do: Map.put(map, "role", role)

  defp encode(batch) do
    body = batch |> payload() |> UpstatePhoenix.JSON.encode!()
    {body, :zlib.gzip(body)}
  end

  defp hostname, do: hostname(&System.get_env/1, &File.read/1)

  # Prefer the full container hostname. `:inet.gethostname/0` stops at the first dot, so a
  # Kamal container named `5.78.97.255-a1b2c3d4e5f6` would report just `5`. Docker always
  # sets HOSTNAME; /etc/hostname is the fallback.
  @doc false
  def hostname(get_env, read_file) do
    name =
      [
        fn -> get_env.("HOSTNAME") end,
        fn ->
          case read_file.("/etc/hostname") do
            {:ok, contents} -> contents
            _ -> nil
          end
        end,
        fn ->
          case :inet.gethostname() do
            {:ok, name} -> List.to_string(name)
            _ -> nil
          end
        end
      ]
      |> Enum.find_value("", fn source ->
        case source.() do
          value when is_binary(value) ->
            value = String.trim(value)
            if value != "", do: value

          _ ->
            nil
        end
      end)

    name = name |> String.replace(~r/[^A-Za-z0-9_.\-]/, "_") |> String.slice(0, 64)
    if name == "", do: "unknown", else: name
  end

  @doc false
  def version_env, do: ~w(UPSTATE_REVISION APP_VERSION KAMAL_VERSION REVISION)

  @doc false
  def app_version do
    version =
      version_env()
      |> Enum.map(&String.trim(System.get_env(&1) || ""))
      |> Enum.find(&(&1 != ""))

    (version || "unknown") |> String.slice(0, 128)
  end

  ## Transport (runs in the Task)

  # Everything that reads configuration (token, URL, transport, role, hostname) happens
  # here, in the reporter process, when the request is launched. The task only transmits,
  # so a task that outlives a reporter restart never picks up changed configuration.
  defp prepare(batch) do
    {_body, wire} = encode(batch)

    headers = [
      {~c"authorization", String.to_charlist("Bearer " <> Config.token())},
      {~c"content-encoding", ~c"gzip"},
      {~c"accept", ~c"application/json"},
      {~c"user-agent", String.to_charlist("upstate-phoenix/" <> UpstatePhoenix.version())}
    ]

    transport =
      case Application.get_env(:upstate_phoenix, :reports_transport) do
        fun when is_function(fun, 3) -> fun
        _ -> &http_post/3
      end

    %{url: Config.reports_url(), headers: headers, wire: wire, transport: transport}
  end

  defp transmit(%{url: url, headers: headers, wire: wire, transport: transport}) do
    transport.(url, headers, wire)
  rescue
    error -> {:error, error.__struct__}
  catch
    kind, _ -> {:error, kind}
  end

  defp http_post(url, headers, wire) do
    _ = Application.ensure_all_started(:inets)
    _ = Application.ensure_all_started(:ssl)

    http_opts =
      [timeout: @request_timeout, connect_timeout: 5_000, autoredirect: false] ++ ssl_opts(url)

    request = {String.to_charlist(url), headers, ~c"application/json", wire}

    case :httpc.request(:post, request, http_opts, body_format: :binary) do
      {:ok, {{_, status, _}, resp_headers, body}} ->
        {:ok, status, header(resp_headers, "retry-after"), error_code(body)}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc false
  def ssl_opts("https://" <> _ = url) do
    host = url |> URI.parse() |> Map.fetch!(:host) |> String.to_charlist()

    if function_exported?(:public_key, :cacerts_get, 0) do
      [
        ssl: [
          verify: :verify_peer,
          cacerts: :public_key.cacerts_get(),
          server_name_indication: host,
          customize_hostname_check: [
            match_fun: :public_key.pkix_verify_hostname_match_fun(:https)
          ]
        ]
      ]
    else
      raise "no CA store available"
    end
  end

  def ssl_opts(_url), do: []

  defp header(headers, name) do
    Enum.find_value(headers, fn {key, value} ->
      if String.downcase(List.to_string(key)) == name, do: List.to_string(value)
    end)
  end

  defp error_code(body) do
    with {:ok, %{"error" => %{"code" => code}}} when is_binary(code) <-
           UpstatePhoenix.JSON.decode(body) do
      code
    else
      _ -> nil
    end
  rescue
    _ -> nil
  end

  ## Outcome

  defp finish(state, flight, result) do
    outcome = outcome(result)
    state = apply_outcome(state, flight, outcome)
    state = %{state | in_flight: nil}

    # Reporting went off while the request was in flight: no further part is sent and nothing
    # stays queued.
    state =
      if Config.errors_enabled?(),
        do: next_part(state, flight, outcome),
        else: discard_all(state)

    # A caller waiting in `flush/1` is answered once the last part of the batch has been
    # attempted: the wait passes on to a follow-up part (a split half) if one was started.
    case {flight.waiter, state.in_flight} do
      {nil, _} -> state
      {waiter, nil} -> GenServer.reply(waiter, :ok) && state
      {waiter, next} -> %{state | in_flight: %{next | waiter: waiter}}
    end
  end

  defp outcome({:ok, status, retry_after, code}),
    do: {status, classify(status, code, parse_int(retry_after))}

  defp outcome({:error, _reason}), do: {:error, {:retry, 10}}
  defp outcome(_other), do: {:error, {:retry, 10}}

  defp parse_int(nil), do: nil

  defp parse_int(text) do
    case Integer.parse(text) do
      {n, _} when n >= 0 -> min(n, @max_backoff_s)
      _ -> nil
    end
  end

  defp apply_outcome(state, flight, {status, action}) do
    now = System.monotonic_time(:second)
    settle_requests(flight, action)

    case action do
      :done ->
        %{
          state
          | failures: 0,
            last_job_minute: advance(state, flight),
            last_perf_minute: advance_perf(state, flight)
        }

      :drop ->
        Logger.warning(
          "upstate_phoenix: Upstate rejected an error report (#{status}); batch dropped"
        )

        %{
          state
          | failures: 0,
            last_job_minute: advance(state, flight),
            last_perf_minute: advance_perf(state, flight)
        }

      :stop ->
        Logger.warning(
          "upstate_phoenix: Upstate answered #{status}; error reporting is stopped until the app restarts"
        )

        cancel(%{state | stopped: true, queue: :queue.new(), size: 0, keys: %{}, pending: nil})

      {:pause, seconds} ->
        # `reporting_disabled`: in auto the app stops capturing until Upstate says it is on.
        if status == 403 and Config.errors_mode() == :auto, do: UpstatePhoenix.Settings.turn_off()

        %{
          state
          | not_before: now + seconds,
            failures: 0,
            last_job_minute: advance(state, flight),
            last_perf_minute: advance_perf(state, flight)
        }

      # Too big: the halves are sent next and the cursor moves only when the half
      # carrying the job runs is accepted. A batch that cannot be halved is dropped.
      :split ->
        if length(flight.batch.errors) > 1 do
          %{state | failures: 0}
        else
          %{
            state
            | failures: 0,
              last_job_minute: advance(state, flight),
              last_perf_minute: advance_perf(state, flight)
          }
        end

      {:retry, base} ->
        failures = state.failures + 1
        hold(%{state | failures: failures, not_before: now + backoff(base, failures)}, flight)
    end
  end

  # Only the latest minute the batch carried moves the job-run cursor, and only when it
  # was actually delivered or deliberately dropped.
  defp advance(state, %{batch: %{last_minute: nil}}), do: state.last_job_minute
  defp advance(_state, %{batch: %{last_minute: minute}}), do: minute

  # The performance cursor moves under the same rule.
  defp advance_perf(state, %{batch: batch}) do
    case Map.get(batch, :perf_minute) do
      nil -> state.last_perf_minute
      minute -> minute
    end
  end

  # Request numbers keep their cursor beside their counters, which outlive this process.
  # A batch that is delivered or deliberately dropped is done with; a retried one is not.
  defp settle_requests(%{batch: batch}, action) do
    settled? =
      case action do
        {:retry, _} -> false
        :stop -> false
        :split -> length(batch.errors) <= 1
        _done_drop_or_pause -> true
      end

    if settled? do
      UpstatePhoenix.Requests.settle(
        Map.get(batch, :request_minute),
        Map.get(batch, :requests_gen)
      )
    end
  end

  # A retry keeps the failed batch (and the split parts behind it) untouched, so the next
  # attempt resends the same body under the same batch id. The job-run cursor did not move.
  # Errors reported meanwhile queue up behind it, bounded as always.
  defp hold(state, %{batch: batch, rest: rest}),
    do: %{state | pending: %{batch: batch, rest: rest}}

  # A 413 splits the batch in two and sends each half once. Parts still waiting stay
  # queued behind the new halves.
  defp next_part(state, %{batch: batch, rest: pending}, {413, :split})
       when length(batch.errors) > 1 do
    {a, b} = Enum.split(batch.errors, div(length(batch.errors), 2))

    halves =
      Enum.map(
        [%{batch | errors: a, outcomes: []}, halve_rest(batch, b)],
        &Map.put(&1, :id, new_batch_id())
      )

    launch_part(state, halves ++ pending)
  end

  defp next_part(state, %{rest: [_ | _] = parts}, {_status, action})
       when action in [:done, :drop],
       do: launch_part(state, parts)

  defp next_part(state, _flight, _outcome), do: state

  defp start_task(batch, rest) do
    # Also covers a part sent after a split, which never waited for a retry.
    batch = without_stale_requests(batch)
    request = prepare(batch)

    if batch.requests do
      UpstatePhoenix.Requests.claim(
        batch.id,
        batch.requests,
        batch.request_minute,
        batch.requests_gen
      )
    end

    task =
      Task.Supervisor.async_nolink(UpstatePhoenix.TaskSupervisor, fn -> transmit(request) end)

    %{ref: task.ref, pid: task.pid, batch: batch, rest: rest, waiter: nil}
  end

  defp launch_part(state, [next | rest]) do
    %{state | in_flight: start_task(next, rest)}
  end

  defp cancel(%{timer: nil} = state), do: state

  defp cancel(%{timer: timer} = state) do
    Process.cancel_timer(timer)
    %{state | timer: nil}
  end
end
