defmodule UpstatePhoenix.Requests do
  @moduledoc """
  Request numbers per minute, sent with the reports the app already pushes: how many requests,
  how many answered 5xx, and response-time buckets, in total and per route pattern
  (`GET /posts/:id`). Never a real path, a parameter or a query string.

  Collected only while Upstate asks for them, which it does for environments that nothing else
  measures (not Kamal, where kamal-proxy does). Switch it off in the app with
  `config :upstate_phoenix, requests: false` or `UPSTATE_REQUESTS=0`.

  The counting happens in the process serving the request, with ETS counters. At most 200
  routes are kept per minute (further ones count in the total only), the 30 busiest are sent,
  and minutes older than 20 minutes are dropped.
  """

  use GenServer

  alias UpstatePhoenix.{Actions, Config, Settings}

  @table :upstate_phoenix_requests
  @max_routes 200
  @max_sent_routes 30
  @max_route_bytes 200
  @max_minutes 15
  @retain_minutes 20
  @prune_every :timer.seconds(30)
  @methods ~w(GET HEAD POST PUT PATCH DELETE OPTIONS)
  @health_paths ~w(/up /health /healthz /healthcheck /ready /readyz /livez /ping /upstate/health)

  # A row is {{minute, route, generation}, count, errors, bucket_0 .. bucket_11}; route "" is
  # the total. update_counter positions are 1-based.
  #
  # Every clear advances the generation. Requests, rows and batches carry the one they began
  # under, and anything older is dropped: a write that races a clear is never read, and nothing
  # collected before an off is sent after it. It is kept outside the table, which a clear empties.
  @generation {__MODULE__, :generation}
  @count 2
  @errors 3
  @first_bucket 4

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc "Whether requests are being counted right now."
  def enabled?, do: Settings.requests?() and Config.errors_enabled?()

  @doc "Changes whenever what was collected is thrown away."
  def generation do
    case :persistent_term.get(@generation, nil) do
      nil -> 0
      ref -> :atomics.get(ref, 1)
    end
  end

  @doc """
  Records one request, unless what was collected has been cleared since `began`, the
  generation when it started. Never raises, never calls another process.
  """
  def record(
        method,
        route,
        path,
        duration_ms,
        error?,
        now \\ System.os_time(:second),
        began \\ nil
      ) do
    # Read before the switch, so a clear after the check leaves the row under an old generation.
    generation = generation()

    if (began || generation) == generation and enabled?() and not health_check?(path) and
         :ets.whereis(@table) != :undefined do
      minute = div(now, 60)

      ops = [
        {@count, 1},
        {@errors, if(error?, do: 1, else: 0)},
        {@first_bucket + Actions.bucket_index(duration_ms), 1}
      ]

      bump({minute, "", generation}, ops)

      case name(method, route) do
        nil -> :ok
        name -> if admit?(minute, name, generation), do: bump({minute, name, generation}, ops)
      end
    end

    :ok
  rescue
    _ -> :ok
  end

  @doc """
  The `requests` section of a report and the last minute in it: the closed minutes not yet
  accepted. `{nil, nil}` when there is nothing new.
  """
  def section(now \\ System.os_time(:second)) do
    if enabled?() and :ets.whereis(@table) != :undefined do
      {cursor, _claim} = progress()
      build(cursor, div(now, 60), generation())
    else
      {nil, nil}
    end
  rescue
    _ -> {nil, nil}
  end

  # How far the numbers have been accepted, and the batch carrying the next ones, are kept
  # beside the counters. The reporter process can restart while the counters live on; it must
  # not send accepted minutes again, or unanswered ones under another batch id.

  @doc "Notes that `section`, ending at `minute`, is being sent as batch `batch_id`."
  def claim(batch_id, section, minute, generation \\ generation()),
    do: put_progress(elem(progress(), 0), {batch_id, section, minute, generation})

  @doc "The batch sent and never settled, as `{batch_id, section, minute, generation}`, or nil."
  def claimed do
    current = generation()

    case elem(progress(), 1) do
      {_, _, _, ^current} = claim -> claim
      _ -> nil
    end
  end

  @doc """
  The minutes up to `minute` are done with: accepted, or given up on. A batch from before a
  clear says nothing about what was collected since.
  """
  def settle(minute, generation \\ generation())
  def settle(nil, _generation), do: :ok

  def settle(minute, generation) do
    if generation == generation(), do: put_progress(minute, nil), else: :ok
  end

  defp progress do
    case :ets.whereis(@table) != :undefined && :ets.lookup(@table, :progress) do
      [{:progress, cursor, claim}] -> {cursor, claim}
      _ -> {nil, nil}
    end
  end

  defp put_progress(cursor, claim) do
    if :ets.whereis(@table) != :undefined,
      do: :ets.insert(@table, {:progress, cursor, claim})

    :ok
  end

  defp build(after_minute, current, generation) do
    first = max(current - @max_minutes, cursor(after_minute) + 1)

    minutes =
      @table
      |> :ets.tab2list()
      |> Enum.filter(fn row ->
        case elem(row, 0) do
          {minute, route, ^generation} when is_integer(minute) and is_binary(route) ->
            minute >= first and minute < current

          _ ->
            false
        end
      end)
      |> Enum.group_by(&elem(elem(&1, 0), 0))
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.flat_map(fn {minute, rows} -> wire(minute, rows) end)

    case minutes do
      [] ->
        {nil, nil}

      _ ->
        {%{"schema" => 1, "minutes" => minutes}, List.last(minutes)["minute"]}
    end
  end

  defp wire(minute, rows) do
    {totals, routes} = Enum.split_with(rows, &(elem(elem(&1, 0), 1) == ""))

    case totals do
      [total] ->
        routes =
          routes
          |> Enum.sort_by(&{-elem(&1, 1), elem(elem(&1, 0), 1)})
          |> Enum.take(@max_sent_routes)
          |> Enum.map(&Map.put(numbers(&1), "route", elem(elem(&1, 0), 1)))

        [
          total
          |> numbers()
          |> Map.put("minute", (minute * 60) |> DateTime.from_unix!() |> DateTime.to_iso8601())
          |> Map.put("routes", routes)
        ]

      _ ->
        []
    end
  end

  # Counters of a row are bumped one request at a time while it is read; `count` is taken as at
  # least what the buckets add up to, so a row never claims fewer requests than it timed.
  defp numbers(row) do
    buckets = for i <- 3..14, do: elem(row, i)
    count = max(elem(row, 1), Enum.sum(buckets))
    %{"count" => count, "errors" => min(elem(row, 2), count), "duration_buckets" => buckets}
  end

  defp cursor(nil), do: 0

  defp cursor(minute) do
    {:ok, time, 0} = DateTime.from_iso8601(minute)
    div(DateTime.to_unix(time), 60)
  end

  @doc "Drops everything collected."
  def reset do
    with ref when ref != nil <- :persistent_term.get(@generation, nil),
         do: :atomics.add(ref, 1, 1)

    if :ets.whereis(@table) != :undefined, do: :ets.delete_all_objects(@table)
    :ok
  end

  @doc "Removes minutes older than the retention window."
  def prune(now \\ System.os_time(:second)) do
    oldest = div(now, 60) - @retain_minutes

    if :ets.whereis(@table) != :undefined do
      :ets.select_delete(@table, [
        {:"$1", [{:<, {:element, 1, {:element, 1, :"$1"}}, oldest}], [true]}
      ])

      :ets.select_delete(@table, [{{{:names, :"$1", :_}, :_}, [{:<, :"$1", oldest}], [true]}])
    end

    :ok
  end

  defp bump(key, ops),
    do: :ets.update_counter(@table, key, ops, List.to_tuple([key | List.duplicate(0, 14)]))

  # New routes are admitted while the minute has room.
  defp admit?(minute, name, generation) do
    names = {:names, minute, generation}

    :ets.member(@table, {minute, name, generation}) or
      :ets.update_counter(@table, names, 1, {names, 0}) <= @max_routes
  end

  defp name(method, route)
       when method in @methods and is_binary(route) and byte_size(route) <= @max_route_bytes do
    name = method <> " " <> route

    if byte_size(name) <= @max_route_bytes and
         Regex.match?(~r/\A[A-Z]+ \/[A-Za-z0-9_\-.\/:*()~]*\z/, name),
       do: name
  end

  defp name(_, _), do: nil

  defp health_check?(path) when is_binary(path) do
    path = String.downcase(path)

    path in @health_paths or String.starts_with?(path, "/health/") or
      String.starts_with?(path, "/up/")
  end

  defp health_check?(_), do: false

  @impl true
  def init(_opts) do
    # Created once and kept across restarts, so a generation never repeats.
    if :persistent_term.get(@generation, nil) == nil,
      do: :persistent_term.put(@generation, :atomics.new(1, []))

    :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])
    Process.send_after(self(), :prune, @prune_every)
    {:ok, %{}}
  end

  @impl true
  def handle_info(:prune, state) do
    prune()
    Process.send_after(self(), :prune, @prune_every)
    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}
end
