defmodule UpstatePhoenix.JobRuns do
  @moduledoc """
  A bounded, in-memory rollup of the Oban jobs this VM ran per minute, reported as `job_runs`
  in the health response. It stores only the worker module name, run and failure counts and
  duration buckets. Never job arguments, queue names, errors, stack traces or metadata.

  ## What is measured

  `[:oban, :job, :stop]` and `[:oban, :job, :exception]` telemetry is the source, so a run is
  counted by the VM that executed it, and Upstate attributes it to that container's revision.
  A run counts as a failure when it raised, exited or returned an error (Oban state `failure`
  or `discard`). Cancelled and snoozed runs are not counted: they are not completed work.

  The duration is the run time of `perform/1` (Oban's `duration` measurement), not the time
  the job waited in the queue.

  ## Bounds

  The top 25 workers per minute by total time are reported, for the last 15 closed minutes,
  with `dropped` set to how many further workers that minute had. At most 200 distinct worker
  names are kept per minute (further names are dropped), and minutes older than 20 minutes
  are discarded. The state is per VM, in ETS.
  """

  use GenServer

  alias UpstatePhoenix.Actions

  @table :upstate_phoenix_job_runs
  @bucket_count length(Actions.buckets_ms()) + 1
  @max_names 200
  @max_name_bytes 200
  @retain_minutes 20
  @window_minutes 15
  @top 25
  @prune_every :timer.seconds(30)
  @handler_id "upstate-phoenix-job-runs"
  # Not a {minute, name} key, so snapshot and prune pass over it.
  @skipped {:skipped, :names}

  # A row is {{minute, name}, count, errors, total_us, bucket_0 .. bucket_11}.
  @count 2
  @errors 3
  @total 4
  @first_bucket 5

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  @doc "Records one finished run. Never raises."
  def record(name, duration_ms, error?, now \\ System.os_time(:second)) do
    minute = div(now, 60)
    name = sanitize_name(name)

    if is_nil(name) and :ets.whereis(@table) != :undefined do
      :ets.update_counter(@table, @skipped, 1, {@skipped, 0})
    end

    if name && :ets.whereis(@table) != :undefined && admit?(minute, name) do
      :ets.update_counter(@table, {minute, name}, [
        {@count, 1},
        {@errors, if(error?, do: 1, else: 0)},
        {@total, round(duration_ms * 1000)},
        {@first_bucket + Actions.bucket_index(duration_ms), 1}
      ])
    end

    :ok
  rescue
    _ -> :ok
  end

  @doc """
  The `job_runs` section: the last 15 closed minutes, ascending, each
  `%{"minute", "items", "dropped"}` with at most 25 items by total time. Minutes with no
  runs are omitted.
  """
  def snapshot(now \\ System.os_time(:second)) do
    current = div(now, 60)
    first = current - @window_minutes

    if :ets.whereis(@table) == :undefined do
      []
    else
      @table
      |> :ets.tab2list()
      |> Enum.filter(fn row ->
        case elem(row, 0) do
          {minute, name} when is_integer(minute) and is_binary(name) ->
            minute >= first and minute < current

          _ ->
            false
        end
      end)
      |> Enum.group_by(fn row -> row |> elem(0) |> elem(0) end)
      |> Enum.sort_by(&elem(&1, 0))
      |> Enum.map(fn {minute, rows} ->
        {top, rest} = rows |> Enum.sort_by(&{-elem(&1, 3), elem(&1, 0)}) |> Enum.split(@top)

        %{
          "minute" => minute |> Kernel.*(60) |> DateTime.from_unix!() |> DateTime.to_iso8601(),
          "items" => Enum.map(top, &item/1),
          "dropped" => length(rest)
        }
      end)
    end
  end

  defp item(row) do
    {_minute, name} = elem(row, 0)

    %{
      "name" => name,
      "count" => elem(row, 1),
      "errors" => elem(row, 2),
      "duration_buckets" => for(i <- 4..(3 + @bucket_count), do: elem(row, i))
    }
  end

  # New names are admitted while the minute has room. The row is created first, then the
  # per-minute name count is bumped, so concurrent first sightings cannot exceed the cap.
  defp admit?(minute, name) do
    key = {minute, name}

    cond do
      :ets.member(@table, key) ->
        true

      :ets.insert_new(@table, empty_row(key)) ->
        if :ets.update_counter(@table, {:names, minute}, 1, {{:names, minute}, 0}) <= @max_names do
          true
        else
          :ets.delete(@table, key)
          false
        end

      true ->
        true
    end
  end

  defp empty_row(key), do: List.to_tuple([key | List.duplicate(0, 3 + @bucket_count)])

  @doc """
  A job name as Upstate accepts it: 1 to 200 bytes of word characters and `: # / . -`, so no
  spaces. Anything else is replaced with `_`; a name that is not text or is empty is `nil` (the
  run is skipped and counted in `skipped_names/0`) so a batch is never rejected for a name.
  """
  def sanitize_name(name) when is_binary(name) do
    name =
      name
      |> String.replace(~r/[^A-Za-z0-9_:#\/.\-]/u, "_")
      |> String.slice(0, @max_name_bytes)

    if name == "", do: nil, else: name
  rescue
    _ -> nil
  end

  def sanitize_name(_name), do: nil

  @doc "How many runs were skipped since boot because their name was missing or empty."
  def skipped_names do
    case :ets.whereis(@table) do
      :undefined ->
        0

      _ ->
        case :ets.lookup(@table, @skipped) do
          [{@skipped, n}] -> n
          _ -> 0
        end
    end
  end

  @doc false
  # Run counts per duration bucket, per worker, over the minutes still held.
  def bucket_totals do
    if :ets.whereis(@table) == :undefined do
      %{}
    else
      for row <- :ets.tab2list(@table),
          match?({minute, name} when is_integer(minute) and is_binary(name), elem(row, 0)),
          reduce: %{} do
        acc ->
          {_minute, name} = elem(row, 0)
          counts = for i <- 4..(3 + @bucket_count), do: elem(row, i)
          Map.update(acc, name, counts, &Enum.zip_with(&1, counts, fn a, b -> a + b end))
      end
    end
  end

  @doc "Removes minutes older than the retention window."
  def prune(now \\ System.os_time(:second)) do
    oldest = div(now, 60) - @retain_minutes

    if :ets.whereis(@table) != :undefined do
      for row <- :ets.tab2list(@table) do
        minute =
          case elem(row, 0) do
            {:names, minute} -> minute
            {minute, _name} -> minute
          end

        if is_integer(minute) and minute < oldest, do: :ets.delete(@table, elem(row, 0))
      end
    end

    :ok
  end

  @doc false
  def reset, do: if(:ets.whereis(@table) != :undefined, do: :ets.delete_all_objects(@table))

  ## Telemetry

  @doc false
  def handle_job([:oban, :job, :stop], %{duration: d}, %{job: job} = metadata, _config),
    do: finish(job, d, Map.get(metadata, :state), false, metadata)

  def handle_job([:oban, :job, :exception], %{duration: d}, %{job: job} = metadata, _config),
    do: finish(job, d, Map.get(metadata, :state), true, metadata)

  def handle_job([:oban, :job, :start], _measurements, metadata, _config) do
    UpstatePhoenix.Trace.begin_job(Map.get(metadata, :job))
    UpstatePhoenix.Performance.start_job_frame()
  end

  def handle_job(_event, _measurements, _metadata, _config), do: :ok

  # Cancelled and snoozed runs are not completed work, so they are not counted at all.
  defp finish(_job, _duration, state, _raised?, _metadata) when state in [:cancelled, :snoozed] do
    UpstatePhoenix.Trace.drop()
    UpstatePhoenix.Performance.take_job_frame()
    :ok
  end

  defp finish(job, duration, state, raised?, metadata) do
    ms = System.convert_time_unit(duration, :native, :microsecond) / 1000
    name = worker(job)
    record(name, ms, raised? or state in [:failure, :discard])

    error? = raised? or state in [:failure, :discard]

    sampled? =
      case UpstatePhoenix.Performance.take_job_frame() do
        nil ->
          false

        frame ->
          UpstatePhoenix.Performance.finish(
            frame,
            :job,
            sanitize_name(name),
            ms,
            nil,
            error?,
            System.os_time(:second),
            UpstatePhoenix.Trace.job_request_id(job)
          ) == :sampled
      end

    UpstatePhoenix.Trace.finish_job(job, duration, error?, sampled?, metadata)

    :ok
  rescue
    _ -> :ok
  end

  defp worker(%{worker: worker}) when is_binary(worker),
    do: String.replace_prefix(worker, "Elixir.", "")

  defp worker(_), do: nil

  ## Server

  @impl true
  def init(_opts) do
    :ets.new(@table, [
      :named_table,
      :public,
      :set,
      write_concurrency: true,
      read_concurrency: true
    ])

    {:ok, %{}, {:continue, :attach}}
  end

  @impl true
  def handle_continue(:attach, state) do
    attach()
    Process.send_after(self(), :prune, @prune_every)
    {:noreply, state}
  end

  @impl true
  def handle_info(:prune, state) do
    prune()
    Process.send_after(self(), :prune, @prune_every)
    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @doc false
  def attach do
    :telemetry.detach(@handler_id)

    :telemetry.attach_many(
      @handler_id,
      [[:oban, :job, :start], [:oban, :job, :stop], [:oban, :job, :exception]],
      &__MODULE__.handle_job/4,
      nil
    )
  end
end
