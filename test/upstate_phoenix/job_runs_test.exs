defmodule UpstatePhoenix.JobRunsTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.JobRuns

  # 2026-01-01 12:00:00 UTC is a minute boundary.
  @base 1_767_268_800
  @now @base + 120

  setup do
    JobRuns.reset()
    on_exit(&JobRuns.reset/0)
    :ok
  end

  defp minute_at(offset), do: @base + offset * 60
  defp snapshot, do: JobRuns.snapshot(@now)

  test "counts runs and failures per worker with duration buckets" do
    JobRuns.record("MyApp.Workers.Mail", 3, false, @base)
    JobRuns.record("MyApp.Workers.Mail", 300, true, @base)

    assert [%{"minute" => "2026-01-01T12:00:00Z", "items" => [item], "dropped" => 0}] = snapshot()
    assert item["name"] == "MyApp.Workers.Mail"
    assert item["count"] == 2
    assert item["errors"] == 1
    assert length(item["duration_buckets"]) == 12
    assert Enum.sum(item["duration_buckets"]) == 2
    assert Enum.at(item["duration_buckets"], 0) == 1
    assert Enum.at(item["duration_buckets"], 6) == 1
    refute Map.has_key?(item, "db_ms")
  end

  test "reports only closed minutes in the last 15, ascending" do
    JobRuns.record("Old", 1, false, minute_at(-20))
    JobRuns.record("Earlier", 1, false, minute_at(-2))
    JobRuns.record("Closed", 1, false, minute_at(1))
    JobRuns.record("Open", 1, false, @now)

    assert Enum.map(snapshot(), &hd(&1["items"])["name"]) == ["Earlier", "Closed"]
  end

  test "keeps the top 25 per minute by total time and counts what it dropped" do
    for i <- 1..30, do: JobRuns.record("W#{i}", i * 10, false, @base)

    [%{"items" => items, "dropped" => dropped}] = snapshot()
    assert length(items) == 25
    assert dropped == 5
    assert hd(items)["name"] == "W30"
    refute Enum.any?(items, &(&1["name"] == "W5"))
  end

  test "names are clamped to the server's allowed characters and length" do
    JobRuns.record("Bad name/<script>é", 1, false, @base)
    JobRuns.record(String.duplicate("a", 300), 1, false, @base)
    JobRuns.record("", 1, false, @base)

    [%{"items" => items}] = snapshot()
    names = Enum.map(items, & &1["name"])
    assert Enum.all?(names, &Regex.match?(~r/\A[\w:#\/.\-]{1,200}\z/, &1))
    assert length(names) == 2
  end

  test "prune drops minutes older than 20" do
    JobRuns.record("Old", 1, false, minute_at(-30))
    JobRuns.record("Keep", 1, false, minute_at(-3))
    JobRuns.prune(@now)

    assert [%{"items" => [%{"name" => "Keep"}]}] = JobRuns.snapshot(@base)
  end

  describe "Oban telemetry" do
    defp job(worker), do: %{worker: worker, args: %{"secret" => "x"}, queue: "default"}

    defp stop(worker, state, ms \\ 5) do
      duration = System.convert_time_unit(ms, :millisecond, :native)

      JobRuns.handle_job(
        [:oban, :job, :stop],
        %{duration: duration},
        %{job: job(worker), state: state},
        nil
      )
    end

    defp current_minute_items do
      # Telemetry records at the real clock; read the one open minute straight from ETS.
      :upstate_phoenix_job_runs
      |> :ets.tab2list()
      |> Enum.reject(&match?({{:names, _}, _}, &1))
      |> Map.new(fn row ->
        {_minute, name} = elem(row, 0)
        {name, %{count: elem(row, 1), errors: elem(row, 2)}}
      end)
    end

    test "a successful run is a run, a failed or discarded one is a failure" do
      stop("Elixir.MyApp.A", :success)
      stop("MyApp.B", :failure)
      stop("MyApp.C", :discard)

      assert current_minute_items() == %{
               "MyApp.A" => %{count: 1, errors: 0},
               "MyApp.B" => %{count: 1, errors: 1},
               "MyApp.C" => %{count: 1, errors: 1}
             }
    end

    test "an exception event is a failure" do
      duration = System.convert_time_unit(2, :millisecond, :native)

      JobRuns.handle_job(
        [:oban, :job, :exception],
        %{duration: duration},
        %{
          job: job("MyApp.D"),
          state: :failure,
          kind: :error,
          reason: %RuntimeError{message: "x"}
        },
        nil
      )

      assert current_minute_items() == %{"MyApp.D" => %{count: 1, errors: 1}}
    end

    test "cancelled and snoozed runs are not counted" do
      stop("MyApp.E", :cancelled)
      stop("MyApp.F", :snoozed)
      assert current_minute_items() == %{}
    end

    test "the job's arguments never reach the rollup" do
      stop("MyApp.G", :success)
      refute inspect(:ets.tab2list(:upstate_phoenix_job_runs)) =~ "secret"
    end
  end

  test "sanitize_name keeps contract characters, replaces the rest and caps at 200" do
    assert JobRuns.sanitize_name("My App.Worker:run #1/x-y") == "My_App.Worker:run_#1/x-y"
    assert JobRuns.sanitize_name("é<b>") == "__b_"
    assert JobRuns.sanitize_name(String.duplicate("a", 300)) |> byte_size() == 200
    assert JobRuns.sanitize_name("") == nil
    assert JobRuns.sanitize_name(nil) == nil
  end

  test "runs without a usable name are skipped and counted" do
    before = JobRuns.skipped_names()
    JobRuns.record("", 1, false, @base)
    JobRuns.record(nil, 1, false, @base)
    assert JobRuns.skipped_names() == before + 2

    assert JobRuns.snapshot(@now)
           |> Enum.flat_map(& &1["items"])
           |> Enum.all?(&(&1["name"] =~ ~r/\A[\w:#\/.\-]{1,200}\z/))
  end
end
