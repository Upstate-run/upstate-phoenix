defmodule UpstatePhoenix.ReporterTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.{JobRuns, Reporter}

  @token "uph_test_token_0123456789"

  setup do
    test = self()
    {:ok, responses} = Agent.start_link(fn -> [] end)
    on_exit(fn -> if Process.alive?(responses), do: Agent.stop(responses) end)

    Application.put_env(:upstate_phoenix, :errors, true)
    Application.put_env(:upstate_phoenix, :token, @token)

    Application.put_env(:upstate_phoenix, :reports_transport, fn url, headers, wire ->
      send(test, {:request, url, headers, :zlib.gunzip(wire)})

      Agent.get_and_update(responses, fn
        [next | rest] -> {next, rest}
        [] -> {{:ok, 202, nil, nil}, []}
      end)
    end)

    for key <- [:role], do: Application.put_env(:upstate_phoenix, key, "web")

    on_exit(fn ->
      for key <- [:errors, :token, :reports_transport, :role, :url],
          do: Application.delete_env(:upstate_phoenix, key)
    end)

    # Reset the reporter to a clean state.
    :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, Reporter)
    {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, Reporter)
    {:ok, responses: responses}
  end

  defp item(n),
    do: %{
      "kind" => "request",
      "class" => "E#{n}",
      "message" => "m",
      "at" => "2026-12-03T10:00:00Z"
    }

  defp respond(%{responses: responses}, list), do: Agent.update(responses, fn _ -> list end)

  test "the batch version follows UPSTATE_REVISION, APP_VERSION, KAMAL_VERSION, REVISION order",
       _ctx do
    vars = ~w(UPSTATE_REVISION APP_VERSION KAMAL_VERSION REVISION)
    previous = Map.new(vars, &{&1, System.get_env(&1)})

    on_exit(fn ->
      Enum.each(previous, fn {k, v} ->
        if v, do: System.put_env(k, v), else: System.delete_env(k)
      end)
    end)

    Enum.each(vars, &System.delete_env/1)

    sent_version = fn ->
      Reporter.report(item(1))
      :ok = Reporter.flush()
      assert_receive {:request, _url, _headers, json}
      {:ok, body} = UpstatePhoenix.JSON.decode(json)
      body["version"]
    end

    System.put_env("REVISION", "  rev-1 ")
    assert sent_version.() == "rev-1"
    System.put_env("KAMAL_VERSION", "kamal-7")
    assert sent_version.() == "kamal-7"
    System.put_env("APP_VERSION", "app-2")
    assert sent_version.() == "app-2"
    System.put_env("UPSTATE_REVISION", "up-3")
    assert sent_version.() == "up-3"
  end

  test "sends a gzip batch with the bearer, schema 1 and the contract fields", ctx do
    Reporter.report(item(1))
    :ok = Reporter.flush()

    assert_receive {:request, url, headers, json}
    assert url == "https://upstate.cloud/ingest/v1/app-reports"
    assert {~c"authorization", ~c"Bearer " ++ String.to_charlist(@token)} in headers
    assert {~c"content-encoding", ~c"gzip"} in headers
    {:ok, body} = UpstatePhoenix.JSON.decode(json)
    assert body["schema"] == 1

    assert body["reporter"] == %{
             "name" => "upstate-phoenix",
             "version" => UpstatePhoenix.version()
           }

    assert body["hostname"] =~ ~r/\A[A-Za-z0-9_.\-]{1,64}\z/
    assert is_binary(body["version"])
    assert body["role"] == "web"
    assert [%{"class" => "E1"}] = body["errors"]
    assert body["dropped"] == %{"errors" => 0}
    _ = ctx
  end

  test "sends nothing when the flag is off or there is nothing to send" do
    :ok = Reporter.flush()
    refute_receive {:request, _, _, _}, 100

    Application.put_env(:upstate_phoenix, :errors, false)
    Reporter.report(item(1))
    :ok = Reporter.flush()
    refute_receive {:request, _, _, _}, 100
  end

  test "retries the same batch after 503 with backoff, then clears", ctx do
    respond(ctx, [{:ok, 503, "10", nil}])
    Reporter.report(item(1))
    :ok = Reporter.flush()
    assert_receive {:request, _, _, _}
    assert %{size: 1, failures: 1} = Reporter.state()

    :ok = Reporter.flush()
    assert_receive {:request, _, _, json}
    assert json =~ "E1"
    assert %{size: 0, failures: 0} = Reporter.state()
  end

  test "429 waits Retry-After and the wait doubles to a ten minute cap" do
    assert Reporter.backoff(60, 1) == 60
    assert Reporter.backoff(60, 2) == 120
    assert Reporter.backoff(60, 5) == 600
    assert Reporter.backoff(10, 20) == 600
    assert Reporter.classify(429, "rate_limited", 30) == {:retry, 30}
    assert Reporter.classify(503, "unavailable", nil) == {:retry, 10}
  end

  test "classifies every contract status" do
    assert Reporter.classify(202, nil, nil) == :done
    assert Reporter.classify(400, nil, nil) == :drop
    assert Reporter.classify(401, "invalid_credential", nil) == :stop
    assert Reporter.classify(403, "reporting_disabled", nil) == {:pause, 600}
    assert Reporter.classify(413, nil, nil) == :split
    assert Reporter.classify(415, "unsupported_media_type", nil) == :drop
    assert Reporter.classify(422, "unsupported_schema", nil) == :stop
    assert Reporter.classify(422, "invalid_report", nil) == :drop
  end

  test "401 stops reporting until restart", ctx do
    respond(ctx, [{:ok, 401, nil, "invalid_credential"}])
    Reporter.report(item(1))
    :ok = Reporter.flush()
    assert_receive {:request, _, _, _}
    assert %{stopped: true, size: 0} = Reporter.state()

    Reporter.report(item(2))
    :ok = Reporter.flush()
    refute_receive {:request, _, _, _}, 100
  end

  test "403 drops the batch and pauses", ctx do
    respond(ctx, [{:ok, 403, nil, "reporting_disabled"}])
    Reporter.report(item(1))
    :ok = Reporter.flush()
    assert_receive {:request, _, _, _}
    assert %{size: 0, stopped: false} = Reporter.state()
  end

  test "422 invalid_report drops without retry", ctx do
    respond(ctx, [{:ok, 422, nil, "invalid_report"}])
    Reporter.report(item(1))
    :ok = Reporter.flush()
    assert_receive {:request, _, _, _}
    assert %{size: 0, failures: 0} = Reporter.state()
  end

  test "a transport error keeps the batch for a retry", ctx do
    respond(ctx, [{:error, :econnrefused}])
    Reporter.report(item(1))
    :ok = Reporter.flush()
    assert %{size: 1, failures: 1} = Reporter.state()
  end

  test "the queue is bounded and overflow is counted in dropped" do
    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, _ -> {:error, :timeout} end)

    for n <- 1..700, do: send(Reporter, {:"$gen_cast", {:report, item(n)}})
    assert %{queued: queued, dropped: dropped} = Reporter.state()
    assert queued <= 500
    assert dropped > 0
  end

  test "the per-minute cap counts overflow instead of queueing it" do
    for n <- 1..260, do: Reporter.report(item(n))
    %{size: size} = Reporter.state()
    assert size <= 200
    :ok = Reporter.flush()
    :ok = Reporter.flush()
    assert_receive {:request, _, _, first}

    dropped =
      for {:messages, msgs} <- [Process.info(self(), :messages)],
          {:request, _, _, json} <- msgs,
          reduce: (UpstatePhoenix.JSON.decode(first) |> elem(1))["dropped"]["errors"] do
        acc -> acc + (UpstatePhoenix.JSON.decode(json) |> elem(1))["dropped"]["errors"]
      end

    assert dropped >= 60
  end

  defp frames_item(n, message \\ "m") do
    item(n)
    |> Map.put("message", message)
    |> Map.put("frames", [%{"path" => "lib/a.ex", "fn" => "A.b/1", "line" => 3, "in_app" => true}])
  end

  defp sent_errors do
    for {:messages, msgs} <- [Process.info(self(), :messages)],
        {:request, _, _, json} <- msgs,
        error <- (UpstatePhoenix.JSON.decode(json) |> elem(1))["errors"],
        do: error
  end

  test "identical errors in a batch window fold into one item with a count" do
    for _ <- 1..5, do: Reporter.report(frames_item(1))
    Reporter.report(frames_item(1, "other message"))
    Reporter.report(frames_item(2))
    assert %{size: 3} = Reporter.state()
    :ok = Reporter.flush()

    errors = sent_errors()
    assert length(errors) == 3
    assert Enum.find(errors, &(&1["class"] == "E1" and &1["message"] == "m"))["count"] == 5
    refute Map.has_key?(Enum.find(errors, &(&1["class"] == "E2")), "count")
  end

  test "over the per-minute cap a repeat of a waiting error still counts; a new one is dropped" do
    # A failed, awaited send puts the backoff in place, so nothing is sent automatically
    # while the rest is queued.
    test = self()

    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, _ -> {:error, :timeout} end)

    Reporter.report(frames_item(0))
    :ok = Reporter.flush()
    for n <- 1..199, do: Reporter.report(frames_item(n))
    for _ <- 1..30, do: Reporter.report(frames_item(7))
    for n <- 1001..1010, do: Reporter.report(frames_item(n))
    assert %{size: 200, dropped: 10} = Reporter.state()

    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, wire ->
      send(test, {:request, "", [], :zlib.gunzip(wire)})
      {:ok, 202, nil, nil}
    end)

    :ok = Reporter.flush()
    :ok = Reporter.flush()

    errors = sent_errors()
    assert Enum.find(errors, &(&1["class"] == "E7"))["count"] == 31
    refute Enum.any?(errors, &(&1["class"] == "E1001"))
  end

  defp job_item(run_id),
    do:
      Map.merge(item(1), %{
        "kind" => "job",
        "context" => %{"worker" => "W", "run_id" => run_id, "attempt" => 1}
      })

  # Everything is queued before the reporter sees a reply to its first request.
  defp at_once(fun) do
    :sys.suspend(Reporter)
    fun.()
    :sys.resume(Reporter)
  end

  defp sent_bodies do
    Reporter.flush()

    receive do
      {:request, _, _, json} -> [elem(UpstatePhoenix.JSON.decode(json), 1) | sent_bodies()]
    after
      200 -> []
    end
  end

  test "errors of different job runs stay apart, and fold without the run over the cap" do
    at_once(fn ->
      for n <- 1..197, do: Reporter.report(item(n + 100))
      Reporter.report(job_item("oban-1"))
      Reporter.report(job_item("oban-2"))
      Reporter.report(job_item("oban-2"))
      for n <- 3..5, do: Reporter.report(job_item("oban-#{n}"))
    end)

    jobs = sent_bodies() |> Enum.flat_map(& &1["errors"]) |> Enum.filter(&(&1["kind"] == "job"))

    assert [{"oban-1", 1}, {"oban-2", 2}, {nil, 3}] =
             Enum.map(jobs, &{&1["context"]["run_id"], &1["count"] || 1})
  end

  test "outcomes go at most 100 to a request, the overflow counted", _ctx do
    for n <- 1..600,
        do: Reporter.job_outcome(%{"run_id" => "oban-#{n}", "outcome" => "recovered"})

    Reporter.flush()
    assert_receive {:request, _, _, json}
    {:ok, body} = UpstatePhoenix.JSON.decode(json)
    assert length(body["job_outcomes"]) == 100
    assert hd(body["job_outcomes"])["run_id"] == "oban-101"
    assert body["dropped"]["job_outcomes"] == 100
  end

  test "an outcome is not sent ahead of errors still queued" do
    at_once(fn ->
      for n <- 1..180, do: Reporter.report(item(n))
      Reporter.job_outcome(%{"run_id" => "oban-1", "outcome" => "gave_up"})
    end)

    bodies = sent_bodies()
    assert Enum.sum(Enum.map(bodies, &length(&1["errors"]))) == 180
    with_outcomes = Enum.map(bodies, &Map.has_key?(&1, "job_outcomes"))
    assert List.last(with_outcomes)
    assert Enum.count(with_outcomes, & &1) == 1
  end

  test "an outcome does not wait for errors queued after it" do
    at_once(fn ->
      for n <- 1..50, do: Reporter.report(item(n))
      for n <- 51..80, do: Reporter.report(item(n))
      Reporter.job_outcome(%{"run_id" => "oban-1", "outcome" => "gave_up"})
      for n <- 81..190, do: Reporter.report(item(n))
    end)

    assert [false, true, false] = Enum.map(sent_bodies(), &Map.has_key?(&1, "job_outcomes"))
  end

  test "run bases stay bounded while nothing is sent" do
    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, _ -> {:error, :timeout} end)

    :ok = Reporter.flush()

    for n <- 1..1_500 do
      item = Map.put(job_item("oban-#{n}"), "message", "m#{n}")
      send(Reporter, {:"$gen_cast", {:report, item}})
    end

    assert map_size(:sys.get_state(Reporter).run_bases) <= 500
  end

  test "repeats from another hour stay separate items" do
    Reporter.report(frames_item(1))
    Reporter.report(Map.put(frames_item(1), "at", "2026-12-03T11:00:00Z"))
    Reporter.report(Map.put(frames_item(1), "at", "2026-12-03T10:59:00Z"))
    assert %{size: 2} = Reporter.state()
  end

  test "identical errors from different actions or workers stay separate" do
    with_context = fn context -> Map.put(frames_item(1), "context", context) end
    for _ <- 1..2, do: Reporter.report(with_context.(%{"controller_action" => "A#one"}))
    Reporter.report(with_context.(%{"controller_action" => "B#two"}))
    Reporter.report(with_context.(%{"worker" => "SomeJob"}))
    Reporter.report(with_context.(%{"worker" => "OtherJob"}))
    assert %{size: 4} = Reporter.state()
    :ok = Reporter.flush()

    assert sent_errors() |> Enum.map(& &1["count"]) |> Enum.sort_by(&(&1 || 0)) == [
             nil,
             nil,
             nil,
             2
           ]
  end

  test "errors without in-app frames fold only when their top frames match" do
    lib = fn fun -> [%{"path" => "gem:x", "fn" => fun, "line" => 1, "in_app" => false}] end
    Reporter.report(Map.put(item(1), "frames", lib.("X.a/0")))
    Reporter.report(Map.put(item(1), "frames", lib.("X.a/0")))
    Reporter.report(Map.put(item(1), "frames", lib.("X.b/0")))
    assert %{size: 2} = Reporter.state()
  end

  test "evicting a folded item counts every occurrence as dropped" do
    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, _ -> {:error, :timeout} end)

    Reporter.report(frames_item(0))
    :ok = Reporter.flush()
    for _ <- 1..99, do: Reporter.report(frames_item(0))
    for n <- 1..500, do: send(Reporter, {:"$gen_cast", {:report, frames_item(n)}})
    # The failed first batch is held (1 item) apart from the bounded queue.
    assert %{size: 501, dropped: 99} = Reporter.state()
  end

  test "a failed send keeps the folded count and resends the same body and batch id" do
    test = self()
    {:ok, calls} = Agent.start_link(fn -> 0 end)

    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, wire ->
      send(test, {:wire, :zlib.gunzip(wire)})

      if Agent.get_and_update(calls, &{&1, &1 + 1}) == 0,
        do: {:error, :timeout},
        else: {:ok, 202, nil, nil}
    end)

    for _ <- 1..4, do: Reporter.report(frames_item(1))
    :ok = Reporter.flush()
    assert %{size: 1} = Reporter.state()
    Reporter.report(frames_item(1))

    :ok = Reporter.flush()
    assert_receive {:wire, first}
    assert_receive {:wire, second}
    assert first == second

    assert %{"batch_id" => id, "errors" => [%{"count" => 4}]} =
             elem(UpstatePhoenix.JSON.decode(first), 1)

    assert id =~ ~r/\A[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\z/
  end

  test "over the minute cap a repeat of an error held in a failed batch is still counted", ctx do
    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, _ -> {:error, :timeout} end)

    _ = ctx
    Reporter.report(item(1))
    :ok = Reporter.flush()
    assert %{queued: 0, size: 1, dropped: 0} = Reporter.state()

    send(Reporter, {:"$gen_cast", {:report_over_cap, item(1)}})
    assert %{queued: 1, size: 2, dropped: 0} = Reporter.state()
    send(Reporter, {:"$gen_cast", {:report_over_cap, item(2)}})
    assert %{dropped: 1} = Reporter.state()
  end

  test "over the cap a repeat of an error in a batch being resent is still counted", _ctx do
    test = self()
    {:ok, calls} = Agent.start_link(fn -> 0 end)

    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, _ ->
      case Agent.get_and_update(calls, &{&1, &1 + 1}) do
        0 ->
          {:error, :timeout}

        _ ->
          send(test, {:resending, self()})

          receive do
            :go -> {:ok, 202, nil, nil}
          end
      end
    end)

    Reporter.report(item(1))
    :ok = Reporter.flush()
    task = Task.async(fn -> Reporter.flush() end)
    assert_receive {:resending, transport}, 2_000

    send(Reporter, {:"$gen_cast", {:report_over_cap, item(1)}})
    assert %{queued: 1, dropped: 0} = Reporter.state()

    send(transport, :go)
    assert :ok = Task.await(task)
  end

  test "a new batch gets a new id; retries keep it; split halves get their own", ctx do
    respond(ctx, [{:ok, 503, "10", nil}, {:ok, 202, nil, nil}, {:ok, 413, nil, nil}])
    Reporter.report(item(1))
    :ok = Reporter.flush()
    :ok = Reporter.flush()
    Reporter.report(item(2))
    for n <- 3..6, do: Reporter.report(item(n))
    :ok = Reporter.flush()
    :ok = Reporter.flush()

    ids =
      for {:messages, msgs} <- [Process.info(self(), :messages)],
          {:request, _, _, json} <- msgs,
          do: elem(UpstatePhoenix.JSON.decode(json), 1)["batch_id"]

    [a, b, c | halves] = ids
    assert a == b
    assert c != a
    assert length(halves) == 2
    assert Enum.uniq([c | halves]) |> length() == 3
  end

  test "a 413 splits the batch and sends each half; repeated 413s keep pending parts", ctx do
    respond(ctx, [{:ok, 413, nil, nil}, {:ok, 413, nil, nil}])
    for n <- 1..8, do: send(Reporter, {:"$gen_cast", {:report, item(n)}})
    :ok = Reporter.flush()
    :ok = Reporter.flush()

    sent =
      for {:messages, msgs} <- [Process.info(self(), :messages)],
          {:request, _, _, json} <- msgs,
          error <- (UpstatePhoenix.JSON.decode(json) |> elem(1))["errors"],
          do: error["class"]

    for n <- 1..8, do: assert("E#{n}" in sent, "E#{n} was lost")
  end

  test "a 413 does not move the job-run cursor until the half carrying them is accepted", ctx do
    Application.put_env(:upstate_phoenix, :role, "job")
    JobRuns.reset()
    JobRuns.record("MyApp.Workers.Mail", 12, false, System.os_time(:second) - 120)
    respond(ctx, [{:ok, 413, nil, nil}, {:ok, 503, "10", nil}])
    for n <- 1..4, do: send(Reporter, {:"$gen_cast", {:report, item(n)}})
    :ok = Reporter.flush()
    assert %{failures: failures} = Reporter.state()
    assert failures >= 1

    :ok = Reporter.flush()
    messages = Process.info(self(), :messages) |> elem(1)

    assert Enum.any?(messages, fn {:request, _, _, json} -> json =~ "MyApp.Workers.Mail" end)
    JobRuns.reset()
  end

  test "a failed send puts every error back in the queue", ctx do
    Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, _ -> {:error, :timeout} end)

    _ = ctx
    for n <- 1..40, do: send(Reporter, {:"$gen_cast", {:report, item(n)}})
    :ok = Reporter.flush()
    assert %{size: size} = Reporter.state()
    assert size == 40
  end

  test "worker-only nodes send each closed minute of job runs once" do
    Application.put_env(:upstate_phoenix, :role, "job")
    JobRuns.reset()
    JobRuns.record("MyApp.Workers.Mail", 12, false, System.os_time(:second) - 120)

    :ok = Reporter.flush()
    assert_receive {:request, _, _, json}
    {:ok, body} = UpstatePhoenix.JSON.decode(json)
    assert body["role"] == "job"
    assert [%{"items" => [%{"name" => "MyApp.Workers.Mail", "count" => 1}]}] = body["job_runs"]

    :ok = Reporter.flush()
    refute_receive {:request, _, _, _}, 100
  after
    JobRuns.reset()
  end

  describe "performance section" do
    setup do
      Application.put_env(:upstate_phoenix, :settings_transport, fn _, _ -> {:ok, 404, ""} end)

      :ets.insert(
        :upstate_phoenix_settings,
        {:performance, %{breakdown: true, sampling: :above_p95}}
      )

      UpstatePhoenix.Performance.reset()

      minute = div(System.os_time(:second), 60) - 2
      frame = %{db_us: 4_000, perf: UpstatePhoenix.Performance.new_frame()}

      UpstatePhoenix.Performance.finish(
        frame,
        :endpoint,
        "A.Ctl#index",
        12.0,
        200,
        false,
        minute * 60
      )

      on_exit(fn ->
        :ets.insert(
          :upstate_phoenix_settings,
          {:performance, %{breakdown: false, sampling: :off}}
        )

        UpstatePhoenix.Performance.reset()
        Application.delete_env(:upstate_phoenix, :settings_transport)
      end)

      {:ok, minute: minute}
    end

    test "rides the batch once, with a batch id, with no errors queued", %{minute: minute} do
      :ok = Reporter.flush()
      assert_receive {:request, _, _, json}
      {:ok, body} = UpstatePhoenix.JSON.decode(json)
      assert body["errors"] == []
      assert is_binary(body["batch_id"])

      assert %{"schema" => 1, "endpoints" => [row]} =
               body["performance"]

      assert %{"name" => "A.Ctl#index", "count" => 1, "db_ms" => 4, "errors" => 0} = row

      assert Reporter.state().failures == 0
      :ok = Reporter.flush()
      refute_receive {:request, _, _, _}, 100
      _ = minute
    end

    test "a failed send resends the same body and batch id, and the cursor moves on delivery",
         ctx do
      respond(ctx, [{:ok, 503, nil, nil}])
      :ok = Reporter.flush()
      assert_receive {:request, _, _, first}

      :ok = Reporter.flush()
      assert_receive {:request, _, _, second}
      assert first == second

      :ok = Reporter.flush()
      refute_receive {:request, _, _, _}, 100
    end

    test "a retry waiting when performance was switched off is resent without it, under the same id",
         ctx do
      respond(ctx, [{:ok, 503, nil, nil}])
      Reporter.report(item(1))
      :ok = Reporter.flush()
      assert_receive {:request, _, _, first}
      {:ok, first} = UpstatePhoenix.JSON.decode(first)
      assert first["performance"]

      # Off and on again before the retry: what was collected before is not sent.
      UpstatePhoenix.Performance.discard()
      :ok = Reporter.flush()
      assert_receive {:request, _, _, second}
      {:ok, second} = UpstatePhoenix.JSON.decode(second)
      refute Map.has_key?(second, "performance")
      assert [%{"class" => "E1"}] = second["errors"]
      assert second["batch_id"] == first["batch_id"]

      # The dropped minutes are not sent again once performance is back on.
      level_on = %{breakdown: true, sampling: :above_p95}
      :ets.insert(:upstate_phoenix_settings, {:performance, level_on})
      :ok = Reporter.flush()
      refute_receive {:request, _, _, _}, 100
    end

    test "a retry holding only performance detail that is no longer allowed is not resent", ctx do
      respond(ctx, [{:ok, 503, nil, nil}])
      :ok = Reporter.flush()
      assert_receive {:request, _, _, _}

      :ets.insert(:upstate_phoenix_settings, {:performance, %{breakdown: false, sampling: :off}})
      :ok = Reporter.flush()
      refute_receive {:request, _, _, _}, 100
      assert %{size: 0} = Reporter.state()
    end

    test "nothing is sent when performance is off in Upstate" do
      :ets.insert(:upstate_phoenix_settings, {:performance, %{breakdown: false, sampling: :off}})
      :ok = Reporter.flush()
      refute_receive {:request, _, _, _}, 100
    end
  end

  test "web nodes do not push job runs" do
    JobRuns.reset()
    JobRuns.record("MyApp.Workers.Mail", 12, false, System.os_time(:second) - 120)
    :ok = Reporter.flush()
    refute_receive {:request, _, _, _}, 100
    JobRuns.reset()
  end

  test "reports without a running reporter never raise" do
    :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, Reporter)
    assert Reporter.report(item(1)) == :ok
    {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, Reporter)
  end

  test "the real HTTP path posts gzip to a local server" do
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, reuseaddr: true])
    {:ok, port} = :inet.port(listen)
    test = self()

    spawn_link(fn ->
      {:ok, socket} = :gen_tcp.accept(listen, 5_000)
      {:ok, data} = :gen_tcp.recv(socket, 0, 5_000)
      send(test, {:raw, data})

      :gen_tcp.send(
        socket,
        "HTTP/1.1 202 Accepted\r\ncontent-type: application/json\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}"
      )

      :gen_tcp.close(socket)
    end)

    Application.delete_env(:upstate_phoenix, :reports_transport)
    Application.put_env(:upstate_phoenix, :url, "http://127.0.0.1:#{port}")
    Reporter.report(item(1))
    :ok = Reporter.flush()
    assert_receive {:raw, raw}, 2_000
    assert raw =~ "POST /ingest/v1/app-reports"
    assert String.downcase(raw) =~ "content-encoding: gzip"
    assert String.downcase(raw) =~ "authorization: bearer #{@token}"
    assert %{size: 0, failures: 0} = Reporter.state()
  end

  describe "hostname/2" do
    test "sends the full container hostname from HOSTNAME verbatim" do
      env = fn "HOSTNAME" -> "5.78.97.255-a1b2c3d4e5f6" end
      assert Reporter.hostname(env, fn _ -> {:error, :enoent} end) == "5.78.97.255-a1b2c3d4e5f6"
    end

    test "falls back to /etc/hostname, trimmed, when HOSTNAME is missing or empty" do
      read = fn "/etc/hostname" -> {:ok, "5.78.97.255-a1b2c3d4e5f6\n"} end
      assert Reporter.hostname(fn _ -> nil end, read) == "5.78.97.255-a1b2c3d4e5f6"
      assert Reporter.hostname(fn _ -> "" end, read) == "5.78.97.255-a1b2c3d4e5f6"
    end

    test "falls back to the short system hostname when neither is available" do
      name = Reporter.hostname(fn _ -> nil end, fn _ -> {:error, :enoent} end)
      assert name =~ ~r/\A[A-Za-z0-9_.\-]{1,64}\z/
    end

    test "sanitises and caps at 64 characters" do
      assert Reporter.hostname(fn _ -> "a b" end, fn _ -> {:error, :enoent} end) == "a_b"
      long = String.duplicate("a", 100)

      assert Reporter.hostname(fn _ -> long end, fn _ -> {:error, :enoent} end) |> String.length() ==
               64
    end
  end
end
