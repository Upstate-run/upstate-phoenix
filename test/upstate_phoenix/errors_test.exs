defmodule UpstatePhoenix.ErrorsTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.Errors

  defp raised(fun) do
    fun.()
  rescue
    exception -> {exception, __STACKTRACE__}
  end

  test "builds a scrubbed item with frames and context" do
    {exception, stack} =
      raised(fn ->
        raise ArgumentError, "bad password=hunter2 for " <> "bob" <> "@" <> "example.com"
      end)

    item =
      Errors.build(:request, :error, exception, stack, [:upstate_phoenix], %{
        "route" => "/posts/:id",
        "status" => 500
      })

    assert item["kind"] == "request"
    assert item["class"] == "ArgumentError"
    refute item["message"] =~ "hunter2"
    refute item["message"] =~ "bob@"
    assert item["at"] =~ ~r/\A\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ\z/
    assert item["context"] == %{"route" => "/posts/:id", "status" => 500}

    assert [first | _] = item["frames"]
    assert is_boolean(first["in_app"])
    assert byte_size(first["path"]) in 1..200
    assert length(item["frames"]) <= 40
    refute inspect(item["frames"]) =~ File.cwd!()
  end

  test "collapses dependency frames to gem:<app>" do
    stack = [{Plug.Conn, :send_resp, 3, [file: ~c"/x/deps/plug/lib/plug/conn.ex", line: 10]}]
    assert [%{"path" => "gem:plug", "in_app" => false, "line" => 10}] = Errors.frames(stack, [])
  end

  test "marks frames of the configured app as in_app with a relative path" do
    stack = [
      {UpstatePhoenix.Errors, :build, 7, [file: ~c"lib/upstate_phoenix/errors.ex", line: 3]}
    ]

    assert [%{"in_app" => true, "path" => "lib/upstate_phoenix/errors.ex"}] =
             Errors.frames(stack, [:upstate_phoenix])
  end

  test "exits and throws are classed by kind" do
    assert %{"class" => "exit", "message" => msg} = Errors.build(:job, :exit, :shutdown, [])
    assert msg =~ "shutdown"
    assert %{"kind" => "job"} = Errors.build(:job, :throw, :oops, [])
  end

  test "the user agent is classified, never sent raw" do
    conn =
      Plug.Test.conn(:get, "/") |> Plug.Conn.put_req_header("user-agent", "Mozilla/5.0 (iPhone)")

    assert Errors.user_agent_class(conn) == "mobile"
    bot = Plug.Test.conn(:get, "/") |> Plug.Conn.put_req_header("user-agent", "Googlebot/2.1")
    assert Errors.user_agent_class(bot) == "bot"
    assert Errors.user_agent_class(Plug.Test.conn(:get, "/")) == "none"
  end

  describe "handlers" do
    setup do
      test = self()
      :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, UpstatePhoenix.Reporter)
      {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, UpstatePhoenix.Reporter)
      _ = UpstatePhoenix.Reporter.state()

      Application.put_env(:upstate_phoenix, :errors, true)
      Application.put_env(:upstate_phoenix, :token, "uph_test_token_0123456789")

      Application.put_env(:upstate_phoenix, :reports_transport, fn _url, _headers, wire ->
        send(test, {:wire, :zlib.gunzip(wire)})
        {:ok, 202, nil, nil}
      end)

      on_exit(fn ->
        for key <- [:errors, :token, :reports_transport],
            do: Application.delete_env(:upstate_phoenix, key)

        Errors.detach()
      end)

      Errors.attach()
      :ok
    end

    defp wait_flush(expected \\ 1) do
      :ok = UpstatePhoenix.Reporter.flush()
      assert_receive {:wire, json}, 1_000
      body = UpstatePhoenix.JSON.decode(json) |> elem(1)
      assert length(body["errors"]) >= expected
      body
    end

    test "a 500 router exception is reported; a 404 is not" do
      {exception, stack} = raised(fn -> raise "boom" end)

      meta = %{
        kind: :error,
        reason: exception,
        stacktrace: stack,
        route: "/a/:id",
        conn: Plug.Test.conn(:get, "/a/1")
      }

      :telemetry.execute([:phoenix, :router_dispatch, :exception], %{}, meta)

      {missing, mstack} = raised(fn -> raise Plug.Conn.InvalidQueryError, "x" end)

      :telemetry.execute([:phoenix, :router_dispatch, :exception], %{}, %{
        meta
        | reason: missing,
          stacktrace: mstack
      })

      body = wait_flush()

      assert [%{"kind" => "request", "class" => "RuntimeError", "message" => "boom"} = item] =
               body["errors"]

      assert item["context"]["route"] == "/a/:id"
      assert item["context"]["method"] == "GET"
      assert body["schema"] == 1
    end

    test "a no-id request that raises reports the id its trace generated" do
      :ets.insert(
        :upstate_phoenix_settings,
        {:trace,
         %{rate: 1.0, current: {"k1", "s"}, keys: %{"k1" => "s"}, max_steps: 50, max_age: 3600}}
      )

      on_exit(fn -> :ets.insert(:upstate_phoenix_settings, {:trace, :off}) end)
      Logger.metadata(request_id: nil)
      conn = Plug.Test.conn(:get, "/a/1")
      UpstatePhoenix.Trace.begin_request(%{conn: conn})
      rid = UpstatePhoenix.Trace.request_id()
      assert is_binary(rid)
      UpstatePhoenix.Trace.finish_request(%{name: "A#show"}, 1_000, true, false)

      {exception, stack} = raised(fn -> raise "boom" end)

      :telemetry.execute([:phoenix, :router_dispatch, :exception], %{}, %{
        kind: :error,
        reason: exception,
        stacktrace: stack,
        route: "/a/:id",
        conn: conn
      })

      assert [item] = wait_flush()["errors"]
      assert item["context"]["request_id"] == rid
      assert Plug.Conn.get_req_header(conn, "x-request-id") == []
    end

    test "a later no-id request with tracing off does not reuse the earlier generated id" do
      :ets.insert(
        :upstate_phoenix_settings,
        {:trace,
         %{rate: 1.0, current: {"k1", "s"}, keys: %{"k1" => "s"}, max_steps: 50, max_age: 3600}}
      )

      on_exit(fn -> :ets.insert(:upstate_phoenix_settings, {:trace, :off}) end)
      Logger.metadata(request_id: nil)
      first = Plug.Test.conn(:get, "/a/1")
      UpstatePhoenix.Trace.begin_request(%{conn: first})
      assert is_binary(UpstatePhoenix.Trace.request_id_of(first))
      UpstatePhoenix.Trace.finish_request(%{name: "A#show"}, 1_000, true, false)

      :ets.insert(:upstate_phoenix_settings, {:trace, :off})
      second = Plug.Test.conn(:get, "/a/2")
      UpstatePhoenix.Trace.begin_request(%{conn: second})
      assert UpstatePhoenix.Trace.request_id_of(second) == nil
    end

    test "an Oban exception reports the worker, never args or queue" do
      {exception, stack} = raised(fn -> raise "job failed token=abc" end)
      job = %{worker: "Elixir.MyApp.Workers.Mail", args: %{"password" => "x"}, queue: "mailers"}

      :telemetry.execute([:oban, :job, :exception], %{duration: 1, queue_time: 5_000_000}, %{
        job: job,
        kind: :error,
        reason: exception,
        stacktrace: stack,
        state: :failure
      })

      body = wait_flush()
      [item] = body["errors"]
      assert item["kind"] == "job"
      assert item["context"]["worker"] == "MyApp.Workers.Mail"
      refute inspect(item) =~ "mailers"
      refute inspect(item) =~ "password"
      refute inspect(item) =~ "token=abc"
    end

    test "an exception propagating through forwarded routers is reported once" do
      {exception, stack} = raised(fn -> raise "boom" end)
      meta = %{kind: :error, reason: exception, stacktrace: stack, route: "/a/:id"}
      :telemetry.execute([:phoenix, :router_dispatch, :exception], %{}, meta)
      :telemetry.execute([:phoenix, :router_dispatch, :exception], %{}, %{meta | route: "/outer"})

      body = wait_flush()
      assert [%{"context" => %{"route" => "/a/:id"}}] = body["errors"]
    end

    test "an unprefixed Oban worker name still resolves its application" do
      {exception, stack} = raised(fn -> raise "job failed" end)

      stack = [
        {UpstatePhoenix.Errors, :build, 7, [file: ~c"lib/upstate_phoenix/errors.ex", line: 3]}
        | stack
      ]

      job = %{worker: "UpstatePhoenix.Errors", args: %{}, queue: "q"}

      :telemetry.execute([:oban, :job, :exception], %{duration: 1}, %{
        job: job,
        kind: :error,
        reason: exception,
        stacktrace: stack,
        state: :failure
      })

      body = wait_flush()

      assert [%{"frames" => [%{"in_app" => true, "path" => "lib/upstate_phoenix/errors.ex"} | _]}] =
               body["errors"]
    end

    test "a discarded job reports the exception kept in unsaved_error" do
      {exception, stack} = raised(fn -> raise ArgumentError, "real cause" end)

      job = %{
        worker: "Elixir.MyApp.Workers.Mail",
        args: %{},
        queue: "q",
        unsaved_error: %{kind: :error, reason: exception, stacktrace: stack}
      }

      :telemetry.execute([:oban, :job, :stop], %{duration: 1}, %{
        job: job,
        state: :discard,
        error: {:discard, "x"}
      })

      body = wait_flush()
      assert [%{"class" => "ArgumentError", "message" => "real cause"}] = body["errors"]
    end

    defp oban_job(extra) do
      Map.merge(
        %{
          __struct__: Oban.Job,
          meta: %{},
          id: 7,
          worker: "Shop.ChargeCard",
          args: %{"card" => "4242"},
          queue: "billing",
          attempt: 2,
          max_attempts: 5,
          errors: []
        },
        extra
      )
    end

    defp fail(job, state, metadata \\ %{}) do
      {exception, stack} = raised(fn -> raise "declined" end)

      :telemetry.execute(
        [:oban, :job, :exception],
        %{duration: 1},
        Map.merge(
          %{job: job, kind: :error, reason: exception, stacktrace: stack, state: state},
          metadata
        )
      )
    end

    defp stop(job, state, metadata \\ %{}),
      do:
        :telemetry.execute(
          [:oban, :job, :stop],
          %{duration: 1},
          Map.merge(%{job: job, state: state}, metadata)
        )

    test "a failed run that will retry names the run and its attempt, never a wait" do
      fail(oban_job(%{}), :failure)

      body = wait_flush()
      [%{"context" => context}] = body["errors"]

      assert %{"run_id" => "oban-7", "attempt" => 2, "max_attempts" => 5} = context
      refute Map.has_key?(context, "retry_in")

      refute Map.has_key?(body, "job_outcomes")
      refute inspect(body) =~ "4242"
    end

    test "a run that failed earlier and now succeeds is recovered" do
      stop(oban_job(%{attempt: 9, errors: [%{"attempt" => 8}]}), :success)

      :ok = UpstatePhoenix.Reporter.flush()
      assert_receive {:wire, json}, 1_000
      {:ok, body} = UpstatePhoenix.JSON.decode(json)

      assert [%{"run_id" => "oban-7", "outcome" => "recovered", "attempt" => 9, "at" => _}] =
               body["job_outcomes"]

      assert body["errors"] == []
    end

    test "a first success, a snoozed run and a success after a snooze say nothing" do
      stop(oban_job(%{attempt: 1}), :success)
      stop(oban_job(%{}), :snoozed)
      stop(oban_job(%{attempt: 4, meta: %{"snoozed" => 3}}), :success)
      stop(oban_job(%{errors: [%{"attempt" => 1}]}), :cancelled)

      :ok = UpstatePhoenix.Reporter.flush()
      refute_receive {:wire, _}, 200
    end

    test "a discarded run gave up, in the report that carries its error" do
      fail(oban_job(%{attempt: 5}), :discard)

      body = wait_flush()
      assert [%{"context" => context}] = body["errors"]
      refute Map.has_key?(context, "retry_in")

      assert [%{"run_id" => "oban-7", "outcome" => "gave_up", "attempt" => 5}] =
               body["job_outcomes"]
    end

    test "a discard returned by the job gave up, and another prefix has its own run ids" do
      stop(oban_job(%{}), :discard, %{error: {:discard, "no"}, conf: %{prefix: "billing"}})

      body = wait_flush()
      assert [%{"context" => %{"run_id" => "oban-billing:7"}}] = body["errors"]
      assert [%{"run_id" => "oban-billing:7", "outcome" => "gave_up"}] = body["job_outcomes"]
    end

    test "nothing is queued when the flag is off" do
      Application.put_env(:upstate_phoenix, :errors, false)
      {exception, stack} = raised(fn -> raise "boom" end)

      :telemetry.execute([:phoenix, :router_dispatch, :exception], %{}, %{
        kind: :error,
        reason: exception,
        stacktrace: stack
      })

      :ok = UpstatePhoenix.Reporter.flush()
      refute_receive {:wire, _}, 200
    end
  end
end
