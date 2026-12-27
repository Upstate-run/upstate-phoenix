defmodule UpstatePhoenix.RequestsTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.{Actions, Reporter, Requests, Settings}

  setup do
    previous = Application.get_env(:upstate_phoenix, :token)
    Application.put_env(:upstate_phoenix, :token, "test-token")
    Application.put_env(:upstate_phoenix, :errors, true)
    :ets.insert(:upstate_phoenix_settings, {:requests, true})
    Requests.reset()

    on_exit(fn ->
      if previous,
        do: Application.put_env(:upstate_phoenix, :token, previous),
        else: Application.delete_env(:upstate_phoenix, :token)

      Application.delete_env(:upstate_phoenix, :errors)
      :ets.insert(:upstate_phoenix_settings, {:requests, false})
      Requests.reset()
    end)

    :ok
  end

  @minute 1_800_000_000
  @later @minute + 60

  test "counts concurrent requests without losing any" do
    1..2_000
    |> Task.async_stream(
      fn n ->
        Requests.record("GET", "/posts/:id", "/posts/#{n}", 7, rem(n, 100) == 0, @minute)
      end,
      max_concurrency: 50
    )
    |> Stream.run()

    assert {%{"schema" => 1, "minutes" => [minute]}, cursor} = Requests.section(@later)
    assert %{"count" => 2_000, "errors" => 20, "duration_buckets" => [0, 2_000 | _]} = minute

    assert [%{"route" => "GET /posts/:id", "count" => 2_000, "errors" => 20}] = minute["routes"]
    :ok = Requests.settle(cursor)
    assert {nil, nil} = Requests.section(@later)
  end

  test "sends the 30 busiest routes, and keeps memory bounded" do
    for n <- 1..500 do
      Requests.record("GET", "/r#{n}/:id", "/r#{n}/1", 1, false, @minute)
    end

    assert {%{"minutes" => [minute]}, _} = Requests.section(@later)
    assert minute["count"] == 500
    assert length(minute["routes"]) == 30
    # 200 routes, the total and the route counter.
    assert :ets.info(:upstate_phoenix_requests, :size) == 202
  end

  test "drops old minutes, health checks and anything that is not a pattern" do
    Requests.record("GET", "/old", "/old", 1, false, @minute - 3_600)
    Requests.record("GET", "/up", "/up", 1, false, @minute)
    Requests.record("GET", "/bad path?x=1", "/bad", 1, false, @minute)
    Requests.prune(@later)

    assert {%{"minutes" => [%{"count" => 1, "routes" => []}]}, _} = Requests.section(@later)
  end

  test "the minute still running is not sent" do
    Requests.record("GET", "/", "/", 1, false, @minute)
    assert {nil, nil} = Requests.section(@minute + 1)
  end

  test "nothing is counted unless Upstate asks" do
    :ets.insert(:upstate_phoenix_settings, {:requests, false})
    Requests.record("GET", "/", "/", 1, false, @minute)
    assert :ets.info(:upstate_phoenix_requests, :size) == 0

    refute Settings.requests_from(~s({"errors":"counts"}))
    refute Settings.requests_from(~s({"errors":"off","requests":true}))
    assert Settings.requests_from(~s({"errors":"counts","requests":true}))
  end

  test "a routed request is counted by its pattern, not its path" do
    conn = Plug.Test.conn("POST", "/posts/42?token=secret")
    metadata = %{conn: %{conn | status: 500}, route: "/posts/:id", plug: MyController}
    Actions.handle_dispatch([:phoenix, :router_dispatch, :start], %{}, metadata, nil)

    Actions.handle_dispatch(
      [:phoenix, :router_dispatch, :stop],
      %{duration: System.convert_time_unit(30, :millisecond, :native)},
      metadata,
      nil
    )

    now = System.os_time(:second) + 60
    assert {%{"minutes" => [minute]}, _} = Requests.section(now)
    assert [%{"route" => "POST /posts/:id", "count" => 1, "errors" => 1}] = minute["routes"]
  end

  test "every forward keeps its prefix, however deeply it is nested" do
    conn = Plug.Test.conn("GET", "/api/admin/posts/42")
    levels = ["/api/*path", "/admin/*path", "/posts/:id"]
    dispatches = Enum.map(levels, &%{conn: %{conn | status: 200}, route: &1, plug: MyController})

    for metadata <- dispatches do
      Actions.handle_dispatch([:phoenix, :router_dispatch, :start], %{}, metadata, nil)
    end

    for metadata <- Enum.reverse(dispatches) do
      Actions.handle_dispatch([:phoenix, :router_dispatch, :stop], %{duration: 1}, metadata, nil)
    end

    assert {%{"minutes" => [minute]}, _} = Requests.section(System.os_time(:second) + 60)
    assert [%{"route" => "GET /api/admin/posts/:id", "count" => 1}] = minute["routes"]
  end

  test "a raise in a router pipeline is counted once, from the rendered error page" do
    conn = Plug.Test.conn("GET", "/posts/42")
    metadata = %{conn: conn, route: "/posts/:id", plug: MyController}
    start = %{system_time: System.system_time()}
    Actions.handle_dispatch([:phoenix, :router_dispatch, :start], start, metadata, nil)

    rendered = %{conn: conn, status: 500, kind: :error, reason: %RuntimeError{}}
    Actions.handle_dispatch([:phoenix, :error_rendered], %{duration: 1}, rendered, nil)
    # A second page for the same request, or one with no dispatch behind it, adds nothing.
    Actions.handle_dispatch([:phoenix, :error_rendered], %{duration: 1}, rendered, nil)

    assert {%{"minutes" => [minute]}, _} = Requests.section(System.os_time(:second) + 60)
    assert %{"count" => 1, "errors" => 1} = minute
    assert [%{"route" => "GET /posts/:id", "errors" => 1}] = minute["routes"]
  end

  test "a raise in a forwarded router's pipeline counts against the inner route" do
    conn = Plug.Test.conn("GET", "/api/posts/42")
    start = %{system_time: System.system_time()}

    for route <- ["/api/*path", "/posts/:id"] do
      metadata = %{conn: conn, route: route, plug: MyController}
      Actions.handle_dispatch([:phoenix, :router_dispatch, :start], start, metadata, nil)
    end

    rendered = %{conn: conn, status: 500, kind: :error, reason: %RuntimeError{}}
    Actions.handle_dispatch([:phoenix, :error_rendered], %{duration: 1}, rendered, nil)

    assert {%{"minutes" => [minute]}, _} = Requests.section(System.os_time(:second) + 60)
    assert [%{"route" => "GET /api/posts/:id", "errors" => 1}] = minute["routes"]
  end

  test "an error page after a finished dispatch is not counted again" do
    conn = Plug.Test.conn("GET", "/posts/42")
    metadata = %{conn: %{conn | status: 200}, route: "/posts/:id", plug: MyController}
    start = %{system_time: System.system_time()}
    Actions.handle_dispatch([:phoenix, :router_dispatch, :start], start, metadata, nil)
    Actions.handle_dispatch([:phoenix, :router_dispatch, :stop], %{duration: 1}, metadata, nil)

    rendered = %{conn: conn, status: 500, kind: :error, reason: %RuntimeError{}}
    Actions.handle_dispatch([:phoenix, :error_rendered], %{duration: 1}, rendered, nil)

    assert {%{"minutes" => [%{"count" => 1, "errors" => 0}]}, _} =
             Requests.section(System.os_time(:second) + 60)
  end

  test "the rendered error page event is listened to" do
    Actions.attach()

    assert Enum.any?(
             :telemetry.list_handlers([:phoenix, :error_rendered]),
             &(&1.id == "upstate-phoenix-actions-dispatch")
           )
  end

  test "a restarted reporter neither resends accepted minutes nor renames unanswered ones" do
    test = self()
    {:ok, answers} = Agent.start_link(fn -> [] end)

    Application.put_env(:upstate_phoenix, :role, "web")

    Application.put_env(:upstate_phoenix, :reports_transport, fn _url, _headers, wire ->
      send(test, {:batch, :zlib.gunzip(wire)})

      Agent.get_and_update(answers, fn
        [next | rest] -> {next, rest}
        [] -> {{:ok, 202, nil, nil}, []}
      end)
    end)

    on_exit(fn ->
      for key <- [:role, :reports_transport],
          do: Application.delete_env(:upstate_phoenix, key)
    end)

    restart = fn ->
      :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, Reporter)
      {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, Reporter)
    end

    sent = fn ->
      :ok = Reporter.flush()
      assert_receive {:batch, json}
      {:ok, body} = UpstatePhoenix.JSON.decode(json)
      body
    end

    restart.()
    now = System.os_time(:second)
    Requests.record("GET", "/", "/", 1, false, now - 180)
    assert %{"requests" => %{"minutes" => [_]}} = sent.()

    restart.()
    :ok = Reporter.flush()
    refute_receive {:batch, _}, 50

    Requests.record("GET", "/", "/", 1, false, now - 90)
    Agent.update(answers, fn _ -> [{:error, :timeout}] end)
    %{"batch_id" => id, "requests" => section} = sent.()

    restart.()
    assert %{"batch_id" => ^id, "requests" => ^section, "errors" => []} = sent.()

    restart.()
    :ok = Reporter.flush()
    refute_receive {:batch, _}, 50
  end

  test "a request running through an off and on again is not counted" do
    conn = Plug.Test.conn("GET", "/posts/42")
    metadata = %{conn: %{conn | status: 200}, route: "/posts/:id", plug: MyController}
    Actions.handle_dispatch([:phoenix, :router_dispatch, :start], %{}, metadata, nil)
    began = Requests.generation()
    Requests.reset()
    Actions.handle_dispatch([:phoenix, :router_dispatch, :stop], %{duration: 1}, metadata, nil)
    # The same for a write that lands after the clear it raced.
    Requests.record("GET", "/", "/", 1, false, System.os_time(:second), began)

    assert {nil, nil} = Requests.section(System.os_time(:second) + 60)
    assert :ets.info(:upstate_phoenix_requests, :size) == 0
  end

  test "a batch waiting for a retry is not sent after an off and on again" do
    test = self()
    {:ok, answers} = Agent.start_link(fn -> [{:error, :timeout}] end)
    Application.put_env(:upstate_phoenix, :role, "web")

    Application.put_env(:upstate_phoenix, :reports_transport, fn _url, _headers, wire ->
      send(test, {:batch, :zlib.gunzip(wire)})

      Agent.get_and_update(answers, fn
        [next | rest] -> {next, rest}
        [] -> {{:ok, 202, nil, nil}, []}
      end)
    end)

    on_exit(fn ->
      for key <- [:role, :reports_transport],
          do: Application.delete_env(:upstate_phoenix, key)
    end)

    :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, Reporter)
    {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, Reporter)

    Requests.record("GET", "/", "/", 1, false, System.os_time(:second) - 90)
    :ok = Reporter.flush()
    assert_receive {:batch, first}
    assert first =~ ~s("requests")

    # Off and on again while it waits.
    Requests.reset()
    :sys.replace_state(Reporter, &%{&1 | not_before: nil})
    :ok = Reporter.flush()
    refute_receive {:batch, _}, 50
    assert Requests.claimed() == nil
  end

  test "the section rides in the report payload" do
    Requests.record("GET", "/", "/", 1, false, @minute)
    {section, _} = Requests.section(@later)

    payload = Reporter.payload(%{errors: [], job_runs: [], dropped: 0, requests: section})
    assert payload["requests"] == section

    refute Map.has_key?(
             Reporter.payload(%{errors: [], job_runs: [], dropped: 0, requests: nil}),
             "requests"
           )
  end
end
