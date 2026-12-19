defmodule UpstatePhoenix.LiveViewTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.{Actions, Errors, LiveView, Reporter}
  alias UpstatePhoenix.Trace.Steps

  @secret "live-view-test-secret-0123456789abcdef"
  @token "uph_test_token_0123456789"

  defmodule PageLive do
  end

  defmodule CommentComponent do
  end

  defp socket(opts \\ []) do
    %{
      view: PageLive,
      transport_pid: if(Keyword.get(opts, :connected, true), do: self()),
      assigns: %{secret_assign: "hunter2-assign"}
    }
  end

  defp put_trace(rate) do
    cfg = %{
      rate: rate,
      current: {"k1", @secret},
      keys: %{"k1" => @secret},
      max_steps: 50,
      max_age: 3600
    }

    :ets.insert(:upstate_phoenix_settings, {:trace, cfg})
  end

  defp run(base, metadata, fun \\ fn -> :ok end, duration \\ 3_000_000) do
    :telemetry.execute(base ++ [:start], %{system_time: 0}, metadata)
    fun.()
    :telemetry.execute(base ++ [:stop], %{duration: duration}, metadata)
  end

  defp rows do
    :upstate_phoenix_actions
    |> :ets.tab2list()
    |> Enum.reject(&match?({{:names, _}, _}, &1))
    |> Enum.map(fn row -> {elem(row, 0) |> elem(1), elem(row, 1), elem(row, 2)} end)
  end

  defp event(name \\ "save", socket \\ socket()) do
    %{socket: socket, event: name, params: %{"password" => "hunter2-param"}, uri: "https://x/y"}
  end

  @event [:phoenix, :live_view, :handle_event]

  setup do
    Actions.reset()
    Steps.clear()
    Process.delete(:upstate_trace_ctx)
    Process.delete(:upstate_phoenix_action_db)
    Application.put_env(:upstate_phoenix, :token, @token)
    Application.put_env(:upstate_phoenix, :errors, true)
    put_trace(0.0)
    Actions.attach([UpstatePhoenix.TestRepo])

    on_exit(fn ->
      :ets.insert(:upstate_phoenix_settings, {:trace, :off})
      Actions.reset()
      Steps.clear()
      Process.delete(:upstate_phoenix_action_db)
      Errors.detach()

      for key <- [:token, :errors, :reports_transport],
          do: Application.delete_env(:upstate_phoenix, key)
    end)

    :ok
  end

  describe "names" do
    test "callbacks, events and components" do
      c = socket()
      assert LiveView.name([:phoenix, :live_view, :mount], %{socket: c}) == name("#mount")

      assert LiveView.name([:phoenix, :live_view, :handle_params], %{socket: c}) ==
               name("#handle_params")

      assert LiveView.name(@event, event()) == name("#handle_event:save")

      assert LiveView.name([:phoenix, :live_component, :handle_event], %{
               socket: c,
               component: CommentComponent,
               event: "delete"
             }) == "UpstatePhoenix.LiveViewTest.CommentComponent#handle_event:delete"
    end

    test "a disconnected socket has no name" do
      assert LiveView.name([:phoenix, :live_view, :mount], %{socket: socket(connected: false)}) ==
               nil
    end

    test "event names are sanitised and bounded" do
      long = LiveView.name(@event, event(String.duplicate("a b", 100)))
      refute long =~ " "
      assert byte_size(long) <= 200
    end

    defp name(suffix), do: "UpstatePhoenix.LiveViewTest.PageLive" <> suffix
  end

  describe "timings" do
    test "a connected event is counted under its name; params and assigns are not stored" do
      run(@event, event())
      run(@event, event())
      assert [{"UpstatePhoenix.LiveViewTest.PageLive#handle_event:save", 2, 0}] = rows()
      refute inspect(:ets.tab2list(:upstate_phoenix_actions)) =~ "hunter2"
    end

    test "mount and handle_params are counted when connected" do
      run([:phoenix, :live_view, :mount], %{socket: socket(), params: %{}})
      run([:phoenix, :live_view, :handle_params], %{socket: socket(), params: %{}})
      names = rows() |> Enum.map(&elem(&1, 0)) |> Enum.sort()
      assert names == [name("#handle_params"), name("#mount")]
    end

    test "a live component event is counted under the component" do
      run([:phoenix, :live_component, :handle_event], %{
        socket: socket(),
        component: CommentComponent,
        event: "delete",
        params: %{}
      })

      assert [{"UpstatePhoenix.LiveViewTest.CommentComponent#handle_event:delete", 1, 0}] =
               rows()
    end

    test "the disconnected mount is not counted" do
      run([:phoenix, :live_view, :mount], %{socket: socket(connected: false), params: %{}})
      run([:phoenix, :live_view, :handle_params], %{socket: socket(connected: false)})
      assert rows() == []
    end

    test "an exception counts as an error" do
      :telemetry.execute(@event ++ [:start], %{system_time: 0}, event())

      :telemetry.execute(
        @event ++ [:exception],
        %{duration: 1_000_000},
        Map.merge(event(), %{kind: :error, reason: %RuntimeError{message: "x"}, stacktrace: []})
      )

      assert [{_, 1, 1}] = rows()
    end

    test "a request frame in the process is left alone" do
      Process.put(:upstate_phoenix_action_db, %{key: 123, depth: 1, db_us: 0, name: nil})
      run(@event, event())
      assert rows() == []
      assert %{key: 123} = Process.get(:upstate_phoenix_action_db)
    end
  end

  describe "traces" do
    test "queries run in the callback attach to its entry" do
      Ecto.Adapters.SQL.Sandbox.checkout(UpstatePhoenix.TestRepo)
      put_trace(1.0)

      run(@event, event(), fn ->
        Ecto.Adapters.SQL.query!(UpstatePhoenix.TestRepo, "SELECT 1 WHERE 'hush' = 'hush'", [])
      end)

      steps = Steps.take()
      root = Enum.find(steps, &(&1["kind"] == "request"))
      query = Enum.find(steps, &(&1["kind"] == "query"))
      assert root["name"] == name("#handle_event:save")
      assert query["parent_span_id"] == root["span_id"]
      refute Jason.encode!(steps) =~ "hush"
      refute Jason.encode!(steps) =~ "hunter2"
      Ecto.Adapters.SQL.Sandbox.checkin(UpstatePhoenix.TestRepo)
    end

    test "each callback is its own trace" do
      put_trace(1.0)
      run(@event, event())
      run(@event, event())
      roots = Steps.take() |> Enum.filter(&(&1["kind"] == "request"))
      assert [a, b] = roots
      assert a["request_id"] != b["request_id"]
    end

    test "a logger request id kept in the process does not merge callbacks" do
      put_trace(1.0)
      Logger.metadata(request_id: "kept-for-the-whole-socket")
      run(@event, event())
      run(@event, event())
      roots = Steps.take() |> Enum.filter(&(&1["kind"] == "request"))
      assert [a, b] = roots
      assert a["request_id"] != b["request_id"]
      refute "kept-for-the-whole-socket" in [a["request_id"], b["request_id"]]
    after
      Logger.metadata(request_id: nil)
    end

    test "an untraced callback leaves no context behind" do
      run(@event, event())
      assert Steps.take() == []
      assert Process.get(:upstate_trace_ctx) == nil
    end
  end

  describe "errors" do
    setup do
      test = self()
      :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, Reporter)
      {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, Reporter)
      _ = Reporter.state()

      Application.put_env(:upstate_phoenix, :reports_transport, fn _url, _headers, wire ->
        send(test, {:wire, :zlib.gunzip(wire)})
        {:ok, 202, nil, nil}
      end)

      Errors.attach()
      :ok
    end

    defp raise_in_event(base, metadata) do
      {exception, stack} =
        try do
          raise "live boom"
        rescue
          e -> {e, __STACKTRACE__}
        end

      :telemetry.execute(
        base ++ [:exception],
        %{duration: 1_000},
        Map.merge(metadata, %{
          kind: :error,
          reason: exception,
          stacktrace: stack
        })
      )
    end

    test "a LiveView exception is reported as a request error with a named context" do
      raise_in_event(@event, event())
      :ok = Reporter.flush()
      assert_receive {:wire, json}, 1_000
      body = UpstatePhoenix.JSON.decode(json) |> elem(1)

      assert [%{"kind" => "request", "class" => "RuntimeError", "message" => "live boom"} = item] =
               body["errors"]

      assert item["context"]["controller_action"] == name("#handle_event:save")
      refute json =~ "hunter2"
    end

    test "a component exception and a disconnected one" do
      raise_in_event(
        [:phoenix, :live_component, :handle_event],
        %{socket: socket(), component: CommentComponent, event: "delete"}
      )

      raise_in_event(
        [:phoenix, :live_view, :mount],
        %{socket: socket(connected: false)}
      )

      :ok = Reporter.flush()
      assert_receive {:wire, json}, 1_000
      body = UpstatePhoenix.JSON.decode(json) |> elem(1)

      assert [%{"context" => %{"controller_action" => action}}] = body["errors"]
      assert action == "UpstatePhoenix.LiveViewTest.CommentComponent#handle_event:delete"
    end
  end
end
