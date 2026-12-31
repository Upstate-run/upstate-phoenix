defmodule UpstatePhoenix.StartupTest do
  @moduledoc "Errors from before Upstate has said whether error reporting is on."
  use ExUnit.Case, async: false

  alias UpstatePhoenix.{JSON, Reporter, Settings}

  setup do
    test = self()
    {:ok, answer} = Agent.start_link(fn -> {:ok, 200, ~s({"errors":"details"})} end)
    on_exit(fn -> if Process.alive?(answer), do: Agent.stop(answer) end)

    Application.put_env(:upstate_phoenix, :token, "uph_test_token_0123456789")

    Application.put_env(:upstate_phoenix, :settings_transport, fn _url, _headers ->
      Agent.get(answer, & &1)
    end)

    Application.put_env(:upstate_phoenix, :reports_transport, fn _url, _headers, wire ->
      {:ok, body} = wire |> :zlib.gunzip() |> JSON.decode()
      send(test, {:report, body})
      {:ok, 202, nil, nil}
    end)

    # The first check is made by the test (`check_now/0`), not the timer.
    Application.put_env(:upstate_phoenix, :settings_first_check_ms, 600_000)

    on_exit(fn ->
      for key <- [
            :token,
            :settings_transport,
            :reports_transport,
            :settings_first_check_ms,
            :settings_hold_ms
          ],
          do: Application.delete_env(:upstate_phoenix, key)

      restart()
    end)

    restart()
    {:ok, answer: answer}
  end

  defp restart do
    for child <- [Reporter, Settings],
        do: :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, child)

    for child <- [Settings, Reporter],
        do: {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, child)

    # The handlers are attached after `init/1` returns.
    settle()
  end

  defp router_error(message) do
    :telemetry.execute([:phoenix, :router_dispatch, :exception], %{}, %{
      kind: :error,
      reason: %RuntimeError{message: message},
      stacktrace: [],
      route: "/boot"
    })
  end

  defp item(message),
    do: %{
      "kind" => "job",
      "class" => "E",
      "message" => message,
      "at" => "2026-12-22T10:00:00Z"
    }

  # Returns once the reporter has handled everything sent to it before.
  defp settle, do: :sys.get_state(Reporter)

  defp held, do: settle().held.items

  test "an error before the first answer is held, scrubbed, and sent once Upstate says on" do
    router_error("boot token=hunter2")
    router_error("boot again")

    assert length(held()) == 2
    assert Reporter.state().queued == 0
    :ok = Reporter.flush()
    refute_receive {:report, _}, 50

    :ok = Settings.check_now()

    assert_receive {:report, %{"errors" => [first, second]}}
    assert first["message"] == "boot token=[FILTERED]"
    assert second["message"] == "boot again"
    assert held() == []
  end

  test "an Oban job that fails before the first answer is held" do
    job = %{worker: "MyApp.BootWorker", unsaved_error: nil, meta: %{}, attempt: 1, id: 1}

    :telemetry.execute([:oban, :job, :exception], %{}, %{
      job: job,
      kind: :error,
      reason: %RuntimeError{message: "boot job"},
      stacktrace: []
    })

    assert length(held()) == 1
  end

  for {name, result} <- [
        off: {:ok, 200, ~s({"errors":"off"})},
        refused: {:ok, 401, ""}
      ] do
    test "held errors are thrown away when the answer is #{name}", ctx do
      router_error("early")
      assert length(held()) == 1

      Agent.update(ctx.answer, fn _ -> unquote(Macro.escape(result)) end)
      :ok = Settings.check_now()
      assert held() == []

      router_error("while off")
      assert held() == []

      Agent.update(ctx.answer, fn _ -> {:ok, 200, ~s({"errors":"details"})} end)
      :ok = Settings.check_now()
      :ok = Reporter.flush()
      refute_receive {:report, _}, 50
    end
  end

  defp outcome(run_id),
    do: %{
      "run_id" => run_id,
      "outcome" => "recovered",
      "attempt" => 2,
      "at" => "2026-12-22T10:00:00Z"
    }

  test "job outcomes wait for the answer with the held errors" do
    router_error("early")
    Reporter.job_outcome(outcome("oban-1"))
    # The tick while nothing may be sent yet.
    send(Reporter, :tick)
    :ok = Reporter.flush()
    refute_receive {:report, _}, 50

    :ok = Settings.check_now()

    assert_receive {:report, %{"errors" => [_], "job_outcomes" => [%{"run_id" => "oban-1"}]}}
  end

  test "a job outcome alone is sent after the answer" do
    Reporter.job_outcome(outcome("oban-1"))
    send(Reporter, :tick)
    :ok = Settings.check_now()
    :ok = Reporter.flush()

    assert_receive {:report, %{"job_outcomes" => [%{"run_id" => "oban-1"}]}}
  end

  test "held job outcomes are thrown away on an off answer", ctx do
    Reporter.job_outcome(outcome("oban-1"))
    Agent.update(ctx.answer, fn _ -> {:ok, 200, ~s({"errors":"off"})} end)
    :ok = Settings.check_now()
    Agent.update(ctx.answer, fn _ -> {:ok, 200, ~s({"errors":"details"})} end)
    :ok = Settings.check_now()
    :ok = Reporter.flush()

    refute_receive {:report, _}, 50
  end

  test "held job outcomes are thrown away when the answer is not known in time" do
    Application.put_env(:upstate_phoenix, :settings_hold_ms, 100)
    restart()

    :erlang.trace(Process.whereis(Reporter), true, [:receive])
    Reporter.job_outcome(outcome("oban-1"))
    assert_receive {:trace, _, :receive, :expire_held}, 10_000

    :ok = Settings.check_now()
    :ok = Reporter.flush()
    refute_receive {:report, _}, 50
  end

  test "a failed check keeps them until a later one answers", ctx do
    router_error("early")
    Agent.update(ctx.answer, fn _ -> {:ok, 503, ""} end)
    :ok = Settings.check_now()
    assert length(held()) == 1
    refute_receive {:report, _}, 50

    Agent.update(ctx.answer, fn _ -> {:ok, 200, ~s({"errors":"counts"})} end)
    :ok = Settings.check_now()
    assert_receive {:report, %{"errors" => [_]}}
  end

  test "they are dropped when the answer is not known in time" do
    Application.put_env(:upstate_phoenix, :settings_hold_ms, 100)
    restart()

    router_error("early")
    assert length(held()) == 1
    :erlang.trace(Process.whereis(Reporter), true, [:receive])
    assert_receive {:trace, _, :receive, :expire_held}, 10_000
    assert held() == []

    router_error("late")
    assert held() == []

    :ok = Settings.check_now()
    :ok = Reporter.flush()
    refute_receive {:report, _}, 50
  end

  test "the buffer is small: 20 errors, repeats counted, the rest reported as dropped" do
    for n <- 1..25, do: Reporter.report(item("error #{n}"))
    Reporter.report(item("error 1"))
    assert length(held()) == 20

    :ok = Settings.check_now()
    assert_receive {:report, %{"errors" => errors, "dropped" => %{"errors" => 5}}}
    assert length(errors) == 20
    assert hd(errors)["count"] == 2
  end

  test "over the minute limit a held repeat is counted and a new error is dropped" do
    Reporter.report(item("first"))
    GenServer.cast(Reporter, {:report_over_cap, item("first")})
    GenServer.cast(Reporter, {:report_over_cap, item("over the limit")})
    assert length(held()) == 1

    :ok = Settings.check_now()
    assert_receive {:report, %{"errors" => [error], "dropped" => %{"errors" => 1}}}
    assert error["count"] == 2
  end

  test "a full buffer counts another run of a held error on the one kept without a run" do
    run = fn id -> Map.put(item("same"), "context", %{"run_id" => id}) end
    Reporter.report(run.("oban-1"))
    Reporter.report(run.("oban-2"))
    for n <- 1..18, do: Reporter.report(item("error #{n}"))
    for n <- 3..5, do: Reporter.report(run.("oban-#{n}"))

    :ok = Settings.check_now()
    assert_receive {:report, %{"errors" => errors} = body}
    counts = for %{"message" => "same"} = error <- errors, do: error["count"] || 1
    assert Enum.sum(counts) == 5
    assert body["dropped"]["errors"] == 0
  end

  test "an outcome reported once reporting is off is not sent when it is on again", ctx do
    Agent.update(ctx.answer, fn _ -> {:ok, 200, ~s({"errors":"off"})} end)
    :ok = Settings.check_now()
    Reporter.job_outcome(outcome("oban-1"))
    settle()
    Agent.update(ctx.answer, fn _ -> {:ok, 200, ~s({"errors":"details"})} end)
    :ok = Settings.check_now()
    :ok = Reporter.flush()

    refute_receive {:report, _}, 50
  end

  test "the buffer is at most 64 KB" do
    for n <- 1..20, do: Reporter.report(item("#{n} " <> String.duplicate("m", 8_000)))

    state = settle()
    assert length(state.held.items) in 1..19
    assert state.held.bytes <= 64 * 1024
  end

  test "an app that forces errors on or off holds nothing" do
    Application.put_env(:upstate_phoenix, :errors, false)
    on_exit(fn -> Application.delete_env(:upstate_phoenix, :errors) end)
    restart()
    router_error("off in the app")
    assert held() == []

    Application.put_env(:upstate_phoenix, :errors, true)
    restart()
    router_error("forced on")
    assert held() == []
    assert Reporter.state().queued == 1
  end
end
