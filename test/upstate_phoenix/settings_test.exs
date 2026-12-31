defmodule UpstatePhoenix.SettingsTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.{Config, Reporter, Settings}

  @token "uph_test_token_0123456789"

  setup do
    test = self()
    {:ok, answers} = Agent.start_link(fn -> [] end)
    on_exit(fn -> if Process.alive?(answers), do: Agent.stop(answers) end)

    Application.put_env(:upstate_phoenix, :token, @token)

    Application.put_env(:upstate_phoenix, :settings_transport, fn url, headers ->
      send(test, {:settings_request, url, headers})

      Agent.get_and_update(answers, fn
        [next | rest] -> {next, rest}
        [] -> {{:ok, 200, ~s({"errors":"off","check_after":300})}, []}
      end)
    end)

    Application.put_env(:upstate_phoenix, :reports_transport, fn _url, _headers, _wire ->
      {:ok, 202, nil, nil}
    end)

    on_exit(fn ->
      for key <- [
            :errors,
            :token,
            :settings_transport,
            :reports_transport,
            :settings_first_check_ms,
            :identity_after_ms
          ],
          do: Application.delete_env(:upstate_phoenix, key)

      System.delete_env("UPSTATE_ERRORS")
    end)

    # Another test may have served a request, which every later check would then declare.
    # Its rows go too: once their minute closes, they make the inferred role "web".
    UpstatePhoenix.Actions.forget_served()
    UpstatePhoenix.Actions.reset()
    # A node names itself only after a minute; these tests are about which name.
    Application.put_env(:upstate_phoenix, :identity_after_ms, 0)
    restart()
    {:ok, answers: answers}
  end

  defp restart do
    for child <- [Reporter, Settings] do
      :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, child)
    end

    for child <- [Settings, Reporter] do
      {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, child)
    end
  end

  defp answer(ctx, list), do: Agent.update(ctx.answers, fn _ -> list end)

  defp ok(mode, check_after \\ 300),
    do: {:ok, 200, ~s({"errors":"#{mode}","check_after":#{check_after}})}

  defp empty_batch, do: %{errors: [], job_runs: [], dropped: 0}

  defp item(n),
    do: %{
      "kind" => "request",
      "class" => "E#{n}",
      "message" => "m",
      "at" => "2026-12-03T10:00:00Z"
    }

  describe "the app switch" do
    test "is unset (auto) by default, forced by true or 1, off by false or 0" do
      assert Config.errors_mode() == :auto
      System.put_env("UPSTATE_ERRORS", "1")
      assert Config.errors_mode() == :on
      System.put_env("UPSTATE_ERRORS", "0")
      assert Config.errors_mode() == :off
      System.put_env("UPSTATE_ERRORS", "false")
      assert Config.errors_mode() == :off
      System.put_env("UPSTATE_ERRORS", "true")
      assert Config.errors_mode() == :on
      System.put_env("UPSTATE_ERRORS", "maybe")
      assert Config.errors_mode() == :auto
      Application.put_env(:upstate_phoenix, :errors, false)
      assert Config.errors_mode() == :off
      Application.put_env(:upstate_phoenix, :errors, true)
      assert Config.errors_mode() == :on
    end
  end

  describe "auto" do
    test "starts off: nothing is enabled until Upstate says counts or details" do
      assert Settings.mode() == :off
      refute Settings.active?()
      refute Config.errors_enabled?()
    end

    test "reads the performance answer and defaults it to off", ctx do
      assert Settings.performance() == %{breakdown: false, sampling: :off}

      answer(ctx, [
        {:ok, 200, ~s({"errors":"counts","performance":"above_p95"})},
        {:ok, 200, ~s({"errors":"counts","performance":"bogus"})},
        {:ok, 200, ~s({"errors":"details","performance":"all"})},
        {:ok, 200, ~s({"errors":"off","performance":"all"})},
        {:ok, 200, ~s({"errors":"counts"})}
      ])

      :ok = Settings.check_now()
      assert Settings.performance() == %{breakdown: true, sampling: :above_p95}

      :ok = Settings.check_now()
      assert Settings.performance() == %{breakdown: false, sampling: :off}

      :ok = Settings.check_now()
      assert Settings.performance() == %{breakdown: true, sampling: :all}

      # Pushes are rejected while Error reporting is off, so nothing is collected.
      :ok = Settings.check_now()
      assert Settings.performance() == %{breakdown: false, sampling: :off}

      :ok = Settings.check_now()
      assert Settings.performance() == %{breakdown: false, sampling: :off}
    end

    test "an app that switches performance off ignores the answer", ctx do
      Application.put_env(:upstate_phoenix, :performance, false)
      on_exit(fn -> Application.delete_env(:upstate_phoenix, :performance) end)

      answer(ctx, [
        {:ok, 200, ~s({"errors":"counts","performance":"all"})}
      ])

      :ok = Settings.check_now()
      assert Settings.performance() == %{breakdown: false, sampling: :off}
    end

    test "turn_off clears the performance answer", ctx do
      answer(ctx, [
        {:ok, 200, ~s({"errors":"counts","performance":"all"})}
      ])

      :ok = Settings.check_now()
      Settings.turn_off()
      assert Settings.performance() == %{breakdown: false, sampling: :off}
    end

    test "names the configured process on the check", ctx do
      Application.put_env(:upstate_phoenix, :role, "worker")
      on_exit(fn -> Application.delete_env(:upstate_phoenix, :role) end)
      answer(ctx, [ok("off")])

      :ok = Settings.check_now()
      assert_receive {:settings_request, url, _headers}
      assert url == "https://upstate.cloud/ingest/v1/app-reports/settings?process=worker"
    end

    test "a young node or a release eval command names no process, whatever its role", ctx do
      Application.put_env(:upstate_phoenix, :role, "migration")

      on_exit(fn ->
        Application.delete_env(:upstate_phoenix, :role)
        System.delete_env("RELEASE_COMMAND")
      end)

      answer(ctx, [ok("off"), ok("off"), ok("off")])

      {age, _} = :erlang.statistics(:wall_clock)
      Application.put_env(:upstate_phoenix, :identity_after_ms, age + 60_000)
      :ok = Settings.check_now()
      assert_receive {:settings_request, url, _headers}
      refute url =~ "process="

      Application.put_env(:upstate_phoenix, :identity_after_ms, 0)
      System.put_env("RELEASE_COMMAND", "eval")
      :ok = Settings.check_now()
      assert_receive {:settings_request, url, _headers}
      refute url =~ "process="
      # Its errors are still attributed, and count no process.
      assert %{"process" => nil, "role" => "migration"} = Reporter.payload(empty_batch())

      System.put_env("RELEASE_COMMAND", "start")
      :ok = Settings.check_now()
      assert_receive {:settings_request, url, _headers}
      assert String.ends_with?(url, "?process=migration")
    end

    test "an unconfigured node names itself web after its first request, for good", ctx do
      UpstatePhoenix.Actions.forget_served()
      on_exit(&UpstatePhoenix.Actions.forget_served/0)
      answer(ctx, [ok("off"), ok("off")])

      :ok = Settings.check_now()
      assert_receive {:settings_request, url, _headers}
      refute url =~ "process="
      assert %{"process" => nil, "role" => "job"} = Reporter.payload(empty_batch())

      UpstatePhoenix.Actions.record("PageController#show", 5, 1, false)
      # The sample window moving on does not take the declaration back.
      UpstatePhoenix.Actions.reset()

      :ok = Settings.check_now()
      assert_receive {:settings_request, url, _headers}
      assert String.ends_with?(url, "?process=web")
      assert %{"process" => "web"} = Reporter.payload(empty_batch())
    end

    test "asks with the health token as the bearer and follows the answer", ctx do
      answer(ctx, [ok("counts"), ok("details"), ok("off")])

      :ok = Settings.check_now()
      assert_receive {:settings_request, url, headers}
      assert url == "https://upstate.cloud/ingest/v1/app-reports/settings"
      assert {~c"authorization", ~c"Bearer " ++ String.to_charlist(@token)} in headers
      assert Settings.mode() == :counts
      assert Config.errors_enabled?()

      :ok = Settings.check_now()
      assert Settings.mode() == :details
      assert Config.errors_enabled?()

      :ok = Settings.check_now()
      assert Settings.mode() == :off
      refute Config.errors_enabled?()
    end

    test "the first check runs after boot in the background and never blocks boot", ctx do
      answer(ctx, [ok("counts")])
      Application.put_env(:upstate_phoenix, :settings_first_check_ms, 10)

      {time, _} = :timer.tc(fn -> restart() end)
      assert time < 2_000_000
      assert_receive {:settings_request, _url, _headers}, 2_000
      assert eventually(fn -> Settings.mode() == :counts end)
    end

    test "check_after sets the next check, clamped, with 10% jitter", ctx do
      answer(ctx, [ok("counts", 600)])
      :ok = Settings.check_now()
      assert %{check_after: 600} = Settings.state()

      answer(ctx, [ok("counts", 5)])
      :ok = Settings.check_now()
      assert %{check_after: 60} = Settings.state()

      answer(ctx, [ok("counts", 999_999)])
      :ok = Settings.check_now()
      assert %{check_after: 3_600} = Settings.state()

      for _ <- 1..200 do
        assert Settings.jitter(300) in 270..330
      end

      assert Settings.jitter(5) in 4..6
    end

    test "a failed check keeps the last answer", ctx do
      answer(ctx, [ok("counts")])
      :ok = Settings.check_now()
      assert Settings.mode() == :counts

      for failure <- [
            {:error, :timeout},
            {:ok, 500, "oops"},
            {:ok, 503, nil},
            {:ok, 429, nil},
            {:ok, 200, "not json"},
            {:ok, 200, ~s({"errors":"banana"})},
            {:ok, 200, ~s({"nothing":1})}
          ] do
        answer(ctx, [failure])
        :ok = Settings.check_now()
        assert Settings.mode() == :counts
        assert Settings.state().failures >= 1
      end

      answer(ctx, [ok("details")])
      :ok = Settings.check_now()
      assert %{mode: :details, failures: 0} = Settings.state()
    end

    test "a failed first check leaves it off", ctx do
      answer(ctx, [{:error, :econnrefused}])
      :ok = Settings.check_now()
      assert Settings.mode() == :off
      refute Config.errors_enabled?()
    end

    test "401, 403 and 404 (an old server) leave it off", ctx do
      for status <- [401, 403, 404] do
        answer(ctx, [ok("counts")])
        :ok = Settings.check_now()
        assert Settings.mode() == :counts

        answer(ctx, [{:ok, status, ~s({"error":{"code":"x"}})}])
        :ok = Settings.check_now()
        assert Settings.mode() == :off
        refute Config.errors_enabled?()
        assert %{failures: 0} = Settings.state()
      end
    end

    test "classify" do
      assert Settings.classify(200, ~s({"errors":"details","check_after":120})) ==
               {:mode, :details, 120}

      assert Settings.classify(200, ~s({"errors":"counts"})) == {:mode, :counts, 300}
      assert Settings.classify(404, "") == :rejected
      assert Settings.classify(502, "") == :failed
    end

    test "without a health token it is off and never asks", ctx do
      Application.delete_env(:upstate_phoenix, :token)
      System.delete_env("UPSTATE_HEALTH_TOKEN")
      Application.put_env(:upstate_phoenix, :settings_first_check_ms, 10)
      answer(ctx, [ok("counts")])
      restart()
      refute_receive {:settings_request, _, _}, 200
      :ok = Settings.check_now()
      refute_receive {:settings_request, _, _}, 100
      assert Settings.mode() == :off
      refute Config.errors_enabled?()
    end

    test "a push answered reporting_disabled turns it off until the next check", ctx do
      answer(ctx, [ok("counts"), ok("counts")])
      :ok = Settings.check_now()
      assert Config.errors_enabled?()

      Application.put_env(:upstate_phoenix, :reports_transport, fn _, _, _ ->
        {:ok, 403, nil, "reporting_disabled"}
      end)

      Reporter.report(item(1))
      :ok = Reporter.flush()
      assert Settings.mode() == :off
      refute Config.errors_enabled?()

      :ok = Settings.check_now()
      assert Settings.mode() == :counts
    end
  end

  describe "capture while off in Upstate" do
    test "nothing is queued until Upstate says on", ctx do
      Reporter.report(item(1))
      assert %{size: 0} = Reporter.state()

      answer(ctx, [ok("counts")])
      :ok = Settings.check_now()
      Reporter.report(item(2))
      assert %{size: 1} = Reporter.state()
    end

    test "the telemetry handlers capture nothing while off", ctx do
      metadata = %{kind: :error, reason: %RuntimeError{message: "boom"}, stacktrace: []}

      # Before the first answer an error is held (`startup_test.exs`); this is an `off` answer.
      answer(ctx, [ok("off")])
      :ok = Settings.check_now()

      UpstatePhoenix.Errors.handle_router(
        [:phoenix, :router_dispatch, :exception],
        %{},
        metadata,
        nil
      )

      assert %{size: 0} = Reporter.state()

      answer(ctx, [ok("counts")])
      :ok = Settings.check_now()

      UpstatePhoenix.Errors.handle_router(
        [:phoenix, :router_dispatch, :exception],
        %{},
        metadata,
        nil
      )

      assert %{size: 1} = Reporter.state()
    end

    test "what is queued is discarded once Upstate turns it off", ctx do
      answer(ctx, [ok("counts"), ok("off")])
      :ok = Settings.check_now()
      Reporter.report(item(1))
      assert %{size: 1} = Reporter.state()

      :ok = Settings.check_now()
      send(Process.whereis(Reporter), :tick)
      assert %{size: 0} = Reporter.state()
      assert Reporter.state().size == 0
    end
  end

  describe "reporting goes off while a report is in flight" do
    test "the next part of a split batch is not sent and nothing stays queued", ctx do
      answer(ctx, [ok("counts")])
      :ok = Settings.check_now()
      test = self()

      Application.put_env(:upstate_phoenix, :reports_transport, fn _url, _headers, _wire ->
        send(test, :sent)
        Settings.turn_off()
        {:ok, 413, nil, nil}
      end)

      Reporter.report(item(1))
      Reporter.report(item(2))
      :ok = Reporter.flush()

      assert_received :sent
      refute_received :sent
      assert %{size: 0} = Reporter.state()
    end
  end

  describe "explicit switches" do
    test "off never captures and never asks", ctx do
      Application.put_env(:upstate_phoenix, :errors, false)
      Application.put_env(:upstate_phoenix, :settings_first_check_ms, 10)
      answer(ctx, [ok("counts")])
      restart()

      refute_receive {:settings_request, _, _}, 200
      :ok = Settings.check_now()
      refute_receive {:settings_request, _, _}, 100
      refute Config.errors_enabled?()
      Reporter.report(item(1))
      assert %{size: 0} = Reporter.state()
    end

    test "on keeps its switch and asks only for the performance level", ctx do
      Application.put_env(:upstate_phoenix, :errors, true)
      Application.put_env(:upstate_phoenix, :settings_first_check_ms, 10)
      answer(ctx, [{:ok, 200, ~s({"errors":"counts","performance":"all","check_after":300})}])
      restart()

      assert_receive {:settings_request, _, _}, 5_000
      assert eventually(fn -> Settings.performance() == %{breakdown: true, sampling: :all} end)
      assert Config.errors_enabled?()
      assert Settings.mode() == :off
      Reporter.report(item(1))
      assert %{size: 1} = Reporter.state()
    end

    test "on still captures when the answer says errors are off", ctx do
      Application.put_env(:upstate_phoenix, :errors, true)
      Application.put_env(:upstate_phoenix, :settings_first_check_ms, 10)
      answer(ctx, [{:ok, 200, ~s({"errors":"off","performance":"all","check_after":300})}])
      restart()

      assert_receive {:settings_request, _, _}, 5_000
      assert eventually(fn -> Settings.state().check_after == 300 end)
      assert Settings.performance() == %{breakdown: false, sampling: :off}
      assert Config.errors_enabled?()
    end

    test "on and performance switched off in the app: nothing is collected", ctx do
      Application.put_env(:upstate_phoenix, :errors, true)
      Application.put_env(:upstate_phoenix, :performance, false)
      on_exit(fn -> Application.delete_env(:upstate_phoenix, :performance) end)
      Application.put_env(:upstate_phoenix, :settings_first_check_ms, 10)
      answer(ctx, [{:ok, 200, ~s({"errors":"counts","performance":"all","check_after":300})}])
      restart()

      assert_receive {:settings_request, _, _}, 5_000
      Process.sleep(100)
      assert Settings.performance() == %{breakdown: false, sampling: :off}
    end

    test "a forced-on app turned off in Upstate keeps its switch on a rejected answer", ctx do
      Application.put_env(:upstate_phoenix, :errors, true)
      Application.put_env(:upstate_phoenix, :settings_first_check_ms, 10)
      answer(ctx, [{:ok, 404, ""}])
      restart()

      assert_receive {:settings_request, _, _}, 5_000
      assert Config.errors_enabled?()
    end
  end

  defp eventually(fun, tries \\ 40) do
    cond do
      fun.() -> true
      tries == 0 -> false
      true -> Process.sleep(25) && eventually(fun, tries - 1)
    end
  end
end
