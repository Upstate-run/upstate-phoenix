defmodule UpstatePhoenix.RunningTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.Running

  @vars ~w(UPSTATE_ROLE UPSTATE_REVISION RELEASE_COMMAND)

  setup do
    previous = Map.new(@vars, &{&1, System.get_env(&1)})
    role = Application.get_env(:upstate_phoenix, :role)
    Application.delete_env(:upstate_phoenix, :role)
    Application.put_env(:upstate_phoenix, :identity_after_ms, 0)
    Enum.each(@vars, &System.delete_env/1)
    UpstatePhoenix.Actions.forget_served()

    on_exit(fn ->
      Application.delete_env(:upstate_phoenix, :identity_after_ms)
      if role, do: Application.put_env(:upstate_phoenix, :role, role)

      for {name, value} <- previous do
        if value, do: System.put_env(name, value), else: System.delete_env(name)
      end
    end)

    System.put_env("UPSTATE_ROLE", "worker")
    System.put_env("UPSTATE_REVISION", "4f2c9d1")
  end

  defp named, do: Map.new(Running.headers(), fn {name, value} -> {"#{name}", "#{value}"} end)

  test "the process type, version and start time" do
    assert %{
             "upstate-process" => "worker",
             "upstate-version" => "4f2c9d1",
             "upstate-booted-at" => booted
           } = named()

    assert {:ok, at, 0} = DateTime.from_iso8601(booted)
    assert DateTime.diff(DateTime.utc_now(), at) >= 0
  end

  test "nothing from a release command, whatever its role" do
    for command <- ~w(eval rpc remote) do
      System.put_env("RELEASE_COMMAND", command)
      assert Running.headers() == []
    end

    System.put_env("RELEASE_COMMAND", "start")
    assert named() != %{}
  end

  test "nothing from a node with no role that has served no request" do
    System.delete_env("UPSTATE_ROLE")
    assert Running.headers() == []
  end

  test "nothing when a value would not be taken" do
    for {name, value} <- [
          {"UPSTATE_REVISION", "v1 rc"},
          {"UPSTATE_REVISION", "unknown"},
          {"UPSTATE_ROLE", "a b"}
        ] do
      System.put_env("UPSTATE_ROLE", "worker")
      System.put_env("UPSTATE_REVISION", "4f2c9d1")
      System.put_env(name, value)
      assert Running.headers() == [], "#{name}=#{value}"
    end
  end

  test "a young node names nothing and asks once more 75 to 105 seconds after boot" do
    {age, _} = :erlang.statistics(:wall_clock)
    after_ms = age + 60_000
    Application.put_env(:upstate_phoenix, :identity_after_ms, after_ms)

    assert Running.headers() == []
    again = Running.early_check_ms()
    assert again >= 60_000
    assert again <= 60_000 + div(after_ms * 3, 4) + 1

    Application.put_env(:upstate_phoenix, :identity_after_ms, 0)
    assert Running.early_check_ms() == 0
  end

  test "the check carries them, and a young node's second check comes early" do
    test = self()
    Application.put_env(:upstate_phoenix, :token, "uph_test_token_0123456789")
    Application.put_env(:upstate_phoenix, :settings_first_check_ms, 600_000)

    Application.put_env(:upstate_phoenix, :settings_transport, fn _url, headers ->
      send(test, {:checked, headers})
      {:ok, 200, ~s({"errors":"off","check_after":300})}
    end)

    on_exit(fn ->
      for key <- [:token, :settings_transport, :settings_first_check_ms],
          do: Application.delete_env(:upstate_phoenix, key)

      restart()
    end)

    restart()
    UpstatePhoenix.Settings.check_now()
    assert_receive {:checked, headers}
    assert {~c"upstate-version", ~c"4f2c9d1"} in headers

    {age, _} = :erlang.statistics(:wall_clock)
    Application.put_env(:upstate_phoenix, :identity_after_ms, age + 60_000)
    restart()
    UpstatePhoenix.Settings.check_now()
    assert_receive {:checked, headers}
    refute List.keymember?(headers, ~c"upstate-version", 0)
    %{timer: timer, early_at: early_at} = :sys.get_state(UpstatePhoenix.Settings)
    # Sooner than the ordinary five minutes, less a tenth.
    assert Process.read_timer(timer) < 270_000
    assert early_at

    # Another check before the node is old enough leaves it due at the same time.
    UpstatePhoenix.Settings.check_now()
    assert_receive {:checked, _}
    assert %{early_at: ^early_at} = :sys.get_state(UpstatePhoenix.Settings)

    Application.put_env(:upstate_phoenix, :identity_after_ms, 0)
    UpstatePhoenix.Settings.check_now()
    assert_receive {:checked, _}
    assert %{early_at: nil} = :sys.get_state(UpstatePhoenix.Settings)
  end

  defp restart do
    :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, UpstatePhoenix.Settings)
    {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, UpstatePhoenix.Settings)
  end
end
