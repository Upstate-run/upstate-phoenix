defmodule UpstatePhoenix.Running do
  @moduledoc false
  # Upstate confirms a deploy from what each node says on its settings check: its process
  # type, the version it runs and when it started. A node says so only once it has run for a
  # minute and is not a release command that runs and exits.

  alias UpstatePhoenix.{Health, Reporter}

  @identity_after_ms 60_000
  # Releases name the command they run; `eval`, `rpc` and the like are one-offs.
  @long_running ~w(start start_iex daemon daemon_iex)
  @process ~r/\A[A-Za-z0-9_.\-]{1,40}\z/
  @version ~r/\A[A-Za-z0-9_.\-+:\/@]{1,128}\z/

  # The process type to name to Upstate, which then counts it as part of the app: the one
  # rule for both the query and the headers. Nil for a node under a minute old, a release
  # command that runs and exits, or a role the server would not take.
  def process do
    with true <- long_running?() and uptime_ms() >= identity_after_ms(),
         role when is_binary(role) <- Reporter.declared_role(),
         true <- Regex.match?(@process, role) do
      role
    else
      _ -> nil
    end
  end

  # The three headers, or none. A value the server would not take is not sent, and neither
  # are the other two.
  def headers do
    with process when is_binary(process) <- process(),
         version = Reporter.app_version(),
         true <- version != "unknown" and Regex.match?(@version, version) do
      [
        {~c"upstate-process", String.to_charlist(process)},
        {~c"upstate-version", String.to_charlist(version)},
        {~c"upstate-booted-at", String.to_charlist(Health.booted_at())}
      ]
    else
      _ -> []
    end
  end

  # Milliseconds until the second check, for a node too young to name itself on the first:
  # 75 to 105 seconds after boot, so a restarted fleet does not ask at once. Zero once the
  # node is old enough for an ordinary check to do.
  def early_check_ms do
    age = uptime_ms()
    after_ms = identity_after_ms()

    if not long_running?() or age >= after_ms,
      do: 0,
      else: after_ms + div(after_ms, 4) + :rand.uniform(div(after_ms, 2) + 1) - 1 - age
  end

  defp long_running? do
    case System.get_env("RELEASE_COMMAND") do
      nil -> true
      command -> command in @long_running
    end
  end

  defp identity_after_ms,
    do: Application.get_env(:upstate_phoenix, :identity_after_ms, @identity_after_ms)

  defp uptime_ms, do: :erlang.statistics(:wall_clock) |> elem(0)
end
