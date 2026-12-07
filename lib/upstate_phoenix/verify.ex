defmodule UpstatePhoenix.Verify do
  @moduledoc """
  Read-only local check behind `mix upstate.verify`.

  It answers what can be answered inside this node: is the reporter on, is a token
  present (never printed), and does the plug reject a wrong token, accept the configured
  one and answer with schema 1. It sends nothing to Upstate, writes nothing, never
  changes credentials and does not query the database or Oban (a fresh `mix` run has not
  started them, and Upstate's observer reads them from the running app). Whether Upstate
  has received a report is a separate fact that only Upstate can confirm (`upstate doctor`).
  """

  @doc "Runs the checks. Options are the plug options (`:otp_app`, `:repos`, `:oban`)."
  def run(opts \\ []) do
    token = UpstatePhoenix.Config.token()
    config = UpstatePhoenix.Config.resolve(opts)
    # Never query the database or Oban from a fresh `mix` run: the repos are not started
    # there, so a query would fail for a healthy app. Upstate's observer reads both when
    # it scrapes the running app.
    plug_opts = UpstatePhoenix.Plug.init(Keyword.merge(opts, repos: [], oban: false))

    checks =
      case token do
        nil ->
          [disabled_check(config)]

        token ->
          token_checks(token, plug_opts)
      end

    checks = checks ++ [errors_check(token)]

    %{
      reporter: %{name: "upstate_phoenix", version: UpstatePhoenix.version()},
      runtime: %{
        phoenix: loaded_version(:phoenix),
        elixir: System.version(),
        otp: System.otp_release()
      },
      environment: config.environment,
      token: %{present: not is_nil(token), length: if(token, do: String.length(token), else: 0)},
      checks: checks,
      ok: Enum.all?(checks, &(&1.status in ["ok", "note"])),
      next_step:
        "A passing local check is not proof that Upstate receives data. After a deploy, run `upstate doctor` and wait for fresh evidence."
    }
  end

  @doc """
  Runs the checks, prints the report to stdout and halts the VM: status 0 when the
  reporter is healthy (or off outside production), 1 when something needs fixing.

  For releases, where `mix` is not available:
  `bin/<app> eval "UpstatePhoenix.Verify.main()"`. It needs only the loaded
  configuration; it does not start the endpoint, repos or Oban.
  """
  def main(opts \\ []) do
    {text, status} = execute(opts)
    IO.puts(text)
    System.halt(status)
  end

  @doc false
  def execute(opts \\ []) do
    # Release `eval` only guarantees loaded applications from Elixir 1.16. Load the
    # reporter (and the host app, when named) so its configuration, including a token
    # set through config, is readable on 1.15 too.
    load_apps(opts)
    report = run(opts)
    {render(report), if(report.ok, do: 0, else: 1)}
  end

  defp load_apps(opts) do
    for app <- [:upstate_phoenix, Keyword.get(opts, :otp_app)], is_atom(app), not is_nil(app) do
      Application.load(app)
    end

    :ok
  end

  @doc "Human-readable lines. Never includes the token or any part of it."
  def render(report) do
    token =
      if report.token.present,
        do: "present (#{report.token.length} characters, value not shown)",
        else: "not set"

    header =
      "Upstate Phoenix reporter #{report.reporter.version} (Phoenix #{report.runtime.phoenix}, " <>
        "Elixir #{report.runtime.elixir}, OTP #{report.runtime.otp}, #{report.environment || "unknown env"})"

    lines =
      Enum.flat_map(report.checks, fn check ->
        mark =
          case check.status do
            "ok" -> "ok  "
            "note" -> "note"
            _ -> "FAIL"
          end

        base = ["#{mark} #{check.name}: #{check.detail}"]
        if check.action, do: base ++ ["     next: #{check.action}"], else: base
      end)

    Enum.join([header, "Token: #{token}"] ++ lines ++ [report.next_step], "\n")
  end

  defp disabled_check(%{environment: environment} = config)
       when environment in ["dev", "test"] do
    app = if config.otp_app, do: to_string(config.otp_app), else: "<app>"

    check(
      "configured",
      "note",
      "UPSTATE_HEALTH_TOKEN is not set in this #{environment} environment. That is expected outside production: the endpoint is off here and nothing is reported.",
      "To check production, run: kamal app exec --reuse 'bin/#{app} eval \"UpstatePhoenix.Verify.main()\"'"
    )
  end

  defp disabled_check(_config) do
    check(
      "configured",
      "disabled",
      "UPSTATE_HEALTH_TOKEN is not set in this environment, so /upstate/health answers 404 and nothing is reported.",
      "Generate a health token in Upstate, set UPSTATE_HEALTH_TOKEN for this environment (for example under env.secret in config/deploy.yml), then deploy."
    )
  end

  # The app switch is `auto` (Upstate's Error reporting setting decides), `on` (forced) or
  # `off`. This checks only that switch, the token and that the scrubber masks a sample secret;
  # it sends nothing and asks Upstate nothing.
  defp errors_check(token) do
    mode = UpstatePhoenix.Config.errors_mode()

    cond do
      mode == :off ->
        check(
          "error reporting",
          "note",
          "Off for this app (errors: false or UPSTATE_ERRORS=0). Nothing is captured or sent, and this app never asks Upstate.",
          "To let Upstate decide, remove `errors: false` and UPSTATE_ERRORS, then turn on Error reporting for this environment in Upstate."
        )

      is_nil(token) and mode == :auto ->
        check(
          "error reporting",
          "note",
          "Auto, but UPSTATE_HEALTH_TOKEN is not set, so nothing is captured, sent or asked.",
          "Set UPSTATE_HEALTH_TOKEN for this environment, then turn on Error reporting for it in Upstate."
        )

      is_nil(token) ->
        check(
          "error reporting",
          "failed",
          "errors is on but UPSTATE_HEALTH_TOKEN is not set, so nothing is sent.",
          "Set UPSTATE_HEALTH_TOKEN for this environment, then deploy."
        )

      not scrubber_ok?() ->
        check(
          "error reporting",
          "failed",
          "The scrubber did not mask a sample secret, so reporting would be unsafe.",
          "Report this to Upstate support with the upstate_phoenix version."
        )

      mode == :auto ->
        check(
          "error reporting",
          "ok",
          "Auto: this app asks #{UpstatePhoenix.Config.settings_url()} about every five minutes and captures and sends scrubbed exceptions and worker job runs only while Error reporting is on for this environment in Upstate. This check sends nothing.",
          nil
        )

      true ->
        check(
          "error reporting",
          "ok",
          "On (errors: true or UPSTATE_ERRORS=1): scrubbed exceptions and worker job runs are sent to #{UpstatePhoenix.Config.reports_url()} without asking Upstate. Upstate accepts them only while this environment's Error reporting setting is on.",
          nil
        )
    end
  end

  defp scrubber_ok? do
    masked =
      UpstatePhoenix.Scrubber.message(
        "failed password=hunter2 for " <> "bob" <> "@" <> "example.com"
      )

    not String.contains?(masked, "hunter2") and not String.contains?(masked, "bob@")
  end

  defp configured_check,
    do: check("configured", "ok", "UPSTATE_HEALTH_TOKEN is set; the endpoint is on.", nil)

  @max_token_bytes 256

  defp token_checks(token, _plug_opts) when byte_size(token) > @max_token_bytes do
    [
      configured_check(),
      check(
        "authorization",
        "failed",
        "UPSTATE_HEALTH_TOKEN is #{byte_size(token)} bytes; the plug rejects any token over #{@max_token_bytes} bytes.",
        "Generate a token in Upstate (they are well under the limit) and set it as UPSTATE_HEALTH_TOKEN, without extra characters."
      )
    ]
  end

  # One request with the configured token serves both the authorization and the response
  # check, so the health response is built once.
  defp token_checks(token, plug_opts) do
    conn = request(token, plug_opts)
    [configured_check(), auth_check(token, conn.status, plug_opts), health_check(conn)]
  end

  defp auth_check(token, accepted, plug_opts) do
    rejected = request(probe_token(token), plug_opts).status

    if rejected == 401 and accepted != 401 do
      check(
        "authorization",
        "ok",
        "The endpoint rejects a wrong token and accepts the configured one.",
        nil
      )
    else
      check(
        "authorization",
        "failed",
        "The endpoint did not behave as expected (wrong token: #{rejected}, configured token: #{accepted}).",
        "Check that UPSTATE_HEALTH_TOKEN has no stray characters or whitespace, and that this plug is the Upstate one, then redeploy."
      )
    end
  end

  # A wrong token that can never equal the configured one.
  defp probe_token(token) do
    candidate = "probe-" <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower)
    if candidate == token, do: probe_token(token), else: candidate
  end

  defp health_check(conn) do
    case {conn.status, UpstatePhoenix.JSON.decode(conn.resp_body)} do
      {200, {:ok, %{"schema" => 1} = body}} ->
        check(
          "health response",
          "ok",
          "Schema 1, reporter version #{inspect(body["version"])}.",
          nil
        )

      {503, _} ->
        check(
          "health response",
          "failed",
          "A database is not answering (503).",
          "Fix database connectivity for this environment; the reporter will then answer 200."
        )

      {status, _} ->
        check(
          "health response",
          "failed",
          "Unexpected response #{status}.",
          "Run the app and request /upstate/health with the token to see the response."
        )
    end
  rescue
    error ->
      check(
        "health response",
        "failed",
        "Could not build the health response (#{inspect(error.__struct__)}).",
        "Run the app in this environment and check its logs for the error."
      )
  end

  defp request(token, plug_opts) do
    :get
    |> Plug.Test.conn("/upstate/health")
    |> Plug.Conn.put_req_header("authorization", "Bearer " <> token)
    |> UpstatePhoenix.Plug.call(plug_opts)
  end

  defp check(name, status, detail, action),
    do: %{name: name, status: status, detail: detail, action: action}

  defp loaded_version(app) do
    case Application.spec(app, :vsn) do
      nil -> "not loaded"
      vsn -> to_string(vsn)
    end
  end
end
