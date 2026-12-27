defmodule UpstatePhoenix.Config do
  @moduledoc false

  # Captured when the package is compiled. Deps compile in the host app's Mix env, so a
  # release built with MIX_ENV=prod reports "prod".
  @compile_env if Code.ensure_loaded?(Mix), do: to_string(Mix.env()), else: nil

  @doc "The expected bearer token, or nil when none is configured (the endpoint is off)."
  def token do
    case Application.get_env(:upstate_phoenix, :token) || System.get_env("UPSTATE_HEALTH_TOKEN") do
      value when is_binary(value) ->
        case String.trim(value) do
          "" -> nil
          trimmed -> trimmed
        end

      _ ->
        nil
    end
  end

  @doc """
  The app's own error reporting switch: `:on` (`config :upstate_phoenix, errors: true` or
  `UPSTATE_ERRORS=1`/`true`), `:off` (`errors: false` or `UPSTATE_ERRORS=0`/`false`) or `:auto`
  (neither set, the default: Upstate's per-environment Error reporting setting decides).
  """
  def errors_mode do
    case Application.get_env(:upstate_phoenix, :errors) do
      true -> :on
      false -> :off
      nil -> env_mode(System.get_env("UPSTATE_ERRORS"))
      _other -> :off
    end
  end

  defp env_mode(value) when is_binary(value) do
    case value |> String.trim() |> String.downcase() do
      v when v in ["1", "true"] -> :on
      v when v in ["0", "false"] -> :off
      _ -> :auto
    end
  end

  defp env_mode(_), do: :auto

  @doc """
  Whether anything may be captured, queued or sent right now: a health token is present and
  either the switch is forced on, or it is auto and Upstate last said Error reporting is on
  for this environment (`UpstatePhoenix.Settings`). Nothing is captured while it is off in
  Upstate, and an app that is off never asks.
  """
  def errors_enabled? do
    case {errors_mode(), is_nil(token())} do
      {_, true} -> false
      {:on, false} -> true
      {:auto, false} -> UpstatePhoenix.Settings.active?()
      {:off, false} -> false
    end
  end

  @doc """
  Whether an error is worth building: reporting is on, or (auto, just after boot) Upstate has
  not answered yet and the reporter holds it until it does. Nothing held is sent unless the
  answer is on.
  """
  def errors_capturable? do
    errors_enabled?() or
      (errors_mode() == :auto and not is_nil(token()) and UpstatePhoenix.Settings.holding?())
  end

  @doc """
  Whether performance detail may be collected: not switched off with
  `config :upstate_phoenix, performance: false` or `UPSTATE_PERFORMANCE=0`/`false`, and a health
  token is present. Upstate's per-environment answer still decides whether it is on.
  """
  def performance_allowed? do
    not is_nil(token()) and
      Application.get_env(:upstate_phoenix, :performance) != false and
      String.downcase(String.trim(System.get_env("UPSTATE_PERFORMANCE") || "")) not in [
        "0",
        "false"
      ]
  end

  @doc """
  Whether request numbers may be sent: not switched off with `config :upstate_phoenix,
  requests: false` or `UPSTATE_REQUESTS=0`/`false`. Upstate's answer still decides.
  """
  def requests_allowed? do
    Application.get_env(:upstate_phoenix, :requests) != false and
      String.downcase(String.trim(System.get_env("UPSTATE_REQUESTS") || "")) not in ["0", "false"]
  end

  @doc """
  Whether request tracing may run: not switched off with `config :upstate_phoenix, trace: false`
  or `UPSTATE_TRACE=0`/`false`, and a health token is present. Upstate's answer still decides.
  """
  def trace_allowed? do
    not is_nil(token()) and
      Application.get_env(:upstate_phoenix, :trace) != false and
      String.downcase(String.trim(System.get_env("UPSTATE_TRACE") || "")) not in ["0", "false"]
  end

  @doc """
  Adds `upstate_follow` to `config :phoenix, :filter_parameters`, so Phoenix's request log shows
  `[FILTERED]` for the follow link's code (like Rails). Phoenix's default (`["password"]`) is kept;
  the `{:keep, keys}` form already filters everything else and is left alone.
  """
  def protect_follow_param do
    case Application.get_env(:phoenix, :filter_parameters, ["password"]) do
      list when is_list(list) ->
        unless "upstate_follow" in list,
          do: Application.put_env(:phoenix, :filter_parameters, list ++ ["upstate_follow"])

      _ ->
        :ok
    end

    :ok
  end

  @doc "Whether reporting could ever turn on: not switched off and a token is present."
  def errors_possible?, do: errors_mode() != :off and not is_nil(token())

  @default_url "https://upstate.cloud"

  @doc "The app-reports endpoint: `config :upstate_phoenix, url:` (default #{@default_url}) plus the ingest path."
  def reports_url, do: base_url() <> "/ingest/v1/app-reports"

  @doc "The endpoint that tells an app whether Error reporting is on in Upstate."
  def settings_url, do: reports_url() <> "/settings"

  defp base_url do
    case Application.get_env(:upstate_phoenix, :url) || System.get_env("UPSTATE_URL") do
      url when is_binary(url) and url != "" -> String.trim_trailing(url, "/")
      _ -> @default_url
    end
  end

  @doc "Merges plug options over app config and defaults."
  def resolve(opts) do
    app_env = Application.get_all_env(:upstate_phoenix)
    get = fn key, default -> Keyword.get(opts, key, Keyword.get(app_env, key, default)) end
    otp_app = get.(:otp_app, nil)

    repos =
      case get.(:repos, nil) do
        nil when is_atom(otp_app) and not is_nil(otp_app) ->
          Application.get_env(otp_app, :ecto_repos, [])

        nil ->
          []

        repos ->
          List.wrap(repos)
      end

    %{
      otp_app: otp_app,
      repos: Enum.map(repos, &normalize_repo/1),
      oban: get.(:oban, Oban),
      environment: to_string_or_nil(get.(:environment, @compile_env))
    }
  end

  defp normalize_repo({repo, opts}) when is_atom(repo) and is_list(opts), do: {repo, opts}
  defp normalize_repo(repo) when is_atom(repo), do: {repo, []}

  defp to_string_or_nil(nil), do: nil
  defp to_string_or_nil(value), do: to_string(value)
end
