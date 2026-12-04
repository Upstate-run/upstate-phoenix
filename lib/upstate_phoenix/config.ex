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
  Whether error reporting is on for this node: `config :upstate_phoenix, errors: true` or
  `UPSTATE_ERRORS=1` (or `true`), and a health token present. Off by default; nothing is
  queued or sent otherwise. Upstate additionally accepts reports only while the
  environment's Error reporting setting is on.
  """
  def errors_enabled? do
    flag? =
      case Application.get_env(:upstate_phoenix, :errors) do
        nil -> System.get_env("UPSTATE_ERRORS") in ["1", "true", "TRUE", "True"]
        value -> value == true
      end

    flag? and not is_nil(token())
  end

  @doc "The reporter flag alone, without the token check."
  def errors_flag? do
    case Application.get_env(:upstate_phoenix, :errors) do
      nil -> System.get_env("UPSTATE_ERRORS") in ["1", "true", "TRUE", "True"]
      value -> value == true
    end
  end

  @default_url "https://upstate.cloud"

  @doc "The app-reports endpoint: `config :upstate_phoenix, url:` (default #{@default_url}) plus the ingest path."
  def reports_url do
    base =
      case Application.get_env(:upstate_phoenix, :url) || System.get_env("UPSTATE_URL") do
        url when is_binary(url) and url != "" -> String.trim_trailing(url, "/")
        _ -> @default_url
      end

    base <> "/ingest/v1/app-reports"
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
