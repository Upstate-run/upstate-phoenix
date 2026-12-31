defmodule UpstatePhoenix.Errors do
  @moduledoc """
  Captures unhandled exceptions from Phoenix requests and Oban jobs and hands them, scrubbed,
  to `UpstatePhoenix.Reporter`. Captures only while error reporting is on (or, just after boot,
  while that is not yet known; see `UpstatePhoenix.Config.errors_capturable?/0`): forced with
  `config :upstate_phoenix, errors: true` (or `UPSTATE_ERRORS=1`), or, when unset, while Upstate's
  Error reporting setting for the environment is on (`UpstatePhoenix.Settings`); see
  `UpstatePhoenix.Config.errors_enabled?/0`.

  ## Sources

    * `[:phoenix, :router_dispatch, :exception]`: a `request` error. Only exceptions whose
      `Plug.Exception.status/1` is 500 or higher are reported (a 404 from `Ecto.NoResultsError`
      or a 400 from a bad parameter is the app working as designed), plus exits and throws.
      Phoenix emits this event when an action or a plug in the router pipeline raises. An
      exception raised in an endpoint plug before the router produces no event and is not seen.
    * `[:phoenix, :live_view, :mount | :handle_params | :handle_event, :exception]` and
      `[:phoenix, :live_component, :handle_event, :exception]`: a `request` error from a
      connected LiveView, with `controller_action` set to `MyAppWeb.PageLive#handle_event:save`.
      Every such exception is reported, as it ends the LiveView process. Never the event
      parameters or the socket.
    * `[:oban, :job, :exception]` (and a `:stop` whose state is `failure` or `discard`): a
      `job` error with the worker module and the wait before the run. Never job arguments, meta
      or the queue name.

  ## Retries

  A job error also carries `run_id` (`oban-<id>`, with the prefix when it is not `public`),
  `attempt` and `max_attempts`. A run that errored earlier (`job.errors` is not empty, so a
  snooze does not count) and now succeeds is reported as `recovered`; a run Oban discards is
  reported as `gave_up`. When the next attempt is due is not sent: Oban does not say.

  ## What is captured

  The exception class, the scrubbed message (at most 1,024 bytes), up to 40 stack frames
  (relative path or `gem:<app>`, under `apps/NAME/` for an umbrella's apps, line,
  `Module.function/arity`, `in_app`), the time, and an
  allowlisted context: `route` (the route template), `method`, `status`, `user_agent_class`,
  `controller_action`, `worker`, `queue_wait_ms`, `request_id`. Never request bodies, headers,
  cookies, query strings, parameter values, job arguments or local variables.

  The handlers never raise into the host: every failure is swallowed.
  """

  alias UpstatePhoenix.{Reporter, Scrubber}

  # Oban is optional in the host app.
  @compile {:no_warn_undefined, Oban.Worker}

  @max_frames 40
  @max_path 200
  @max_class 200
  @router_handler "upstate-phoenix-errors-router"
  @oban_handler "upstate-phoenix-errors-oban"
  @live_handler "upstate-phoenix-errors-live"

  @doc "Attaches the telemetry handlers (idempotent). Returns `:ok`."
  def attach do
    :telemetry.detach(@router_handler)
    :telemetry.detach(@oban_handler)
    :telemetry.detach(@live_handler)

    :telemetry.attach(
      @router_handler,
      [:phoenix, :router_dispatch, :exception],
      &__MODULE__.handle_router/4,
      nil
    )

    :telemetry.attach_many(
      @oban_handler,
      [[:oban, :job, :exception], [:oban, :job, :stop]],
      &__MODULE__.handle_oban/4,
      nil
    )

    :telemetry.attach_many(
      @live_handler,
      for(base <- UpstatePhoenix.LiveView.bases(), do: base ++ [:exception]),
      &__MODULE__.handle_live/4,
      nil
    )

    :ok
  end

  @doc "Detaches the telemetry handlers."
  def detach do
    :telemetry.detach(@router_handler)
    :telemetry.detach(@oban_handler)
    :telemetry.detach(@live_handler)
    :ok
  end

  ## Handlers

  @doc false
  def handle_router([:phoenix, :router_dispatch, :exception], _measurements, metadata, _config) do
    if UpstatePhoenix.Config.errors_capturable?() do
      kind = Map.get(metadata, :kind, :error)
      reason = Map.get(metadata, :reason)
      stacktrace = Map.get(metadata, :stacktrace, [])
      {kind, reason, stacktrace} = unwrap(kind, reason, stacktrace)

      if reportable?(kind, reason) and not duplicate?(kind, reason, stacktrace) do
        conn = Map.get(metadata, :conn)
        apps = app_candidates(Map.get(metadata, :plug), conn)

        item =
          build(:request, kind, reason, stacktrace, apps, request_context(metadata, reason))

        Reporter.report(item)
      end
    end

    :ok
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  def handle_router(_event, _measurements, _metadata, _config), do: :ok

  # An exception in a connected LiveView or LiveComponent callback. Every one is reported:
  # it ends the LiveView process, whatever status Plug would map the exception to.
  @doc false
  def handle_live(event, _measurements, metadata, _config) do
    name = UpstatePhoenix.LiveView.name(Enum.drop(event, -1), metadata)

    if name && UpstatePhoenix.Config.errors_capturable?() do
      kind = Map.get(metadata, :kind, :error)
      reason = Map.get(metadata, :reason)
      stacktrace = Map.get(metadata, :stacktrace, [])
      {kind, reason, stacktrace} = unwrap(kind, reason, stacktrace)

      if kind in [:error, :exit, :throw] and not duplicate?(kind, reason, stacktrace) do
        module = live_module(metadata)
        context = %{"controller_action" => name} |> put_if("request_id", live_request_id())

        Reporter.report(
          build(:request, kind, reason, stacktrace, app_candidates(module, nil), context)
        )
      end
    end

    :ok
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  defp live_module(%{component: component}) when is_atom(component), do: component
  defp live_module(%{socket: %{view: view}}) when is_atom(view), do: view
  defp live_module(_), do: nil

  defp live_request_id, do: UpstatePhoenix.Trace.request_id_of(nil)

  @doc false
  def handle_oban([:oban, :job, :exception], measurements, %{job: job} = metadata, _config) do
    if UpstatePhoenix.Config.errors_capturable?() do
      kind = Map.get(metadata, :kind, :error)
      reason = Map.get(metadata, :reason) || Map.get(metadata, :error)
      stacktrace = Map.get(metadata, :stacktrace, [])
      report_job(metadata, job, measurements, kind, reason, stacktrace)
    end

    :ok
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  # A job that returned `{:error, _}` or `:discard` finishes with `:stop`; Oban gives the
  # error but no stacktrace there.
  def handle_oban([:oban, :job, :stop], measurements, %{job: job, state: state} = metadata, _)
      when state in [:failure, :discard] do
    if UpstatePhoenix.Config.errors_capturable?() do
      reason = Map.get(metadata, :error) || Map.get(metadata, :reason) || state
      stacktrace = Map.get(metadata, :stacktrace, [])
      report_job(metadata, job, measurements, :error, reason, stacktrace)
    end

    :ok
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  # A run with recorded errors that now succeeds. A first-time success does not match.
  def handle_oban([:oban, :job, :stop], _, %{job: %{errors: [_ | _]} = job} = metadata, _)
      when metadata.state == :success do
    if UpstatePhoenix.Config.errors_capturable?(), do: report_outcome(metadata, job, "recovered")
    :ok
  rescue
    _ -> :ok
  catch
    _, _ -> :ok
  end

  def handle_oban(_event, _measurements, _metadata, _config), do: :ok

  defp report_outcome(metadata, job, outcome) do
    with id when is_binary(id) <- run_id(metadata, job),
         attempt when is_integer(attempt) and attempt > 0 <- Map.get(job, :attempt) do
      Reporter.job_outcome(%{
        "run_id" => id,
        "outcome" => outcome,
        "attempt" => attempt,
        "at" => timestamp(nil)
      })
    end
  end

  # The same form as a recurring run's. Another Oban prefix has its own job ids.
  defp run_id(metadata, %{id: id}) when is_integer(id) do
    case metadata do
      %{conf: %{prefix: prefix}} when is_binary(prefix) and prefix != "public" ->
        if Regex.match?(~r/\A[A-Za-z0-9._\-]{1,60}\z/, prefix),
          do: "oban-#{prefix}:#{id}",
          else: nil

      _ ->
        "oban-#{id}"
    end
  end

  defp run_id(_metadata, _job), do: nil

  defp gave_up?(%{state: state}), do: state in [:discard, :exhausted]
  defp gave_up?(_), do: false

  defp report_job(metadata, job, measurements, kind, reason, stacktrace) do
    {kind, reason, stacktrace} = job |> unsaved_error({kind, reason, stacktrace}) |> unwrap3()
    worker = worker_name(job)
    apps = app_candidates(worker_module(job), nil)

    context =
      %{"worker" => worker}
      |> put_if("queue_wait_ms", queue_wait_ms(measurements))
      |> put_if("request_id", UpstatePhoenix.Trace.job_request_id(job))
      |> Map.merge(run_context(metadata, job))

    Reporter.report(build(:job, kind, reason, stacktrace, apps, context))
    # After the error it answers, so it is never sent ahead of it.
    if gave_up?(metadata), do: report_outcome(metadata, job, "gave_up")
  end

  defp run_context(metadata, job) do
    case run_id(metadata, job) do
      nil ->
        %{}

      id ->
        %{"run_id" => id}
        |> put_if("attempt", Map.get(job, :attempt))
        |> put_if("max_attempts", Map.get(job, :max_attempts))
    end
  end

  # A `forward`ed router dispatches (and so raises through) once per layer. The innermost
  # event comes first; the same exception passing through an outer layer within the same
  # process moments later is the same occurrence, so it is not reported again.
  @duplicate_window_ms 100
  defp duplicate?(kind, reason, stacktrace) do
    key = :erlang.phash2({kind, reason, stacktrace})
    now = System.monotonic_time(:millisecond)

    case Process.get(:upstate_phoenix_last_error) do
      {^key, at} when now - at <= @duplicate_window_ms ->
        true

      _ ->
        Process.put(:upstate_phoenix_last_error, {key, now})
        false
    end
  end

  # Oban keeps the actual exception of a failed or discarded run in `job.unsaved_error`;
  # the telemetry `reason` can be the generic `{:discard, reason}` or `:discard` instead.
  defp unsaved_error(%{unsaved_error: %{kind: kind, reason: reason} = error}, _fallback)
       when kind in [:error, :exit, :throw],
       do: {kind, reason, Map.get(error, :stacktrace) || []}

  defp unsaved_error(_job, fallback), do: fallback

  defp unwrap3({kind, reason, stacktrace}), do: unwrap(kind, reason, stacktrace)

  ## Building an item

  @doc false
  # Builds the wire item (a map with string keys) for one exception. Pure apart from the
  # clock; exposed for tests.
  def build(kind_of_error, kind, reason, stacktrace, apps \\ [], context \\ %{}, now \\ nil) do
    {class, message} = class_and_message(kind, reason)

    %{
      "kind" => Atom.to_string(kind_of_error),
      "class" => class |> Scrubber.printable() |> Scrubber.cut(@max_class),
      "message" => Scrubber.message(message),
      "at" => timestamp(now),
      "frames" => frames(stacktrace, configured_apps() ++ apps)
    }
    |> put_unless_empty("context", context)
  end

  defp timestamp(nil), do: timestamp(System.os_time(:second))

  defp timestamp(seconds) when is_integer(seconds),
    do: seconds |> DateTime.from_unix!() |> DateTime.to_iso8601()

  defp class_and_message(:error, reason) do
    case Exception.normalize(:error, reason) do
      %{__exception__: true, __struct__: module} = exception ->
        {inspect(module), exception_message(exception)}

      other ->
        {"ErlangError", inspect(other, limit: 20, printable_limit: 200)}
    end
  end

  defp class_and_message(kind, reason) when kind in [:exit, :throw],
    do: {Atom.to_string(kind), inspect(reason, limit: 20, printable_limit: 200)}

  defp class_and_message(_kind, reason),
    do: {"Error", inspect(reason, limit: 20, printable_limit: 200)}

  defp exception_message(exception) do
    Exception.message(exception)
  rescue
    _ -> "(message unavailable)"
  end

  defp unwrap(_kind, %Plug.Conn.WrapperError{kind: k, reason: r, stack: s}, _stacktrace),
    do: unwrap(k, r, s)

  defp unwrap(kind, reason, stacktrace), do: {kind, reason, List.wrap(stacktrace)}

  # Phoenix and Plug define the response status for an exception; below 500 it is the app
  # answering as designed.
  defp reportable?(:error, reason) do
    case Exception.normalize(:error, reason) do
      %{__exception__: true} = exception -> Plug.Exception.status(exception) >= 500
      _ -> true
    end
  rescue
    _ -> true
  end

  defp reportable?(kind, _reason) when kind in [:exit, :throw], do: true
  defp reportable?(_kind, _reason), do: false

  ## Frames

  @doc false
  def frames(stacktrace, apps) when is_list(stacktrace) do
    stacktrace
    |> Enum.take(@max_frames)
    |> Enum.flat_map(fn entry ->
      case frame(entry, apps) do
        nil -> []
        frame -> [frame]
      end
    end)
  end

  def frames(_stacktrace, _apps), do: []

  @doc false
  # The first in-app frame of a stacktrace as `lib/my_app/blog.ex:42`, a path relative
  # to the app (never absolute) or nil. `apps` are the OTP applications that count as the app.
  def call_site(stacktrace, apps) when is_list(stacktrace) do
    stacktrace
    |> frames(apps)
    |> Enum.find_value(fn
      %{"in_app" => true, "path" => path, "line" => line}
      when is_binary(path) and is_integer(line) and line > 0 ->
        if safe_site_path?(path), do: "#{path}:#{line}"

      _ ->
        nil
    end)
  end

  def call_site(_stacktrace, _apps), do: nil

  defp safe_site_path?(path),
    do:
      byte_size(path) <= 170 and not String.starts_with?(path, "/") and
        not String.contains?(path, ["..", "//", "\\"]) and
        not String.starts_with?(path, "gem:") and path != "unknown"

  defp frame({module, function, arity_or_args, location}, apps)
       when is_atom(module) and is_atom(function) do
    arity = if is_list(arity_or_args), do: length(arity_or_args), else: arity_or_args
    app = application_of(module)
    in_app? = app != nil and app in apps
    file = location |> Keyword.get(:file) |> to_text()
    line = Keyword.get(location, :line)

    path = path(file, app, in_app?)
    app_dir = if in_app?, do: fitting_dir(UpstatePhoenix.Umbrella.app_dir(path, app), path)

    %{
      "path" => in_dir(app_dir, path),
      "fn" => function_name(module, function, arity),
      "in_app" => in_app?
    }
    |> put_if("line", if(is_integer(line) and line in 0..10_000_000, do: line))
    # Tells Upstate which part of the path to leave out of the error's identity.
    |> put_if("app_dir", app_dir)
  end

  defp frame({fun, arity_or_args, location}, _apps) when is_function(fun) do
    arity = if is_list(arity_or_args), do: length(arity_or_args), else: arity_or_args
    file = location |> Keyword.get(:file) |> to_text()
    line = Keyword.get(location, :line)

    %{"path" => path(file, nil, false), "fn" => "fn/#{arity}", "in_app" => false}
    |> put_if("line", if(is_integer(line) and line in 0..10_000_000, do: line))
  end

  defp frame(_entry, _apps), do: nil

  defp function_name(module, function, arity) do
    "#{inspect(module)}.#{function}/#{arity}" |> Scrubber.printable() |> Scrubber.cut(@max_path)
  end

  # An umbrella app's files are under `apps/NAME` in the repository (`UpstatePhoenix.Umbrella`).
  # A path that would not fit with the folder is sent without it: cutting its end would give
  # the error another identity.
  defp fitting_dir(nil, _path), do: nil
  defp fitting_dir(dir, path), do: if(byte_size(dir <> "/" <> path) <= @max_path, do: dir)

  defp in_dir(nil, path), do: path
  defp in_dir(dir, path), do: dir <> "/" <> path

  # In-app frames keep a path relative to the app root. Everything else collapses to the
  # name of the application it belongs to, so a dependency's file layout is never sent.
  defp path(file, app, true), do: relative(file, app)
  defp path(_file, app, false) when is_atom(app) and not is_nil(app), do: "gem:#{app}"
  defp path(file, _app, false), do: relative(file, nil)

  defp relative(nil, app), do: if(app, do: "gem:#{app}", else: "unknown")

  defp relative(file, _app) do
    cwd = File.cwd!()

    relative =
      cond do
        Path.type(file) == :relative -> file
        String.starts_with?(file, cwd <> "/") -> Path.relative_to(file, cwd)
        true -> after_marker(file)
      end

    relative |> Scrubber.printable() |> Scrubber.cut(@max_path)
  rescue
    _ -> "unknown"
  end

  # An absolute path outside the working directory (a release built elsewhere): keep from
  # the last `lib/`, `priv/` or `apps/` segment so no build-host directories are sent.
  defp after_marker(file) do
    case Regex.run(~r{.*/((?:apps/[^/]+/)?(?:lib|priv|web)/.*)\z}u, file) do
      [_, rest] -> rest
      _ -> Path.basename(file)
    end
  end

  defp to_text(nil), do: nil
  defp to_text(file) when is_list(file), do: List.to_string(file)
  defp to_text(file) when is_binary(file), do: file
  defp to_text(_), do: nil

  defp application_of(module) do
    case :application.get_application(module) do
      {:ok, app} -> app
      _ -> nil
    end
  end

  defp configured_apps do
    case Application.get_env(:upstate_phoenix, :otp_app) do
      app when is_atom(app) and not is_nil(app) -> [app]
      _ -> []
    end
  end

  # The application of the endpoint or worker module the error came through counts as the
  # app, so `in_app` works without configuration.
  defp app_candidates(plug_or_worker, conn) do
    [plug_or_worker, endpoint(conn)]
    |> Enum.flat_map(fn
      module when is_atom(module) and not is_nil(module) ->
        case application_of(module) do
          nil -> []
          app -> [app]
        end

      _ ->
        []
    end)
  end

  defp endpoint(%Plug.Conn{private: %{phoenix_endpoint: endpoint}}), do: endpoint
  defp endpoint(_), do: nil

  ## Context

  defp request_context(metadata, reason) do
    conn = Map.get(metadata, :conn)

    %{}
    |> put_if("route", route(metadata))
    |> put_if("method", method(conn))
    |> put_if("status", status(reason))
    |> put_if("user_agent_class", user_agent_class(conn))
    |> put_if("controller_action", UpstatePhoenix.Actions.action_name(metadata))
    |> put_if("request_id", request_id(conn))
  end

  defp route(%{route: route}) when is_binary(route),
    do: route |> Scrubber.printable() |> Scrubber.cut(200)

  defp route(_), do: nil

  defp method(%Plug.Conn{method: method}) when is_binary(method), do: String.upcase(method)
  defp method(_), do: nil

  defp status(reason) do
    case Exception.normalize(:error, reason) do
      %{__exception__: true} = exception -> Plug.Exception.status(exception)
      _ -> 500
    end
  rescue
    _ -> 500
  end

  defp request_id(%Plug.Conn{} = conn) do
    UpstatePhoenix.Trace.request_id_of(conn)
  end

  defp request_id(_), do: clean_id(Keyword.get(Logger.metadata(), :request_id))

  defp clean_id(id) when is_binary(id) do
    if Regex.match?(~r/\A[A-Za-z0-9_\-.:]{1,128}\z/, id), do: id
  end

  defp clean_id(_), do: nil

  @doc false
  # A coarse class from the user agent. The raw string is never sent.
  def user_agent_class(%Plug.Conn{} = conn) do
    case Plug.Conn.get_req_header(conn, "user-agent") do
      [agent | _] -> classify_agent(agent)
      _ -> "none"
    end
  end

  def user_agent_class(_), do: nil

  defp classify_agent(agent) do
    agent = String.downcase(agent)

    cond do
      Regex.match?(~r/bot|crawler|spider|slurp|facebookexternalhit|preview/, agent) ->
        "bot"

      Regex.match?(~r/iphone|ipad|android|mobile/, agent) ->
        "mobile"

      Regex.match?(~r/mozilla|chrome|safari|firefox|edge|opera/, agent) ->
        "browser"

      Regex.match?(
        ~r/curl|wget|httpie|postman|python|ruby|go-http|java|okhttp|axios|node|hackney|req\/|finch|mint/,
        agent
      ) ->
        "api_client"

      true ->
        "other"
    end
  end

  defp queue_wait_ms(%{queue_time: native}) when is_integer(native) and native >= 0,
    do: System.convert_time_unit(native, :native, :millisecond)

  defp queue_wait_ms(_), do: nil

  defp worker_name(%{worker: worker}) when is_binary(worker),
    do: worker |> String.replace_prefix("Elixir.", "") |> UpstatePhoenix.JobRuns.sanitize_name()

  defp worker_name(_), do: nil

  defp worker_module(%{worker: worker}) when is_binary(worker) do
    worker
    |> String.replace_prefix("Elixir.", "")
    |> then(&("Elixir." <> &1))
    |> String.to_existing_atom()
  rescue
    _ -> nil
  end

  defp worker_module(_), do: nil

  defp put_if(map, _key, nil), do: map
  defp put_if(map, key, value), do: Map.put(map, key, value)

  defp put_unless_empty(map, _key, value) when value == %{}, do: map
  defp put_unless_empty(map, key, value), do: Map.put(map, key, value)
end
