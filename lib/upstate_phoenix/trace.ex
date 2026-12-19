defmodule UpstatePhoenix.Trace do
  @moduledoc """
  Follow one request across your apps, jobs, queries and outbound calls by its request ID.

  Nothing is traced until Upstate turns it on for the project (Settings, "Follow a request").
  Every app of the project then keeps the same requests, so a request kept in one app is kept
  in all of them. Needs `Plug.RequestId` in the endpoint, a health token and Error reporting on.

  ## Raising a trace from your code

    * `UpstatePhoenix.Trace.Plug` in a router pipeline or controller forces (or raises the
      rate of) the requests of those routes.
    * `force/0` (also `UpstatePhoenix.force_trace/0`) forces the request being served.
    * `use UpstatePhoenix.Trace.Worker` on an Oban worker carries a traced request into the job,
      and `force: true` makes every run of the worker traced.
    * `config :upstate_phoenix, trace_rate_floor: 0.05` keeps at least that share of requests,
      never fewer than Upstate asks for.
    * `config :upstate_phoenix, trace_more_query_text: true` shows more query text in traces.
      Upstate's project setting can turn it on too; either one is enough. Literal values are
      still replaced.

  Code can only add traces: a request traced upstream stays traced.

  ## Queues and inbox tables

  Oban jobs carry the request on their own. For other handoffs, store `context/0` with the
  work and wrap the code that picks it up in `continue/3`.

  ## Calling your other services

  Add the request to calls to your own services with `UpstatePhoenix.Trace.Http`. Only hosts
  listed in `config :upstate_phoenix, trace_propagate_hosts: ["billing.internal"]` receive it,
  so third-party APIs never see request IDs.

  `config :upstate_phoenix, trace: false` (or `UPSTATE_TRACE=0`) keeps tracing off.
  """

  alias UpstatePhoenix.{Actions, Config, JobRuns, Performance, Scrubber, SqlText}
  alias UpstatePhoenix.Trace.Steps

  import Bitwise

  @key :upstate_trace_ctx
  @generated_rid :upstate_trace_generated_rid
  @nested :upstate_trace_nested
  @job_rid :upstate_trace_job_rid
  @max_steps 1000
  @max_force_per_minute 60
  @max_partial_per_minute 30
  @max_raw_sql 4_096
  @max_name 200
  @max_other_state 480
  @request_id ~r/\A[A-Za-z0-9._:\-]{1,128}\z/
  @two53 9_007_199_254_740_992
  @query_class 1
  @http_class 2
  @error_class 3
  @class_base 4_000_000_000_000

  ## Public API

  @doc """
  Forces the request or job running in this process to be traced. Returns whether it is traced
  now. Does nothing when tracing is off or the request has no usable request ID, and never
  turns off a trace that came from upstream.
  """
  @spec force() :: boolean()
  def force do
    case Process.get(@key) do
      %{traced: true, reason: :sampled} = ctx ->
        # Code that forces a trace wins over random sampling: it is no longer a sampled-404 drop.
        Process.put(@key, %{ctx | reason: :forced})
        true

      %{traced: true} ->
        true

      %{} = ctx ->
        trace!(ctx, :forced, nil)
        remember_job_rid(ctx)
        true

      _ ->
        false
    end
  end

  @doc "Whether the request or job running in this process is traced."
  @spec traced?() :: boolean()
  def traced? do
    match?(%{traced: true}, Process.get(@key))
  end

  @doc "The request ID of the traced request or job running in this process, or `nil`."
  @spec request_id() :: String.t() | nil
  def request_id do
    case Process.get(@key) do
      %{traced: true, rid: rid} -> rid
      _ -> nil
    end
  end

  @doc """
  The job metadata that carries the current traced request into an Oban job
  (`Oban.Job.new(args, meta: UpstatePhoenix.Trace.meta())`). Empty when the request is not
  traced. Workers that `use UpstatePhoenix.Trace.Worker` add it themselves.
  """
  @spec meta() :: map()
  def meta do
    case context() do
      ctx when map_size(ctx) > 0 -> %{"upstate_trace" => ctx}
      _ -> %{}
    end
  end

  @doc """
  The current traced request as a small map with string keys (`"request_id"`, `"traceparent"`,
  `"tracestate"`), safe to store as JSON next to work handed off outside HTTP and Oban: an inbox table
  row, a custom queue message. Empty (`%{}`) when the request
  is not traced. Pass it to `continue/3` where the work is picked up.
  """
  @spec context() :: map()
  def context do
    case Process.get(@key) do
      %{traced: true} = ctx ->
        if current?(ctx), do: do_context(ctx), else: %{}

      _ ->
        %{}
    end
  rescue
    _ -> %{}
  end

  defp do_context(ctx) do
    {headers, ctx} = propagation(ctx, ctx.span)
    Process.put(@key, ctx)

    %{
      "request_id" => ctx.rid,
      "traceparent" => header(headers, "traceparent"),
      "tracestate" => header(headers, "tracestate")
    }
  rescue
    _ -> %{}
  end

  @doc """
  Runs `fun` as a traced `job` step called `name`, continuing a request stored with
  `context/0`, and returns what `fun` returns. The context may be the bare map or the
  `%{"upstate_trace" => context}` wrapper (string or atom keys). Queries, outbound calls and
  jobs enqueued inside `fun` join the original request.

  When the context is missing, invalid or not signed for that request, or tracing is off, `fun`
  just runs. The trace of the surrounding request or job is restored afterwards, also when
  `fun` raises (the error still propagates).
  """
  @spec continue(map() | nil, String.t(), (-> result)) :: result when result: var
  # `continue/2` names the step "ContinuedTrace".
  def continue(context, name \\ "ContinuedTrace", fun) when is_function(fun, 0) do
    case safe_begin_continue(context) do
      nil -> fun.()
      {ctx, previous} -> run_continued(ctx, previous, name, fun)
    end
  end

  defp run_continued(ctx, {prev_ctx, prev_rid}, name, fun) do
    Process.put(@key, ctx)
    remember_job_rid(ctx)
    started = System.monotonic_time()

    try do
      result = fun.()
      finish_continued(name, started, false, nil)
      result
    catch
      kind, reason ->
        stack = __STACKTRACE__
        finish_continued(name, started, true, safe_class(kind, reason))
        :erlang.raise(kind, reason, stack)
    after
      restore(@key, prev_ctx)
      restore(@job_rid, prev_rid)
    end
  end

  defp restore(key, nil), do: Process.delete(key)
  defp restore(key, value), do: Process.put(key, value)

  defp safe_class(kind, reason) do
    class_of(kind, reason)
  rescue
    _ -> nil
  end

  defp finish_continued(name, started, error?, class) do
    case Process.get(@key) do
      %{traced: true} = ctx ->
        ms = native_ms(System.monotonic_time() - started)

        emit_full(
          ctx,
          "job",
          name |> JobRuns.sanitize_name() |> name_or("job"),
          ms,
          error?,
          class
        )

      _ ->
        :ok
    end

    :ok
  rescue
    _ -> :ok
  end

  # Returns `{traced_ctx, previous}` for a context that verifies, else nil. Never raises.
  defp safe_begin_continue(context) do
    with %{"request_id" => rid, "traceparent" => tp, "tracestate" => ts}
         when is_binary(rid) and is_binary(tp) and is_binary(ts) <- normalize_context(context),
         rid when is_binary(rid) <- valid_id(rid),
         cfg when not is_nil(cfg) <- settings(),
         {:ok, parent, others} <- verify_decision([tp], [ts], rid, cfg) do
      previous = {Process.get(@key), Process.get(@job_rid)}

      ctx = %{
        kind: :job,
        traced: false,
        rid: rid,
        cfg: cfg,
        t0: System.monotonic_time(:microsecond),
        at: System.os_time(:millisecond),
        gen: generation(),
        steps: [],
        kept: 0,
        seen: 0,
        min_score: 0,
        parent: nil,
        others: others,
        sig: nil
      }

      {trace!(ctx, :inherited, parent), previous}
    else
      _ -> nil
    end
  rescue
    _ -> nil
  end

  defp normalize_context(%{} = map) do
    map = stringify(map)

    case map do
      %{"upstate_trace" => %{} = inner} -> stringify(inner)
      _ -> map
    end
  end

  defp normalize_context(_), do: nil

  defp stringify(map) do
    Map.new(map, fn
      {k, v} when is_atom(k) -> {Atom.to_string(k), v}
      pair -> pair
    end)
  end

  @doc """
  The headers to add to a call to one of your own services (`x-request-id`, `traceparent`,
  `tracestate`) for a URL or host on the `trace_propagate_hosts` allowlist, else `[]`.
  """
  @spec headers_for(String.t() | URI.t()) :: [{String.t(), String.t()}]
  def headers_for(url_or_host) do
    with %{traced: true} = ctx <- Process.get(@key),
         true <- current?(ctx),
         host when is_binary(host) <- host_of(url_or_host),
         true <- allowed_host?(host) do
      span = random_id(8)
      {headers, ctx} = propagation(ctx, span)
      Process.put(@key, ctx)
      headers
    else
      _ -> []
    end
  rescue
    _ -> []
  end

  ## Settings

  @doc false
  # The key block from the settings answer, or nil while tracing is off.
  def settings do
    case :ets.lookup(:upstate_phoenix_settings, :trace) do
      [{:trace, %{} = cfg}] -> cfg
      _ -> nil
    end
  rescue
    ArgumentError -> nil
  end

  @doc false
  # `trace` part of an answer body: a config map, or `:off`.
  def parse_settings(%{"trace" => %{"kid" => kid, "secret" => secret} = block})
      when is_binary(kid) and is_binary(secret) do
    previous =
      case block["previous"] do
        [%{"kid" => k, "secret" => s} | _] when is_binary(k) and is_binary(s) ->
          if valid_kid?(k) and s != "", do: [{k, s}], else: []

        _ ->
          []
      end

    if valid_kid?(kid) and secret != "" do
      %{
        rate: rate(block["rate"]),
        current: {kid, secret},
        keys: Map.new([{kid, secret} | previous]),
        max_steps: block["max_steps"] |> int(@max_steps) |> min(@max_steps) |> max(1),
        max_age: block["force_token_max_age"] |> int(3600) |> min(3600) |> max(1),
        more_query_text: block["more_query_text"] == true
      }
    else
      :off
    end
  end

  def parse_settings(_body), do: :off

  defp valid_kid?(kid), do: Regex.match?(~r/\A[A-Za-z0-9_\-]{1,32}\z/, kid)

  defp rate(n) when is_number(n), do: n |> max(0) |> min(1) |> Kernel.*(1.0)
  defp rate(_), do: 0.0

  defp int(n, _default) when is_integer(n), do: n
  defp int(_n, default), do: default

  @doc false
  # Bumped whenever tracing goes off: what was collected before is never sent after.
  def generation do
    case :ets.lookup(:upstate_phoenix_settings, :trace_gen) do
      [{:trace_gen, n}] -> n
      _ -> 0
    end
  rescue
    ArgumentError -> 0
  end

  defp current?(%{gen: gen}), do: settings() != nil and gen == generation()
  defp current?(_), do: false

  ## The decision

  @doc false
  # position in [0, 1) for a request id under a secret.
  def position(secret, request_id) do
    <<u::unsigned-big-64, _::binary>> = hmac(secret, request_id)
    bsr(u, 11) / @two53
  end

  @doc false
  def keep?(secret, request_id, rate), do: position(secret, request_id) < rate

  @doc false
  def trace_id(request_id) do
    :sha256 |> :crypto.hash(request_id) |> Base.encode16(case: :lower) |> binary_part(0, 32)
  end

  @doc false
  def signature(secret, request_id), do: secret |> hmac(request_id) |> Base.encode16(case: :lower)

  defp hmac(secret, data), do: :crypto.mac(:hmac, :sha256, secret, data)

  @doc false
  # A force token, checked offline against the known keys.
  def verify_token(token, cfg, now \\ System.os_time(:second))

  def verify_token(token, %{keys: keys, max_age: max_age}, now)
      when is_binary(token) and byte_size(token) <= 256 do
    with ["ft1", kid, exp, nonce, mac] <- String.split(token, "."),
         {:ok, secret} <- Map.fetch(keys, kid),
         {exp, ""} when exp >= now - 60 and exp <= now + max_age + 60 <- Integer.parse(exp) do
      expected =
        signature_of(
          secret,
          "force-trace\n" <> kid <> "\n" <> Integer.to_string(exp) <> "\n" <> nonce
        )

      Plug.Crypto.secure_compare(expected, mac)
    else
      _ -> false
    end
  end

  def verify_token(_token, _cfg, _now), do: false

  defp signature_of(secret, message), do: signature(secret, message)

  @doc false
  # The incoming decision: a valid traceparent plus a tracestate this app can verify.
  # Returns `{:ok, parent_span, other_tracestate}` or `:none`.
  def verify_decision(traceparent, tracestate, request_id, cfg) do
    with [parent] <- traceparent,
         {:ok, trace, span} <- parse_traceparent(parent),
         true <- trace == trace_id(request_id),
         {upstate, others} when is_binary(upstate) <- split_tracestate(tracestate),
         [kid, sig] <- String.split(upstate, ".", parts: 2),
         {:ok, secret} <- Map.fetch(cfg.keys, kid),
         true <- Plug.Crypto.secure_compare(signature(secret, request_id), sig) do
      {:ok, span, others}
    else
      _ -> :none
    end
  end

  defp parse_traceparent(value) do
    case String.split(String.trim(value), "-") do
      ["00", trace, span, "01"] when byte_size(trace) == 32 and byte_size(span) == 16 ->
        if lower_hex?(trace) and lower_hex?(span) and span != "0000000000000000",
          do: {:ok, trace, span}

      _ ->
        nil
    end
  end

  defp lower_hex?(text), do: Regex.match?(~r/\A[0-9a-f]+\z/, text)

  # The first `upstate=` member, and the other vendors' members (bounded) to pass on.
  defp split_tracestate(headers) when is_list(headers) and headers != [] do
    members =
      headers
      |> Enum.flat_map(&String.split(&1, ","))
      |> Enum.map(&String.trim/1)
      |> Enum.reject(&(&1 == ""))

    {mine, others} = Enum.split_with(members, &String.starts_with?(&1, "upstate="))

    case mine do
      ["upstate=" <> value | _] -> {value, bound_others(others)}
      _ -> nil
    end
  end

  defp split_tracestate(_), do: nil

  defp bound_others(others) do
    {kept, _} =
      Enum.reduce(Enum.take(others, 31), {[], 0}, fn member, {acc, size} ->
        if size + byte_size(member) + 1 <= @max_other_state,
          do: {[member | acc], size + byte_size(member) + 1},
          else: {acc, size}
      end)

    Enum.reverse(kept)
  end

  ## Requests

  @doc false
  # Called when a router dispatch starts (a new request in this process).
  def begin_request(%{conn: %Plug.Conn{} = conn}) do
    # A new request never inherits the previous request's generated id, even with tracing off.
    Process.delete(@generated_rid)

    case settings() do
      nil ->
        Process.delete(@key)

      cfg ->
        rid = request_id_of(conn) || generated_id(conn)

        if rid do
          decide(:request, cfg, rid, conn, false)
        else
          Process.delete(@key)
        end
    end

    :ok
  rescue
    _ -> Process.delete(@key) && :ok
  end

  def begin_request(_metadata) do
    Process.delete(@generated_rid)
    Process.delete(@key)
    :ok
  end

  @doc false
  # Called when a connected LiveView callback starts. There is no conn, and a logger request id
  # set in the LiveView process outlives one callback, so every callback gets a new id.
  def begin_live do
    Process.delete(@generated_rid)

    case settings() do
      nil ->
        Process.delete(@key)

      cfg ->
        rid = live_id()
        Process.put(@generated_rid, rid)
        decide(:request, cfg, rid, nil, false)
    end

    :ok
  rescue
    _ -> Process.delete(@key) && :ok
  end

  defp live_id, do: Base.url_encode64(:crypto.strong_rand_bytes(18), padding: false)

  @doc false
  # Called when an Oban job starts.
  def begin_job(job) when is_map(job) do
    case Process.get(@key) do
      %{} = enclosing ->
        # Run inline inside a request or job: it belongs to that trace, and a forced worker
        # raises it.
        Process.put(@nested, Process.get(@nested, 0) + 1)
        if worker_forced(job), do: force()
        :ok

      _ ->
        start_job(job)
    end
  rescue
    _ -> Process.delete(@key) && :ok
  end

  def begin_job(_job), do: (Process.delete(@key) && :ok) || :ok

  defp start_job(%{meta: meta} = job) do
    case settings() do
      nil ->
        Process.delete(@key)

      cfg ->
        envelope = if is_map(meta), do: Map.get(meta, "upstate_trace"), else: nil
        forced = worker_forced(job)

        rid =
          case envelope do
            %{"request_id" => id} when is_binary(id) -> valid_id(id)
            _ -> nil
          end

        rid = rid || if(forced, do: forced_job_id(job))

        if rid,
          do: decide(:job, cfg, rid, envelope, forced),
          else: Process.delete(@key)
    end

    :ok
  rescue
    _ -> Process.delete(@key) && :ok
  end

  defp decide(kind, cfg, rid, source, forced) do
    now_us = System.monotonic_time(:microsecond)
    at_ms = System.os_time(:millisecond)

    ctx = %{
      kind: kind,
      traced: false,
      rid: rid,
      cfg: cfg,
      t0: now_us,
      at: at_ms,
      gen: generation(),
      steps: [],
      kept: 0,
      seen: 0,
      min_score: 0,
      parent: nil,
      others: [],
      sig: nil
    }

    {tp, ts, token} = incoming(kind, source)

    ctx =
      case verify_decision(tp, ts, rid, cfg) do
        {:ok, parent, others} ->
          trace!(%{ctx | others: others}, :inherited, parent)

        :none ->
          cond do
            token != nil and verify_token(token, cfg) and force_budget?() ->
              trace!(ctx, :forced, nil)

            forced == true ->
              trace!(ctx, :forced, nil)

            sampled?(cfg, rid, floor()) ->
              trace!(ctx, :sampled, nil)

            true ->
              ctx
          end
      end

    Process.put(@key, ctx)
    remember_job_rid(ctx)
    :ok
  end

  # Error capture can run after the context is cleared; a traced job's id stays readable.
  defp remember_job_rid(%{kind: :job, traced: true, rid: rid}), do: Process.put(@job_rid, rid)
  defp remember_job_rid(_ctx), do: :ok

  defp incoming(:request, %Plug.Conn{} = conn) do
    {Plug.Conn.get_req_header(conn, "traceparent"), Plug.Conn.get_req_header(conn, "tracestate"),
     case Plug.Conn.get_req_header(conn, "x-upstate-trace") do
       [token | _] -> token
       _ -> follow_param(conn)
     end}
  end

  defp incoming(:job, %{"traceparent" => tp, "tracestate" => ts})
       when is_binary(tp) and is_binary(ts),
       do: {[tp], [ts], nil}

  defp incoming(_kind, _source), do: {nil, nil, nil}

  # `?upstate_follow=<token>` is the link form of the `x-upstate-trace` header (the setup page's
  # "follow one request" link). Read from the raw query string, never stored, logged or recorded.
  defp follow_param(%Plug.Conn{query_string: qs}) when is_binary(qs) and qs != "" do
    if String.contains?(qs, "upstate_follow=") do
      qs
      |> URI.query_decoder()
      |> Enum.find_value(fn
        {"upstate_follow", token} when byte_size(token) <= 256 -> token
        _ -> nil
      end)
    end
  rescue
    _ -> nil
  end

  defp follow_param(_conn), do: nil

  defp worker_forced(%{worker: worker}) when is_binary(worker) do
    module =
      worker
      |> String.replace_prefix("Elixir.", "")
      |> then(&String.to_existing_atom("Elixir." <> &1))

    if Code.ensure_loaded?(module) and function_exported?(module, :__upstate_trace__, 0) do
      module.__upstate_trace__()
    else
      nil
    end
    |> case do
      opts when is_list(opts) -> Keyword.get(opts, :force, false) == true
      _ -> false
    end
  rescue
    _ -> false
  end

  defp worker_forced(_job), do: false

  defp floor do
    case Application.get_env(:upstate_phoenix, :trace_rate_floor) do
      n when is_number(n) -> n |> max(0) |> min(1)
      _ -> 0
    end
  end

  defp sampled?(cfg, rid, floor) do
    {_kid, secret} = cfg.current
    rate = max(cfg.rate, floor)
    rate > 0 and keep?(secret, rid, rate)
  end

  # Marks the context traced (callers only pass an untraced one).
  defp trace!(ctx, reason, parent) do
    Process.put(@key, ctx)
    ctx = %{ctx | traced: true, parent: parent} |> Map.put(:reason, reason)
    ctx = Map.merge(ctx, %{span: random_id(8), trace: trace_id(ctx.rid)})
    Process.put(@key, ctx)
    ctx
  end

  defp force_budget? do
    minute = div(System.os_time(:second), 60)
    key = {:force, minute}
    n = :ets.update_counter(:upstate_phoenix_settings, key, 1, {key, 0})
    if n == 1, do: :ets.delete(:upstate_phoenix_settings, {:force, minute - 1})
    n <= @max_force_per_minute
  rescue
    _ -> false
  end

  @doc false
  # Raises the trace rate for the requests that reach this call (a plug with `floor:`).
  def raise_floor(floor) when is_number(floor) do
    case Process.get(@key) do
      %{traced: false, cfg: cfg, rid: rid} = ctx ->
        if sampled?(cfg, rid, floor), do: trace!(ctx, :sampled, nil)
        :ok

      _ ->
        :ok
    end
  end

  @doc false
  # The id on the wire: the raw incoming header (Plug.RequestId replaces short or long
  # ones), else the one Plug generated. An incoming header that is not a usable id is never
  # traced, whatever Plug put in its place.
  def request_id_of(%Plug.Conn{} = conn) do
    case Plug.Conn.get_req_header(conn, "x-request-id") do
      [id | _] ->
        valid_id(id)

      _ ->
        case Plug.Conn.get_resp_header(conn, "x-request-id") do
          [id | _] -> valid_id(id)
          _ -> Process.get(@generated_rid) || valid_id(logger_request_id())
        end
    end
  end

  def request_id_of(_conn), do: Process.get(@generated_rid) || valid_id(logger_request_id())

  # An app with no request id anywhere (no Plug.RequestId, or one on a custom header) still
  # gets traced: the id then lives only in the trace context. A header that is present but
  # unusable is never replaced.
  defp generated_id(%Plug.Conn{} = conn) do
    if absent_id?(conn) do
      id = Base.url_encode64(:crypto.strong_rand_bytes(18), padding: false)
      # Kept for the request's lifetime (reset by the next begin_request) so slow-request
      # samples and exception reports, which can run after the trace context is cleared,
      # carry the same id.
      Process.put(@generated_rid, id)
      id
    end
  end

  defp absent_id?(conn) do
    Plug.Conn.get_req_header(conn, "x-request-id") == [] and
      Plug.Conn.get_resp_header(conn, "x-request-id") == [] and
      logger_request_id() == nil
  end

  defp logger_request_id, do: Keyword.get(Logger.metadata(), :request_id)

  defp valid_id(id) when is_binary(id), do: if(Regex.match?(@request_id, id), do: id)
  defp valid_id(_), do: nil

  ## Collecting

  @doc false
  def on_query(measurements, metadata) do
    case Process.get(@key) do
      %{traced: true} = ctx ->
        dur_us = query_us(measurements)
        error? = match?({:error, _}, Map.get(metadata, :result))
        class = if error?, do: @error_class, else: @query_class

        raw =
          case Map.get(metadata, :query) do
            q when is_binary(q) and byte_size(q) > @max_raw_sql -> :too_long
            q when is_binary(q) -> q
            _ -> nil
          end

        if raw do
          entry =
            {:query, offset(ctx), dur_us, raw, Map.get(metadata, :repo), error?,
             error_class_of(metadata)}

          Process.put(@key, keep(ctx, class * @class_base + dur_us, entry))
        end

        :ok

      _ ->
        :ok
    end
  rescue
    _ -> :ok
  end

  defp query_us(%{total_time: t}) when is_integer(t),
    do: System.convert_time_unit(t, :native, :microsecond)

  defp query_us(measurements) do
    native =
      Enum.reduce([:query_time, :decode_time, :queue_time], 0, fn key, acc ->
        case measurements do
          %{^key => t} when is_integer(t) -> acc + t
          _ -> acc
        end
      end)

    System.convert_time_unit(native, :native, :microsecond)
  end

  @doc false
  def on_http(duration, meta) do
    case Process.get(@key) do
      %{traced: true} = ctx ->
        dur_us = System.convert_time_unit(duration, :native, :microsecond)
        name = http_name(meta)
        span = span_from_headers(meta, ctx) || random_id(8)
        error? = http_error?(meta)
        class = if error?, do: @error_class, else: @http_class
        entry = {:http, offset(ctx), dur_us, name, span, error?}
        Process.put(@key, keep(ctx, class * @class_base + dur_us, entry))
        :ok

      _ ->
        :ok
    end
  rescue
    _ -> :ok
  end

  defp http_error?(%{result: {:error, _}}), do: true
  defp http_error?(%{result: {:ok, %{status: status}}}) when is_integer(status), do: status >= 500
  defp http_error?(%{kind: _, reason: _}), do: true
  defp http_error?(_), do: false

  defp http_name(%{request: %{host: host} = request}) when is_binary(host) do
    method =
      case Map.get(request, :method) do
        m when is_binary(m) -> m
        m when is_atom(m) and not is_nil(m) -> Atom.to_string(m)
        _ -> ""
      end

    Performance.http_name(method, host)
  end

  defp http_name(_), do: "HTTP"

  # The span of the call is the one its own outgoing traceparent carries.
  defp span_from_headers(%{request: %{headers: headers}}, %{trace: trace})
       when is_list(headers) do
    Enum.find_value(headers, fn
      {name, value} when is_binary(name) and is_binary(value) ->
        with true <- String.downcase(name) == "traceparent",
             ["00", ^trace, span, "01"] <- String.split(value, "-") do
          span
        else
          _ -> nil
        end

      _ ->
        nil
    end)
  end

  defp span_from_headers(_meta, _ctx), do: nil

  # Start offset (µs from the root's start) of a step that just ended.
  defp offset(ctx), do: System.monotonic_time(:microsecond) - ctx.t0

  # Holds at most `max_steps - 1` steps besides the root; beyond that the lowest scored step
  # is replaced (errors, then outbound calls, then the slowest queries stay) and counted.
  defp keep(%{kept: kept, cfg: cfg} = ctx, score, entry) do
    limit = cfg.max_steps - 1
    ctx = %{ctx | seen: ctx.seen + 1}

    cond do
      limit <= 0 ->
        ctx

      kept < limit ->
        steps = [{score, entry} | ctx.steps]
        min = if kept + 1 == limit, do: steps |> Enum.map(&elem(&1, 0)) |> Enum.min(), else: 0
        %{ctx | steps: steps, kept: kept + 1, min_score: min}

      score > ctx.min_score ->
        lowest = Enum.min_by(ctx.steps, &elem(&1, 0))
        steps = [{score, entry} | List.delete(ctx.steps, lowest)]
        %{ctx | steps: steps, min_score: steps |> Enum.map(&elem(&1, 0)) |> Enum.min()}

      true ->
        ctx
    end
  end

  ## Finishing

  @doc false
  # A router dispatch finished. `sampled?` is true when the slow-request sampler kept it.
  def finish_request(metadata, duration, error?, sampled?) do
    status = response_status(metadata)

    case Process.delete(@key) do
      # A request picked by random sampling that ends in 404 (a scanner probe, a stale link) is
      # not worth a trace sample: its buffered steps are discarded, nothing is sent. Forced and
      # inherited traces are still sent.
      %{traced: true, reason: :sampled} when status == 404 ->
        :ok

      %{traced: true} = ctx ->
        ms = native_ms(duration)
        name = request_name(metadata)
        emit_full(ctx, "request", name, ms, error?, error_class(metadata), status)

      %{rid: _} = ctx when error? == true or sampled? == true ->
        ms = native_ms(duration)

        partial(ctx, "request", request_name(metadata), ms, error?, error_class(metadata), status)

      _ ->
        :ok
    end

    :ok
  rescue
    _ -> :ok
  end

  @doc false
  # A connected LiveView callback finished. Like `finish_request/4`, without a response status.
  def finish_live(name, duration, error?, sampled?, metadata) do
    case Process.delete(@key) do
      %{traced: true} = ctx ->
        emit_full(ctx, "request", clean(name), native_ms(duration), error?, error_class(metadata))

      %{rid: _} = ctx when error? == true or sampled? == true ->
        partial(ctx, "request", clean(name), native_ms(duration), error?, error_class(metadata))

      _ ->
        :ok
    end

    :ok
  rescue
    _ -> :ok
  end

  @doc false
  def finish_job(job, duration, error?, sampled?, metadata) do
    if nested?(), do: :ok, else: do_finish_job(job, duration, error?, sampled?, metadata)
  end

  defp nested? do
    case Process.get(@nested, 0) do
      n when n > 0 ->
        Process.put(@nested, n - 1)
        true

      _ ->
        false
    end
  end

  defp do_finish_job(job, duration, error?, sampled?, metadata) do
    case Process.delete(@key) do
      %{traced: true} = ctx ->
        emit_full(ctx, "job", job_name(job), native_ms(duration), error?, error_class(metadata))

      %{rid: _} = ctx when error? == true or sampled? == true ->
        partial(ctx, "job", job_name(job), native_ms(duration), error?, error_class(metadata))

      _ ->
        :ok
    end

    :ok
  rescue
    _ -> :ok
  end

  @doc false
  # The request id a job carries (for linking its error), when it has a usable one.
  # The active trace context's ID wins (a forced job trace uses its own ID, whatever inherited
  # metadata says), then the inherited metadata, then a forced job's own ID.
  def job_request_id(job) do
    case Process.get(@key) do
      %{traced: true, rid: rid} ->
        rid

      _ ->
        case job do
          %{meta: %{"upstate_trace" => %{"request_id" => id}}} ->
            valid_id(id)

          _ ->
            Process.get(@job_rid) || if(worker_forced(job), do: forced_job_id(job))
        end
    end
  end

  # Without an inherited request id a forced job is its own trace. The id mixes the job's
  # insert time in, so two apps' jobs with the same local id do not share a trace.
  defp forced_job_id(%{id: id} = job) do
    seed = "#{id}|#{inspect(Map.get(job, :inserted_at))}|#{Map.get(job, :queue)}"
    hash = :sha256 |> :crypto.hash(seed) |> Base.encode16(case: :lower) |> binary_part(0, 8)
    valid_id("job-#{id}-#{hash}")
  end

  defp forced_job_id(_job), do: nil

  @doc false
  def drop_request, do: Process.delete(@key) && :ok

  @doc false
  # A cancelled or snoozed run is not traced.
  def drop, do: if(nested?(), do: :ok, else: Process.delete(@key) && :ok)

  # The response status of the request, from the conn at the end of the dispatch.
  # A request that ended in an exception gets the status Plug.Exception maps it to (a 404 for
  # Ecto.NoResultsError or Phoenix.Router.NoRouteError, else 500), as Phoenix renders it.
  defp response_status(%{kind: kind, reason: reason} = metadata) do
    exception_status(kind, reason) || conn_status(metadata)
  end

  defp response_status(metadata), do: conn_status(metadata)

  defp conn_status(%{conn: %{status: status}}) when is_integer(status), do: status
  defp conn_status(_), do: nil

  defp exception_status(_kind, %Plug.Conn.WrapperError{kind: k, reason: r}),
    do: exception_status(k, r)

  defp exception_status(:error, reason) do
    case Exception.normalize(:error, reason) do
      %{__exception__: true} = exception -> Plug.Exception.status(exception)
      _ -> 500
    end
  rescue
    _ -> nil
  end

  # Exits and throws become a 500.
  defp exception_status(kind, _reason) when kind in [:exit, :throw], do: 500
  defp exception_status(_kind, _reason), do: nil

  defp native_ms(duration),
    do: System.convert_time_unit(duration, :native, :microsecond) / 1000

  defp job_name(%{worker: worker}) when is_binary(worker),
    do:
      worker |> String.replace_prefix("Elixir.", "") |> JobRuns.sanitize_name() |> name_or("job")

  defp job_name(_), do: "job"

  defp request_name(metadata) do
    case Map.get(metadata, :name) || Actions.action_name(metadata) do
      name when is_binary(name) -> clean(name)
      _ -> metadata |> Map.get(:route) |> route_name()
    end
  end

  defp route_name(route) when is_binary(route), do: clean(route)
  defp route_name(_), do: "request"

  defp clean(name) do
    name
    |> String.replace(~r/[^A-Za-z0-9_:#\/.\-*{}]/u, "_")
    |> String.slice(0, @max_name)
    |> name_or("request")
  end

  defp name_or(nil, default), do: default
  defp name_or("", default), do: default
  defp name_or(name, _default), do: name

  # The class name of the exception, never its message.
  defp error_class(%{kind: kind, reason: reason}), do: class_of(kind, reason)
  defp error_class(%{error: reason}) when not is_nil(reason), do: class_of(:error, reason)
  defp error_class(_), do: nil

  defp error_class_of(%{result: {:error, reason}}), do: class_of(:error, reason)
  defp error_class_of(_), do: nil

  defp class_of(_kind, %Plug.Conn.WrapperError{kind: k, reason: r}), do: class_of(k, r)

  defp class_of(:error, reason) do
    case Exception.normalize(:error, reason) do
      %{__exception__: true, __struct__: module} ->
        module |> Atom.to_string() |> String.replace_prefix("Elixir.", "") |> String.slice(0, 200)

      _ ->
        nil
    end
  rescue
    _ -> nil
  end

  defp class_of(_kind, _reason), do: nil

  defp emit_full(ctx, kind, name, ms, error?, class, status \\ nil) do
    if current?(ctx), do: do_emit_full(ctx, kind, name, ms, error?, class, status)
  end

  defp do_emit_full(ctx, kind, name, ms, error?, class, status) do
    dropped = max(ctx.seen - ctx.kept, 0)

    root =
      step(ctx, ctx.span, ctx.parent, kind, name, 0, ms, error?, class, "full")
      |> Map.put("dropped", dropped)
      |> put("status", status)

    children =
      for {_score, entry} <- ctx.steps, do: child(ctx, entry)

    Steps.push([root | Enum.reject(children, &is_nil/1)], ctx.gen)
  end

  defp child(ctx, {:query, off, dur_us, raw, repo, error?, class}) do
    {name, withheld, shown_more} =
      case raw do
        :too_long ->
          {"[statement too long]", nil, nil}

        sql ->
          {text, withheld, shown_more} =
            SqlText.step_text(sql, SqlText.dialect_of(repo), query_rule(ctx))

          {Scrubber.cut(text, @max_name), withheld, shown_more}
      end

    step(
      ctx,
      random_id(8),
      ctx.span,
      "query",
      name,
      off - dur_us,
      dur_us / 1000,
      error?,
      class,
      "full"
    )
    |> put("withheld", withheld)
    |> put("shown_more", shown_more && Atom.to_string(shown_more))
  end

  defp child(ctx, {:http, off, dur_us, name, span, error?}) do
    step(
      ctx,
      span,
      ctx.span,
      "http_out",
      Scrubber.cut(name, @max_name),
      off - dur_us,
      dur_us / 1000,
      error?,
      nil,
      "full"
    )
  end

  defp child(_ctx, _entry), do: nil

  # `nil`, `:app` or `:project`: which switch turned on the looser query rule.
  defp query_rule(ctx) do
    cond do
      Application.get_env(:upstate_phoenix, :trace_more_query_text) == true -> :app
      Map.get(ctx.cfg, :more_query_text) == true -> :project
      true -> nil
    end
  end

  defp step(ctx, span, parent, kind, name, start_off, ms, error?, class, journey) do
    start_off = if kind in ["request", "job"], do: 0, else: start_off
    at = ctx.at + div(max(start_off, 0), 1000)

    %{
      "request_id" => ctx.rid,
      "trace_id" => Map.get(ctx, :trace) || trace_id(ctx.rid),
      "span_id" => span,
      "kind" => kind,
      "name" => name,
      "at" => at |> DateTime.from_unix!(:millisecond) |> DateTime.to_iso8601(),
      "duration_ms" => ms |> max(0) |> min(3_600_000) |> Kernel.*(1.0) |> Float.round(1),
      "error" => error? == true,
      "journey" => journey
    }
    |> put("parent_span_id", parent)
    |> put("error_class", class)
    |> put("service", service())
  end

  defp put(map, _key, nil), do: map
  defp put(map, key, value), do: Map.put(map, key, value)

  defp service do
    case Application.get_env(:upstate_phoenix, :trace_service) do
      name when is_binary(name) and name != "" -> String.slice(name, 0, 100)
      _ -> nil
    end
  end

  # One slow or failing step of a request that was not traced.
  defp partial(ctx, kind, name, ms, error?, class, status \\ nil) do
    if current?(ctx), do: do_partial(ctx, kind, name, ms, error?, class, status)
  end

  defp do_partial(ctx, kind, name, ms, error?, class, status) do
    minute = div(System.os_time(:second), 60)
    key = {:partial, minute}
    n = :ets.update_counter(:upstate_phoenix_settings, key, 1, {key, 0})
    if n == 1, do: :ets.delete(:upstate_phoenix_settings, {:partial, minute - 1})

    if n <= @max_partial_per_minute do
      wire =
        step(ctx, random_id(8), nil, kind, name, 0, ms, error?, class, "partial")
        |> Map.put("dropped", 0)
        |> put("status", status)

      Steps.push([wire], ctx.gen)
    end
  rescue
    _ -> :ok
  end

  ## Propagation

  # The outgoing headers for a call made by `span`, signed with the current key.
  defp propagation(ctx, span) do
    {kid, secret} = ctx.cfg.current
    sig = ctx.sig || "#{kid}.#{signature(secret, ctx.rid)}"
    state = Enum.join(["upstate=" <> sig | ctx.others], ",")

    headers = [
      {"x-request-id", ctx.rid},
      {"traceparent", "00-#{ctx.trace}-#{span}-01"},
      {"tracestate", state}
    ]

    {headers, %{ctx | sig: sig}}
  end

  defp header(headers, name) do
    {_, value} = List.keyfind(headers, name, 0)
    value
  end

  defp host_of(%URI{host: host}), do: host

  defp host_of(url) when is_binary(url) do
    case URI.parse(url) do
      %URI{host: host} when is_binary(host) -> host
      _ -> url
    end
  end

  defp host_of(_), do: nil

  @doc false
  # Takes what this reporter added off a request bound for a host that is not allowed (a
  # reused request, a redirect). Only headers it put there are touched.
  def strip(request, req_request) do
    request =
      if Process.get(@key),
        do: req_request.delete_header(request, "x-upstate-trace"),
        else: request

    case req_request.get_private(request, :upstate_trace) do
      rid when is_binary(rid) ->
        request = req_request.delete_header(request, "traceparent")
        request = req_request.delete_header(request, "tracestate")
        request = %{request | private: Map.delete(request.private, :upstate_trace)}

        if req_request.get_header(request, "x-request-id") == [rid],
          do: req_request.delete_header(request, "x-request-id"),
          else: request

      _ ->
        request
    end
  end

  @doc false
  def allowed_host?(host) when is_binary(host) do
    host = String.downcase(host)

    :upstate_phoenix
    |> Application.get_env(:trace_propagate_hosts)
    |> Kernel.||(System.get_env("UPSTATE_TRACE_PROPAGATE_HOSTS") || "")
    |> hosts()
    |> Enum.any?(&(&1 == host))
  end

  defp hosts(list) when is_list(list),
    do: Enum.map(list, &(&1 |> to_string() |> String.downcase()))

  defp hosts(text) when is_binary(text),
    do:
      text
      |> String.split(",", trim: true)
      |> Enum.map(&(&1 |> String.trim() |> String.downcase()))

  defp hosts(_), do: []

  defp random_id(bytes) do
    id = :crypto.strong_rand_bytes(bytes)

    if id == :binary.copy(<<0>>, bytes),
      do: random_id(bytes),
      else: Base.encode16(id, case: :lower)
  end

  @doc false
  # Whether this VM may keep and send steps now.
  def allowed? do
    Config.trace_allowed?() and settings() != nil and Config.errors_enabled?()
  end
end
