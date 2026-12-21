defmodule UpstatePhoenix.Performance do
  @moduledoc """
  Where a request's or job's time went, slow-request samples and N+1 hints, reported as the
  `performance` section of the app-report batch. Everything is computed in this VM;
  query values never leave the app.

  Off until Upstate says otherwise. The settings answer (`UpstatePhoenix.Settings`) carries
  `"performance": "above_p95"` (`off`, `slowest`, `above_p95` or `all`) while error reporting is on. Without it, or with
  `config :upstate_phoenix, performance: false` (or `UPSTATE_PERFORMANCE=0`), nothing is
  measured beyond what `actions` already holds and no frame detail is kept.

  ## What is measured

  Per request (router dispatch) and per Oban job, in the process that ran it:

    * `db`: Ecto query, decode and pool queue time (as `actions` already measures it);
    * `view`: `[:phoenix, :controller, :render]`, minus the database and HTTP time spent inside it;
    * `http`: `[:finch, :request, :stop]` when Finch is loaded. Req is built on Finch, so it is
      counted through the same event. The span carries `HTTP METHOD host`, never a path or query;
    * `other`: the rest of the total (never negative).

  Work in other processes (a `Task`, for example) is not attributed, as for `actions`.

  ## Tail sampling

  The slowest request or job of each endpoint or worker in each minute is kept as a span tree
  (at most 8 spans, the longest; the rest are counted in `spans_dropped`; at most 16 KB). SQL
  text is normalised before it is sent: string and number literals, `$n` placeholders and
  lists collapse to `?`, then it is scrubbed (`UpstatePhoenix.Scrubber`) and cut to 1,024 bytes.
  A statement that cannot be reduced with certainty on its database's dialect is sent as
  `[query withheld]` (its duration is kept), and so is every statement of an unrecognised
  adapter. HTTP spans show `[ip]` for a host that is an IP address.
  Which windows are sent depends on the environment's sampling level:

    * `slowest`: at most 3 endpoints an hour, the first windows to qualify;
    * `above_p95`: a window whose slowest request is above the p95 of that endpoint's local
      duration buckets (the default);
    * `all`: every endpoint's slowest request in every window.

  ## N+1 hints

  One request (or job) that runs the same normalised statement 5 or more times with at least 2
  different bind sets is a hint. Only `{fingerprint, repeats, distinct_binds, total_ms}` per
  endpoint and minute is sent, three per request at most. The statement is sent normalised (no literals or binds) and scrubbed, cut to 512 bytes. A hint also carries `call_site`, the first line of your own code on the stack as a path relative to the app and a line number (`lib/my_app/blog.ex:42`; never an absolute path or a dependency's frame), read once per statement on its second run in a request. It needs `stacktrace: true` on the repo (Ecto then sends the stack); without it no call site is sent, because the process's own stack is cut too short to reach your code.

  ## Bounds

  At most 200 names per kind per minute, 150 held samples, 100 held hints, minutes older than
  20 minutes discarded. The state is per VM, in ETS. The section is at most 48 KiB per batch;
  what does not fit is dropped and never fails the batch.
  """

  use GenServer

  alias UpstatePhoenix.{Actions, JobRuns, Scrubber, Settings, SqlText}

  @table :upstate_phoenix_performance
  # Shared with UpstatePhoenix.Actions: one per-request frame in the process dictionary.
  @frame_key :upstate_phoenix_action_db
  @max_names 200
  @max_samples 150
  @max_hints 100
  @retain_minutes 20
  @window_minutes 15
  @prune_every :timer.seconds(30)
  @max_spans 8
  @max_sample_bytes 16 * 1024
  @max_section_bytes 48 * 1024
  @max_span_name 1_024
  @max_label 200
  @max_hint_query 512
  @max_raw_name 4_096
  @too_long "[statement too long]"
  @epoch_key :epoch
  @max_endpoint_rows 200
  @max_job_rows 100
  @max_wire_samples 20
  @max_wire_hints 30
  @max_depth 7
  @n1_min_repeats 5
  @n1_min_binds 2
  @n1_keys 64
  @n1_entries 256
  @max_fingerprints 500
  @n1_top 3
  @warmup_seconds 900
  @handler_id "upstate-phoenix-performance"
  @levels [:slowest, :above_p95, :all]

  def start_link(opts \\ []), do: GenServer.start_link(__MODULE__, opts, name: __MODULE__)

  ## Switches

  @doc "What Upstate asked for: `%{breakdown: boolean, sampling: :off | :slowest | :above_p95 | :all}`."
  def settings, do: Settings.performance()

  @doc "Whether frames carry breakdown detail right now."
  def capturing? do
    settings().breakdown
  end

  @doc "Whether samples and hints are collected right now."
  def sampling?, do: capturing?() and settings().sampling != :off

  @doc false
  def levels, do: @levels

  ## Frames

  @doc """
  A fresh detail frame, or `nil` while breakdown is off. Held in `frame.perf` of the
  per-request frame `UpstatePhoenix.Actions` keeps in the process dictionary.
  """
  def new_frame do
    # The epoch is read before the switch, so a frame that sees "on" and then a discard is
    # stale rather than current.
    epoch = epoch()

    if capturing?() do
      %{
        t0: now_us(),
        epoch: epoch,
        view_us: 0,
        http_us: 0,
        spans: [],
        span_n: 0,
        min_dur: 0,
        n1: [],
        n1_n: 0,
        n1_sites: %{},
        render: nil,
        sampling?: settings().sampling != :off
      }
    end
  end

  @doc "Starts a job frame in this process unless a request frame is already there."
  def start_job_frame do
    case Process.get(@frame_key) do
      %{key: :job} = _stale -> put_job_frame()
      nil -> put_job_frame()
      _web_frame -> :ok
    end

    :ok
  rescue
    _ -> :ok
  end

  defp put_job_frame do
    case new_frame() do
      nil ->
        Process.delete(@frame_key)

      perf ->
        Process.put(@frame_key, %{
          key: :job,
          depth: 1,
          db_us: 0,
          name: nil,
          error?: false,
          perf: perf
        })
    end
  end

  @doc "Takes (and clears) the job frame in this process, or `nil`."
  def take_job_frame do
    case Process.get(@frame_key) do
      %{key: :job} = frame ->
        Process.delete(@frame_key)
        frame

      _ ->
        nil
    end
  end

  @doc false
  # Called by Actions for every Ecto query in a process that has a frame.
  def on_query(%{perf: %{} = perf} = frame, db_us, measurements, metadata) do
    total_us = query_us(measurements, db_us)
    # The repo is kept as it came; its dialect is resolved only when a span or hint is built.
    repo = Map.get(metadata, :repo)
    perf = add_span(perf, :sql, Map.get(metadata, :query), total_us, now_us(), repo)
    perf = if perf.sampling?, do: track_n1(perf, metadata, total_us, repo), else: perf
    %{frame | perf: perf}
  rescue
    _ -> frame
  end

  def on_query(frame, _db_us, _measurements, _metadata), do: frame

  defp query_us(%{total_time: t}, _db_us) when is_integer(t),
    do: System.convert_time_unit(t, :native, :microsecond)

  defp query_us(_measurements, db_us), do: db_us

  # Keeps the 8 longest spans. Once full, a span shorter than the shortest kept (`min_dur`) costs
  # one comparison.
  defp add_span(perf, kind, name, dur_us, now, dialect \\ nil)

  defp add_span(%{span_n: n, min_dur: min} = perf, _kind, _name, dur_us, _now, _dialect)
       when n >= @max_spans and dur_us <= min,
       do: %{perf | span_n: n + 1}

  defp add_span(perf, kind, name, dur_us, now, dialect) when is_binary(name) do
    raw = if byte_size(name) > @max_raw_name, do: @too_long, else: name
    span = {dur_us, max(now - dur_us - perf.t0, 0), kind, raw, dialect}
    n = perf.span_n + 1

    spans =
      if perf.span_n < @max_spans do
        [span | perf.spans]
      else
        shortest = Enum.min_by(perf.spans, &elem(&1, 0))
        [span | List.delete(perf.spans, shortest)]
      end

    min_dur = if n >= @max_spans, do: spans |> Enum.map(&elem(&1, 0)) |> Enum.min(), else: 0
    %{perf | spans: spans, span_n: n, min_dur: min_dur}
  end

  defp add_span(perf, _kind, _name, _dur_us, _now, _dialect), do: perf

  # One cons per query, grouped when the request finishes (and only if it ran 5 or more).
  defp track_n1(%{n1_n: n} = perf, _metadata, _total_us, _repo) when n >= @n1_entries, do: perf

  defp track_n1(%{n1: n1, n1_n: n} = perf, metadata, total_us, repo) do
    case Map.get(metadata, :query) do
      query when is_binary(query) and byte_size(query) <= @max_raw_name ->
        # The bind signature is mixed with the statement text, so statements that differ only
        # in an inline literal count as distinct, as different binds do.
        text_hash = :erlang.phash2(query)
        signature = Bitwise.bxor(text_hash, :erlang.phash2(Map.get(metadata, :params)))
        key = {text_hash, repo}
        entry = {key, signature, total_us, {query, repo}}

        %{
          perf
          | n1: [entry | n1],
            n1_n: n + 1,
            n1_sites: note_site(perf.n1_sites, key, query, repo, metadata)
        }

      _ ->
        perf
    end
  end

  # Where a repeated statement runs, keyed by its normalised fingerprint so statements that
  # repeat only after normalisation (`IN` lists of different lengths) count as one. Only when Ecto
  # sent a stacktrace (the repo has `stacktrace: true`): reading the process stack instead is cut
  # to the VM's backtrace depth and misses the app's caller, so nothing is guessed. `:once` after
  # the first run, then the first app line of the stack (`lib/my_app/blog.ex:42`) or `:none`.
  defp note_site(sites, key, query, repo, metadata) do
    case Map.get(metadata, :stacktrace) do
      [_ | _] = stacktrace ->
        case cached_fingerprint(key, query, repo) do
          nil -> sites
          fp -> advance_site(sites, fp, stacktrace, metadata)
        end

      _ ->
        sites
    end
  end

  defp advance_site(sites, fp, stacktrace, metadata) do
    case Map.get(sites, fp) do
      nil -> Map.put(sites, fp, :once)
      :once -> Map.put(sites, fp, find_site(stacktrace, metadata))
      _ -> sites
    end
  end

  defp find_site(stacktrace, metadata) do
    # This library's own frames are never the app's.
    own = fn
      {module, _, _, _} when is_atom(module) ->
        :application.get_application(module) == {:ok, :upstate_phoenix}

      _ ->
        false
    end

    stacktrace
    |> Enum.reject(own)
    |> UpstatePhoenix.Errors.call_site(site_apps(Map.get(metadata, :repo)))
    |> Kernel.||(:none)
  rescue
    _ -> :none
  end

  defp site_apps(repo) do
    configured = Application.get_env(:upstate_phoenix, :otp_app)

    owner =
      with module when is_atom(module) and not is_nil(module) <- repo,
           {:ok, app} <- :application.get_application(module) do
        app
      else
        _ -> nil
      end

    Enum.reject([configured, owner], &is_nil/1)
  end

  # Groups a request's statements: raw statements first (at most 64), then merged by their
  # normalised fingerprint, so `IN` lists of different lengths count as one statement.
  # Returns `%{fingerprint => {count, us, binds, query, fingerprint, call_site}}`.
  defp group_n1(entries, sites) do
    entries
    |> Enum.reduce(%{}, fn {q, b, us, query}, acc ->
      case acc do
        %{^q => {count, total, binds, first}} ->
          Map.put(acc, q, {count + 1, total + us, MapSet.put(binds, b), first})

        _ when map_size(acc) < @n1_keys ->
          Map.put(acc, q, {1, us, MapSet.new([b]), query})

        _ ->
          acc
      end
    end)
    |> Enum.reduce(%{}, fn {qhash, {count, us, binds, {query, repo} = stmt}}, acc ->
      case cached_fingerprint(qhash, query, repo) do
        # A withheld statement has no shape: it is never part of a hint.
        nil ->
          acc

        fp ->
          site = if is_binary(site = Map.get(sites, fp)), do: site

          Map.update(acc, fp, {count, us, binds, stmt, fp, site}, fn {c, u, bs, q, f, s} ->
            {c + count, u + us, MapSet.union(bs, binds), q, f, s || site}
          end)
      end
    end)
  end

  ## Telemetry (render and HTTP)

  @doc false
  def handle_render([:phoenix, :controller, :render, :start], _m, _meta, _config) do
    with %{perf: %{} = perf} = frame <- Process.get(@frame_key) do
      render =
        case perf.render do
          nil -> {1, now_us(), frame.db_us, perf.http_us}
          {depth, t, db, http} -> {depth + 1, t, db, http}
        end

      Process.put(@frame_key, %{frame | perf: %{perf | render: render}})
    end

    :ok
  rescue
    _ -> :ok
  end

  def handle_render([:phoenix, :controller, :render, stop], %{duration: d}, meta, _config)
      when stop in [:stop, :exception] do
    with %{perf: %{render: {depth, t, db0, http0}} = perf} = frame <- Process.get(@frame_key) do
      if depth > 1 do
        Process.put(@frame_key, %{frame | perf: %{perf | render: {depth - 1, t, db0, http0}}})
      else
        dur_us = System.convert_time_unit(d, :native, :microsecond)
        inner = max(frame.db_us - db0, 0) + max(perf.http_us - http0, 0)
        perf = add_span(perf, :render, render_name(meta), dur_us, now_us())

        Process.put(@frame_key, %{
          frame
          | perf: %{perf | render: nil, view_us: perf.view_us + max(dur_us - inner, 0)}
        })
      end
    end

    :ok
  rescue
    _ -> :ok
  end

  def handle_render(_event, _measurements, _meta, _config), do: :ok

  # The logical template name only (never a file system path).
  defp render_name(%{template: template}) when is_binary(template),
    do: template |> Path.basename() |> Scrubber.cut(@max_label)

  defp render_name(%{view: view}) when is_atom(view) and not is_nil(view),
    do: view |> Atom.to_string() |> String.replace_prefix("Elixir.", "")

  defp render_name(_), do: "render"

  @doc false
  def handle_http([:finch, :request, :stop], %{duration: d}, meta, _config) do
    UpstatePhoenix.Trace.on_http(d, meta)

    with %{perf: %{} = perf} = frame <- Process.get(@frame_key) do
      dur_us = System.convert_time_unit(d, :native, :microsecond)
      perf = add_span(perf, :http, request_name(meta), dur_us, now_us())
      Process.put(@frame_key, %{frame | perf: %{perf | http_us: perf.http_us + dur_us}})
    end

    :ok
  rescue
    _ -> :ok
  end

  def handle_http(_event, _measurements, _meta, _config), do: :ok

  @doc false
  # A raised call is a failed outbound step (class only, never the message).
  def handle_http_exception([:finch, :request, :exception], %{duration: d}, meta, _config) do
    UpstatePhoenix.Trace.on_http(d, meta)
    :ok
  rescue
    _ -> :ok
  end

  def handle_http_exception(_event, _measurements, _meta, _config), do: :ok

  # Method and host only: never a path, query string or header.
  defp request_name(%{request: %{host: host} = request}) when is_binary(host) do
    method =
      case Map.get(request, :method) do
        method when is_binary(method) -> method
        method when is_atom(method) and not is_nil(method) -> Atom.to_string(method)
        _ -> ""
      end

    http_name(method, host)
  end

  defp request_name(_), do: "HTTP"

  ## Recording (when a request or job finishes)

  @doc """
  Records one finished request or job from its frame. `kind` is `:endpoint` or `:job`.
  Returns `:sampled` when the request or job became the slow sample of its minute, else `:ok`.
  Never raises.
  """
  def finish(
        frame,
        kind,
        name,
        duration_ms,
        status,
        error?,
        now \\ System.os_time(:second),
        request_id \\ nil
      )

  def finish(
        %{perf: %{} = perf} = frame,
        kind,
        name,
        duration_ms,
        status,
        error?,
        now,
        request_id
      ) do
    if :ets.whereis(@table) != :undefined and is_binary(name) do
      minute = div(now, 60)
      total_us = round(duration_ms * 1000)
      # A request or job that began before performance was switched off (and perhaps on again)
      # contributes no trace-derived timings and no detail; its counts still count.
      current_epoch = epoch()
      crossed? = Map.get(perf, :epoch) != current_epoch
      db_us = if crossed? and kind == :job, do: 0, else: frame.db_us
      view_us = if crossed?, do: 0, else: perf.view_us
      http_us = if crossed?, do: 0, else: perf.http_us

      if admit?(kind, minute, name) do
        :ets.update_counter(@table, {:r, kind, minute, name}, [
          {2, 1},
          {3, total_us},
          {4, db_us},
          {5, view_us},
          {6, http_us},
          {7, if(error?, do: 1, else: 0)},
          {8 + Actions.bucket_index(duration_ms), 1}
        ])

        # Performance went off while these writes ran: take back what this request added.
        if not crossed? and Map.get(perf, :epoch) != epoch() do
          :ets.update_counter(
            @table,
            {:r, kind, minute, name},
            [{5, -view_us, 0, 0}, {6, -http_us, 0, 0}] ++
              if(kind == :job, do: [{4, -db_us, 0, 0}], else: [])
          )
        end
      end

      if perf.sampling? and not crossed? do
        kept? = record_sample(perf, kind, minute, name, total_us, status, now, request_id)
        record_hints(perf, kind, minute, name)
        if kept?, do: :sampled, else: :ok
      else
        :ok
      end
    else
      :ok
    end
  rescue
    _ -> :ok
  end

  def finish(_frame, _kind, _name, _duration_ms, _status, _error?, _now, _request_id), do: :ok

  @doc false
  # Changes whenever collected detail is thrown away, so a frame that began before cannot add
  # to what is held after.
  def epoch do
    case :ets.lookup(@table, @epoch_key) do
      [{_, n}] -> n
      _ -> 0
    end
  rescue
    ArgumentError -> 0
  end

  @doc """
  Performance went off: drops samples and hints and clears the timings that traces produced
  (view and HTTP time, and a job's database time) from the held rollups. Counts, totals,
  errors and duration buckets are the ordinary health numbers and stay. Never raises.
  """
  def discard do
    if :ets.whereis(@table) != :undefined do
      :ets.update_counter(@table, @epoch_key, 1, {@epoch_key, 0})

      for row <- :ets.tab2list(@table) do
        case elem(row, 0) do
          {:r, kind, _minute, _name} = key ->
            :ets.update_element(
              @table,
              key,
              [{5, 0}, {6, 0}] ++ if(kind == :job, do: [{4, 0}], else: [])
            )

          key when is_tuple(key) and elem(key, 0) in [:s, :h, :fp] ->
            :ets.delete(@table, key)

          _ ->
            :ok
        end
      end

      :ets.insert(@table, [{:samples, 0}, {:hints, 0}, {:fps, 0}])
    end

    :ok
  rescue
    _ -> :ok
  end

  defp admit?(kind, minute, name) do
    key = {:r, kind, minute, name}

    cond do
      :ets.member(@table, key) ->
        true

      :ets.insert_new(@table, List.to_tuple([key | List.duplicate(0, 18)])) ->
        if :ets.update_counter(@table, {:names, kind, minute}, 1, {{:names, kind, minute}, 0}) <=
             @max_names do
          true
        else
          :ets.delete(@table, key)
          false
        end

      true ->
        true
    end
  end

  # Keeps the slowest request of the window. The raw statements stay in memory only; they are
  # normalised when the section is built.
  defp record_sample(perf, kind, minute, name, total_us, status, at, request_id) do
    key = {:s, kind, minute, name}

    keep? =
      case :ets.lookup(@table, key) do
        [{_, slowest_us, _}] -> total_us > slowest_us
        [] -> sample_room?()
      end

    if keep? do
      payload = %{
        epoch: perf.epoch,
        spans: perf.spans,
        span_n: perf.span_n,
        at: at,
        status: status,
        request_id: request_id
      }

      :ets.insert(@table, {key, total_us, payload})
    end

    keep?
  end

  defp sample_room? do
    :ets.update_counter(@table, :samples, 1, {:samples, 0}) <= @max_samples
  end

  defp record_hints(%{n1_n: n}, _kind, _minute, _name) when n < @n1_min_repeats, do: :ok

  defp record_hints(%{n1: entries, epoch: epoch} = perf, kind, minute, name) do
    entries
    |> group_n1(Map.get(perf, :n1_sites, %{}))
    |> Enum.filter(fn {_, {count, _us, binds, _q, _fp, _site}} ->
      count >= @n1_min_repeats and MapSet.size(binds) >= @n1_min_binds
    end)
    |> Enum.sort_by(fn {_, {_count, us, _, _, _, _}} -> -us end)
    |> Enum.take(@n1_top)
    |> Enum.each(fn {_, {count, us, binds, query, fp, site}} ->
      key = {:h, kind, minute, name, fp}

      keep? =
        case :ets.lookup(@table, key) do
          [{_, _repeats, _, prev_us, _}] -> us > prev_us
          [] -> :ets.update_counter(@table, :hints, 1, {:hints, 0}) <= @max_hints
        end

      if keep?,
        do:
          :ets.insert(
            @table,
            {key, count, MapSet.size(binds), us, {elem(query, 0), elem(query, 1), epoch, site}}
          )
    end)
  end

  # Statements repeat, so a normalised fingerprint is remembered (at most 500 of them).
  defp cached_fingerprint(qhash, query, repo) do
    case :ets.lookup(@table, {:fp, qhash}) do
      [{_, fp}] ->
        fp

      [] ->
        fp = fingerprint(query, SqlText.dialect_of(repo))

        if :ets.update_counter(@table, :fps, 1, {:fps, 0}) <= @max_fingerprints,
          do: :ets.insert(@table, {{:fp, qhash}, fp})

        fp
    end
  end

  ## Normalising statements

  @doc """
  The statement with every value removed (string and number literals, `$n` placeholders and
  comments become `?` or nothing, lists of `?` collapse to one), or `"[query withheld]"`.
  A statement is withheld when it is not a data statement, holds more than one statement, or
  cannot be read with certainty on the dialect (`:postgres`, `:mysql` or `:sqlite`). Any other
  dialect is always withheld.
  """
  def normalize_sql(sql, dialect \\ :postgres), do: SqlText.normalize(sql, dialect)

  @doc """
  A short stable id of a statement's shape, or `nil` when the statement is withheld (it has no
  shape to count). Computed for any dialect and never sent as text.
  """
  def fingerprint(sql, dialect \\ :postgres) do
    case SqlText.shape_text(sql, dialect) do
      "[query withheld]" ->
        nil

      shape ->
        :crypto.hash(:sha256, shape) |> binary_part(0, 8) |> Base.encode16(case: :lower)
    end
  end

  @doc false
  def sql_text(sql, dialect), do: SqlText.text(sql, dialect)

  defp span_text(:sql, @too_long, _dialect), do: @too_long

  defp span_text(:sql, raw, repo),
    do: raw |> SqlText.text(SqlText.dialect_of(repo)) |> Scrubber.cut(@max_span_name)

  defp span_text(_kind, raw, _dialect),
    do: raw |> Scrubber.message() |> Scrubber.cut(@max_span_name)

  @doc """
  `METHOD host` for an outbound call. A host that is an IP address, however written (IPv4,
  IPv6 with or without brackets or a zone, IPv4-mapped, or a numeric form such as `2130706433`
  or `0x7f.1`), is `[ip]`; host names are kept.
  """
  def http_name(method, host) do
    host = host |> to_string() |> String.trim()
    shown = if ip_host?(host), do: "[ip]", else: host
    String.trim("#{method |> to_string() |> String.trim()} #{shown}")
  end

  @doc false
  def ip_host?(host) do
    bare = host |> String.trim_leading("[") |> String.trim_trailing("]")

    String.contains?(bare, ":") or
      Regex.match?(~r/\A(?:0x[0-9a-f]+|\d+)(?:\.(?:0x[0-9a-f]+|\d+))*\z/i, bare) or
      match?({:ok, _}, :inet.parse_address(String.to_charlist(bare)))
  end

  ## The section

  @doc """
  The `performance` section for the closed minutes after `cursor` (a minute number or `nil`),
  as `{section | nil, last_minute | nil}`. Never raises.
  """
  def section(cursor, now \\ System.os_time(:second)) do
    current = div(now, 60)

    if capturing?() and :ets.whereis(@table) != :undefined and
         (cursor == nil or cursor < current - 1) do
      build(cursor, now, settings())
    else
      {nil, cursor}
    end
  rescue
    _ -> {nil, cursor}
  end

  defp build(cursor, now, %{sampling: sampling}) do
    current = div(now, 60)
    first = max((cursor || current - @window_minutes - 1) + 1, current - @window_minutes)
    fresh = fn minute -> is_integer(minute) and minute >= first and minute < current end

    endpoints = rollups(:endpoint, fresh, @max_endpoint_rows)
    jobs = rollups(:job, fresh, @max_job_rows)
    samples = if sampling == :off, do: [], else: samples(sampling, fresh)
    hints = if sampling == :off, do: [], else: hints(fresh)

    minutes =
      Enum.map(endpoints ++ jobs, & &1.minute) ++
        Enum.map(samples, & &1.minute) ++ Enum.map(hints, & &1.minute)

    if minutes == [] do
      {nil, cursor}
    else
      section =
        %{
          "schema" => 1,
          "window_seconds" => 60,
          "endpoints" => Enum.map(endpoints, & &1.wire),
          "jobs" => Enum.map(jobs, & &1.wire),
          "samples" => Enum.map(samples, & &1.wire),
          "n_plus_one" => Enum.map(hints, & &1.wire)
        }
        |> fit()

      {section, Enum.max(minutes)}
    end
  end

  defp rollups(kind, fresh, limit) do
    rows =
      for {{:r, ^kind, minute, name}, count, total, db, view, http, errors, b0, b1, b2, b3, b4,
           b5, b6, b7, b8, b9, b10, b11} <- :ets.tab2list(@table),
          fresh.(minute),
          do:
            {minute, name, count, total, db, view, http, errors,
             [b0, b1, b2, b3, b4, b5, b6, b7, b8, b9, b10, b11]}

    rows
    |> Enum.sort_by(fn {_, _, _, total, _, _, _, _, _} -> -total end)
    |> Enum.take(limit)
    |> Enum.map(fn {minute, name, count, total, db, view, http, errors, buckets} ->
      %{
        minute: minute,
        wire: %{
          "name" => name,
          "minute" => iso(minute),
          "count" => count,
          "errors" => errors,
          "total_ms" => ms(total),
          "db_ms" => ms(db),
          "view_ms" => ms(view),
          "http_ms" => ms(http),
          "duration_buckets" => buckets
        }
      }
    end)
  end

  defp samples(sampling, fresh) do
    buckets = %{endpoint: Actions.bucket_totals(), job: JobRuns.bucket_totals()}

    current = epoch()

    for {{:s, kind, minute, name}, total_us, payload} <- :ets.tab2list(@table),
        fresh.(minute),
        Map.get(payload, :epoch, current) == current,
        qualifies?(sampling, minute, total_us, get_in(buckets, [kind, name])) do
      {kind, minute, name, total_us, payload}
    end
    |> apply_hour_cap(sampling)
    |> Enum.sort_by(fn {_, _, _, total_us, _} -> -total_us end)
    |> Enum.take(@max_wire_samples)
    |> Enum.map(fn {kind, minute, name, total_us, payload} ->
      sample_wire(kind, minute, name, total_us, payload)
    end)
  end

  defp qualifies?(:all, _minute, _total_us, _buckets), do: true
  defp qualifies?(:slowest, _minute, _total_us, _buckets), do: true
  defp qualifies?(:above_p95, _minute, _total_us, nil), do: true

  # In or above the bucket holding the p95 of the endpoint's recent requests (the buckets are
  # the ones `actions` reports): the same conservative threshold the server applies, since a
  # request in that bucket may be above the p95. Fewer than 20 requests define no p95.
  defp qualifies?(:above_p95, _minute, total_us, buckets) do
    total = Enum.sum(buckets)

    if total < 20 do
      true
    else
      idx = p95_bucket(buckets, total)
      lower = if idx == 0, do: 0, else: Enum.at(Actions.buckets_ms(), idx - 1)
      total_us / 1000 > lower
    end
  end

  defp p95_bucket(buckets, total) do
    {_, idx} =
      Enum.reduce_while(Enum.with_index(buckets), {0, 0}, fn {n, i}, {cum, _} ->
        cum = cum + n
        if cum >= total * 0.95, do: {:halt, {cum, i}}, else: {:cont, {cum, i}}
      end)

    idx
  end

  # `slowest`: the three slowest windows of the batch. The server ranks endpoints per hour
  # (at most 3 an hour); the reporter only keeps what it sends small.
  defp apply_hour_cap(candidates, :slowest) do
    candidates |> Enum.sort_by(fn {_, _, _, total_us, _} -> -total_us end) |> Enum.take(3)
  end

  defp apply_hour_cap(candidates, _sampling), do: candidates

  defp sample_wire(kind, minute, name, total_us, payload) do
    spans = payload.spans |> Enum.sort_by(fn {dur, start, _, _, _} -> {start, -dur} end)

    spans =
      Enum.map(spans, fn {dur, start, k, raw, dialect} ->
        {dur, start, k, span_text(k, raw, dialect)}
      end)

    wire = %{
      "kind" => Atom.to_string(kind),
      "name" => name,
      "minute" => iso(minute),
      "at" => payload.at |> DateTime.from_unix!() |> DateTime.to_iso8601(),
      "duration_ms" => ms1(total_us),
      "status" => payload.status,
      "deploy_window" => deploy_window?(payload.at),
      "spans_total" => payload.span_n,
      "spans_dropped" => max(payload.span_n - length(spans), 0),
      "spans" => depths(spans)
    }

    wire =
      case Map.get(payload, :request_id) do
        id when is_binary(id) -> Map.put(wire, "request_id", id)
        _ -> wire
      end

    %{minute: minute, wire: fit_sample(wire)}
  end

  # Depth is how many other kept spans contain this one.
  defp depths(spans) do
    Enum.map(spans, fn {dur, start, kind, text} = span ->
      depth =
        min(
          @max_depth,
          Enum.count(spans, fn {d2, s2, _, _} = other ->
            other != span and s2 <= start and s2 + d2 >= start + dur and (s2 < start or d2 > dur)
          end)
        )

      %{
        "name" => text,
        "kind" => Atom.to_string(kind),
        "start_offset_ms" => ms1(start),
        "duration_ms" => ms1(dur),
        "depth" => depth
      }
    end)
  end

  # At most 16 KB per sample: drop the shortest span until it fits.
  defp fit_sample(%{"spans" => spans} = wire) do
    if byte_size(UpstatePhoenix.JSON.encode!(wire)) <= @max_sample_bytes or spans == [] do
      wire
    else
      {_, idx} =
        spans |> Enum.with_index() |> Enum.min_by(fn {s, _} -> s["duration_ms"] end)

      fit_sample(%{
        wire
        | "spans" => List.delete_at(spans, idx),
          "spans_dropped" => wire["spans_dropped"] + 1
      })
    end
  end

  defp hints(fresh) do
    current = epoch()

    for {{:h, kind, minute, name, fingerprint}, repeats, binds, us,
         {_, _, hint_epoch, site} = query} <-
          :ets.tab2list(@table),
        fresh.(minute),
        hint_epoch == current do
      %{
        minute: minute,
        total_us: us,
        wire:
          %{
            "kind" => Atom.to_string(kind),
            "endpoint" => name,
            "minute" => iso(minute),
            "fingerprint" => fingerprint,
            "query" => hint_query(query),
            "repeats" => repeats,
            "distinct_binds" => binds,
            "total_ms" => ms(us)
          }
          |> put_call_site(site)
      }
    end
    |> Enum.sort_by(&(-&1.total_us))
    |> Enum.take(@max_wire_hints)
  end

  defp put_call_site(wire, site) when is_binary(site), do: Map.put(wire, "call_site", site)
  defp put_call_site(wire, _), do: wire

  defp hint_query({raw, repo, _epoch, _site}), do: hint_query(raw, SqlText.dialect_of(repo))

  @doc false
  def hint_query(raw, dialect),
    do: raw |> SqlText.text(dialect) |> Scrubber.cut(@max_hint_query)

  # At most 48 KiB: samples go first (shortest first), then hints, then the smallest rollups.
  defp fit(section) do
    cond do
      byte_size(UpstatePhoenix.JSON.encode!(section)) <= @max_section_bytes ->
        section

      section["samples"] != [] ->
        shortest = Enum.min_by(section["samples"], & &1["duration_ms"])
        fit(%{section | "samples" => List.delete(section["samples"], shortest)})

      section["n_plus_one"] != [] ->
        fit(%{section | "n_plus_one" => Enum.drop(section["n_plus_one"], -1)})

      section["jobs"] != [] ->
        fit(%{section | "jobs" => Enum.drop(section["jobs"], -1)})

      section["endpoints"] != [] ->
        fit(%{section | "endpoints" => Enum.drop(section["endpoints"], -1)})

      true ->
        section
    end
  end

  # True when the VM started less than 15 minutes before the request.
  defp deploy_window?(at) do
    case :persistent_term.get({__MODULE__, :boot}, nil) do
      boot when is_integer(boot) -> at < boot + @warmup_seconds
      _ -> false
    end
  end

  defp iso(minute),
    do: minute |> Kernel.*(60) |> DateTime.from_unix!() |> DateTime.to_iso8601()

  defp ms(us), do: round(us / 1000)
  defp ms1(us), do: Float.round(us / 1000, 1)
  defp now_us, do: System.monotonic_time(:microsecond)

  ## Maintenance

  @doc "Removes minutes older than the retention window and recounts what is held."
  def prune(now \\ System.os_time(:second)) do
    oldest = div(now, 60) - @retain_minutes

    if :ets.whereis(@table) != :undefined do
      for row <- :ets.tab2list(@table) do
        case elem(row, 0) do
          {:r, _kind, minute, _name} when minute < oldest ->
            :ets.delete(@table, elem(row, 0))

          {:s, _kind, minute, _name} when minute < oldest ->
            :ets.delete(@table, elem(row, 0))

          {:h, _kind, minute, _name, _fp} when minute < oldest ->
            :ets.delete(@table, elem(row, 0))

          {:names, _kind, minute} when minute < oldest ->
            :ets.delete(@table, elem(row, 0))

          _ ->
            :ok
        end
      end

      :ets.insert(
        @table,
        {:samples, :ets.select_count(@table, [{{{:s, :_, :_, :_}, :_, :_}, [], [true]}])}
      )

      :ets.insert(
        @table,
        {:hints,
         :ets.select_count(@table, [{{{:h, :_, :_, :_, :_}, :_, :_, :_, :_}, [], [true]}])}
      )
    end

    :ok
  end

  @doc false
  def reset, do: if(:ets.whereis(@table) != :undefined, do: :ets.delete_all_objects(@table))

  ## Server

  @impl true
  def init(_opts) do
    :ets.new(@table, [
      :named_table,
      :public,
      :set,
      write_concurrency: true,
      read_concurrency: true
    ])

    :persistent_term.put({__MODULE__, :boot}, System.os_time(:second))
    {:ok, %{}, {:continue, :attach}}
  end

  @impl true
  def handle_continue(:attach, state) do
    attach()
    Process.send_after(self(), :prune, @prune_every)
    {:noreply, state}
  end

  @impl true
  def handle_info(:prune, state) do
    prune()
    Process.send_after(self(), :prune, @prune_every)
    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @doc false
  def attach do
    :telemetry.detach(@handler_id <> "-render")
    :telemetry.detach(@handler_id <> "-http")
    :telemetry.detach(@handler_id <> "-http-exception")

    :telemetry.attach_many(
      @handler_id <> "-render",
      [
        [:phoenix, :controller, :render, :start],
        [:phoenix, :controller, :render, :stop],
        [:phoenix, :controller, :render, :exception]
      ],
      &__MODULE__.handle_render/4,
      nil
    )

    :telemetry.attach(
      @handler_id <> "-http",
      [:finch, :request, :stop],
      &__MODULE__.handle_http/4,
      nil
    )

    :telemetry.attach(
      @handler_id <> "-http-exception",
      [:finch, :request, :exception],
      &__MODULE__.handle_http_exception/4,
      nil
    )
  end
end
