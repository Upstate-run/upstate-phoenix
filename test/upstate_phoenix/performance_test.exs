defmodule UpstatePhoenix.PerformanceTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.{Actions, JobRuns, Performance}

  # 2026-01-01 12:00:00 UTC is a minute boundary.
  @base 1_767_268_800
  @settings :upstate_phoenix_settings

  defmodule Controller do
  end

  setup do
    Actions.reset()
    JobRuns.reset()
    Performance.reset()

    on_exit(fn ->
      :ets.insert(@settings, {:performance, %{breakdown: false, sampling: :off}})
      Process.delete(:upstate_phoenix_action_db)
      Actions.reset()
      JobRuns.reset()
      Performance.reset()
    end)

    :ok
  end

  defp level(breakdown, sampling),
    do: :ets.insert(@settings, {:performance, %{breakdown: breakdown, sampling: sampling}})

  defp us(n), do: System.convert_time_unit(n, :microsecond, :native)

  defp dispatch(fun, opts \\ []) do
    meta = %{plug: Controller, plug_opts: Keyword.get(opts, :action, :index)}
    Actions.handle_dispatch([:phoenix, :router_dispatch, :start], %{}, meta, nil)
    fun.()

    Actions.handle_dispatch(
      [:phoenix, :router_dispatch, :stop],
      %{duration: us(Keyword.get(opts, :duration_us, 50_000))},
      meta,
      nil
    )
  end

  defp query(sql, params, us \\ 1_000) do
    Actions.handle_query(
      [:app, :repo, :query],
      %{query_time: us(us), total_time: us(us)},
      %{query: sql, params: params, repo: UpstatePhoenix.TestRepo},
      nil
    )
  end

  defp render(us) do
    Performance.handle_render([:phoenix, :controller, :render, :start], %{}, %{}, nil)

    Performance.handle_render(
      [:phoenix, :controller, :render, :stop],
      %{duration: us(us)},
      %{template: "index.html"},
      nil
    )
  end

  defp http(us, host \\ "api.example.com") do
    Performance.handle_http(
      [:finch, :request, :stop],
      %{duration: us(us)},
      %{request: %{host: host, method: "GET", path: "/v1/secret-path", query: "token=abc"}},
      nil
    )
  end

  defp section(sampling_now \\ @base + 120), do: Performance.section(nil, sampling_now)

  describe "switches" do
    test "off by default: no frame detail and nothing recorded" do
      dispatch(fn -> query("SELECT 1", []) end)
      assert {nil, nil} = section()
      refute Performance.capturing?()
    end

    test "breakdown without sampling records rollups but no samples or hints" do
      level(true, :off)

      dispatch(fn ->
        for i <- 1..8, do: query("SELECT * FROM t WHERE id = $1", [i])
      end)

      assert {%{"samples" => [], "n_plus_one" => [], "endpoints" => [_]}, _} = section(now())
    end
  end

  defp now, do: System.os_time(:second) + 120

  describe "time breakdown" do
    test "splits db, view, http and other; view excludes what ran inside it" do
      level(true, :off)

      dispatch(
        fn ->
          query("SELECT 1", [], 10_000)
          render(8_000)
          http(5_000)
        end,
        duration_us: 50_000
      )

      {%{"endpoints" => [row]}, _} = section(now())
      assert row["name"] == "UpstatePhoenix.PerformanceTest.Controller#index"
      assert row["count"] == 1
      assert row["total_ms"] == 50
      assert row["db_ms"] == 10
      assert row["http_ms"] == 5
      assert row["view_ms"] == 8
      assert row["errors"] == 0
      assert length(row["duration_buckets"]) == 12
      assert Enum.sum(row["duration_buckets"]) == 1
    end

    test "other is never negative" do
      level(true, :off)
      dispatch(fn -> query("SELECT 1", [], 90_000) end, duration_us: 10_000)
      {%{"endpoints" => [row]}, _} = section(now())
      refute Map.has_key?(row, "other_ms")
      assert row["total_ms"] == 10
    end

    test "query time inside a render is not counted as view" do
      level(true, :off)

      dispatch(fn ->
        Performance.handle_render([:phoenix, :controller, :render, :start], %{}, %{}, nil)
        query("SELECT 1", [], 6_000)

        Performance.handle_render(
          [:phoenix, :controller, :render, :stop],
          %{duration: us(10_000)},
          %{},
          nil
        )
      end)

      {%{"endpoints" => [row]}, _} = section(now())
      assert row["view_ms"] == 4
      assert row["db_ms"] == 6
    end

    test "an Oban job gets the same breakdown" do
      level(true, :off)
      job = %{worker: "Elixir.MyApp.Mail"}
      JobRuns.handle_job([:oban, :job, :start], %{}, %{job: job}, nil)
      query("SELECT 1", [], 3_000)
      http(2_000)

      JobRuns.handle_job(
        [:oban, :job, :stop],
        %{duration: us(20_000)},
        %{job: job, state: :success},
        nil
      )

      assert Process.get(:upstate_phoenix_action_db) == nil
      {%{"jobs" => [row]}, _} = section(now())
      assert %{"name" => "MyApp.Mail", "db_ms" => 3, "http_ms" => 2, "view_ms" => 0} = row
    end

    test "a cancelled job leaves no frame behind" do
      level(true, :off)
      job = %{worker: "Elixir.MyApp.Mail"}
      JobRuns.handle_job([:oban, :job, :start], %{}, %{job: job}, nil)

      JobRuns.handle_job(
        [:oban, :job, :stop],
        %{duration: us(1_000)},
        %{job: job, state: :cancelled},
        nil
      )

      assert Process.get(:upstate_phoenix_action_db) == nil
    end
  end

  describe "samples" do
    test "a dispatched request's sample carries the request ID from its conn" do
      level(true, :all)

      meta = %{
        plug: Controller,
        plug_opts: :index,
        conn: Plug.Test.conn(:get, "/") |> Plug.Conn.put_req_header("x-request-id", "req-conn-1")
      }

      Actions.handle_dispatch([:phoenix, :router_dispatch, :start], %{}, meta, nil)

      Actions.handle_dispatch(
        [:phoenix, :router_dispatch, :stop],
        %{duration: us(50_000)},
        meta,
        nil
      )

      {%{"samples" => [sample]}, _} = section(now())
      assert sample["request_id"] == "req-conn-1"
    end

    test "a no-id request's sample carries the id its trace generated" do
      level(true, :all)

      :ets.insert(
        @settings,
        {:trace,
         %{rate: 1.0, current: {"k1", "s"}, keys: %{"k1" => "s"}, max_steps: 50, max_age: 3600}}
      )

      on_exit(fn -> :ets.insert(@settings, {:trace, :off}) end)
      Logger.metadata(request_id: nil)
      meta = %{plug: Controller, plug_opts: :index, conn: Plug.Test.conn(:get, "/")}
      Actions.handle_dispatch([:phoenix, :router_dispatch, :start], %{}, meta, nil)
      rid = UpstatePhoenix.Trace.request_id()
      assert is_binary(rid)

      Actions.handle_dispatch(
        [:phoenix, :router_dispatch, :stop],
        %{duration: us(50_000)},
        meta,
        nil
      )

      {%{"samples" => [sample]}, _} = section(now())
      assert sample["request_id"] == rid
    end

    test "a sample carries the request ID of the request that produced it" do
      level(true, :all)
      now = System.os_time(:second)

      frame = %{db_us: 0, perf: Performance.new_frame()}
      Performance.finish(frame, :endpoint, "With#id", 50.0, 200, false, now, "req-1.a:b")
      frame = %{db_us: 0, perf: Performance.new_frame()}
      Performance.finish(frame, :endpoint, "Without#id", 50.0, 200, false, now)

      {%{"samples" => samples}, _} = Performance.section(nil, now + 120)
      by_name = Map.new(samples, &{&1["name"], &1})
      assert by_name["With#id"]["request_id"] == "req-1.a:b"
      refute Map.has_key?(by_name["Without#id"], "request_id")
    end

    test "keeps the slowest request of a window as a span tree with at most 8 spans" do
      level(true, :all)

      dispatch(fn -> query("SELECT 1", []) end, duration_us: 5_000)

      dispatch(
        fn ->
          for i <- 1..12, do: query("SELECT * FROM t#{i} WHERE id = $1", [i], i * 1_000)
          render(2_000)
        end,
        duration_us: 90_000
      )

      dispatch(fn -> query("SELECT 2", []) end, duration_us: 7_000)

      {%{"samples" => [sample]}, _} = section(now())
      assert sample["duration_ms"] == 90.0
      assert sample["kind"] == "endpoint"
      assert length(sample["spans"]) == 8
      assert sample["spans_total"] == 13
      assert sample["spans_dropped"] == 5
      assert is_binary(sample["at"])
      assert Enum.all?(sample["spans"], &(&1["kind"] in ["sql", "render", "http"]))
      refute Enum.any?(sample["spans"], &String.contains?(&1["name"], "$1"))
      assert byte_size(UpstatePhoenix.JSON.encode!(sample)) <= 16 * 1024
    end

    test "strips values from statements; bind values and secrets never appear" do
      level(true, :all)
      secret = "sk_" <> "live_" <> String.duplicate("a1b2", 8)
      email = "pat" <> "@" <> "example.com"

      dispatch(fn ->
        query("SELECT * FROM users WHERE ref = '#{secret}' AND email = '#{email}' AND n = 42", [
          secret,
          email
        ])
      end)

      {section, _} = section(now())
      wire = UpstatePhoenix.JSON.encode!(section)
      refute wire =~ secret
      refute wire =~ email
      [%{"spans" => [%{"name" => name}]}] = section["samples"]
      assert name == "SELECT * FROM users WHERE ref = ? AND email = ? AND n = ?"
    end

    test "a directory-qualified template still records view time" do
      level(true, :all)

      dispatch(fn ->
        Performance.handle_render([:phoenix, :controller, :render, :start], %{}, %{}, nil)

        Performance.handle_render(
          [:phoenix, :controller, :render, :stop],
          %{duration: us(8_000)},
          %{template: "posts/show.html"},
          nil
        )
      end)

      {%{"endpoints" => [row], "samples" => [%{"spans" => [span]}]}, _} = section(now())
      assert row["view_ms"] == 8
      assert span["name"] == "show.html"
    end

    test "HTTP spans name the method and host, never the path or query" do
      level(true, :all)
      dispatch(fn -> http(4_000) end)
      {%{"samples" => [%{"spans" => [span]}]}, _} = section(now())
      assert span["name"] == "GET api.example.com"
      assert span["kind"] == "http"
    end

    test "spans nested inside a render are one level deeper" do
      level(true, :all)

      dispatch(fn ->
        Performance.handle_render([:phoenix, :controller, :render, :start], %{}, %{}, nil)
        Process.sleep(2)
        query("SELECT 1", [], 1_000)
        Process.sleep(2)

        Performance.handle_render(
          [:phoenix, :controller, :render, :stop],
          %{duration: us(500_000)},
          %{template: "show.html"},
          nil
        )
      end)

      {%{"samples" => [%{"spans" => spans}]}, _} = section(now())
      assert Enum.find(spans, &(&1["kind"] == "render"))["depth"] == 0
      assert Enum.find(spans, &(&1["kind"] == "sql"))["depth"] == 1
    end

    test "above_p95 sends windows in or above the p95 bucket, not those below it" do
      level(true, :above_p95)
      t = @base

      for _ <- 1..99, do: Actions.record("Steady#index", 600, 0, false, t)
      Actions.record("Steady#index", 900, 0, false, t)

      put_sample(:endpoint, div(t, 60), "Steady#index", 900_000)
      put_sample(:endpoint, div(t, 60), "Steady#fast", 100_000)
      put_sample(:endpoint, div(t, 60), "Rare#index", 400_000)

      for _ <- 1..99, do: Actions.record("Steady#fast", 600, 0, false, t)

      {%{"samples" => samples}, _} = Performance.section(nil, t + 120)
      assert samples |> Enum.map(& &1["name"]) |> Enum.sort() == ["Rare#index", "Steady#index"]
    end

    test "slowest sends at most three samples an hour" do
      level(true, :slowest)
      t = @base

      for i <- 1..8 do
        put_sample(:endpoint, div(t, 60), "A#a#{i}", i * 10_000)
      end

      {%{"samples" => samples}, _} = Performance.section(nil, t + 120)
      assert length(samples) == 3
    end

    test "the section stays within 48 KiB and at most 20 samples" do
      level(true, :all)
      t = @base
      long = String.duplicate("SELECT col, ", 80) <> "x FROM t"

      for i <- 1..150 do
        :ets.insert(
          :upstate_phoenix_performance,
          {{:s, :endpoint, div(t, 60), "Big#a#{i}"}, 1_000 + i,
           %{
             spans: for(j <- 1..8, do: {1_000 * j, j, :sql, long, :postgres}),
             span_n: 8,
             at: @base,
             status: 200
           }}
        )
      end

      {section, _} = Performance.section(nil, t + 120)
      assert byte_size(UpstatePhoenix.JSON.encode!(section)) <= 48 * 1024
      assert length(section["samples"]) in 1..20
    end
  end

  defp put_sample(kind, minute, name, total_us) do
    :ets.insert(
      :upstate_phoenix_performance,
      {{:s, kind, minute, name}, total_us,
       %{
         spans: [{total_us, 0, :sql, "SELECT 1", :postgres}],
         span_n: 1,
         at: @base,
         status: 200
       }}
    )
  end

  describe "N+1 hints" do
    test "reports fingerprint, repeats, distinct binds and total ms; never the statement" do
      level(true, :above_p95)

      dispatch(fn ->
        for i <- 1..9, do: query("SELECT * FROM comments WHERE post_id = $1", [i], 2_000)
        for _ <- 1..9, do: query("SELECT 1", [], 100)
        for i <- 1..3, do: query("SELECT * FROM few WHERE id = $1", [i])
      end)

      {%{"n_plus_one" => [hint]}, _} = section(now())

      assert Map.keys(hint) |> Enum.sort() ==
               ~w(distinct_binds endpoint fingerprint kind minute query repeats total_ms)

      assert hint["query"] == "SELECT * FROM comments WHERE post_id = ?"

      assert hint["repeats"] == 9
      assert hint["distinct_binds"] == 9
      assert hint["total_ms"] == 18

      assert hint["fingerprint"] ==
               Performance.fingerprint("SELECT * FROM comments WHERE post_id = $1")

      assert hint["endpoint"] == "UpstatePhoenix.PerformanceTest.Controller#index"
    end

    test "carries the call site: the first app frame, relative, from the second run on" do
      level(true, :above_p95)
      previous = Application.get_env(:upstate_phoenix, :otp_app)
      Application.put_env(:upstate_phoenix, :otp_app, :plug)
      on_exit(fn -> Application.put_env(:upstate_phoenix, :otp_app, previous) end)

      stack = [
        {Ecto.Repo.Queryable, :all, 3, [file: ~c"lib/ecto/repo/queryable.ex", line: 10]},
        {Plug.Conn, :assign, 3, [file: ~c"/home/builder/app/lib/plug/conn.ex", line: 42]},
        {Plug.Builder, :call, 2, [file: ~c"lib/plug/builder.ex", line: 7]}
      ]

      dispatch(fn ->
        for i <- 1..6 do
          Actions.handle_query(
            [:app, :repo, :query],
            %{query_time: us(1_000), total_time: us(1_000)},
            %{
              query: "SELECT * FROM comments WHERE post_id = $1",
              params: [i],
              repo: UpstatePhoenix.TestRepo,
              stacktrace: stack
            },
            nil
          )
        end
      end)

      {%{"n_plus_one" => [hint]}, _} = section(now())
      assert hint["call_site"] == "lib/plug/conn.ex:42"
      refute JSON.encode!(hint) =~ "/home/builder"
    end

    test "statements that repeat only after normalisation share one call site" do
      level(true, :above_p95)
      previous = Application.get_env(:upstate_phoenix, :otp_app)
      Application.put_env(:upstate_phoenix, :otp_app, :plug)
      on_exit(fn -> Application.put_env(:upstate_phoenix, :otp_app, previous) end)
      stack = [{Plug.Conn, :assign, 3, [file: ~c"lib/plug/conn.ex", line: 42]}]

      dispatch(fn ->
        for n <- 1..6 do
          marks = Enum.map_join(1..n, ", ", &"$#{&1}")

          Actions.handle_query(
            [:app, :repo, :query],
            %{query_time: us(1_000), total_time: us(1_000)},
            %{
              query: "SELECT * FROM comments WHERE post_id IN (#{marks})",
              params: Enum.to_list(1..n),
              repo: UpstatePhoenix.TestRepo,
              stacktrace: stack
            },
            nil
          )
        end
      end)

      {%{"n_plus_one" => [hint]}, _} = section(now())
      assert hint["call_site"] == "lib/plug/conn.ex:42"
    end

    test "no call site without an app frame" do
      level(true, :above_p95)

      dispatch(fn ->
        for i <- 1..6, do: query("SELECT * FROM comments WHERE post_id = $1", [i])
      end)

      {%{"n_plus_one" => [hint]}, _} = section(now())
      refute Map.has_key?(hint, "call_site")
    end

    test "the same query with the same binds is not a hint" do
      level(true, :all)
      dispatch(fn -> for _ <- 1..10, do: query("SELECT * FROM t WHERE id = $1", [1]) end)
      assert {%{"n_plus_one" => []}, _} = section(now())
    end

    test "IN lists of different lengths in one request are one hint" do
      level(true, :all)

      dispatch(fn ->
        for n <- 1..6 do
          marks = Enum.map_join(1..n, ", ", &"$#{&1}")
          query("SELECT * FROM t WHERE id IN (#{marks})", Enum.to_list(1..n), 500)
        end
      end)

      {%{"n_plus_one" => [hint]}, _} = section(now())
      assert hint["repeats"] == 6
      assert hint["query"] == "SELECT * FROM t WHERE id IN (?)"
    end

    test "lists of different lengths share a fingerprint" do
      assert Performance.fingerprint("SELECT * FROM t WHERE id IN ($1, $2)") ==
               Performance.fingerprint("SELECT * FROM t WHERE id IN ($1, $2, $3, $4)")
    end
  end

  describe "normalize_sql/1 fails closed" do
    test "dollar quoting, escaped quotes and long literals never survive" do
      refute Performance.normalize_sql("SELECT $$private diagnosis$$::text") =~ "private"
      refute Performance.normalize_sql("SELECT $tag$private diagnosis$tag$") =~ "private"
      refute Performance.normalize_sql("SELECT E'it\\'s private'") =~ "private"
      refute Performance.normalize_sql("SELECT 'a''b private'") =~ "private"
      refute Performance.normalize_sql("SELECT 1 -- private note\n, 2") =~ "private"
      refute Performance.normalize_sql("SELECT /* private */ 1") =~ "private"

      assert Performance.normalize_sql("SELECT 'unterminated private") == "SELECT ?"

      assert Performance.normalize_sql("SELECT $1, $22") == "SELECT ?"
      refute Performance.normalize_sql("SELECT /* a /* b */ private */ 1") =~ "private"
      assert Performance.normalize_sql("SELECT .42, 1e3, 2.5E-3, 7.") == "SELECT ?."

      assert Performance.normalize_sql("SELECT 12_345, 0x3039, 0o17, 0b101, 1_000.5e3, 0XFF_FF") ==
               "SELECT ?"

      assert Performance.normalize_sql("SELECT t_1.id FROM t_1 WHERE t_1.n = 5") ==
               "SELECT t_1.id FROM t_1 WHERE t_1.n = ?"
    end

    test "a statement over 4 KB is replaced, not cut" do
      long = "SELECT '" <> "private " <> String.duplicate("x", 5_000) <> "'"
      level(true, :all)
      dispatch(fn -> query(long, []) end)
      {section, _} = section(now())
      wire = UpstatePhoenix.JSON.encode!(section)
      refute wire =~ "private"
      assert wire =~ "[statement too long]"
    end
  end

  describe "normalize_sql/1" do
    test "removes literals, placeholders and lists" do
      assert Performance.normalize_sql(
               "SELECT t0.\"id\" FROM \"t\" AS t0\n WHERE (t0.\"a\" = 'it''s') AND t0.\"b\" = $1 AND t0.\"c\" IN (1, 2, 3) LIMIT 10"
             ) ==
               "SELECT t0.\"id\" FROM \"t\" AS t0 WHERE (t0.\"a\" = ?) AND t0.\"b\" = ? AND t0.\"c\" IN (?) LIMIT ?"
    end

    test "keeps identifiers that contain digits" do
      assert Performance.normalize_sql("SELECT s1.id FROM table2 s1") ==
               "SELECT s1.id FROM table2 s1"
    end
  end

  describe "cursor" do
    test "only closed minutes after the cursor are sent" do
      level(true, :off)

      Actions.handle_dispatch(
        [:phoenix, :router_dispatch, :start],
        %{},
        %{plug: Controller, plug_opts: :a},
        nil
      )

      Actions.handle_dispatch(
        [:phoenix, :router_dispatch, :stop],
        %{duration: us(1_000)},
        %{plug: Controller, plug_opts: :a},
        nil
      )

      minute = div(System.os_time(:second), 60)
      assert {nil, nil} = Performance.section(nil, System.os_time(:second))
      assert {%{"endpoints" => [_]}, ^minute} = Performance.section(nil, (minute + 1) * 60 + 1)
      assert {nil, ^minute} = Performance.section(minute, (minute + 1) * 60 + 1)
    end
  end

  describe "bounds" do
    test "names per minute are capped" do
      level(true, :off)
      now = System.os_time(:second)

      for i <- 1..210 do
        frame = %{db_us: 0, perf: Performance.new_frame()}
        Performance.finish(frame, :endpoint, "N#{i}", 1.0, 200, false, now)
      end

      {%{"endpoints" => rows}, _} = Performance.section(nil, now + 120)
      assert length(rows) == 200
    end
  end
end
