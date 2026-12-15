defmodule UpstatePhoenix.SqlTextTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.{Actions, JobRuns, Performance, SqlText}

  @withheld "[query withheld]"
  @dialects [:postgres, :mysql, :sqlite, :other]
  @settings :upstate_phoenix_settings

  @base 1_767_268_800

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

  defp level(sampling),
    do: :ets.insert(@settings, {:performance, %{breakdown: sampling != :off, sampling: sampling}})

  defp us(n), do: System.convert_time_unit(n, :microsecond, :native)
  defp now, do: System.os_time(:second) + 120

  defp dispatch(fun, duration_us \\ 50_000) do
    meta = %{plug: Controller, plug_opts: :index}
    Actions.handle_dispatch([:phoenix, :router_dispatch, :start], %{}, meta, nil)
    fun.()

    Actions.handle_dispatch(
      [:phoenix, :router_dispatch, :stop],
      %{duration: us(duration_us)},
      meta,
      nil
    )
  end

  defp query(sql, params, repo, micros \\ 1_000) do
    Actions.handle_query(
      [:app, :repo, :query],
      %{query_time: us(micros), total_time: us(micros)},
      %{query: sql, params: params, repo: repo},
      nil
    )
  end

  defp render_start,
    do: Performance.handle_render([:phoenix, :controller, :render, :start], %{}, %{}, nil)

  defp render_stop(micros) do
    Performance.handle_render(
      [:phoenix, :controller, :render, :stop],
      %{duration: us(micros)},
      %{template: "index.html"},
      nil
    )
  end

  defp http(micros, host) do
    Performance.handle_http(
      [:finch, :request, :stop],
      %{duration: us(micros)},
      %{request: %{host: host, method: "GET", path: "/p", query: "q=1"}},
      nil
    )
  end

  defp sample_spans(section), do: section["samples"] |> hd() |> Map.fetch!("spans")

  describe "dialects" do
    test "the adapter decides the dialect; anything else is other" do
      assert SqlText.dialect_of(UpstatePhoenix.TestRepo) == :postgres
      assert SqlText.classify("Elixir.Ecto.Adapters.MyXQL") == :mysql
      assert SqlText.classify("Elixir.Ecto.Adapters.SQLite3") == :sqlite
      assert SqlText.classify("Elixir.Exqlite.Connection") == :sqlite
      assert SqlText.classify("Elixir.Ecto.Adapters.Tds") == :other
      assert SqlText.dialect_of(nil) == :other
      assert SqlText.dialect_of(NoSuchRepoModule) == :other
    end

    test "an unknown dialect sends no text but still groups shapes" do
      level(:all)

      dispatch(fn ->
        for i <- 1..6, do: query("SELECT * FROM c WHERE post_id = #{i}", [], NoSuchRepo)
      end)

      {section, _} = Performance.section(nil, now())
      assert [hint] = section["n_plus_one"]
      assert hint["repeats"] == 6
      assert hint["query"] == @withheld
      assert sample_spans(section) |> Enum.all?(&(&1["name"] == @withheld))
    end

    test "postgres text is sent; the same text on an unknown dialect is withheld" do
      assert SqlText.text(~s(SELECT "name" FROM "users"), :postgres) ==
               ~s(SELECT "name" FROM "users")

      assert SqlText.text(~s(SELECT "name" FROM "users"), :other) == @withheld
      assert Performance.hint_query("SELECT 1", :other) == @withheld
    end
  end

  describe "bytea hex literals" do
    test "normalise on postgres with every value replaced" do
      cases = [
        {~S|INSERT INTO "outbox_messages" ("created_at","channel","payload","channel_hash") VALUES ('2026-01-01 00:00:00', '\x70726f6265', '\x7b2261223a317d', 123)|,
         ~S|INSERT INTO "outbox_messages" ("created_at","channel","payload","channel_hash") VALUES (?)|},
        {~S|SELECT "t".* FROM "t" WHERE "t"."blob" = '\x'|,
         ~S|SELECT "t".* FROM "t" WHERE "t"."blob" = ?|},
        {~S|SELECT "t".* FROM "t" WHERE "t"."blob" = '\xDEADBEEF01'|,
         ~S|SELECT "t".* FROM "t" WHERE "t"."blob" = ?|}
      ]

      for {sql, expected} <- cases do
        out = SqlText.normalize(sql, :postgres)
        assert out == expected, sql
        refute String.contains?(out, "'")
        refute String.contains?(out, "\\")
        refute Regex.match?(~r/(?<![A-Za-z0-9_])\d/, out)
        assert SqlText.text(sql, :postgres) == expected
      end
    end

    test "lookalikes and other backslashes stay withheld" do
      for sql <- [
            ~S|SELECT * FROM t WHERE a = '\x7g'|,
            ~S|SELECT * FROM t WHERE a = '\x41\'|,
            ~S|SELECT * FROM t WHERE a = E'\x41'|,
            ~S|SELECT * FROM t WHERE a = '\x41' AND b = 'q\'' |,
            ~S|SELECT * FROM t WHERE a = 'it''\x41'|,
            ~S|SELECT * FROM t WHERE a = 'x\'|,
            ~S|SELECT * FROM t WHERE a = '\''|,
            ~S|SELECT * FROM t WHERE a = 1 \ 2|,
            ~S|SELECT * FROM t WHERE a = '\x41' \ b|
          ] do
        assert SqlText.normalize(sql, :postgres) == @withheld, sql
      end

      for d <- [:mysql, :sqlite] do
        assert SqlText.normalize(~S|SELECT * FROM t WHERE a = '\x41'|, d) == @withheld
      end
    end
  end

  describe "gates" do
    test "a dollar sign that is not a placeholder, a backslash or a non-ASCII character withholds" do
      secret = "private visit notes"

      for sql <- [
            "SELECT $$#{secret}$$",
            "SELECT $tag$#{secret}$tag$",
            "SELECT $\u00b2$#{secret}$\u00b2$",
            "SELECT $\u00e9$#{secret}$\u00e9$",
            "SELECT caf\u00e9 FROM t",
            "SELECT 'C:\\', '#{secret}'"
          ],
          d <- [:postgres, :mysql, :sqlite] do
        assert SqlText.normalize(sql, d) == @withheld, "#{d}: #{sql}"
      end

      assert SqlText.normalize("SELECT * FROM t WHERE a = $1", :postgres) ==
               "SELECT * FROM t WHERE a = ?"
    end

    test "postgres brackets, hashes and backticks inside literals are normalised" do
      cases = [
        {~s|SELECT "shops".* FROM "shops" WHERE "shops"."tags" = '[]'|,
         ~s|SELECT "shops".* FROM "shops" WHERE "shops"."tags" = ?|},
        {~s|SELECT COUNT(*) FROM "shops" WHERE "note" NOT LIKE '[x%'|,
         ~s|SELECT COUNT(*) FROM "shops" WHERE "note" NOT LIKE ?|},
        {~s|SELECT "shops".* FROM "shops" WHERE "name" = '#tag'|,
         ~s|SELECT "shops".* FROM "shops" WHERE "name" = ?|},
        {~s|SELECT "shops".* FROM "shops" WHERE "name" = 'a`b'|,
         ~s|SELECT "shops".* FROM "shops" WHERE "name" = ?|}
      ]

      for {sql, expected} <- cases do
        out = SqlText.normalize(sql, :postgres)
        assert out == expected, sql
        assert SqlText.text(sql, :postgres) == expected
        refute String.contains?(out, "'")
        refute Regex.match?(~r/(?<![A-Za-z0-9_])\d/, out)

        for d <- [:mysql, :sqlite] do
          assert SqlText.normalize(sql, d) == @withheld, "#{d}: #{sql}"
        end
      end
    end

    test "postgres array syntax keeps its shape without values" do
      sql =
        ~s|INSERT INTO "events" ("name") VALUES ('a') ON CONFLICT ("name") WHERE ((name)::text = ANY (ARRAY[('first_one'::character varying)::text, ('second_two'::character varying)::text]))|

      out = SqlText.normalize(sql, :postgres)

      assert out ==
               ~s|INSERT INTO "events" ("name") VALUES (?) ON CONFLICT ("name") WHERE ((name)::text = ANY (ARRAY[(?::character varying)::text, (?::character varying)::text]))|

      refute String.contains?(out, "'")
      refute Regex.match?(~r/(?<![A-Za-z0-9_])\d/, out)

      assert SqlText.normalize("SELECT ARRAY ['a']", :postgres) == "SELECT ARRAY [?]"

      assert SqlText.normalize("SELECT ARRAY[['a'], ['b']]", :postgres) ==
               "SELECT ARRAY[[?], [?]]"

      for bad <- [
            "SELECT [a'b], 'sEcReT'",
            "SELECT ARRAY[[a'b], 'sEcReT']",
            "SELECT ARRAY[a'b], 'sEcReT', 'x]'",
            "SELECT ARRAY[::text'b], 'sEcReT', 'x]'",
            "SELECT ARRAY[1'b], 'sEcReT', 'x]'",
            "SELECT ARRAY[1'b], '::clinical_record', ']'",
            "SELECT ARRAY[1'b], 'true', ']'",
            "SELECT ARRAY['b], '::clinical_record]'",
            "SELECT ARRAY[a'b], 'sEcReT', 'x]', '[x'",
            "SELECT ARRAY['a'], [b'c], 'sEcReT'",
            "SELECT `a'b`, 'sEcReT'",
            "SELECT 1 # c'\n, 'sEcReT'",
            "SELECT ARRAY[1] -- a\nWHERE x = 'v'"
          ] do
        assert SqlText.normalize(bad, :postgres) == @withheld, bad
      end

      assert SqlText.normalize("SELECT ARRAY['a'] WHERE x = '#a'", :sqlite) == @withheld
    end

    test "only data statements carry text" do
      secret = "private_visit_notes"

      for sql <- [
            "SET application_name = #{secret}",
            "SHOW #{secret}",
            "PRAGMA #{secret} = 1",
            "CALL do_it(#{secret})",
            "BEGIN",
            "COMMIT",
            "SAVEPOINT #{secret}",
            "EXPLAIN SELECT 1",
            "CREATE TABLE #{secret} (id int)",
            "VACUUM #{secret}"
          ],
          d <- @dialects do
        assert SqlText.text(sql, d) == @withheld, "#{d}: #{sql}"
        assert Performance.hint_query(sql, d) == @withheld
      end

      for sql <- [
            "SELECT 1",
            "insert into t values (1)",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "(SELECT 1)",
            "/* tag */ SELECT 1",
            "MERGE INTO t USING s ON 1=1 WHEN MATCHED THEN DELETE"
          ] do
        refute SqlText.text(sql, :postgres) == @withheld, sql
      end
    end

    test "a withheld span keeps its duration" do
      level(:all)
      dispatch(fn -> query("SET application_name = x", [], UpstatePhoenix.TestRepo, 7_000) end)
      {section, _} = Performance.section(nil, now())
      span = section |> sample_spans() |> hd()
      assert span["name"] == @withheld
      assert span["duration_ms"] == 7.0
    end

    test "any semicolon but a single trailing one withholds" do
      assert SqlText.text("SELECT 1; SET application_name = secretvalue", :postgres) == @withheld
      assert SqlText.text("SELECT 'a;b'; SET application_name = 'y'", :postgres) == @withheld
      refute SqlText.text("SELECT 1;", :postgres) == @withheld
      refute SqlText.text("SELECT 1 ;  ", :postgres) == @withheld
    end

    test "a semicolon inside a string or comment is not a second statement" do
      for dialect <- [:postgres, :mysql, :sqlite] do
        assert SqlText.text("SELECT * FROM posts WHERE body = 'a&nbsp;b; c'", dialect) ==
                 "SELECT * FROM posts WHERE body = ?"

        refute SqlText.text("SELECT * FROM t WHERE a = 'x;secret' AND b = 'y'", dialect) =~
                 "secret"
      end

      assert SqlText.text("SELECT * FROM t WHERE a = 7 /* a; b */", :postgres) ==
               "SELECT * FROM t WHERE a = ?"
    end

    test "a quote together with something one dialect reads differently is withheld" do
      for sql <- [
            "SELECT 'a' -- x\n, 1",
            "SELECT /* x */ 'a' /* y */ FROM t",
            "SELECT `a`, 'b'",
            "SELECT [a], 'b'",
            "SELECT 'a' # c",
            "SELECT 'a'\rFROM t",
            "SELECT \"a b\", 'c' # x\n, 1"
          ] do
        assert SqlText.text(sql, :postgres) == @withheld, sql
      end
    end

    test "a plain leading or trailing comment is removed first" do
      assert SqlText.text("/* controller:posts */ SELECT * FROM t WHERE a = 'x'", :postgres) ==
               "SELECT * FROM t WHERE a = ?"

      assert SqlText.text("SELECT * FROM t WHERE a = 'x' /* tag */", :postgres) ==
               "SELECT * FROM t WHERE a = ?"
    end

    test "sqlcommenter-style tag comments are removed" do
      base = ~S|SELECT "accounts".* FROM "accounts" LIMIT ?|

      for sql <- [
            ~S|SELECT "accounts".* FROM "accounts" LIMIT 1 /*application='Shop'*/|,
            ~S|SELECT "accounts".* FROM "accounts" LIMIT 1 /*application='Shop',controller='hooks',action='create'*/|,
            ~S|/*action='x',job='Y'*/ SELECT "accounts".* FROM "accounts" LIMIT 1|,
            ~S|SELECT "accounts".* FROM "accounts" LIMIT 1 /*application='Shop'*/;|,
            ~S|SELECT "accounts".* FROM "accounts" LIMIT 1 /*application:Shop*/|
          ] do
        assert SqlText.text(sql, :postgres) == base, sql
      end
    end

    test "tag comments with unsafe values stay withheld" do
      for v <- ["a*/b", "a\\b", ~S|a"b|, "a/b", "a''b", "a'b'c", "a' 'b"] do
        sql = "SELECT * FROM t WHERE id = 1 /*application='#{v}'*/"
        assert SqlText.text(sql, :postgres) == @withheld, sql
      end
    end

    test "a string literal holding a fake comment does not leak" do
      for sql <- [
            "SELECT '/*a=''b''*/'",
            "SELECT '/*a=''sEcReT''*/'",
            "SELECT 'sEcReT' /*a='b'*/ , '/*x='"
          ] do
        out = SqlText.text(sql, :postgres)
        refute out =~ "sEcReT"
        refute out =~ "''b''"
      end

      assert SqlText.text("SELECT '/*a=''b''*/'", :postgres) in ["SELECT ?", @withheld]
    end

    test "the output gate rejects text that is not allowlisted" do
      refute SqlText.safe_output?("SELECT 12 FROM t")
      refute SqlText.safe_output?("SELECT 'a'")
      refute SqlText.safe_output?("SELECT caf\u00e9")
      refute SqlText.safe_output?("SELECT $1")
      assert SqlText.safe_output?("SELECT t1.id FROM t1 WHERE a = ?")
      assert SqlText.safe_output?(~s(SELECT "name" FROM "users"))
    end

    test "a long unsafe text is rejected quickly" do
      text = String.duplicate("a", 5_000) <> "$"
      {micros, false} = :timer.tc(fn -> SqlText.safe_output?(text) end)
      assert micros < 1_000_000
    end
  end

  describe "dialect-correct scanning" do
    test "block comments nest on postgres only" do
      secret = "clinical notes"
      sql = "SELECT /* outer /* inner */ '*/', '#{secret}'"
      for d <- [:sqlite, :mysql], do: refute(SqlText.text(sql, d) =~ secret)

      assert SqlText.normalize("SELECT /* a /* b */ c */ 1 FROM t", :postgres) ==
               "SELECT ? FROM t"
    end

    test "postgres arrays are not bracket identifiers" do
      refute SqlText.text("SELECT ARRAY[']', 'clinical notes']", :postgres) =~ "clinical"
    end

    test "exponent separators and other numeric forms are removed" do
      assert SqlText.normalize("SELECT 12345e0_0", :postgres) == "SELECT ?"

      assert SqlText.normalize("SELECT 0b101101, 12_345, 0o755, 1_0.5_0e3", :postgres) ==
               "SELECT ?"

      assert SqlText.normalize(
               "SELECT * FROM totals WHERE amount = 1e6 AND flags = 0xDEADBEEF AND r = .5e-3",
               :postgres
             ) == "SELECT * FROM totals WHERE amount = ? AND flags = ? AND r = ?"
    end

    test "double dash follows each dialect" do
      secret = "clinical notes"
      refute SqlText.text("SELECT 1--'first line\n#{secret}' AS n", :mysql) =~ secret
      assert SqlText.normalize("SELECT 1 -- note\nFROM t", :mysql) == "SELECT ? FROM t"
      refute SqlText.text("SELECT ` 'a`b', '#{secret}'", :postgres) =~ secret
    end

    test "double-quoted text is a string on mysql and sqlite" do
      assert SqlText.normalize(~s(SELECT "bob"), :mysql) == "SELECT ?"
      assert SqlText.normalize(~s(SELECT "private_note_42"), :sqlite) == "SELECT ?"
      assert SqlText.normalize(~s(SELECT "name" FROM "users"), :postgres) =~ ~s("name")
    end

    test "comment markers inside quotes do not expose what follows" do
      out = SqlText.normalize(~S(SELECT '/*' AS "*/", ') <> "clinical notes" <> "'", :postgres)
      refute out =~ "clinical"
    end
  end

  # Whatever tricky statement a literal sits in, on any dialect, the literal never appears in
  # the text that would be sent (span text or hint query).
  test "no literal survives any statement shape on any dialect" do
    :rand.seed(:exsss, {20_261, 209, 1})

    shapes = [
      "SELECT '%s'",
      "SELECT 'a', '%s'",
      "SELECT $$%s$$",
      "SELECT $t$%s$t$",
      "SELECT $\u00e9$%s$\u00e9$",
      "SELECT /* ' */ '%s'",
      "SELECT '/*', '%s'",
      "SELECT '*/', '%s' /* x */",
      "SELECT /* a /* b */ '%s' */ 1",
      "SELECT 1 -- c\r, '%s'",
      "SELECT 1 -- c\n, '%s'",
      "SELECT 1--'x\n%s'",
      "SELECT 1 # c\n, '%s'",
      "SELECT `a'b`, '%s'",
      "SELECT [a'b], '%s'",
      "SELECT ARRAY[']', '%s']",
      "SELECT ` 'a`b', '%s'",
      "SELECT \"%s\"",
      "SELECT '%s' AS \"x\"",
      "SELECT 'it''s', '%s'",
      "SELECT 'C:\\', '%s'",
      "SELECT E'\\'', '%s'",
      "SELECT * FROM t WHERE a = '%s' AND b IN ('%s', 'x')",
      "INSERT INTO t VALUES ('%s', 1), ('%s', 2)",
      "SELECT 'unterminated %s",
      "SELECT $$unterminated %s",
      "SELECT /* unterminated '%s'",
      "SELECT '%s' /* a */ -- b\r\n, '%s'",
      "SELECT x'%s', N'%s', B'%s'",
      "SELECT q'(%s)'",
      "SELECT q'[%s]'",
      "SELECT q'{%s}'",
      "SELECT U&'%s'",
      "SELECT N'%s'",
      "SELECT $\u00b2$%s$\u00b2$",
      "SELECT $\u00e9x$%s$\u00e9x$",
      "SELECT $a\u00e9$%s$a\u00e9$"
    ]

    for _ <- 1..400 do
      secret =
        "zq" <>
          Base.encode16(:crypto.strong_rand_bytes(6), case: :lower) <>
          Enum.random(~w(notes visit record))

      shape = Enum.random(shapes)
      sql = String.replace(shape, "%s", secret)

      for dialect <- @dialects,
          not (dialect == :postgres and shape == "SELECT \"%s\"") do
        refute SqlText.text(sql, dialect) =~ secret, "#{dialect}: #{inspect(sql)}"
        refute Performance.hint_query(sql, dialect) =~ secret, "#{dialect}: #{inspect(sql)}"
      end
    end
  end

  describe "N+1" do
    test "withheld statements are not an N+1" do
      level(:all)

      dispatch(fn ->
        for i <- 1..6,
            do: query("SELECT * FROM t#{i} WHERE a = 'x\\y'", [], UpstatePhoenix.TestRepo)
      end)

      {section, _} = Performance.section(nil, now())
      assert section["n_plus_one"] == []
    end

    test "literals changing next to a constant bind are an N+1" do
      level(:all)

      dispatch(fn ->
        for i <- 1..6,
            do:
              query(
                "SELECT * FROM c WHERE post_id = #{i} AND visible = $1",
                [true],
                UpstatePhoenix.TestRepo
              )
      end)

      {section, _} = Performance.section(nil, now())
      assert hd(section["n_plus_one"])["distinct_binds"] == 6
    end

    test "the same inline statement repeated is not a hint" do
      level(:all)

      dispatch(fn ->
        for _ <- 1..6, do: query("SELECT * FROM c WHERE post_id = 1", [], UpstatePhoenix.TestRepo)
      end)

      {section, _} = Performance.section(nil, now())
      assert section["n_plus_one"] == []
    end
  end

  describe "http spans" do
    test "IP literal hosts are [ip] and host names are kept" do
      for {host, want} <- [
            {"10.0.0.7", "GET [ip]"},
            {"2001:db8::1", "GET [ip]"},
            {"[2001:db8::1]", "GET [ip]"},
            {"::ffff:192.0.2.1", "GET [ip]"},
            {"[::ffff:192.0.2.1]", "GET [ip]"},
            {"fe80::1%eth0", "GET [ip]"},
            {"2130706433", "GET [ip]"},
            {"0x7f.1", "GET [ip]"},
            {"api.example.com", "GET api.example.com"},
            {"db1", "GET db1"},
            {"v6.example.com", "GET v6.example.com"}
          ] do
        assert Performance.http_name("GET", host) == want, host
      end

      level(:all)
      dispatch(fn -> http(5_000, "192.0.2.9") end)
      {section, _} = Performance.section(nil, now())
      assert [%{"name" => "GET [ip]"}] = sample_spans(section)
    end
  end

  describe "disable hygiene" do
    test "disabling clears trace timings but keeps the counts, totals and buckets" do
      level(:all)

      dispatch(fn ->
        render_start()
        render_stop(9_000)
        http(3_000, "api.example.com")
      end)

      level(:off)
      Performance.discard()
      level(:all)

      {%{"endpoints" => [row], "samples" => samples}, _} = Performance.section(nil, now())
      assert row["count"] == 1
      assert row["total_ms"] == 50
      assert row["view_ms"] == 0
      assert row["http_ms"] == 0
      assert Enum.sum(row["duration_buckets"]) == 1
      assert samples == []
    end

    test "a job's database time, which comes from its trace, is cleared too" do
      level(:all)
      job = %{worker: "Elixir.MyApp.Mail"}
      JobRuns.handle_job([:oban, :job, :start], %{}, %{job: job}, nil)
      query("SELECT 1", [], UpstatePhoenix.TestRepo, 3_000)

      JobRuns.handle_job(
        [:oban, :job, :stop],
        %{duration: us(20_000)},
        %{job: job, state: :success},
        nil
      )

      Performance.discard()
      {%{"jobs" => [row]}, _} = Performance.section(nil, now())
      assert row["count"] == 1
      assert row["db_ms"] == 0
    end

    test "a request that crossed a disable reports no view or http timings and no detail" do
      level(:all)

      dispatch(fn ->
        render_start()
        render_stop(9_000)
        http(3_000, "api.example.com")
        query("SELECT 1", [], UpstatePhoenix.TestRepo, 2_000)
        Performance.discard()
      end)

      {%{"endpoints" => [row]} = section, _} = Performance.section(nil, now())
      assert row["count"] == 1
      assert row["db_ms"] == 2
      assert row["view_ms"] == 0
      assert row["http_ms"] == 0
      assert section["samples"] == []
    end

    test "detail written by a request from before a disable is never read" do
      level(:all)
      stale = Performance.epoch()
      Performance.discard()
      minute = div(System.os_time(:second), 60) - 2

      :ets.insert(
        :upstate_phoenix_performance,
        {{:s, :endpoint, minute, "Old#index"}, 5_000,
         %{
           epoch: stale,
           spans: [{5_000, 0, :sql, "SELECT 1", :postgres}],
           span_n: 1,
           at: @base,
           status: 200
         }}
      )

      :ets.insert(
        :upstate_phoenix_performance,
        {{:h, :endpoint, minute, "Old#index", "ffff"}, 6, 2, 9_000,
         {"SELECT 1", :postgres, stale}}
      )

      :ets.insert(
        :upstate_phoenix_performance,
        {{:s, :endpoint, minute, "New#index"}, 5_000,
         %{
           epoch: Performance.epoch(),
           spans: [{5_000, 0, :sql, "SELECT 1", :postgres}],
           span_n: 1,
           at: @base,
           status: 200
         }}
      )

      {section, _} = Performance.section(nil, now())
      assert Enum.map(section["samples"], & &1["name"]) == ["New#index"]
      assert section["n_plus_one"] == []
    end

    test "the settings answer going off clears what was collected" do
      level(:all)

      dispatch(fn ->
        render_start()
        render_stop(9_000)
      end)

      UpstatePhoenix.Settings.turn_off()
      level(:all)
      {%{"endpoints" => [row]}, _} = Performance.section(nil, now())
      assert row["view_ms"] == 0
    end
  end

  describe "render accounting" do
    test "a nested render counts only its own time (nothing twice)" do
      level(:all)

      dispatch(fn ->
        render_start()
        render_start()
        render_stop(4_000)
        render_stop(10_000)
      end)

      {%{"endpoints" => [row]}, _} = Performance.section(nil, now())
      assert row["view_ms"] == 10
    end

    test "a job run inside a request does not count its view time twice" do
      level(:all)
      job = %{worker: "Elixir.MyApp.Inline"}

      dispatch(fn ->
        render_start()
        JobRuns.handle_job([:oban, :job, :start], %{}, %{job: job}, nil)
        render_start()
        render_stop(6_000)

        JobRuns.handle_job(
          [:oban, :job, :stop],
          %{duration: us(7_000)},
          %{job: job, state: :success},
          nil
        )

        render_stop(10_000)
      end)

      {%{"endpoints" => [row]} = section, _} = Performance.section(nil, now())
      assert row["view_ms"] == 10
      assert section["jobs"] == []
    end
  end

  describe "step_text/3" do
    test "the default rule gives a reason for every withheld statement" do
      assert {@withheld, "unknown_database", nil} = SqlText.step_text("SELECT 1", :other, nil)
      assert {@withheld, "not_a_query", nil} = SqlText.step_text("SET x = 'y'", :postgres, nil)

      assert {@withheld, "multiple_statements", nil} =
               SqlText.step_text("SELECT 1; SELECT 2", :postgres, nil)

      assert {@withheld, "unclear_quoting", nil} =
               SqlText.step_text("SELECT caf\u00e9 FROM t WHERE a = 'x'", :postgres, nil)
    end

    test "the looser rule shows more, says which switch, and still replaces every literal" do
      sql = "SELECT caf\u00e9 FROM t WHERE a = 'x' AND b = 7"

      for rule <- [:project, :app] do
        assert {"SELECT caf\u00e9 FROM t WHERE a = ? AND b = ?", nil, ^rule} =
                 SqlText.step_text(sql, :postgres, rule)
      end

      assert {"SELECT * FROM t WHERE a = ?", nil, nil} =
               SqlText.step_text("SELECT * FROM t WHERE a = 'x'", :postgres, :app)

      for dialect <- [:postgres, :mysql, :sqlite] do
        assert {"SELECT caf\u00e92 FROM t", nil, :app} =
                 SqlText.step_text("SELECT caf\u00e92 FROM t", dialect, :app)
      end
    end

    test "the looser rule still withholds what it cannot make safe, never raw" do
      for sql <- [
            "SELECT * FROM t WHERE a = E'x\\'secret'",
            "SELECT * FROM t WHERE a = 'x\\' OR b = 'secret'",
            "SELECT foo$a$, 'x$a$ secret notes'",
            "SELECT [a'b], 'secret notes'",
            "SELECT 'a' -- it's 'secret notes'",
            "SELECT 1; SET application_name = secret",
            "SET application_name = secret"
          ] do
        for dialect <- [:postgres, :mysql, :sqlite] do
          {text, _reason, _more} = SqlText.step_text(sql, dialect, :project)
          refute text =~ "secret", "#{dialect}: #{sql}"
        end
      end

      assert {@withheld, "unknown_database", nil} =
               SqlText.step_text("SELECT 1", :other, :project)
    end
  end
end
