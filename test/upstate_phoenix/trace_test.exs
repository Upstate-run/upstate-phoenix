defmodule UpstatePhoenix.TraceTest do
  use ExUnit.Case, async: false

  import Plug.Conn
  import Plug.Test

  alias UpstatePhoenix.{Reporter, Trace}
  alias UpstatePhoenix.Trace.Steps

  @secret "test-secret-do-not-use-0123456789"
  @token "uph_test_token_0123456789"

  defmodule PlainWorker do
    use Oban.Worker
    use UpstatePhoenix.Trace.Worker
    @impl true
    def perform(_job), do: :ok
  end

  defmodule ForcedWorker do
    use Oban.Worker
    use UpstatePhoenix.Trace.Worker, force: true
    @impl true
    def perform(_job), do: :ok
  end

  defp config(rate, extra \\ %{}) do
    Map.merge(
      %{
        rate: rate,
        current: {"k1", @secret},
        keys: %{"k1" => @secret},
        max_steps: 50,
        max_age: 3600
      },
      extra
    )
  end

  defp put_config(cfg), do: :ets.insert(:upstate_phoenix_settings, {:trace, cfg})

  setup do
    Application.put_env(:upstate_phoenix, :token, @token)
    Application.put_env(:upstate_phoenix, :errors, true)
    put_config(config(0.0))
    Steps.clear()
    Process.delete(:upstate_trace_ctx)

    on_exit(fn ->
      put_config(:off)
      Steps.clear()
      Process.delete(:upstate_trace_ctx)

      for key <- [:token, :errors, :trace_propagate_hosts, :trace_rate_floor, :reports_transport],
          do: Application.delete_env(:upstate_phoenix, key)
    end)

    :ok
  end

  defp conn_for(rid, headers \\ []) do
    base = conn(:get, "/posts") |> put_resp_header("x-request-id", rid)
    Enum.reduce(headers, base, fn {k, v}, acc -> put_req_header(acc, k, v) end)
  end

  defp begin(rid, headers \\ []), do: Trace.begin_request(%{conn: conn_for(rid, headers)})

  defp decision_headers(rid, kid \\ "k1", secret \\ @secret, span \\ "00f067aa0ba902b7") do
    [
      {"traceparent", "00-#{Trace.trace_id(rid)}-#{span}-01"},
      {"tracestate", "vendor=a,upstate=#{kid}.#{Trace.signature(secret, rid)}"}
    ]
  end

  defp finish(error? \\ false) do
    Trace.finish_request(%{name: "PostController#show"}, 5_000_000, error?, false)
    Enum.sort_by(Steps.take(), &(&1["kind"] != "request"))
  end

  describe "keep algorithm" do
    test "matches the contract vectors" do
      assert Trace.position(@secret, "req-16") == 0.010764176624381339
      assert Trace.position(@secret, "req-7f3a9c1e") == 0.8376001986406283
      assert Trace.position(@secret, "F8z2Kq0a-ch-0001") == 0.3000594857286759

      assert Trace.keep?(@secret, "req-16", 0.1)
      refute Trace.keep?(@secret, "req-7f3a9c1e", 0.1)
      assert Trace.keep?(@secret, "req-7f3a9c1e", 0.9)
      refute Trace.keep?(@secret, "F8z2Kq0a-ch-0001", 0.1)
      assert Trace.keep?(@secret, "F8z2Kq0a-ch-0001", 0.5)
      refute Trace.keep?(@secret, "req-16", 0.0)
      assert Trace.keep?(@secret, "req-7f3a9c1e", 1.0)
    end

    test "derives the trace id" do
      assert Trace.trace_id("req-7f3a9c1e") == "b0fd0295a059606f78625751a9275c48"
    end

    test "signs request ids with the hex HMAC" do
      assert Trace.signature(@secret, "req-16") ==
               "02c170ea91f12103d1c87b932f92605243535913abe8f1165a26177ac70fae5e"
    end
  end

  describe "force tokens" do
    @exp 1_800_000_000
    @mac "622b9de6812338889eed8df85dc7f4e89ad7d7403ae0857cf5107023a79e9f4b"
    @good "ft1.k1.1800000000.AAAAAAAAAAAAAAAAAAAAAA." <> @mac

    test "accept the contract vector inside the window" do
      assert Trace.verify_token(@good, config(0.0), @exp)
      assert Trace.verify_token(@good, config(0.0), @exp - 3600)
      assert Trace.verify_token(@good, config(0.0), @exp + 60)
    end

    test "reject expired, too-far-future, forged, unknown and malformed tokens" do
      refute Trace.verify_token(@good, config(0.0), @exp + 61)
      refute Trace.verify_token(@good, config(0.0), @exp - 3600 - 61)
      refute Trace.verify_token(String.replace(@good, "ft1.k1", "ft1.k2"), config(0.0), @exp)
      refute Trace.verify_token(String.replace(@good, "AAAA", "BBBB"), config(0.0), @exp)
      refute Trace.verify_token("ft1.k1.1800000000.AAAAAAAAAAAAAAAAAAAAAA", config(0.0), @exp)
      refute Trace.verify_token(@good <> ".x", config(0.0), @exp)
      refute Trace.verify_token("nope", config(0.0), @exp)
      refute Trace.verify_token(nil, config(0.0), @exp)
    end

    test "force a request, within the per-minute budget" do
      now = System.os_time(:second)
      nonce = "AAAAAAAAAAAAAAAAAAAAAA"
      mac = Trace.signature(@secret, "force-trace\nk1\n#{now + 600}\n#{nonce}")
      token = "ft1.k1.#{now + 600}.#{nonce}.#{mac}"

      begin("req-a", [{"x-upstate-trace", token}])
      assert Trace.traced?()
      assert Trace.request_id() == "req-a"

      :ets.delete(:upstate_phoenix_settings, {:force, div(now, 60)})

      for n <- 1..60, do: begin("req-#{n}-x", [{"x-upstate-trace", token}])
      begin("req-over", [{"x-upstate-trace", token}])
      refute Trace.traced?()
    end
  end

  describe "follow link" do
    defp follow_token do
      now = System.os_time(:second)
      nonce = "AAAAAAAAAAAAAAAAAAAAAA"
      mac = Trace.signature(@secret, "force-trace\nk1\n#{now + 600}\n#{nonce}")
      "ft1.k1.#{now + 600}.#{nonce}.#{mac}"
    end

    defp follow_conn(rid, query) do
      conn(:get, "/posts?" <> query) |> put_resp_header("x-request-id", rid)
    end

    setup do
      :ets.delete(:upstate_phoenix_settings, {:force, div(System.os_time(:second), 60)})
      :ok
    end

    test "?upstate_follow=<token> forces a trace like the header" do
      Trace.begin_request(%{
        conn: follow_conn("req-link", "a=1&upstate_follow=#{follow_token()}")
      })

      assert Trace.traced?()
      assert Trace.request_id() == "req-link"
    end

    test "a bad or missing token does not force a trace" do
      Trace.begin_request(%{
        conn: follow_conn("req-bad", "upstate_follow=ft1.k1.1.AAAAAAAAAAAAAAAAAAAAAA.zz")
      })

      refute Trace.traced?()
      Trace.begin_request(%{conn: follow_conn("req-none", "a=1")})
      refute Trace.traced?()
    end

    test "the param is never recorded in the trace steps" do
      token = follow_token()
      Trace.begin_request(%{conn: follow_conn("req-priv", "upstate_follow=#{token}")})
      steps = finish()
      refute inspect(steps) =~ token
      refute inspect(steps) =~ "upstate_follow"
    end
  end

  describe "follow link in Phoenix logs" do
    setup do
      old = Application.fetch_env(:phoenix, :filter_parameters)

      on_exit(fn ->
        case old do
          {:ok, v} -> Application.put_env(:phoenix, :filter_parameters, v)
          :error -> Application.delete_env(:phoenix, :filter_parameters)
        end
      end)
    end

    test "upstate_follow joins Phoenix's filter, keeping the default and the host's words" do
      Application.delete_env(:phoenix, :filter_parameters)
      UpstatePhoenix.Config.protect_follow_param()
      assert Application.get_env(:phoenix, :filter_parameters) == ["password", "upstate_follow"]

      Application.put_env(:phoenix, :filter_parameters, ["secret"])
      UpstatePhoenix.Config.protect_follow_param()
      UpstatePhoenix.Config.protect_follow_param()
      assert Application.get_env(:phoenix, :filter_parameters) == ["secret", "upstate_follow"]
    end

    test "the keep form is left alone" do
      Application.put_env(:phoenix, :filter_parameters, {:keep, ["id"]})
      UpstatePhoenix.Config.protect_follow_param()
      assert Application.get_env(:phoenix, :filter_parameters) == {:keep, ["id"]}
    end

    test "starting the reporter applies it" do
      Application.put_env(:phoenix, :filter_parameters, ["password"])
      pid = Process.whereis(UpstatePhoenix.Reporter)

      if pid do
        Supervisor.terminate_child(UpstatePhoenix.Supervisor, UpstatePhoenix.Reporter)
        Supervisor.restart_child(UpstatePhoenix.Supervisor, UpstatePhoenix.Reporter)
      else
        {:ok, p} = UpstatePhoenix.Reporter.start_link([])
        on_exit(fn -> if Process.alive?(p), do: GenServer.stop(p) end)
      end

      assert "upstate_follow" in Application.get_env(:phoenix, :filter_parameters)
    end
  end

  describe "settings block" do
    test "parses keys, previous key and bounds" do
      body = %{
        "trace" => %{
          "rate" => 0.25,
          "kid" => "k3a9f01c",
          "secret" => "s3",
          "previous" => [%{"kid" => "k77b2e0d", "secret" => "s2"}],
          "max_steps" => 500,
          "force_token_max_age" => 99_999
        }
      }

      cfg = Trace.parse_settings(body)
      assert cfg.rate == 0.25
      assert cfg.current == {"k3a9f01c", "s3"}
      assert cfg.keys == %{"k3a9f01c" => "s3", "k77b2e0d" => "s2"}
      assert cfg.max_steps == 500
      assert cfg.max_age == 3600
      assert cfg.more_query_text == false

      assert Trace.parse_settings(put_in(body, ["trace", "more_query_text"], true)).more_query_text

      huge = put_in(body, ["trace", "max_steps"], 5_000)
      assert Trace.parse_settings(huge).max_steps == 1000
    end

    test "is off without keys or without the block" do
      assert Trace.parse_settings(%{"trace" => %{"rate" => 0.0}}) == :off
      assert Trace.parse_settings(%{"errors" => "counts"}) == :off
      assert Trace.parse_settings(%{"trace" => %{"kid" => "a.b", "secret" => "x"}}) == :off
    end

    test "trace_from needs Error reporting on and a token" do
      body = ~s({"errors":"counts","trace":{"rate":1,"kid":"k1","secret":"abc"}})
      assert %{rate: 1.0} = UpstatePhoenix.Settings.trace_from(body)

      off = ~s({"errors":"off","trace":{"rate":1,"kid":"k1","secret":"abc"}})
      assert UpstatePhoenix.Settings.trace_from(off) == :off
      assert UpstatePhoenix.Settings.trace_from(~s({"errors":"counts"})) == :off
      assert UpstatePhoenix.Settings.trace_from("junk") == :off

      Application.put_env(:upstate_phoenix, :trace, false)
      on_exit(fn -> Application.delete_env(:upstate_phoenix, :trace) end)
      assert UpstatePhoenix.Settings.trace_from(body) == :off
    end
  end

  describe "decision" do
    test "off locally: nothing happens, whatever the headers" do
      put_config(:off)
      begin("req-16", decision_headers("req-16"))
      refute Trace.traced?()
      assert finish() == []
    end

    test "an unusable request id is never traced" do
      put_config(config(1.0))
      begin("has space")
      refute Trace.traced?()
      begin(String.duplicate("a", 129))
      refute Trace.traced?()
    end

    test "samples by the shared hash" do
      put_config(config(0.1))
      begin("req-16")
      assert Trace.traced?()
      begin("req-7f3a9c1e")
      refute Trace.traced?()
    end

    test "honours a verified upstream decision even at rate 0, with the parent span" do
      begin("req-7f3a9c1e", decision_headers("req-7f3a9c1e"))
      assert Trace.traced?()
      assert [%{"parent_span_id" => "00f067aa0ba902b7", "journey" => "full"}] = finish()
    end

    test "ignores forged, mismatched or unknown-key decisions" do
      rid = "req-7f3a9c1e"
      begin(rid, decision_headers(rid, "k1", "another-secret-another-secret-123"))
      refute Trace.traced?()

      begin(rid, decision_headers(rid, "k9"))
      refute Trace.traced?()

      other = decision_headers("some-other-id")
      begin(rid, other)
      refute Trace.traced?()

      begin(rid, [{"tracestate", "upstate=k1.#{Trace.signature(@secret, rid)}"}])
      refute Trace.traced?()

      bad_flags = [
        {"traceparent", "00-#{Trace.trace_id(rid)}-00f067aa0ba902b7-00"},
        {"tracestate", "upstate=k1.#{Trace.signature(@secret, rid)}"}
      ]

      begin(rid, bad_flags)
      refute Trace.traced?()
    end

    test "verifies with the previous key too" do
      put_config(
        config(0.0, %{keys: %{"k1" => @secret, "k0" => "old-secret-old-secret-old-secret!"}})
      )

      rid = "req-7f3a9c1e"
      begin(rid, decision_headers(rid, "k0", "old-secret-old-secret-old-secret!"))
      assert Trace.traced?()
    end

    test "inherited traces are not lowered by a local rate or floor" do
      put_config(config(0.0))
      Application.put_env(:upstate_phoenix, :trace_rate_floor, 0.0)
      begin("req-16", decision_headers("req-16"))
      assert Trace.force()
      assert Trace.traced?()
    end

    test "a floor raises the effective rate, never lowers it" do
      put_config(config(0.1))
      Application.put_env(:upstate_phoenix, :trace_rate_floor, 0.9)
      begin("req-7f3a9c1e")
      assert Trace.traced?()

      Application.put_env(:upstate_phoenix, :trace_rate_floor, 0.0)
      begin("req-16")
      assert Trace.traced?()
    end
  end

  describe "forcing from code" do
    test "force/0 traces an untraced request; the plug does too" do
      begin("req-7f3a9c1e")
      refute Trace.traced?()
      assert UpstatePhoenix.force_trace()
      assert Trace.traced?()

      begin("req-7f3a9c1e")
      UpstatePhoenix.Trace.Plug.call(conn_for("req-7f3a9c1e"), UpstatePhoenix.Trace.Plug.init([]))
      assert Trace.traced?()
    end

    test "the plug floor option raises the rate for its routes" do
      put_config(config(0.1))
      begin("req-7f3a9c1e")
      refute Trace.traced?()
      UpstatePhoenix.Trace.Plug.call(conn_for("x"), UpstatePhoenix.Trace.Plug.init(floor: 0.9))
      assert Trace.traced?()
    end

    test "force does nothing when tracing is off or there is no request" do
      put_config(:off)
      begin("req-16")
      refute Trace.force()
      refute UpstatePhoenix.force_trace()
    end
  end

  describe "steps" do
    setup do
      put_config(config(1.0))
      :ok
    end

    defp query(sql, ms, extra \\ %{}) do
      us = round(ms * 1000)

      Trace.on_query(
        %{total_time: System.convert_time_unit(us, :microsecond, :native)},
        Map.merge(%{query: sql, repo: UpstatePhoenix.TestRepo, result: {:ok, %{}}}, extra)
      )
    end

    test "a traced request sends its request, query and outbound steps" do
      begin("req-1")
      query("SELECT * FROM posts WHERE id = 42 AND title = 'secret'", 12.0)

      Trace.on_http(System.convert_time_unit(30, :millisecond, :native), %{
        request: %{host: "api.example.com", method: "GET", path: "/secret/path?x=1"}
      })

      [root, a, b] = finish() |> Enum.sort_by(& &1["kind"], :desc)
      steps = [root, a, b]
      by_kind = Map.new(steps, &{&1["kind"], &1})

      assert by_kind["request"]["name"] == "PostController#show"
      assert by_kind["request"]["journey"] == "full"
      assert by_kind["request"]["duration_ms"] == 5.0
      assert by_kind["request"]["dropped"] == 0
      refute Map.has_key?(by_kind["request"], "parent_span_id")

      assert by_kind["query"]["parent_span_id"] == by_kind["request"]["span_id"]
      assert by_kind["query"]["name"] =~ "SELECT * FROM posts WHERE id = ?"
      refute Jason.encode!(steps) =~ "secret"
      refute by_kind["query"]["name"] =~ "42"

      assert by_kind["http_out"]["name"] == "GET api.example.com"
      assert by_kind["http_out"]["parent_span_id"] == by_kind["request"]["span_id"]

      for step <- steps do
        assert step["request_id"] == "req-1"
        assert step["trace_id"] == Trace.trace_id("req-1")
        assert step["span_id"] =~ ~r/\A[0-9a-f]{16}\z/
        assert step["span_id"] != "0000000000000000"
        assert step["at"] =~ ~r/\A\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z\z/
        assert is_boolean(step["error"])
      end
    end

    test "a statement that cannot be reduced is withheld, never raw" do
      begin("req-1")
      query("SELECT 1; DROP TABLE x WHERE y = 'abc'", 3.0)
      [_root, step] = finish()
      refute step["name"] =~ "abc"
    end

    test "a withheld query step says why; the default rule stays strict" do
      begin("req-1")
      query("SELECT caf\u00e9 FROM t WHERE a = 'x'", 3.0)
      [_root, step] = finish()
      assert step["name"] == "[query withheld]"
      assert step["withheld"] == "unclear_quoting"
      refute Map.has_key?(step, "shown_more")
    end

    test "the project setting shows more query text and says so" do
      put_config(config(1.0, %{more_query_text: true}))
      begin("req-1")
      query("SELECT caf\u00e9 FROM t WHERE a = 'secret'", 3.0)
      [_root, step] = finish()
      assert step["name"] == "SELECT caf\u00e9 FROM t WHERE a = ?"
      assert step["shown_more"] == "project"
      refute Map.has_key?(step, "withheld")
      refute inspect(step) =~ "secret"
    end

    test "the app config option shows more query text and says so" do
      Application.put_env(:upstate_phoenix, :trace_more_query_text, true)
      on_exit(fn -> Application.delete_env(:upstate_phoenix, :trace_more_query_text) end)
      put_config(config(1.0, %{more_query_text: true}))
      begin("req-1")
      query("SELECT caf\u00e9 FROM t WHERE a = 'secret'", 3.0)
      [_root, step] = finish()
      assert step["shown_more"] == "app"
      refute inspect(step) =~ "secret"
    end

    test "a query on an unknown adapter is withheld" do
      begin("req-1")
      query("SELECT * FROM posts WHERE id = 7", 3.0, %{repo: nil})
      [_root, step] = finish()
      assert step["name"] == "[query withheld]"
    end

    test "caps at 50 steps, counts the rest and keeps errors and the slowest queries" do
      begin("req-1")
      for n <- 1..120, do: query("SELECT #{n} FROM t", n * 1.0)
      query("SELECT boom FROM t", 0.001, %{result: {:error, %RuntimeError{message: "private"}}})

      steps = finish()
      assert length(steps) == 50
      root = Enum.find(steps, &(&1["kind"] == "request"))
      assert root["dropped"] == 121 - 49

      assert Enum.any?(steps, &(&1["error"] and &1["error_class"] == "RuntimeError"))
      refute Jason.encode!(steps) =~ "private"
      durations = for s <- steps, s["kind"] == "query", do: s["duration_ms"]
      assert Enum.min(durations) >= 72.0 or Enum.min(durations) <= 0.1
    end

    test "a large request is admitted in part, not dropped, when the shared queue is nearly full" do
      gen = Trace.generation()

      filler =
        for n <- 1..4_500, do: %{"kind" => "query", "name" => "f#{n}", "request_id" => "other"}

      Steps.push(filler, gen)

      big =
        [%{"kind" => "request", "name" => "R", "request_id" => "big", "dropped" => 2}] ++
          for(
            n <- 1..999,
            do: %{
              "kind" => "query",
              "name" => "q#{n}",
              "request_id" => "big",
              "error" => n == 999
            }
          )

      Steps.push(big, gen)

      drained = Stream.repeatedly(&Steps.take/0) |> Enum.take_while(&(&1 != [])) |> List.flatten()
      mine = Enum.filter(drained, &(&1["request_id"] == "big"))

      assert length(drained) == 5_000
      root = Enum.find(mine, &(&1["kind"] == "request"))
      assert root["dropped"] == 2 + (999 - 499)
      assert Enum.any?(mine, &(&1["error"] == true)), "errors are kept first"
      assert length(mine) == 500
    end

    test "an untraced request collects nothing" do
      put_config(config(0.0))
      begin("req-7f3a9c1e")
      query("SELECT 1", 1.0)
      assert finish() == []
    end

    test "a failed request step carries the error class only" do
      begin("req-1")

      Trace.finish_request(
        %{name: "PostController#show", kind: :error, reason: %ArgumentError{message: "secret"}},
        1_000_000,
        true,
        false
      )

      [root] = Steps.take()
      assert root["error"] == true
      assert root["error_class"] == "ArgumentError"
      refute Jason.encode!(root) =~ "secret"
    end
  end

  defmodule MissingRoute do
    defexception message: "no route", plug_status: 404
  end

  describe "response status" do
    setup do
      put_config(config(1.0))
      :ok
    end

    defp finish_with(status) do
      conn = %{conn_for("x") | status: status}
      Trace.finish_request(%{name: "PostController#show", conn: conn}, 5_000_000, false, false)
      Steps.take()
    end

    test "the request step carries the response status" do
      begin("req-1")
      assert [%{"kind" => "request", "status" => 200}] = finish_with(200)
    end

    test "no status is sent when the conn has none" do
      begin("req-1")
      [root] = finish_with(nil)
      refute Map.has_key?(root, "status")
    end

    test "a sampled request that ends in 404 sends nothing" do
      begin("req-1")
      query("SELECT 1", 1.0)
      assert Trace.traced?()
      assert finish_with(404) == []
    end

    test "a sampled request with another status is sent" do
      begin("req-1")
      assert [%{"status" => 403}] = finish_with(403)
    end

    test "a forced trace that ends in 404 is sent" do
      put_config(config(0.0))
      begin("req-7f3a9c1e")
      assert UpstatePhoenix.force_trace()
      assert [%{"status" => 404}] = finish_with(404)
    end

    test "forcing an already sampled trace keeps it on 404" do
      begin("req-1")
      assert Trace.traced?()
      assert UpstatePhoenix.force_trace()
      assert [%{"status" => 404}] = finish_with(404)
    end

    defp finish_raised(reason, wrap? \\ true) do
      reason =
        if wrap?,
          do: %Plug.Conn.WrapperError{
            kind: :error,
            reason: reason,
            conn: conn_for("x"),
            stack: []
          },
          else: reason

      metadata = %{name: "PostController#show", conn: conn_for("x"), kind: :error, reason: reason}
      Trace.finish_request(metadata, 5_000_000, true, false)
      Steps.take()
    end

    test "a sampled request that raised a 404 exception sends nothing" do
      begin("req-1")
      assert finish_raised(%MissingRoute{}) == []
      begin("req-1")

      assert finish_raised(%MissingRoute{}, false) == []
    end

    test "a forced request that raised a 404 exception is sent with 404" do
      put_config(config(0.0))
      begin("req-7f3a9c1e")
      assert UpstatePhoenix.force_trace()
      assert [%{"status" => 404}] = finish_raised(%MissingRoute{})
    end

    test "a raised RuntimeError reports 500" do
      begin("req-1")
      assert [%{"status" => 500, "error" => true}] = finish_raised(%RuntimeError{message: "x"})
    end

    test "an inherited trace that ends in 404 is sent" do
      put_config(config(0.0))
      begin("req-7f3a9c1e", decision_headers("req-7f3a9c1e"))
      assert [%{"status" => 404}] = finish_with(404)
    end
  end

  describe "partial steps" do
    test "an untraced request that errored or became the slow sample sends one partial step" do
      begin("req-7f3a9c1e")
      assert [%{"journey" => "partial", "error" => true} = step] = finish(true)
      assert step["request_id"] == "req-7f3a9c1e"
      refute Map.has_key?(step, "parent_span_id")

      begin("req-7f3a9c1e")
      Trace.finish_request(%{name: "A#b"}, 1_000_000, false, true)
      assert [%{"journey" => "partial"}] = Steps.take()

      begin("req-7f3a9c1e")
      assert finish(false) == []
    end
  end

  describe "propagation" do
    setup do
      put_config(config(1.0))
      Application.put_env(:upstate_phoenix, :trace_propagate_hosts, ["Billing.Internal"])
      :ok
    end

    test "only allowlisted hosts get the headers, signed with the current key" do
      begin("req-1", [{"tracestate", "vendor=a"}])
      assert Trace.headers_for("https://api.stripe.com/v1/charges") == []
      assert Trace.headers_for("https://billing.internal.evil.com/x") == []

      headers = Trace.headers_for("https://billing.INTERNAL/x?a=1") |> Map.new()
      assert headers["x-request-id"] == "req-1"
      assert headers["traceparent"] =~ ~r/\A00-#{Trace.trace_id("req-1")}-[0-9a-f]{16}-01\z/
      assert headers["tracestate"] == "upstate=k1.#{Trace.signature(@secret, "req-1")}"
    end

    test "other vendors' tracestate members are passed on after ours" do
      rid = "req-7f3a9c1e"
      put_config(config(0.0))
      begin(rid, decision_headers(rid))
      headers = Trace.headers_for("billing.internal") |> Map.new()
      assert headers["tracestate"] == "upstate=k1.#{Trace.signature(@secret, rid)},vendor=a"
    end

    test "re-signs with the current key when the incoming one was the previous" do
      rid = "req-7f3a9c1e"

      put_config(
        config(0.0, %{keys: %{"k1" => @secret, "k0" => "old-secret-old-secret-old-secret!"}})
      )

      begin(rid, decision_headers(rid, "k0", "old-secret-old-secret-old-secret!"))
      headers = Trace.headers_for("billing.internal") |> Map.new()
      assert headers["tracestate"] == "upstate=k1.#{Trace.signature(@secret, rid)},vendor=a"
    end

    test "nothing is added for untraced requests or an empty allowlist" do
      put_config(config(0.0))
      begin("req-7f3a9c1e")
      assert Trace.headers_for("billing.internal") == []

      put_config(config(1.0))
      Application.delete_env(:upstate_phoenix, :trace_propagate_hosts)
      begin("req-1")
      assert Trace.headers_for("billing.internal") == []
    end

    test "each outbound step is the span its own call propagated, even when prepared together" do
      begin("req-1")
      first = Trace.headers_for("https://billing.internal/a")
      second = Trace.headers_for("https://billing.internal/b")

      span = fn headers ->
        headers |> Map.new() |> Map.fetch!("traceparent") |> String.split("-") |> Enum.at(2)
      end

      for headers <- [first, second] do
        Trace.on_http(1_000, %{
          request: %{host: "billing.internal", method: :get, headers: headers}
        })
      end

      spans = for s <- finish(), s["kind"] == "http_out", do: s["span_id"]
      assert Enum.sort(spans) == Enum.sort([span.(first), span.(second)])
    end
  end

  describe "jobs" do
    setup do
      put_config(config(0.0))
      :ok
    end

    test "a traced request's job meta is inherited by the worker" do
      begin("req-1", [])
      assert Trace.force()
      changeset = PlainWorker.new(%{"a" => 1})
      assert %{"upstate_trace" => %{"request_id" => "req-1"}} = changeset.changes.meta
      assert changeset.changes.args == %{"a" => 1}

      job = %Oban.Job{
        id: 7,
        worker: inspect(PlainWorker),
        meta: Jason.decode!(Jason.encode!(changeset.changes.meta))
      }

      Process.delete(:upstate_trace_ctx)
      Trace.begin_job(job)
      assert Trace.traced?()
      assert Trace.request_id() == "req-1"

      Trace.finish_job(job, 1_000_000, false, false, %{})
      [step] = Steps.take()
      assert step["kind"] == "job"
      assert step["name"] == inspect(PlainWorker)
      assert step["parent_span_id"] =~ ~r/\A[0-9a-f]{16}\z/
    end

    test "a request that is not traced adds nothing to a job" do
      begin("req-7f3a9c1e")
      assert PlainWorker.new(%{}).changes |> Map.get(:meta, %{}) == %{}
    end

    test "a forged envelope is not inherited" do
      meta = %{
        "upstate_trace" => %{
          "request_id" => "req-7f3a9c1e",
          "traceparent" => "00-#{Trace.trace_id("req-7f3a9c1e")}-00f067aa0ba902b7-01",
          "tracestate" => "upstate=k1.#{String.duplicate("0", 64)}"
        }
      }

      Trace.begin_job(%Oban.Job{id: 1, worker: inspect(PlainWorker), meta: meta})
      refute Trace.traced?()
    end

    test "a job without a request id is not traced; a forced worker is" do
      Trace.begin_job(%Oban.Job{id: 1, worker: inspect(PlainWorker), meta: %{}})
      refute Trace.traced?()

      Trace.begin_job(%Oban.Job{id: 5, worker: inspect(ForcedWorker), meta: %{}})
      assert Trace.traced?()
      assert Trace.request_id() =~ ~r/\Ajob-5-[0-9a-f]{8}\z/
    end

    test "a cancelled run leaves nothing behind" do
      Trace.begin_job(%Oban.Job{id: 5, worker: inspect(ForcedWorker), meta: %{}})
      Trace.drop()
      refute Trace.traced?()
    end
  end

  describe "reporter" do
    setup do
      test = self()

      Application.put_env(:upstate_phoenix, :reports_transport, fn _url, _headers, wire ->
        send(test, {:request, :zlib.gunzip(wire)})
        {:ok, 202, nil, nil}
      end)

      Application.put_env(:upstate_phoenix, :role, "web")
      on_exit(fn -> Application.delete_env(:upstate_phoenix, :role) end)
      :ok = Supervisor.terminate_child(UpstatePhoenix.Supervisor, Reporter)
      {:ok, _} = Supervisor.restart_child(UpstatePhoenix.Supervisor, Reporter)
      :ok
    end

    test "sends steps as a trace section with a batch id, alone in a batch" do
      put_config(config(1.0))
      begin("req-1")
      finish_into_queue()
      :ok = Reporter.flush()

      assert_receive {:request, json}
      {:ok, body} = UpstatePhoenix.JSON.decode(json)
      assert body["batch_id"] =~ ~r/\A[0-9a-f-]{36}\z/

      assert %{"schema" => 1, "steps" => [%{"kind" => "request", "request_id" => "req-1"}]} =
               body["trace"]

      assert body["errors"] == []
    end

    test "a retry keeps the batch id and the steps" do
      test = self()
      {:ok, calls} = Agent.start_link(fn -> 0 end)

      Application.put_env(:upstate_phoenix, :reports_transport, fn _u, _h, wire ->
        send(test, {:request, :zlib.gunzip(wire)})

        case Agent.get_and_update(calls, &{&1, &1 + 1}) do
          0 -> {:ok, 503, nil, nil}
          _ -> {:ok, 202, nil, nil}
        end
      end)

      put_config(config(1.0))
      begin("req-1")
      finish_into_queue()
      :ok = Reporter.flush()
      :ok = Reporter.flush()

      assert_receive {:request, first}
      assert_receive {:request, second}
      {:ok, a} = UpstatePhoenix.JSON.decode(first)
      {:ok, b} = UpstatePhoenix.JSON.decode(second)
      assert a["batch_id"] == b["batch_id"]
      assert a["trace"] == b["trace"]
    end

    test "a retained batch loses its steps after an off/on cycle" do
      {:ok, calls} = Agent.start_link(fn -> 0 end)
      test = self()

      Application.put_env(:upstate_phoenix, :reports_transport, fn _u, _h, wire ->
        send(test, {:request, :zlib.gunzip(wire)})

        if Agent.get_and_update(calls, &{&1, &1 + 1}) == 0,
          do: {:ok, 503, nil, nil},
          else: {:ok, 202, nil, nil}
      end)

      put_config(config(1.0))
      begin("req-1")
      finish_into_queue()
      :ok = Reporter.flush()
      assert_receive {:request, _}
      :ets.update_counter(:upstate_phoenix_settings, :trace_gen, 1, {:trace_gen, 0})
      :ok = Reporter.flush()
      refute_receive {:request, _}, 100
    end

    test "sends no steps while tracing is off" do
      put_config(config(1.0))
      begin("req-1")
      finish_into_queue()
      put_config(:off)
      :ok = Reporter.flush()
      refute_receive {:request, _}, 100
    end

    defp finish_into_queue do
      Trace.finish_request(%{name: "PostController#show"}, 5_000_000, false, false)
    end
  end

  describe "through telemetry" do
    test "a dispatch with a real query yields linked, normalised steps" do
      UpstatePhoenix.Actions.attach([UpstatePhoenix.TestRepo])
      Ecto.Adapters.SQL.Sandbox.checkout(UpstatePhoenix.TestRepo)
      put_config(config(1.0))
      metadata = %{plug: __MODULE__, plug_opts: :show, conn: conn_for("req-tele")}

      :telemetry.execute([:phoenix, :router_dispatch, :start], %{system_time: 0}, metadata)
      Ecto.Adapters.SQL.query!(UpstatePhoenix.TestRepo, "SELECT 1 WHERE 'hush' = 'hush'", [])
      :telemetry.execute([:phoenix, :router_dispatch, :stop], %{duration: 2_000_000}, metadata)

      steps = Steps.take()
      root = Enum.find(steps, &(&1["kind"] == "request"))
      query = Enum.find(steps, &(&1["kind"] == "query"))
      assert root["name"] =~ "TraceTest#show"
      assert query["parent_span_id"] == root["span_id"]
      refute Jason.encode!(steps) =~ "hush"
      Ecto.Adapters.SQL.Sandbox.checkin(UpstatePhoenix.TestRepo)
    end

    test "job errors carry the request id of the trace" do
      job = %{meta: %{"upstate_trace" => %{"request_id" => "req-" <> String.duplicate("a", 120)}}}
      assert Trace.job_request_id(job) =~ "req-aaa"
      assert Trace.job_request_id(%{meta: %{}}) == nil
    end
  end

  describe "parity edge cases" do
    setup do
      put_config(config(1.0))
      :ok
    end

    test "max_steps 1 keeps no children and counts them as dropped" do
      put_config(config(1.0, %{max_steps: 1}))
      begin("req-1")
      query("SELECT 1", 1.0)
      query("SELECT 2", 1.0)
      assert [%{"dropped" => 2}] = finish()
    end

    test "a forced worker run inline raises the enclosing trace and leaves it in place" do
      put_config(config(0.0))
      begin("req-7f3a9c1e")
      refute Trace.traced?()
      job = %Oban.Job{id: 5, worker: inspect(ForcedWorker), meta: %{}}
      Trace.begin_job(job)
      assert Trace.traced?()
      assert Trace.request_id() == "req-7f3a9c1e"
      Trace.finish_job(job, 1_000, false, false, %{})
      assert Trace.traced?()
    end

    test "a forced job's error carries the same request id the trace used" do
      job = %Oban.Job{id: 5, worker: inspect(ForcedWorker), meta: %{}}
      Trace.begin_job(job)
      assert Trace.request_id() == Trace.job_request_id(job)
    end

    test "steps recorded before tracing went off are never sent after it comes back" do
      begin("req-1")
      query("SELECT 1", 1.0)
      :ets.update_counter(:upstate_phoenix_settings, :trace_gen, 1, {:trace_gen, 0})
      assert finish() == []
    end
  end

  describe "queues and inbox tables" do
    setup do
      put_config(config(1.0))
      :ok
    end

    defp stored_context do
      begin("req-inbox")
      assert Trace.force()
      ctx = Trace.context()
      Process.delete(:upstate_trace_ctx)
      Steps.clear()
      # what a JSON column hands back
      Jason.decode!(Jason.encode!(ctx))
    end

    test "context is empty when nothing is traced and meta wraps it" do
      assert Trace.context() == %{}
      assert Trace.meta() == %{}
      put_config(config(0.0))
      begin("req-7f3a9c1e")
      assert Trace.context() == %{}
      assert Trace.force()
      ctx = Trace.context()
      assert Map.keys(ctx) |> Enum.sort() == ["request_id", "traceparent", "tracestate"]
      assert Trace.meta() == %{"upstate_trace" => ctx}
      refute inspect(ctx) =~ @secret
    end

    test "round trip keeps the request id and parents the step on the stored span" do
      begin("req-inbox")
      assert Trace.force()
      ctx = Trace.context()
      "00-" <> rest = ctx["traceparent"]
      stored_span = rest |> String.split("-") |> Enum.at(1)
      Process.delete(:upstate_trace_ctx)
      Steps.clear()

      result =
        Trace.continue(ctx, "IngressDispatch", fn ->
          assert Trace.traced?()
          assert Trace.request_id() == "req-inbox"
          query("SELECT 1", 2.0)
          :done
        end)

      assert result == :done
      refute Trace.traced?()
      [root, child] = Steps.take() |> Enum.sort_by(&(&1["kind"] != "job"))
      assert root["kind"] == "job"
      assert root["name"] == "IngressDispatch"
      assert root["request_id"] == "req-inbox"
      assert root["parent_span_id"] == stored_span
      assert root["journey"] == "full"
      assert child["kind"] == "query"
      assert child["parent_span_id"] == root["span_id"]
      assert child["request_id"] == "req-inbox"
    end

    test "accepts the wrapper and atom keys" do
      ctx = stored_context()
      atoms = Map.new(ctx, fn {k, v} -> {String.to_atom(k), v} end)

      for given <- [%{"upstate_trace" => ctx}, atoms, %{upstate_trace: atoms}] do
        assert Trace.continue(given, "Work", fn -> Trace.traced?() end)
        assert [%{"kind" => "job", "request_id" => "req-inbox"}] = Steps.take()
      end
    end

    test "missing, empty, garbage and forged contexts run the block with no step" do
      ctx = stored_context()

      forged = %{ctx | "tracestate" => "upstate=k1.#{String.duplicate("0", 64)}"}
      other_rid = %{ctx | "request_id" => "req-other"}
      wrong_kid = %{ctx | "tracestate" => String.replace(ctx["tracestate"], "k1.", "zz.")}

      for bad <- [nil, %{}, "x", 42, %{"request_id" => 1}, forged, other_rid, wrong_kid] do
        assert Trace.continue(bad, "Work", fn -> {Trace.traced?(), :ran} end) == {false, :ran}
      end

      assert Steps.take() == []
    end

    test "tracing off runs the block with no step" do
      ctx = stored_context()
      put_config(:off)
      assert Trace.continue(ctx, "Work", fn -> Trace.traced?() end) == false
      assert Steps.take() == []
    end

    test "a previous key verifies" do
      ctx = stored_context()

      put_config(
        config(1.0, %{
          current: {"k2", "other-secret-0123456789"},
          keys: %{"k1" => @secret, "k2" => "other-secret-0123456789"}
        })
      )

      assert Trace.continue(ctx, "Work", fn -> Trace.traced?() end)
    end

    test "nesting restores the enclosing context, also inside a request" do
      ctx = stored_context()
      begin("req-outer")
      assert Trace.force()

      Trace.continue(ctx, "Inner", fn ->
        assert Trace.request_id() == "req-inbox"
      end)

      assert Trace.request_id() == "req-outer"
      assert Trace.traced?()
      [inner] = Steps.take()
      assert inner["request_id"] == "req-inbox"
      assert [%{"request_id" => "req-outer"} | _] = finish()
    end

    test "nesting inside an untraced request restores it" do
      ctx = stored_context()
      put_config(config(0.0))
      begin("req-7f3a9c1e")
      refute Trace.traced?()
      Trace.continue(ctx, "Inner", fn -> assert Trace.traced?() end)
      refute Trace.traced?()
      assert %{rid: "req-7f3a9c1e"} = Process.get(:upstate_trace_ctx)
    end

    test "continue inside continue restores each level" do
      ctx = stored_context()

      Trace.continue(ctx, "A", fn ->
        outer_span = Process.get(:upstate_trace_ctx).span
        Trace.continue(Trace.context(), "B", fn -> assert Trace.traced?() end)
        assert Process.get(:upstate_trace_ctx).span == outer_span
      end)

      assert [_, _] = Steps.take()
    end

    test "exceptions propagate, the context is restored and the step is an error" do
      ctx = stored_context()
      begin("req-outer")
      assert Trace.force()

      assert_raise RuntimeError, "boom", fn ->
        Trace.continue(ctx, "Work", fn -> raise "boom" end)
      end

      assert catch_throw(Trace.continue(ctx, "Work", fn -> throw(:oops) end)) == :oops
      assert Trace.request_id() == "req-outer"
      assert [%{"error" => true}, %{"error" => true}] = Steps.take()
    end

    test "a job enqueued inside the block inherits the continued request" do
      ctx = stored_context()

      meta =
        Trace.continue(ctx, "Work", fn -> PlainWorker.new(%{}).changes.meta end)

      assert %{"upstate_trace" => %{"request_id" => "req-inbox"}} = meta
    end

    test "never forces a trace by itself" do
      put_config(config(0.0))
      assert Trace.continue(%{}, "Work", fn -> Trace.traced?() end) == false
      assert Steps.take() == []
    end

    test "the cross-language fixture" do
      secret = "0123456789abcdef0123456789abcdef"
      rid = "req-suc305-fixture"
      span = "00f067aa0ba902b7"
      put_config(config(1.0, %{current: {"k1", secret}, keys: %{"k1" => secret}}))

      ctx = %{
        "request_id" => rid,
        "traceparent" => "00-#{Trace.trace_id(rid)}-#{span}-01",
        "tracestate" => "upstate=k1.#{Trace.signature(secret, rid)}"
      }

      assert ctx["traceparent"] == "00-6379ffceceea039076a62910aa39e816-00f067aa0ba902b7-01"

      assert ctx["tracestate"] ==
               "upstate=k1.3e38ad9e3da8e162f376799ebd9dc4914b882e1b0167da5d76bb150141fda348"

      assert Trace.continue(ctx, "Fixture", fn -> Trace.request_id() end) == rid
      [step] = Steps.take()
      assert step["parent_span_id"] == span
      assert step["trace_id"] == Trace.trace_id(rid)

      assert Trace.continue(ctx, fn -> Trace.traced?() end)
      assert [%{"name" => "ContinuedTrace"}] = Steps.take()
    end
  end

  describe "round two" do
    setup do
      put_config(config(1.0))
      Application.put_env(:upstate_phoenix, :trace_propagate_hosts, ["billing.internal"])
      :ok
    end

    test "the raw incoming id decides, even one Plug.RequestId would replace" do
      raw = conn(:get, "/") |> put_req_header("x-request-id", "edge.0001")
      conn = Plug.RequestId.call(raw, Plug.RequestId.init([]))
      refute hd(get_resp_header(conn, "x-request-id")) == "edge.0001"
      assert Trace.request_id_of(conn) == "edge.0001"

      bad = conn(:get, "/") |> put_req_header("x-request-id", "bad id!")
      bad = Plug.RequestId.call(bad, Plug.RequestId.init([]))
      assert Trace.request_id_of(bad) == nil
      Trace.begin_request(%{conn: bad})
      refute Trace.traced?()

      none = Plug.RequestId.call(conn(:get, "/"), Plug.RequestId.init([]))
      assert Trace.request_id_of(none) == hd(get_resp_header(none, "x-request-id"))
    end

    test "a request with no id anywhere is traced under a generated one" do
      Logger.metadata(request_id: nil)
      Trace.begin_request(%{conn: conn(:get, "/")})
      assert Trace.traced?()
      assert Trace.request_id() =~ ~r/\A[A-Za-z0-9_-]{20,}\z/
      assert Trace.context() != %{}
    end

    test "a custom Plug.RequestId header is traced" do
      Logger.metadata(request_id: nil)

      opts =
        Plug.RequestId.init(http_header: "ch-request-id", logger_metadata_key: :ch_request_id)

      conn = Plug.RequestId.call(conn(:get, "/"), opts)
      Trace.begin_request(%{conn: conn})
      assert Trace.traced?()
      assert Trace.context() != %{}
    end

    test "a context from before a discard signs nothing" do
      begin("req-1")
      assert Trace.headers_for("billing.internal") != []
      assert map_size(Trace.meta()) == 1
      :ets.update_counter(:upstate_phoenix_settings, :trace_gen, 1, {:trace_gen, 0})
      assert Trace.headers_for("billing.internal") == []
      assert Trace.meta() == %{}
    end

    test "a stale push is rejected" do
      Steps.push([%{"span_id" => "a"}], Trace.generation() - 1)
      assert Steps.take() == []
    end

    test "failed and 5xx calls are error steps, ranked above ordinary ones" do
      put_config(config(1.0, %{max_steps: 2}))
      begin("req-1")
      host = %{request: %{host: "a.example.com", method: "GET"}}
      Trace.on_http(1_000, Map.put(host, :result, {:ok, %{status: 200}}))
      Trace.on_http(10, Map.put(host, :result, {:ok, %{status: 503}}))
      [_root, step] = finish()
      assert step["error"] == true

      begin("req-1")
      Trace.on_http(10, Map.merge(host, %{kind: :error, reason: %RuntimeError{message: "m"}}))
      [_root, step] = finish()
      assert step["error"] == true
    end

    test "a forced job keeps its id for error capture after the context is cleared" do
      put_config(config(0.0))
      meta = %{"upstate_trace" => %{"request_id" => "req-7f3a9c1e"}}
      job = %Oban.Job{id: 9, worker: inspect(PlainWorker), meta: meta}
      Trace.begin_job(job)
      assert Trace.force()
      id = Trace.request_id()
      Trace.finish_job(job, 1_000, true, false, %{})
      refute Trace.traced?()
      assert Trace.job_request_id(job) == id
    end

    test "a forced job whose metadata selected no trace uses its own id, not the inherited one" do
      put_config(config(0.0))
      meta = %{"upstate_trace" => %{"request_id" => "inherited-1"}}
      job = %Oban.Job{id: 11, worker: inspect(ForcedWorker), meta: meta}
      Trace.begin_job(job)
      assert Trace.traced?()
      assert Trace.job_request_id(job) == Trace.request_id()
    end

    test "an inline forced worker's error uses the enclosing request's id" do
      put_config(config(0.0))
      begin("req-7f3a9c1e")
      job = %Oban.Job{id: 5, worker: inspect(ForcedWorker), meta: %{}}
      Trace.begin_job(job)
      assert Trace.job_request_id(job) == "req-7f3a9c1e"
    end

    # Real Req with a plug adapter: the plug sees the request headers of each hop.
    defp req(seen, extra \\ []) do
      plug = fn conn ->
        send(seen, {:hop, conn.host, Map.new(conn.req_headers)})

        case conn.host do
          "billing.internal" when conn.request_path == "/redirect" ->
            conn
            |> Plug.Conn.put_resp_header("location", "http://other.com/landed")
            |> Plug.Conn.send_resp(302, "")

          _ ->
            Plug.Conn.send_resp(conn, 200, "ok")
        end
      end

      [plug: plug] |> Keyword.merge(extra) |> Req.new() |> UpstatePhoenix.Trace.Http.attach()
    end

    test "Req: headers for an allowlisted host, none for another" do
      begin("req-1")
      Req.get!(req(self()), url: "http://billing.internal/x")
      assert_receive {:hop, "billing.internal", headers}
      assert headers["x-request-id"] == "req-1"
      assert headers["traceparent"] =~ "00-#{Trace.trace_id("req-1")}-"
      assert headers["tracestate"] =~ "upstate=k1."

      Req.get!(req(self()), url: "http://other.com/x")
      assert_receive {:hop, "other.com", other}
      refute Map.has_key?(other, "x-request-id")
      refute Map.has_key?(other, "tracestate")
    end

    test "Req: one request reused across both hosts" do
      begin("req-1")
      request = req(self())
      Req.get!(request, url: "http://billing.internal/x")
      assert_receive {:hop, "billing.internal", %{"traceparent" => _}}
      Req.get!(request, url: "http://other.com/x")
      assert_receive {:hop, "other.com", other}
      refute Map.has_key?(other, "traceparent")
      refute Map.has_key?(other, "x-request-id")
    end

    test "Req: a redirect to a host that is not allowlisted loses our headers" do
      begin("req-1")
      Req.get!(req(self()), url: "http://billing.internal/redirect")
      assert_receive {:hop, "billing.internal", %{"traceparent" => _}}
      assert_receive {:hop, "other.com", landed}
      refute Map.has_key?(landed, "traceparent")
      refute Map.has_key?(landed, "tracestate")
      refute Map.has_key?(landed, "x-request-id")
    end

    test "Req: the app's own traceparent is left alone, and a force token is never sent" do
      begin("req-1")

      own = [
        {"traceparent", "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"},
        {"x-upstate-trace", "ft1.token"}
      ]

      Req.get!(req(self()), url: "http://other.com/x", headers: own)
      assert_receive {:hop, "other.com", headers}
      assert headers["traceparent"] =~ "aaaaaaaa"
      refute Map.has_key?(headers, "x-upstate-trace")

      Req.get!(req(self()),
        url: "http://billing.internal/x",
        headers: [{"x-upstate-trace", "ft1.token"}]
      )

      assert_receive {:hop, "billing.internal", sent}
      refute Map.has_key?(sent, "x-upstate-trace")
    end
  end

  describe "bounds" do
    test "the held steps are capped and each batch takes at most 500" do
      put_config(config(1.0))

      for _ <- 1..30,
          do:
            Steps.push(
              for(n <- 1..50, do: %{"span_id" => "#{n}", "name" => "x"}),
              Trace.generation()
            )

      assert length(Steps.take()) == 500
      Steps.clear()
    end
  end
end
