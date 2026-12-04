defmodule UpstatePhoenix.ScrubberTest do
  use ExUnit.Case, async: true

  alias UpstatePhoenix.Scrubber

  @email "bob" <> "@" <> "example.com"
  @stripe "sk_" <> "live_51Hxyzabcdefghij"
  @github "ghp_" <> "abcdefghijklmnopqrstuvwxyz0123"

  @secrets [
    {"password=hunter2 failed", "hunter2"},
    {~s(params: %{"password" => "s3cr3t-pw"}), "s3cr3t-pw"},
    {~s({"api_key":"abcd-1234-zzzz"}), "abcd-1234-zzzz"},
    {"token: abc.def failed", "abc.def"},
    {"Authorization: Bearer abc123DEF456ghi789", "abc123DEF456ghi789"},
    {"connect postgres://app:p4ssw0rd" <> "@" <> "db.internal/app failed", "p4ssw0rd"},
    {"user " <> @email <> " not found", @email},
    {"card 4242 4242 4242 4242 declined", "4242 4242 4242 4242"},
    {"key " <> @stripe <> " leaked", @stripe},
    {"aws AKIAIOSFODNN7EXAMPLE", "AKIAIOSFODNN7EXAMPLE"},
    {"gh " <> @github, @github},
    {"slack xoxb-123456789012-abcdefgh", "xoxb-123456789012-abcdefgh"},
    {"jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig", "eyJzdWIiOiIxMjM0NTY3ODkwIn0"},
    {"hex 0123456789abcdef0123456789abcdef used", "0123456789abcdef0123456789abcdef"},
    {"b64 dGhpcyBpcyBhIHNlY3JldCB2YWx1ZQ== used", "dGhpcyBpcyBhIHNlY3JldCB2YWx1ZQ"},
    {"Key (api_key)=(topsecretvalue) already exists", "topsecretvalue"},
    {"cookie=_app_session_value", "_app_session_value"},
    {~s(%{secret: "shh"}), "shh"},
    {~s(%{password: %{value: "hunter2"}}), "hunter2"},
    {~s(%{password: ["hunter2", "hunter3"]}), "hunter3"},
    {~s(opts: [token: %MyApp.Cred{key: "k1", nested: [1, {"deep", "x"}]}] done), "deep"},
    {~s(password: {:ok, "hunter2"} ), "hunter2"},
    {~s(%{"password" => "a } b", other: 1}), "a } b"},
    {~s(%{password: %{value: "hunter2"}, token: %{value: "hunter3"}}), "hunter3"},
    {~s(%{password: ~c"first hunter2"}), "hunter2"},
    {"redis://:hunter2@myapp-redis:6379/0", "hunter2"},
    {"Key (api_key)=(ab)cd-secret) already exists.", "cd-secret"},
    {"Authorization: bearer abc123def", "abc123def"},
    {"authorization: BASIC dXNlcjpwdw==", "dXNlcjpwdw"},
    {"header token Ab3dEf9Gh", "Ab3dEf9Gh"}
  ]

  test "masks credential-shaped text" do
    for {input, secret} <- @secrets do
      out = Scrubber.message(input)
      refute String.contains?(out, secret), "leaked #{inspect(secret)} in #{inspect(out)}"
      assert out =~ "[FILTERED]"
    end
  end

  test "whole values with spaces are masked in plain and escaped JSON" do
    for message <- [
          ~S({"password":"alpha beta gamma"} tail),
          ~S({"password":"alpha \"beta gamma\" delta"} tail),
          ~S({\"password\":\"alpha beta gamma\"} tail),
          ~S({\"user\":\"bob\",\"secret\":\"alpha \\\"beta\\\" gamma\"} tail),
          ~S({\"password\":\"alpha \\\\ beta gamma\"} tail),
          ~S({\\\"password\\\":\\\"alpha beta gamma\\\"} tail),
          ~S({\\\"password\\\":\\\"alpha \\\\\\\"beta gamma\\\\\\\" delta\\\"} tail)
        ] do
      out = Scrubber.message(message)
      refute out =~ ~r/alpha|beta|gamma|delta/, message
      assert out =~ "[FILTERED]"
      # Escaped twice, the rest of the message is masked.
      if not String.contains?(message, ~S(\\\"password)), do: assert(out =~ "tail")
    end

    assert Scrubber.message(~S({\"user\":\"bob\",\"secret\":\"x y\"})) =~ "bob"
  end

  test "an escaped JSON container under a sensitive key is masked whole" do
    out = Scrubber.message(~S({\"password\":{\"value\":\"alpha beta gamma\"},\"id\":7} tail))
    refute out =~ ~r/alpha|beta|gamma/
    assert out =~ "[FILTERED]"

    for text <- [
          ~S({\"password\":{\"value\":\"alpha } beta gamma\"}} tail),
          ~S({\"password\":[\"alpha ] beta gamma\"]} tail)
        ] do
      refute Scrubber.message(text) =~ ~r/alpha|beta|gamma/
    end
  end

  test "an unbalanced container is masked to the end, and the rest stays" do
    out = Scrubber.message(~s(before %{password: %{a: "hunter2"))
    refute out =~ "hunter2"
    assert out =~ "before"
  end

  test "keeps ordinary messages readable" do
    assert Scrubber.message("basic configuration missing") == "basic configuration missing"
    assert Scrubber.message("Token expired") == "Token expired"
    assert Scrubber.message(~s(%{other: %{a: 1}})) == ~s(%{other: %{a: 1}})
    text = "Couldn't find Post with id in MyApp.Posts.publish/2 (lib/my_app/posts.ex:12)"
    assert Scrubber.message(text) == text
    assert Scrubber.message("a_perfectly_normal_long_snake_case_name") =~ "snake_case_name"
  end

  test "honours the host's filter_parameters and this package's" do
    Application.put_env(:phoenix, :filter_parameters, ["nickname"])
    Application.put_env(:upstate_phoenix, :filter_parameters, [:favorite_color])

    on_exit(fn ->
      Application.delete_env(:phoenix, :filter_parameters)
      Application.delete_env(:upstate_phoenix, :filter_parameters)
    end)

    out = Scrubber.message("nickname=rocket favorite_color: teal other=fine")
    refute out =~ "rocket"
    refute out =~ "teal"
    assert out =~ "other=fine"
  end

  test "ignores the {:keep, ...} form without failing" do
    Application.put_env(:phoenix, :filter_parameters, {:keep, ["id"]})
    on_exit(fn -> Application.delete_env(:phoenix, :filter_parameters) end)
    refute Scrubber.message("password=x") =~ "password=x"
  end

  test "cuts at 1 KB without splitting a character and drops control characters" do
    out = Scrubber.message(String.duplicate("é ", 800))
    assert byte_size(out) <= 1024
    assert String.valid?(out)

    assert Scrubber.message("a\u0000b\u0007c\nd\te") == "abc\nd\te"
    assert String.valid?(Scrubber.message(<<255, 254, "ok">>))
  end

  test "never raises" do
    assert Scrubber.message(nil) == ""
    assert Scrubber.message(<<0xFF>>) |> is_binary()
  end
end
