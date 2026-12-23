defmodule UpstatePhoenix.UmbrellaTest do
  use ExUnit.Case, async: false

  alias UpstatePhoenix.{Errors, Umbrella}

  setup do
    on_exit(fn -> Application.delete_env(:upstate_phoenix, :umbrella_apps) end)
  end

  defp project(root, mix, apps) do
    File.mkdir_p!(root)
    File.write!(Path.join(root, "mix.exs"), mix)

    for app <- apps do
      File.mkdir_p!(Path.join([root, "apps", app]))
      File.write!(Path.join([root, "apps", app, "mix.exs"]), "")
    end

    root
  end

  test "reads the apps of an umbrella, and nothing when unsure" do
    tmp = Path.join(System.tmp_dir!(), "upstate_umbrella_#{System.unique_integer([:positive])}")
    on_exit(fn -> File.rm_rf!(tmp) end)

    umbrella = project(Path.join(tmp, "u"), ~s|[apps_path: "apps"]|, ["shop", "shop_web"])
    File.mkdir_p!(Path.join(umbrella, "apps/notes"))
    assert Enum.sort(Umbrella.Scan.apps(umbrella)) == ["shop", "shop_web"]

    # A normal app that keeps projects under `apps/`, or only mentions the setting.
    plain = project(Path.join(tmp, "p"), "[app: :shop]\n# apps_path: \"apps\"\n", ["shop"])
    assert Umbrella.Scan.apps(plain) == []
    assert Umbrella.Scan.apps(Path.join(tmp, "nowhere")) == []

    # This package is not an umbrella.
    Application.delete_env(:upstate_phoenix, :umbrella_apps)
    assert Umbrella.apps() == []
  end

  defp stacktrace(file),
    do: [{UpstatePhoenix.Scrubber, :message, 1, [file: String.to_charlist(file), line: 3]}]

  defp frame(file, apps \\ [:upstate_phoenix]), do: hd(Errors.frames(stacktrace(file), apps))

  test "an umbrella app's own frames are sent under apps/NAME" do
    Application.put_env(:upstate_phoenix, :umbrella_apps, ["upstate_phoenix"])

    assert %{"path" => "apps/upstate_phoenix/lib/a.ex", "app_dir" => "apps/upstate_phoenix"} =
             frame("lib/a.ex")

    assert Errors.call_site(stacktrace("lib/a.ex"), [:upstate_phoenix]) ==
             "apps/upstate_phoenix/lib/a.ex:3"

    # An absolute build path ends up the same; a path that is already under apps/ and a
    # dependency are left as they are.
    assert %{"path" => "apps/upstate_phoenix/lib/a.ex"} = frame("/build/apps/x/lib/a.ex")

    already = frame("apps/upstate_phoenix/lib/a.ex")
    assert already["path"] == "apps/upstate_phoenix/lib/a.ex"
    refute Map.has_key?(already, "app_dir")

    assert %{"path" => "gem:upstate_phoenix"} = dep = frame("lib/a.ex", [])
    refute Map.has_key?(dep, "app_dir")
  end

  test "a path that only fits without the folder is sent whole, as before" do
    Application.put_env(:upstate_phoenix, :umbrella_apps, ["upstate_phoenix"])
    prefix = byte_size("apps/upstate_phoenix/")

    fits = "lib/#{String.duplicate("a", 200 - prefix - 7)}.ex"
    assert %{"path" => "apps/upstate_phoenix/" <> ^fits, "app_dir" => _} = frame(fits)

    long = "lib/#{String.duplicate("a", 200 - prefix - 6)}.ex"
    assert %{"path" => ^long} = sent = frame(long)
    refute Map.has_key?(sent, "app_dir")
  end

  test "outside an umbrella the path is as before" do
    assert frame("lib/a.ex") == %{
             "path" => "lib/a.ex",
             "line" => 3,
             "fn" => "UpstatePhoenix.Scrubber.message/1",
             "in_app" => true
           }
  end
end
