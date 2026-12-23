defmodule UpstatePhoenix.Umbrella do
  @moduledoc false

  # Which applications live in `apps/NAME` of an umbrella. A stacktrace names their files
  # `lib/...`, and a release has neither the source nor (beams are stripped) the path it was
  # compiled from, so this is read while the package itself is compiled: its `deps` directory
  # sits in the umbrella root. When unsure the list is empty and paths are sent as before.
  @apps UpstatePhoenix.Umbrella.Scan.apps(Path.dirname(Mix.Project.deps_path()))

  # The setting replaces the list in tests.
  def apps, do: Application.get_env(:upstate_phoenix, :umbrella_apps, @apps)

  @doc false
  # `apps/NAME` when `path` of an in-app frame belongs under it, else nil.
  def app_dir(path, app) do
    name = Atom.to_string(app)

    if name in apps() and Regex.match?(~r{\A(lib|web|priv|test)/}, path),
      do: "apps/" <> name
  end
end
