defmodule UpstatePhoenix.Umbrella.Scan do
  @moduledoc false

  # The application names of the umbrella at `root`, or [] when `root` is not one. Mix requires
  # an umbrella app's directory to be named after the app.
  def apps(root) do
    with {:ok, project} <- File.read(Path.join(root, "mix.exs")),
         true <- Regex.match?(~r/^[^#\n]*\bapps_path:\s*"apps"/m, project) do
      for name <- File.ls!(Path.join(root, "apps")),
          File.regular?(Path.join([root, "apps", name, "mix.exs"])),
          do: name
    else
      _ -> []
    end
  rescue
    _ -> []
  end
end
