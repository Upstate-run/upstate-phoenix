defmodule UpstatePhoenix.Trace.Plug do
  @moduledoc """
  Traces the requests of some routes: in a router pipeline or a controller,

      plug UpstatePhoenix.Trace.Plug                 # trace every request of these routes
      plug UpstatePhoenix.Trace.Plug, floor: 0.25    # trace at least a quarter of them

  Code can only add traces; a request traced upstream stays traced. Does nothing while tracing
  is off for the project. See `UpstatePhoenix.Trace`.
  """

  @behaviour Plug

  @impl true
  def init(opts), do: Keyword.take(opts, [:force, :floor])

  @impl true
  def call(conn, opts) do
    case Keyword.get(opts, :floor) do
      floor when is_number(floor) -> UpstatePhoenix.Trace.raise_floor(floor)
      _ -> if Keyword.get(opts, :force, true), do: UpstatePhoenix.Trace.force()
    end

    conn
  end
end
