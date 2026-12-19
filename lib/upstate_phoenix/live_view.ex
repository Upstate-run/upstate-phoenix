defmodule UpstatePhoenix.LiveView do
  @moduledoc """
  Timings and traces for the connected side of a LiveView: the connected `mount`,
  `handle_params`, `handle_event` and a LiveComponent's `handle_event`.

  `[:phoenix, :live_view, :mount | :handle_params | :handle_event, :start | :stop | :exception]`
  and `[:phoenix, :live_component, :handle_event, :start | :stop | :exception]` telemetry is the
  source. Only callbacks on a connected socket count: the first HTTP render of a LiveView
  (the disconnected mount and its `handle_params`) is a router dispatch and is counted there.

  ## Names

  An entry is named `Module#callback`, or `Module#handle_event:event_name` for events:

    * `MyAppWeb.PostLive.Index#mount`
    * `MyAppWeb.PostLive.Index#handle_params`
    * `MyAppWeb.PostLive.Index#handle_event:save`
    * `MyAppWeb.CommentComponent#handle_event:delete` (a LiveComponent)

  The event name is the one your `handle_event/3` matches on, cut at 64 bytes with characters
  outside letters, digits and `_ : # / . -` replaced by `_`. Parameters, event payloads and
  socket assigns are never read.

  Each finished callback is one request in the per-minute action rollup and in the performance
  timings, with the same sampling and noise rules as a controller action, and one request step
  in a trace with the queries it ran. Any exception counts as an error (it ends the LiveView
  process). Queries made by another process, such as a `Task`, are not attributed.
  """

  alias UpstatePhoenix.{Actions, Performance, Trace}

  @handler_id "upstate-phoenix-live-view"
  @frame_key :upstate_phoenix_action_db
  @max_event 64
  @max_name 200

  @bases [
    [:phoenix, :live_view, :mount],
    [:phoenix, :live_view, :handle_params],
    [:phoenix, :live_view, :handle_event],
    [:phoenix, :live_component, :handle_event]
  ]

  @doc false
  def bases, do: @bases

  @doc "The telemetry events handled here."
  def events, do: for(base <- @bases, stage <- [:start, :stop, :exception], do: base ++ [stage])

  @doc false
  def attach do
    :telemetry.detach(@handler_id)
    :telemetry.attach_many(@handler_id, events(), &__MODULE__.handle/4, nil)
  end

  @doc false
  def detach, do: :telemetry.detach(@handler_id)

  @doc """
  The entry name for a LiveView or LiveComponent callback event, or `nil` when the socket is
  not connected (or the metadata is not recognised).
  """
  def name(event, metadata) do
    with true <- connected?(metadata),
         {module, callback} when is_atom(module) and not is_nil(module) <-
           target(event, metadata) do
      "#{module_name(module)}##{callback}"
      |> String.replace(~r/[^A-Za-z0-9_:#\/.\-]/u, "_")
      |> String.slice(0, @max_name)
    else
      _ -> nil
    end
  rescue
    _ -> nil
  end

  defp connected?(%{socket: %{transport_pid: pid}}) when is_pid(pid), do: true
  defp connected?(_), do: false

  defp target([:phoenix, :live_view, :mount | _], %{socket: %{view: view}}), do: {view, "mount"}

  defp target([:phoenix, :live_view, :handle_params | _], %{socket: %{view: view}}),
    do: {view, "handle_params"}

  defp target([:phoenix, :live_view, :handle_event | _], %{socket: %{view: view}} = metadata),
    do: {view, event_callback(metadata)}

  defp target([:phoenix, :live_component, :handle_event | _], %{component: component} = metadata),
    do: {component, event_callback(metadata)}

  defp target(_event, _metadata), do: nil

  defp event_callback(%{event: event}) when is_binary(event) do
    "handle_event:" <>
      (event |> String.replace(~r/[^A-Za-z0-9_:#\/.\-]/u, "_") |> binary_part_safe(@max_event))
  end

  defp event_callback(_), do: "handle_event"

  defp binary_part_safe(string, max), do: String.slice(string, 0, max)

  defp module_name(module), do: module |> Atom.to_string() |> String.replace_prefix("Elixir.", "")

  ## Telemetry

  @doc false
  def handle([_, _, _, :start] = event, _measurements, metadata, _config),
    do: start(name(event_base(event), metadata))

  def handle([_, _, _, :stop] = event, %{duration: d}, metadata, _config),
    do: finish(name(event_base(event), metadata), d, nil)

  def handle([_, _, _, :exception] = event, %{duration: d}, metadata, _config),
    do: finish(name(event_base(event), metadata), d, metadata)

  def handle(_event, _measurements, _metadata, _config), do: :ok

  defp event_base(event), do: Enum.drop(event, -1)

  defp start(nil), do: :ok

  defp start(name) do
    case Process.get(@frame_key) do
      %{key: {:live, _}} -> put_frame(name)
      nil -> put_frame(name)
      # A request or job frame owns this process: leave it alone.
      _other -> :ok
    end

    :ok
  rescue
    _ -> :ok
  end

  defp put_frame(name) do
    Trace.begin_live()

    Process.put(@frame_key, %{
      key: {:live, name},
      depth: 1,
      db_us: 0,
      name: name,
      error?: false,
      perf: Performance.new_frame()
    })
  end

  defp finish(nil, _duration, _error), do: :ok

  defp finish(name, duration, error) do
    case Process.get(@frame_key) do
      %{key: {:live, ^name}} = frame ->
        Process.delete(@frame_key)
        ms = System.convert_time_unit(duration, :native, :microsecond) / 1000
        error? = error != nil

        Actions.record(name, ms, frame.db_us / 1000, error?)

        sampled? =
          Performance.finish(
            frame,
            :endpoint,
            name,
            ms,
            nil,
            error?,
            System.os_time(:second),
            Trace.request_id_of(nil)
          ) == :sampled

        Trace.finish_live(name, duration, error?, sampled?, error || %{})

      _ ->
        :ok
    end

    :ok
  rescue
    _ -> :ok
  end
end
