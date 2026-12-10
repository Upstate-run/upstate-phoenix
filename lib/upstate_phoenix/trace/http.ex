defmodule UpstatePhoenix.Trace.Http do
  @moduledoc """
  Adds the traced request to calls to your own services, so they join the same trace. Only
  hosts in `config :upstate_phoenix, trace_propagate_hosts: [...]` receive it; every other
  host, including third-party APIs, gets nothing.

  With Req, add the step once:

      Req.new(base_url: "https://billing.internal") |> UpstatePhoenix.Trace.Http.attach()

  With Finch (or anything else), add the headers yourself:

      Finch.build(:get, url, UpstatePhoenix.Trace.headers_for(url) ++ headers)
  """

  @doc "Adds a request step to a `Req.Request` that sends the trace headers to allowlisted hosts."
  def attach(request) do
    req_request = Module.concat(["Req", "Request"])
    req_request.append_request_steps(request, upstate_trace: &__MODULE__.step/1)
  end

  @doc false
  def step(%{url: %URI{} = url} = request) do
    import UpstatePhoenix.Trace, only: [request_id: 0]
    req_request = Module.concat(["Req", "Request"])

    case UpstatePhoenix.Trace.headers_for(url) do
      [] ->
        # Not an allowlisted host (a redirect can land here): none of our headers go along.
        UpstatePhoenix.Trace.strip(request, req_request)

      headers ->
        # A force token is never passed on.
        request = req_request.delete_header(request, "x-upstate-trace")
        rid = request_id()
        request = if rid, do: req_request.put_private(request, :upstate_trace, rid), else: request

        Enum.reduce(headers, request, fn {name, value}, acc ->
          req_request.put_header(acc, name, value)
        end)
    end
  end

  def step(request), do: request
end
