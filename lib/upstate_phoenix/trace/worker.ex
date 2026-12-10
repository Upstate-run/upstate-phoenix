defmodule UpstatePhoenix.Trace.Worker do
  @moduledoc """
  Carries a traced request into the Oban jobs it enqueues, so the job shows in the same
  trace:

      defmodule MyApp.Workers.Invoice do
        use Oban.Worker, queue: :billing
        use UpstatePhoenix.Trace.Worker             # follow the request that enqueued it
        # use UpstatePhoenix.Trace.Worker, force: true   # trace every run
      end

  Use it after `use Oban.Worker`. The request travels in the job's metadata; job arguments
  are never touched. For a worker that does not use this module, add
  `meta: UpstatePhoenix.Trace.meta()` to `Oban.Job.new/2`. See `UpstatePhoenix.Trace`.
  """

  defmacro __using__(opts) do
    quote do
      @doc false
      def __upstate_trace__, do: unquote(Keyword.take(opts, [:force]))

      def new(args, opts) do
        super(args, UpstatePhoenix.Trace.Worker.with_meta(opts))
      end
    end
  end

  @doc false
  def with_meta(opts) do
    case UpstatePhoenix.Trace.meta() do
      meta when map_size(meta) == 0 -> opts
      meta -> Keyword.update(opts, :meta, meta, &Map.merge(Map.new(&1), meta))
    end
  end
end
