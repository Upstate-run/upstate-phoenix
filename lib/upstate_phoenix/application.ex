defmodule UpstatePhoenix.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    Supervisor.start_link(
      [
        UpstatePhoenix.Performance,
        UpstatePhoenix.Actions,
        UpstatePhoenix.Requests,
        UpstatePhoenix.JobRuns,
        {Task.Supervisor, name: UpstatePhoenix.TaskSupervisor},
        UpstatePhoenix.Settings,
        UpstatePhoenix.Reporter
      ],
      strategy: :one_for_one,
      name: UpstatePhoenix.Supervisor
    )
  end
end
