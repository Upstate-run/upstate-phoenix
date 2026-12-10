defmodule UpstatePhoenix.Trace.Steps do
  @moduledoc false

  # Steps of finished traced requests, waiting for the next report. In the reporter's table,
  # bounded, never blocking: what does not fit is dropped.

  @table :upstate_phoenix_reporter
  @max_held 1_000
  @max_per_batch 500
  @max_bytes 128 * 1024 - 1024

  # `generation` is the one the steps were collected in. Tracing going off bumps it before it
  # clears the queue, so rows inserted by a stale caller are either cleared or removed here
  # by the re-check after the write.
  def push(steps, generation) when is_list(steps) do
    if :ets.whereis(@table) != :undefined and UpstatePhoenix.Trace.generation() == generation do
      n = length(steps)
      held = :ets.update_counter(@table, :step_n, n, {:step_n, 0})

      if held > @max_held do
        :ets.update_counter(@table, :step_n, -n, {:step_n, 0})
      else
        keys = for step <- steps, do: insert(step)

        if UpstatePhoenix.Trace.generation() != generation do
          Enum.each(keys, &:ets.delete(@table, &1))
          :ets.update_counter(@table, :step_n, -n, {:step_n, 0})
        end
      end
    end

    :ok
  rescue
    _ -> :ok
  end

  defp insert(step) do
    key = {:step, :erlang.unique_integer()}
    :ets.insert(@table, {key, step})
    key
  end

  @doc "Takes up to 500 steps and 128 KiB of them for one batch."
  def take do
    if :ets.whereis(@table) == :undefined do
      []
    else
      case :ets.match_object(@table, {{:step, :_}, :_}, @max_per_batch) do
        {objects, _continuation} -> fit(objects, [], 2)
        _ -> []
      end
    end
  rescue
    _ -> []
  end

  defp fit([], acc, _bytes), do: Enum.reverse(acc)

  defp fit([{key, step} | rest], acc, bytes) do
    size = byte_size(UpstatePhoenix.JSON.encode!(step)) + 1

    if bytes + size > @max_bytes and acc != [] do
      Enum.reverse(acc)
    else
      :ets.delete(@table, key)
      :ets.update_counter(@table, :step_n, -1, {:step_n, 0})
      fit(rest, [step | acc], bytes + size)
    end
  end

  def clear do
    if :ets.whereis(@table) != :undefined do
      :ets.match_delete(@table, {{:step, :_}, :_})
      :ets.delete(@table, :step_n)
    end

    :ok
  rescue
    _ -> :ok
  end
end
