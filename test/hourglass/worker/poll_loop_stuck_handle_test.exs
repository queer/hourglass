defmodule Hourglass.Worker.StuckHandleHolder do
  @moduledoc false
  # Stands in for `Hourglass.BridgeHolder` for a handle whose Core worker is
  # dead: every poll answers `:shutdown`, and the holder still calls the handle
  # `:active`, as it does for one it has not recycled.

  alias Hourglass.Bridge

  def poll_workflow_activation(_task_queue), do: {:error, %Bridge.Error{kind: :shutdown}}
  def poll_activity_task(_task_queue), do: {:error, %Bridge.Error{kind: :shutdown}}
  def handle_state(_task_queue), do: :active
end

defmodule Hourglass.Worker.PollLoopStuckHandleTest do
  @moduledoc """
  A poll loop never spins indefinitely on a handle that only answers
  `:shutdown`. A recycle is brief; a handle whose Core worker is dead is
  permanent, so a loop that has seen nothing else on a handle its holder
  calls `:active` for longer than its `:stuck_after` tells its Worker, which
  registers a new handle (`Hourglass.Worker`, "Losing Temporal").

  Cluster-free: the loops reach the bridge only through their holder, which
  the test stands in for.
  """

  use ExUnit.Case, async: true

  alias Hourglass.Bridge
  alias Hourglass.Worker.ActivityPollLoop
  alias Hourglass.Worker.StuckHandleHolder
  alias Hourglass.Worker.WorkflowPollLoop
  alias Hourglass.WorkerRegistry

  setup_all do
    case Registry.start_link(keys: :unique, name: WorkerRegistry) do
      {:ok, _registry} -> :ok
      {:error, {:already_started, _registry}} -> :ok
    end
  end

  setup do
    queue = "stuck-#{System.unique_integer([:positive])}"
    # The test stands in for the queue's Worker.
    {:ok, _owner} = Registry.register(WorkerRegistry, queue, nil)
    %{queue: queue}
  end

  for loop <- [WorkflowPollLoop, ActivityPollLoop] do
    test "#{inspect(loop)} tells its Worker of a handle that only answers :shutdown", %{
      queue: queue
    } do
      {:ok, pid} =
        unquote(loop).start_link(task_queue: queue, holder: StuckHandleHolder, stuck_after: 200)

      assert_receive {:"$gen_cast", {:poll_failed, %Bridge.Error{} = error}}, 2_000
      assert error.detail =~ "only :shutdown"

      # Still polling: the Worker stops it, not the loop.
      assert Process.alive?(pid)
    end

    test "#{inspect(loop)} says nothing of a :shutdown that is brief", %{queue: queue} do
      {:ok, _pid} =
        unquote(loop).start_link(
          task_queue: queue,
          holder: StuckHandleHolder,
          stuck_after: 60_000
        )

      refute_receive {:"$gen_cast", {:poll_failed, _error}}, 300
    end
  end
end
