defmodule Hourglass.Worker.ActivityPollLoop do
  @moduledoc """
  Per-Worker Task that drives `BridgeHolder.poll_activity_task/1`
  in a tight loop. Each `{:ok, bytes}` is decoded into a
  `Coresdk.ActivityTask.ActivityTask` and dispatched directly to
  `Hourglass.ActivityExecutor.DynamicSupervisor.start_child/1`
  (the shared Application-level executor DynSup).

  ## Bridge access

  This loop does NOT hold a raw bridge handle. It calls
  `BridgeHolder.poll_activity_task(task_queue)` and the
  Application-level holder mediates the NIF call.

  ## Shutdown

  Same shape as `WorkflowPollLoop`: `:shutdown` from the bridge is
  disambiguated against `BridgeHolder.handle_state/1` — exit `:normal`
  if the handle is draining or gone, sleep + retry if it is still
  active (handle recycle) — but never indefinitely: a handle that has
  answered nothing but `:shutdown` for `:stuck_after`
  (`Hourglass.Worker.handle_stuck_after/0`, two minutes, well past any
  recycle) is one whose Core worker is dead, and the loop tells the Worker
  of it as for a `:tonic_error`. `:worker_not_registered` → brief sleep +
  retry; `:tonic_error` (a poll Core took as fatal, after which it answers
  `:shutdown` for good) → tell the Worker, which registers a new handle
  (`Hourglass.Worker`, "Losing Temporal"); other errors → log + sleep +
  retry.

  While a Worker stops gracefully its handle drains, and this loop keeps
  polling it: Core hands out the cancels it issues (the
  `WORKER_SHUTDOWN` cancels among them, once the grace has elapsed) and
  any task a poll already in flight received, and returns `:shutdown`
  only once every activity it handed out has been completed — which is
  when the activity side has drained (`Hourglass.Worker`'s "Graceful
  stop").
  """

  alias Coresdk.ActivityTask.ActivityTask
  alias Hourglass.ActivityExecutor.DynamicSupervisor
  alias Hourglass.Bridge
  alias Hourglass.BridgeHolder
  alias Hourglass.Worker

  require Logger

  @typedoc "Options accepted by `start_link/1`."
  @type opts :: [
          task_queue: String.t(),
          holder: module(),
          stuck_after: pos_integer()
        ]

  @spec start_link(opts()) :: {:ok, pid()}
  def start_link(opts) do
    Task.start_link(__MODULE__, :run, [opts])
  end

  @doc false
  @spec child_spec(opts()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      restart: :transient,
      type: :worker
    }
  end

  @doc """
  Loop entry. Iterates `BridgeHolder.poll_activity_task/1` until
  shutdown.
  """
  @spec run(opts()) :: :ok
  def run(opts) do
    task_queue = Keyword.fetch!(opts, :task_queue)

    loop(%{
      task_queue: task_queue,
      holder: Keyword.get(opts, :holder, BridgeHolder),
      stuck_after: Keyword.get(opts, :stuck_after, Worker.handle_stuck_after()),
      shutdown_since: nil
    })
  end

  defp loop(state) do
    case state.holder.poll_activity_task(state.task_queue) do
      {:ok, bytes} ->
        dispatch(bytes, state)
        loop(%{state | shutdown_since: nil})

      {:error, %Bridge.Error{kind: :shutdown}} ->
        # Recycle vs. shutdown disambiguation; see WorkflowPollLoop for the
        # rationale.
        case Worker.poll_shutdown(state) do
          {:retry, state} -> loop(state)
          :done -> :ok
        end

      {:error, :worker_not_registered} ->
        retry_after(state, 50)

      {:error, %Bridge.Error{kind: :tonic_error} = error} ->
        # Core takes such a poll as fatal and shuts its worker down: this
        # handle answers `:shutdown` from now on, and only its Worker, started
        # again, can replace it (`Hourglass.Worker`, "Losing Temporal").
        Worker.poll_failed(state.task_queue, error)
        retry_after(state, 100)

      {:error, err} ->
        Logger.error("activity poll loop error: #{inspect(err)}")
        retry_after(state, 100)
    end
  end

  # A pause, then another poll: whatever came before was not a `:shutdown`.
  defp retry_after(state, ms) do
    Process.sleep(ms)
    loop(%{state | shutdown_since: nil})
  end

  defp dispatch(bytes, state) do
    activity_task = ActivityTask.decode(bytes)

    args = %{
      activity_task: activity_task,
      task_queue: state.task_queue
    }

    case DynamicSupervisor.start_child(args) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        Logger.error("ActivityExecutor.DynamicSupervisor.start_child failed: #{inspect(reason)}")
    end
  end
end
