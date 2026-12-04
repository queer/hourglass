# credo:disable-for-this-file Credo.Check.Refactor.ModuleDependencies
defmodule Hourglass.Worker.WorkflowPollLoop do
  @moduledoc """
  Per-Worker Task that drives `BridgeHolder.poll_workflow_activation/1`
  in a tight loop. On each `{:ok, bytes}` result it dispatches the
  activation directly to the shared
  `Hourglass.WorkflowEvaluator.DynamicSupervisor`, spawning a
  fresh ephemeral evaluator Task per activation. The evaluator runs
  once and exits `:normal`; Core handles redelivery on crashes.

  ## Bridge access

  This loop does NOT hold a raw bridge handle. Every iteration calls
  `BridgeHolder.poll_workflow_activation(task_queue)` and the
  Application-level holder mediates the NIF call (dispatching the
  long-poll to its own child Task and replying when Core delivers).

  ## Shutdown

  When `BridgeHolder.poll_workflow_activation/1` returns
  `{:error, %Bridge.Error{kind: :shutdown}}` the loop disambiguates
  via `BridgeHolder.handle_state/1`:

    * `:draining` → the Worker is stopping gracefully, and Core has
      handed out — and been sent the completion of — every workflow
      task it held: the workflow side has drained. Exit `:normal`.
      Until then a draining handle's polls go on returning activations,
      which this loop dispatches as usual (`Hourglass.Worker`'s
      "Graceful stop").
    * `:none` → the handle is gone (the Worker is being torn down).
      Exit `:normal` and let the inner Supervisor reap the loop.
    * `:active` → the holder recycled the bridge handle mid-flight
      (poll-caller DOWN). Sleep briefly + retry against the new handle.
      The loop never spins indefinitely on a handle that only answers
      `:shutdown`: a recycle is brief, a handle whose Core worker is dead
      is permanent. One that has answered nothing else for `:stuck_after`
      (`Hourglass.Worker.handle_stuck_after/0`, two minutes — well past a
      recycle) is reported to the Worker as a `:tonic_error` is, below.

  If the call returns `{:error, :worker_not_registered}` the loop
  treats it as a transient retry condition (sleep + retry) —
  registration may be in flight, e.g. the holder restarted moments
  ago and `Worker.Supervisor.start_worker/1`'s register call hasn't
  completed yet.

  A `:tonic_error` is a poll Core took as fatal: it has shut its worker
  down, so this handle answers `:shutdown` from now on. The loop tells its
  Worker (`Hourglass.Worker`, "Losing Temporal"), which registers a new
  handle and replaces the loop. Other bridge errors log + sleep + retry.
  The Supervisor's `:transient` restart for this child means `:normal`
  exit is final (no flapping during graceful shutdown).

  ## Sticky-cache-miss recovery (do NOT crash the loop)

  `WorkflowTypeResolver.resolve/2` has two tiers: the activation's
  `initialize_workflow` job (present on full-history / non-sticky
  deliveries) and the worker's `WorkflowStateCache` (populated by prior
  activations, mirrors Core's sticky cache). An **incremental (sticky)**
  activation for a run this worker never cached — or evicted — exhausts
  both tiers. That is a recoverable Core/worker cache desync, not a bug
  in the activation; it shows up under load when workflows sit idle for
  long stretches or the live-workflow count approaches
  `max_cached_workflows`.

  Historically `resolve/2` raised here, the raise propagated through
  `dispatch/2` → `loop/1`, and the whole poll-loop Task crashed. It
  self-healed only because Core eventually timed out the sticky task and
  re-delivered non-sticky with full history — but every occurrence was a
  crash + `:transient` restart + re-register + replay, spamming errors.

  The correct Temporal behavior is to **fail the current (sticky)
  workflow task**: ship a `WorkflowActivationCompletion{status: {:failed,
  ...}}` for the run. SDK-Core responds by evicting the run from its
  sticky cache and reporting the workflow-task failure to the server; the
  server reschedules the task, and because Core no longer has the run
  cached it fetches full history and re-delivers **non-sticky** — that
  activation carries `initialize_workflow`, so tier 1 resolves it. The
  poll loop never crashes: `dispatch/2` ships the failure inline and
  keeps polling. Workflow tasks retry indefinitely on the server (they do
  not fail the workflow), so this is safe and self-correcting.

  ## An eviction is never a miss

  An eviction (`remove_from_cache`, always the activation's only job) for
  a run the worker holds no state for is not a miss: there is nothing to
  drop and nothing to replay. Core sends one after every run it sees end,
  and the worker drops a continued-as-new run's state when the run
  continues; Core also evicts runs it never had cached. `dispatch/2` acks
  such an eviction with an empty success, as Core expects of every
  eviction, without logging.
  """

  alias Coresdk.WorkflowActivation.WorkflowActivation
  alias Coresdk.WorkflowCompletion.Failure
  alias Coresdk.WorkflowCompletion.Success
  alias Coresdk.WorkflowCompletion.WorkflowActivationCompletion
  alias Hourglass.Bridge
  alias Hourglass.BridgeHolder
  alias Hourglass.Worker
  alias Hourglass.Worker.WorkflowStateCache
  alias Hourglass.Worker.WorkflowTypeResolver
  alias Hourglass.WorkflowEvaluator.DynamicSupervisor

  require Logger

  @typedoc "Options accepted by `start_link/1`."
  @type opts :: [
          task_queue: String.t(),
          complete_fn: (String.t(), binary() -> :ok | {:error, term()}),
          holder: module(),
          stuck_after: pos_integer()
        ]

  @doc """
  Spawn a linked Task that runs the poll loop until the bridge
  reports `:shutdown` or the parent supervisor terminates it.
  """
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
  Loop entry. Iterates `BridgeHolder.poll_workflow_activation/1`
  until shutdown.
  """
  @spec run(opts()) :: :ok
  def run(opts) do
    task_queue = Keyword.fetch!(opts, :task_queue)

    # `:complete_fn` is a test seam only (mirrors
    # `Hourglass.Worker.WorkflowEvaluator`'s `:complete_fn`): production
    # callers never pass it, so the sticky-cache-miss recovery ships its
    # workflow-task failure through `BridgeHolder`. Tests inject a stub to
    # assert the recovery without a live bridge.
    complete_fn =
      Keyword.get(opts, :complete_fn, &BridgeHolder.complete_workflow_activation/2)

    loop(%{
      task_queue: task_queue,
      complete_fn: complete_fn,
      holder: Keyword.get(opts, :holder, BridgeHolder),
      stuck_after: Keyword.get(opts, :stuck_after, Worker.handle_stuck_after()),
      shutdown_since: nil
    })
  end

  defp loop(state) do
    case state.holder.poll_workflow_activation(state.task_queue) do
      {:ok, bytes} ->
        dispatch(bytes, state)
        loop(%{state | shutdown_since: nil})

      {:error, %Bridge.Error{kind: :shutdown}} ->
        # Recycle vs. shutdown disambiguation: an :active handle means the
        # :shutdown came from a recycle — sleep briefly + retry against the
        # new handle. A draining handle has finished its workflow work, and
        # a missing one is gone — exit either way.
        case Worker.poll_shutdown(state) do
          {:retry, state} -> loop(state)
          :done -> :ok
        end

      {:error, :worker_not_registered} ->
        # Holder restart in flight: registration completes asynchronously.
        # Brief sleep + retry; we don't exit, the Worker is still alive.
        retry_after(state, 50)

      {:error, %Bridge.Error{kind: :tonic_error} = error} ->
        # Core takes such a poll as fatal and shuts its worker down: this
        # handle answers `:shutdown` from now on, and only its Worker, started
        # again, can replace it (`Hourglass.Worker`, "Losing Temporal").
        Worker.poll_failed(state.task_queue, error)
        retry_after(state, 100)

      {:error, err} ->
        Logger.error("workflow poll loop error: #{inspect(err)}")
        retry_after(state, 100)
    end
  end

  # A pause, then another poll: whatever came before was not a `:shutdown`.
  defp retry_after(state, ms) do
    Process.sleep(ms)
    loop(%{state | shutdown_since: nil})
  end

  # Public (`@doc false`) only as the poll-loop test seam: feeds decoded
  # bytes + state through the same path `loop/1` uses so the
  # sticky-cache-miss recovery is testable without a live bridge. Returns
  # `:ok` on every path — it must never raise, or it would kill `loop/1`.
  @doc false
  @spec dispatch(binary(), map()) :: :ok
  def dispatch(bytes, state) do
    activation = WorkflowActivation.decode(bytes)

    case WorkflowTypeResolver.resolve(activation, state.task_queue) do
      {:ok, module} ->
        start_evaluator(bytes, activation, module, state)

      {:error, :sticky_cache_miss} ->
        if eviction?(activation),
          do: ack_eviction(activation, state),
          else: fail_sticky_task(activation, state)
    end
  end

  defp eviction?(%WorkflowActivation{jobs: jobs}) do
    Enum.any?(jobs, &match?(%{variant: {:remove_from_cache, _details}}, &1))
  end

  # See moduledoc "An eviction is never a miss". Whatever is still cached
  # for the run (a state no workflow module was bound to) goes with it.
  defp ack_eviction(activation, state) do
    :ok = WorkflowStateCache.delete(state.task_queue, activation.run_id)

    completion = %WorkflowActivationCompletion{
      run_id: activation.run_id,
      status: {:successful, %Success{commands: []}}
    }

    case state.complete_fn.(state.task_queue, Protobuf.encode(completion)) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning(
          "eviction ack could not be shipped " <>
            "(task_queue=#{state.task_queue}, run_id=#{activation.run_id}): #{inspect(reason)}"
        )

        :ok
    end
  end

  defp start_evaluator(bytes, activation, module, state) do
    args = %{
      run_id: activation.run_id,
      task_queue: state.task_queue,
      activation_bytes: bytes,
      workflow_module_resolver: fn _activation -> module end
    }

    case DynamicSupervisor.start_child(args) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        Logger.error(
          "WorkflowEvaluator.DynamicSupervisor.start_child failed: " <>
            "#{inspect(reason)} (run_id=#{activation.run_id})"
        )
    end
  end

  # Recover from a sticky-cache miss (see moduledoc "Sticky-cache-miss
  # recovery"): fail the current workflow task so Core evicts the run and
  # re-delivers it non-sticky with full history (tier-1 resolvable). We
  # cannot run the workflow — the module is unknown — so we build a
  # minimal `failed` completion from the run_id alone and ship it. Always
  # returns `:ok`: a shipping error is logged, not raised, so the poll
  # loop keeps polling (Core's sticky-task timeout then forces the same
  # non-sticky redelivery as a fallback).
  defp fail_sticky_task(activation, state) do
    Logger.info(
      "sticky-cache miss (task_queue=#{state.task_queue}, run_id=#{activation.run_id}): " <>
        "incremental activation with no initialize_workflow job and no WorkflowStateCache " <>
        "entry. Failing the sticky workflow task to force a non-sticky, full-history redelivery."
    )

    completion = %WorkflowActivationCompletion{
      run_id: activation.run_id,
      status:
        {:failed,
         %Failure{
           failure: %Temporal.Api.Failure.V1.Failure{
             message:
               "hourglass sticky-cache miss: run not present in worker WorkflowStateCache; " <>
                 "failing workflow task to force non-sticky replay with full history"
           }
         }}
    }

    bytes = Protobuf.encode(completion)

    case state.complete_fn.(state.task_queue, bytes) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning(
          "sticky-cache-miss workflow-task failure could not be shipped " <>
            "(task_queue=#{state.task_queue}, run_id=#{activation.run_id}): #{inspect(reason)}. " <>
            "Core's sticky-task timeout will redeliver non-sticky."
        )

        :ok
    end
  end
end
