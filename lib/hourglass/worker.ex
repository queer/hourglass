# credo:disable-for-this-file Credo.Check.Refactor.ModuleDependencies
#
# The Worker starts and stops everything a task queue's serving is made of
# (the handle, the poll loops, the closed-workflow watch, the graceful stop):
# each is a dependency it has to have.
defmodule Hourglass.Worker do
  @moduledoc """
  Per-task-queue Worker — a `GenServer` that owns the bridge-handle
  registration for one task queue and runs a small inner Supervisor
  hosting the two poll loops driving Temporal Core.

  ## Options

    * `:task_queue` (required) — the task queue to serve.
    * `:graceful_shutdown_period` — milliseconds a stopping worker lets
      the activities it is running finish (see "Graceful stop"). Falls
      back to `config :hourglass, Hourglass.Worker,
      graceful_shutdown_period: ms`, then to 20 seconds. `0` reports
      every running activity as failed by the shutdown at once.
    * `:closed_workflow_bound` — milliseconds within which an activity
      whose workflow has closed is ended (see "Activities of a closed
      workflow"). Falls back to `config :hourglass, Hourglass.Worker,
      closed_workflow_bound: ms`, then to
      #{Hourglass.Worker.ClosedWorkflowWatch.default_bound()} ms.
    * `:namespace`, `:target_url`, `:max_cached_workflows`,
      `:max_outstanding_workflow_tasks`, `:max_outstanding_activities`,
      `:max_outstanding_local_activities` — passed to the bridge
      worker; see `Hourglass.BridgeHolder.register_worker/2`.

  ## Activities of a closed workflow

  An activity belongs to one run of its workflow. Once that run has
  closed — completed, failed, timed out, been terminated, ended because
  a cancel was requested of it, or continued as new — or Temporal no
  longer knows it, nobody is waiting for the activity: Temporal drops
  its outcome. An activity declared `ends_on_cancel_request: true`
  (`Hourglass.Activity`, "Ending on a cancel request") is also done
  with once a cancel is requested of its run; for it, everything below
  that says "closed" says "closed, or with a cancel requested", and the
  reason it is cancelled with is `:workflow_cancel_requested` (its
  events `[:hourglass, :activity, :workflow_cancel_requested]` and
  `[..., :stopped]`).

  Learning of a cancel *request* needs Temporal server 1.27.1 or later
  (the Worker reads `workflow_extended_info.cancel_requested` from
  `DescribeWorkflowExecution`). On an older server the field is absent,
  a requested cancel is not seen, and an opted-in activity is ended
  only when its run closes.

  Before an activity starts, its executor asks Temporal about its run,
  through the Worker's client: an activity whose run has closed is
  never started, and is reported cancelled
  (`[:hourglass, :activity, :not_started]`). Temporal hands out no task
  of a closed run, but Core fetches tasks ahead of the worker asking for
  them, and a busy or paused worker may start one long after; only
  asking tells. Every activity's start therefore waits for one answer
  from Temporal, at most a second whatever the bound; a run Temporal
  has not answered for by then has not closed, and its activity starts.

  The Worker ends a running activity of a closed run within
  `:closed_workflow_bound` of the run closing:

    1. Every quarter of the bound, the Worker asks Temporal
       (`DescribeWorkflowExecution`, through a client of its own
       namespace and target) about each run that has an activity
       running on its queue, up to sixteen runs at a time. A check
       still waiting for its answers when the next is due is left to
       finish.
    2. Each activity of a run that has closed is cancelled:
       `Hourglass.Activity.heartbeat/0` answers `:cancel` from then on,
       and `heartbeat!/0` raises `Hourglass.Activity.Cancelled` (reason
       `:workflow_closed`). An activity that heeds it has half the
       bound to clean up and end by itself, reporting as it ends as
       usual. `[:hourglass, :activity, :workflow_closed]` is emitted.
       From then on `heartbeat!/0` says `:workflow_closed` whatever
       Core sends; and a cancel Core sends first (as it does, with
       `NOT_FOUND`, once a heartbeat finds the run gone) is checked
       against Temporal, and says `:workflow_closed` too if the run has
       closed.
    3. One still running half the bound after it was cancelled is
       killed, and reported to Temporal as cancelled, so Core lets go
       of the task. `[:hourglass, :activity, :workflow_closed,
       :stopped]` is emitted, and a warning logged.

  So an activity of a closed run is gone within three quarters of the
  bound, plus the time Temporal takes to answer, and one that heeds the
  cancel sees it within a quarter of the bound, plus that time and its
  own heartbeat interval. That is the bound's promise: whenever
  Temporal answers each check within a quarter of the bound (for every
  run it asks about), an activity of a closed run is gone within the
  bound of the close, for every bound the Worker accepts. The Worker
  opens its client to Temporal as it starts, and keeps it, so a check
  never first waits for one to open.

  Only a closed run ends the activities that do not opt in: for them, a
  cancel requested of a run that goes on running, because its body does
  not end on `cancelled?/0`, ends nothing.

  Nor does a Temporal that cannot be asked. Temporal is given a quarter
  of the bound (at least a second) to answer for each run; a run it has
  not answered for by then is taken as still running, and asked about
  again at a later check. The asking waits on no scheduler thread, so a
  Temporal that is slow, or has gone quiet, holds nothing of the
  Worker's, and delays its stop not at all.

  Temporal Core would tell the activity itself only through a heartbeat
  it sends — answered as not found once the run has closed — and sends
  those at most once per 0.8 of the heartbeat timeout (or per 30
  seconds without one), and never for an activity that does not
  heartbeat; hence the Worker asks.

  ## Why a GenServer + inner Supervisor (not just `use Supervisor`)

  This module needs `init/1` and `terminate/2` callbacks so it can
  bracket the `BridgeHolder` registration with the lifetime of the
  Worker. `use Supervisor` doesn't expose terminate; wrapping a
  Supervisor inside a trap-exits GenServer gives us the hook.

  ## Starting

    1. `init/1` calls `BridgeHolder.register_worker(task_queue, opts)`.
       The Application-level holder allocates a fresh bridge worker
       handle and stores it keyed by task_queue. Core connects to
       Temporal and describes the Worker's namespace.
    2. `init/1` starts the closed-workflow watch, then the inner
       Supervisor with the two poll loops. The poll loops call
       `BridgeHolder.poll_*` against the now-live handle.

  A Worker that cannot reach Temporal as it starts — Temporal down, or
  silent (Core gives up on its first call after 30 seconds) — still
  starts, so the host's start does not fail with it. It serves nothing
  yet: `inner_supervisor/1` is `nil`. It tries to register again after a
  second, then twice as long after each failed attempt, up to thirty
  seconds, for as long as it takes, and serves once an attempt succeeds.
  Each failed attempt emits `[:hourglass, :worker, :registration_failed]`
  (measurements `attempt` and `retry_in`, in milliseconds; metadata
  `failure_class: :unreachable`, `task_queue`, `detail`) and logs a
  warning. So does a namespace Temporal does not know yet while
  `Hourglass.NamespaceEnsurer` is still making it exist (`failure_class:
  :namespace_not_found`).

  Any other failure to register fails the start (`{:error, reason}`
  from `start_link/1`), or, on a later attempt, stops the Worker: a
  namespace Temporal does not know (`%Hourglass.Bridge.Error{kind:
  :namespace_not_found}`), or a call Temporal refuses. A configuration
  Temporal will never accept is not retried.

  ## Losing Temporal

  Core treats a poll the server refuses (or that fails in some other way
  Core does not retry) as fatal to the worker it came on: it shuts that
  worker down, and every poll on its handle returns `:shutdown` from then
  on. A Temporal that restarts under a polling Worker does this — coming
  back up, it can refuse a poll in flight. A poll loop that gets such an
  error (`{:error, %Hourglass.Bridge.Error{kind: :tonic_error}}`) tells its
  Worker (`poll_failed/2`). The Worker logs that it lost Temporal, stops
  serving as it would to stop (the graceful stop below, which reports what it
  was running through the dead handle as failed by the shutdown), and
  registers again as it does when it starts, after a second: trying again for
  as long as Temporal is unreachable and saying so at each attempt (see
  "Starting"), and logging that it is polling again once an attempt succeeds.
  Nothing is restarted: the Worker process, and `inner_supervisor/1` (`nil`
  meanwhile), are the ones it had.

  A poll loop never spins indefinitely on a handle that only answers
  `:shutdown`. A handle being recycled answers it briefly, and the holder
  still calls it `:active`; one whose Core worker is dead answers it for good.
  A loop that has seen nothing else for two minutes (`handle_stuck_after/0`)
  tells its Worker the same way, whatever shut the handle down. That is well
  past a recycle: `worker_new` makes Core connect and describe the namespace,
  each given up on after 30 seconds, so a minute at the very worst.

  ## Graceful stop

  A Worker is stopped gracefully when its supervisor stops it — by
  `Worker.Supervisor.stop_worker/1`, by `stop_supervised/1`, or as the
  application or the node shuts down. It then:

    1. **Stops taking new tasks.** `terminate/2` calls
       `BridgeHolder.initiate_shutdown/1`: Core stops polling the
       server, and the server stops handing this worker tasks. The
       handle stays registered. `[:hourglass, :worker, :stopping]` is
       emitted.
    2. **Lets the work it holds finish and report.** The poll loops keep
       polling the draining handle. Workflow tasks already handed out
       are evaluated and completed as usual, and so are tasks a poll
       already in flight received as the stop began. Running activities
       go on running, and report their outcome — completion or failure
       — to Temporal through the still-held handle, exactly as they
       would have. Each loop exits once Core says its side has drained:
       every workflow task and activity it handed out has been
       completed.
    3. **Bounds the wait with the grace.** Once `:graceful_shutdown_period`
       has passed since step 1, Core cancels every activity still
       running with reason `WORKER_SHUTDOWN`. The runner marks each
       cancelled, so an activity that heartbeats with
       `Hourglass.Activity.heartbeat!/0` stops at its next heartbeat,
       and acknowledges the cancel at once; Core reports the activity
       to Temporal as a **retryable failure of type `"WorkerShutdown"`**
       ("Worker is shutting down and this activity did not complete in
       time"). Temporal retries it right away, on whichever worker
       serves the queue, as its retry policy allows — it does not wait
       out the activity's start-to-close timeout. (Under the default
       policy, `max_attempts: 1`, the activity fails at once, and the
       workflow sees the failure at once.)
    4. **Stops what is left.** With both loops gone — or once the grace
       and a five-second margin have passed — the inner Supervisor is
       stopped, and every activity executor still running for the queue
       is stopped: sent a `:shutdown` exit, and killed two seconds later
       if it traps exits. Stopping it keeps it from racing its own
       retry. Each activity stopped is then reported to Temporal as the
       same retryable `"WorkerShutdown"` failure, through the handle
       that handed it out
       (`Hourglass.ActivityRunner.report_worker_shutdown/3`). For one
       Core already reported in step 3 this second report names a task
       Core no longer holds, and is dropped; for one Core had not — the
       margin ran out first — it is the report. The reports go out in
       parallel, bounded by what is left of the shutdown budget (less six
       seconds kept for step 5): one stuck on the network is given up
       on, and its activity left to its timeout, rather than pushing the
       stop past its shutdown timeout.
    5. **Lets go of Temporal.** `BridgeHolder.unregister_worker/1` drops
       the handle, and aborts and waits out any poll still on it — one
       the margin cut off is still parked in Core — so a stopped worker
       holds no dirty-IO scheduler thread. `[:hourglass, :worker, :stopped]` is emitted, with
       the stop's `duration` and the number of `abandoned_activities`
       stopped in step 4, and `drained: false` if step 4 came at the
       margin's end rather than when Core had drained.

  Stopping is therefore quick when nothing is running, and otherwise
  takes as long as the longest running activity, up to the grace (plus
  the moment Core takes to report the cancelled ones). `child_spec/1`
  gives the Worker a shutdown timeout of the grace plus fifteen seconds,
  so its supervisor waits for all of it.

  Workflow tasks are not cut off by the grace: evaluating one is quick
  and deterministic, so one in flight is completed in step 2. One that
  has still not been completed when the margin runs out (a completion
  stuck on the network, say) is lost with the handle, and the server
  retries it after the workflow task timeout (ten seconds by default).

  A Worker that is not stopped gracefully — killed outright, or a node
  that crashes — cannot do any of this: its activities' outcomes wait
  out their timeouts. `BridgeHolder` still drops a killed Worker's
  handle, so the queue can be served again.

  A Worker that stops because its inner Supervisor crashed has no poll
  loops left to drain with, so Core can hand out nothing more — its
  `WORKER_SHUTDOWN` cancels included. Its running activities still
  finish and report through the held handle; in place of steps 2 and 3
  it waits until none is running, up to the grace, and then goes on to
  step 4, which reports each one still running as failed by the
  shutdown. Either way each activity is reported within the grace (and
  the moment step 4 takes), never left to its start-to-close timeout.
  A workflow task in flight in this case is completed if its
  evaluation finishes in time, and otherwise retried by the server
  after the workflow task timeout.

  ## Children of the inner Supervisor (`:one_for_one`)

    1. `Hourglass.Worker.WorkflowPollLoop` — drives
       `BridgeHolder.poll_workflow_activation/1`; dispatches each
       activation to the shared
       `Hourglass.WorkflowEvaluator.DynamicSupervisor`.

    2. `Hourglass.Worker.ActivityPollLoop` — drives
       `BridgeHolder.poll_activity_task/1`; dispatches each task to
       the shared `Hourglass.ActivityExecutor.DynamicSupervisor`.

  Loops are independent — neither holds state the other depends on —
  so `:one_for_one` is the natural fit. Both are `:transient`: a
  graceful `:normal` exit (the bridge returned `:shutdown`) does not
  trigger a restart; only abnormal exits do.

  ## Why bridge ownership lives in this Worker (not Worker.Supervisor)

  Putting `register_worker` in `init/1` (rather than in
  `Worker.Supervisor.start_worker/1`) makes the OTP shape symmetric:
  the same process that allocated the handle also frees it on exit.
  Direct callers of `Worker.start_link/1` (typical in tests via
  `start_supervised/1`) get correct lifecycle without having to
  remember the bracket.

  ## Cascade-restart safety

  In-flight evaluator and executor Tasks live under shared
  Application-level DynSups
  (`Hourglass.WorkflowEvaluator.DynamicSupervisor`,
  `Hourglass.ActivityExecutor.DynamicSupervisor`), not under
  this Worker's tree. A Worker child crash never destroys those
  Tasks. They survive, finish their work, and ship completions via
  `BridgeHolder` (which they reach by name, not by holding a
  reference). If the handle is gone by the time one completes — a
  `BridgeHolder` restart — the Task sees
  `{:error, :worker_not_registered}` and Temporal retries the task
  after its timeout.

  ## Naming

  `start_link/1` registers the GenServer under
  `Hourglass.WorkerRegistry.via(task_queue)` for `via`-name
  reachability. The poll loops do not need per-task-queue names —
  they receive `task_queue` as an arg and call BridgeHolder with it.
  """

  use GenServer

  alias Hourglass.Bridge
  alias Hourglass.BridgeHolder
  alias Hourglass.NamespaceEnsurer
  alias Hourglass.Worker.ActivityPollLoop
  alias Hourglass.Worker.ClosedWorkflowWatch
  alias Hourglass.Worker.GracefulStop
  alias Hourglass.Worker.WorkflowPollLoop
  alias Hourglass.WorkerRegistry

  require Logger

  # A registration that could not reach Temporal is tried again this long
  # after, doubling with each failed attempt up to `@max_retry`.
  @first_retry 1_000
  @max_retry 30_000

  # How long a poll loop lets a handle that answers nothing but `:shutdown`
  # stand while its holder calls it `:active`, before telling the Worker (see
  # "Losing Temporal"). A recycle replaces the handle in the time `worker_new`
  # takes: Core connects and describes the namespace, each giving up after 30
  # seconds, so a minute at the very worst. Twice that is past any recycle.
  @handle_stuck_after 120_000

  @doc false
  @spec handle_stuck_after() :: pos_integer()
  def handle_stuck_after, do: @handle_stuck_after

  @doc false
  # A poll loop's answer to a `:shutdown` from a poll: `:done` if its handle is
  # draining or gone, else (the holder calls it `:active`: a recycle, we hope)
  # a brief pause and `{:retry, state}` with the loop's note of how long the
  # handle has answered nothing else. Past `:stuck_after` the Worker is told
  # (see "Losing Temporal"), and the count starts again.
  @spec poll_shutdown(%{
          holder: module(),
          task_queue: String.t(),
          stuck_after: pos_integer(),
          shutdown_since: integer() | nil
        }) :: :done | {:retry, map()}
  def poll_shutdown(%{holder: holder, task_queue: task_queue} = state) do
    case holder.handle_state(task_queue) do
      :active ->
        Process.sleep(50)
        {:retry, %{state | shutdown_since: shutdown_seen(state)}}

      _draining_or_none ->
        :done
    end
  end

  defp shutdown_seen(%{shutdown_since: nil}), do: now()

  defp shutdown_seen(%{shutdown_since: since} = state) do
    if now() - since > state.stuck_after do
      poll_failed(state.task_queue, %Bridge.Error{
        kind: :shutdown,
        detail:
          "the poll answered only :shutdown for #{state.stuck_after} ms " <>
            "on a handle its holder calls active"
      })

      now()
    else
      since
    end
  end

  defp now, do: System.monotonic_time(:millisecond)

  @type opts :: [
          task_queue: String.t(),
          namespace: String.t(),
          max_cached_workflows: pos_integer(),
          target_url: String.t(),
          max_outstanding_workflow_tasks: non_neg_integer(),
          max_outstanding_activities: non_neg_integer(),
          max_outstanding_local_activities: non_neg_integer(),
          graceful_shutdown_period: non_neg_integer(),
          closed_workflow_bound: pos_integer()
        ]

  @spec start_link(opts()) :: GenServer.on_start()
  def start_link(opts) do
    task_queue = Keyword.fetch!(opts, :task_queue)
    GenServer.start_link(__MODULE__, opts, name: WorkerRegistry.via(task_queue))
  end

  @doc """
  Child spec for a Worker. Its `:shutdown` is the grace
  (`:graceful_shutdown_period`) plus fifteen seconds, so a supervisor
  stopping it waits for the whole graceful stop (see "Graceful stop").
  """
  @spec child_spec(opts()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      type: :worker,
      restart: :permanent,
      shutdown: graceful_shutdown_period(opts) + GracefulStop.margins()
    }
  end

  @doc """
  The grace a Worker started with `opts` gives its running activities
  when it stops, in milliseconds: the `:graceful_shutdown_period`
  option, else `config :hourglass, Hourglass.Worker,
  graceful_shutdown_period: ms`, else 20 seconds. Raises
  `ArgumentError` unless it is a non-negative integer that fits in 32
  bits.
  """
  @spec graceful_shutdown_period(keyword()) :: non_neg_integer()
  defdelegate graceful_shutdown_period(opts), to: BridgeHolder

  @doc """
  Within how long a Worker started with `opts` ends an activity whose
  workflow run has closed, in milliseconds (see "Activities of a closed
  workflow"): the `:closed_workflow_bound` option, else `config
  :hourglass, Hourglass.Worker, closed_workflow_bound: ms`, else
  #{ClosedWorkflowWatch.default_bound()} ms. Raises `ArgumentError` unless it
  is an integer from #{ClosedWorkflowWatch.min_bound()} to
  #{ClosedWorkflowWatch.max_bound()}.
  """
  @spec closed_workflow_bound(keyword()) :: pos_integer()
  defdelegate closed_workflow_bound(opts), to: ClosedWorkflowWatch, as: :bound

  @doc false
  # A poll loop's report that a poll on the Worker's handle failed fatally
  # (see "Losing Temporal"). A cast, since the loop must not wait on a Worker
  # that is busy stopping; a Worker that is gone has nothing to be told.
  @spec poll_failed(String.t(), Bridge.Error.t()) :: :ok
  def poll_failed(task_queue, %Bridge.Error{} = error) when is_binary(task_queue) do
    task_queue
    |> WorkerRegistry.via()
    |> GenServer.cast({:poll_failed, error})
  end

  @doc """
  Returns the inner Supervisor pid for `task_queue`, primarily for
  test introspection (e.g. `Supervisor.which_children/1`).
  """
  @spec inner_supervisor(String.t()) :: pid()
  def inner_supervisor(task_queue) when is_binary(task_queue) do
    task_queue
    |> WorkerRegistry.via()
    |> GenServer.call(:inner_supervisor)
  end

  # ---------------------------------------------------------------------------
  # GenServer callbacks
  # ---------------------------------------------------------------------------

  # Whitelist of opts keys forwarded from `start_link/1` (set by
  # `WorkerLauncher` from `:hourglass, Hourglass.Worker` config) into
  # `BridgeHolder.register_worker/2` and ultimately the proto wire.
  # If a key isn't here, it's silently stripped — production app-config
  # values stop reaching the Rust worker. `:graceful_shutdown_period` is
  # not listed: `init/1` always passes it, resolved by
  # `graceful_shutdown_period/1`, so Core's grace is the one this Worker's
  # stop waits on.
  @register_opts_keys [
    :namespace,
    :max_cached_workflows,
    :target_url,
    :max_outstanding_workflow_tasks,
    :max_outstanding_activities,
    :max_outstanding_local_activities
  ]

  @doc false
  @spec __register_opts_keys__() :: [atom()]
  def __register_opts_keys__, do: @register_opts_keys

  @impl GenServer
  def init(opts) do
    Process.flag(:trap_exit, true)

    grace = graceful_shutdown_period(opts)

    state = %{
      task_queue: Keyword.fetch!(opts, :task_queue),
      opts: opts,
      bound: closed_workflow_bound(opts),
      graceful_shutdown_period: grace,
      register_opts:
        opts
        |> Keyword.take(@register_opts_keys)
        |> Keyword.put(:graceful_shutdown_period, grace),
      # Both nil until the Worker has registered (see "Starting").
      sup_pid: nil,
      watch_pid: nil,
      # Registration attempts that could not reach Temporal so far.
      failed_attempts: 0,
      # Whether it is registering again after Temporal was lost.
      lost?: false
    }

    case register(state) do
      {:error, reason} -> {:stop, reason}
      state -> {:ok, state}
    end
  end

  @impl GenServer
  def handle_call(:inner_supervisor, _from, %{sup_pid: sup_pid} = state) do
    {:reply, sup_pid, state}
  end

  # A poll loop's poll failed fatally: Core has shut its worker down, and the
  # handle will only ever answer `:shutdown`. Stop serving, and register again
  # for a handle that works, after the pause a first failed registration gets:
  # a Temporal that refuses every poll it is given would otherwise be
  # registered with, and refused, as fast as the two can go. Both loops may
  # report; a Worker not serving (`sup_pid` nil) has no loops to hear from.
  @impl GenServer
  def handle_cast({:poll_failed, error}, %{sup_pid: sup_pid} = state) when sup_pid != nil do
    Logger.error(
      "worker for task_queue=#{state.task_queue} lost Temporal: #{error.detail}; " <>
        "registering with Temporal again"
    )

    terminate(:poll_failed, state)
    discard_poll_failures()
    Process.send_after(self(), :register, @first_retry)
    {:noreply, %{state | sup_pid: nil, watch_pid: nil, failed_attempts: 0, lost?: true}}
  end

  def handle_cast({:poll_failed, _error}, state), do: {:noreply, state}

  # Another registration attempt, after one that could not reach Temporal.
  @impl GenServer
  def handle_info(:register, state) do
    case register(state) do
      {:error, reason} -> {:stop, reason, state}
      state -> {:noreply, state}
    end
  end

  # The inner Supervisor links to us. If it crashes we propagate
  # (let-it-crash); the parent DynamicSupervisor (Worker.Supervisor)
  # restarts this GenServer, which re-registers a fresh bridge handle
  # and starts a fresh inner Supervisor.
  def handle_info({:EXIT, sup_pid, reason}, %{sup_pid: sup_pid} = state) when sup_pid != nil do
    {:stop, reason, state}
  end

  # Likewise the closed-workflow watch, which links to us too.
  def handle_info({:EXIT, watch_pid, reason}, %{watch_pid: watch_pid} = state)
      when watch_pid != nil do
    {:stop, reason, state}
  end

  def handle_info(_msg, state), do: {:noreply, state}

  # The graceful stop: see the moduledoc's "Graceful stop". The
  # closed-workflow watch goes on ending the activities of closed runs while
  # the stop drains, and is stopped once the stop is done.
  @impl GenServer
  def terminate(_reason, %{sup_pid: nil}), do: :ok

  def terminate(_reason, %{task_queue: task_queue, sup_pid: sup_pid} = state) do
    GracefulStop.run(task_queue, sup_pid, state.graceful_shutdown_period)
    stop_closed_workflow_watch(state.watch_pid)
  end

  # ---------------------------------------------------------------------------
  # Internals
  # ---------------------------------------------------------------------------

  # The loops are gone, so no report of the failure just handled is still to
  # come: those already sent say nothing the Worker does not know.
  defp discard_poll_failures do
    receive do
      {:"$gen_cast", {:poll_failed, _error}} -> discard_poll_failures()
    after
      0 -> :ok
    end
  end

  # Register with Temporal and start serving. Returns the state serving, or
  # waiting to try again after an attempt that could not reach Temporal (see
  # "Starting"), or `{:error, reason}` for any other failure.
  defp register(state) do
    %{task_queue: task_queue} = state

    case BridgeHolder.register_worker(task_queue, state.register_opts) do
      :ok ->
        serve(state)

      {:error, %Bridge.Error{} = error} = failed ->
        if unreachable?(error, state), do: try_again(state, error), else: failed

      {:error, _reason} = failed ->
        failed
    end
  end

  # Temporal was not reached, or (while `Hourglass.NamespaceEnsurer` is still
  # trying to make it exist) did not know the Worker's namespace yet.
  defp unreachable?(%Bridge.Error{kind: :unreachable}, _state), do: true

  defp unreachable?(%Bridge.Error{kind: :namespace_not_found}, state) do
    state.register_opts
    |> Keyword.get(:namespace, Hourglass.Client.default_namespace())
    |> NamespaceEnsurer.ensuring?()
  end

  defp unreachable?(_error, _state), do: false

  defp try_again(state, error) do
    attempt = state.failed_attempts + 1
    retry_in = min(@first_retry * 2 ** (attempt - 1), @max_retry)

    :telemetry.execute(
      [:hourglass, :worker, :registration_failed],
      %{count: 1, attempt: attempt, retry_in: retry_in},
      %{failure_class: error.kind, task_queue: state.task_queue, detail: error.detail}
    )

    Logger.warning(
      "worker for task_queue=#{state.task_queue} could not register with Temporal " <>
        "(attempt #{attempt}, #{error.kind}): #{error.detail}; trying again in #{retry_in} ms"
    )

    Process.send_after(self(), :register, retry_in)
    %{state | failed_attempts: attempt}
  end

  # Start the closed-workflow watch and the poll loops. The watch starts
  # first: an activity asks it about its run before it starts.
  defp serve(state) do
    with {:ok, watch_pid} <-
           ClosedWorkflowWatch.start_link(state.task_queue, state.bound, state.opts),
         {:ok, sup_pid} <- start_inner_supervisor(state.task_queue) do
      log_serving(state)
      %{state | watch_pid: watch_pid, sup_pid: sup_pid, failed_attempts: 0, lost?: false}
    else
      {:error, _reason} = failed ->
        # Roll back the bridge allocation if the inner Supervisor or the
        # closed-workflow watch failed to start (either, started, is linked
        # to us and goes with us).
        _result = BridgeHolder.unregister_worker(state.task_queue)
        failed
    end
  end

  defp log_serving(%{lost?: true} = state) do
    Logger.info(
      "worker for task_queue=#{state.task_queue} is polling again after losing Temporal " <>
        "(#{state.failed_attempts} failed attempts to register)"
    )
  end

  defp log_serving(%{failed_attempts: attempts} = state) when attempts > 0 do
    Logger.info(
      "worker for task_queue=#{state.task_queue} registered with Temporal after " <>
        "#{attempts} failed attempts"
    )
  end

  defp log_serving(_state), do: :ok

  defp start_inner_supervisor(task_queue) do
    children = [
      {WorkflowPollLoop, [task_queue: task_queue]},
      {ActivityPollLoop, [task_queue: task_queue]}
    ]

    Supervisor.start_link(children, strategy: :one_for_one)
  end

  # A watch that crashed (and so stops this Worker) is already gone.
  defp stop_closed_workflow_watch(watch_pid) do
    GenServer.stop(watch_pid, :normal)
  catch
    :exit, _gone -> :ok
  end
end
