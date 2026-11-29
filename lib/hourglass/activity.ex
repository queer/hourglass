defmodule Hourglass.Activity do
  @moduledoc """
  Activity-side `use` macro. Activities are plain Elixir modules —
  no determinism constraint. Each activity module implements
  `execute(input)` and is dispatched by the runner based on its
  module name (the activity_type). The runner calls `execute/1` with
  the deserialized input.

  ## Activity context

  Inside `execute/1`, an activity body can call `info/0` to read the
  per-dispatch context — `workflow_id`, `run_id`, `activity_id`,
  `attempt` — populated by `Hourglass.ActivityRunner` from the
  inbound `Coresdk.ActivityTask.Start`. `attempt/0` is a thin
  delegate that returns just the attempt count. Both raise when
  called outside an active dispatch.

  `try_info/0` is the non-raising sibling: returns the same struct
  inside an activity dispatch, `nil` outside.

  See `info/0` for field details and the `(run_id, activity_id)`
  retry-stability guarantee.

  ## Options

  `use Hourglass.Activity, input: X, output: Y, retry: [...]`
  declares input and output schemas and the module-default Temporal
  RetryPolicy applied by `Hourglass.ActivityRunner` when an activity
  returns `{:error, _}` or raises and the
  `Hourglass.Activity.RetryClassifier` classifies the failure
  as `:retryable`.

  * `:input` — a `Hourglass.Schema` module or scalar atom (e.g.
    `:map`, `:string`). Default: `:map`.
  * `:output` — a `Hourglass.Schema` module or scalar atom.
    Default: `:map`.
  * `:retry` — keyword list of retry policy options (optional).
  * `:ends_on_cancel_request` — `true` to have a cancel requested of the
    activity's workflow end the activity, as its workflow closing does
    (see "Ending on a cancel request" below). Default: `false`.

  Allowed retry keys (mirror Temporal's `RetryPolicy` proto fields):

    * `:max_attempts` — non-negative integer. `0` means "unlimited"
      per Temporal's spec; positive values cap retries. Default: `1`
      (no retry).
    * `:initial_interval` — milliseconds before the first retry.
    * `:backoff_coefficient` — float `>= 1.0` controlling exponential
      backoff growth.
    * `:max_interval` — millisecond cap on the backoff interval.

  Disallowed keys: `:retryable_error_types` and
  `:non_retryable_error_types`. The classifier owns eligibility (which
  error shapes retry); the policy only controls quantity (how many
  times + how fast). Mixing both controls would let an activity
  silently widen retry eligibility around the classifier's audited
  taxonomy.

  Compile-time validation raises `CompileError` for unknown keys,
  for `:max_attempts < 0`, and for `:backoff_coefficient < 1.0`.

  ## Default policy

  Activities that omit `:retry` get
  `default_retry_policy/0` — `[max_attempts: 1]` (no retry). Retry is
  opt-in: the policy plus a `:retryable` classification are both
  required for the runner to retry.

  ## Ending on a cancel request

  Temporal ends no activity when a cancel is requested of its workflow:
  the request is only a request, and the workflow's body decides what to
  do about it. So by default an activity runs on, and only its workflow
  closing ends it (`Hourglass.Worker`, "Activities of a closed
  workflow"). An activity declared with `ends_on_cancel_request: true`
  is ended by the request itself, as by its workflow closing:

    * if the request comes before it starts, `execute/1` is never
      called;
    * if it is running, `heartbeat/0` answers `:cancel`, and
      `heartbeat!/0` raises `Hourglass.Activity.Cancelled` with reason
      `:workflow_cancel_requested`; one still running half the
      closed-workflow bound later is killed. If its run closes
      meanwhile, it is told `:workflow_closed` from then on.

  Learning that a cancel was *requested* needs Temporal server 1.27.1 or
  later (1.27.0 is not to be used on SQL persistence): the Worker reads
  it from `workflow_extended_info.cancel_requested` in the server's
  `DescribeWorkflowExecution` answer, which older servers do not
  return. On such a server a requested cancel is not seen at all, and
  the activity is ended only once its run closes, as an activity that
  has not opted in is.

  Either way, a workflow still running sees the activity fail, not
  retryably, with type `"WorkflowCancelRequested"`: Temporal refuses a
  cancellation of an activity whose cancel the workflow did not request,
  and the activity would otherwise wait out its timeout.

  ## Example

      defmodule MyApp.Activities.Download do
        use Hourglass.Activity,
          input: MyApp.Download.Args,
          output: MyApp.Download.Result,
          retry: [
            max_attempts: 5,
            initial_interval: 1_000,
            backoff_coefficient: 2.0,
            max_interval: 30_000
          ]

        @impl true
        def execute(%MyApp.Download.Args{url: url}), do: do_fetch(url)
      end
  """

  @allowed_retry_policy_keys [
    :max_attempts,
    :initial_interval,
    :backoff_coefficient,
    :max_interval
  ]

  @disallowed_retry_policy_keys [
    :retryable_error_types,
    :non_retryable_error_types
  ]

  @doc """
  Default retry policy for activities that don't specify one.

  The default is "no retry" (`max_attempts: 1`). Activities that
  genuinely need retries opt in via `use Hourglass.Activity,
  retry: [...]`.

  The classifier still owns eligibility — even if `max_attempts` is
  set, the runner only retries when the classifier returns
  `:retryable`.
  """
  @spec default_retry_policy() :: keyword()
  def default_retry_policy, do: [max_attempts: 1]

  @doc """
  Returns the per-dispatch context as a `Hourglass.Activity.Info`
  struct. Fields: `workflow_id`, `run_id`, `activity_id`, `attempt`,
  `task_token`, `task_queue`.

  Read from a process-dictionary key (`{Hourglass.Activity, :info}`)
  that `Hourglass.ActivityRunner` sets immediately before each dispatch
  and clears (via `try ... after`) immediately after. Calling outside
  an active activity dispatch raises — there is no meaningful context
  outside that scope.

  The `(run_id, activity_id)` pair is stable across retries of the
  same activity invocation.
  """
  @spec info() :: Hourglass.Activity.Info.t()
  def info do
    Process.get({__MODULE__, :info}) ||
      raise "Hourglass.Activity.info/0 called outside an activity dispatch"
  end

  @doc """
  Non-raising variant of `info/0`: returns the per-dispatch
  `Hourglass.Activity.Info` struct inside an activity dispatch,
  `nil` outside.
  """
  @spec try_info() :: Hourglass.Activity.Info.t() | nil
  def try_info, do: Process.get({__MODULE__, :info})

  @doc """
  Returns the current attempt count for the running activity (1-based).

  `attempt` is `1` on the first dispatch, `2` on the first retry, and
  so on — Temporal Server increments the count per retry. Delegates
  to `info/0`; raises if called outside an active activity dispatch.
  """
  @spec attempt() :: pos_integer()
  def attempt, do: info().attempt

  @doc """
  Record a liveness heartbeat for the currently-running activity and report whether the activity
  has been cancelled. Resets the activity's `heartbeat_timeout` at Temporal. Best-effort and
  side-effect-free on the activity body:

    * Outside an activity dispatch (or before `task_token` is populated) it is a `:ok` no-op.
    * Emits a `[:hourglass, :activity, :heartbeat]` telemetry event (observability + test hook).
    * Swallows a BridgeHolder `:exit` (holder absent or mid-recycle) — a heartbeat must never
      crash or fail the activity.

  Returns `:cancel` iff the activity has been cancelled: by Core (heartbeat timeout, server-side
  cancellation, or its worker stopping and the grace running out — see `Hourglass.Worker`'s
  "Graceful stop"), whose Cancel task the runner marks in `CancelRegistry`; or by its worker,
  once its workflow run has closed (`Hourglass.Worker`'s "Activities of a closed workflow"). Long
  activities check the return at their heartbeat points and stop cleanly; or use `heartbeat!/0`.

  Liveness only: no `details` payload (Hourglass does not surface heartbeat details on retry).
  """
  @spec heartbeat() :: :ok | :cancel
  defdelegate heartbeat, to: Hourglass.Activity.Heartbeat

  @doc """
  A ref with which another process can heartbeat on behalf of the
  activity this process is running (`heartbeat/1`): call it inside the
  activity, and hand the ref to, say, a process linked to the activity
  that heartbeats while the activity's own process is busy. Returns
  `nil` outside an activity dispatch.

      def execute(args) do
        ref = Hourglass.Activity.heartbeat_ref()
        beating = spawn_link(fn -> keep_beating(ref) end)

        try do
          do_the_work(args)
        after
          Process.unlink(beating)
          Process.exit(beating, :kill)
        end
      end

      defp keep_beating(ref) do
        if Hourglass.Activity.heartbeat(ref) != :ended do
          Process.sleep(1_000)
          keep_beating(ref)
        end
      end

  The ref names one dispatch (one attempt) of the activity, and stays
  correct for as long as that dispatch runs: through a recycle of the
  worker's bridge handle its heartbeats still reach Temporal, through
  the handle that handed the activity out. It cannot outlive it — once
  the dispatch is over, `heartbeat/1` sends nothing and returns `:ended`
  — and it never heartbeats for a later attempt.
  """
  @spec heartbeat_ref() :: Hourglass.Activity.HeartbeatRef.t() | nil
  defdelegate heartbeat_ref, to: Hourglass.Activity.Heartbeat

  @doc """
  Heartbeat on behalf of the activity `ref` names (`heartbeat_ref/0`),
  from any process. Returns what `heartbeat/0` would in the activity's
  own process — `:ok`, or `:cancel` once the activity has been cancelled
  — or `:ended`, sending nothing, once that dispatch of the activity is
  over.

  A `:cancel` here only informs: the activity's own process stops when it
  next calls `heartbeat!/0` (or acts on `heartbeat/0`'s `:cancel`), which
  is what reports its cancellation. Raising `Hourglass.Activity.Cancelled`
  in another process reports nothing, so there is no `heartbeat!/1`.
  """
  @spec heartbeat(Hourglass.Activity.HeartbeatRef.t()) :: :ok | :cancel | :ended
  defdelegate heartbeat(ref), to: Hourglass.Activity.Heartbeat

  @doc """
  Like `heartbeat/0`, but RAISES `Hourglass.Activity.Cancelled` when the activity has been
  cancelled (instead of returning `:cancel`), with reason `:workflow_closed` when its workflow run
  has closed (whatever cancel Temporal Core sent it, before or after), `:workflow_cancel_requested` when it opted in
  to ending on a cancel request (see "Ending on a cancel request") and one was requested of its
  workflow, and `:cancel_requested` otherwise. The runner turns the raise into a Temporal
  Cancellation completion. Use in activity bodies that want automatic unwinding at the next
  heartbeat; the body needs no other change.
  """
  @spec heartbeat!() :: :ok
  defdelegate heartbeat!, to: Hourglass.Activity.Heartbeat

  defmacro __using__(opts) do
    input_raw = Keyword.get(opts, :input, :map)
    output_raw = Keyword.get(opts, :output, :map)

    input = Macro.expand(input_raw, __CALLER__)
    output = Macro.expand(output_raw, __CALLER__)

    retry = Keyword.get(opts, :retry) || default_retry_policy()
    ends_on_cancel_request = Keyword.get(opts, :ends_on_cancel_request, false)

    __validate_retry_policy__(retry, __CALLER__)

    unless is_boolean(ends_on_cancel_request) do
      raise CompileError,
        file: __CALLER__.file,
        line: __CALLER__.line,
        description:
          "use Hourglass.Activity, ends_on_cancel_request: ... must be a boolean, " <>
            "got: #{inspect(ends_on_cancel_request)}"
    end

    quote do
      @behaviour Hourglass.Activity.Behaviour

      @doc false
      def __activity_input_type__, do: unquote(Macro.escape(input))

      @doc false
      def __activity_output_type__, do: unquote(Macro.escape(output))

      @doc false
      def __activity_retry_policy__, do: unquote(Macro.escape(retry))

      @doc false
      def __activity_ends_on_cancel_request__, do: unquote(ends_on_cancel_request)

      defoverridable __activity_retry_policy__: 0
    end
  end

  @doc false
  @spec __validate_retry_policy__(term(), Macro.Env.t()) :: :ok
  def __validate_retry_policy__(retry_policy, caller) do
    unless Keyword.keyword?(retry_policy) do
      raise CompileError,
        file: caller.file,
        line: caller.line,
        description:
          "use Hourglass.Activity, retry: ... must be a keyword list, " <>
            "got: #{inspect(retry_policy)}"
    end

    Enum.each(retry_policy, fn {key, value} ->
      validate_key!(key, caller)
      validate_value!(key, value, caller)
    end)

    :ok
  end

  defp validate_key!(key, caller) when key in @disallowed_retry_policy_keys do
    raise CompileError,
      file: caller.file,
      line: caller.line,
      description:
        "retry key #{inspect(key)} is not allowed in `use Hourglass.Activity`. " <>
          "Eligibility (which error shapes retry) is owned by " <>
          "Hourglass.Activity.RetryClassifier; the policy only controls quantity. " <>
          "Allowed keys: #{inspect(@allowed_retry_policy_keys)}"
  end

  defp validate_key!(key, _caller) when key in @allowed_retry_policy_keys, do: :ok

  defp validate_key!(key, caller) do
    raise CompileError,
      file: caller.file,
      line: caller.line,
      description:
        "unknown retry key #{inspect(key)} in `use Hourglass.Activity`. " <>
          "Allowed keys: #{inspect(@allowed_retry_policy_keys)}"
  end

  defp validate_value!(:max_attempts, value, _caller) when is_integer(value) and value >= 0,
    do: :ok

  defp validate_value!(:max_attempts, value, caller) do
    raise CompileError,
      file: caller.file,
      line: caller.line,
      description:
        "retry :max_attempts must be a non-negative integer (0 = unlimited per Temporal " <>
          "spec), got: #{inspect(value)}"
  end

  defp validate_value!(:initial_interval, value, _caller)
       when is_integer(value) and value >= 0,
       do: :ok

  defp validate_value!(:initial_interval, value, caller) do
    raise CompileError,
      file: caller.file,
      line: caller.line,
      description:
        "retry :initial_interval must be a non-negative integer (milliseconds), " <>
          "got: #{inspect(value)}"
  end

  defp validate_value!(:backoff_coefficient, value, _caller)
       when (is_float(value) or is_integer(value)) and value >= 1,
       do: :ok

  defp validate_value!(:backoff_coefficient, value, caller) do
    raise CompileError,
      file: caller.file,
      line: caller.line,
      description: "retry :backoff_coefficient must be a number >= 1.0, got: #{inspect(value)}"
  end

  defp validate_value!(:max_interval, value, _caller) when is_integer(value) and value >= 0,
    do: :ok

  defp validate_value!(:max_interval, value, caller) do
    raise CompileError,
      file: caller.file,
      line: caller.line,
      description:
        "retry :max_interval must be a non-negative integer (milliseconds), " <>
          "got: #{inspect(value)}"
  end
end
