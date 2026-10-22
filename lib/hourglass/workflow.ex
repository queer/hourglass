# credo:disable-for-this-file Credo.Check.Refactor.ModuleDependencies
defmodule Hourglass.Workflow do
  @moduledoc """
  Workflow-side API. `use Hourglass.Workflow` declares the module is a
  workflow.

  ## Execution model

  Workflows execute via the pure-function `Hourglass.Workflow.Evaluator`.
  Each activation runs the workflow body inline on an ephemeral evaluator
  Task (spawned by `Hourglass.WorkflowEvaluator.DynamicSupervisor`)
  with state threaded through arguments. The Workflow API primitives
  consult a process-dict-keyed accumulator
  (`Hourglass.Workflow.CommandAccumulator`) and either return a
  resolved value or `throw` a sentinel that the evaluator catches.

  No GenServer. No `:persistent_term`. No `send + receive` suspension.

  Determinism comes from re-execution + sorted command_id ordering.

  ## Command identification

  Each command issued from workflow code is tagged with a **command_id**:
  a tuple `{child_index_path, local_seq}` where:

    * `child_index_path` is the lexicographic path identifying the issuing
      scope. The main workflow body has path `[]`. Direct async children
      get `[0]`, `[1]`, ... in the order `async/1` is called. Nested
      asyncs extend the path (e.g. `[1, 0]` is the first child of the
      second top-level child).
    * `local_seq` is a monotonic counter local to the issuing scope,
      incremented on each command.

  The evaluator accumulates commands by command_id, sorts by it at flush
  time (lexicographic `[]` < `[0]` < `[0,0]` < `[1]` < ...), and assigns
  monotonic global seqs in that deterministic order before sending to the
  SDK. This removes BEAM-scheduling non-determinism from the externally
  observable command sequence.
  """

  alias Hourglass.Activity
  alias Hourglass.Workflow.CommandAccumulator
  alias Hourglass.Workflow.Evaluator
  alias Hourglass.Workflow.Info

  defmacro __using__(opts) do
    input = Keyword.get(opts, :input, :map)
    output = Keyword.get(opts, :output, :map)
    signals_raw = Keyword.get(opts, :signals, %{})

    # signals_raw is a quoted map literal like {:%{}, _, [{:reply, {:__aliases__, _, [:Reply]}}]}.
    # We need to resolve each value alias at macro-expand time and store the
    # result as a map with STRING keys (to match inbound wire signal_name strings).
    signals_resolved =
      case signals_raw do
        {:%{}, _meta, pairs} ->
          Enum.map(pairs, fn {k, v_ast} -> {__normalize_signal_key__(k), v_ast} end)

        _other ->
          []
      end

    quote do
      @behaviour Hourglass.Workflow.Behaviour
      @before_compile Hourglass.Workflow

      @__workflow_input_type__ unquote(input)
      @__workflow_output_type__ unquote(output)

      def __workflow_input_type__, do: @__workflow_input_type__
      def __workflow_output_type__, do: @__workflow_output_type__

      def __workflow_signal_types__ do
        Map.new(unquote(signals_resolved))
      end

      import Hourglass.Workflow,
        only: [
          execute_activity: 2,
          execute_activity: 3,
          execute_activity!: 2,
          execute_activity!: 3,
          execute_child: 2,
          execute_child: 3,
          execute_child!: 2,
          execute_child!: 3,
          start_child: 3,
          async: 1,
          await: 1,
          await_all: 1,
          await_signal: 1,
          await_signal: 2,
          cancelled?: 0,
          continue_as_new: 1,
          fail: 2,
          fail: 3,
          info: 0,
          patched?: 1,
          uuid: 0,
          random: 1,
          sleep: 1
        ]
    end
  end

  @banned_mfa [
    {DateTime, :utc_now},
    {DateTime, :now},
    {NaiveDateTime, :utc_now},
    {NaiveDateTime, :local_now},
    {Date, :utc_today},
    {Time, :utc_now},
    {System, :system_time},
    {System, :os_time},
    {System, :monotonic_time},
    {Process, :sleep},
    {Process, :send_after},
    {:rand, :uniform},
    {:rand, :normal},
    {:crypto, :strong_rand_bytes},
    {:erlang, :now},
    {:erlang, :system_time},
    {:erlang, :monotonic_time},
    {:erlang, :unique_integer},
    {:os, :timestamp},
    {:os, :system_time}
  ]

  defmacro __before_compile__(env) do
    env.module
    |> Module.definitions_in()
    |> Enum.each(&__lint_definition__!(env, &1))

    :ok
  end

  @doc false
  @spec __normalize_signal_key__(atom() | binary() | term()) :: String.t()
  def __normalize_signal_key__(k) when is_atom(k), do: Atom.to_string(k)
  def __normalize_signal_key__(k) when is_binary(k), do: k
  def __normalize_signal_key__(k), do: to_string(k)

  @doc false
  @spec __lint_definition__!(Macro.Env.t(), {atom(), arity()}) :: :ok | nil
  def __lint_definition__!(env, {fun, arity}) do
    with {:v1, _meta, _kind, clauses} <- Module.get_definition(env.module, {fun, arity}) do
      Enum.each(clauses, &__lint_clause__!(&1, env))
    end
  end

  defp __lint_clause__!({_meta, _args, _guards, body}, env) do
    __lint_determinism__!(body, env)
  end

  @doc false
  @spec __lint_determinism__!(Macro.t(), Macro.Env.t()) :: Macro.t()
  def __lint_determinism__!(ast, env) do
    Macro.prewalk(ast, fn
      {{:., _dot_meta, [{:__aliases__, _alias_meta, parts}, fun]}, meta, _args} = node ->
        # Lints arbitrary user AST; the referenced module may not be a loaded
        # atom yet, so safe_concat/1 would raise. concat/1 is required here.
        # credo:disable-for-next-line Credo.Check.Warning.UnsafeToAtom
        __flag_if_banned__(Module.concat(parts), fun, meta, env)
        node

      {{:., _dot_meta, [mod, fun]}, meta, _args} = node when is_atom(mod) ->
        __flag_if_banned__(mod, fun, meta, env)
        node

      node ->
        node
    end)
  end

  @doc false
  @spec __flag_if_banned__(module(), atom(), keyword(), Macro.Env.t()) :: nil
  def __flag_if_banned__(mod, fun, meta, env) do
    if {mod, fun} in @banned_mfa do
      raise CompileError,
        file: env.file,
        line: meta[:line] || env.line,
        description:
          "non-deterministic call #{inspect(mod)}.#{fun} is not allowed in a workflow " <>
            "(determinism: workflow code replays). Move the side effect into an activity, " <>
            "or use Hourglass.Workflow.uuid/0 / random/1 for RNG-shaped needs."
    end
  end

  @spec sleep(non_neg_integer() | {atom(), non_neg_integer()}) :: :ok
  def sleep(duration) do
    ms = __duration_ms__(duration)
    command_id = CommandAccumulator.next_command_id()
    :fired = Evaluator.suspend_or_resolve(command_id, {:start_timer, %{duration_ms: ms}})
    :ok
  end

  @doc """
  Block (suspend) the workflow until a signal named `name` has arrived, then
  return its decoded payload.

  Signals are inbound `signal_workflow` activation jobs. The Nth call to
  `await_signal(name)` in a re-execution consumes `signals[name][N]` (0-based).
  The call counter resets at the start of every activation (via
  `CommandAccumulator.init/0`) so each re-execution of the workflow body
  deterministically re-consumes the same buffered signals.

  When called with `timeout: duration`, races the signal against a durable
  timer. Returns `{:ok, payload}` if the signal arrives first, or `:timeout`
  if the timer fires first. The timer command_id is allocated unconditionally
  every activation to preserve deterministic seq assignment.

  **Known limitation**: if a completion is not acknowledged by the server and
  the identical activation is redelivered after the signal has already been
  persisted to `state.signals`, the signal would be appended a second time
  (signals lack a seq-based idempotency key). Normal incremental and full-replay
  paths are correct.
  """
  @spec await_signal(String.t() | atom()) :: term()
  @spec await_signal(String.t() | atom(), keyword()) :: term() | {:ok, term()} | :timeout
  # credo:disable-for-next-line Credo.Check.Refactor.ABCSize
  def await_signal(name, opts \\ []) do
    state =
      CommandAccumulator.evaluator_state() ||
        raise "Hourglass.Workflow.await_signal/1 called outside a workflow evaluator"

    # Normalize name to a string for buffer lookup (buffer is keyed by wire signal_name string)
    name_str = to_string(name)

    case Keyword.fetch(opts, :timeout) do
      :error ->
        # Unbounded wait — original behavior: bare payload or suspend.
        k = CommandAccumulator.next_signal_index(name_str)
        buffered = Map.get(state.signals, name_str, [])

        if k < length(buffered) do
          cast_signal(state, name_str, Enum.at(buffered, k))
        else
          throw(:hourglass_temporal_suspend)
        end

      {:ok, dur} ->
        # Bounded wait — race a timer against the signal.
        # ALWAYS allocate the timer command_id FIRST (determinism: subsequent
        # command_ids must not shift between activations depending on signal presence).
        ms = __duration_ms__(dur)
        timer_id = CommandAccumulator.next_command_id()
        timer_status = Evaluator.peek_command(timer_id, {:start_timer, %{duration_ms: ms}})

        k = CommandAccumulator.next_signal_index(name_str)
        buffered = Map.get(state.signals, name_str, [])

        cond do
          k < length(buffered) ->
            {:ok, cast_signal(state, name_str, Enum.at(buffered, k))}

          timer_status == {:resolved, :fired} ->
            :timeout

          true ->
            throw(:hourglass_temporal_suspend)
        end
    end
  end

  # Cast the signal payload through the declared schema if present; otherwise
  # return the raw decoded value.
  #
  # `Code.ensure_loaded?/1` for `resolve_retry_policy/2`'s reason exactly: a
  # bare `function_exported?/3` reports a module the VM has not loaded as
  # declaring nothing, and here that means a signal payload delivered RAW
  # instead of cast through its declared schema. Reaching this with the
  # workflow module unloaded ought to be impossible — the module's own body is
  # what is executing — but "ought to be impossible" is all the retry-policy
  # site had going for it too, and a wrong answer here is indistinguishable
  # from a workflow that declared no signals at all.
  defp cast_signal(state, name_str, raw) do
    schema =
      if Code.ensure_loaded?(state.workflow_module) and
           function_exported?(state.workflow_module, :__workflow_signal_types__, 0) do
        Map.get(state.workflow_module.__workflow_signal_types__(), name_str)
      end

    if schema do
      Hourglass.Codec.cast!(schema, raw)
    else
      raw
    end
  end

  @doc """
  Returns `true` if a `cancel_workflow` activation job has been delivered to
  this workflow run, `false` otherwise.

  Non-blocking cooperative cancellation: the workflow checks `cancelled?/0` at
  safe points and decides what to do (e.g. skip remaining work and complete
  gracefully). The flag is set during job ingestion and persists across
  activations once set — once a cancel arrives it stays `true`.

  The answer belongs to the activation being evaluated, not to the call site:
  the body re-executes from the top on every activation, so a check that
  answered `false` before the cancel arrived answers `true` when the body
  re-runs after it — which is what lets a body blocked on an await notice the
  cancel at all. It is replay-safe: a replay delivers the cancel at the same
  place in the history, and a run Core evicts and replays rebuilds the flag
  from that history alone, so every activation answers exactly as it did in
  the original execution.
  """
  @spec cancelled?() :: boolean()
  def cancelled? do
    state =
      CommandAccumulator.evaluator_state() ||
        raise "Hourglass.Workflow.cancelled?/0 called outside a workflow evaluator"

    state.cancel_requested
  end

  # The set of patch ids THIS EXECUTION'S OWN HISTORY records, as Core has
  # reported them via `notify_has_patch` activation jobs.
  #
  # Internal: the answer a patch primitive is built from, not a workflow-facing
  # API. It is a fact about one execution's history — two runs of the same
  # workflow on the same worker at the same instant hold different sets — so
  # nothing here consults the deployed code, a module attribute or config.
  #
  # Raises if called outside a workflow evaluator.
  @doc false
  @spec __notified_patches__() :: %{optional(String.t()) => true}
  def __notified_patches__ do
    state =
      CommandAccumulator.evaluator_state() ||
        raise "Hourglass.Workflow.__notified_patches__/0 called outside a workflow evaluator"

    state.notified_patches
  end

  @doc false
  @spec __duration_ms__(non_neg_integer() | {atom(), non_neg_integer()}) :: non_neg_integer()
  def __duration_ms__(ms) when is_integer(ms) and ms >= 0, do: ms
  def __duration_ms__({:ms, n}), do: n
  def __duration_ms__({:sec, n}), do: n * 1_000
  def __duration_ms__({:min, n}), do: n * 60_000
  def __duration_ms__({:hour, n}), do: n * 3_600_000
  def __duration_ms__({:day, n}), do: n * 86_400_000

  @doc """
  Per-activation workflow context.

  Returns a `%Info{}` carrying the workflow's `workflow_id`, `run_id` + `task_queue`.
  Reads from the evaluator state stamped on the process dict by
  `Hourglass.Workflow.Evaluator` before it runs the body. Raises if no
  evaluator is active on the calling process — `info/0` is only
  meaningful inside a workflow body during evaluation.
  """
  @spec info() :: Info.t()
  def info do
    case CommandAccumulator.evaluator_state() do
      nil ->
        raise "Hourglass.Workflow.info/0 called outside a workflow evaluator"

      state ->
        %Info{workflow_id: state.workflow_id, run_id: state.run_id, task_queue: state.task_queue}
    end
  end

  # ---------------------------------------------------------------------------
  # Public API (callable only from inside an evaluator-hosted Task)
  # ---------------------------------------------------------------------------

  @spec execute_activity(module(), term()) :: {:ok, term()} | {:error, term()}
  @spec execute_activity(module(), term(), keyword()) :: {:ok, term()} | {:error, term()}
  def execute_activity(module, input, opts \\ []) do
    resolved = Keyword.put(opts, :retry_policy, resolve_retry_policy(module, opts))
    dumped = Hourglass.Codec.dump(module.__activity_input_type__(), input)

    case issue_activity_command(
           {:execute_activity, %{module: module, args: dumped, options: resolved}}
         ) do
      {:ok, decoded} -> {:ok, Hourglass.Codec.cast!(module.__activity_output_type__(), decoded)}
      {:error, _reason} = err -> err
    end
  end

  @spec execute_activity!(module(), term()) :: term()
  @spec execute_activity!(module(), term(), keyword()) :: term()
  def execute_activity!(module, input, opts \\ []) do
    case execute_activity(module, input, opts) do
      {:ok, value} -> value
      {:error, failure} -> raise Hourglass.ActivityError, activity: module, reason: failure
    end
  end

  @doc """
  Start a child workflow and await its result.

  Returns `{:ok, result}` with the child's output cast through its declared
  `__workflow_output_type__/0`, or `{:error, reason}` where reason is one of:

    * `{:start_failed, cause}` — the child could not be started. `cause` is
      normally a `Coresdk.ChildWorkflow.StartChildWorkflowExecutionFailedCause`
      atom — in practice
      `:START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS`,
      the only non-unspecified value that enum defines. A start resolution whose
      shape this SDK does not recognise (e.g. a variant added by a newer Core)
      surfaces as `{:unknown_child_start_resolution, raw}` instead, so match
      defensively rather than assuming `is_atom(cause)`.
      Kept distinct from a run failure on purpose: an "already exists" against a
      pinned singleton `:id` is usually expected rather than a fault.
    * `%Temporal.Api.Failure.V1.Failure{}` — the child started and its run failed.
    * `{:cancelled, failure}` — the child was cancelled.

  ## Options

    * `:id` — the child's workflow id. Defaults to a deterministic derivation
      from `{run_id, command_id}`. Pin it for singleton/dedup semantics (pair
      with `workflow_id_reuse_policy: :reject_duplicate`). A random nonce or a
      timestamp is **illegal** here — workflow bodies must be deterministic; use
      `uuid/0` if you want a readable-and-unique id.
    * `:task_queue` — defaults to the parent's task queue.
    * `:parent_close_policy` — `:terminate` (default) | `:abandon` | `:request_cancel`.
    * `:workflow_id_reuse_policy` — `:allow_duplicate` (default) |
      `:allow_duplicate_failed_only` | `:reject_duplicate` | `:terminate_if_running`.
    * `:workflow_execution_timeout` / `:workflow_run_timeout` /
      `:workflow_task_timeout` — millisecond integers.
    * `:retry_policy` — same keyword shape as activities.

  Fan out with the ordinary scopes — no child-specific machinery needed:

      urls
      |> Enum.map(fn u -> async(fn -> execute_child!(Ingest, %{"url" => u}) end) end)
      |> await_all()
  """
  @spec execute_child(module(), term()) :: {:ok, term()} | {:error, term()}
  @spec execute_child(module(), term(), keyword()) :: {:ok, term()} | {:error, term()}
  def execute_child(module, input, opts \\ []) do
    {peeked, _workflow_id} = issue_child_command(module, input, opts)

    case peeked do
      # Issued but not started yet, or started but still running: in both cases
      # the result isn't in, so stop cleanly and ship the accumulated commands.
      :pending ->
        throw(:hourglass_temporal_suspend)

      {:started, _run_id} ->
        throw(:hourglass_temporal_suspend)

      {:started, _run_id, {:ok, raw}} ->
        {:ok, Hourglass.Codec.cast!(module.__workflow_output_type__(), raw)}

      {:started, _run_id, {:error, failure}} ->
        {:error, failure}

      {:start_failed, cause} ->
        {:error, {:start_failed, cause}}

      {:start_cancelled, failure} ->
        {:error, {:cancelled, failure}}
    end
  end

  @doc """
  `execute_child/3` that raises `Hourglass.ChildWorkflowError` instead of
  returning `{:error, reason}`. Mirrors `execute_activity!/3`.

  Note a raise inside a workflow body is a **workflow-task failure** (the run
  parks and the server retries the task) — it is not a way to author a business
  failure. Return `execute_child/3`'s `{:error, _}` and decide what to do with
  it instead: retry your own logic, complete with a value describing the
  outcome, or call `fail/2,3` to end the run as genuinely failed.
  """
  @spec execute_child!(module(), term()) :: term()
  @spec execute_child!(module(), term(), keyword()) :: term()
  def execute_child!(module, input, opts \\ []) do
    case execute_child(module, input, opts) do
      {:ok, value} -> value
      {:error, reason} -> raise Hourglass.ChildWorkflowError, workflow: module, reason: reason
    end
  end

  @doc """
  Start a child workflow **without** awaiting its result. Suspends only until the
  child has started, then returns its `Hourglass.WorkflowHandle`.

  `:parent_close_policy` is **required** — no default. Temporal's default is
  TERMINATE, meaning a parent that completes right after a naive fire-and-forget
  would silently kill the child mid-flight: no error, no result, just half-done
  work. Both policies are legitimate for a detached child (an explorer wants
  `:abandon`; a parent orchestrating a cancellable batch may want `:terminate`),
  so this refuses to guess. Every other option matches `execute_child/3`.

      {:ok, handle} = start_child(Ingest, %{"url" => url}, parent_close_policy: :abandon)

  The returned value is an ordinary `Hourglass.WorkflowHandle` naming the child's
  `id` and `run_id` — useful for logging, or for returning out of the workflow so
  **client** code can later `Hourglass.result/2` / `signal/3` / `cancel/2` it.

  What you must not do is call those client functions from *inside* a workflow
  body: they poll and perform network IO, which would break replay determinism.
  That restriction is about where you call them from, not about this handle.
  Acting on a running child from within its parent arrives with the deferred
  cancel/signal work.
  """
  @spec start_child(module(), term(), keyword()) ::
          {:ok, Hourglass.WorkflowHandle.t()} | {:error, term()}
  def start_child(module, input, opts) do
    Keyword.has_key?(opts, :parent_close_policy) ||
      raise ArgumentError,
            "start_child/3 requires :parent_close_policy (:terminate | :abandon | :request_cancel). " <>
              "A detached child is killed when its parent closes unless you say otherwise, " <>
              "so there is no safe default to guess."

    {peeked, workflow_id} = issue_child_command(module, input, opts)

    case peeked do
      # Only the START phase is awaited — a running child is already a success
      # here, and a finished one is no different: the result is never consumed.
      :pending ->
        throw(:hourglass_temporal_suspend)

      {:started, run_id} ->
        {:ok, %Hourglass.WorkflowHandle{id: workflow_id, run_id: run_id}}

      {:started, run_id, _result} ->
        {:ok, %Hourglass.WorkflowHandle{id: workflow_id, run_id: run_id}}

      {:start_failed, cause} ->
        {:error, {:start_failed, cause}}

      {:start_cancelled, failure} ->
        {:error, {:cancelled, failure}}
    end
  end

  # Allocate the command_id, resolve the child's workflow id, dump the input, and
  # peek both resolution phases. Shared by execute_child/3 and start_child/3 —
  # they differ only in which phase they stop at. Returns the workflow_id
  # alongside the peek result because `start_child/3` needs it for the handle.
  @spec issue_child_command(module(), term(), keyword()) :: {term(), String.t()}
  defp issue_child_command(module, input, opts) do
    command_id = CommandAccumulator.next_command_id()
    workflow_id = child_workflow_id(opts, command_id)
    dumped = Hourglass.Codec.dump(module.__workflow_input_type__(), input)

    peeked =
      Evaluator.peek_child(
        command_id,
        {:start_child, %{module: module, args: dumped, options: opts, workflow_id: workflow_id}}
      )

    {peeked, workflow_id}
  end

  # A child's workflow id must be deterministic across re-execution. Deriving from
  # the run_id (not the parent's workflow_id + seq) is what makes it survive
  # continue_as_new: seq restarts at 1 on each run, and continue_as_new begins a
  # fresh run under the SAME workflow id, so a seq-derived id would collide with
  # the previous generation's child. Every generation gets a fresh run_id.
  defp child_workflow_id(opts, command_id) do
    case Keyword.fetch(opts, :id) do
      {:ok, id} when is_binary(id) ->
        id

      {:ok, other} ->
        raise ArgumentError,
              "invalid :id #{inspect(other)}; expected a binary workflow id " <>
                "(or omit :id to let one be derived)"

      :error ->
        state =
          CommandAccumulator.evaluator_state() ||
            raise "Hourglass.Workflow child primitives called outside a workflow evaluator"

        Evaluator.derive_child_id(state.run_id, command_id)
    end
  end

  @doc """
  Spawn an asynchronous workflow scope.

  `async/1` runs `fun.()` inline within a child-path scope, swallowing any
  suspend sentinel so sibling asyncs can also contribute commands. The
  returned tag is opaque — pass it back to `await/1`.

  The externally observable command_id sequence is governed by
  `child_index_path ++ [child_index]`.
  """
  @spec async((-> any())) :: {:hourglass_temporal_async, term()}
  def async(fun) when is_function(fun, 0) do
    frame = CommandAccumulator.enter_async_child()

    promise =
      try do
        {:done, fun.()}
      catch
        :throw, :hourglass_temporal_suspend -> :suspended
        kind, reason -> {:raised, kind, reason, __STACKTRACE__}
      after
        CommandAccumulator.exit_async_child(frame)
      end

    {:hourglass_temporal_async, promise}
  end

  @doc """
  Await the result of an `async/1` scope. Returns the value the function
  returned, or raises / rethrows if the scope failed.

  Awaiting a scope whose body suspended (because it issued a command
  without a resolved result) re-throws the suspend sentinel — so the
  parent stops cleanly and the activation ships its accumulated
  commands.
  """
  @spec await({:hourglass_temporal_async, term()}) :: term()
  def await({:hourglass_temporal_async, {:done, result}}), do: result
  def await({:hourglass_temporal_async, :suspended}), do: throw(:hourglass_temporal_suspend)

  def await({:hourglass_temporal_async, {:raised, kind, reason, stacktrace}}),
    do: :erlang.raise(kind, reason, stacktrace)

  @doc """
  Join a list of `async/1` scopes, returning their values in order.

  Equivalent to mapping `await/1` over the list. If any scope has not yet
  resolved (i.e. it suspended waiting for a command result), `await/1`
  re-throws the suspend sentinel and the activation ships its accumulated
  commands — correct fan-out behaviour.
  """
  @spec await_all([{:hourglass_temporal_async, term()}]) :: [term()]
  def await_all(scopes) when is_list(scopes), do: Enum.map(scopes, &await/1)

  @doc """
  Terminal: stops the workflow body and emits a `ContinueAsNewWorkflowExecution`
  command carrying the serialised `input`. The Temporal server starts a new
  run of the same workflow type with fresh history, passing `input` as the
  initial argument.

  Raises if called outside a workflow evaluator.
  """
  @spec continue_as_new(term()) :: no_return()
  def continue_as_new(input) do
    state =
      CommandAccumulator.evaluator_state() ||
        raise "Hourglass.Workflow.continue_as_new/1 called outside a workflow evaluator"

    dumped = Hourglass.Codec.dump(state.workflow_module.__workflow_input_type__(), input)
    throw({:hourglass_temporal_continue_as_new, dumped})
  end

  @doc """
  Terminal: ends the workflow run as genuinely failed. Emits Temporal's own
  `FailWorkflowExecution` command — inside a *successful* activation
  completion, alongside `complete_workflow_execution` in the same command
  oneof — so the server marks the run `Failed` and does not retry it. This is
  the deliberate counterpart to an uncaught raise: a raise still **parks**
  the workflow as a workflow-task failure (the server redelivers the task
  forever; nothing here changes that path). Call `fail/2,3` only when you
  mean the run to end, terminally, right now.

  `type` and `message` are both required — a caller needs something to
  branch on (`type`) as well as something to read (`message`); pass only a
  message and there is nothing structured left for a caller to act on.
  `:details` (a JSON-encodable map, default `nil`) carries structured
  context. `:non_retryable` (default `true`) is meaningful only if the
  workflow was started with a Temporal-level retry policy — pass `false` to
  let such a policy start a fresh run.

  Like every workflow primitive, what decides a failure must be derivable
  from workflow-visible state (activity results, signals, input) rather than
  from a wall clock or other hidden input — the same determinism the
  compile-time lint and `Hourglass.Check.WorkflowDeterminism` already
  enforce elsewhere in the body. `fail/2,3` does not itself consult any
  non-deterministic source; it only packages the arguments its caller
  computed.

      case execute_activity(Parse, input) do
        {:ok, result} -> {:ok, result}
        {:error, reason} -> fail("ParseFailed", "could not parse document", details: %{reason: inspect(reason)})
      end

  Raises if called outside a workflow evaluator.
  """
  @spec fail(String.t(), String.t()) :: no_return()
  @spec fail(String.t(), String.t(), keyword()) :: no_return()
  def fail(type, message, opts \\ [])
      when is_binary(type) and is_binary(message) and is_list(opts) do
    CommandAccumulator.evaluator_state() ||
      raise "Hourglass.Workflow.fail/2,3 called outside a workflow evaluator"

    failure_data = %{
      type: type,
      message: message,
      details: Keyword.get(opts, :details),
      non_retryable: Keyword.get(opts, :non_retryable, true)
    }

    throw({:hourglass_temporal_fail, failure_data})
  end

  @doc """
  Ask whether **this execution's own history** records the patch `patch_id`,
  so a workflow body can change while executions started under the old body
  are still running.

      def run(input) do
        if patched?(:validate_before_write) do
          execute_activity!(Validate, input)
        end

        execute_activity!(Write, input)
      end

  An execution that reaches this call for the first time under the new body
  answers `true`, records a patch marker in its history, and takes the new
  branch. An execution replaying a history written before the patch existed
  answers `false` and takes the old one — and keeps answering `false` for the
  rest of its life, including after it has caught up and is running live.
  Without that, changing a long-running workflow's body wedges every
  in-flight execution on `[TMPRL1100] Nondeterminism error` and leaves it
  reporting `Running` while it retries the same failing task forever.

  Two executions of the same workflow, on the same worker, at the same
  instant, will answer differently if their histories differ. That is the
  point: the answer is a fact about the execution, never about the deployed
  code, so nothing here reads a module attribute or config.

  ## Choosing a patch id

  The id is yours — an atom or a string, the two spelled the same way (`:x`
  and `"x"` are one patch). It has to be **unique within the workflow** and
  **stable forever after**: it is the name under which the decision is
  written into history, so renaming it in a later deploy makes every
  execution that recorded the old name answer `false` again and take the old
  branch. Nothing polices uniqueness, because nothing can tell a reused id
  from a deliberately shared one, and a false refusal would be worse than the
  collision. An empty id is refused — that names no patch at all.

  ## What it is not

  This is a **command**, ordered with timers, activities and child workflows.
  Its position in the body decides where the marker lands in the sequence, so
  it must be reached on the same path on every re-execution — do not call it
  from inside a branch whose condition can itself change between activations.

  `deprecate_patch` — Temporal's companion for retiring a patch once no
  execution predates it — is deliberately not offered yet.

  Raises if called outside a workflow evaluator, or if `patch_id` is not a
  non-empty atom or string.
  """
  @spec patched?(atom() | String.t()) :: boolean()
  def patched?(patch_id) when is_atom(patch_id) or is_binary(patch_id) do
    patch_id
    |> to_string()
    |> ask_patch()
  end

  def patched?(patch_id) do
    raise ArgumentError, "invalid patch id #{inspect(patch_id)}; expected an atom or a binary"
  end

  defp ask_patch("") do
    raise ArgumentError,
          "Hourglass.Workflow.patched?/1 needs a patch id; got an empty one. " <>
            "The id is written into the execution's history as the name of this " <>
            "decision, so it has to name something."
  end

  defp ask_patch(id) do
    state =
      CommandAccumulator.evaluator_state() ||
        raise "Hourglass.Workflow.patched?/1 called outside a workflow evaluator"

    # Allocated on EVERY call, before anything is decided, so the command_ids
    # that follow in this scope sit at the same positions whether the patch is
    # taken or skipped. A skipped patch still costs the wire nothing: nothing
    # is accumulated under this id, so no global seq is assigned to it and the
    # commands are the pre-patch body's byte for byte.
    command_id = CommandAccumulator.next_command_id()

    case CommandAccumulator.patch_answer(id) do
      # Already decided — on an earlier activation of this run, or an earlier
      # call in this one. Held rather than re-derived: `state.replaying` has
      # flipped by the time an execution catches up with its history, and
      # re-deriving from it there would switch branches mid-execution.
      {:ok, answer} ->
        answer

      # First time this run has been asked. Core has told us, via
      # `notify_has_patch`, every patch the history being replayed records;
      # anything not in that set is recorded only if this activation is not a
      # replay, i.e. if the execution is reaching this point for real.
      :error ->
        decide_patch(id, command_id, notified?(id) or not state.replaying)
    end
  end

  defp notified?(id), do: Map.has_key?(__notified_patches__(), id)

  defp decide_patch(id, command_id, answer) do
    if answer do
      CommandAccumulator.append_command(command_id, {:set_patch_marker, %{patch_id: id}})
    end

    CommandAccumulator.put_patch_answer(id, answer)
    answer
  end

  @spec uuid() :: String.t()
  def uuid, do: synchronous_command({:uuid, %{}})

  @spec random(pos_integer()) :: non_neg_integer()
  def random(max), do: synchronous_command({:random, %{max: max}})

  # ---------------------------------------------------------------------------
  # Retry-policy resolution
  #
  # Merges the activity module's `__activity_retry_policy__/0` (declared via
  # `use Hourglass.Activity, retry: [...]`) with any per-call
  # `retry_policy:` option, validating the override against the call-site
  # allowlist before merging.
  #
  # Override allowlist (call site can tune QUANTITY only):
  #   :max_attempts, :initial_interval, :backoff_coefficient, :max_interval
  #
  # Override denylist (raises ArgumentError):
  #   :retryable_error_types, :non_retryable_error_types
  #
  # Per the "classifier owns eligibility, override tunes quantity" decision:
  # retry-eligibility per-error-shape comes from
  # `Hourglass.Activity.RetryClassifier` via
  # `Failure.application_failure_info.non_retryable` (populated by
  # ActivityRunner). Allowing a call-site override of
  # `(non_)retryable_error_types` would shadow the classifier in
  # unexpected ways.
  #
  # For cross-task-queue routed activities (sidecar case where the activity is
  # named by string/atom rather than module ref), the module default isn't
  # available; we use the library default retry policy plus the per-call
  # override.
  #
  # ## The module must be LOADED before it is asked what it declares
  #
  # `function_exported?/3` reads the module's export table, and a module the
  # VM has not loaded yet has none — so it answers `false` for a declaration
  # that is right there in the source. Under `:interactive` code loading
  # (every `mix` invocation: `mix test`, `mix coffee.serve`) modules load on
  # first CALL, and naming one in `execute_activity/3` is not a call. So on a
  # fresh worker every activity module is unloaded, this branch fell through
  # to `Activity.default_retry_policy()` — `[max_attempts: 1]`, no retry —
  # and the policy the activity declared never reached Temporal at all.
  #
  # That is not a near-miss: it was measured against a live worker with the
  # whole application started, and ALL FIVE activity modules sampled resolved
  # to `[max_attempts: 1]`. The Temporal history of the run that found it
  # records `attempt: 1` and `retry_state: MAXIMUM_ATTEMPTS_REACHED` on an
  # activity declaring `max_attempts: 0` (unlimited), whose refusal its own
  # classifier had ruled RETRYABLE. A transient condition designed to heal by
  # retry killed the run on first sight.
  #
  # It is a load-order lottery rather than a constant, which is why it read as
  # a rare flake: the first schedule of an activity in a VM gets no retry, and
  # every schedule after the activity has once RUN gets the declared policy —
  # the run itself being what loads the module. The line below this branch
  # (`module.__activity_input_type__/0`) is that load, one line too late.
  #
  # It also made the resolved policy differ between an original execution and
  # a replay in a warmer VM. `Code.ensure_loaded?/1` is idempotent and decides
  # on the code path rather than on VM history, so the resolved policy is now
  # a function of the declaration alone.
  # ---------------------------------------------------------------------------

  @allowed_override_keys [
    :max_attempts,
    :initial_interval,
    :backoff_coefficient,
    :max_interval
  ]

  @disallowed_override_keys [
    :retryable_error_types,
    :non_retryable_error_types
  ]

  @doc false
  @spec resolve_retry_policy(module() | atom() | String.t(), keyword()) :: keyword()
  def resolve_retry_policy(activity_module, opts) when is_atom(activity_module) do
    default =
      if declares_retry_policy?(activity_module) do
        activity_module.__activity_retry_policy__()
      else
        Activity.default_retry_policy()
      end

    override = Keyword.get(opts, :retry_policy, [])
    validate_override!(override)
    Keyword.merge(default, override)
  end

  def resolve_retry_policy(_string_activity_name, opts) do
    override = Keyword.get(opts, :retry_policy, [])
    validate_override!(override)
    Keyword.merge(Activity.default_retry_policy(), override)
  end

  # `Code.ensure_loaded?/1` FIRST — see the section above for what a bare
  # `function_exported?/3` here silently did to every declared retry policy.
  # It is a no-op for an already-loaded module and stays `false` for a name
  # that is an atom but not a module, so the string/atom sidecar clause above
  # keeps answering the library default.
  defp declares_retry_policy?(activity_module) do
    Code.ensure_loaded?(activity_module) and
      function_exported?(activity_module, :__activity_retry_policy__, 0)
  end

  defp validate_override!(override) when is_list(override) do
    Enum.each(override, fn
      {key, _value} when key in @allowed_override_keys ->
        :ok

      {key, _value} when key in @disallowed_override_keys ->
        raise ArgumentError, """
        retry_policy override key #{inspect(key)} is not allowed at the call site.

        The classifier (Hourglass.Activity.RetryClassifier) owns retry
        eligibility for known error shapes. Per-call retry_policy can only
        tune QUANTITY (#{inspect(@allowed_override_keys)}).
        """

      {key, _value} ->
        raise ArgumentError,
              "unknown retry_policy override key #{inspect(key)}. " <>
                "Allowed: #{inspect(@allowed_override_keys)}"

      other ->
        raise ArgumentError,
              "retry_policy override must be a keyword list, got entry: #{inspect(other)}"
    end)
  end

  defp validate_override!(other) do
    raise ArgumentError,
          "retry_policy override must be a keyword list, got: #{inspect(other)}"
  end

  # ---------------------------------------------------------------------------
  # Internal helpers — issue commands into the active evaluator.
  # ---------------------------------------------------------------------------

  defp issue_activity_command(command) do
    command_id = CommandAccumulator.next_command_id()
    Evaluator.suspend_or_resolve(command_id, command)
  end

  defp synchronous_command(command) do
    command_id = CommandAccumulator.next_command_id()
    Evaluator.synchronous(command_id, command)
  end
end
