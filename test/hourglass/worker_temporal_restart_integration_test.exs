defmodule Hourglass.WorkerTemporalRestartIntegrationTest do
  @moduledoc """
  A worker that is polling when Temporal restarts polls again once Temporal
  is usable, with nothing restarted by hand: its workflows go on being
  executed, it says it lost Temporal and that it is back, and a restart
  leaves no poller, process or dirty-IO thread behind.

  Temporal's restart is the real one: the compose stack's container
  (`compose.yaml`) is restarted with the container CLI. Coming back up, the
  server answers a poll in flight with a refusal ("task queue name cannot
  start with reserved prefix /_sys/"), which Core, as it documents, takes as
  fatal to the worker it came on: it shuts down, and every poll after it
  returns `:shutdown` for good.

  `async: false`: it takes Temporal away from every other test while it
  restarts.
  """

  use ExUnit.Case, async: false
  use Hourglass.Test.UseRealTemporalBackend

  import ExUnit.CaptureLog

  alias Hourglass.TestSupport.EchoWorkflow
  alias Hourglass.TestSupport.Patience
  alias Hourglass.TestSupport.WorkerProbes

  @moduletag :temporal
  @moduletag :integration
  @moduletag timeout: Patience.test_timeout(16)

  @restarts 3

  setup do
    await_temporal!()
    :ok
  end

  test "repeated Temporal restarts leave the worker polling, and leak nothing" do
    queue = "restart-#{System.unique_integer([:positive])}"
    {:ok, _worker} = Patience.start_worker(task_queue: queue)
    assert_executes!(queue)

    polls = length(WorkerProbes.parked_polls())
    processes = :erlang.system_info(:process_count)

    for _restart <- 1..@restarts do
      restart_temporal!()
      assert_executes!(queue)
    end

    # One workflow poll and one activity poll, as before the restarts.
    WorkerProbes.poll_until("the worker's polls to be the only ones parked", fn ->
      length(WorkerProbes.parked_polls()) == polls
    end)

    assert :erlang.system_info(:process_count) - processes < 20
    serving = Hourglass.Worker.inner_supervisor(queue)
    assert length(Supervisor.which_children(serving)) == 2
  end

  # What the poll loops do when Core shuts the worker down on a refused poll,
  # told to the worker directly: a restart refuses a poll only some of the
  # time, and nothing else Temporal can be made to refuse a poll with does so
  # every time.
  test "a worker told its poll failed says so, and registers again, as the same process" do
    queue = "lost-#{System.unique_integer([:positive])}"
    worker = Patience.start_worker!(task_queue: queue)
    polls = length(WorkerProbes.parked_polls())
    error = %Hourglass.Bridge.Error{kind: :tonic_error, detail: "refused, for the test"}

    {serving, log} =
      with_log(fn ->
        before = Hourglass.Worker.inner_supervisor(queue)

        # Both loops report, as they do.
        for _loop <- 1..2, do: Hourglass.Worker.poll_failed(queue, error)

        WorkerProbes.poll_until("the worker to serve again", fn ->
          serving = Hourglass.Worker.inner_supervisor(queue)
          serving != nil and serving != before
        end)

        Hourglass.Worker.inner_supervisor(queue)
      end)

    assert log =~ "worker for task_queue=#{queue} lost Temporal: refused, for the test"
    assert log =~ "worker for task_queue=#{queue} is polling again after losing Temporal"
    name = Hourglass.WorkerRegistry.via(queue)
    assert GenServer.whereis(name) == worker

    # The second report was dropped, not taken for a second loss.
    assert Hourglass.Worker.inner_supervisor(queue) == serving

    WorkerProbes.poll_until("the polls to be as many as before", fn ->
      length(WorkerProbes.parked_polls()) == polls
    end)

    assert_executes!(queue)
  end

  # A workflow started now is executed by the worker. The poll that was in
  # flight when Temporal restarted is the one it refuses, up to a minute after
  # the restart, so it can take that long; and a Temporal that exited, as the
  # stack's does when it joins its ring too slowly, has to be started again
  # and come up first.
  defp assert_executes!(queue) do
    id = "restart-#{UUIDv7.generate()}"
    deadline = System.monotonic_time(:millisecond) + 2 * Patience.ms()

    handle = start(id, queue, deadline)
    assert {:ok, %{"echoed" => %{"nonce" => ^id}}} = result(handle, deadline)
  end

  # Start the workflow `id`, again while a Temporal that has only just restarted
  # says it cannot serve yet. One it answers "already started" did start: only
  # the answer was lost.
  defp start(id, queue, deadline) do
    started =
      Patience.start(
        fn -> Hourglass.start(EchoWorkflow, %{"nonce" => id}, id: id, task_queue: queue) end,
        id
      )

    case started do
      {:ok, handle} ->
        handle

      {:error, %Hourglass.Error{reason: :already_started}} ->
        id

      {:error, %Hourglass.Error{reason: :rpc_error}} = error ->
        if System.monotonic_time(:millisecond) < deadline do
          start_temporal()
          Process.sleep(500)
          start(id, queue, deadline)
        else
          flunk("could not start #{id}: #{inspect(error)}")
        end
    end
  end

  # The result of `handle`, asked for again while the client's own connection to
  # a Temporal that has just restarted is still being reset.
  defp result(handle, deadline) do
    case Hourglass.result(handle, timeout: Patience.ms()) do
      {:error, %Hourglass.Error{reason: :rpc_error}} = error ->
        if System.monotonic_time(:millisecond) < deadline do
          start_temporal()
          Process.sleep(500)
          result(handle, deadline)
        else
          error
        end

      other ->
        other
    end
  end

  # Restart the compose stack's Temporal, and return once it answers. The
  # stack's Temporal has no restart policy, and one that joins its ring too
  # slowly after a restart exits (a server that did not come back, whatever
  # the worker does): it is started again, as a human or a supervisor would.
  defp restart_temporal! do
    assert {_out, 0} = container(["restart", container_name()])
    await_temporal!()
  end

  defp await_temporal! do
    WorkerProbes.poll_until("Temporal to answer", fn ->
      health = [
        "exec",
        container_name(),
        "tctl",
        "--address",
        "localhost:7233",
        "cluster",
        "health"
      ]

      match?({_out, 0}, container(health)) or not_up()
    end)
  end

  # Start the container if it is not running; a running one is left alone.
  defp start_temporal, do: container(["start", container_name()])

  defp not_up do
    _started = start_temporal()
    false
  end

  defp container(args) do
    cli = System.get_env("HOURGLASS_CONTAINER_CLI", "podman")
    System.cmd(cli, args, env: [], stderr_to_stdout: true)
  end

  defp container_name, do: System.get_env("HOURGLASS_TEMPORAL_CONTAINER", "hourglass-temporal")
end
