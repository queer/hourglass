defmodule Hourglass.ClientSchedulesTest do
  @moduledoc """
  Managing schedules through `Hourglass.Client`: the CreateScheduleRequest a
  schedule becomes (no cluster), and creating, ensuring, describing and
  deleting one against real Temporal. Every schedule a test creates is
  deleted when the test ends.
  """

  use ExUnit.Case, async: true

  alias Hourglass.Client
  alias Hourglass.Error
  alias Hourglass.TestSupport.ChildEcho
  alias Hourglass.TestSupport.Patience

  describe "build_schedule_request/4" do
    test "carries the cron strings, the workflow, its queue and id, and skips overlaps by default" do
      request =
        Client.build_schedule_request("nightly", ChildEcho, %{"n" => 1},
          cron: "@hourly",
          task_queue: "tq"
        )

      assert request.schedule_id == "nightly"
      assert request.schedule.spec.cron_string == ["@hourly"]
      assert request.schedule.policies.overlap_policy == :SCHEDULE_OVERLAP_POLICY_SKIP
      assert {:start_workflow, start} = request.schedule.action.action
      assert start.workflow_id == "nightly"
      assert start.workflow_type.name == "Elixir.Hourglass.TestSupport.ChildEcho"
      assert start.task_queue.name == "tq"
      assert [%{data: data}] = start.input.payloads
      assert Jason.decode!(data) == %{"n" => 1}
    end

    test "takes a list of cron strings, a workflow id and another overlap policy" do
      request =
        Client.build_schedule_request("s", ChildEcho, %{},
          cron: ["0 * * * *", "30 * * * *"],
          workflow_id: "wf",
          overlap: :buffer_one
        )

      assert request.schedule.spec.cron_string == ["0 * * * *", "30 * * * *"]
      assert request.schedule.policies.overlap_policy == :SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
      assert {:start_workflow, %{workflow_id: "wf"}} = request.schedule.action.action
    end

    test "requires :cron and refuses an unknown overlap policy" do
      assert_raise KeyError, fn -> Client.build_schedule_request("s", ChildEcho, %{}, []) end

      assert_raise ArgumentError, ~r/invalid :overlap/, fn ->
        Client.build_schedule_request("s", ChildEcho, %{}, cron: "@hourly", overlap: :sometimes)
      end
    end
  end

  describe "against Temporal" do
    @describetag :temporal

    setup do
      {:ok, client} = Patience.retry(fn -> Client.connect() end)
      id = "sched-#{UUIDv7.generate()}"
      on_exit(fn -> Client.delete_schedule(client, id) end)
      %{client: client, id: id}
    end

    test "a schedule created is described with its workflow, queue and policy", %{
      client: client,
      id: id
    } do
      assert :ok =
               Patience.retry(fn ->
                 Client.create_schedule(client, id, ChildEcho, %{"n" => 1},
                   cron: "@hourly",
                   task_queue: "tq-sched"
                 )
               end)

      assert {:ok, schedule} = Patience.retry(fn -> Client.describe_schedule(client, id) end)

      assert schedule == %{
               schedule_id: id,
               workflow_type: "Elixir.Hourglass.TestSupport.ChildEcho",
               workflow_id: id,
               task_queue: "tq-sched",
               overlap: :skip,
               paused: false
             }
    end

    test "creating one that exists is :schedule_exists; ensuring it is :ok and leaves it as it is",
         %{client: client, id: id} do
      :ok =
        Patience.retry(fn ->
          Client.create_schedule(client, id, ChildEcho, %{}, cron: "@hourly")
        end)

      assert {:error, %Error{reason: :schedule_exists}} =
               Client.create_schedule(client, id, ChildEcho, %{},
                 cron: "@daily",
                 overlap: :allow_all
               )

      assert :ok =
               Client.ensure_schedule(client, id, ChildEcho, %{},
                 cron: "@daily",
                 overlap: :allow_all
               )

      assert {:ok, %{overlap: :skip}} = Client.describe_schedule(client, id)
    end

    test "a deleted schedule, and one never created, are :not_found", %{client: client, id: id} do
      :ok =
        Patience.retry(fn ->
          Client.ensure_schedule(client, id, ChildEcho, %{}, cron: "@hourly")
        end)

      assert :ok = Client.delete_schedule(client, id)
      assert {:error, %Error{reason: :not_found}} = Client.describe_schedule(client, id)
      assert {:error, %Error{reason: :not_found}} = Client.delete_schedule(client, id)
    end
  end
end
