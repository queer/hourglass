defmodule Hourglass.FailureTest do
  use ExUnit.Case, async: true

  alias Hourglass.Failure
  alias Temporal.Api.Failure.V1.Failure, as: FailureProto

  defp application_failure(details) do
    Failure.application_failure(%{
      type: "Boom",
      message: "boom",
      details: details,
      non_retryable: true
    })
  end

  # What Core delivers for a failed activity: its own ActivityFailureInfo
  # failure with the worker's failure as `cause`.
  defp wrapped(cause) do
    %FailureProto{
      message: "Activity task failed",
      failure_info:
        {:activity_failure_info, %Temporal.Api.Failure.V1.ActivityFailureInfo{activity_id: "1"}},
      cause: cause
    }
  end

  defp with_payload(details, fun) do
    failure = application_failure(details)
    {:application_failure_info, info} = failure.failure_info
    payloads = %{info.details | payloads: Enum.map(info.details.payloads, fun)}

    %{failure | failure_info: {:application_failure_info, %{info | details: payloads}}}
  end

  describe "details/1" do
    test "returns the details map an application failure was built with" do
      failure = application_failure(%{"stage" => "decompose", "n" => 2})

      assert Failure.details(failure) == %{"stage" => "decompose", "n" => 2}
    end

    test "is nil when the failure has no details" do
      failure = application_failure(nil)

      assert Failure.details(failure) == nil
    end

    test "finds the application failure in the cause of the failure Core delivers for an activity" do
      failure = wrapped(application_failure(%{"stage" => "decompose"}))

      assert Failure.details(failure) == %{"stage" => "decompose"}
    end

    test "takes the first application failure of the chain" do
      inner = application_failure(%{"which" => "inner"})
      outer = application_failure(%{"which" => "outer"})

      failure = wrapped(%{outer | cause: inner})

      assert Failure.details(failure) == %{"which" => "outer"}
    end

    test "is nil when no failure in the chain is an application failure" do
      failure = wrapped(%FailureProto{message: "timed out"})

      assert Failure.details(failure) == nil
    end

    test "is nil when the payload is not JSON" do
      failure = with_payload(%{"a" => 1}, &%{&1 | data: "{not json"})

      assert Failure.details(failure) == nil
    end

    test "is nil when the payload is in another encoding" do
      failure = with_payload(%{"a" => 1}, &%{&1 | metadata: %{"encoding" => "binary/plain"}})

      assert Failure.details(failure) == nil
    end

    test "is nil for a failure that is not an application failure" do
      assert Failure.details(%FailureProto{message: "timed out"}) == nil
    end
  end
end
