defmodule Hourglass.Failure do
  @moduledoc """
  Shared encoding for Temporal's `ApplicationFailureInfo`-flavoured
  `Temporal.Api.Failure.V1.Failure` proto.

  Temporal does not distinguish an activity's application failure from a
  workflow's: both travel as a `Failure` whose `failure_info` oneof carries an
  `ApplicationFailureInfo{type:, non_retryable:, details:}`. This module is
  the one place that shape gets built, so `Hourglass.ActivityRunner`
  (activity failures, via `Hourglass.Activity.RetryClassifier`'s verdict) and
  `Hourglass.Workflow.Evaluator` (a workflow body's own terminal failure, via
  `Hourglass.Workflow.fail/2,3`) encode it identically rather than
  maintaining two copies that could drift.
  """

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Api.Common.V1.Payloads
  alias Temporal.Api.Failure.V1.ApplicationFailureInfo
  alias Temporal.Api.Failure.V1.Failure

  @typedoc """
  The classifier/author-supplied shape this module encodes. `details`, when
  present, must be JSON-encodable (falls back to `inspect/1` otherwise).
  """
  @type application_failure :: %{
          type: String.t(),
          message: String.t(),
          details: map() | nil,
          non_retryable: boolean()
        }

  @doc """
  Build a `%Temporal.Api.Failure.V1.Failure{}` carrying an
  `ApplicationFailureInfo` from `application_failure()`.
  """
  @spec application_failure(application_failure()) :: Failure.t()
  def application_failure(%{
        type: type,
        message: message,
        details: details,
        non_retryable: non_retryable
      }) do
    application_info = %ApplicationFailureInfo{
      type: type,
      non_retryable: non_retryable,
      details: encode_details(details)
    }

    %Failure{
      message: message,
      source: type,
      failure_info: {:application_failure_info, application_info}
    }
  end

  @doc """
  The `details` of the application failure inside `failure`, decoded.

  Core delivers a failed activity to workflow code wrapped: the
  `{:error, failure}` of `execute_activity/2,3` is a failure of Core's own
  (`message: "Activity task failed"`, an `ActivityFailureInfo`) whose `cause`
  is the application failure the worker reported, with its `type`,
  `non_retryable` and `details`. This function walks `failure` and its
  `cause` chain and decodes the details of the first
  `ApplicationFailureInfo` it meets. It returns:

    * the decoded term, a string-keyed map when the failure was built here,
      when that failure's details are a json/plain payload;
    * `nil` when there is no application failure in the chain, it has no
      details, they are in another encoding, or they are not valid JSON.

  `execute_activity/2,3` can also return `{:error, {:cancelled, failure}}`,
  `{:error, :backoff}` and `{:error, :no_result}`; match the failure itself:

      case execute_activity(MyApp.Charge, input) do
        {:ok, value} ->
          value

        {:error, %Temporal.Api.Failure.V1.Failure{} = failure} ->
          Hourglass.Failure.details(failure)
          #=> %{"type" => "Elixir.MyApp.Charge.Input", "reason" => %{...}}

        {:error, other} ->
          other
      end
  """
  @spec details(Failure.t()) :: term() | nil
  def details(%Failure{
        failure_info: {:application_failure_info, %ApplicationFailureInfo{} = info}
      }),
      do: decode_details(info.details)

  def details(%Failure{cause: %Failure{} = cause}), do: details(cause)
  def details(%Failure{}), do: nil

  defp decode_details(%Payloads{
         payloads: [%Payload{metadata: %{"encoding" => "json/plain"}, data: data} | _rest]
       }) do
    case Jason.decode(data) do
      {:ok, details} -> details
      {:error, _error} -> nil
    end
  end

  defp decode_details(_other), do: nil

  # `details` is `ApplicationFailureInfo.details :: Payloads`. A non-nil
  # details map is encoded as a single json/plain Payload so downstream
  # consumers (history inspectors, replay tooling) can decode it. Nil → no
  # Payloads at all. Unencodable maps fall back to inspect to preserve at
  # least a textual trail.
  @spec encode_details(map() | nil) :: Payloads.t() | nil
  defp encode_details(nil), do: nil

  defp encode_details(details) when is_map(details) do
    data =
      case Jason.encode(details) do
        {:ok, json} -> json
        {:error, _reason} -> Jason.encode!(%{inspect: inspect(details)})
      end

    payload = %Payload{metadata: %{"encoding" => "json/plain"}, data: data}
    %Payloads{payloads: [payload]}
  end
end
