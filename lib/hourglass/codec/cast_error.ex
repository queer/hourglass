defmodule Hourglass.Codec.CastError do
  @moduledoc """
  Raised by `Hourglass.Codec.cast!/2` when a payload does not cast.

  The exception carries the failure as data, so a caller can `rescue` it by
  module and read the reason without parsing the message:

    * `:type` — the type the payload was cast against: a scalar atom
      (`:integer`, `:map`, …) or a module implementing `Hourglass.Codec`.
    * `:reason` — the reason exactly as `Hourglass.Codec.cast/2` returned it in
      `{:error, reason}`. For a schema module this is whatever its `cast/1`
      returns (often an `Ecto.Changeset` or a struct of your own); for a scalar
      it is `{:invalid, type, raw}`.

  Workflow code that calls `execute_activity/2,3` sees this exception when an
  activity's result does not cast against its declared output type:

      try do
        execute_activity(MyApp.Charge, input)
      rescue
        e in Hourglass.Codec.CastError ->
          fail("BadActivityOutput", "charge result did not cast", details: e.reason)
      end

  ## In an activity failure

  When an activity's *input* does not cast on the worker, the activity's
  failure carries the same two facts as data. The attempt fails with type
  `"CastError"`, non-retryable (the body never ran and the payload would fail
  the same way again), with this exception's message, and its details are

      %{"type" => "Elixir.MyApp.Charge.Input", "reason" => reason}

  `"type"` is `Atom.to_string/1` of `:type` (`"integer"` for a scalar).
  `"reason"` is `:reason` itself when it is JSON-encodable, so a struct of
  your own that implements `Jason.Encoder` (`@derive Jason.Encoder`) arrives
  as its string-keyed map and you rebuild it from there; any other reason
  arrives as its `inspect/1` text. Workflow code reads them with
  `Hourglass.Failure.details/1` on the `{:error, failure}` that
  `execute_activity/2,3` returns. Core delivers that failure wrapped
  (`message: "Activity task failed"`); the `"CastError"` application failure,
  with its `type`, `non_retryable: true` and message, is its `cause`, and
  `Hourglass.Failure.details/1` looks through the wrapper.

  The reason a host type returns is recorded in the workflow's history as it
  is, in full, whenever it is JSON-encodable. A host's `cast/1` should return
  a reason that names the field and the problem rather than one that carries
  the payload.

  This is not an `ArgumentError`; code that rescued `ArgumentError` around
  `cast!/2` must rescue this module instead.
  """
  defexception [:type, :reason]

  @type t :: %__MODULE__{type: Hourglass.Codec.type(), reason: term()}

  @impl Exception
  def message(%__MODULE__{type: type, reason: reason}) do
    "Hourglass.Codec.cast!/2 failed for #{inspect(type)}: #{inspect(reason)}"
  end
end
