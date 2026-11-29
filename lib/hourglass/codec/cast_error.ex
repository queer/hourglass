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
