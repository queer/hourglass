defmodule Hourglass.Codec do
  @moduledoc """
  The typed-payload boundary for Hourglass workflow/activity I/O.

  A **type** is either a module implementing this behaviour (typically via
  `use Hourglass.Schema`) or one of the built-in scalar atoms:
  `:string`, `:integer`, `:float`, `:boolean`, `:map`, `:any`.

  `cast/2` turns a JSON-decoded term (string-keyed maps, primitives) into a
  validated value; `dump/2` turns a value into a JSON-encodable term. These
  are the functions the workflow/activity entry wrappers call at the wire
  boundary.

  `cast!/2` is the raising form; it raises `Hourglass.Codec.CastError`, which
  carries the type and the reason as fields. The SDK calls it on an activity's
  result inside workflow code (so workflow code can rescue `CastError`), and on a
  workflow's input and signals. An activity's input is cast in the activity
  runner with `cast/2`: a failure there fails the attempt, non-retryably, with
  the type and reason as details (`Hourglass.Codec.CastError`).
  """

  @type scalar :: :string | :integer | :float | :boolean | :map | :any
  @type type :: module() | scalar()

  @doc """
  Cast a JSON-decoded term into a validated value, or an error.

  The error reason may be any term (an `Ecto.Changeset`, a struct of your own
  describing the bad field, …); `cast!/2` hands it back unchanged in
  `Hourglass.Codec.CastError`.
  """
  @callback cast(term()) :: {:ok, term()} | {:error, term()}

  @doc "Serialize a value to a JSON-encodable term."
  @callback dump(term()) :: term()

  @scalars [:string, :integer, :float, :boolean, :map, :any]

  @doc "Cast a JSON-decoded `raw` term against `type`."
  @spec cast(type(), term()) :: {:ok, term()} | {:error, term()}
  def cast(type, raw) when type in @scalars, do: cast_scalar(type, raw)
  def cast(module, raw) when is_atom(module), do: module.cast(raw)

  @doc """
  Like `cast/2` but returns the value or raises on error.

  Raises `Hourglass.Codec.CastError` when `cast/2` returns `{:error, reason}`;
  the exception's `:type` is `type` and its `:reason` is `reason`, unchanged.
  It is not an `ArgumentError`.
  """
  @spec cast!(type(), term()) :: term()
  def cast!(type, raw) do
    case cast(type, raw) do
      {:ok, value} ->
        value

      {:error, reason} ->
        raise Hourglass.Codec.CastError, type: type, reason: reason
    end
  end

  @doc "Dump `value` to a JSON-encodable term according to `type`."
  @spec dump(type(), term()) :: term()
  def dump(type, value) when type in @scalars, do: value
  def dump(module, value) when is_atom(module), do: module.dump(value)

  defp cast_scalar(:any, raw), do: {:ok, raw}
  defp cast_scalar(:map, raw) when is_map(raw), do: {:ok, raw}
  defp cast_scalar(:map, raw), do: {:error, {:invalid, :map, raw}}

  defp cast_scalar(type, raw) do
    case Ecto.Type.cast(type, raw) do
      {:ok, value} -> {:ok, value}
      _error -> {:error, {:invalid, type, raw}}
    end
  end
end
