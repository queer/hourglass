defmodule Hourglass.Test.WireError do
  @moduledoc "Fixture for a host's own cast-error struct that implements `Jason.Encoder`."
  @derive Jason.Encoder
  defstruct [:type, :path, :problem]
end
