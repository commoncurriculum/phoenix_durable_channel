defmodule PhoenixDurableChannel.Stream.ThroughChannel do
  @callback epoch(socket :: Phoenix.Socket.t()) :: String.t()
end
