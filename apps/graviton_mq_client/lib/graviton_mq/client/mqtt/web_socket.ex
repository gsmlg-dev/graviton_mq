defmodule GravitonMQ.Client.MQTT.WebSocket do
  @moduledoc false
  alias GravitonMQ.Client.WebSocket

  defdelegate available(transport), to: WebSocket
  defdelegate valid_endpoint?(host, path), to: WebSocket
  defdelegate write(socket, bytes, timeout), to: WebSocket
  defdelegate acknowledge(socket, ref), to: WebSocket
  defdelegate close(socket), to: WebSocket

  def connect(config), do: WebSocket.connect(config, "mqtt", config.limits.max_packet_size)
end
