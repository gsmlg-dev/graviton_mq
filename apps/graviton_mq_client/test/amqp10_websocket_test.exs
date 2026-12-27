defmodule GravitonMQ.Client.AMQP10WebSocketTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Client.AMQP10.Config

  test "AMQP WebSocket endpoints and PLAIN transport policy" do
    opts = [observer: self(), container_id: "ws"]
    assert {:ok, %{port: 80, websocket_path: "/amqp"}} = Config.build([transport: :ws] ++ opts)

    assert {:ok, %{port: 443, websocket_path: "/queue"}} =
             Config.build(
               [transport: :wss, websocket_path: "/queue", sasl: {:plain, "u", "p"}] ++ opts
             )

    for invalid <- [
          [transport: :ws, host: "a/b"],
          [transport: :ws, websocket_path: "q"],
          [transport: :ws, websocket_path: "/bad\r\n"],
          [transport: :tcp, websocket_path: "/q"],
          [transport: :wss, tls_options: [verify: :verify_none]],
          [transport: :ws, sasl: {:plain, "u", "p"}]
        ] do
      assert {:error, :invalid_options} = Config.build(invalid ++ opts)
    end
  end

  unless Code.ensure_loaded?(HTTP.WebSocket) do
    test "an absent driver fails before the AMQP client starts" do
      assert {:error, :http_web_socket_unavailable} =
               GravitonMQ.AMQP10Client.start_link(transport: :ws, container_id: "absent")
    end
  end
end
