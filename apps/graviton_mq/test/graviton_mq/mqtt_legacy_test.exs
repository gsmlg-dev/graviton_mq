defmodule GravitonMQ.MQTTBroker.LegacyTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.MQTTWebSocket, as: WS
  alias GravitonMQ.MQTT.Codec.Packet

  defp broker(options) do
    base = [
      auth: :anonymous,
      maximum_qos: 2,
      listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
    ]

    start_supervised!(
      {GravitonMQ, name: nil, runtime_supervisor_name: nil, mqtt: Keyword.merge(base, options)}
    )
  end

  defp connect(instance, id, level, flags) do
    {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.status(instance)
    {:ok, s} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1000)
    prefix = <<0, 4, "MQTT", level, flags, 0, 30>>
    properties = if level == 5, do: <<0>>, else: <<>>
    body = <<prefix::binary, properties::binary, byte_size(id)::16, id::binary>>
    :ok = :gen_tcp.send(s, <<16, byte_size(body), body::binary>>)
    s
  end

  defp packet(s) do
    {:ok, <<h, len>>} = :gen_tcp.recv(s, 2, 2000)
    {:ok, body} = if len == 0, do: {:ok, ""}, else: :gen_tcp.recv(s, len, 2000)
    <<h, len, body::binary>>
  end

  test "v5 only by default, 3.1.1 receives unsupported version and closes" do
    s = connect(broker([]), "legacy", 4, 2)
    assert <<32, 2, 0, 1>> == packet(s)
    assert {:error, :closed} = :gen_tcp.recv(s, 0, 1000)
  end

  test "persistent 3.1.1 subscription receives a v5 publication at QoS 2 without properties" do
    b = broker(versions: [:v5, :v3_1_1])
    s = connect(b, "receiver", 4, 0)
    assert <<32, 2, 0, 0>> == packet(s)
    :ok = :gen_tcp.send(s, <<0x82, 6, 1, 2, 0, 1, "x", 2>>)
    assert <<0x90, 3, 1, 2, 2>> == packet(s)
    :ok = :gen_tcp.send(s, <<0xE0, 0>>)
    assert {:error, :closed} = :gen_tcp.recv(s, 0, 1000)
    s = connect(b, "receiver", 4, 0)
    assert <<32, 2, 1, 0>> == packet(s)
    pub = connect(b, "sender", 5, 2)
    assert {:ok, %{reason_code: 0}, ""} = Packet.decode(packet(pub), :v5)
    :ok = :gen_tcp.send(pub, <<0x34, 9, 0, 1, "x", 0, 5, 2, 1, 1, "A">>)
    assert {:ok, %{packet_id: 5, reason_code: 0}, ""} = Packet.decode(packet(pub), :v5)
    :ok = :gen_tcp.send(pub, <<0x62, 2, 0, 5>>)
    assert {:ok, %{packet_id: 5, reason_code: 0}, ""} = Packet.decode(packet(pub), :v5)
    assert <<0x34, 6, 0, 1, "x", id::16, "A">> = packet(s)
    :ok = :gen_tcp.send(s, <<0x50, 2, id::16>>)
    assert <<0x62, 2, ^id::16>> = packet(s)
    :ok = :gen_tcp.send(s, <<0x70, 2, id::16, 0xA2, 5, 1, 3, 0, 1, "x">>)
    assert <<0xB0, 2, 1, 3>> == packet(s)
    :ok = :gen_tcp.send(s, <<0xC0, 0>>)
    assert <<0xD0, 0>> == packet(s)
    :gen_tcp.close(pub)
    :gen_tcp.close(s)
  end

  test "WebSocket requires mqtt token and binary messages, handles fragmented and coalesced packets" do
    assert WS.offered?(["example, mqtt"])
    refute WS.offered?(["MQTT", "mqttv3.1"])
    refute WS.offered?([])
    instance = broker(versions: [:v3_1_1])
    assert {:ok, ws} = WS.init({:session, instance, {127, 0, 0, 1}})
    assert {:ok, ^ws} = WS.handle_in({<<16, 13, 0, 4>>, opcode: :binary}, ws)
    assert {:ok, ^ws} = WS.handle_in({<<"MQTT", 4, 2, 0, 30, 0, 1, "x">>, opcode: :binary}, ws)
    assert <<32, 2, 0, 0>> == push(ws)
    assert {:ok, ^ws} = WS.handle_in({<<192, 0, 192, 0>>, opcode: :binary}, ws)
    assert <<208, 0>> == push(ws)
    assert <<208, 0>> == push(ws)
    assert {:stop, :normal, 1003, ^ws} = WS.handle_in({"invalid", opcode: :text}, ws)
    monitor = Process.monitor(ws.reader)
    WS.terminate(:normal, ws)
    assert_receive {:DOWN, ^monitor, :process, _, _}, 1000
  end

  defp push(ws) do
    assert_receive {:mqtt_ws_write, _, _, _} = msg, 1000
    {:gaoxy_push, {:binary, bytes}, {pid, ref}, ^ws} = WS.handle_info(msg, ws)
    send(pid, {:gaoxy_websocket_written, ref, :ok})
    bytes
  end
end
