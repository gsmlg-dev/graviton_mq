defmodule GravitonMQ.MQTTBroker.VersionsPahoTest do
  use ExUnit.Case, async: false
  @moduletag :paho_interop

  setup do
    instance =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         mqtt: [
           auth: :anonymous,
           maximum_qos: 2,
           versions: [:v5, :v3_1_1],
           listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
         ]}
      )

    %{instance: instance}
  end

  test "Paho QoS 0/1/2 over TCP on both supported versions", %{instance: b} do
    {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.status(b)
    check("tcp", port)
  end

  if System.get_env("GRAVITON_REQUIRE_MQTT_WS_BROKER") == "1" do
    unless is_binary(System.get_env("GRAVITON_PAHO_PYTHON")) and Code.ensure_loaded?(Gaoxy.HTTP) do
      raise "WebSocket broker qualification requires Gaoxy HTTP and GRAVITON_PAHO_PYTHON"
    end

    test "Paho QoS 0/1/2 over a real HTTP upgrade on both versions", %{instance: b} do
      {:ok, _} = Application.ensure_all_started(:gaoxy_http)

      gaoxy =
        start_supervised!(
          {Gaoxy.HTTP,
           id: :web, plug: {GravitonMQ.MQTTWebSocket, [instance: b]}, ip: {127, 0, 0, 1}, port: 0}
        )

      %{local: {:ok, {_, port}}} = apply(Gaoxy, :info, [gaoxy, :web])
      check("websockets", port)
    end
  end

  defp check(transport, port) do
    peer = Path.expand("../support/mqtt_versions_peer.py", __DIR__)

    {output, code} =
      System.cmd(
        System.fetch_env!("GRAVITON_PAHO_PYTHON"),
        [peer, transport, to_string(port)],
        stderr_to_stdout: true
      )

    assert code == 0, output
    assert output =~ "#{transport} 4 passed"
    assert output =~ "#{transport} 5 passed"
  end
end
