Code.require_file("support/mosquitto.exs", __DIR__)

defmodule GravitonMQ.MQTTClient.TransportMosquittoTest do
  use ExUnit.Case, async: false

  alias GravitonMQ.Client.Test.Mosquitto, as: Peer
  alias GravitonMQ.MQTT.Packet.Publish
  alias GravitonMQ.MQTTClient, as: Client

  @moduletag :interop
  @moduletag timeout: 30_000

  # The network stack is supplied by the embedding application. Explicit WS
  # qualification must not silently run just the TCP case in a bare VM.
  @ws_available Code.ensure_loaded?(HTTP.WebSocket)
  if System.get_env("GRAVITON_REQUIRE_MQTT_WS_INTEROP") == "1" and
       (not @ws_available or is_nil(System.get_env("GRAVITON_MOSQUITTO_BIN"))) do
    raise "WebSocket interop requires HTTP.WebSocket and GRAVITON_MOSQUITTO_BIN"
  end

  setup_all do
    %{executables: Peer.executables!()}
  end

  setup do
    directory = Peer.directory!()
    on_exit(fn -> File.rm_rf!(directory) end)
    %{directory: directory}
  end

  test "level 4 publishes and receives exactly 129 bytes through Mosquitto", ctx do
    broker = Peer.broker!(ctx.executables, ctx.directory, max_qos: 2)

    client =
      start_supervised!(
        {Client,
         observer: self(),
         version: :v3_1_1,
         client_id: "level4-limit",
         host: "localhost",
         port: broker.port,
         max_packet_size: 129}
      )

    assert_receive {:graviton_mq, ^client, {:connected, _}}, 5_000
    assert {:ok, subscription} = Client.subscribe(client, "a", qos: 1)
    assert_receive {:graviton_mq, ^client, {:operation, ^subscription, {:ok, [1]}}}, 5_000
    :ok = Client.request(client, 1)
    payload = :binary.copy("p", 122)
    assert {:ok, publication} = Client.publish(client, "a", payload, qos: 1)
    assert_receive {:graviton_mq, ^client, {:operation, ^publication, {:ok, :puback}}}, 5_000

    assert_receive {:graviton_mq, ^client,
                    {:delivery, delivery,
                     %Publish{version: :v3_1_1, topic: "a", qos: 1, payload: ^payload}}},
                   5_000

    :ok = Client.ack(client, delivery)
    :ok = Client.disconnect(client)
  end

  @transports if @ws_available, do: [:tcp, :ws, :wss], else: [:tcp]
  for transport <- @transports, version <- [:v3_1_1, :v5], {transport, version} != {:tcp, :v5} do
    @transport transport
    @version version

    test "Mosquitto verifies #{version} over #{transport} and exchanges QoS 2 with CLI peers",
         ctx do
      {configuration, tls, cli} = options(@transport, ctx)

      broker =
        Peer.broker!(ctx.executables, ctx.directory, max_qos: 2, configuration: configuration)

      id = "graviton-#{@transport}-#{@version}"

      client =
        start_supervised!(
          {Client,
           observer: self(),
           version: @version,
           client_id: id,
           host: "localhost",
           port: broker.port,
           transport: @transport,
           tls_options: tls}
        )

      assert_receive {:graviton_mq, ^client, {:connected, _}}, 5_000
      level = if @version == :v3_1_1, do: 4, else: 5

      Peer.eventually!(
        fn -> Peer.snapshot(broker.owner).output =~ "as #{id} (p#{level}," end,
        fn -> Peer.snapshot(broker.owner) end
      )

      subscriber = Peer.subscriber!(ctx.executables, broker, "transport/out", [qos: 2] ++ cli)
      assert {:ok, publish} = Client.publish(client, "transport/out", "to-cli", qos: 2)
      assert_receive {:graviton_mq, ^client, {:operation, ^publish, {:ok, :pubcomp}}}, 5_000

      Peer.eventually!(
        fn -> Peer.snapshot(subscriber).exit_status != nil end,
        fn -> Peer.snapshot(subscriber) end
      )

      assert %{exit_status: 0, output: output} = Peer.snapshot(subscriber)
      assert output =~ "transport/out|2|to-cli"

      assert {:ok, subscribe} = Client.subscribe(client, "transport/in", qos: 2)
      assert_receive {:graviton_mq, ^client, {:operation, ^subscribe, {:ok, [2]}}}, 5_000
      assert :ok = Client.request(client, 1)
      Peer.publish!(ctx.executables, broker, "transport/in", "from-cli", 2, cli)

      assert_receive {:graviton_mq, ^client,
                      {:delivery, delivery,
                       %Publish{
                         version: @version,
                         topic: "transport/in",
                         payload: "from-cli",
                         qos: 2
                       }}},
                     5_000

      assert :ok = Client.ack(client, delivery)
      assert {:ok, unsubscribe} = Client.unsubscribe(client, "transport/in")
      assert_receive {:graviton_mq, ^client, {:operation, ^unsubscribe, {:ok, [0]}}}, 5_000
      assert :ok = Client.disconnect(client)
    end
  end

  defp options(:tcp, _ctx), do: {"", [], []}

  if @ws_available do
    defp options(:ws, _ctx), do: {"protocol websockets", [], [extra: ["--ws"]]}

    defp options(:wss, ctx) do
      certs = Peer.certificates!(ctx.executables, ctx.directory)
      config = "protocol websockets\ncertfile #{certs.certificate}\nkeyfile #{certs.private_key}"

      {config, [cacertfile: certs.ca_certificate],
       [host: "localhost", extra: ["--ws", "--cafile", certs.ca_certificate]]}
    end
  end
end
