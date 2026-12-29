defmodule GravitonMQ.Client.LegacyTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.MQTTClient, as: Client

  def observe(_name, measurements, metadata, observer),
    do: send(observer, {:client_event, self(), measurements, metadata})

  test "level 4 CONNECT fits exactly without counting local session properties" do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)

    client =
      start_supervised!(
        {Client,
         version: :v3_1_1,
         client_id: "id",
         host: "127.0.0.1",
         port: port,
         observer: self(),
         max_packet_size: 16}
      )

    {:ok, socket} = :gen_tcp.accept(listener, 2_000)
    :gen_tcp.close(listener)

    assert {:ok, <<16, 14, 0, 4, "MQTT", 4, 2, 0, 30, 0, 2, "id">>} =
             :gen_tcp.recv(socket, 16, 2_000)

    :ok = :gen_tcp.send(socket, <<32, 2, 0, 0>>)
    assert_receive {:graviton_mq, ^client, {:connected, _}}, 2_000
    :ok = Client.disconnect(client)
    :gen_tcp.close(socket)
  end

  test "level 4 resumes inbound QoS2 with identifier-only PUBCOMP and a single delivery slot" do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)

    client =
      start_supervised!(
        {Client,
         version: :v3_1_1,
         client_id: "id",
         clean_start: false,
         host: "127.0.0.1",
         port: port,
         observer: self(),
         max_deliveries: 1,
         reconnect: [max_attempts: 2, delay: 10, max_delay: 50]}
      )

    connect = <<16, 14, 0, 4, "MQTT", 4, 0, 0, 30, 0, 2, "id">>
    {:ok, first} = :gen_tcp.accept(listener, 2_000)
    assert {:ok, ^connect} = :gen_tcp.recv(first, 16, 2_000)
    :ok = :gen_tcp.send(first, <<32, 2, 0, 0>>)
    assert_receive {:graviton_mq, ^client, {:connected, _}}, 2_000
    :ok = Client.request(client, 1)
    :ok = :gen_tcp.send(first, <<0x34, 6, 0, 1, "a", 7::16, "b">>)
    assert_receive {:graviton_mq, ^client, {:delivery, ref, %{packet_id: 7, payload: "b"}}}, 2_000
    :ok = Client.ack(client, ref)
    assert {:ok, <<0x50, 2, 7::16>>} = :gen_tcp.recv(first, 4, 2_000)
    :ok = :gen_tcp.close(first)

    {:ok, resumed} = :gen_tcp.accept(listener, 2_000)
    :gen_tcp.close(listener)
    assert {:ok, ^connect} = :gen_tcp.recv(resumed, 16, 2_000)
    :ok = :gen_tcp.send(resumed, <<32, 2, 1, 0>>)
    assert_receive {:graviton_mq, ^client, {:connected, _}}, 2_000
    :ok = Client.request(client, 1)

    # Replaying PUBREL after retirement must never leak the MQTT 5 reason byte.
    :ok =
      :gen_tcp.send(resumed, <<0x62, 2, 7::16, 0x62, 2, 7::16, 0x32, 6, 0, 1, "a", 8::16, "c">>)

    assert {:ok, <<0x70, 2, 7::16, 0x70, 2, 7::16>>} = :gen_tcp.recv(resumed, 8, 2_000)

    assert_receive {:graviton_mq, ^client, {:delivery, next, %{packet_id: 8, payload: "c"}}},
                   2_000

    :ok = Client.ack(client, next)
    assert {:ok, <<0x40, 2, 8::16>>} = :gen_tcp.recv(resumed, 4, 2_000)
    refute_received {:graviton_mq, ^client, {:delivery, _, _}}
    :ok = Client.disconnect(client)
    :gen_tcp.close(resumed)
  end

  test "level 4 wire format, no v5 options, waits for PUBCOMP" do
    id = make_ref()
    :ok = :telemetry.attach(id, [:graviton_mq, :mqtt, :client], &__MODULE__.observe/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)

    client =
      start_supervised!(
        {Client,
         version: :v3_1_1,
         client_id: "id",
         clean_start: false,
         host: "127.0.0.1",
         port: port,
         observer: self()}
      )

    {:ok, s} = :gen_tcp.accept(listener, 2000)
    :gen_tcp.close(listener)
    assert {:ok, <<16, 14, 0, 4, "MQTT", 4, 0, 0, 30, 0, 2, "id">>} = :gen_tcp.recv(s, 16, 2000)
    :ok = :gen_tcp.send(s, <<32, 2, 0, 0>>)
    assert_receive {:graviton_mq, ^client, {:connected, _}}, 1000
    assert_receive {:client_event, ^client, %{count: 1}, metadata}, 1000
    assert metadata == %{event: :connected}

    assert {:error, :unsupported_property} =
             Client.publish(client, "a", "b", properties: [content_type: "c"])

    assert {:error, :unsupported_option} = Client.subscribe(client, "a", no_local: true)
    {:ok, ref} = Client.publish(client, "a", "b", qos: 2)
    assert {:ok, <<0x34, 6, 0, 1, "a", id::16, "b">>} = :gen_tcp.recv(s, 8, 1000)
    :ok = :gen_tcp.send(s, <<0x50, 2, id::16>>)
    assert {:ok, <<0x62, 2, ^id::16>>} = :gen_tcp.recv(s, 4, 1000)
    refute_received {:graviton_mq, ^client, {:operation, ^ref, _}}
    :ok = :gen_tcp.send(s, <<0x70, 2, id::16>>)
    assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:ok, :pubcomp}}}, 1000
    :ok = Client.disconnect(client)
    assert {:ok, <<224, 0>>} = :gen_tcp.recv(s, 2, 1000)
    :gen_tcp.close(s)
  end
end
