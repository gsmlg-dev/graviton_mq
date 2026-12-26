defmodule GravitonMQ.Client.LegacyTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.MQTTClient, as: Client

  def observe(_name, measurements, metadata, observer),
    do: send(observer, {:client_event, self(), measurements, metadata})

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
