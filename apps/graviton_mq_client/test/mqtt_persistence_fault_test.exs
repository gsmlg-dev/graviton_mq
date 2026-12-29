defmodule GravitonMQ.MQTTClient.FaultIO do
  @moduledoc false
  alias GravitonMQ.Client.MQTT.Store.IO, as: Real
  def open(path), do: Real.open(path)

  def write(file, bytes) do
    cond do
      fault?(:write) ->
        {:error, :enospc}

      fault?(:partial) ->
        :ok = Real.write(file, binary_part(bytes, 0, div(byte_size(bytes), 2)))
        {:error, :enospc}

      true ->
        Real.write(file, bytes)
    end
  end

  def sync(file), do: if(fault?(:sync), do: {:error, :eio}, else: Real.sync(file))
  def close(file), do: Real.close(file)
  def rename(a, b), do: if(fault?(:rename), do: {:error, :eio}, else: Real.rename(a, b))

  def sync_directory(path) do
    if fault?(:directory) do
      {:error, :eio}
    else
      result = Real.sync_directory(path)
      if fault?(:kill_after_directory), do: Process.exit(self(), :kill)
      result
    end
  end

  defp fault?(kind), do: Process.get(:mqtt_persistence_fault) == kind
end

defmodule GravitonMQ.MQTTClient.CountingIO do
  @moduledoc false
  alias GravitonMQ.MQTTClient.FaultIO

  def open(path) do
    case :persistent_term.get(__MODULE__, nil) do
      nil -> :ok
      counter -> :counters.add(counter, 1, 1)
    end

    FaultIO.open(path)
  end

  defdelegate write(file, bytes), to: FaultIO
  defdelegate sync(file), to: FaultIO
  defdelegate close(file), to: FaultIO
  defdelegate rename(a, b), to: FaultIO
  defdelegate sync_directory(path), to: FaultIO
end

defmodule GravitonMQ.MQTTClient.PersistenceFaultTest do
  use ExUnit.Case, async: false
  alias GravitonMQ.Client.MQTT.Store
  alias GravitonMQ.MQTTClient, as: Client
  alias GravitonMQ.MQTTClient.{CountingIO, FaultIO}
  @moduletag :tmp_dir

  for {fault, class} <- [
        write: :failed,
        partial: :failed,
        sync: :failed,
        rename: :unknown,
        directory: :unknown
      ] do
    @fault fault
    @class class
    test "#{fault} failure poisons the store and exposes #{class} publication", context do
      directory = Path.join(context.tmp_dir, "store")
      {:ok, store, nil} = Store.open(directory: directory, io: FaultIO)
      {:ok, store} = Store.commit(store, %{value: :old})
      Process.put(:mqtt_persistence_fault, @fault)
      assert {:error, {@class, _}, poisoned} = Store.commit(store, %{value: :new})
      assert {:error, :poisoned, ^poisoned} = Store.commit(poisoned, %{value: :retry})
      Process.delete(:mqtt_persistence_fault)
      Store.close(poisoned)
      assert {:ok, reopened, %{value: value}} = Store.open(directory: directory)
      assert value == if(@fault == :directory, do: :new, else: :old)
      Store.close(reopened)
    end

    test "#{fault} failure prevents wire publication and ordinary admission success", context do
      {client, socket} = connected!(context)
      monitor = Process.monitor(client)

      :sys.replace_state(client, fn state ->
        Process.put(:mqtt_persistence_fault, @fault)
        state
      end)

      assert {:error, {:persistence, {@class, _}}} =
               Client.publish(client, "no-wire", "secret", qos: 2)

      assert_receive {:graviton_mq, ^client, {:storage_error, {@class, _}}}, 2_000
      assert_receive {:graviton_mq, ^client, {:operation, _, {:error, :unknown_outcome}}}, 2_000
      assert_receive {:DOWN, ^monitor, :process, ^client, :normal}, 2_000
      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 1_000)
      refute_receive {:graviton_mq, ^client, {:operation, _, {:ok, _}}}, 20
    end
  end

  for {flags, ack} <- [{0x32, "PUBACK"}, {0x34, "PUBREC"}] do
    @flags flags
    test "host ACK fails explicitly before #{ack} when synchronization fails", context do
      {client, socket} = connected!(context)
      monitor = Process.monitor(client)
      assert :ok = Client.request(client, 1)
      # Independent wire PUBLISH, packet ID 7, no properties.
      :ok = :gen_tcp.send(socket, <<@flags, 9, 0, 1, ?a, 0, 7, 0, "msg">>)
      assert_receive {:graviton_mq, ^client, {:delivery, delivery, _}}, 2_000

      :sys.replace_state(client, fn state ->
        Process.put(:mqtt_persistence_fault, :sync)
        state
      end)

      assert {:error, {:persistence, {:failed, :eio}}} = Client.ack(client, delivery)
      assert_receive {:graviton_mq, ^client, {:storage_error, {:failed, :eio}}}, 2_000
      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 1_000)
      assert_receive {:DOWN, ^monitor, :process, ^client, :normal}, 2_000
    end
  end

  for version <- [:v5, :v3_1_1] do
    @version version
    test "#{version} QoS1 pending host decision survives two restarts and waits for DUP",
         context do
      {first, socket} = connected!(context, version: @version)
      :ok = Client.request(first, 1)
      :ok = :gen_tcp.send(socket, qos1(@version, false, ?a))
      assert_receive {:graviton_mq, ^first, {:delivery, _, _}}, 2_000
      kill!(first)

      {second, socket} = connected!(context, version: @version, session_present: true)
      assert_receive {:graviton_mq, ^second, {:recovered_delivery, handle, _, nil}}, 2_000
      :ok = Client.ack(second, handle)
      assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 50)
      kill!(second)

      {third, socket} = connected!(context, version: @version, session_present: true)

      assert_receive {:graviton_mq, ^third, {:recovered_delivery, pending, _, :ack_pending}},
                     2_000

      assert {:error, :ack_pending} = Client.ack(third, pending)
      assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 50)
      :ok = :gen_tcp.send(socket, qos1(@version, true, ?a))
      assert {:ok, <<0x40, 2, 0, 7>>} = :gen_tcp.recv(socket, 4, 2_000)
      assert Client.status(third).deliveries == 0

      :ok = Client.request(third, 1)
      :ok = :gen_tcp.send(socket, qos1(@version, false, ?b))
      assert_receive {:graviton_mq, ^third, {:delivery, next, %{payload: "b"}}}, 2_000
      assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 50)
      :ok = Client.ack(third, next)
      assert {:ok, <<0x40, 2, 0, 7>>} = :gen_tcp.recv(socket, 4, 2_000)
    end

    test "#{version} restored QoS2 decisions follow this connection's PUBLISH order", context do
      {first, socket} = connected!(context, version: @version)
      :ok = Client.request(first, 1)
      <<0x32, len, 0, 1, ?a, 0, 7, tail::binary>> = qos1(@version, false, ?a)
      :ok = :gen_tcp.send(socket, <<0x34, len, 0, 1, ?a, 0, 7, tail::binary>>)
      assert_receive {:graviton_mq, ^first, {:delivery, _, _}}, 2_000
      kill!(first)

      {second, socket} = connected!(context, version: @version, session_present: true)
      assert_receive {:graviton_mq, ^second, {:recovered_delivery, saved, _, :await_host}}, 2_000
      :ok = Client.ack(second, saved)
      :ok = Client.request(second, 1)
      fresh = <<0x34, len, 0, 1, ?a, 0, 3, tail::binary>>
      replay = <<0x3C, len, 0, 1, ?a, 0, 7, tail::binary>>
      :ok = :gen_tcp.send(socket, [fresh, replay])
      assert_receive {:graviton_mq, ^second, {:delivery, live, %{packet_id: 3}}}, 2_000
      assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 50)
      :ok = Client.ack(second, live)
      assert {:ok, <<0x50, 2, 0, 3, 0x50, 2, 0, 7>>} = :gen_tcp.recv(socket, 8, 2_000)
      :ok = :gen_tcp.send(socket, <<0x62, 2, 0, 3, 0x62, 2, 0, 7>>)
      assert {:ok, <<0x70, 2, 0, 3, 0x70, 2, 0, 7>>} = :gen_tcp.recv(socket, 8, 2_000)
      assert Client.status(second).deliveries == 0
    end

    test "#{version} crash after retirement before PUBCOMP resumes without a second host delivery",
         context do
      {first, socket} = connected!(context, version: @version, max_deliveries: 1)
      monitor = Process.monitor(first)
      :ok = Client.request(first, 1)
      <<0x32, body::binary>> = qos1(@version, false, ?a)
      :ok = :gen_tcp.send(socket, <<0x34, body::binary>>)
      assert_receive {:graviton_mq, ^first, {:delivery, handle, %{qos: 2, packet_id: 7}}}, 2_000
      :ok = Client.ack(first, handle)
      assert {:ok, <<0x50, 2, 0, 7>>} = :gen_tcp.recv(socket, 4, 2_000)

      :sys.replace_state(first, fn state ->
        Process.put(:mqtt_persistence_fault, :kill_after_directory)
        state
      end)

      :ok = :gen_tcp.send(socket, <<0x62, 2, 0, 7>>)
      assert_receive {:DOWN, ^monitor, :process, ^first, :killed}, 2_000
      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 2_000)

      {second, socket} =
        connected!(context, version: @version, session_present: true, max_deliveries: 1)

      refute_received {:graviton_mq, ^second, {:recovered_delivery, _, _, _}}
      assert Client.status(second).deliveries == 0
      :ok = Client.request(second, 1)
      :ok = :gen_tcp.send(socket, <<0x62, 2, 0, 7>>)
      reply = if @version == :v5, do: <<0x70, 3, 0, 7, 0x92>>, else: <<0x70, 2, 0, 7>>
      assert {:ok, ^reply} = :gen_tcp.recv(socket, byte_size(reply), 2_000)
      :ok = :gen_tcp.send(socket, qos1(@version, false, ?b))
      assert_receive {:graviton_mq, ^second, {:delivery, next, %{payload: "b"}}}, 2_000
      :ok = Client.ack(second, next)
      assert {:ok, <<0x40, 2, 0, 7>>} = :gen_tcp.recv(socket, 4, 2_000)
      refute_received {:graviton_mq, ^second, {:delivery, _, _}}
    end

    test "#{version} crash after commit before PUBACK permits a fresh at-least-once delivery",
         context do
      {first, socket} = connected!(context, version: @version)
      :ok = Client.request(first, 1)
      :ok = :gen_tcp.send(socket, qos1(@version, false, ?a))
      assert_receive {:graviton_mq, ^first, {:delivery, {^first, id} = handle, _}}, 2_000

      :sys.replace_state(first, fn state ->
        Process.put(:mqtt_persistence_fault, :kill_after_directory)
        state
      end)

      assert catch_exit(Client.ack(first, handle))
      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 2_000)
      {second, socket} = connected!(context, version: @version, session_present: true)
      refute_received {:graviton_mq, ^second, {:recovered_delivery, _, _, _}}
      assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 50)
      :ok = Client.request(second, 1)
      :ok = :gen_tcp.send(socket, qos1(@version, true, ?a))
      assert_receive {:graviton_mq, ^second, {:delivery, {^second, next}, %{dup: true}}}, 2_000
      assert next > id
      :ok = Client.ack(second, {second, next})
      assert {:ok, <<0x40, 2, 0, 7>>} = :gen_tcp.recv(socket, 4, 2_000)
    end
  end

  defp kill!(pid) do
    monitor = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^pid, :killed}, 2_000
  end

  defp qos1(version, dup, byte) do
    flags = if dup, do: 0x3A, else: 0x32

    case version do
      :v5 -> <<flags, 7, 0, 1, ?a, 0, 7, 0, byte>>
      :v3_1_1 -> <<flags, 6, 0, 1, ?a, 0, 7, byte>>
    end
  end

  test "a crash after terminal-result synchronization recovers the outbox before any ordinary success",
       context do
    {first, socket} = connected!(context)
    assert {:ok, ref} = Client.publish(first, "terminal", "body", qos: 1)
    assert_receive {:graviton_mq, ^first, {:operation_identity, ^ref, stable_id}}, 2_000
    assert {:ok, <<0x32, _::binary>>} = :gen_tcp.recv(socket, 0, 1_000)
    state = :sys.get_state(first)
    [{_, entry}] = Map.to_list(state.machine.outbound)
    monitor = Process.monitor(first)

    :sys.replace_state(first, fn state ->
      Process.put(:mqtt_persistence_fault, :kill_after_directory)
      state
    end)

    :ok = :gen_tcp.send(socket, <<0x40, 2, entry.packet.packet_id::16>>)
    assert_receive {:DOWN, ^monitor, :process, ^first, :killed}, 2_000
    refute_receive {:graviton_mq, ^first, {:operation, ^ref, {:ok, _}}}, 20
    {second, _socket} = connected!(context)

    assert_receive {:graviton_mq, ^second,
                    {:recovered_operation_result, ^stable_id, {:ok, :puback}}},
                   2_000

    refute_receive {:graviton_mq, ^second, {:operation, _, _}}, 20
  end

  test "persistent profile requires stable client identity and an existing absolute parent",
       context do
    assert {:error, :invalid_options} =
             Client.start_link(persistence: [directory: context.tmp_dir])

    assert {:error, :invalid_options} =
             Client.start_link(client_id: "x", persistence: [directory: "relative"])
  end

  test "validated reopen synchronizes recovered data before exposing its snapshot", context do
    directory = Path.join(context.tmp_dir, "store")
    {:ok, store, nil} = Store.open(directory: directory, io: FaultIO)
    {:ok, store} = Store.commit(store, %{value: :confirmed})
    Store.close(store)
    Process.put(:mqtt_persistence_fault, :sync)
    assert {:error, {:failed, :eio}} = Store.open(directory: directory, io: FaultIO)
    Process.delete(:mqtt_persistence_fault)
    assert {:ok, recovered, %{value: :confirmed}} = Store.open(directory: directory, io: FaultIO)
    Store.close(recovered)
  end

  test "an exact-size level 4 PUBLISH resumes only under the same protocol", context do
    Process.flag(:trap_exit, true)
    directory = Path.join(context.tmp_dir, "store")
    {:ok, listener} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false])
    {:ok, port} = :inet.port(listener)

    opts = [
      client_id: "level4",
      clean_start: false,
      max_packet_size: 129,
      host: "127.0.0.1",
      port: port,
      observer: self(),
      persistence: [directory: directory]
    ]

    {:ok, client} = Client.start_link([version: :v3_1_1] ++ opts)
    {:ok, peer} = :gen_tcp.accept(listener, 2000)
    {:ok, <<16, _, 0, 4, "MQTT", 4, 0, _::binary>>} = :gen_tcp.recv(peer, 0, 2000)
    :ok = :gen_tcp.send(peer, <<32, 2, 0, 0>>)
    assert_receive {:graviton_mq, ^client, {:connected, _}}, 2000
    # A level 5 Property Length byte would also grow Remaining Length from 127 to 128.
    payload = :binary.copy("p", 122)

    assert {:error, {:invalid_packet, :packet_too_large}} =
             Client.publish(client, "a", payload <> "x", qos: 1)

    assert {:ok, ref} = Client.publish(client, "a", payload, qos: 1)
    assert_receive {:graviton_mq, ^client, {:operation_identity, ^ref, stable_id}}, 2_000

    assert {:ok, <<0x32, 127, 1::16, "a", id::16, ^payload::binary>>} =
             :gen_tcp.recv(peer, 129, 2_000)

    Process.unlink(client)
    kill!(client)
    :gen_tcp.close(peer)
    assert {:error, {:persistence, :protocol_version_mismatch}} = Client.start_link(opts)
    {:ok, restored} = Client.start_link([version: :v3_1_1] ++ opts)
    {:ok, peer} = :gen_tcp.accept(listener, 2000)
    {:ok, <<16, _, 0, 4, "MQTT", 4, 0, _::binary>>} = :gen_tcp.recv(peer, 0, 2000)
    :ok = :gen_tcp.send(peer, <<32, 2, 1, 0>>)
    assert_receive {:graviton_mq, ^restored, {:connected, _}}, 2000
    assert_receive {:graviton_mq, ^restored, {:recovered_operation, ^stable_id, :publish}}, 2_000

    assert {:ok, <<0x3A, 127, 1::16, "a", ^id::16, ^payload::binary>>} =
             :gen_tcp.recv(peer, 129, 2_000)

    :ok = :gen_tcp.send(peer, <<0x40, 2, id::16>>)

    assert_receive {:graviton_mq, ^restored,
                    {:recovered_operation_result, ^stable_id, {:ok, :puback}}},
                   2_000

    GenServer.stop(restored)
    :gen_tcp.close(peer)
    :gen_tcp.close(listener)
  end

  test "an idle persistent client does not rewrite an unchanged checkpoint on every tick",
       context do
    counter = :counters.new(1, [])
    :persistent_term.put(CountingIO, counter)
    on_exit(fn -> :persistent_term.erase(CountingIO) end)
    {client, socket} = connected!(context, io: CountingIO, tick_interval: 10, keep_alive: 1)
    _ = :sys.get_state(client)
    settled = :counters.get(counter, 1)
    # ~100 ticks plus one keep-alive PINGREQ/PINGRESP round trip.
    assert {:ok, <<0xC0, 0>>} = :gen_tcp.recv(socket, 0, 2_000)
    :ok = :gen_tcp.send(socket, <<0xD0, 0>>)
    Process.sleep(100)
    _ = :sys.get_state(client)
    assert :counters.get(counter, 1) == settled
    assert Client.status(client).phase == :connected

    assert {:ok, ref} = Client.publish(client, "durable", "body", qos: 1)
    assert_receive {:graviton_mq, ^client, {:operation_identity, ^ref, _}}, 2_000
    assert :counters.get(counter, 1) > settled
  end

  test "a change that must be durable still commits before its wire effect after idle ticks",
       context do
    {client, socket} = connected!(context, tick_interval: 10)
    monitor = Process.monitor(client)
    Process.sleep(100)

    :sys.replace_state(client, fn state ->
      Process.put(:mqtt_persistence_fault, :sync)
      state
    end)

    assert {:error, {:persistence, {:failed, :eio}}} =
             Client.publish(client, "no-wire", "body", qos: 1)

    assert_receive {:graviton_mq, ^client, {:storage_error, {:failed, :eio}}}, 2_000
    assert {:error, :closed} = :gen_tcp.recv(socket, 0, 1_000)
    assert_receive {:DOWN, ^monitor, :process, ^client, :normal}, 2_000
  end

  defp connected!(context, options \\ []) do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false])
    on_exit(fn -> :gen_tcp.close(listener) end)
    {:ok, port} = :inet.port(listener)

    version = Keyword.get(options, :version, :v5)
    present = if Keyword.get(options, :session_present, false), do: 1, else: 0

    client =
      start_supervised!(
        {Client,
         [
           version: version,
           clean_start: version == :v5,
           client_id: "durable",
           host: "127.0.0.1",
           port: port,
           observer: self(),
           tick_interval: Keyword.get(options, :tick_interval, 60_000),
           max_deliveries: Keyword.get(options, :max_deliveries, 32),
           keep_alive: Keyword.get(options, :keep_alive, 30),
           persistence: [
             directory: Path.join(context.tmp_dir, "store"),
             io: Keyword.get(options, :io, FaultIO)
           ]
         ]},
        restart: :temporary
      )

    {:ok, socket} = :gen_tcp.accept(listener, 2_000)
    {:ok, <<0x10, size>>} = :gen_tcp.recv(socket, 2, 2_000)
    level = if version == :v5, do: 5, else: 4
    {:ok, <<0, 4, "MQTT", ^level, flags, _::binary>>} = :gen_tcp.recv(socket, size, 2_000)
    if present == 1 or version == :v3_1_1, do: assert(flags == 0)
    connack = if version == :v5, do: <<0x20, 3, present, 0, 0>>, else: <<0x20, 2, present, 0>>
    :ok = :gen_tcp.send(socket, connack)
    assert_receive {:graviton_mq, ^client, {:connected, _}}, 2_000
    {client, socket}
  end
end
