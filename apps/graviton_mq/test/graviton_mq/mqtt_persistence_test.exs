defmodule GravitonMQ.MQTTBroker.PersistenceTest do
  use ExUnit.Case, async: false

  alias GravitonMQ.Core.CommitRef
  alias GravitonMQ.MQTT.Codec.Packet
  alias GravitonMQ.MQTT.Packet.{Connect, Connack, Publish, Puback, Pubrec, Pubrel, Pubcomp}
  alias GravitonMQ.Storage.WAL

  @moduletag timeout: 15_000

  defmodule BarrierPolicy do
    def authenticate(_credentials, _options), do: {:ok, :user}

    def authorize(_principal, :publish, "barrier", options) do
      send(options[:observer], {:authorizing, self()})

      receive do
        :allow -> :ok
      end
    end

    def authorize(_principal, _action, _topic, _options), do: :ok
  end

  setup do
    parent =
      Path.join(
        System.tmp_dir!(),
        "graviton-mqtt-persistence-#{System.unique_integer([:positive])}"
      )

    File.mkdir!(parent)

    flags =
      start_supervised!(
        {Agent,
         fn ->
           table = :ets.new(__MODULE__, [:public])
           :ets.insert(table, {:fault, :none})
           table
         end}
      )

    table = Agent.get(flags, & &1)
    on_exit(fn -> File.rm_rf!(parent) end)
    %{parent: parent, path: Path.join(parent, "broker"), table: table}
  end

  defp broker(context, options \\ []) do
    observer = self()

    fault = fn stage, _detail ->
      case :ets.lookup(context.table, :fault) do
        [{:fault, {:hold, ^stage}}] ->
          send(observer, {:sync_barrier, self()})

          receive do
            :release -> :ok
          end

        [{:fault, {:fail, ^stage}}] ->
          {:error, :eio}

        [{:fault, {:unknown, ^stage}}] ->
          {:unknown, :eio}

        _ ->
          :ok
      end
    end

    mqtt =
      Keyword.merge(
        [
          auth: :anonymous,
          # Allow real callbacks enough time for durable preparation.
          auth_timeout: 3_000,
          host_principal: :host,
          tick_interval: 25,
          persistence: [directory: context.path, stream_id: "mqtt-test", fault_injector: fault],
          listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
        ],
        options
      )

    id = make_ref()

    instance =
      start_supervised!({GravitonMQ, name: nil, runtime_supervisor_name: nil, mqtt: mqtt}, id: id)

    {instance, id}
  end

  defp status(instance) do
    {:ok, status} = GravitonMQ.status(instance)
    status
  end

  defp publish(instance, topic, payload, options) do
    assert {:ok, reference} = GravitonMQ.publish(instance, topic, payload, options)

    assert_receive {:graviton_mq, _,
                    {:operation, ^reference, {:ok, {:accepted_durable, %CommitRef{} = durable}}}},
                   2_000

    durable
  end

  defp subscribe(instance, filter, options) do
    assert {:ok, reference} = GravitonMQ.subscribe(instance, filter, options)
    assert_receive {:graviton_mq, _, {:operation, ^reference, {:ok, subscription}}}, 2_000
    subscription
  end

  # The operation task sends its result before termination. Suspend the
  # broker until both tasks have exited so batching depends on mailbox order,
  # never on a sleep or on scheduler luck.
  def observe_group([:graviton_mq, :mqtt, :transition], %{count: count}, metadata, test)
      when count > 1,
      do: send(test, {:group, self(), count, metadata})

  def observe_group(_, _, _, _), do: :ok

  test "two publication decisions share one durable boundary before either completes", context do
    handler = make_ref()

    :ok =
      :telemetry.attach(
        handler,
        [:graviton_mq, :mqtt, :transition],
        &__MODULE__.observe_group/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler) end)

    {instance, _} =
      broker(context,
        auth: {BarrierPolicy, observer: self()},
        listeners: [],
        tick_interval: 3_000
      )

    owner = status(instance).owner

    operations =
      for body <- ["one", "two"] do
        assert {:ok, reference} =
                 GravitonMQ.publish(instance, "barrier", body, qos: 1, retain: true)

        assert_receive {:authorizing, callback}, 2_000
        {reference, callback}
      end

    boundary = status(instance).durable_through
    :ok = :sys.suspend(owner)

    try do
      jobs = :sys.get_state(owner).jobs
      assert map_size(jobs) == 2
      monitors = for {_, job} <- jobs, do: Process.monitor(job.pid)

      :ets.insert(context.table, {:fault, {:hold, :directory_sync}})
      for {_, callback} <- operations, do: send(callback, :allow)

      for monitor <- monitors do
        assert_receive {:DOWN, ^monitor, :process, _, :normal}, 2_000
      end
    after
      :ok = :sys.resume(owner)
    end

    assert_receive {:sync_barrier, wal}, 2_000

    try do
      refute_receive {:graviton_mq, _, {:operation, _, _}}, 0
    after
      :ets.insert(context.table, {:fault, :none})
      send(wal, :release)
    end

    references =
      for {op, _} <- operations do
        assert_receive {:graviton_mq, _, {:operation, ^op, {:ok, {:accepted_durable, ref}}}},
                       2_000

        ref
      end

    assert [committed, committed] = references
    assert committed.position == boundary.position + 1

    assert_receive {:group, ^owner, 2,
                    %{operation: :auth_result, storage: :durable, status: :ok}},
                   2_000
  end

  # Occupy the owner after it issues a decision request but before it
  # can consume the result. No delay in the authentication policy itself.
  def hold_owner(_event, _measurements, %{operation: op}, {owner, observer})
      when self() == owner and op in [:control, :publish1] do
    send(observer, {:holding, op})
    Process.sleep(25)
  end

  def hold_owner(_, _, _, _), do: :ok

  # Feed the same small ACK casts as Connection.submit/3 into the suspended
  # owner. A status request from that sender must flush the group before it
  # can reply, regardless of scheduler or TCP segmentation.
  defp queued_acks(owner, packets) do
    :ok = :sys.suspend(owner)

    try do
      [{id, %{generation: generation}}] = Map.to_list(:sys.get_state(owner).connections)

      Enum.flat_map(packets, fn
        request when request in [:health, :observe] ->
          [:gen_server.send_request(owner, request)]

        packet ->
          {:ok, encoded} = Packet.encode(packet)
          GenServer.cast(owner, {:ack, id, generation, packet, encoded})
          []
      end) ++ [:gen_server.send_request(owner, :status)]
    after
      :ok = :sys.resume(owner)
    end
  end

  defp pending_reader(instance, qos) do
    reader = connected(hd(status(instance).listeners).port, "drain")
    :ok = :gen_tcp.send(reader, <<0x82, 7, 0, 1, 0, 0, 1, "a", qos>>)
    assert %GravitonMQ.MQTT.Packet.Suback{reason_codes: [^qos]} = receive_packet(reader)

    acks =
      for body <- ["one", "two"] do
        publish(instance, "a", body, qos: qos)
        assert %Publish{payload: ^body, qos: ^qos, packet_id: id} = receive_packet(reader)

        if qos == 2 do
          send_packet(reader, %Pubrec{packet_id: id})
          assert %Pubrel{packet_id: ^id} = receive_packet(reader)
          %Pubcomp{packet_id: id}
        else
          %Puback{packet_id: id}
        end
      end

    publish(instance, "a", "three", qos: qos)
    assert %{pending_deliveries: 3} = status(instance)
    {reader, acks}
  end

  for qos <- [1, 2] do
    test "QoS#{qos} terminal subscriber ACKs share one snapshot before more dispatch", context do
      {instance, id} = broker(context, max_inflight: 2, tick_interval: 3_000)
      {reader, [first, last]} = pending_reader(instance, unquote(qos))
      %{owner: owner, durable_through: before} = status(instance)
      :ets.insert(context.table, {:fault, {:hold, :directory_sync}})
      [health, observed, request] = queued_acks(owner, [first, :health, :observe, last])
      assert_receive {:sync_barrier, wal}, 2_000

      try do
        for id <- [health, observed, request],
            do: assert(:timeout = :gen_server.wait_response(id, 0))

        assert %{status: :degraded, mqtt: :timeout} = GravitonMQ.health(instance, 100)
        assert {:error, :timeout} = :gen_tcp.recv(reader, 0, 50)
      after
        :ets.insert(context.table, {:fault, :none})
        send(wal, :release)
      end

      assert {:reply, %{pending_deliveries: 1, durable_through: committed}} =
               :gen_server.receive_response(request, 2_000)

      assert :gen_server.receive_response(health, 2_000) == {:reply, %{storage: :ready}}

      assert {:reply, %{pending_deliveries: 1, durable_through: ^committed}} =
               :gen_server.receive_response(observed, 2_000)

      assert committed.position == before.position + 1
      assert %Publish{payload: "three"} = receive_packet(reader)
      assert :ok = stop_supervised(id)
      {reopened, _} = broker(context)
      assert %{pending_deliveries: 1} = status(reopened)
    end
  end

  # An unknown directory sync performs the switch but hides its result.
  # No new credit can escape. Reopen must use the checkpoint on disk.
  for {stage, fault, recovered} <- [{:append_write, :fail, 3}, {:directory_sync, :unknown, 1}] do
    test "an ACK group with #{stage} failure stops dispatch and reopens from disk", context do
      {instance, id} = broker(context, max_inflight: 2, tick_interval: 3_000)
      {reader, [first, last]} = pending_reader(instance, 1)
      %{owner: owner, durable_through: before} = status(instance)
      :ets.insert(context.table, {:fault, {unquote(fault), unquote(stage)}})
      [observed, health, request] = queued_acks(owner, [first, :observe, :health, last])

      assert :gen_server.receive_response(health, 2_000) == {:reply, %{storage: :failed}}

      for id <- [observed, request] do
        assert {:reply, %{storage: :failed, durable_through: ^before, pending_deliveries: 3}} =
                 :gen_server.receive_response(id, 2_000)
      end

      assert {:error, :closed} = :gen_tcp.recv(reader, 0, 2_000)
      :ets.insert(context.table, {:fault, :none})
      assert :ok = stop_supervised(id)
      {reopened, _} = broker(context)
      assert %{pending_deliveries: unquote(recovered)} = status(reopened)
    end
  end

  test "owner backlog cannot turn an anonymous decision into a callback timeout", context do
    {instance, _} = broker(context, auth_timeout: 5)
    %{owner: owner, listeners: [listener]} = status(instance)
    handler = make_ref()

    :ok =
      :telemetry.attach(
        handler,
        [:graviton_mq, :mqtt, :transition],
        &__MODULE__.hold_owner/4,
        {owner, self()}
      )

    on_exit(fn -> :telemetry.detach(handler) end)
    writer = connected(listener.port, "anonymous")
    assert_receive {:holding, :control}
    send_packet(writer, %Publish{topic: "a", payload: "accepted", qos: 1, packet_id: 2})
    assert %Puback{packet_id: 2} = receive_packet(writer)
    assert_receive {:holding, :publish1}
  end

  test "anonymous dispatch and publisher ack both wait for durable publication", context do
    {instance, _} = broker(context)
    port = hd(status(instance).listeners).port
    reader = connected(port, "reader")
    :ok = :gen_tcp.send(reader, <<0x82, 7, 0, 1, 0, 0, 1, "a", 1>>)
    assert %GravitonMQ.MQTT.Packet.Suback{reason_codes: [1]} = receive_packet(reader)
    writer = connected(port, "writer")
    :ets.insert(context.table, {:fault, {:hold, :directory_sync}})
    send_packet(writer, %Publish{topic: "a", payload: "held", qos: 1, packet_id: 2})
    assert_receive {:sync_barrier, wal}, 2000
    assert {:error, :timeout} = :gen_tcp.recv(writer, 0, 50)
    assert {:error, :timeout} = :gen_tcp.recv(reader, 0, 50)
    :ets.insert(context.table, {:fault, :none})
    send(wal, :release)
    assert %Puback{packet_id: 2} = receive_packet(writer)
    assert %Publish{payload: "held", packet_id: id} = receive_packet(reader)
    send_packet(reader, %Puback{packet_id: id})
    :gen_tcp.close(reader)
    :gen_tcp.close(writer)
  end

  test "durable host completion and deliveries follow the final directory synchronization",
       context do
    {instance, _} = broker(context, auth: {BarrierPolicy, observer: self()})
    subscription = subscribe(instance, "barrier", qos: 1)
    assert :ok = GravitonMQ.request(instance, subscription, 1)

    assert {:ok, reference} =
             GravitonMQ.publish(instance, "barrier", "held", qos: 1, retain: true)

    assert_receive {:authorizing, callback}, 2_000
    :ets.insert(context.table, {:fault, {:hold, :directory_sync}})
    send(callback, :allow)
    assert_receive {:sync_barrier, wal}, 2_000
    refute_receive {:graviton_mq, _, {:operation, ^reference, {:ok, _}}}, 50
    refute_receive {:graviton_mq, _, {:delivery, _, _, _}}, 50
    :ets.insert(context.table, {:fault, :none})
    send(wal, :release)

    assert_receive {:graviton_mq, _,
                    {:operation, ^reference, {:ok, {:accepted_durable, durable}}}},
                   2_000

    assert {:ok, boundary} = WAL.durable_through(wal)
    assert boundary.stream_id == durable.stream_id and boundary.position >= durable.position

    assert_receive {:graviton_mq, _, {:delivery, ^subscription, delivery, %{payload: "held"}}},
                   2_000

    assert :ok = GravitonMQ.ack(instance, delivery)
  end

  for qos <- [1, 2] do
    @qos qos
    test "QoS#{qos} positive acknowledgement waits for durable snapshot publication", context do
      {instance, _} = broker(context, auth: {BarrierPolicy, observer: self()})
      socket = connected(status(instance).listeners |> hd() |> Map.fetch!(:port), "network")

      send_packet(socket, %Publish{
        topic: "barrier",
        payload: "wire",
        qos: @qos,
        packet_id: 19,
        retain: true
      })

      assert_receive {:authorizing, callback}, 2_000
      :ets.insert(context.table, {:fault, {:hold, :directory_sync}})
      send(callback, :allow)
      assert_receive {:sync_barrier, wal}, 2_000
      assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 50)
      :ets.insert(context.table, {:fault, :none})
      send(wal, :release)
      response = receive_packet(socket)
      assert response.__struct__ == if(@qos == 1, do: Puback, else: Pubrec)
      assert response.packet_id == 19 and response.reason_code == 0

      assert %{
               profile: :local_durable,
               storage: :ready,
               retained: 1,
               durable_through: %CommitRef{}
             } = status(instance)
    end
  end

  test "PUBCOMP waits for durable incoming QoS2 marker retirement", context do
    {instance, _} = broker(context)
    socket = connected(status(instance).listeners |> hd() |> Map.fetch!(:port), "retirement")
    send_packet(socket, %Publish{topic: "a", payload: "q2", qos: 2, packet_id: 37, retain: true})
    assert %Pubrec{packet_id: 37} = receive_packet(socket)
    :ets.insert(context.table, {:fault, {:hold, :directory_sync}})
    send_packet(socket, %Pubrel{packet_id: 37})
    assert_receive {:sync_barrier, wal}, 2_000
    assert {:error, :timeout} = :gen_tcp.recv(socket, 0, 50)
    :ets.insert(context.table, {:fault, :none})
    send(wal, :release)
    assert %Pubcomp{packet_id: 37, reason_code: 0} = receive_packet(socket)
  end

  test "restart restores retained content but removes host ownership and prevents caller identity reuse",
       context do
    {instance, id} = broker(context)
    durable = publish(instance, "state/a", "survived", qos: 2, retain: true)
    _subscription = subscribe(instance, "discard/#", qos: 1)
    assert %{host_subscriptions: 1} = status(instance)
    assert :ok = stop_supervised(id)
    {restarted, _} = broker(context)
    assert %{retained: 1, host_subscriptions: 0, durable_through: recovered} = status(restarted)
    assert recovered.stream_id == durable.stream_id and recovered.position > durable.position
    subscription = subscribe(restarted, "state/#", qos: 2, no_local: true)
    assert :ok = GravitonMQ.request(restarted, subscription, 1)

    assert_receive {:graviton_mq, _,
                    {:delivery, ^subscription, _, %{payload: "survived", qos: 2, retain: true}}},
                   2_000
  end

  for stage <- [
        :wal_sync,
        :checkpoint_write,
        :checkpoint_sync,
        :checkpoint_rename,
        :directory_sync
      ] do
    @stage stage
    test "#{stage} failure closes the peer and never acknowledges a publication", context do
      {instance, _} = broker(context)
      socket = connected(status(instance).listeners |> hd() |> Map.fetch!(:port), "failure")
      :ets.insert(context.table, {:fault, {:fail, @stage}})

      send_packet(socket, %Publish{
        topic: "a",
        payload: "uncertain",
        packet_id: 1,
        qos: 1,
        retain: true
      })

      assert {:error, :closed} = :gen_tcp.recv(socket, 0, 2_000)
      assert %{storage: :failed, connections: 0} = status(instance)
      assert %{status: :degraded, mqtt: :storage_error} = GravitonMQ.health(instance)
      assert {:error, :persistence_failed} = GravitonMQ.publish(instance, "a", "cannot-succeed")
    end
  end

  test "a completed but uncertain synchronization reports unknown and recovers possible committed content",
       context do
    {instance, id} = broker(context, auth: {BarrierPolicy, observer: self()})

    assert {:ok, reference} =
             GravitonMQ.publish(instance, "barrier", "possible", qos: 1, retain: true)

    assert_receive {:authorizing, callback}, 2_000
    :ets.insert(context.table, {:fault, {:unknown, :directory_sync}})
    send(callback, :allow)
    assert_receive {:graviton_mq, _, {:operation, ^reference, {:error, :unknown_outcome}}}, 2_000
    refute_receive {:graviton_mq, _, {:operation, ^reference, {:ok, _}}}, 50
    assert %{storage: :failed} = status(instance)
    :ets.insert(context.table, {:fault, :none})
    assert :ok = stop_supervised(id)
    {restarted, _} = broker(context)
    subscription = subscribe(restarted, "barrier", qos: 1)
    assert :ok = GravitonMQ.request(restarted, subscription, 1)
    assert_receive {:graviton_mq, _, {:delivery, ^subscription, _, %{payload: "possible"}}}, 2_000
  end

  test "pre-append snapshot limits report failure without success or retained mutation",
       context do
    {instance, _} =
      broker(context,
        persistence: [
          directory: context.path,
          stream_id: "small",
          max_snapshot_bytes: 1024,
          max_log_bytes: 65_536
        ]
      )

    assert {:ok, reference} =
             GravitonMQ.publish(instance, "a", String.duplicate("x", 2048), qos: 1, retain: true)

    assert_receive {:graviton_mq, _, {:operation, ^reference, {:error, :persistence_failed}}},
                   2_000

    assert %{storage: :failed, retained: 0} = status(instance)
    refute_receive {:graviton_mq, _, {:operation, ^reference, {:ok, _}}}, 30
  end

  test "a single large retained snapshot survives repeated restarts at the same log cap",
       context do
    options = [
      persistence: [
        directory: context.path,
        stream_id: "recheck",
        max_snapshot_bytes: 65_536,
        max_log_bytes: 70_000
      ],
      listeners: []
    ]

    {first, id} = broker(context, options)
    payload = :binary.copy("m", 20 * 1024)
    committed = publish(first, "a", payload, qos: 1, retain: true)
    assert :ok = stop_supervised(id)

    for _ <- 1..2 do
      {reopened, id} = broker(context, options)
      assert %{retained: 1, durable_through: durable} = status(reopened)
      assert durable.position > committed.position
      sub = subscribe(reopened, "a", qos: 1)
      assert :ok = GravitonMQ.request(reopened, sub, 1)

      assert_receive {:graviton_mq, _, {:delivery, ^sub, _, %{payload: ^payload, retain: true}}},
                     2_000

      assert :ok = stop_supervised(id)
    end
  end

  test "different durable instances preserve independent retained states", context do
    {first, _} = broker(context)
    second_context = %{context | path: Path.join(context.parent, "other")}
    {second, _} = broker(second_context)
    publish(first, "a", "first", qos: 1, retain: true)
    assert %{retained: 0} = status(second)
    publish(second, "a", "second", qos: 1, retain: true)
    assert %{retained: 1} = status(first)
    assert %{retained: 1} = status(second)
  end

  defp connected(port, id) do
    {:ok, socket} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    on_exit(fn -> :gen_tcp.close(socket) end)

    send_packet(socket, %Connect{
      version: :v5,
      client_id: id,
      clean_start: true,
      properties: [session_expiry_interval: 60]
    })

    assert %Connack{reason_code: 0} = receive_packet(socket)
    socket
  end

  defp send_packet(socket, packet) do
    {:ok, encoded} = Packet.encode(packet)
    assert :ok = :gen_tcp.send(socket, encoded)
  end

  defp receive_packet(socket, bytes \\ <<>>) do
    case Packet.decode(bytes, :v5) do
      {:ok, packet, <<>>} ->
        packet

      {:more, _} ->
        assert {:ok, received} = :gen_tcp.recv(socket, 0, 2_000)
        receive_packet(socket, bytes <> received)
    end
  end
end
