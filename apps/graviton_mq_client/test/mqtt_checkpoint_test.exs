defmodule GravitonMQ.MQTTClient.CheckpointTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Client.MQTT.Checkpoint
  alias GravitonMQ.MQTT.Client, as: Machine
  alias GravitonMQ.MQTT.Packet.{Connect, Publish}

  test "checkpoint excludes credentials and rebases all retained deadlines through downtime" do
    assert Code.ensure_loaded?(Checkpoint)

    connect = %Connect{
      version: :v5,
      clean_start: true,
      client_id: "persistent",
      username: "private-user",
      password: "private-pass",
      properties: [session_expiry_interval: 60]
    }

    {:ok, fresh} = Machine.new(connect)
    packet = %Publish{qos: 2, packet_id: 7, topic: "a", payload: "body"}

    entry = %{
      ref: 1,
      kind: :publish,
      packet: packet,
      order: 1,
      sent: true,
      qos2_phase: :await_pubcomp,
      release_order: 2,
      expiry_deadline: 9_000
    }

    delivery = %{
      packet: packet,
      delivered: true,
      ack_pending: true,
      ack_sent: true,
      received_at: 500,
      qos2_phase: :await_pubrel
    }

    machine = %{
      fresh
      | phase: :connected,
        session_available: true,
        ever_connected: true,
        outbound: %{1 => entry},
        incoming: %{7 => 1},
        deliveries: %{1 => delivery},
        subscriptions: %{"a/#" => 2},
        next_delivery_id: 2,
        next_order: 3
    }

    meta = %{next_operation: 2, deadlines: %{1 => 8_000}, results: %{}}
    assert {:ok, snapshot} = Checkpoint.capture(machine, meta, 1_000, 100_000)
    refute inspect(snapshot) =~ "private-user"
    refute inspect(snapshot) =~ "private-pass"
    assert {:ok, recovered, meta} = Checkpoint.restore(snapshot, fresh, -10_000, 103_000)
    assert recovered.phase == :idle
    assert recovered.outbound[1].qos2_phase == :await_pubcomp
    assert recovered.outbound[1].expiry_deadline == -5_000
    assert recovered.deliveries[1].received_at == -13_500
    assert recovered.deliveries[1].delivered
    assert recovered.subscriptions == %{"a/#" => 2}
    assert meta.deadlines[1] == -6_000
    assert recovered.disconnected_at == -10_000
  end

  test "v1 QoS1 PUBACK in doubt is retired on restore, preserving unsent host decisions" do
    {:ok, fresh} = Machine.new(%Connect{version: :v5, clean_start: true, client_id: "one"})

    old = %{
      packet: %Publish{qos: 1, packet_id: 7, topic: "a", payload: "old"},
      delivered: true,
      ack_pending: true,
      ack_sent: true,
      received_at: 0,
      qos2_phase: nil
    }

    waiting = %{old | ack_sent: false, packet: %{old.packet | packet_id: 8}}

    machine = %{
      fresh
      | incoming: %{7 => 1, 8 => 2},
        deliveries: %{1 => old, 2 => waiting},
        next_delivery_id: 3
    }

    meta = %{next_operation: 1, deadlines: %{}, results: %{}}
    {:ok, snapshot} = Checkpoint.capture(machine, meta, 0, 0)
    {:ok, restored, _} = Checkpoint.restore(snapshot, fresh, 0, 0)
    assert restored.incoming == %{8 => 2}
    assert restored.deliveries == %{2 => waiting}
    assert restored.next_delivery_id == 3
  end

  test "v1 QoS2 in-doubt PUBCOMP retires on restore while uncompleted PUBREC survives" do
    alias GravitonMQ.MQTT.Packet.{Connack, Pubcomp, Pubrel}

    {:ok, fresh} =
      Machine.new(
        %Connect{
          version: :v5,
          clean_start: true,
          client_id: "persistent",
          properties: [session_expiry_interval: 60]
        },
        max_deliveries: 2
      )

    old = %{
      packet: %Publish{qos: 2, packet_id: 7, topic: "a", payload: "old"},
      delivered: true,
      ack_pending: true,
      ack_sent: true,
      received_at: 0,
      qos2_phase: :completing
    }

    waiting = %{old | qos2_phase: :await_pubrel, packet: %{old.packet | packet_id: 8}}

    machine = %{
      fresh
      | session_available: true,
        ever_connected: true,
        incoming: %{7 => 1, 8 => 2},
        deliveries: %{1 => old, 2 => waiting},
        next_delivery_id: 3
    }

    meta = %{next_operation: 1, deadlines: %{}, results: %{}}
    {:ok, snapshot} = Checkpoint.capture(machine, meta, 0, 0)
    {:ok, restored, _} = Checkpoint.restore(snapshot, fresh, 0, 0)
    assert restored.incoming == %{8 => 2}
    assert restored.deliveries == %{2 => waiting}

    {state, _} = Machine.transition(restored, :start)

    {state, [{:send, %Connect{clean_start: false}, _}]} =
      Machine.transition(state, {:transport_up, 1, 1})

    connack = %Connack{version: :v5, session_present: true, reason_code: 0}
    {state, _} = Machine.transition(state, {:packet, 1, connack, 2})

    {state, [{:send, %Pubcomp{packet_id: 7, reason_code: 0x92}, _}]} =
      Machine.transition(state, {:packet, 1, %Pubrel{packet_id: 7}, 3})

    {state, [{:send, %Pubcomp{packet_id: 8, reason_code: 0}, _}]} =
      Machine.transition(state, {:packet, 1, %Pubrel{packet_id: 8}, 4})

    assert state.incoming == %{}
    assert state.deliveries == %{}
  end

  test "checkpoint rejects runtime operation identities and mismatched client ownership" do
    assert Code.ensure_loaded?(Checkpoint)
    {:ok, fresh} = Machine.new(%Connect{version: :v5, clean_start: true, client_id: "one"})

    assert {:error, _} =
             Checkpoint.capture(
               %{fresh | outbound: %{make_ref() => %{}}},
               %{next_operation: 1, deadlines: %{}, results: %{}},
               0,
               0
             )

    assert {:ok, snapshot} =
             Checkpoint.capture(fresh, %{next_operation: 1, deadlines: %{}, results: %{}}, 0, 0)

    {:ok, other} = Machine.new(%Connect{version: :v5, clean_start: true, client_id: "two"})
    assert {:error, :client_identity_mismatch} = Checkpoint.restore(snapshot, other, 0, 0)
  end

  test "protocol obligations without a live host request survive a checkpoint" do
    alias GravitonMQ.MQTT.Packet.{Connack, Pubrec}

    {:ok, fresh} =
      Machine.new(%Connect{
        version: :v5,
        clean_start: true,
        client_id: "terminal",
        properties: [session_expiry_interval: 60]
      })

    {state, _} = Machine.transition(fresh, :start)
    {state, _} = Machine.transition(state, {:transport_up, 1, 0})

    {state, _} =
      Machine.transition(
        state,
        {:packet, 1, %Connack{version: :v5, session_present: false, reason_code: 0}, 1}
      )

    {state, _} =
      Machine.transition(state, {:publish, 1, %Publish{topic: "a", payload: "x", qos: 2}, 2})

    {state, _} = Machine.transition(state, {:packet, 1, %Pubrec{packet_id: 1}, 3})
    {state, _} = Machine.transition(state, {:stop, 4})
    assert %{host_completed: true} = state.outbound[1]

    meta = %{
      next_operation: 2,
      deadlines: %{},
      results: %{1 => %{kind: :publish, result: {:error, :unknown_outcome}}}
    }

    assert {:ok, snapshot} = Checkpoint.capture(state, meta, 4, 1000)
    assert {:ok, restored, _} = Checkpoint.restore(snapshot, fresh, 100, 1001)
    assert %{host_completed: true, qos2_phase: :await_pubcomp} = restored.outbound[1]

    assert {:error, :invalid_checkpoint_schema} =
             Checkpoint.restore(
               put_in(snapshot.machine.outbound[1].host_completed, :forged),
               fresh,
               100,
               1001
             )
  end

  test "an old online snapshot does not invent an earlier network disconnect" do
    alias GravitonMQ.MQTT.Packet.{Connack, Pubrec, Pubrel}

    {:ok, fresh} =
      Machine.new(%Connect{
        version: :v5,
        clean_start: true,
        client_id: "online",
        properties: [session_expiry_interval: 1]
      })

    {state, _} = Machine.transition(fresh, :start)
    {state, _} = Machine.transition(state, {:transport_up, 1, 0})

    {state, _} =
      Machine.transition(
        state,
        {:packet, 1, %Connack{version: :v5, session_present: false, reason_code: 0}, 1}
      )

    {state, _} =
      Machine.transition(state, {:publish, 1, %Publish{topic: "a", payload: "x", qos: 2}, 2})

    {state, _} = Machine.transition(state, {:packet, 1, %Pubrec{packet_id: 1}, 3})
    meta = %{next_operation: 2, deadlines: %{1 => 60_000}, results: %{}}
    assert {:ok, snapshot} = Checkpoint.capture(state, meta, 4, 1_000)
    assert snapshot.machine.disconnected_at == nil
    assert {:ok, restored, meta} = Checkpoint.restore(snapshot, fresh, 10_000, 6_000)
    assert meta.deadlines[1] == 64_996
    assert restored.disconnected_at == 10_000
    {restored, _} = Machine.transition(restored, :start)

    {restored, [{:send, connect, :connect}]} =
      Machine.transition(restored, {:transport_up, 1, 10_001})

    refute connect.clean_start

    {_state, effects} =
      Machine.transition(
        restored,
        {:packet, 1, %Connack{version: :v5, session_present: true, reason_code: 0}, 10_002}
      )

    assert Enum.any?(effects, &match?({:send, %Pubrel{packet_id: 1}, _}, &1))

    # A known offline instant still includes all downtime and expires normally.
    assert {:ok, offline} = Checkpoint.capture(%{state | disconnected_at: 3}, meta, 4, 1_000)
    assert {:ok, restored, _} = Checkpoint.restore(offline, fresh, 10_000, 6_000)
    {restored, _} = Machine.transition(restored, :start)
    {_, [{:send, connect, :connect}]} = Machine.transition(restored, {:transport_up, 1, 10_001})
    assert connect.clean_start
  end

  test "recovery rejects forged schema fields and inconsistent ownership indexes" do
    {:ok, fresh} = Machine.new(%Connect{version: :v5, clean_start: true, client_id: "one"})

    assert {:ok, snapshot} =
             Checkpoint.capture(
               fresh,
               %{next_operation: 1, deadlines: %{}, results: %{}},
               0,
               1000
             )

    for malformed <- [
          Map.put(snapshot, :credentials, "secret"),
          put_in(snapshot.machine.next_packet_id, 0),
          put_in(snapshot.machine.incoming, %{7 => 1}),
          put_in(snapshot.machine.subscriptions, %{"bad/#/tail" => 2}),
          put_in(snapshot.meta.deadlines, %{1 => 1000}),
          put_in(snapshot.meta.results, %{1 => %{kind: :publish, result: {:ok, :sent}}})
        ] do
      assert {:error, :invalid_checkpoint_schema} = Checkpoint.restore(malformed, fresh, 0, 1000)
    end
  end

  test "wall-clock rollback explicitly rejects recovery" do
    {:ok, fresh} = Machine.new(%Connect{version: :v5, clean_start: true, client_id: "one"})

    assert {:ok, snapshot} =
             Checkpoint.capture(
               fresh,
               %{next_operation: 1, deadlines: %{}, results: %{}},
               100,
               1000
             )

    assert {:error, :wall_clock_regressed} = Checkpoint.restore(snapshot, fresh, -100, 500)
  end

  test "durable content ignores keep-alive bookkeeping but tracks retained state" do
    connect = %Connect{
      version: :v5,
      clean_start: true,
      client_id: "idle",
      keep_alive: 1,
      properties: [session_expiry_interval: 60]
    }

    {:ok, machine} = Machine.new(connect)
    {machine, _} = Machine.transition(machine, :start)
    {machine, _} = Machine.transition(machine, {:transport_up, 1, 0})

    {machine, _} =
      Machine.transition(
        machine,
        {:packet, 1,
         %GravitonMQ.MQTT.Packet.Connack{version: :v5, session_present: false, reason_code: 0}, 1}
      )

    meta = %{next_operation: 1, deadlines: %{}, results: %{}}
    saved = Checkpoint.content(machine, meta)

    {idle, []} = Machine.transition(machine, {:tick, 1, 500})
    assert Checkpoint.content(idle, meta) == saved

    {pinged, [{:send, _, :ping}]} = Machine.transition(idle, {:tick, 1, 1_001})
    {pinged, _} = Machine.transition(pinged, {:sent, 1, :ping, :ok, 1_001})
    assert pinged.ping_at != machine.ping_at
    assert Checkpoint.content(pinged, meta) == saved

    {stale, []} = Machine.transition(pinged, {:tick, 0, 1_002})
    assert Checkpoint.content(stale, meta) == saved

    refute Checkpoint.content(pinged, %{meta | next_operation: 2}) == saved

    {offline, _} = Machine.transition(pinged, {:transport_down, 1, :closed, 1_003})
    refute Checkpoint.content(offline, meta) == saved
  end

  test "shared subscription filters are valid checkpoint content" do
    {:ok, fresh} = Machine.new(%Connect{version: :v5, clean_start: true, client_id: "one"})
    machine = %{fresh | subscriptions: %{"$share/g/a/#" => 1}}
    meta = %{next_operation: 1, deadlines: %{}, results: %{}}
    assert {:ok, snapshot} = Checkpoint.capture(machine, meta, 0, 1_000)
    assert snapshot.version == 1
    assert {:ok, recovered, _} = Checkpoint.restore(snapshot, fresh, 0, 1_000)
    assert recovered.subscriptions == %{"$share/g/a/#" => 1}
  end

  test "persisted publications never carry a hop-local Topic Alias" do
    {:ok, fresh} = Machine.new(%Connect{version: :v5, clean_start: true, client_id: "one"})
    meta = %{next_operation: 2, deadlines: %{1 => 9_000}, results: %{}}

    packet = %Publish{
      qos: 1,
      packet_id: 3,
      topic: "a",
      payload: "x",
      properties: [topic_alias: 1]
    }

    entry = %{ref: 1, kind: :publish, packet: packet, order: 1, sent: true, expiry_deadline: nil}
    machine = %{fresh | outbound: %{1 => entry}, next_order: 2}
    assert {:error, :invalid_checkpoint_schema} = Checkpoint.capture(machine, meta, 0, 1_000)
  end

  test "a stored resolved delivery larger than the receive limit is valid checkpoint content" do
    limits = %GravitonMQ.MQTT.Codec.Limits{max_packet_size: 100}

    {:ok, fresh} =
      Machine.new(%Connect{version: :v5, clean_start: true, client_id: "one"}, limits: limits)

    packet = %Publish{
      qos: 0,
      topic: String.duplicate("t", 40),
      payload: String.duplicate("p", 60)
    }

    {:ok, encoded} = GravitonMQ.MQTT.Codec.Packet.encode(packet)
    assert byte_size(encoded) > 100

    entry = %{
      packet: packet,
      delivered: false,
      ack_pending: false,
      ack_sent: false,
      received_at: 1,
      qos2_phase: nil
    }

    machine = %{fresh | deliveries: %{1 => entry}, next_delivery_id: 2}
    meta = %{next_operation: 1, deadlines: %{}, results: %{}}
    assert {:ok, snapshot} = Checkpoint.capture(machine, meta, 0, 1_000)
    assert {:ok, recovered, _} = Checkpoint.restore(snapshot, fresh, 0, 1_000)
    assert recovered.deliveries[1].packet == packet
  end
end
