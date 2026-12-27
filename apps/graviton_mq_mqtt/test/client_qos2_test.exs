defmodule GravitonMQ.MQTT.ClientQoS2Test do
  use ExUnit.Case, async: true
  alias GravitonMQ.MQTT.Client

  alias GravitonMQ.MQTT.Packet.{
    Connect,
    Connack,
    Publish,
    Puback,
    Pubrec,
    Pubrel,
    Pubcomp,
    Subscribe,
    Will
  }

  defp online(properties \\ [], options \\ []) do
    connect = %Connect{
      version: :v5,
      client_id: "qos2",
      clean_start: true,
      keep_alive: 10,
      properties: [session_expiry_interval: 60] ++ Keyword.get(options, :connect_properties, [])
    }

    {:ok, state} = Client.new(connect, Keyword.put_new(options, :reconnect_max, 2))
    {state, _} = Client.transition(state, :start)
    {state, _} = Client.transition(state, {:transport_up, 1, 0})

    {state, _} =
      Client.transition(
        state,
        {:packet, 1,
         %Connack{version: :v5, session_present: false, reason_code: 0, properties: properties},
         1}
      )

    state
  end

  defp packet(state, packet, now \\ 10),
    do: Client.transition(state, {:packet, state.generation, packet, now})

  defp publish(state, ref \\ :op, properties \\ []) do
    Client.transition(
      state,
      {:publish, ref, %Publish{topic: "a", payload: "x", qos: 2, properties: properties}, 2}
    )
  end

  defp resume(state, properties \\ [], now \\ 20) do
    {state, _} = Client.transition(state, {:transport_down, state.generation, :closed, now})
    {state, _} = Client.transition(state, {:retry, now + 1})

    {state, [{:send, connect, :connect}]} =
      Client.transition(state, {:transport_up, state.generation, now + 2})

    refute connect.clean_start

    packet(
      state,
      %Connack{version: :v5, session_present: true, reason_code: 0, properties: properties},
      now + 3
    )
  end

  test "QoS2 completes at PUBCOMP and positive PUBREC holds receive quota" do
    {state, [{:send, %Publish{qos: 2, packet_id: 1}, _}]} = publish(online(receive_maximum: 1))
    {state, [{:send, release, _}]} = packet(state, struct!(Pubrec, packet_id: 1))
    assert release == struct!(Pubrel, packet_id: 1)
    {^state, [{:notify, {:operation, :two, {:error, :inflight_full}}}]} = publish(state, :two)

    {state, [{:notify, {:operation, :op, {:ok, :pubcomp}}}]} =
      packet(state, struct!(Pubcomp, packet_id: 1))

    assert state.outbound == %{}
    assert {_, [{:send, %Publish{packet_id: 2}, _}]} = publish(state, :two)
  end

  test "negative PUBREC releases identifier quota without PUBREL or success" do
    {state, _} = publish(online(receive_maximum: 1))

    {state, [{:notify, {:operation, :op, {:error, {:pubrec, 0x97}}}}]} =
      packet(state, struct!(Pubrec, packet_id: 1, reason_code: 0x97))

    assert {_, [{:send, %Publish{}, _}]} = publish(state, :two)
  end

  test "reconnect before PUBREC resends original PUBLISH with DUP and after PUBREC only PUBREL" do
    {state, _} = publish(online(), :op, message_expiry_interval: 1)
    {state, effects} = resume(state, [], 2_000)
    assert Enum.any?(effects, &match?({:send, %Publish{qos: 2, packet_id: 1, dup: true}, _}, &1))
    {state, _} = packet(state, struct!(Pubrec, packet_id: 1))
    {_state, effects} = resume(state, [receive_maximum: 1, maximum_qos: 1], 3_000)
    assert Enum.any?(effects, &match?({:send, %{__struct__: Pubrel, packet_id: 1}, _}, &1))
    refute Enum.any?(effects, &match?({:send, %Publish{}, _}, &1))
  end

  test "PUBREL resumption and duplicate PUBREC proceed while fresh PUBLISH quota is exhausted" do
    {state, _} = publish(online(receive_maximum: 1))
    {state, _} = packet(state, struct!(Pubrec, packet_id: 1))
    {state, effects} = packet(state, struct!(Pubrec, packet_id: 1))
    assert [{:send, %{__struct__: Pubrel}, _}] = effects
    {state, effects} = resume(state, receive_maximum: 1)
    assert Enum.any?(effects, &match?({:send, %{__struct__: Pubrel}, _}, &1))
    assert {_, [{:send, %Publish{packet_id: 2}, _}]} = publish(state, :two)
  end

  test "an old PUBCOMP credits quota without opening a second current PUBLISH slot" do
    for reason <- [0, 0x92] do
      {state, _} = publish(online(), :first)
      {state, _} = packet(state, %Pubrec{packet_id: 1})
      {state, effects} = resume(state, receive_maximum: 1)
      assert [{:notify, {:connected, _}}, {:send, %Pubrel{packet_id: 1}, _}] = effects
      {state, [{:send, %Publish{packet_id: 2}, _}]} = publish(state, :second)

      {state, [{:notify, {:operation, :first, _}}]} =
        packet(state, %Pubcomp{packet_id: 1, reason_code: reason})

      assert state.send_quota == 1

      {^state, [{:notify, {:operation, :third, {:error, :inflight_full}}}]} =
        publish(state, :third)

      {state, [{:send, %Pubrel{packet_id: 2}, _}]} = packet(state, %Pubrec{packet_id: 2})

      {^state, [{:notify, {:operation, :third, {:error, :inflight_full}}}]} =
        publish(state, :third)

      {state, _} = packet(state, %Pubcomp{packet_id: 2})
      assert {_, [{:send, %Publish{packet_id: 3}, _}]} = publish(state, :third)
    end
  end

  test "a resumed PUBREL completion cannot unblock a queued DUP ahead of its matching PUBACK" do
    {state, _} = publish(online(), :first)
    {state, _} = packet(state, %Pubrec{packet_id: 1})
    qos1 = %Publish{topic: "a", payload: "second", qos: 1}
    {state, _} = Client.transition(state, {:publish, :second, qos1, 11})
    {state, _} = publish(state, :third)
    {state, effects} = resume(state, receive_maximum: 1)

    assert [
             {:notify, {:connected, _}},
             {:send, %Pubrel{packet_id: 1}, _},
             {:send, %Publish{packet_id: 2, dup: true}, _}
           ] = effects

    {state, [{:notify, {:operation, :first, _}}]} = packet(state, %Pubcomp{packet_id: 1})
    assert state.send_quota == 1

    {state, [{:notify, {:operation, :second, _}}, {:send, %Publish{packet_id: 3, dup: true}, _}]} =
      packet(state, %Puback{packet_id: 2})

    {state, _} = packet(state, %Pubrec{packet_id: 3, reason_code: 0x97})
    assert {_, [{:send, %Publish{packet_id: 4}, _}]} = publish(state, :fourth)
  end

  test "inbound manual ownership ACK emits PUBREC and duplicate PUBLISH cannot redeliver" do
    state = online()
    {state, _} = Client.transition(state, {:demand, 2, 2})
    incoming = %Publish{topic: "a", payload: "x", qos: 2, packet_id: 9}
    {state, [{:notify, {:delivery, id, ^incoming}}]} = packet(state, incoming)
    {^state, []} = packet(state, %{incoming | dup: true})
    {state, [{:send, rec, _}]} = Client.transition(state, {:ack, id, 11})
    assert rec == struct!(Pubrec, packet_id: 9)
    {state, [{:send, ^rec, _}]} = packet(state, %{incoming | dup: true})
    {state, [{:send, comp, token}]} = packet(state, struct!(Pubrel, packet_id: 9))
    assert comp == struct!(Pubcomp, packet_id: 9)
    {state, _} = Client.transition(state, {:sent, state.generation, token, :ok, 12})
    assert state.incoming == %{}
    assert state.deliveries == %{}
    {state, [{:send, unknown, _}]} = packet(state, struct!(Pubrel, packet_id: 9))
    assert unknown == struct!(Pubcomp, packet_id: 9, reason_code: 0x92)
    assert {_, [{:notify, {:delivery, next, ^incoming}}]} = packet(state, incoming)
    assert next != id
  end

  test "PUBCOMP frees receive credit even if the peer uses a different ID before the receipt" do
    for max_deliveries <- [1, 2] do
      state = online([], max_deliveries: max_deliveries, connect_properties: [receive_maximum: 1])
      first = %Publish{topic: "a", payload: "1", qos: 2, packet_id: 9}
      second = %{first | packet_id: 10, payload: "2", qos: 1}
      {state, _} = Client.transition(state, {:demand, 1, 2})
      {state, [{:notify, {:delivery, id, _}}]} = packet(state, first)
      {state, [{:send, %Pubrec{}, _}]} = Client.transition(state, {:ack, id, 11})
      {_, effects} = packet(state, second, 12)
      assert {:close, :receive_maximum_exceeded} in effects

      {state, [{:send, %Pubcomp{}, token}]} = packet(state, %Pubrel{packet_id: 9}, 13)
      {state, []} = Client.transition(state, {:demand, 1, 14})
      {state, [{:notify, {:delivery, next, ^second}}]} = packet(state, second, 15)
      {state, []} = Client.transition(state, {:sent, 1, token, :ok, 16})
      assert state.received_inflight == MapSet.new([next])
      {_, effects} = packet(state, %{first | packet_id: 11}, 17)
      assert {:close, :receive_maximum_exceeded} in effects
    end
  end

  test "a lost PUBCOMP receipt cannot fill a resumed client's only delivery slot forever" do
    {state, _} = Client.transition(online([], max_deliveries: 1), {:demand, 1, 2})
    first = %Publish{topic: "a", payload: "1", qos: 2, packet_id: 9}
    {state, [{:notify, {:delivery, id, _}}]} = packet(state, first)
    {state, _} = Client.transition(state, {:ack, id, 11})
    {state, [{:send, %Pubcomp{}, _}]} = packet(state, %Pubrel{packet_id: 9}, 12)
    {state, _} = resume(state)
    {state, _} = Client.transition(state, {:demand, 1, 24})
    {_, [{:notify, {:delivery, _, _}}]} = packet(state, %{first | packet_id: 10}, 25)
  end

  test "identifier reuse is fenced against a late PUBCOMP write receipt" do
    {state, _} = Client.transition(online(), {:demand, 2, 2})
    incoming = %Publish{topic: "a", payload: "first", qos: 2, packet_id: 9}
    {state, [{:notify, {:delivery, first_id, _}}]} = packet(state, incoming)
    {state, _} = Client.transition(state, {:ack, first_id, 11})
    {state, [{:send, _, old_token}]} = packet(state, struct!(Pubrel, packet_id: 9))
    {state, [{:notify, {:delivery, new_id, _}}]} = packet(state, %{incoming | payload: "second"})
    {state, []} = Client.transition(state, {:sent, state.generation, old_token, :ok, 12})
    assert state.incoming[9] == new_id
    assert state.deliveries[new_id].packet.payload == "second"
  end

  test "expiry still finishes inbound QoS2 without an application delivery" do
    incoming = %Publish{
      topic: "a",
      payload: "expired",
      qos: 2,
      packet_id: 9,
      properties: [message_expiry_interval: 0]
    }

    {state, [{:send, %{__struct__: Pubrec}, _}]} = packet(online(), incoming)
    {_state, [{:send, %{__struct__: Pubcomp}, _}]} = packet(state, struct!(Pubrel, packet_id: 9))
  end

  test "inbound QoS2 ledger survives reconnect without delivering twice" do
    {state, _} = Client.transition(online(), {:demand, 1, 2})
    incoming = %Publish{topic: "a", payload: "x", qos: 2, packet_id: 9}
    {state, [{:notify, {:delivery, id, _}}]} = packet(state, incoming)
    {state, _} = Client.transition(state, {:ack, id, 11})
    {state, _} = resume(state)
    {state, effects} = packet(state, %{incoming | dup: true})
    assert [{:send, %{__struct__: Pubrec}, _}] = effects

    assert {_, [{:send, %{__struct__: Pubcomp}, _}]} =
             packet(state, struct!(Pubrel, packet_id: 9))
  end

  test "a recovered host ACK waits for this connection's PUBLISH and emits only one PUBREC" do
    {state, _} = Client.transition(online(), {:demand, 1, 2})
    incoming = %Publish{topic: "a", payload: "x", qos: 2, packet_id: 9}
    {state, [{:notify, {:delivery, id, _}}]} = packet(state, incoming)
    {state, [{:notify, {:connected, _}}]} = resume(state)

    # The broker may already have sent DUP, but the client has not seen it.
    {state, []} = Client.transition(state, {:ack, id, 24})
    assert state.deliveries[id].ack_pending
    refute state.deliveries[id].ack_sent
    {state, [{:notify, {:connected, _}}]} = resume(state, [], 25)

    {state, [{:send, %Pubrec{packet_id: 9}, _}]} = packet(state, %{incoming | dup: true}, 30)
    assert state.deliveries[id].qos2_phase == :await_pubrel
    {state, [{:send, %Pubcomp{packet_id: 9}, token}]} = packet(state, %Pubrel{packet_id: 9}, 31)
    {state, []} = Client.transition(state, {:sent, state.generation, token, :ok, 32})
    assert state.deliveries == %{}
  end

  test "a resumed QoS2 delivery cannot transfer a host decision to a different publication" do
    {state, _} = Client.transition(online(), {:demand, 1, 2})
    original = %Publish{topic: "a", payload: "x", qos: 2, packet_id: 9}
    {state, [{:notify, {:delivery, id, _}}]} = packet(state, original)
    {waiting, _} = resume(state)
    {acknowledged, []} = Client.transition(waiting, {:ack, id, 24})

    for before <- [waiting, acknowledged],
        other <- [
          %{original | dup: true, payload: "changed"},
          %{original | dup: true, topic: "b"},
          %{original | dup: true, properties: [content_type: "text/plain"]},
          original
        ] do
      {stopped, effects} = packet(before, other, 25)
      assert {:close, :packet_identifier_in_use} in effects
      refute Enum.any?(effects, &match?({:send, %Pubrec{}, _}, &1))
      assert stopped.deliveries[id] == before.deliveries[id]
      assert stopped.received_inflight == MapSet.new()
    end
  end

  test "a replay can use a fresh topic alias and reduced remaining expiry" do
    {state, _} = Client.transition(online([], topic_alias_maximum: 2), {:demand, 1, 2})

    original = %Publish{
      topic: "a",
      payload: "x",
      qos: 2,
      packet_id: 9,
      properties: [topic_alias: 1, message_expiry_interval: 5]
    }

    {state, [{:notify, {:delivery, id, _}}]} = packet(state, original)
    {state, _} = resume(state, [], 1_020)
    {state, []} = Client.transition(state, {:ack, id, 1_024})

    {state, []} =
      packet(state, %Publish{topic: "a", payload: "other", properties: [topic_alias: 2]}, 1_025)

    replay = %{
      original
      | dup: true,
        topic: "",
        properties: [topic_alias: 2, message_expiry_interval: 4]
    }

    {state, [{:send, %Pubrec{packet_id: 9}, _}]} = packet(state, replay, 1_026)
    assert state.deliveries[id].qos2_phase == :await_pubrel
    assert state.deliveries[id].packet.properties == [message_expiry_interval: 5]
  end

  test "recovered host ACKs wait for the corresponding replay even when acknowledged out of order" do
    {state, _} = Client.transition(online(), {:demand, 2, 2})
    first = %Publish{topic: "a", payload: "first", qos: 2, packet_id: 9}
    second = %{first | packet_id: 3, payload: "second"}
    {state, [{:notify, {:delivery, one, _}}]} = packet(state, first)
    {state, [{:notify, {:delivery, two, _}}]} = packet(state, second)
    {state, []} = Client.transition(state, {:ack, two, 12})
    {state, [{:notify, {:connected, _}}]} = resume(state)
    {state, []} = Client.transition(state, {:ack, one, 24})
    {state, [{:send, %Pubrec{packet_id: 9}, _}]} = packet(state, %{first | dup: true}, 25)
    assert {_, [{:send, %Pubrec{packet_id: 3}, _}]} = packet(state, %{second | dup: true}, 26)
  end

  test "a saved host decision cannot acknowledge a replay ahead of an earlier new PUBLISH" do
    {state, _} = Client.transition(online(), {:demand, 2, 2})
    old = %Publish{topic: "a", payload: "old", qos: 2, packet_id: 9}
    fresh = %{old | packet_id: 3, payload: "fresh"}
    {state, [{:notify, {:delivery, saved, _}}]} = packet(state, old)
    {state, _} = resume(state)
    {state, []} = Client.transition(state, {:ack, saved, 24})
    {state, [{:notify, {:delivery, live, _}}]} = packet(state, fresh, 25)
    {state, []} = packet(state, %{old | dup: true}, 26)
    {state, []} = packet(state, %{old | dup: true}, 27)

    {state, [{:send, %Pubrec{packet_id: 3}, _}, {:send, %Pubrec{packet_id: 9}, _}]} =
      Client.transition(state, {:ack, live, 28})

    assert {_, [{:send, %Pubrec{packet_id: 9}, _}]} = packet(state, %{old | dup: true}, 29)
  end

  test "a previous connection's unreplayed delivery cannot block new PUBREC" do
    state = online([], connect_properties: [receive_maximum: 1])
    {state, _} = Client.transition(state, {:demand, 2, 2})
    old = %Publish{topic: "a", payload: "old", qos: 2, packet_id: 9}
    {state, [{:notify, {:delivery, _, _}}]} = packet(state, old)
    {state, _} = resume(state)
    {state, [{:notify, {:delivery, fresh, _}}]} = packet(state, %{old | packet_id: 3}, 25)
    {state, [{:send, %Pubrec{packet_id: 3}, _}]} = Client.transition(state, {:ack, fresh, 26})
    {state, [{:send, %Pubcomp{packet_id: 3}, _}]} = packet(state, %Pubrel{packet_id: 3}, 27)
    assert state.received_inflight == MapSet.new()
    assert map_size(state.deliveries) == 1
  end

  test "an old PUBREL cancels a queued repeat PUBREC before identifier reuse" do
    {state, _} = Client.transition(online(), {:demand, 3, 2})
    old = %Publish{topic: "a", payload: "old", qos: 2, packet_id: 9}
    {state, [{:notify, {:delivery, saved, _}}]} = packet(state, old)
    {state, _} = Client.transition(state, {:ack, saved, 11})
    {state, _} = resume(state)
    {state, [{:notify, {:delivery, live, _}}]} = packet(state, %{old | packet_id: 3}, 25)
    {state, []} = packet(state, %{old | dup: true}, 26)
    {state, [{:send, %Pubcomp{packet_id: 9}, _}]} = packet(state, %Pubrel{packet_id: 9}, 27)
    {state, [{:notify, {:delivery, reused, _}}]} = packet(state, %{old | payload: "new"}, 28)
    {state, [{:send, %Pubrec{packet_id: 3}, _}]} = Client.transition(state, {:ack, live, 29})
    assert {_, [{:send, %Pubrec{packet_id: 9}, _}]} = Client.transition(state, {:ack, reused, 30})
  end

  test "Receive Maximum counts QoS1 and QoS2 together until final acknowledgement" do
    state = online([], max_deliveries: 1)
    {state, _} = packet(state, %Publish{topic: "a", payload: "x", qos: 2, packet_id: 1})
    {_state, effects} = packet(state, %Publish{topic: "a", payload: "y", qos: 1, packet_id: 2})
    assert {:close, :receive_maximum_exceeded} in effects
  end

  test "QoS2 subscribe and Will are allowed but negotiated Maximum QoS still constrains publish" do
    connect = %Connect{
      version: :v5,
      client_id: "qos2-will",
      clean_start: true,
      will: %Will{topic: "a", payload: "x", qos: 2}
    }

    assert {:ok, _} = Client.new(connect)

    assert {_, [{:send, %Subscribe{}, _}]} =
             Client.transition(
               online(),
               {:subscribe, :sub, %Subscribe{packet_id: 0, subscriptions: [{"a", 2}]}, 2}
             )

    assert {_, [{:notify, {:operation, :op, {:error, :qos_not_supported}}}]} =
             publish(online(maximum_qos: 1))
  end

  test "lost session and operation timeout report unknown outcome rather than success" do
    {state, _} = publish(online())
    {_state, effects} = Client.transition(state, {:operation_timeout, :op, 100})
    assert {:notify, {:operation, :op, {:error, :unknown_outcome}}} in effects
    {state, _} = packet(state, struct!(Pubrec, packet_id: 1))
    {state, _} = Client.transition(state, {:transport_down, 1, :closed, 20})
    {state, _} = Client.transition(state, {:retry, 21})
    {state, _} = Client.transition(state, {:transport_up, 2, 22})

    {_state, effects} =
      packet(state, %Connack{version: :v5, session_present: false, reason_code: 0})

    assert {:notify, {:operation, :op, {:error, :unknown_outcome}}} in effects
  end

  test "old incoming QoS2 handshakes do not consume the new connection receive quota" do
    {state, _} =
      Client.transition(
        online([], max_deliveries: 3, connect_properties: [receive_maximum: 1]),
        {:demand, 3, 2}
      )

    first = %Publish{topic: "a", payload: "first", qos: 2, packet_id: 1}
    {state, [{:notify, {:delivery, first_id, _}}]} = packet(state, first)
    {state, _} = Client.transition(state, {:ack, first_id, 11})
    {state, _} = resume(state)
    # A new Receive Maximum applies to packets received on this connection.
    # An old PUBREL completes session state without reserving a PUBLISH slot.
    {state, [{:notify, {:delivery, _, _}}]} = packet(state, %{first | packet_id: 2})
    {state, [{:send, %{__struct__: Pubcomp}, _}]} = packet(state, struct!(Pubrel, packet_id: 1))
    {_state, effects} = packet(state, %{first | packet_id: 3})
    assert {:close, :receive_maximum_exceeded} in effects
  end

  test "replayed PUBLISH reserves fresh receive quota even when the delivery already exists" do
    {state, _} =
      packet(online([], max_deliveries: 3, connect_properties: [receive_maximum: 1]), %Publish{
        topic: "a",
        payload: "x",
        qos: 2,
        packet_id: 1
      })

    {state, _} = resume(state)

    {state, []} =
      packet(state, %Publish{topic: "a", payload: "x", qos: 2, packet_id: 1, dup: true})

    {_state, effects} = packet(state, %Publish{topic: "a", payload: "x", qos: 2, packet_id: 2})
    assert {:close, :receive_maximum_exceeded} in effects
  end

  test "a QoS1 publication may reuse an identifier after PUBCOMP before its late write receipt" do
    {state, _} = Client.transition(online(), {:demand, 2, 2})

    {state, [{:notify, {:delivery, first_id, _}}]} =
      packet(state, %Publish{topic: "a", payload: "first", qos: 2, packet_id: 9})

    {state, _} = Client.transition(state, {:ack, first_id, 11})
    {state, [{:send, _, old_token}]} = packet(state, struct!(Pubrel, packet_id: 9))

    {state, [{:notify, {:delivery, new_id, _}}]} =
      packet(state, %Publish{topic: "a", payload: "second", qos: 1, packet_id: 9})

    {state, []} = Client.transition(state, {:sent, state.generation, old_token, :ok, 12})
    assert state.incoming[9] == new_id
  end

  test "PUBREC and PUBREL ordering follow their corresponding incoming packets" do
    {state, _} = Client.transition(online(), {:demand, 2, 2})

    {state, [{:notify, {:delivery, first, _}}]} =
      packet(state, %Publish{topic: "a", payload: "1", qos: 2, packet_id: 1})

    {state, [{:notify, {:delivery, second, _}}]} =
      packet(state, %Publish{topic: "a", payload: "2", qos: 2, packet_id: 2})

    {state, []} = Client.transition(state, {:ack, second, 12})

    {state, []} =
      packet(state, %Publish{topic: "a", payload: "2", qos: 2, packet_id: 2, dup: true})

    {_state, effects} = Client.transition(state, {:ack, first, 13})

    assert [
             {:send, %{__struct__: Pubrec, packet_id: 1}, _},
             {:send, %{__struct__: Pubrec, packet_id: 2}, _}
           ] = effects

    {state, _} = publish(online(), :first)
    {state, _} = publish(state, :second)
    {state, _} = packet(state, struct!(Pubrec, packet_id: 2))
    {state, _} = packet(state, struct!(Pubrec, packet_id: 1))
    {_state, effects} = resume(state)
    releases = for {:send, %{__struct__: Pubrel, packet_id: id}, _} <- effects, do: id
    assert releases == [2, 1]
  end

  test "PUBCOMP negative result and illegal early PUBCOMP cannot report success" do
    {state, _} = publish(online())
    {_stopped, effects} = packet(state, struct!(Pubcomp, packet_id: 1))
    assert {:close, :invalid_pubcomp} in effects
    {state, _} = packet(state, struct!(Pubrec, packet_id: 1))
    {_state, effects} = packet(state, struct!(Pubcomp, packet_id: 1, reason_code: 0x92))
    assert {:notify, {:operation, :op, {:error, {:pubcomp, 0x92}}}} in effects
  end

  test "incoming QoS2 responses honor peer packet size" do
    {state, _} = Client.transition(online(maximum_packet_size: 3), {:demand, 1, 2})

    {state, [{:notify, {:delivery, id, _}}]} =
      packet(state, %Publish{topic: "a", payload: "x", qos: 2, packet_id: 1})

    {_state, effects} = Client.transition(state, {:ack, id, 11})
    assert {:close, :peer_packet_size} in effects
    {_state, effects} = packet(online(maximum_packet_size: 4), struct!(Pubrel, packet_id: 99))
    assert {:close, :peer_packet_size} in effects
  end
end
