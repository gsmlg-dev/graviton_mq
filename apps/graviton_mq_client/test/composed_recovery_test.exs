defmodule GravitonMQ.Client.ComposedRecoveryTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Client.MQTT.Checkpoint
  alias GravitonMQ.MQTT.{Broker, Client}
  alias GravitonMQ.MQTT.Packet.{Connect, Subscribe, Publish}
  alias GravitonMQ.MQTT.Codec.Packet

  defp wire(packet) do
    {:ok, encoded} = Packet.encode(packet)
    {:ok, decoded, <<>>} = Packet.decode(encoded, :v5)
    {decoded, encoded}
  end

  defp client(client_state, e, time) do
    {client_state, fx} = Client.transition(client_state, e)

    Enum.reduce(fx, {client_state, [], []}, fn
      {:send, packet, k}, {m, pkt, other} ->
        {m, []} = Client.transition(m, {:sent, m.generation, k, :ok, time})
        {packet, _} = wire(packet)
        {m, pkt ++ [packet], other}

      f, {m, pkt, other} ->
        {m, pkt, other ++ [f]}
    end)
  end

  defp broker(broker_state, e, time) do
    {broker_state, fx} = Broker.transition(broker_state, e)

    Enum.reduce(fx, {broker_state, [], []}, fn
      {:authorize, op, req, _}, {m, pkt, other} ->
        decision = if is_list(req), do: Enum.map(req, fn _ -> :ok end), else: {:ok, :user}

        {m, more, side} =
          broker(m, {:auth_result, op, m.operations[op].generation, decision, time}, time)

        {m, pkt ++ more, other ++ side}

      {:send, id, g, s, packet}, {m, pkt, other} ->
        {m, []} = Broker.transition(m, {:write_result, id, g, s, :ok, time})
        {packet, _} = wire(packet)
        {m, pkt ++ [packet], other}

      f, {m, pkt, other} ->
        {m, pkt, other ++ [f]}
    end)
  end

  defp receive_at_broker(broker_state, packet, g, time) do
    {packet, wire} = wire(packet)
    broker(broker_state, {:packet, g, g, packet, wire, time}, time)
  end

  defp receive_at_client(client_state, packet, time),
    do: client(client_state, {:packet, client_state.generation, packet, time}, time)

  for boundary <- [:before_pubrec, :after_pubrec], recovery <- [:reconnect, :checkpoint] do
    test "QoS 2 #{boundary} via #{recovery} keeps the link usable" do
      run(unquote(boundary) == :after_pubrec, unquote(recovery))
    end
  end

  defp run(pubrec_received, recovery) do
    {:ok, broker_state} = Broker.new()

    {:ok, client_state} =
      Client.new(
        %Connect{
          version: :v5,
          client_id: "receiver",
          clean_start: true,
          properties: [session_expiry_interval: 60]
        },
        reconnect_max: 2,
        max_deliveries: 1
      )

    fresh = client_state
    {client_state, _, _} = client(client_state, :start, 0)
    {client_state, [connect], _} = client(client_state, {:transport_up, 1, 1}, 1)
    {broker_state, _, _} = broker(broker_state, {:connection_open, 1, 1, 1}, 1)
    {broker_state, [ack], _} = receive_at_broker(broker_state, connect, 1, 2)
    {client_state, [], _} = receive_at_client(client_state, ack, 3)

    {client_state, [sub], _} =
      client(
        client_state,
        {:subscribe, 1, %Subscribe{packet_id: 0, subscriptions: [{"a", 2}]}, 4},
        4
      )

    {broker_state, [sa], _} = receive_at_broker(broker_state, sub, 1, 5)
    {client_state, [], _} = receive_at_client(client_state, sa, 6)
    {client_state, [], _} = client(client_state, {:demand, 1, 7}, 7)
    {packet, encoded} = wire(%Publish{topic: "a", qos: 2, payload: "once", packet_id: 1})

    {broker_state, [message], _} =
      broker(
        broker_state,
        {:host_operation, 1, 1, {:as, :host, {:publish, packet, encoded}}, 8},
        8
      )

    {client_state, [], [{:notify, {:delivery, id, _}}]} =
      receive_at_client(client_state, message, 9)

    {client_state, [pubrec], _} = client(client_state, {:ack, id, 10}, 10)

    broker_state =
      if pubrec_received,
        do: elem(receive_at_broker(broker_state, pubrec, 1, 11), 0),
        else: broker_state

    {broker_state, _, _} = broker(broker_state, {:connection_down, 1, 1, :abnormal, 12}, 12)

    client_state =
      case recovery do
        :reconnect ->
          {client_state, _, _} = client(client_state, {:transport_down, 1, :closed, 12}, 12)
          {client_state, _, _} = client(client_state, {:retry, 13}, 13)
          client_state

        :checkpoint ->
          meta = %{next_operation: 2, deadlines: %{}, results: %{}}
          {:ok, snap} = Checkpoint.capture(client_state, meta, 11, 100_000)
          {:ok, client_state, _} = Checkpoint.restore(snap, fresh, 12, 100_001)
          {client_state, _, _} = client(client_state, :start, 13)
          client_state
      end

    {broker_state, _, _} = broker(broker_state, {:connection_open, 2, 2, 14}, 14)

    {client_state, [connect], _} =
      client(client_state, {:transport_up, client_state.generation, 14}, 14)

    {broker_state, [ack, resent], _} = receive_at_broker(broker_state, connect, 2, 15)
    assert ack.session_present

    if pubrec_received,
      do: assert(is_struct(resent, GravitonMQ.MQTT.Packet.Pubrel)),
      else: assert(resent.dup)

    # No unsolicited PUBREC. Only the peer knows whether it received the previous one.
    assert {client_state, [], [{:notify, {:connected, _}}]} =
             receive_at_client(client_state, ack, 16)

    {client_state, [response], []} = receive_at_client(client_state, resent, 17)
    {broker_state, more, []} = receive_at_broker(broker_state, response, 2, 18)

    {broker_state, client_state} =
      if pubrec_received do
        [] = more
        {broker_state, client_state}
      else
        [pubrel] = more
        {client_state, [comp], []} = receive_at_client(client_state, pubrel, 19)
        {broker_state, [], []} = receive_at_broker(broker_state, comp, 2, 20)
        {broker_state, client_state}
      end

    assert broker_state.connections[2].send_quota == 1
    assert MapSet.size(client_state.received_inflight) == 0
    [] = broker_state.sessions["receiver"].deliveries
    0 = map_size(client_state.incoming)
    0 = map_size(client_state.deliveries)
    {packet, encoded} = wire(%Publish{topic: "a", qos: 2, payload: "next", packet_id: 1})
    {client_state, [], _} = client(client_state, {:demand, 1, 21}, 21)

    {_, [message], _} =
      broker(
        broker_state,
        {:host_operation, 1, 2, {:as, :host, {:publish, packet, encoded}}, 21},
        21
      )

    {_, [], [{:notify, {:delivery, _, %{payload: "next"}}}]} =
      receive_at_client(client_state, message, 22)
  end
end
