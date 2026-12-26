defmodule GravitonMQ.Runtime.MQTT.ConnectionTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.MQTT.Codec.{Limits, Packet}
  alias GravitonMQ.MQTT.Packet.Puback
  alias GravitonMQ.Runtime.MQTT.Connection

  test "the 64th subscriber ACK waits for the broker before the next ACK can enter" do
    task = parse_burst(for(id <- 1..65, do: %Puback{packet_id: id}))

    for id <- 1..63 do
      assert_receive {:"$gen_cast", {:ack, 1, 2, %Puback{packet_id: ^id}, _}}
    end

    assert_receive {:"$gen_call", from, {:packet, 1, 2, %Puback{packet_id: 64}, _}}
    refute_received {:"$gen_cast", _}
    GenServer.reply(from, :ok)
    assert_receive {:"$gen_cast", {:ack, 1, 2, %Puback{packet_id: 65}, _}}
    assert Task.await(task).ack_window == 1
  end

  test "large ACKs always take the synchronous path" do
    packet = %Puback{packet_id: 1, properties: [reason_string: String.duplicate("x", 256)]}
    task = parse_burst([packet])
    assert_receive {:"$gen_call", from, {:packet, 1, 2, ^packet, _}}
    GenServer.reply(from, :ok)
    assert Task.await(task).ack_window == 0
  end

  defp parse_burst(packets) do
    broker = self()

    Task.async(fn ->
      encoded =
        for packet <- packets do
          {:ok, bytes} = Packet.encode(packet)
          bytes
        end

      # Leave a PINGREQ in the buffer so that no socket is needed to rearm.
      state = %{
        config: %{limits: Limits.default()},
        version: :v5,
        buffer: IO.iodata_to_binary([encoded, <<0xC0, 0>>]),
        closing: false,
        broker: broker,
        id: 1,
        generation: 2,
        ack_window: 0
      }

      Enum.reduce(packets, state, fn _, state ->
        {:noreply, state} = Connection.handle_info(:parse, state)
        state
      end)
    end)
  end
end
