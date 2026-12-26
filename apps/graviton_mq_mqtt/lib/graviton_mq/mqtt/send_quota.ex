defmodule GravitonMQ.MQTT.SendQuota do
  @moduledoc false

  alias GravitonMQ.MQTT.Packet.Publish

  # MQTT 5 §4.9 resets the numeric quota on every Network Connection.
  # A PUBCOMP for a resumed PUBREL replenishes it even when the corresponding
  # PUBLISH was sent on a previous connection. MQTT-3.3.4-7/9 also bound the
  # outstanding QoS 1/2 PUBLISH packets on this connection. Track their IDs
  # separately so a late completion cannot free another publication's slot.
  def reset(state, limit) do
    %{state | initial_send_quota: limit, send_quota: limit, sent_inflight: MapSet.new()}
  end

  def available?(state) do
    state.send_quota > 0 and MapSet.size(state.sent_inflight) < state.initial_send_quota
  end

  def sent(state, %Publish{qos: qos, packet_id: id}) when qos in [1, 2] do
    %{
      state
      | send_quota: state.send_quota - 1,
        sent_inflight: MapSet.put(state.sent_inflight, id)
    }
  end

  def sent(state, _packet), do: state

  def acknowledged(state, id) do
    %{
      state
      | send_quota: min(state.initial_send_quota, state.send_quota + 1),
        sent_inflight: MapSet.delete(state.sent_inflight, id)
    }
  end
end
