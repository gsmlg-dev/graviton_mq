defmodule GravitonMQ.MQTT.Packet.Unsuback do
  @moduledoc "Immutable MQTT 3.1.1 / 5.0 UNSUBACK protocol data; no role behavior."

  @enforce_keys [:packet_id]
  defstruct [:packet_id, version: :v5, reason_codes: [], properties: []]

  @type t :: %__MODULE__{
          version: :v5 | :v3_1_1,
          packet_id: 1..65_535,
          reason_codes: [0..255],
          properties: GravitonMQ.MQTT.Codec.Properties.t()
        }
end
