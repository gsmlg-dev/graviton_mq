defmodule GravitonMQ.MQTT.Packet.Pingreq do
  @moduledoc "Immutable MQTT 3.1.1 / 5.0 PINGREQ protocol data; no role behavior."

  defstruct version: :v5

  @type t :: %__MODULE__{
          version: :v5 | :v3_1_1
        }
end
