defmodule GravitonMQ.MQTT.Codec.Error do
  @moduledoc "Structured codec failures; peer input is never rescued into success."

  @enforce_keys [:operation, :class, :reason]
  defstruct [:operation, :class, :reason, :offset, details: %{}]

  @type operation :: :frame_decode | :frame_encode | :packet_decode | :packet_encode
  @type class :: :malformed | :unsupported | :limit_exceeded | :invalid_value
  @type t :: %__MODULE__{
          operation: operation(),
          class: class(),
          reason: atom(),
          offset: non_neg_integer() | nil,
          details: map()
        }

  @doc "Retains the protocol reason without leaking decoder details to a connection."
  def protocol_reason(%__MODULE__{
        reason: :invalid_property_value,
        details: %{property: :topic_alias}
      }),
      do: {:malformed, :invalid_topic_alias}

  def protocol_reason(%__MODULE__{class: class, reason: reason}), do: {class, reason}

  @doc "MQTT 5 DISCONNECT reason for a decode failure."
  def disconnect_code({:limit_exceeded, :packet_too_large}), do: 0x95
  def disconnect_code({_, :invalid_topic_alias}), do: 0x94
  def disconnect_code({_, :shared_subscription_no_local}), do: 0x82
  def disconnect_code(_), do: 0x81

  @doc false
  def new(operation, class, reason, details \\ %{}) do
    %__MODULE__{operation: operation, class: class, reason: reason, details: details}
  end
end
