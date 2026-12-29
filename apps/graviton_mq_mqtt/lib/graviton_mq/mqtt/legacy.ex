defmodule GravitonMQ.MQTT.Legacy do
  @moduledoc """
  MQTT 3.1.1 wire boundary. The shared machines operate on normalized packets.
  No v5 properties or error acknowledgements leak onto a 3.1.1 connection.
  """

  alias GravitonMQ.MQTT.Codec.Packet

  alias GravitonMQ.MQTT.Packet.{
    Connect,
    Connack,
    Suback,
    Unsuback,
    Disconnect,
    Puback,
    Pubrec,
    Pubrel,
    Pubcomp
  }

  def expiry(true), do: 0
  def expiry(false), do: 0xFFFF_FFFF

  def incoming(%{version: :v5} = packet), do: packet

  def incoming(%Connect{} = packet),
    do: %{
      packet
      | version: :v5,
        properties: [session_expiry_interval: expiry(packet.clean_start)]
    }

  # The client host API sends one filter per UNSUBSCRIBE. The wire ACK
  # contains only the identifier and acknowledges the whole request.
  def incoming(%Unsuback{} = packet), do: %{packet | version: :v5, reason_codes: [0]}
  def incoming(packet), do: %{packet | version: :v5}

  # Bounds for the client machine and its checkpoint apply to the wire
  # representation. Undo only synthetic fields, so unsupported properties or
  # subscription flags still fail codec validation.
  def encode_client(%Connect{} = packet, :v3_1_1, limits),
    do: Packet.encode(outgoing(packet, :client), limits)

  def encode_client(%Pubcomp{reason_code: 0x92} = packet, :v3_1_1, limits),
    do: Packet.encode(outgoing(packet, :client), limits)

  def encode_client(%Unsuback{reason_codes: [0]} = packet, :v3_1_1, limits),
    do: Packet.encode(%{packet | version: :v3_1_1, reason_codes: []}, limits)

  def encode_client(%{version: :v5} = packet, :v3_1_1, limits),
    do: Packet.encode(%{packet | version: :v3_1_1}, limits)

  def encode_client(packet, _version, limits), do: Packet.encode(packet, limits)

  def outgoing(%Connect{} = packet, :client), do: %{packet | version: :v3_1_1, properties: []}

  def outgoing(%Connack{} = packet, :broker) do
    code =
      case packet.reason_code do
        0 -> 0
        0x84 -> 1
        0x85 -> 2
        0x86 -> 4
        0x87 -> 5
        _ -> 3
      end

    %{packet | version: :v3_1_1, properties: [], reason_code: code}
  end

  def outgoing(%Suback{} = packet, :broker) do
    codes = Enum.map(packet.reason_codes, fn q -> if q in 0..2, do: q, else: 0x80 end)
    %{packet | version: :v3_1_1, properties: [], reason_codes: codes}
  end

  def outgoing(%Unsuback{reason_codes: codes} = packet, :broker) do
    if Enum.all?(codes, &(&1 in [0, 0x11])),
      do: %{packet | version: :v3_1_1, properties: [], reason_codes: []},
      else: :close
  end

  def outgoing(%Disconnect{}, :broker), do: :close
  def outgoing(%Disconnect{reason_code: reason}, :client) when reason != 0, do: :close

  def outgoing(%mod{reason_code: code} = packet, _)
      when mod in [Puback, Pubrec, Pubrel, Pubcomp] do
    if code < 0x80 or (mod == Pubcomp and code == 0x92),
      do: %{packet | version: :v3_1_1, reason_code: 0, properties: []},
      else: :close
  end

  def outgoing(%{properties: _} = packet, _), do: %{packet | version: :v3_1_1, properties: []}
  def outgoing(packet, _), do: %{packet | version: :v3_1_1}
end
