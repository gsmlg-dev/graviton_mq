defmodule GravitonMQ.Runtime.AMQP10.Publication do
  @moduledoc false
  alias GravitonMQ.AMQP10.Codec.Message
  alias GravitonMQ.Runtime.AMQP10.Terminus

  def digest(nil), do: nil
  def digest(bytes), do: :crypto.hash(:sha256, bytes)

  def valid_prefix?(nil, nil, _), do: true

  def valid_prefix?(prefix, hash, limit)
      when is_binary(prefix) and byte_size(prefix) in 1..65_536 and byte_size(prefix) <= limit,
      do: match?({:ok, _}, Message.received_position(prefix)) and digest(prefix) == hash

  def valid_prefix?(_, _, _), do: false

  def valid?(id, %{"tag" => tag} = record, limit) when is_binary(tag) and byte_size(tag) <= 32 do
    Terminus.publisher?(id) and
      case record do
        %{"status" => "accepted", "digest" => <<_::256>>} when map_size(record) == 3 ->
          true

        %{"status" => "partial", "prefix" => prefix, "digest" => hash}
        when map_size(record) == 4 ->
          valid_prefix?(prefix, hash, limit)

        _ ->
          false
      end
  end

  def valid?(_, _, _), do: false
end
