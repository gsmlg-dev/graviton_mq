defmodule GravitonMQ.Runtime.AMQP10.Terminus do
  @moduledoc false

  # The queue owns the only copy of each delivery. Its opaque consumer ID
  # binds this lease to the original container pair, role, name and principal.
  # The nonce separates successive incarnations of the same named terminus.
  def key(local, peer, identity), do: digest({local, peer, identity})
  def principal(value), do: digest(value)

  def encode(%{id: <<_::256>> = key, principal: <<_::256>> = principal, seconds: seconds})
      when seconds in 1..300 do
    <<"gqt", 1, key::binary, principal::binary, seconds::16,
      :crypto.strong_rand_bytes(16)::binary>>
  end

  def encode_target(spec) do
    <<"gqt", body::binary>> = encode(spec)
    <<"gqp", body::binary>>
  end

  def publisher?(<<"gqp", 1, _::512, seconds::16, _::128>>) when seconds in 1..300, do: true
  def publisher?(_), do: false

  def decode(<<"gqp", 1, id::binary-size(32), principal::binary-size(32), seconds::16, _::128>>)
      when seconds in 1..300,
      do: %{id: id, principal: principal, seconds: seconds, publisher: true}

  def decode(<<"gqt", 1, id::binary-size(32), principal::binary-size(32), seconds::16, _::128>>)
      when seconds in 1..300,
      do: %{id: id, principal: principal, seconds: seconds}

  def decode(_), do: nil

  # A queue claim has a unique, stable reference, even across compaction.
  # A later, ordinary redelivery receives a different reference and wire tag.
  def tag(consumer, %GravitonMQ.Core.DeliveryRef{value: ref}),
    do: binary_part(:crypto.hash(:sha256, ["gqt-tag-v1", consumer, ref]), 0, 16)

  defp digest(value), do: :crypto.hash(:sha256, :erlang.term_to_binary(value, [:deterministic]))
end
