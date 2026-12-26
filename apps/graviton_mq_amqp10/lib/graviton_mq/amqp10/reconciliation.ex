defmodule GravitonMQ.AMQP10.Reconciliation do
  @moduledoc """
  Plans Link resumption by delivery tag (AMQP Transport §2.6.13 and §2.7.3,
  Messaging §3.4.6). The owner must first authenticate the containers and
  validate the recovered termini. Delivery IDs and handles never cross Sessions.

  A missing map indicates ordinary reattachment. A map entry with a null
  state still identifies an unsettled delivery. Actions follow the local map
  order, then the remote-only entries. The entry limit counts the union.

  A sender uses a fresh delivery ID and resume=true for a shared tag. A nil
  resume state requires the whole payload. Received indicates the receiver's
  next position. A terminal outcome can be restated without message data.
  An abort is a resumed, aborted transfer. A sender-only nonterminal tag
  reports an unknown outcome to the application, which must explicitly
  decide whether to resend as a new delivery. A receiver settles local-only
  entries without sending a disposition for their obsolete IDs.

  When either map is incomplete, apply the known actions, suspend and
  reattach before creating new deliveries. A deferred action is inconclusive.
  The planner never sends transfers or infers a successful host operation.
  """
  alias GravitonMQ.AMQP10.{DeliveryState, Value}
  alias GravitonMQ.AMQP10.Codec
  alias GravitonMQ.AMQP10.DeliveryState.Received
  alias GravitonMQ.AMQP10.Performative.Attach

  @type action ::
          :unknown_outcome
          | :ignore
          | :settle
          | :defer
          | :abort
          | {:resume, DeliveryState.t() | nil}
          | {:await_resume, DeliveryState.t() | nil}
  @type plan :: %{actions: [{Value.binary_value(), action()}], reattach?: boolean()}

  @spec plan(:sender | :receiver, Attach.t(), Attach.t(), pos_integer()) ::
          {:ok, plan()} | {:error, atom()}
  def plan(role, local, remote, max_entries \\ 1024)

  def plan(role, %Attach{} = local, %Attach{} = remote, max_entries)
      when role in [:sender, :receiver] and is_integer(max_entries) and max_entries > 0 do
    with :ok <- matching_link(role, local, remote),
         {:ok, ours} <- incomplete(local.incomplete_unsettled),
         {:ok, theirs} <- incomplete(remote.incomplete_unsettled),
         {:ok, left} <- index(local.unsettled, max_entries),
         {:ok, right} <- index(remote.unsettled, max_entries),
         :ok <- check_union(left, right, max_entries) do
      local_actions =
        for {tag, _} <- local.unsettled.value do
          state = Map.fetch!(left, tag)

          action =
            case Map.fetch(right, tag) do
              {:ok, peer} -> shared(role, state, peer)
              :error when theirs -> :defer
              :error -> local_only(role, state)
            end

          {tag, action}
        end

      remote_actions =
        for {tag, _} <- remote.unsettled.value, not Map.has_key?(left, tag) do
          {tag, if(ours, do: :defer, else: :ignore)}
        end

      {:ok, %{actions: local_actions ++ remote_actions, reattach?: ours or theirs}}
    end
  end

  def plan(_, _, _, _), do: {:error, :invalid_reconciliation}

  defp matching_link(role, %{name: %Value{type: :string, value: name}} = local, remote)
       when is_binary(name) and byte_size(name) <= 255 do
    if local.name == remote.name and String.valid?(name) and
         local.role == Value.boolean(role == :receiver) and
         remote.role == Value.boolean(role == :sender),
       do: :ok,
       else: {:error, :link_mismatch}
  end

  defp matching_link(_, _, _), do: {:error, :link_mismatch}

  defp incomplete(nil), do: {:ok, false}
  defp incomplete(%Value{type: :boolean, value: flag}) when is_boolean(flag), do: {:ok, flag}
  defp incomplete(_), do: {:error, :invalid_incomplete_unsettled}

  defp index(nil, _), do: {:error, :missing_unsettled_map}
  defp index(%Value{type: :null, value: nil}, _), do: {:error, :missing_unsettled_map}

  defp index(%Value{type: :map, value: entries} = map, limit) do
    with {:ok, result} <- entries(entries, limit, %{}) do
      # Bound the aggregate nested value size for locally constructed maps too.
      case Codec.Value.encoded_size(map) do
        {:ok, _} -> {:ok, result}
        {:error, _} -> {:error, :invalid_unsettled_map}
      end
    end
  end

  defp index(_, _), do: {:error, :invalid_unsettled_map}

  defp entries([], _, result), do: {:ok, result}
  defp entries([_ | _], 0, _), do: {:error, :unsettled_limit}

  defp entries([{%Value{type: :binary, value: bytes} = tag, value} | rest], remaining, result)
       when is_binary(bytes) and byte_size(bytes) <= 32 do
    if is_map_key(result, tag) do
      {:error, :duplicate_delivery_tag}
    else
      with {:ok, state} <- decode(value) do
        entries(rest, remaining - 1, Map.put(result, tag, state))
      end
    end
  end

  defp entries([_ | _], _, _), do: {:error, :invalid_delivery_tag}
  defp entries(_, _, _), do: {:error, :invalid_unsettled_map}

  defp decode(%Value{type: :null, value: nil}), do: {:ok, nil}

  defp decode(value) do
    case Codec.DeliveryState.decode_value(value, :performative_decode, :malformed) do
      {:ok, state} -> {:ok, state}
      {:error, _} -> {:error, :invalid_delivery_state}
    end
  end

  defp check_union(left, right, limit) do
    count = map_size(left) + Enum.count(right, fn {tag, _} -> not is_map_key(left, tag) end)
    if count <= limit, do: :ok, else: {:error, :unsettled_limit}
  end

  defp local_only(:receiver, _), do: :settle
  defp local_only(:sender, nil), do: :unknown_outcome
  defp local_only(:sender, %Received{}), do: :unknown_outcome
  defp local_only(:sender, _terminal), do: :settle

  defguardp terminal(state) when not is_nil(state) and not is_struct(state, Received)

  defp shared(:receiver, _, source), do: {:await_resume, source}
  # A source's terminal outcome cannot change, even if the target differs.
  defp shared(:sender, source, target) when terminal(source) and terminal(target),
    do: {:resume, source}

  defp shared(:sender, source, _) when terminal(source), do: :abort
  defp shared(:sender, _, target) when terminal(target), do: {:resume, target}

  defp shared(:sender, source, target) do
    # No payload bytes are available here to prove equivalence across section boundaries.
    if position(source) <= position(target), do: {:resume, target}, else: :abort
  end

  defp position(nil), do: {0, 0}
  defp position(%Received{section_number: n, section_offset: o}), do: {n.value, o.value}
end
