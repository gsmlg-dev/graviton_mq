defmodule GravitonMQ.Queue.Publications do
  @moduledoc false
  # Independent of message retention. Each lease has a bounded table of
  # terminal receipts and at most one partial. Only that partial may be
  # replaced, and only by a checkpoint or admission with the same tag.
  @limit 16

  def limit, do: @limit

  def admit(state, id, tag, partial?) when is_binary(tag) and byte_size(tag) <= 32 do
    records = Map.get(state.publications, id, %{})

    case Map.get(records, tag) do
      %{"status" => "accepted"} ->
        {:error, :unresolved_publication}

      %{"status" => "partial"} ->
        :ok

      nil when map_size(records) >= @limit ->
        {:error, :recovery_limit}

      nil ->
        if partial? and Enum.any?(records, fn {_, r} -> r["status"] == "partial" end),
          do: {:error, :unresolved_publication},
          else: :ok
    end
  end

  def admit(_, _, _, _), do: {:error, :invalid_tag}

  def put(state, id, %{"tag" => tag} = record) do
    records = Map.get(state.publications, id, %{})
    previous = records[tag]
    state = if previous, do: account(state, id, previous, -1), else: state

    state
    |> put_records(id, Map.put(records, tag, record))
    |> account(id, record, 1)
  end

  def forget(state, id, tag) do
    records = Map.fetch!(state.publications, id)
    {record, retained} = Map.pop!(records, tag)
    state |> put_records(id, retained) |> account(id, record, -1)
  end

  def retain(state, id, tags) do
    records = Map.get(state.publications, id, %{})

    if is_list(tags) and length(tags) <= @limit and length(Enum.uniq(tags)) == length(tags) and
         Enum.all?(tags, &Map.has_key?(records, &1)) do
      {:ok, drop_records(state, id, records, tags)}
    else
      {:error, :invalid_publications}
    end
  end

  # Activation is one small event even under a 1 KiB WAL record cap.
  # Bit i selects the ith tag in ascending binary order before activation.
  # The order does not depend on live delivery ids, peers or map iteration.
  def retained_mask(state, id, tags) do
    Enum.reduce(indexed_tags(state, id), 0, fn {tag, i}, mask ->
      if tag in tags, do: mask + Bitwise.bsl(1, i), else: mask
    end)
  end

  def tags_for_mask(state, id, mask) when is_integer(mask) and mask in 0..65_535 do
    for {tag, i} <- indexed_tags(state, id), Bitwise.band(mask, Bitwise.bsl(1, i)) != 0, do: tag
  end

  defp indexed_tags(state, id),
    do: state.publications |> Map.get(id, %{}) |> Map.keys() |> Enum.sort() |> Enum.with_index()

  def clear(state, id) do
    case Map.fetch(state.publications, id) do
      {:ok, records} -> drop_records(state, id, records, [])
      :error -> state
    end
  end

  defp drop_records(state, id, records, tags) do
    Enum.reduce(Map.drop(records, tags), put_records(state, id, Map.take(records, tags)), fn
      {_, record}, state -> account(state, id, record, -1)
    end)
  end

  defp put_records(state, id, records) when map_size(records) == 0,
    do: %{state | publications: Map.delete(state.publications, id)}

  defp put_records(state, id, records),
    do: %{state | publications: Map.put(state.publications, id, records)}

  # Receipt data is not message content. Count retained tag, digest and
  # prefix bytes separately; queue capacity continues to govern messages.
  defp account(state, id, record, delta) do
    partial = if record["status"] == "partial", do: delta, else: 0
    tag = record["tag"]
    bytes = byte_size(tag) + byte_size(record["digest"] || "") + byte_size(record["prefix"] || "")

    times =
      case record["created_at_ms"] do
        nil -> state.publication_times
        at when delta == 1 -> :gb_sets.add({at, id, tag}, state.publication_times)
        at -> :gb_sets.delete({at, id, tag}, state.publication_times)
      end

    %{
      state
      | pending_publications: state.pending_publications + delta,
        partial_publications: state.partial_publications + partial,
        publication_bytes: state.publication_bytes + delta * bytes,
        publication_times: times
    }
  end

  def oldest_ms(state, now) do
    if :gb_sets.is_empty(state.publication_times) do
      0
    else
      {at, _, _} = :gb_sets.smallest(state.publication_times)
      max(0, now - at)
    end
  end
end
