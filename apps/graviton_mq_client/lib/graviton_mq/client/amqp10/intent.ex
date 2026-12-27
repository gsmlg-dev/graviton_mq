defmodule GravitonMQ.Client.AMQP10.Intent do
  @moduledoc false

  # Pure, bounded record of the Sessions and Links the host successfully
  # declared (S3 owner Q1), and of the progress restoring them on a new
  # Connection. No process and no clock. An opt-in Link remembers its peer
  # and bounded copied tags. Senders retain only a digest per publication.
  # Receivers can also keep one volatile prefix. Checkpoints exclude payloads,
  # delivery references, credit and credentials.
  # An entry is added only for a declaration the live Endpoint completed with
  # {:ok, _}, so it is bounded by the Endpoint's max_sessions x max_links.

  defstruct sessions: %{},
            queue: [],
            outstanding: 0,
            active: false,
            restored: 0,
            failed: 0,
            ending: nil,
            replacement: nil

  def new, do: %__MODULE__{}

  def put_session(intent, sid, options),
    do: put(intent, sid, %{options: options, status: :live, links: [], resume: %{}})

  def put_link(intent, sid, identity, options, peer \\ nil) do
    case Map.fetch(intent.sessions, sid) do
      {:ok, session} ->
        links = List.keystore(session.links, identity, 0, {identity, options, :live})

        resume =
          if Keyword.get(options, :resume_timeout) do
            Map.put(session.resume, identity, %{peer: peer, tags: [], digests: %{}, prefix: nil})
          else
            Map.delete(session.resume, identity)
          end

        put(intent, sid, %{session | links: links, resume: resume})

      :error ->
        intent
    end
  end

  def drop_session(intent, sid), do: %{intent | sessions: Map.delete(intent.sessions, sid)}

  def drop_link(intent, sid, identity) do
    case Map.fetch(intent.sessions, sid) do
      {:ok, session} ->
        put(intent, sid, %{
          session
          | links: List.keydelete(session.links, identity, 0),
            resume: Map.delete(session.resume, identity)
        })

      :error ->
        intent
    end
  end

  def same_peer?(intent, {:link, sid, identity}, peer) do
    case get_in(intent.sessions, [sid, :resume, identity]) do
      nil -> true
      %{peer: expected} -> expected != nil and peer == expected
    end
  end

  def same_peer?(_intent, _key, _peer), do: true

  def recovery(intent, sid, identity), do: get_in(intent.sessions, [sid, :resume, identity])

  # SessionEngine bounds each Link's unsettled set. Replays retain their
  # original position. Never keep a slice of a larger Transfer frame.
  def put_tag(intent, sid, identity, tag) do
    update_recovery(intent, sid, identity, fn entry ->
      entry = forget_prefix(entry, tag)
      if tag in entry.tags, do: entry, else: %{entry | tags: entry.tags ++ [copy_tag(tag)]}
    end)
  end

  def put_publication(intent, sid, identity, tag, digest) do
    intent = put_tag(intent, sid, identity, tag)

    update_recovery(intent, sid, identity, fn entry ->
      %{entry | digests: Map.put(entry.digests, copy_tag(tag), digest)}
    end)
  end

  def put_prefix(intent, sid, {_, :receiver} = identity, tag, prefix)
      when is_binary(prefix) and byte_size(prefix) in 1..65_536 do
    update_recovery(intent, sid, identity, fn entry ->
      if tag in entry.tags,
        do: %{entry | prefix: {copy_tag(tag), :binary.copy(prefix)}},
        else: entry
    end)
  end

  def put_prefix(intent, _, _, _, _), do: intent

  def drop_tag(intent, sid, identity, tag) do
    update_recovery(intent, sid, identity, fn entry ->
      entry = forget_prefix(entry, tag)
      %{entry | tags: List.delete(entry.tags, tag), digests: Map.delete(entry.digests, tag)}
    end)
  end

  def retain_tags(intent, sid, identity, overlap) do
    update_recovery(intent, sid, identity, fn entry ->
      tags = Enum.filter(entry.tags, &(&1 in overlap))
      prefix = if entry.prefix != nil and elem(entry.prefix, 0) in tags, do: entry.prefix
      %{entry | tags: tags, digests: Map.take(entry.digests, tags), prefix: prefix}
    end)
  end

  defp forget_prefix(%{prefix: {tag, _}} = entry, tag), do: %{entry | prefix: nil}
  defp forget_prefix(entry, _), do: entry
  defp copy_tag(tag), do: %{tag | value: :binary.copy(tag.value)}

  defp update_recovery(intent, sid, identity, fun) do
    case recovery(intent, sid, identity) do
      nil -> intent
      entry -> put_in(intent.sessions[sid].resume[identity], fun.(entry))
    end
  end

  defp resume_tags(%{prefix: nil, tags: tags}), do: tags

  defp resume_tags(%{prefix: {tag, _} = prefix, tags: tags}),
    do: Enum.map(tags, fn entry -> if entry == tag, do: prefix, else: entry end)

  def counts(intent) do
    %{
      sessions: map_size(intent.sessions),
      links: intent.sessions |> Map.values() |> Enum.map(&length(&1.links)) |> Enum.sum()
    }
  end

  def restoring(intent) do
    Enum.reduce(intent.sessions, 0, fn {_sid, session}, total ->
      total + if(session.status == :pending, do: 1, else: 0) +
        Enum.count(session.links, &match?({_, _, status} when status != :live, &1))
    end)
  end

  # Swap a single declaration before End leaves the client. The replacement
  # reserves exactly the same slots. No Begin can run until the peer's End.
  def replace_session(intent, old, new) do
    session = Map.fetch!(intent.sessions, old)
    sessions = intent.sessions |> Map.delete(old) |> Map.put(new, pending(session))
    %__MODULE__{sessions: sessions, ending: old, replacement: new, active: true, outstanding: 1}
  end

  def replacement_ready(%{replacement: sid} = intent),
    do: %{intent | ending: nil, queue: [{:session, sid}], outstanding: 0}

  defp pending(session) do
    links =
      Enum.map(session.links, fn {identity, options, _} -> {identity, options, :pending} end)

    %{session | status: :pending, links: links}
  end

  # After a new Open every entry waits again; Sessions go first, ascending.
  def start(intent) do
    sessions =
      Map.new(intent.sessions, fn {sid, session} -> {sid, pending(session)} end)

    queue = sessions |> Map.keys() |> Enum.sort() |> Enum.map(&{:session, &1})

    %{
      intent
      | sessions: sessions,
        queue: queue,
        outstanding: 0,
        replacement: nil,
        ending: nil,
        active: true,
        restored: 0,
        failed: 0
    }
  end

  # Another loss interrupted restoration; entries stay declared (D13).
  def stop(intent),
    do: %{intent | queue: [], outstanding: 0, active: false, ending: nil, replacement: nil}

  def pending?(intent, sid, identity) do
    case Map.fetch(intent.sessions, sid) do
      {:ok, %{status: :pending}} ->
        true

      {:ok, session} ->
        identity != nil and
          match?({_, _, status} when status != :live, List.keyfind(session.links, identity, 0))

      :error ->
        false
    end
  end

  def waiting?(intent), do: intent.active and intent.queue != []
  def finished?(intent), do: intent.active and intent.queue == [] and intent.outstanding == 0

  def finish(intent),
    do:
      {%{restored: intent.restored, failed: intent.failed},
       %{intent | active: false, ending: nil, replacement: nil}}

  def take(intent, count) when count <= 0, do: {[], intent}

  def take(intent, count) do
    {keys, rest} = Enum.split(intent.queue, count)
    commands = Enum.flat_map(keys, &command(intent, &1))
    {commands, %{intent | queue: rest, outstanding: intent.outstanding + length(commands)}}
  end

  def interrupt(intent), do: %{intent | outstanding: max(intent.outstanding - 1, 0)}

  # Returns the reports `{key, result}` the shell sends as `{:restored, key, result}`.
  def complete(intent, key, result, credit \\ nil) do
    intent = interrupt(intent)

    case {key, result} do
      {{:session, sid}, {:ok, _}} ->
        case Map.fetch(intent.sessions, sid) do
          {:ok, session} ->
            links = Enum.map(session.links, fn {identity, _, _} -> {:link, sid, identity} end)
            intent = put(intent, sid, %{session | status: :live})

            {%{intent | queue: intent.queue ++ links, restored: intent.restored + 1},
             [{key, result}]}

          :error ->
            {%{intent | restored: intent.restored + 1}, [{key, result}]}
        end

      {{:session, sid}, _failure} ->
        links =
          case Map.fetch(intent.sessions, sid) do
            {:ok, session} -> session.links
            :error -> []
          end

        reports = [
          {key, result}
          | Enum.map(links, fn {identity, _, _} ->
              {{:link, sid, identity}, {:error, :session_not_restored}}
            end)
        ]

        intent = drop_session(intent, sid)
        {%{intent | failed: intent.failed + length(reports)}, reports}

      {{:link, sid, identity}, {:ok, _}} ->
        intent =
          case {identity, credit} do
            {{_, :receiver}, {_, _}} ->
              mark_link(intent, sid, identity, :credit_pending, [
                {{:credit, sid, identity}, credit}
              ])

            _ ->
              mark_link(intent, sid, identity, :live, [])
          end

        {%{intent | restored: intent.restored + 1}, [{key, result}]}

      {{:link, sid, identity}, _failure} ->
        intent = drop_link(intent, sid, identity)
        {%{intent | failed: intent.failed + 1}, [{key, result}]}

      {{:credit, sid, identity}, _} ->
        # A failed grant leaves a valid attached receiver available for
        # manual demand without silently retrying or duplicating its credit.
        intent = mark_link(intent, sid, identity, :live, [])
        counter = if match?({:ok, _}, result), do: :restored, else: :failed
        {Map.update!(intent, counter, &(&1 + 1)), [{key, result}]}
    end
  end

  defp mark_link(intent, sid, identity, status, work) do
    with {:ok, session} <- Map.fetch(intent.sessions, sid),
         {^identity, options, _} <- List.keyfind(session.links, identity, 0) do
      links = List.keyreplace(session.links, identity, 0, {identity, options, status})
      put(%{intent | queue: work ++ intent.queue}, sid, %{session | links: links})
    else
      _ -> intent
    end
  end

  defp command(intent, {:session, sid} = key) do
    case Map.fetch(intent.sessions, sid) do
      {:ok, %{status: :pending, options: options}} -> [{key, {:open_session, sid, options}}]
      _ -> []
    end
  end

  defp command(intent, {:link, sid, identity} = key) do
    with {:ok, session} <- Map.fetch(intent.sessions, sid),
         {^identity, options, :pending} <- List.keyfind(session.links, identity, 0) do
      options =
        case Map.fetch(session.resume, identity) do
          {:ok, entry} -> Keyword.put(options, :resume_tags, resume_tags(entry))
          :error -> options
        end

      [{key, {:session, sid, {:attach, identity, options}}}]
    else
      _ -> []
    end
  end

  defp command(intent, {{:credit, sid, identity} = key, {slots, bytes}}) do
    with {:ok, session} <- Map.fetch(intent.sessions, sid),
         {^identity, _, :credit_pending} <- List.keyfind(session.links, identity, 0) do
      [{key, {:session, sid, {:demand, identity, slots, bytes}}}]
    else
      _ -> []
    end
  end

  defp put(intent, sid, session), do: %{intent | sessions: Map.put(intent.sessions, sid, session)}
end
