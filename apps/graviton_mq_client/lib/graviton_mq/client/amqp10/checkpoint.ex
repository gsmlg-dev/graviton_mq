defmodule GravitonMQ.Client.AMQP10.Checkpoint do
  @moduledoc false
  alias GravitonMQ.AMQP10.{Outcome, SessionEngine, Value}
  alias GravitonMQ.Client.AMQP10.Intent
  alias GravitonMQ.Client.CheckpointStore

  # Persist only a declarative projection, never the Endpoint, the restoration
  # queue, a frame, credentials, transport identifiers or a process reference.
  # All atoms in the schema must be loaded before safe ETF decode in a fresh VM.
  @magic <<"GMAQ", 1>>
  @outcomes [:accepted, :released, :rejected, :modified]
  @results [:in_progress, :unknown, :failed] ++ @outcomes

  def open(%{config: %{persistence: nil}} = state), do: {:ok, state}

  def open(state) do
    with {:module, SessionEngine} <- Code.ensure_loaded(SessionEngine),
         {:ok, store, snapshot} <- CheckpointStore.open(state.config.persistence, @magic) do
      state = %{state | store: store, binding: binding_digest(state.config)}

      case restore(snapshot, state) do
        {:ok, state} ->
          {:ok, state}

        {:error, reason} ->
          CheckpointStore.close(store)
          {:error, reason}
      end
    end
  end

  # Passwords and certificates may rotate. The host supplies them anew.
  defp binding_digest(config) do
    sasl =
      case config.sasl do
        {:plain, user, _, authzid} -> {:plain, user, authzid}
        {:anonymous, _} -> :anonymous
        :none -> :none
      end

    opts = config.endpoint_options

    transport =
      if config.transport in [:ws, :wss],
        do: {config.transport, config.websocket_path},
        else: config.transport

    fields =
      {opts[:container_id], config.host, config.port, opts[:hostname], transport, sasl}

    :crypto.hash(:sha256, :erlang.term_to_binary(fields, [:deterministic]))
  end

  def close(%{store: nil}), do: :ok
  def close(state), do: CheckpointStore.close(state.store)

  def commit(%{store: nil} = state), do: {:ok, state}

  def commit(state) do
    sessions =
      Map.new(state.intent.sessions, fn {sid, session} ->
        links = Enum.map(session.links, &encode_link(&1, session.resume))
        {sid, {session.options, links}}
      end)

    peer = if sessions != %{}, do: remote_peer(state)
    snapshot = {1, state.binding, peer, sessions, state.publications}

    if snapshot == state.saved do
      {:ok, state}
    else
      case CheckpointStore.commit(state.store, snapshot) do
        {:ok, store} -> {:ok, %{state | store: store, saved: snapshot}}
        {:error, reason, _store} -> {:error, reason}
      end
    end
  end

  defp remote_peer(%{saved: {1, _, peer, _, _}}) when is_binary(peer), do: peer
  defp remote_peer(state), do: state.endpoint.connection.remote_container_id.value

  defp encode_link({{name, role} = identity, options, _status}, resume) do
    tags =
      case Map.fetch(resume, identity) do
        {:ok, entry} when role == :sender ->
          Enum.map(entry.tags, &{&1.value, Map.fetch!(entry.digests, &1)})

        {:ok, entry} ->
          Enum.map(entry.tags, & &1.value)

        :error ->
          nil
      end

    {name.value, role, options[:address].value, options[:max_message_bytes], options[:timeout],
     options[:resume_timeout], Keyword.get(options, :durable_terminus, false), tags}
  end

  defp restore(nil, state), do: {:ok, state}

  defp restore({1, digest, _, _, _}, state) when digest != state.binding,
    do: {:error, :identity_mismatch}

  defp restore({1, _, peer, sessions, publications} = saved, state) do
    opts = state.endpoint.options

    with true <- is_map(sessions) and map_size(sessions) <= opts.max_sessions,
         true <- if(sessions == %{}, do: is_nil(peer), else: valid_peer?(peer)),
         true <- is_map(publications) and map_size(publications) <= state.config.max_operations,
         true <-
           Enum.all?(Map.to_list(publications), fn {id, result} ->
             valid_id?(id) and valid_result?(result)
           end),
         %Intent{} = intent <- decode_sessions(sessions, opts, peer) do
      # A crash can occur on either side of a Transfer write. Never resend.
      publications =
        Map.new(publications, fn
          {id, :in_progress} -> {id, :unknown}
          pair -> pair
        end)

      {:ok,
       %{
         state
         | intent: intent,
           saved: saved,
           publications: publications,
           connected_once: sessions != %{}
       }}
    else
      _ -> {:error, :invalid_checkpoint}
    end
  end

  defp restore(_, _state), do: {:error, :invalid_checkpoint}

  defp decode_sessions(sessions, opts, peer) do
    Enum.reduce_while(Map.to_list(sessions), Intent.new(), fn
      {sid, {options, links}}, intent when is_list(links) ->
        with true <- Keyword.keyword?(options),
             true <- Enum.all?(options, fn {_, value} -> is_integer(value) end),
             false <- Keyword.has_key?(options, :remote_channel),
             {:ok, session} <-
               SessionEngine.new(sid, 0, Keyword.merge(opts.session_options, options)),
             true <- length(links) <= session.options.max_links,
             intent = Intent.put_session(intent, sid, options),
             %Intent{} = intent <- decode_links(links, intent, sid, peer, session.options),
             true <- length(intent.sessions[sid].links) == length(links) do
          {:cont, intent}
        else
          _ -> {:halt, :invalid}
        end

      _, _ ->
        {:halt, :invalid}
    end)
  end

  defp decode_links(links, intent, sid, peer, limits) do
    Enum.reduce_while(links, intent, fn
      {name, role, address, max, timeout, resume, durable, tags}, intent ->
        if valid_string?(name) and role in [:receiver, :sender] and valid_string?(address) and
             (is_nil(max) or max in 1..limits.max_message_bytes) and
             (is_nil(timeout) or timeout in 1..0x7FFF_FFFF) and
             valid_recovery?(role, resume, durable, tags) do
          identity = {Value.string(name), role}

          options =
            [
              address: Value.string(address),
              max_message_bytes: max,
              timeout: timeout,
              resume_timeout: resume,
              durable_terminus: durable
            ]
            |> Enum.reject(fn {_, v} -> is_nil(v) end)

          intent = Intent.put_link(intent, sid, identity, options, Value.string(peer))

          {:cont, restore_tags(intent, sid, identity, tags)}
        else
          {:halt, :invalid}
        end

      _, _ ->
        {:halt, :invalid}
    end)
  end

  defp valid_string?(value),
    do: is_binary(value) and byte_size(value) <= 255 and String.valid?(value)

  # The existing envelope remains readable. The previously disallowed
  # resumable sender stores ordered {tag, SHA-256} pairs in its tags field.
  # A receiver still stores only binary tags, even when it has a RAM prefix.
  defp restore_tags(intent, sid, identity, tags) do
    Enum.reduce(tags || [], intent, fn
      {tag, digest}, acc -> Intent.put_publication(acc, sid, identity, Value.binary(tag), digest)
      tag, acc -> Intent.put_tag(acc, sid, identity, Value.binary(tag))
    end)
  end

  defp valid_recovery?(_, nil, false, nil), do: true

  defp valid_recovery?(role, timeout, durable, tags)
       when timeout in 1..300 and is_boolean(durable) and is_list(tags) do
    length(tags) <= SessionEngine.max_resume_tags() and
      Enum.all?(tags, &valid_tag?(role, &1)) and
      Enum.uniq_by(tags, fn
        {tag, _} -> tag
        tag -> tag
      end) == tags
  end

  defp valid_recovery?(_, _, _, _), do: false

  defp valid_tag?(:receiver, tag), do: is_binary(tag) and byte_size(tag) <= 32
  defp valid_tag?(:sender, {tag, <<_::256>>}), do: is_binary(tag) and byte_size(tag) <= 32
  defp valid_tag?(_, _), do: false

  defp valid_peer?(peer),
    do: is_binary(peer) and byte_size(peer) in 1..255 and String.valid?(peer)

  def peer_matches?(%{store: nil}, _), do: true
  def peer_matches?(%{saved: {1, _, peer, _, _}}, actual) when is_binary(peer), do: peer == actual
  def peer_matches?(_, actual), do: valid_peer?(actual)

  defp valid_result?({:outcome_known, outcome}), do: outcome in @outcomes
  defp valid_result?(result), do: result in @results

  def valid_id?(id), do: is_binary(id) and byte_size(id) in 1..64

  # Store only the outcome class, never arbitrary peer error descriptions,
  # annotations or raw message bytes.
  def result({:ok, %Outcome.Accepted{}}), do: :accepted
  def result({:ok, %Outcome.Released{}}), do: :released
  def result({:ok, %Outcome.Rejected{}}), do: :rejected
  def result({:ok, %Outcome.Modified{}}), do: :modified
  def result({:error, {:outcome_known, outcome, _}}), do: {:outcome_known, result({:ok, outcome})}
  def result({:error, _}), do: :failed
  def result(_), do: :unknown
end
