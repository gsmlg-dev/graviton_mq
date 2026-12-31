defmodule GravitonMQ.Client.AMQP10 do
  @moduledoc false
  use GenServer

  @restore_window 8

  alias GravitonMQ.AMQP10.{Endpoint, Frame, SessionEngine, Value}
  alias GravitonMQ.AMQP10.Codec.{Error, Performative, Stream}
  alias GravitonMQ.AMQP10.Codec.Frame, as: FrameCodec
  alias GravitonMQ.AMQP10.SASL.{Machine, Plain}
  alias GravitonMQ.Client.AMQP10.{Checkpoint, Config, Intent, PublicationWindow, Reconnect}
  alias GravitonMQ.Client.{Transport, WebSocket}

  def start_link(options) do
    with {:ok, config} <- Config.build(options),
         :ok <- WebSocket.available(config.transport),
         {:ok, endpoint} <- Endpoint.new(config.endpoint_options),
         {:ok, stream} <- Stream.new(config.limits, accept: accept(config)) do
      registration = if config.name, do: [name: config.name], else: []
      GenServer.start_link(__MODULE__, {config, endpoint, stream}, registration)
    end
  end

  defp accept(%{sasl: :none}), do: [0]
  defp accept(_config), do: [0, 3]

  @impl true
  def init(argument), do: protect(fn -> initialize(argument) end)

  defp initialize({config, endpoint, stream}) do
    Process.flag(:trap_exit, true)
    Process.flag(:sensitive, true)

    state = %{
      store: nil,
      binding: nil,
      saved: nil,
      publications: %{},
      window: %PublicationWindow{},
      config: config,
      endpoint: endpoint,
      stream: stream,
      sasl: nil,
      socket: nil,
      input: <<>>,
      ws_receipt: nil,
      drain_pending: false,
      operations: %{},
      link_locks: %{},
      timers: %{},
      owner: :connecting,
      attempt: 0,
      retry: nil,
      close_cause: nil,
      host_closes: [],
      lost: nil,
      intent: Intent.new(),
      restore_pending: false,
      connected_once: false,
      observer_monitor: Process.monitor(config.observer)
    }

    case Checkpoint.open(state) do
      {:ok, state} -> {:ok, state, {:continue, :connect}}
      {:error, reason} -> {:stop, {:persistence, reason}}
    end
  end

  @impl true
  def handle_continue(event, state), do: protect(fn -> continued(event, state) end)

  defp continued(:connect, state) do
    Enum.each(state.publications, fn {id, result} ->
      notify(state, {:recovered_publication, id, result})
    end)

    {:noreply, connect(state)}
  end

  defp open_socket(%{transport: t} = config) when t in [:ws, :wss],
    do: WebSocket.connect(config, "amqp", config.max_input_bytes)

  defp open_socket(config), do: Transport.connect(config)

  defp connect(state) do
    case open_socket(state.config) do
      {:ok, socket} -> state |> Map.put(:socket, socket) |> begin() |> arm_socket()
      {:error, reason} -> step(state, {:transport_down, {:connect, transport_reason(reason)}})
    end
  end

  @impl true
  def handle_call(request, from, state), do: protect(fn -> call(request, from, state) end, :call)

  defp call(:status, _from, state) do
    {:reply,
     %{
       phase: state.endpoint.phase,
       owner: owner(state),
       generation: state.endpoint.generation,
       attempt: state.attempt,
       next_retry_ms: next_retry_ms(state),
       pending: map_size(state.operations),
       sessions: map_size(state.endpoint.connection.sessions_by_identity),
       writes: map_size(state.endpoint.writes),
       buffered_bytes: byte_size(state.input) + byte_size(state.stream.buffer),
       intent: Intent.counts(state.intent),
       restoring: restoring(state)
     }, state}
  end

  defp call({:ack_publication, id}, _from, state) do
    case Map.fetch(state.publications, id) do
      {:ok, :in_progress} ->
        {:reply, {:error, :publication_in_progress}, state}

      {:ok, _} ->
        state = persist(%{state | publications: Map.delete(state.publications, id)})
        {:reply, :ok, state}

      :error ->
        {:reply, {:error, :unknown_publication}, state}
    end
  end

  defp call({:settle_delivery, {owner, session, token}, outcome}, from, state)
       when owner == self() do
    if stale_delivery?(state, token),
      do: {:reply, {:error, :stale_delivery}, state},
      else: call({:command, {:session, session, {:settle, token, outcome}}}, from, state)
  end

  defp call({:settle_delivery, _reference, _outcome}, _from, state),
    do: {:reply, {:error, :invalid_delivery}, state}

  defp call({:replace_session, old, new}, {caller, _tag}, state) do
    cond do
      offline?(state) ->
        {:reply, {:error, :disconnected}, state}

      state.intent.active ->
        {:reply, {:error, :restoring}, state}

      not is_integer(new) or new not in 0..0xFFFF_FFFF ->
        {:reply, {:error, :invalid_session_identity}, state}

      Map.has_key?(state.endpoint.session_controls, new) ->
        {:reply, {:error, :duplicate_session_identity}, state}

      not replaceable?(state, old) ->
        {:reply, {:error, :replacement_not_admitted}, state}

      true ->
        operation = %{caller: caller, declare: {:replace_session, old, new}, recovery_id: nil}

        case admit(state, {:end_session, old}, operation) do
          {:ok, reference, state} -> {:reply, {:ok, reference}, state}
          {:error, reason, state} -> {:reply, {:error, reason}, state}
        end
    end
  end

  defp call({:command, command}, {caller, _tag}, state),
    do: host_command(state, caller, command, :normal)

  defp call({:publish, mode, sid, link, raw, opts, submitted}, {caller, _}, state)
       when mode in [:normal, :immediate] and is_integer(submitted) do
    # Monotonic clocks from different BEAM nodes cannot be subtracted.
    submitted =
      if node(caller) == node(),
        do: min(submitted, System.monotonic_time()),
        else: System.monotonic_time()

    host_command(
      state,
      caller,
      {:session, sid, {:send, link, raw, opts}},
      {mode, {sid, link}, submitted}
    )
  end

  defp call({:publication_status, sid, link}, _from, state) do
    {:reply, PublicationWindow.status(state, {sid, link}, System.monotonic_time()), state}
  end

  defp call(_request, _from, state), do: {:reply, {:error, :unsupported_command}, state}

  defp host_command(state, caller, command, mode) do
    cond do
      offline?(state) ->
        offline_command(state, command, caller)

      # A Close already in flight (idle/open timeout, protocol error) becomes
      # final: the owner does not reconnect, and the host learns `:closed`
      # once the transport is released (after_loss/1).
      command == :close and state.endpoint.phase == :closing and
          length(state.host_closes) >= state.config.max_operations ->
        {:reply, {:error, :operation_limit}, state}

      command == :close and state.endpoint.phase == :closing ->
        reference = make_ref()

        {:reply, {:ok, reference},
         %{
           state
           | close_cause: :host_close,
             host_closes: [{caller, reference} | state.host_closes]
         }}

      internal_tags?(command) ->
        {:reply, {:error, :attach_not_admitted}, state}

      restoring_target?(state, command) ->
        {:reply, {:error, :restoring}, state}

      true ->
        with {:ok, command, sender} <- sender_command(state, command),
             {:ok, command, id} <- publication(state, command) do
          operation = %{
            caller: caller,
            declare: sender || declaration(state, command),
            recovery_id: id
          }

          case admit(state, command, operation, mode) do
            {:ok, reference, state} -> {:reply, {:ok, reference}, state}
            {:error, reason, state} -> {:reply, {:error, reason}, state}
          end
        else
          {:error, reason} -> {:reply, {:error, reason}, state}
        end
    end
  end

  # Never discard senders, suspended Links, peer-initiated Links, or a
  # settlement still in progress as a side effect of moving receivers.
  defp replaceable?(state, sid) do
    with %{phase: :active} <- state.endpoint.session_controls[sid],
         %{links: [_ | _] = links, resume: resume} <- state.intent.sessions[sid],
         session = state.endpoint.connection.sessions_by_identity[sid],
         true <- map_size(session.operations) == 0,
         true <- map_size(session.links_by_identity) == length(links) do
      limit =
        min(state.endpoint.peer_max_frame_size, state.endpoint.options.max_write_bytes - 512)

      Enum.with_index(links)
      |> Enum.all?(fn {{identity, _, status}, handle} ->
        link = session.links_by_identity[identity]

        status == :live and Map.has_key?(resume, identity) and
          match?(%{phase: :attached, role: :receiver, peer_initiated?: false}, link) and
          SessionEngine.resume_fits?(link, resume[identity].tags, handle, limit)
      end)
    else
      _ -> false
    end
  end

  # Only a separate resume command may use a tag retained across a loss.
  # The body must be the same complete message, even if the peer requested
  # just a suffix. SessionEngine owns wire slicing, windows and fresh IDs.
  defp sender_command(state, {:session, sid, {:resume_message, link, tag, raw, opts}}) do
    with true <- is_binary(raw) and Keyword.keyword?(opts),
         false <- Keyword.has_key?(opts, :delivery_tag),
         %{digests: digests} <- Intent.recovery(state.intent, sid, link),
         {:ok, digest} <- Map.fetch(digests, tag),
         {:ok, session} <- Map.fetch(state.endpoint.connection.sessions_by_identity, sid),
         {:ok, live} <- Map.fetch(session.links_by_identity, link),
         true <- tag in live.resume_tags and byte_size(raw) <= live.max_message_bytes,
         true <- :crypto.hash(:sha256, raw) == digest do
      tag = Value.binary(:binary.copy(tag.value))
      command = {:session, sid, {:send, link, raw, Keyword.put(opts, :delivery_tag, tag)}}
      {:ok, command, {:sender, sid, link, tag, :resume}}
    else
      _ -> {:error, :resume_not_admitted}
    end
  end

  defp sender_command(state, {:session, sid, {:send, link, raw, opts}} = command) do
    case Intent.recovery(state.intent, sid, link) do
      nil ->
        {:ok, command, nil}

      %{digests: digests} ->
        with true <- Keyword.keyword?(opts),
             [%Value{type: :binary, value: bytes} = tag] <-
               Keyword.get_values(opts, :delivery_tag),
             true <- is_binary(bytes) and byte_size(bytes) <= 32 and tag == Value.binary(bytes),
             false <- Map.has_key?(digests, tag) do
          tag = Value.binary(:binary.copy(bytes))
          outbound = {:session, sid, {:send, link, raw, Keyword.put(opts, :delivery_tag, tag)}}
          {:ok, outbound, {:sender, sid, link, tag, :new}}
        else
          _ -> {:error, :send_not_admitted}
        end
    end
  end

  defp sender_command(_state, command), do: {:ok, command, nil}

  # A host correlation ID is local only. It cannot become a protocol tag.
  defp publication(state, {:session, sid, {:send, link, raw, options}} = command) do
    if Keyword.keyword?(options) and Keyword.has_key?(options, :recovery_id) do
      id = options[:recovery_id]

      cond do
        not Checkpoint.valid_id?(id) ->
          {:error, :invalid_recovery_id}

        is_nil(state.store) ->
          {:error, :persistence_required}

        Map.has_key?(state.publications, id) ->
          {:error, :duplicate_recovery_id}

        map_size(state.publications) >= state.config.max_operations ->
          {:error, :publication_limit}

        true ->
          opts = Keyword.delete(options, :recovery_id)
          {:ok, {:session, sid, {:send, link, raw, opts}}, :binary.copy(id)}
      end
    else
      {:ok, command, nil}
    end
  end

  defp publication(_state, command), do: {:ok, command, nil}

  # Between connections nothing is queued and nothing claims success (D3).
  defp offline?(%{owner: :offline}), do: true
  defp offline?(%{owner: :connecting, endpoint: %{generation: generation}}), do: generation > 0
  defp offline?(_state), do: false

  defp offline_command(state, :close, caller) do
    reference = make_ref()
    state = %{cancel_retry(state) | close_cause: :host_close}

    state =
      if state.owner == :connecting,
        do: route(state, {:transport_down, :owner_stopped}),
        else: state

    send(caller, {:graviton_mq, self(), {:operation, reference, {:ok, :closed}}})
    {:reply, {:ok, reference}, %{state | owner: :stopped}}
  end

  defp offline_command(state, _command, _caller), do: {:reply, {:error, :disconnected}, state}

  defp restoring(%{intent: %{active: true} = intent}), do: Intent.restoring(intent)
  defp restoring(_state), do: 0

  defp owner(%{owner: :active} = state),
    do: if(restoring(state) > 0, do: :restoring, else: :active)

  defp owner(state), do: state.owner

  # A later restoration batch already owns slots in the durable intent.
  # Session replacement also reserves slots between End and Attach on
  # memory-only clients. Existing unrelated Links remain usable.
  defp restoring_target?(%{intent: %{replacement: id}}, {:end_session, id})
       when not is_nil(id),
       do: true

  defp restoring_target?(
         %{store: store, intent: %{active: true, replacement: id}},
         {:open_session, _, _}
       )
       when not is_nil(store) or not is_nil(id),
       do: true

  defp restoring_target?(
         %{store: store, intent: %{active: true, replacement: id}},
         {:session, _, command}
       )
       when (not is_nil(store) or not is_nil(id)) and elem(command, 0) in [:attach, :recover_link],
       do: true

  # A command on a Session or Link still waiting for restoration (spec §3.4).
  defp restoring_target?(%{intent: %{active: true} = intent}, command) do
    case target(command) do
      {sid, identity} -> Intent.pending?(intent, sid, identity)
      nil -> false
    end
  end

  defp restoring_target?(_state, _command), do: false

  defp target({:open_session, sid, _options}), do: {sid, nil}
  defp target({:end_session, sid}), do: {sid, nil}
  defp target({:session, sid, command}), do: {sid, link_identity(command)}
  defp target(_command), do: nil

  defp link_identity({:attach, identity, _options}), do: identity
  defp link_identity({:recover_link, identity}), do: identity
  defp link_identity({:send, identity, _raw, _options}), do: identity
  defp link_identity({:resume_message, identity, _, _, _}), do: identity
  defp link_identity({:demand, identity, _slots, _bytes}), do: identity
  defp link_identity({action, identity}) when action in [:detach, :suspend], do: identity
  defp link_identity(_command), do: nil

  # Host callers may select a timeout, never supply an unsettled map. Only
  # restoration uses the internal option and it bypasses this command path.
  defp internal_tags?({:session, _, {:attach, _, options}}),
    do: Keyword.keyword?(options) and Keyword.has_key?(options, :resume_tags)

  defp internal_tags?({:session, _, {:abort_resume, _, _}}), do: true
  defp internal_tags?(_), do: false

  # Only a successful completion declares (spec §3.5); an admitted detach or
  # End retracts at once, so it is never restored.
  defp declaration(_state, {:open_session, sid, options}), do: {:session, sid, options}

  defp declaration(_state, {:session, sid, {:attach, identity, options}}),
    do: {:link, sid, identity, options}

  defp declaration(_state, {:session, sid, {:recover_link, identity}}),
    do: {:recover_link, sid, identity}

  defp declaration(state, {:session, sid, {:settle, token, _}}) do
    with {:ok, session} <- Map.fetch(state.endpoint.connection.sessions_by_identity, sid),
         {:ok, id} <- Map.fetch(session.incoming_token_to_id, token),
         {:ok, entry} <- Map.fetch(session.incoming_by_id, id) do
      {:settle, sid, entry.link, entry.tag}
    else
      _ -> nil
    end
  end

  defp declaration(_state, _command), do: nil

  defp retract(state, {:session, sid, {action, identity}}) when action in [:detach, :suspend],
    do: %{state | intent: Intent.drop_link(state.intent, sid, identity)}

  defp retract(state, {:end_session, sid}),
    do: %{state | intent: Intent.drop_session(state.intent, sid)}

  defp retract(state, _command), do: state

  # Shared by host commands and restoration. `owner` is stored with the
  # operation: `%{caller: pid, declare: declaration | nil}` for the host,
  # `%{caller: :restore, item: key}` for restoration.
  defp admit(state, command, owner, mode \\ :normal) do
    cond do
      map_size(state.operations) >= state.config.max_operations ->
        {:error, :operation_limit, state}

      is_tuple(mode) and PublicationWindow.full?(state, elem(mode, 1), System.monotonic_time()) ->
        {:error, :backpressure, refuse(state, mode, :window)}

      true ->
        reference = make_ref()
        before = state.endpoint.phase
        event = {:command, reference, command}
        {endpoint, effects, link_locks} = transition(state, event, admission_mode(mode))

        rejected =
          Enum.find_value(effects, fn
            {:operation, ^reference, {:error, reason}} -> reason
            _ -> nil
          end)

        state = track_close(%{state | endpoint: endpoint, link_locks: link_locks}, before, event)

        if rejected do
          state = if rejected == :backpressure, do: refuse(state, mode, :not_ready), else: state
          {:error, rejected, execute(state, effects)}
        else
          # Make a retraction or publication marker durable before the first
          # corresponding frame can leave the process.
          state = prepare(state, command, owner)
          state = track_publication(state, mode, reference)
          state = %{state | operations: Map.put(state.operations, reference, owner)}
          {:ok, reference, execute(state, effects)}
        end
    end
  end

  defp admission_mode({mode, _, _}), do: mode
  defp admission_mode(:normal), do: :normal

  defp refuse(state, {_, key, _}, reason) do
    :telemetry.execute([:graviton_mq, :amqp10, :client_backpressure], %{count: 1}, %{
      reason: reason
    })

    %{state | window: PublicationWindow.refused(state.window, key)}
  end

  defp track_publication(state, :normal, _ref), do: state

  defp track_publication(state, {_, key, submitted}, ref) do
    window = PublicationWindow.admit(state.window, key, ref, submitted, System.monotonic_time())
    %{state | window: window}
  end

  defp prepare(state, _command, %{declare: {:replace_session, old, new}}),
    do: persist(%{state | intent: Intent.replace_session(state.intent, old, new)})

  defp prepare(state, {:session, sid, {:send, link, raw, _}}, owner) do
    intent =
      case owner.declare do
        {:sender, ^sid, ^link, tag, :new} ->
          Intent.put_publication(state.intent, sid, link, tag, :crypto.hash(:sha256, raw))

        _ ->
          state.intent
      end

    publications =
      if owner.recovery_id,
        do: Map.put(state.publications, owner.recovery_id, :in_progress),
        else: state.publications

    save_changes(state, %{state | intent: intent, publications: publications})
  end

  defp prepare(state, command, _owner), do: save_changes(state, retract(state, command))

  defp save_changes(state, state), do: state
  defp save_changes(_previous, state), do: persist(state)

  defp persist(state) do
    case Checkpoint.commit(state) do
      {:ok, state} -> state
      {:error, reason} -> throw({:persistence, reason, state})
    end
  end

  # An incoming delivery token is {generation, sid, incarnation, n, id}.
  defp stale_delivery?(state, {generation, sid, incarnation, _, _}) when is_integer(generation) do
    generation != state.endpoint.generation or
      not match?(
        %{incarnation: ^incarnation, phase: :active},
        state.endpoint.connection.sessions_by_identity[sid]
      )
  end

  defp stale_delivery?(_state, _token), do: false

  defp next_retry_ms(%{retry: {_timer, _token, at}}), do: max(0, at - now())
  defp next_retry_ms(_state), do: nil

  @impl true
  def handle_info(message, state), do: protect(fn -> info(message, state) end)

  defp info(
         {HTTP.WebSocket, socket,
          %{
            __struct__: HTTP.WebSocket.Event.Message,
            data: %{__struct__: HTTP.WebSocket.ArrayBuffer, data: bytes}
          }, ref},
         %{socket: %{socket: socket}} = state
       )
       when is_binary(bytes) do
    if state.stream.phase == :protocol_header and byte_size(bytes) != 8 do
      {:noreply, route(state, {:transport_down, :websocket_protocol_header})}
    else
      # Return the transport credit only when every frame in this message
      # has been consumed or its incomplete tail is in the bounded stream.
      received(%{state | ws_receipt: ref}, bytes)
    end
  end

  defp info(
         {HTTP.WebSocket, socket, %{__struct__: HTTP.WebSocket.Event.Message}, _},
         %{socket: %{socket: socket}} = state
       ),
       do: {:noreply, route(state, {:transport_down, :websocket_binary_required})}

  defp info({HTTP.WebSocket, socket, %{__struct__: event}}, %{socket: %{socket: socket}} = state)
       when event in [HTTP.WebSocket.Event.Close, HTTP.WebSocket.Event.Error],
       do: {:noreply, route(state, {:transport_down, :closed})}

  defp info({:DOWN, ref, :process, _, _}, %{socket: %{monitor: ref}} = state),
    do: {:noreply, route(state, {:transport_down, :closed})}

  defp info({:tcp, socket, bytes}, %{socket: socket, config: %{transport: :tcp}} = state),
    do: received(state, bytes)

  defp info({:ssl, socket, bytes}, %{socket: socket, config: %{transport: :tls}} = state),
    do: received(state, bytes)

  defp info({kind, socket}, %{socket: socket} = state) when kind in [:tcp_closed, :ssl_closed],
    do: {:noreply, route(state, {:transport_down, :closed})}

  defp info({kind, socket, reason}, %{socket: socket} = state)
       when kind in [:tcp_error, :ssl_error],
       do: {:noreply, route(state, {:transport_down, {:transport, transport_reason(reason)}})}

  defp info({:write_result, generation, id, result}, state) do
    cond do
      generation != state.endpoint.generation -> {:noreply, state}
      match?({:sasl, _}, id) -> {:noreply, sasl_step(state, {:write_result, id, result})}
      true -> {:noreply, step(state, {:write_result, id, result})}
    end
  end

  defp info({:wake, generation, key, token}, state) do
    case Map.get(state.timers, key) do
      {_timer, ^generation, ^token} ->
        state = %{state | timers: Map.delete(state.timers, key)}
        event = {:timeout, key, token}

        if key == Machine.deadline_key(),
          do: {:noreply, sasl_step(state, event)},
          else: {:noreply, step(state, event)}

      _ ->
        {:noreply, state}
    end
  end

  defp info({:drain, generation}, %{drain_pending: true} = state) do
    if generation == state.endpoint.generation do
      state = drain(%{state | drain_pending: false}, state.config.max_input_frames_per_turn)
      {:noreply, resume_input(state)}
    else
      {:noreply, state}
    end
  end

  defp info({:retry, token}, %{retry: {_timer, token, _at}} = state) do
    generation = state.endpoint.generation + 1
    options = Keyword.put(state.config.endpoint_options, :generation, generation)
    # Both were validated by the identical first construction in start_link/1.
    {:ok, endpoint} = Endpoint.new(options)
    {:ok, stream} = Stream.new(state.config.limits, accept: accept(state.config))

    state = %{
      state
      | retry: nil,
        owner: :connecting,
        endpoint: endpoint,
        stream: stream,
        sasl: nil,
        close_cause: nil,
        lost: nil,
        input: <<>>,
        drain_pending: false
    }

    {:noreply, connect(state)}
  end

  # Fenced by generation: a stale wake from a lost connection is ignored and
  # leaves the current connection's pending wake in place.
  defp info(
         {:restore, generation},
         %{restore_pending: true, endpoint: %{generation: generation}} = state
       ) do
    state = %{state | restore_pending: false}

    if state.endpoint.phase == :active,
      do: {:noreply, restore_next(state)},
      else: {:noreply, state}
  end

  defp info({:DOWN, monitor, :process, _pid, _reason}, %{observer_monitor: monitor} = state),
    do: {:stop, :normal, state}

  defp info(_message, state), do: {:noreply, state}

  defp received(state, bytes) do
    if byte_size(bytes) + byte_size(state.input) + byte_size(state.stream.buffer) >
         state.config.max_input_bytes do
      error = Error.new(:frame_decode, :limit_exceeded, :input_buffer_limit)
      {:noreply, route(state, {:decode_error, error})}
    else
      state =
        drain(%{state | input: state.input <> bytes}, state.config.max_input_frames_per_turn)

      {:noreply, resume_input(state)}
    end
  end

  defp drain(%{socket: nil} = state, _remaining), do: state
  defp drain(%{endpoint: %{phase: :closed}} = state, _remaining), do: state
  defp drain(state, 0), do: state

  defp drain(state, remaining) do
    case Stream.next(state.stream, state.input) do
      {:ok, item, stream, rest} ->
        event =
          case item do
            {:protocol_header, header} -> {:header, header}
            {:frame, frame} -> {:frame, frame}
          end

        state |> Map.merge(%{stream: stream, input: rest}) |> route(event) |> drain(remaining - 1)

      {:more, stream} ->
        %{state | stream: stream, input: <<>>}

      {:error, error} ->
        route(%{state | input: <<>>}, {:decode_error, error})
    end
  end

  defp resume_input(%{socket: nil} = state), do: state
  defp resume_input(%{endpoint: %{phase: :closed}} = state), do: state
  defp resume_input(%{input: <<>>} = state), do: arm_socket(state)
  defp resume_input(%{drain_pending: true} = state), do: state

  defp resume_input(state) do
    send(self(), {:drain, state.endpoint.generation})
    %{state | drain_pending: true}
  end

  defp transition(state, event, mode \\ :normal) do
    facts = %{generation: state.endpoint.generation, now_ms: now(), event: event}

    facts =
      if state.intent.active and match?({:frame, _}, event),
        do: Map.put(facts, :reserved_session_ids, MapSet.new(Map.keys(state.intent.sessions))),
        else: facts

    {endpoint, effects} = Endpoint.step(state.endpoint, facts)

    # Check this exact operation before any timer, lock, checkpoint or wire
    # effect escapes. Another queued send may have consumed the last credit.
    # A rejected command has no pending operation and keeps its usual error.
    if mode == :immediate and queued_send?(endpoint, event) do
      {:command, ref, _} = event
      {state.endpoint, [{:operation, ref, {:error, :backpressure}}], state.link_locks}
    else
      lock_transition(state, facts, endpoint, effects)
    end
  end

  defp queued_send?(endpoint, {:command, ref, {:session, sid, _}}) do
    match?(
      %{^sid => %{operations: %{^ref => %{kind: :send, emitted: false}}}},
      endpoint.connection.sessions_by_identity
    )
  end

  defp lock_transition(state, %{event: event} = facts, endpoint, effects) do
    case reserve_link_names(endpoint, state.link_locks) do
      {:ok, locks} ->
        {endpoint, effects, retire_link_names(endpoint, locks)}

      {:conflict, identity} ->
        case event do
          {:command, reference, _command} ->
            {state.endpoint, [{:operation, reference, {:error, :attach_not_admitted}}],
             state.link_locks}

          _ ->
            # Re-run the pure transition before any effects escape. The endpoint
            # refuses this attachment with a null terminus and resource-locked.
            {endpoint, effects} =
              Endpoint.step(
                state.endpoint,
                Map.put(facts, :link_name_conflicts, MapSet.new([identity]))
              )

            {endpoint, effects, retire_link_names(endpoint, state.link_locks)}
        end
    end
  end

  defp reserve_link_names(endpoint, locks) do
    endpoint.connection.sessions_by_identity
    |> Enum.flat_map(fn {sid, session} ->
      Enum.flat_map(session.links_by_identity, fn
        {_identity, %{phase: :refused}} -> []
        {identity, _link} -> [{{sid, session.incarnation, identity}, identity}]
      end)
    end)
    |> Enum.reduce_while({:ok, locks}, fn {key, identity}, {:ok, reserved} ->
      resource =
        {__MODULE__, :link_name, endpoint.connection.local_container_id,
         endpoint.connection.remote_container_id, identity}

      cond do
        Map.has_key?(reserved, key) ->
          {:cont, {:ok, reserved}}

        resource in Map.values(reserved) or
            not :global.set_lock({resource, self()}, [node()], 0) ->
          Enum.each(reserved, fn {new_key, resource} ->
            unless Map.has_key?(locks, new_key),
              do: :global.del_lock({resource, self()}, [node()])
          end)

          {:halt, {:conflict, identity}}

        true ->
          {:cont, {:ok, Map.put(reserved, key, resource)}}
      end
    end)
  end

  defp retire_link_names(endpoint, locks) do
    Map.filter(locks, fn {{sid, incarnation, identity}, resource} ->
      retained =
        endpoint.phase != :closed and
          case Map.get(endpoint.connection.sessions_by_identity, sid) do
            %{incarnation: ^incarnation} = session ->
              endpoint.phase == :closing or
                match?(%{phase: :ending}, Map.get(endpoint.session_controls, sid)) or
                case Map.get(session.links_by_identity, identity) do
                  nil -> false
                  %{phase: :refused} -> false
                  _ -> true
                end

            _ ->
              false
          end

      unless retained, do: :global.del_lock({resource, self()}, [node()])
      retained
    end)
  end

  defp step(state, event) do
    before = state.endpoint.phase
    {endpoint, effects, link_locks} = transition(state, event)
    state = track_close(%{state | endpoint: endpoint, link_locks: link_locks}, before, event)

    if endpoint.phase == :active and before != :active and
         not Checkpoint.peer_matches?(state, endpoint.connection.remote_container_id.value) do
      # Never disclose a stored address, Link name or delivery tag to a
      # different container. Leave the original checkpoint available.
      step(%{state | close_cause: :protocol}, {:transport_down, :remote_container_changed})
    else
      execute(state, effects)
    end
  end

  # D1: remember why this Endpoint began a local Close.
  defp track_close(state, before, event) do
    if before not in [:closing, :closed] and state.endpoint.phase == :closing,
      do: %{state | close_cause: close_cause(event)},
      else: state
  end

  defp close_cause({:command, _reference, :close}), do: :host_close
  defp close_cause({:timeout, :receive_idle, _token}), do: :idle_timeout
  defp close_cause({:timeout, :open, _token}), do: :open_timeout
  defp close_cause(_event), do: :protocol

  defp begin(%{config: %{sasl: :none}} = state), do: step(state, :start)

  defp begin(state) do
    with {:ok, credentials} <- credentials(state.config.sasl),
         {:ok, machine} <-
           Machine.new(
             role: :client,
             credentials: credentials,
             hostname: Keyword.get(state.config.endpoint_options, :hostname),
             timeout_ms: state.config.sasl_timeout,
             generation: state.endpoint.generation
           ) do
      sasl_step(%{state | sasl: machine}, :start)
    else
      _invalid -> step(state, {:transport_down, :invalid_sasl_credentials})
    end
  end

  # A password provider is evaluated here, once per connect; its result lives
  # only in the machine, which drops it once sasl-init is emitted.
  defp credentials({:anonymous, nil}), do: {:ok, :anonymous}
  defp credentials({:anonymous, trace}), do: {:ok, {:anonymous, trace}}

  defp credentials({:plain, username, password, authzid}) do
    password = if is_function(password, 0), do: password.(), else: password
    Plain.new(username, password, authzid)
  catch
    _kind, _reason -> {:error, :invalid_plain_message}
  end

  # Input belongs to the SASL machine until it starts the Endpoint or closes.
  defp route(state, event) do
    if state.sasl != nil and Machine.active?(state.sasl),
      do: sasl_step(state, event),
      else: step(state, event)
  end

  defp sasl_step(state, event) do
    facts = %{generation: state.endpoint.generation, now_ms: now(), event: event}
    {machine, effects} = Machine.step(state.sasl, facts)

    # Once a nested step has replaced the machine, or an effect halted the
    # negotiation, this step's remaining effects are stale.
    Enum.reduce_while(effects, %{state | sasl: machine}, fn effect, state ->
      case sasl_effect(effect, state) do
        {:halt, state} -> {:halt, state}
        state when state.sasl == machine -> {:cont, state}
        state -> {:halt, state}
      end
    end)
  end

  defp sasl_effect({:send_bytes, generation, id, bytes}, state),
    do: write(state, generation, id, {:ok, bytes})

  defp sasl_effect({:wake_at, _, _, _, _} = wake, state), do: effect(wake, state)
  defp sasl_effect({:cancel_wake, _, _, _} = cancel, state), do: effect(cancel, state)

  # The machine emits this with its successful outcome, already `:done`, so a
  # failed switch must not be routed (it would reach the unstarted Endpoint)
  # and must stop the following `{:start_endpoint, nil}`. The stream takes only
  # the octets a frame needs, so the switch cannot fail from socket input.
  defp sasl_effect({:expect_header, accept}, state) do
    case Stream.expect_header(state.stream, accept) do
      {:ok, stream} -> %{state | stream: stream}
      {:error, error} -> {:halt, sasl_effect({:close, {:decode_error, error.reason}}, state)}
    end
  end

  defp sasl_effect({:start_endpoint, nil}, state), do: step(state, :start)
  defp sasl_effect({:close, reason}, state), do: step(state, {:transport_down, reason})
  defp sasl_effect(_informational, state), do: state

  defp execute(state, effects) do
    state = Enum.reduce(effects, state, &effect/2)

    if map_size(state.window.waiting) == 0 do
      state
    else
      %{
        state
        | window: PublicationWindow.refresh(state.window, state.endpoint, System.monotonic_time())
      }
    end
  end

  defp first_transfer(state, id) do
    now = System.monotonic_time()

    :telemetry.execute(
      [:graviton_mq, :amqp10, :client_transfer],
      %{monotonic_time: now, count: 1},
      %{}
    )

    case state.endpoint.writes[id] do
      %{owner: {:session, _, {_, {:transfer, _, ref}}}} ->
        %{state | window: PublicationWindow.transfer(state.window, ref, now)}

      _ ->
        state
    end
  end

  defp finish_publication(state, ref, result) do
    case PublicationWindow.finish(state.window, ref, result, System.monotonic_time()) do
      {_, nil} ->
        state

      {window, {measurements, metadata}} ->
        :telemetry.execute([:graviton_mq, :amqp10, :client_publication], measurements, metadata)
        %{state | window: window}
    end
  end

  defp effect({:send_header, generation, id, bytes}, state),
    do: write(state, generation, id, {:ok, bytes})

  defp effect({:send_frame, generation, id, channel, pdu, payload}, state) do
    # Timestamp only the first fragment, after credit and both windows
    # allow emission. A write or settlement can still fail afterwards.
    state =
      case pdu do
        %GravitonMQ.AMQP10.Performative.Transfer{
          delivery_id: %Value{},
          aborted: nil
        } ->
          first_transfer(state, id)

        _ ->
          state
      end

    write(state, generation, id, encode_frame(state, channel, pdu, payload))
  end

  defp effect({:operation, reference, result}, state) do
    case Map.pop(state.operations, reference) do
      {nil, _operations} ->
        state

      {%{caller: :restore, item: key}, operations} ->
        state = %{state | operations: operations}

        # A loss or a Close in flight failed it (a deadline can still fire
        # while :closing): not reported, the entry stays declared (D13).
        if state.endpoint.phase != :active,
          do: %{state | intent: Intent.interrupt(state.intent)},
          else: restored(state, key, result)

      {%{caller: caller} = owner, operations} ->
        next =
          state
          |> declare(owner.declare, result)
          |> complete_publication(owner.recovery_id, result)

        state = save_changes(state, next)
        state = finish_publication(state, reference, result)
        send(caller, {:graviton_mq, self(), {:operation, reference, result}})
        schedule_restore(%{state | operations: operations})
    end
  end

  defp effect({:delivery, session, link, token, raw, metadata}, state) do
    intent = Intent.put_tag(state.intent, session, link, metadata.delivery_tag)
    state = save_changes(state, %{state | intent: intent})
    notify(state, {:delivery, {self(), session, token}, session, link, raw, metadata})
    state
  end

  defp effect({:event, {:connected, _container} = event}, state) do
    notify(state, event)
    %{start_restore(%{state | owner: :active, attempt: 0}) | connected_once: true}
  end

  defp effect({:event, {:disconnected, reason} = event}, state) do
    notify(state, event)
    %{state | lost: reason, intent: Intent.stop(state.intent), restore_pending: false}
  end

  # A checkpoint only remembers the tag. A live owner can additionally
  # offer one bounded prefix on reconnection or Session replacement.
  defp effect({:event, {:session, sid, {:partial_prefix, identity, tag, prefix}}}, state),
    do: %{state | intent: Intent.put_prefix(state.intent, sid, identity, tag, prefix)}

  defp effect({:event, {:session, sid, {:partial_started, identity, tag}}}, state),
    do: save_changes(state, %{state | intent: Intent.put_tag(state.intent, sid, identity, tag)})

  defp effect({:event, {:session, sid, {kind, identity, tag}}}, state)
       when kind in [:resume_aborted, :partial_aborted],
       do:
         save_changes(state, %{state | intent: Intent.drop_tag(state.intent, sid, identity, tag)})

  defp effect({:event, event}, state) do
    state = save_changes(state, observe(state, event))
    state = %{state | window: PublicationWindow.forget(state.window, event)}
    notify(state, event)
    state
  end

  defp effect({:wake_at, generation, key, token, at}, state) do
    state = cancel_timer(state, key)
    timer = Process.send_after(self(), {:wake, generation, key, token}, max(0, at - now()))
    %{state | timers: Map.put(state.timers, key, {timer, generation, token})}
  end

  defp effect({:cancel_wake, generation, key, token}, state) do
    case Map.get(state.timers, key) do
      {_timer, ^generation, ^token} -> cancel_timer(state, key)
      _ -> state
    end
  end

  # Release the transport first, then decide: a stopped owner holds no socket
  # or timer (MQTT parity, spec §3.7).
  defp effect({:close_transport, generation, _reason}, state) do
    if generation == state.endpoint.generation,
      do: state |> close_socket() |> after_loss(),
      else: state
  end

  defp write(state, generation, id, encoded) do
    result =
      case encoded do
        {:ok, bytes} when state.config.transport in [:ws, :wss] and not is_nil(state.socket) ->
          WebSocket.write(state.socket, bytes, state.config.send_timeout)

        {:ok, bytes} ->
          Transport.send(state.config.transport, state.socket, bytes)

        {:error, error} ->
          {:error, {:encode, error.class, error.reason}}
      end

    result =
      case result do
        :ok -> :ok
        {:error, reason} -> {:error, transport_reason(reason)}
      end

    # Feed receipts through the mailbox. Pure flushes cannot recursively emit
    # an unbounded number of fragments inside a single callback.
    send(self(), {:write_result, generation, id, result})
    state
  end

  defp encode_frame(state, channel, pdu, payload) do
    limits = Endpoint.outgoing_limits(state.endpoint)

    with {:ok, encoded} <- encode_performative(pdu, limits),
         size = 8 + byte_size(encoded) + byte_size(payload),
         :ok <- frame_size(size, limits.max_frame_size) do
      FrameCodec.encode(
        %Frame{
          declared_size: size,
          data_offset_words: 2,
          type: :amqp,
          channel: channel,
          extended_header: <<>>,
          body: encoded <> payload
        },
        limits
      )
    end
  end

  defp encode_performative(nil, _limits), do: {:ok, <<>>}
  defp encode_performative(pdu, limits), do: Performative.encode(pdu, limits)
  defp frame_size(size, maximum) when size <= maximum, do: :ok

  defp frame_size(_size, _maximum),
    do: {:error, Error.new(:frame_encode, :limit_exceeded, :frame_size_limit)}

  defp arm_socket(%{socket: nil} = state), do: state

  defp arm_socket(%{socket: %{socket: socket}, ws_receipt: ref} = state) when not is_nil(ref) do
    state = %{state | ws_receipt: nil}

    if WebSocket.acknowledge(socket, ref) == :ok,
      do: state,
      else: route(state, {:transport_down, :websocket_ack_failed})
  end

  defp arm_socket(%{config: %{transport: t}} = state) when t in [:ws, :wss], do: state

  defp arm_socket(state) do
    case Transport.active_once(state.config.transport, state.socket) do
      :ok -> state
      {:error, reason} -> route(state, {:transport_down, {:transport, transport_reason(reason)}})
    end
  end

  defp close_socket(state) do
    if state.config.transport in [:ws, :wss] and not is_nil(state.socket),
      do: WebSocket.close(state.socket),
      else: Transport.close(state.config.transport, state.socket)

    Enum.reduce(
      Map.keys(state.timers),
      %{state | socket: nil, input: <<>>, ws_receipt: nil, drain_pending: false},
      &cancel_timer(&2, &1)
    )
  end

  defp after_loss(%{lost: nil} = state), do: state

  defp after_loss(state) do
    reason = state.lost
    policy = state.config.reconnect

    for {caller, reference} <- Enum.reverse(state.host_closes),
        do: send(caller, {:graviton_mq, self(), {:operation, reference, {:ok, :closed}}})

    state = %{state | lost: nil, host_closes: [], window: %PublicationWindow{}}

    cond do
      Reconnect.classify(reason, state.close_cause) == :stop ->
        %{state | owner: :stopped}

      state.attempt >= policy.max_attempts ->
        if policy.max_attempts > 0, do: notify(state, {:reconnect_exhausted, state.attempt})
        %{state | owner: :stopped}

      true ->
        attempt = state.attempt + 1
        notify(state, {:reconnecting, attempt})

        schedule_retry(
          %{state | owner: :offline, attempt: attempt},
          Reconnect.delay(policy, attempt)
        )
    end
  end

  # The first successful connection has nothing to restore and reports
  # nothing (D13). Generation counts attempts, so a failed first attempt
  # must not make the next success look like a reconnect.
  defp start_restore(%{connected_once: false} = state), do: state

  defp start_restore(state),
    do: %{state | intent: Intent.start(state.intent)} |> schedule_restore() |> finish_restore()

  defp schedule_restore(%{restore_pending: false} = state) do
    if Intent.waiting?(state.intent) do
      send(self(), {:restore, state.endpoint.generation})
      %{state | restore_pending: true}
    else
      state
    end
  end

  defp schedule_restore(state), do: state

  # At most min(8, free operations) restoration operations are outstanding,
  # so host commands are never starved (spec §3.5).
  defp restore_next(state) do
    free = state.config.max_operations - map_size(state.operations)
    window = min(@restore_window - state.intent.outstanding, free)
    {commands, intent} = Intent.take(state.intent, window)

    state = %{state | intent: intent}

    if window > 0 and commands == [] do
      # The peer may have detached or ended every item in this slice.
      state |> schedule_restore() |> finish_restore()
    else
      Enum.reduce(commands, state, fn {key, command}, state ->
        if Intent.same_peer?(state.intent, key, state.endpoint.connection.remote_container_id) do
          case admit(state, command, %{caller: :restore, item: key}) do
            {:ok, _reference, state} -> state
            {:error, reason, state} -> restored(state, key, {:error, reason})
          end
        else
          # Do not expose a previous container's delivery tag to a new peer.
          restored(state, key, {:error, :remote_container_changed})
        end
      end)
    end
  end

  defp restored(state, key, result) do
    before = state.intent
    # A second disconnect may interrupt replay. Retain exactly the tags the
    # peer agreed to resume, including those still waiting for credit.
    state =
      case {key, result} do
        {{:link, sid, identity}, {:ok, _}} ->
          link = state.endpoint.connection.sessions_by_identity[sid].links_by_identity[identity]
          %{state | intent: Intent.retain_tags(state.intent, sid, identity, link.resume_tags)}

        _ ->
          state
      end

    credit = if is_nil(state.intent.replacement), do: state.config.reconnect_credit
    {intent, reports} = Intent.complete(state.intent, key, result, credit)
    state = persist(%{state | intent: intent})

    Enum.each(reports, fn {key, result} ->
      notify(state, {:restored, key, result})
      report_sender(state, before, key)
    end)

    state |> schedule_restore() |> finish_restore()
  end

  defp report_sender(state, before, {:link, sid, {_, :sender} = link}) do
    if entry = Intent.recovery(before, sid, link) do
      kept = Intent.recovery(state.intent, sid, link)
      common = if kept, do: kept.tags, else: []
      detail = %{resumable: common, unknown: entry.tags -- common}
      notify(state, {:sender_recovery, sid, link, detail})
    end
  end

  defp report_sender(_, _, _), do: :ok

  defp finish_restore(state) do
    if Intent.finished?(state.intent) do
      {counts, intent} = Intent.finish(state.intent)
      notify(state, {:restore_complete, counts})
      %{state | intent: intent}
    else
      state
    end
  end

  defp complete_publication(state, nil, _result), do: state

  defp complete_publication(state, id, result),
    do: %{state | publications: Map.put(state.publications, id, Checkpoint.result(result))}

  # Definite settlement removes the digest before notifying the caller.
  # A lost send remains ambiguous. A resume that timed out before fresh
  # credit was granted must keep the original attempt too.
  defp declare(state, {:sender, sid, identity, tag, mode}, result) do
    case result do
      {:unknown, :receiver_settled_without_outcome} ->
        retire_sender(state, sid, identity, tag)

      {:unknown, _} ->
        state

      {:error, {:outcome_known, _, _}} ->
        # A durable Target can still be awaiting the sender's final
        # Disposition. Retain its tag and digest for explicit settlement.
        with %{links: links} <- state.intent.sessions[sid],
             {^identity, options, _} <- List.keyfind(links, identity, 0),
             true <- Keyword.get(options, :durable_terminus, false) do
          state
        else
          _ -> retire_sender(state, sid, identity, tag)
        end

      {:error, _} when mode == :resume ->
        state

      _ ->
        retire_sender(state, sid, identity, tag)
    end
  end

  defp declare(state, {:replace_session, old, _}, {:ok, old}),
    do: %{state | intent: Intent.replacement_ready(state.intent)}

  # An operation timeout is inconclusive, even when the Connection is
  # active. Keep the reservation for a late End or the next Connection.
  defp declare(state, {:replace_session, _, new}, {:error, {:peer_end, _}}),
    do: %{state | intent: state.intent |> Intent.stop() |> Intent.drop_session(new)}

  defp declare(state, {:session, sid, options}, {:ok, _}) do
    # SessionEngine resolves duplicate options through Map.new/1. Keep
    # only the validated values, never shadowed arbitrary terms.
    options = if state.store, do: options |> Map.new() |> Map.to_list(), else: options
    %{state | intent: Intent.put_session(state.intent, sid, options)}
  end

  defp declare(state, {:link, sid, identity, options}, {:ok, _}) do
    peer = state.endpoint.connection.remote_container_id
    %{state | intent: Intent.put_link(state.intent, sid, identity, options, peer)}
  end

  # A failed/uncertain write must not erase the only evidence of a
  # delivery that the sender may still consider unsettled.
  defp declare(state, {:settle, sid, identity, tag}, {:ok, _}),
    do: %{state | intent: Intent.drop_tag(state.intent, sid, identity, tag)}

  # A new Connection has no suspended termini. Its intent must be a normal
  # addressed Attach, recorded only after a successful recovery response.
  defp declare(state, {:recover_link, sid, identity}, {:ok, identity}) do
    with {:ok, session} <- Map.fetch(state.endpoint.connection.sessions_by_identity, sid),
         {:ok, %{phase: :attached} = link} <- Map.fetch(session.links_by_identity, identity) do
      remote = if link.role == :sender, do: link.target, else: link.source
      options = [address: remote.address, max_message_bytes: link.max_message_bytes]
      %{state | intent: Intent.put_link(state.intent, sid, identity, options)}
    else
      _ -> state
    end
  end

  defp declare(state, _declaration, _result), do: state

  defp retire_sender(state, sid, identity, tag),
    do: %{state | intent: Intent.drop_tag(state.intent, sid, identity, tag)}

  # The peer ended or detached it: restoring it would resurrect it (D13).
  defp observe(state, {:session, sid, {kind, identity, _reason}})
       when kind in [:detached, :refused, :suspended],
       do: %{state | intent: Intent.drop_link(state.intent, sid, identity)}

  # After an End timeout there is no operation left to complete. A late
  # peer End still decides the replacement without replying twice to the host.
  defp observe(%{intent: %{ending: sid, replacement: new}} = state, {:session_ended, sid, error})
       when not is_nil(new) do
    if is_nil(error),
      do: %{state | intent: Intent.replacement_ready(state.intent)} |> schedule_restore(),
      else: %{state | intent: state.intent |> Intent.stop() |> Intent.drop_session(new)}
  end

  defp observe(state, {:session_ended, sid, _error}),
    do: %{state | intent: Intent.drop_session(state.intent, sid)}

  # A session error once the Endpoint has left :active (for example a Begin
  # deadline firing during an idle-timeout Close) is part of the loss, not
  # the peer's decision: the entry stays declared (D13).
  defp observe(%{endpoint: %{phase: :active}} = state, {:session_error, sid, _reason}),
    do: %{state | intent: Intent.drop_session(state.intent, sid)}

  defp observe(state, _event), do: state

  defp schedule_retry(state, delay) do
    token = make_ref()
    timer = Process.send_after(self(), {:retry, token}, delay)
    %{state | retry: {timer, token, now() + delay}}
  end

  defp cancel_retry(%{retry: {timer, _token, _at}} = state) do
    Process.cancel_timer(timer)
    %{state | retry: nil}
  end

  defp cancel_retry(state), do: state

  defp cancel_timer(state, key) do
    case Map.pop(state.timers, key) do
      {nil, _timers} ->
        state

      {{timer, _, _}, timers} ->
        Process.cancel_timer(timer)
        %{state | timers: timers}
    end
  end

  defp notify(state, event) do
    kind =
      case event do
        {name, _}
        when name in [
               :connected,
               :disconnected,
               :reconnecting,
               :restore_complete,
               :reconnect_exhausted
             ] ->
          name

        {:delivery, _, _} ->
          :delivery

        {:delivery, _, _, _, _, _} ->
          :delivery

        {:protocol_complete, _, _} ->
          :protocol_complete

        _ ->
          nil
      end

    if kind, do: :telemetry.execute([:graviton_mq, :amqp10, :client], %{count: 1}, %{event: kind})
    send(state.config.observer, {:graviton_mq, self(), event})
  end

  @impl true
  def terminate(_reason, %{storage_failed: true} = state), do: Checkpoint.close(state)

  def terminate(_reason, state) do
    protect(fn ->
      state = cancel_retry(state)

      state =
        if state.endpoint.phase == :active,
          do: step(state, {:command, make_ref(), :close}),
          else: state

      state |> step({:transport_down, :owner_stopped}) |> close_socket()
      :ok
    end)
  after
    Checkpoint.close(state)
  end

  @impl true
  def format_status(status),
    do: Map.merge(status, %{state: :redacted, message: :redacted, reason: :redacted, log: []})

  defp transport_reason(reason) when is_atom(reason), do: reason
  defp transport_reason({:tls_alert, {alert, _detail}}), do: {:tls_alert, alert}
  defp transport_reason({:encode, class, reason}), do: {:encode, class, reason}
  defp transport_reason(_reason), do: :transport_error

  defp protect(callback, context \\ :other) do
    try do
      callback.()
    rescue
      exception ->
        :erlang.raise(
          :error,
          {:amqp_client_callback_failed, exception.__struct__},
          private_stacktrace(__STACKTRACE__)
        )
    catch
      {:persistence, reason, state} ->
        state = state |> cancel_retry() |> close_socket() |> Map.put(:storage_failed, true)
        notify(state, {:storage_error, reason})

        state =
          Enum.reduce(state.operations, state, fn
            {ref, %{caller: caller}}, acc when is_pid(caller) ->
              result = {:unknown, :storage_error}
              acc = finish_publication(acc, ref, result)
              send(caller, {:graviton_mq, self(), {:operation, ref, result}})
              acc

            _, acc ->
              acc
          end)

        if context == :call,
          do: {:stop, :normal, {:error, {:persistence, reason}}, state},
          else: {:stop, :normal, state}

      kind, _reason ->
        :erlang.raise(
          kind,
          {:amqp_client_callback_failed, kind},
          private_stacktrace(__STACKTRACE__)
        )
    end
  end

  defp private_stacktrace(stacktrace) do
    Enum.map(stacktrace, fn
      {module, function, arguments, location} when is_list(arguments) ->
        {module, function, length(arguments), location}

      frame ->
        frame
    end)
  end

  defp now, do: System.monotonic_time(:millisecond)
end
