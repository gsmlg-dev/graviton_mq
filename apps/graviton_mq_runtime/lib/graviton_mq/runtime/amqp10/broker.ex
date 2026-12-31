defmodule GravitonMQ.Runtime.AMQP10.Broker do
  @moduledoc false
  use GenServer

  alias GravitonMQ.AMQP10.{Forwarding, Outcome, OutcomeMapper, Value}
  alias GravitonMQ.AMQP10.Codec.{Limits, Message}
  alias GravitonMQ.AMQP10.Error, as: ProtocolError
  alias GravitonMQ.Core.Message, as: CoreMessage
  alias GravitonMQ.Core.Outcome, as: CoreOutcome

  alias GravitonMQ.Runtime.AMQP10.{
    Connection,
    PublicationCredit,
    Queue,
    QueueRequests,
    StatusQuery,
    Terminus
  }

  alias GravitonMQ.Runtime.Telemetry

  # A busy Connection may miss one capacity query; its routes are retried after
  # this delay instead of closing the Connection or spinning the pump.
  @max_retained_claims GravitonMQ.AMQP10.SessionEngine.max_resume_tags()
  @capacity_timeout 25
  @capacity_retry 50
  # Soft queue pressure. Never revoke credit. Bound both the time since
  # consumer progress and the interval between pressure relief probes.
  @publisher_grace 1_000
  # A fenced queue is probed outside this process until it answers again.
  @probe_delay 1_000
  # The Manager never waits for a queue. A request missing this deadline (the
  # former GenServer.call timeout) is classified by taking it back.
  @request_deadline 5_000
  @max_queue_requests 4_096

  def start_link(configuration), do: GenServer.start_link(__MODULE__, configuration)

  def child_spec(configuration),
    do: %{id: __MODULE__, start: {__MODULE__, :start_link, [fn -> configuration end]}}

  # Include supervisor and listener discovery in the queue wait budget.
  # Leave 250 ms of the 1 s target for scheduling and collecting replies.
  @status_deadline 750

  # The Manager answers from its own state. The caller then asks every
  # unfenced queue concurrently under one deadline, so a stuck queue is
  # reported as :unresponsive and delays neither the caller nor the Manager.
  # Queue pids never leave this function.
  def status(owner, started \\ {:native, System.monotonic_time()}, kind \\ :status)
      when is_pid(owner) and kind in [:status, :health] do
    {origin, deadline} =
      case started do
        {:native, time} ->
          {time, System.convert_time_unit(time, :native, :millisecond) + @status_deadline}

        ms ->
          {System.convert_time_unit(ms, :millisecond, :native), ms + @status_deadline}
      end

    # The Manager writes into this exchange, so it must never be deleted
    # before that write: should this caller die, the table passes to the
    # Manager, which deletes it.
    table = :ets.new(__MODULE__, [:set, :public, {:heir, owner, :amqp10_status}])
    token = make_ref()
    :ok = call_status(owner, table, token, kind, origin)
    manager = System.monotonic_time()

    try do
      [{^token, result}] = :ets.take(table, token)

      # Operational and pump reads may share the next committed boundary.
      # Explicit Queue.status/1 and recovery probes remain FIFO barriers.
      requests =
        for {address, {:queue, queue}} <- result.queues, into: %{} do
          sent = System.monotonic_time()
          token = if kind == :status, do: StatusQuery.token(), else: make_ref()
          message = if kind == :status, do: :observe, else: :health
          {address, {Queue.send_request(queue, table, message, token), sent}}
        end

      submitted = System.monotonic_time()

      queues =
        Map.new(result.queues, fn
          {address, :unavailable} ->
            {address, :unavailable}

          {address, {:queue, _}} ->
            {request, _} = Map.fetch!(requests, address)
            {address, queue_status(table, request, deadline)}
        end)

      status = %{result | queues: queues}

      if kind == :status do
        StatusQuery.emit(
          origin,
          manager,
          submitted,
          System.monotonic_time(),
          requests,
          queues,
          table
        )

        Telemetry.amqp_status(status)
      end

      status
    after
      :ets.delete(table)
    end
  end

  # A failed call hands the exchange to the Manager instead of deleting it, so
  # a late status handler finds it intact; the Manager deletes it when the
  # ETS-TRANSFER arrives, after that handler. The exit is kept: a timed-out
  # status is never a result.
  defp call_status(owner, table, token, kind, origin) do
    GenServer.call(owner, {kind, table, token}, 5_000)
  catch
    :exit, reason ->
      hand_over(table, owner)
      if kind == :status, do: StatusQuery.failed(origin)
      exit(reason)
  end

  defp hand_over(table, owner) do
    :ets.give_away(table, owner, :amqp10_status)
  rescue
    # give_away/3 fails here only for a Manager that is no longer alive, which
    # can no longer write the table.
    ArgumentError -> :ets.delete(table)
  end

  defp queue_status(table, {request, token}, deadline) do
    case Queue.response(table, token, :gen_server.receive_response(request, {:abs, deadline})) do
      {:known, status} when is_map(status) -> status
      _ -> :unresponsive
    end
  end

  @impl true
  def init(configuration) do
    Process.flag(:trap_exit, true)
    Process.flag(:sensitive, true)
    {config, parent} = configuration.()
    table = :ets.new(__MODULE__, [:set, :private])

    :ets.insert(
      table,
      {:state,
       %{
         config: config,
         parent: parent,
         queues: %{},
         anchors: %{},
         probes: %{},
         auth_supervisor: nil,
         connections: %{},
         authenticating: MapSet.new(),
         sasl_failures: %{auth: 0, sys: 0, sys_perm: 0, sys_temp: 0},
         routes: :ets.new(__MODULE__, [:set, :private]),
         parked: %{},
         durable_names: %{},
         awaiting_inventory: MapSet.new(),
         link_names: MapSet.new(),
         operations: %{},
         jobs: %{},
         pump_scheduled: false,
         pump_remaining: nil,
         pump_again: false,
         pump_busy: MapSet.new(),
         consumer_progress: %{},
         retire_progress: %{},
         next_grant: %{},
         publications: %{},
         publishing_links: %{},
         publisher_waiters: %{},
         session_links: %{},
         connection_links: %{},
         session_slots: %{},
         connection_slots: %{},
         last_consumer: %{},
         wave_waiters: %{},
         retry_timer: nil,
         exchanges: %{},
         requests: QueueRequests.new(@max_queue_requests),
         reqids: :gen_server.reqids_new(),
         request_timers: %{},
         status_waiters: %{},
         status_batches: %{},
         deferred: false,
         queue_fences: 0
       }}
    )

    {:ok, %{table: table}, {:continue, :wire}}
  end

  @impl true
  def handle_continue(:wire, shell) do
    protect(fn ->
      state = data(shell)
      children = Supervisor.which_children(state.parent)
      {_, auth, _, _} = List.keyfind(children, :auth_tasks, 0)

      queues =
        Map.new(state.config.queues, fn address ->
          {_, queue, _, _} = List.keyfind(children, {Queue, address}, 0)
          {address, queue}
        end)

      state = %{state | auth_supervisor: auth, queues: queues}

      # One exchange per queue for the Manager's lifetime. Only boot
      # registration and the durable inventory may block (path 1).
      exchanges =
        Map.new(queues, fn {_, queue} -> {queue, :ets.new(__MODULE__, [:set, :public])} end)

      state = %{state | exchanges: exchanges}

      state =
        Enum.reduce(Map.values(queues), state, fn queue, state ->
          case Queue.watch(queue, self()) do
            :ok ->
              owner = anchor()

              links =
                if state.config.profile == :local_durable do
                  {:ok, links} = Queue.request(queue, {:recover_termini, owner})
                  links
                else
                  []
                end

              bind_queue(state, queue, owner, links)

            {:error, _} ->
              # A surviving queue may own names unknown to this new Manager.
              # Later fences already have an inventory and keep those names.
              state =
                if state.config.profile == :local_durable,
                  do: %{state | awaiting_inventory: MapSet.put(state.awaiting_inventory, queue)},
                  else: state

              start_probe(state, queue)
          end
        end)

      save(shell, state)
    end)
  end

  @impl true
  def handle_call(:web_socket_config, _from, shell) do
    config =
      Map.take(data(shell).config, [
        :connect_timeout,
        :send_timeout,
        :max_input_bytes,
        :max_input_frames_per_turn,
        :endpoint_options,
        :sasl
      ])

    {:reply, config, shell}
  end

  def handle_call({kind, table, token}, {caller, _}, shell) when kind in [:status, :health] do
    protect(fn ->
      if :ets.info(table, :owner) == caller and :ets.info(table, :protection) == :public do
        state = data(shell)

        queues =
          Map.new(state.queues, fn {address, queue} ->
            {address, if(fenced?(state, queue), do: :unavailable, else: {:queue, queue})}
          end)

        result = Map.put(status_fields(kind, state), :queues, queues)

        # The owning caller deletes its table only after this reply; a caller
        # whose call failed has given it to this process instead (status/1).
        true = :ets.insert(table, {token, result})
      end

      {:reply, :ok, shell}
    end)
  end

  def handle_call(_, _from, shell), do: {:reply, {:error, :unsupported_command}, shell}

  # Health checks fences and queue storage without scanning all Links.
  defp status_fields(:health, _state), do: %{}

  defp status_fields(:status, state) do
    %{
      profile: state.config.profile,
      connections: map_size(state.connections),
      links: :ets.info(state.routes, :size),
      suspended_links: map_size(state.parked),
      waiting_publishers: count_routes(state, %{credit_order: :"$1"}, [{:is_integer, :"$1"}]),
      publication_slots: Enum.sum(Map.values(state.publications)),
      deferred_publishers: count_routes(state, %{credit_started: :"$1"}, [{:is_integer, :"$1"}]),
      auth_jobs: map_size(state.jobs),
      authenticating: MapSet.size(state.authenticating),
      sasl_failures: state.sasl_failures,
      operations: map_size(state.operations),
      queue_requests: QueueRequests.size(state.requests),
      queue_fences: state.queue_fences
    }
  end

  @impl true
  def handle_info(message, shell),
    do: protect(fn -> save(shell, receive_message(message, data(shell))) end)

  # Replies and queue DOWNs for asynchronous requests are matched first; every
  # other message keeps its existing handler.
  defp receive_message(message, state) do
    case :gen_server.check_response(message, state.reqids, true) do
      {response, {queue, id}, reqids} ->
        queue_response(%{state | reqids: reqids}, queue, id, response)

      _no_request_or_no_reply ->
        info(message, state)
    end
  end

  defp info({:amqp10_connection_started, connection, %{pid: connection} = handle}, state)
       when is_pid(connection) do
    cond do
      Map.has_key?(state.connections, connection) ->
        state

      map_size(state.connections) >= state.config.max_connections ->
        Connection.close(connection, :connection_limit)
        state

      true ->
        record = %{
          monitor: Process.monitor(connection),
          handle: handle,
          closing: nil,
          peer_container_id: nil,
          # Deny-only until the Connection reports its negotiated principal.
          principal: :unauthenticated
        }

        %{state | connections: Map.put(state.connections, connection, record)}
    end
  end

  # Connection-local SASL facts: a principal (sent before its Endpoint starts,
  # hence before any Link event) and bounded counters. The principal returned
  # by the host callback (including any username the host puts in it) is
  # retained here for the connection's lifetime and passed to authorize/3.
  # SASL credentials and the authentication policy never reach this process.
  defp info({:amqp10_principal, connection, principal}, state) do
    case Map.fetch(state.connections, connection) do
      {:ok, record} ->
        %{
          state
          | connections: Map.put(state.connections, connection, %{record | principal: principal})
        }

      :error ->
        state
    end
  end

  defp info({:amqp10_sasl_authenticating, connection, active?}, state)
       when is_map_key(state.connections, connection) do
    authenticating =
      if active?,
        do: MapSet.put(state.authenticating, connection),
        else: MapSet.delete(state.authenticating, connection)

    %{state | authenticating: authenticating}
  end

  defp info({:amqp10_sasl_failure, _connection, code}, state)
       when code in [:auth, :sys, :sys_perm, :sys_temp],
       do: %{state | sasl_failures: Map.update!(state.sasl_failures, code, &(&1 + 1))}

  defp info({:amqp10_endpoint_event, connection, table, token}, state) do
    case Connection.take_event(table, token) do
      {:ok, event} ->
        if Map.has_key?(state.connections, connection),
          do: schedule(event(connection, event, state)),
          else: state

      :expired ->
        state
    end
  end

  defp info({:"ETS-TRANSFER", table, connection, {:amqp10_events, connection}}, state) do
    # Event tokens precede this signal from the same Connection. Its final
    # outcomes remain readable after process exit, before DOWN releases leases.
    :ets.delete(table)
    state
  end

  # A status exchange whose caller died or gave up (status/1). The status
  # handler skips a table its caller no longer owns, so it never writes here.
  defp info({:"ETS-TRANSFER", table, _caller, :amqp10_status}, state) do
    :ets.delete(table)
    state
  end

  defp info({:amqp10_endpoint_overflow, connection}, state),
    do: close_connection(state, connection, :event_limit)

  defp info({:force_close, connection, token}, state) do
    case Map.get(state.connections, connection) do
      %{closing: {_timer, ^token}} -> Process.exit(connection, :kill)
      _ -> :ok
    end

    state
  end

  defp info({:amqp10_endpoint_ready, connection}, state) do
    if Map.has_key?(state.connections, connection) do
      Connection.pump_ack(connection)
      schedule(state)
    else
      state
    end
  end

  defp info({:amqp10_queue_changed, queue}, state) do
    cond do
      queue not in Map.values(state.queues) ->
        state

      # A fenced queue is acknowledged again when its probe restores it.
      fenced?(state, queue) ->
        state

      QueueRequests.pending?(state.requests, queue, :watch_ack) ->
        state

      true ->
        case queue_request(state, queue, :watch_ack, {:pump_ack, self()}, nil, %{}) do
          {:ok, state} -> state
          {:error, :full, state} -> fence(state, queue)
        end
    end
  end

  defp info({:timeout, timer, {:link_expiry, id}}, state) do
    case state.parked[id] do
      %{timer: ^timer} -> expire_if_due(state, id)
      _ -> state
    end
  end

  defp info(:pump, state), do: pump(state)

  defp info({:pump_status, queue, token}, state) do
    case Map.get(state.status_batches, queue) do
      %{token: ^token} = batch -> pump_status(state, queue, batch)
      _ -> state
    end
  end

  defp info({:timeout, timer, {:retry_credit, key}}, state) do
    case route(state, key) do
      %{busy: {:retry_credit, ^timer}} = route ->
        state |> put_route(key, %{route | busy: nil}) |> schedule()

      _ ->
        state
    end
  end

  # Retire an expired claim even if the connection never regains capacity.
  defp info({:timeout, timer, {:pending_expiry, key}}, state) do
    case route(state, key) do
      %{pending_delivery: {delivery, bytes, deadline, ^timer}} = route ->
        if System.system_time(:millisecond) >= deadline do
          state = put_route(state, key, %{route | pending_delivery: nil})

          if delivery in route.replay do
            # The payload is no longer needed. Send only an abort on fresh
            # credit and retire this claim independently of its siblings.
            schedule(state)
          else
            complete(
              state,
              %{kind: :send, key: key, delivery: delivery},
              {:ok, :expired_before_transfer}
            )
          end
        else
          pending = pending_delivery(key, delivery, bytes, deadline)
          put_route(state, key, %{route | pending_delivery: pending})
        end

      _ ->
        state
    end
  end

  defp info({:pump_retry, timer}, %{retry_timer: timer} = state),
    do: schedule(%{state | retry_timer: nil})

  defp info({:probe_queue, queue}, state) do
    if fenced?(state, queue) and not Enum.any?(state.probes, &(elem(&1, 1) == queue)) do
      {_pid, reference} = spawn_monitor(fn -> probe(queue) end)
      %{state | probes: Map.put(state.probes, reference, queue)}
    else
      state
    end
  end

  defp info({reference, result}, state) when is_reference(reference) do
    case Map.pop(state.jobs, reference) do
      {nil, _} ->
        state

      {job, jobs} ->
        Process.demonitor(reference, [:flush])
        Process.cancel_timer(job.timer)
        decision = if result == :allow and now() < job.deadline, do: :allow, else: :deny
        state = %{state | jobs: jobs}

        if route_matches?(state, job.key, job.token),
          do: decide(state, job.key, decision),
          else: state
    end
  end

  defp info({:auth_timeout, reference}, state) do
    case Map.pop(state.jobs, reference) do
      {nil, _} ->
        state

      {job, jobs} ->
        Process.demonitor(reference, [:flush])
        Process.exit(job.pid, :kill)
        state = %{state | jobs: jobs}

        if route_matches?(state, job.key, job.token),
          do: decide(state, job.key, :deny),
          else: state
    end
  end

  defp info({:DOWN, reference, :process, _pid, reason}, %{probes: probes} = state)
       when is_map_key(probes, reference) do
    {queue, probes} = Map.pop!(probes, reference)
    restore(%{state | probes: probes}, queue, reason)
  end

  defp info({:DOWN, reference, :process, pid, _reason}, state) do
    case Map.get(state.jobs, reference) do
      nil ->
        case Map.get(state.connections, pid) do
          %{monitor: ^reference} -> remove_connection(state, pid)
          _ -> state
        end

      job ->
        Process.cancel_timer(job.timer)
        state = %{state | jobs: Map.delete(state.jobs, reference)}

        if route_matches?(state, job.key, job.token),
          do: decide(state, job.key, :deny),
          else: state
    end
  end

  defp info({:queue_deadline, queue, token}, state) do
    case Map.get(state.request_timers, queue) do
      {^token, _timer, _deadline} ->
        state = %{state | request_timers: Map.delete(state.request_timers, queue)}
        table = Map.fetch!(state.exchanges, queue)

        state
        |> expire_requests(queue, table, now())
        |> arm_requests(queue)

      _ ->
        state
    end
  end

  defp info(_, state), do: state

  defp expire_requests(state, queue, table, now) do
    case QueueRequests.expire_head(state.requests, queue, now) do
      :none ->
        state

      {entry, requests} ->
        outcome = Queue.classify(table, entry.token)
        Telemetry.stage(:queue_deadline, entry.started)
        record_recall(entry, outcome, :publication_recalled)

        %{state | requests: requests}
        |> answered(entry, outcome)
        |> expire_requests(queue, table, now)
    end
  end

  # Only a request atomically taken back before execution is safe to
  # classify as unexecuted. Never infer this from a timer or fence alone.
  defp record_recall(%{kind: kind, started: started}, :not_executed, stage)
       when kind in [:enqueue, :publish],
       do: Telemetry.stage(stage, started)

  defp record_recall(_, _, _), do: :ok

  defp event(connection, {:event, {:connected, container}}, state) do
    record = Map.fetch!(state.connections, connection)

    %{
      state
      | connections:
          Map.put(state.connections, connection, %{record | peer_container_id: container})
    }
  end

  defp event(
         connection,
         {:event, {:session, sid, {:attach_requested, identity, token, pdu}}},
         state
       ) do
    key = {connection, sid, identity}
    state = remove_route(state, key)
    role = elem(identity, 1)

    address =
      case if(role == :receiver, do: pdu.target, else: pdu.source) do
        %{address: %Value{type: :string, value: address}} -> address
        _ -> nil
      end

    peer = state.connections[connection].peer_container_id
    id = Terminus.key(state.config.container_id, peer, identity)
    state = expire_if_due(state, id)

    reserved =
      is_nil(pdu.unsettled) and
        (Map.has_key?(state.parked, id) or Map.has_key?(state.durable_names, id))

    if active_name?(state, key) or reserved do
      issue_untracked(
        state,
        connection,
        sid,
        {:reject_link, identity, token,
         error("amqp:resource-locked", "link name is already active")}
      )
    else
      case Map.fetch(state.queues, address) do
        {:ok, queue} ->
          if closing?(state, connection) do
            state
          else
            route = %{
              key: key,
              token: token,
              queue: queue,
              address: address,
              role: role,
              phase: :authorizing,
              consumer: nil,
              generation: nil,
              busy: nil,
              queue_ref: nil,
              pending_delivery: nil,
              recovery: recovery(state, key, pdu),
              previous_expiry: nil,
              partial_publication: nil,
              resume_publications: %{},
              publication_credit: 0,
              publishing: %{},
              transfers: %{},
              replay: [],
              settling: 0,
              overlap: nil,
              credit_due: nil,
              credit_order: nil,
              credit_blocked: false,
              credit_started: nil,
              waiting_since: nil,
              credit: false,
              receiving: false
            }

            true = :ets.insert_new(state.routes, {key, route, :inactive})
            state = %{state | link_names: MapSet.put(state.link_names, key)}

            authorize(state, key)
          end

        :error ->
          issue_untracked(
            state,
            connection,
            sid,
            {:reject_link, identity, token, error("amqp:not-found", "queue is not configured")}
          )
      end
    end
  end

  defp event(connection, {:event, {:session, sid, {:attached, identity}}}, state) do
    key = {connection, sid, identity}

    case route(state, key) do
      %{phase: :accepting, previous_expiry: expires, role: :receiver, recovery: %{durable: true}} =
          route
      when is_integer(expires) ->
        # Keep the parked deadline intact through reauthorization and
        # construction of the Attach. Activate before granting new credit.
        keep = Map.keys(route.resume_publications)
        message = {:activate_target, route.consumer, route.generation, expires, keep}
        # Until the queue confirms activation a disconnect must re-park
        # under the old deadline, even if the peer has seen our Attach.
        state = put_route(state, key, %{route | phase: :active})

        case queue_request(state, route.queue, :activate_target, message, key, %{}) do
          {:ok, state} -> state
          {:error, :full, state} -> fence(state, route.queue)
        end

      %{phase: :accepting} = route ->
        put_route(state, key, %{route | phase: :active, previous_expiry: nil})

      _ ->
        state
    end
  end

  # Same-session suspension is limited to ordinary quiescent Links.
  defp event(connection, {:event, {:session, sid, {:suspended, identity, _}}}, state),
    do: remove_route(state, {connection, sid, identity})

  # Admission can time out while an old lease is being looked up. No
  # replacement Attach completed, so keep the original absolute deadline.
  defp event(
         connection,
         {:event, {:session, sid, {:refused, identity, :admission_timeout}}},
         state
       ) do
    key = {connection, sid, identity}

    case route(state, key) do
      %{role: :receiver, recovery: %{durable: true}, previous_expiry: at} = route
      when is_integer(at) ->
        state |> park_route(key, route) |> release_names(&(&1 == key))

      _ ->
        state |> remove_route(key) |> release_names(&(&1 == key))
    end
  end

  defp event(connection, {:event, {:session, sid, {kind, identity, _}}}, state)
       when kind in [:detached, :refused],
       do:
         state
         |> remove_route({connection, sid, identity})
         |> release_names(fn key -> key == {connection, sid, identity} end)

  # Only the first fragment is checkpointed. The final enqueue and park
  # requests use the same queue mailbox, so they cannot overtake it.
  defp event(
         connection,
         {:event, {:session, sid, {:partial_checkpoint, identity, tag, bytes}}},
         state
       ) do
    case route(state, {connection, sid, identity}) do
      %{phase: :active, role: :receiver, recovery: %{durable: true}} = route ->
        checkpoint(state, route, {tag.value, bytes})

      _ ->
        state
    end
  end

  # Volatile links keep their prefix only in this coordinator.
  defp event(connection, {:event, {:session, sid, {:partial_started, identity, tag}}}, state),
    do: remember_partial(state, {connection, sid, identity}, tag)

  defp event(
         connection,
         {:event, {:session, sid, {:partial_prefix, identity, tag, bytes}}},
         state
       ),
       do: remember_partial(state, {connection, sid, identity}, {tag, bytes})

  # A sender can return unused credit without a Transfer. Keep any
  # fragmented delivery charged until its final Transfer or abort.
  defp event(
         connection,
         {:event, {:session, sid, {:publication_drained, identity, skipped}}},
         state
       ) do
    key = {connection, sid, identity}

    case route(state, key) do
      %{phase: :active, role: :receiver} = route
      when skipped > 0 and skipped <= route.publication_credit ->
        left = route.publication_credit - skipped
        put_route(state, key, %{route | credit: left > 0, publication_credit: left})

      _ ->
        state
    end
  end

  defp event(connection, {:event, {:session, sid, {:publication_aborted, identity, tag}}}, state) do
    key = {connection, sid, identity}

    case route(state, key) do
      %{phase: :active, role: :receiver, recovery: %{durable: true}} = route ->
        case charge_publication(state, route, tag.value, :aborted) do
          {:ok, state} -> retire_publication(state, key, tag.value)
          :error -> close_connection(state, connection, :unadmitted_delivery)
        end

      _ ->
        state
    end
  end

  defp event(connection, {:event, {:session, sid, {:aborted, identity, _}}}, state) do
    key = {connection, sid, identity}

    case route(state, key) do
      nil ->
        state

      route ->
        put_route(state, key, %{
          route
          | credit: false,
            receiving: false,
            publication_credit: 0,
            partial_publication: nil
        })
    end
  end

  # A failed socket write produces a Session error before the transport
  # disconnect. Let disconnect park recoverable Links and their receipts.
  defp event(_connection, {:event, {:session_error, _, {:write_failed, _}}}, state), do: state

  defp event(connection, {:event, {:session_error, sid, _}}, state),
    do: remove_routes(state, fn {conn, session, _} -> conn == connection and session == sid end)

  defp event(connection, {:event, {:session_ended, sid, _}}, state) do
    predicate = fn {conn, session, _} -> conn == connection and session == sid end
    state |> park_routes(predicate) |> release_names(predicate)
  end

  defp event(connection, {:event, {:disconnected, _}}, state),
    do: remove_connection(state, connection)

  defp event(connection, {:delivery, sid, identity, token, raw, metadata}, state) do
    key = {connection, sid, identity}

    case route(state, key) do
      %{phase: :active, role: :receiver, recovery: %{durable: true}} = route ->
        publish(state, route, token, raw, metadata)

      %{phase: :active, role: :receiver, queue_ref: nil} = route ->
        state =
          put_route(state, key, %{
            route
            | credit: false,
              publication_credit: 0,
              receiving: true,
              partial_publication: nil
          })

        case prepare_message(route, raw, metadata, state.config) do
          {:enqueue, message} ->
            case queue_request(state, route.queue, :enqueue, message, key, %{delivery: token}) do
              {:ok, state} -> state
              # Not executed: the sender may resend (owner Q5).
              {:error, :full, state} -> settle_publication(state, key, token, %Outcome.Released{})
            end

          outcome ->
            settle_publication(state, key, token, outcome)
        end

      _ ->
        close_connection(state, connection, :unadmitted_delivery)
    end
  end

  defp event(connection, {:operation, reference, result}, state) do
    case Map.pop(state.operations, reference) do
      {nil, _} ->
        state

      {operation, operations} ->
        state = %{state | operations: operations}

        if elem(operation.key, 0) == connection and
             route_matches?(state, operation.key, operation.token) do
          case operation.kind do
            :demand -> Telemetry.stage(:credit, operation.started)
            :send -> Telemetry.stage(:transfer, operation.started)
            :publication_settle -> Telemetry.stage(:publication_settle, operation.started)
            _ -> :ok
          end

          complete(state, operation, result)
        else
          state
        end
    end
  end

  defp event(_, _, state), do: state

  # Checkpoints, admissions, withdrawals and park requests all use the
  # same FIFO. Fragments do not occupy the route control request slot.
  defp checkpoint(state, route, record) do
    message = {:publication, route.consumer, route.generation, record}

    case queue_request(state, route.queue, :publication, message, nil, %{}) do
      {:ok, state} -> state
      {:error, :full, state} -> fence(state, route.queue)
    end
  end

  defp remember_partial(state, key, entry) do
    case route(state, key) do
      %{phase: :active, role: :receiver, recovery: request} = route when not is_nil(request) ->
        put_route(state, key, %{route | partial_publication: entry})

      _ ->
        state
    end
  end

  defp active_name?(state, {connection, _, identity} = key) do
    peer = Map.fetch!(state.connections, connection).peer_container_id

    Enum.any?(state.link_names, fn {owner, _sid, name} = occupied ->
      occupied != key and name == identity and
        Map.fetch!(state.connections, owner).peer_container_id == peer
    end)
  end

  defp authorize(state, key) do
    principal = Map.fetch!(state.connections, elem(key, 0)).principal

    # A connection without a reported principal is never offered to the host.
    if map_size(state.jobs) >= state.config.max_auth_jobs or principal == :unauthenticated do
      decide(state, key, :deny)
    else
      route = fetch_route!(state, key)
      action = if route.role == :receiver, do: :send, else: :receive
      callback = state.config.authorize
      address = route.address

      task =
        authorization_task(state.auth_supervisor, fn ->
          Process.flag(:sensitive, true)

          started = System.monotonic_time()

          decision =
            try do
              if callback.(principal, action, address) == :allow, do: :allow, else: :deny
            rescue
              _ -> :deny
            catch
              _, _ -> :deny
            end

          GravitonMQ.Runtime.Telemetry.auth(:amqp10, :authorize, started, decision)
          decision
        end)

      case task do
        {:ok, task} ->
          timer = Process.send_after(self(), {:auth_timeout, task.ref}, state.config.auth_timeout)

          job = %{
            pid: task.pid,
            timer: timer,
            deadline: now() + state.config.auth_timeout,
            key: key,
            token: route.token
          }

          %{state | jobs: Map.put(state.jobs, task.ref, job)}

        :unavailable ->
          decide(state, key, :deny)
      end
    end
  end

  defp decide(state, key, :allow) do
    route = fetch_route!(state, key)

    cond do
      fenced?(state, route.queue) -> reject(state, key, unavailable())
      route.recovery != nil -> recover_or_register(state, route)
      route.role == :receiver -> accept(state, key, route)
      true -> register(state, key, route)
    end
  end

  defp decide(state, key, :deny),
    do: reject(state, key, error("amqp:unauthorized-access", "link admission denied"))

  defp reject(state, key, error) do
    route = fetch_route!(state, key)

    state =
      issue_untracked(
        state,
        elem(key, 0),
        elem(key, 1),
        {:reject_link, elem(key, 2), route.token, error}
      )

    remove_route(state, key)
  end

  defp accept(state, key, route) do
    state = put_route(state, key, %{route | phase: :accepting})

    command =
      case route.recovery do
        %{durable: true, tags: tags} when is_list(tags) and route.role == :receiver ->
          local =
            for tag <- tags, Map.has_key?(route.resume_publications, tag.value) do
              case route.resume_publications[tag.value] do
                nil -> tag
                other -> {tag, other}
              end
            end

          {:accept_link, elem(key, 2), route.token, local}

        %{tags: tags} when is_list(tags) and route.role == :receiver ->
          {:accept_link, elem(key, 2), route.token, List.wrap(route.partial_publication)}

        %{tags: tags} when is_list(tags) ->
          local = for ref <- route.replay, do: Value.binary(Terminus.tag(route.consumer, ref))
          {:accept_link, elem(key, 2), route.token, local}

        _ ->
          {:accept_link, elem(key, 2), route.token}
      end

    issue(state, key, :accept, command)
  end

  # Sources retain claims. Durable Targets retain the pending publication
  # or its outcome. An absent tag is never proof of successful admission.
  defp recovery(state, {connection, _, {_, role} = identity}, pdu) do
    terminus = if role == :sender, do: pdu.source, else: pdu.target

    case terminus do
      %{timeout: %Value{value: seconds}, expiry_policy: %Value{value: "link-detach"}}
      when seconds in 1..300 ->
        record = Map.fetch!(state.connections, connection)

        %{
          id: Terminus.key(state.config.container_id, record.peer_container_id, identity),
          seconds: seconds,
          durable: terminus.durable == Value.uint(2),
          principal: Terminus.principal(record.principal),
          tags: if(pdu.unsettled, do: Enum.map(pdu.unsettled.value, &elem(&1, 0)))
        }

      _ ->
        nil
    end
  end

  defp recover_or_register(state, %{recovery: request, key: key} = route) do
    state = expire_if_due(state, request.id)
    saved = state.parked[request.id]

    cond do
      state.config.max_recoverable_links == 0 ->
        reject(state, key, error("amqp:not-implemented", "link recovery is disabled"))

      request.durable and state.config.profile != :local_durable ->
        reject(
          state,
          key,
          error("amqp:not-implemented", "durable terminus requires persistent storage")
        )

      is_nil(request.tags) and (saved != nil or is_map_key(state.durable_names, request.id)) ->
        reject(state, key, error("amqp:resource-locked", "link awaits resumption"))

      is_nil(request.tags) and MapSet.size(state.awaiting_inventory) > 0 ->
        reject(state, key, unavailable())

      is_nil(request.tags) ->
        # A durable lease still consumes its slot if its route vanished
        # during registration, cleanup or a queue fence.
        occupied =
          map_size(state.durable_names) +
            Enum.count(state.parked, fn {_, link} -> not link.durable end) +
            count_routes(state, %{recovery: %{durable: false}, phase: :"$1"}, [
              {:"=/=", :"$1", :authorizing}
            ])

        cond do
          occupied >= state.config.max_recoverable_links ->
            reject(state, key, error("amqp:resource-limit-exceeded", "recovery limit reached"))

          route.role == :receiver and not request.durable ->
            accept(state, key, route)

          true ->
            register(state, key, route)
        end

      is_nil(saved) or saved.queue != route.queue or saved.principal != request.principal or
        saved.seconds != request.seconds or saved.durable != request.durable ->
        reject(state, key, error("amqp:not-found", "matching terminus unavailable"))

      route.role == :receiver and not request.durable ->
        # The old transfer may no longer be unsettled at its sender.
        entry = saved.partial_publication
        tag = if is_tuple(entry), do: elem(entry, 0), else: entry

        route = %{
          route
          | previous_expiry: saved.expires,
            partial_publication: if(tag in request.tags, do: entry)
        }

        state |> forget_link(request.id) |> accept(key, route)

      true ->
        route = %{
          route
          | phase: :registering,
            previous_expiry: saved.expires,
            consumer: saved.consumer,
            generation: saved.generation,
            transfers: saved.transfers
        }

        message =
          {:resume, saved.consumer, saved.generation, Enum.map(request.tags, & &1.value),
           saved.expires}

        state = state |> forget_link(request.id) |> put_route(key, route)

        case queue_request(state, route.queue, :resume, message, key, %{}) do
          {:ok, state} -> state
          {:error, :full, state} -> fence(state, route.queue)
        end
    end
  end

  # A Link name spans queue addresses. A lost route, a dead anchor or
  # a timed-out write cannot prove that a durable registration is gone.
  # Only a known refusal, committed cleanup or an ordered inventory can.
  defp reserve_name(state, id, queue) do
    if Map.has_key?(state.durable_names, id) or Map.has_key?(state.parked, id),
      do: exit(:duplicate_durable_terminus)

    %{state | durable_names: Map.put(state.durable_names, id, queue)}
  end

  defp release_name(state, %{queue: queue, data: %{consumer: consumer}}) do
    with %{id: id} <- Terminus.decode(consumer),
         ^queue <- state.durable_names[id] do
      %{state | durable_names: Map.delete(state.durable_names, id)}
    else
      _ -> state
    end
  end

  # A taken-back request never left the exchange. An in-flight write may
  # have left a valid lease even when its caller saw no reply.
  defp registration_absent?(:not_executed), do: true

  defp registration_absent?({:known, {:error, reason}}),
    do: reason not in [:unknown_outcome, :persistence_failed, :terminus_in_use]

  defp registration_absent?(_), do: false

  defp bind_queue(state, queue, owner, links) do
    names = Map.reject(state.durable_names, fn {_, owner_queue} -> owner_queue == queue end)

    state = %{
      state
      | anchors: Map.put(state.anchors, queue, owner),
        durable_names: names,
        awaiting_inventory: MapSet.delete(state.awaiting_inventory, queue)
    }

    Enum.reduce(links, state, fn link, state ->
      state
      |> reserve_name(link.id, queue)
      |> remember_link(Map.put(link, :queue, queue))
      |> expire_if_due(link.id)
    end)
  end

  defp park_routes(state, predicate) do
    Enum.reduce(route_keys(state), state, fn key, state ->
      if predicate.(key), do: park_route(state, key, route(state, key)), else: state
    end)
  end

  defp park_route(state, key, %{phase: phase, recovery: request} = route)
       when not is_nil(request) and
              (phase == :active or
                 (phase in [:registering, :accepting] and is_integer(route.previous_expiry))) do
    # An interrupted reattach must not renew the original expiry. Queue
    # commands from this process are ordered after all final settlements.
    saved =
      Map.merge(Map.take(request, [:id, :principal, :seconds, :durable]), %{
        queue: route.queue,
        expires: route.previous_expiry || wall_now() + request.seconds * 1_000,
        transfers: route.transfers,
        partial_publication: route.partial_publication,
        consumer: route.consumer,
        generation: route.generation
      })

    state
    |> put_route(key, %{route | consumer: nil})
    |> remove_route(key)
    |> remember_link(saved)
    |> park_claims(saved)
  end

  defp park_route(state, key, _), do: remove_route(state, key)

  defp park_claims(state, %{consumer: nil}), do: state

  defp park_claims(state, saved) do
    message = {:park, saved.consumer, saved.generation, saved.expires, Map.keys(saved.transfers)}

    case queue_request(state, saved.queue, :park, message, nil, %{}) do
      {:ok, state} -> state
      {:error, :full, state} -> fence(state, saved.queue)
    end
  end

  defp remember_link(state, saved) do
    next =
      Enum.reduce(Map.values(saved.transfers), saved.expires, fn
        nil, next -> next
        at, next -> min(at, next)
      end)

    delay = min(300_000, max(0, next - wall_now()))
    timer = :erlang.start_timer(delay, self(), {:link_expiry, saved.id})
    %{state | parked: Map.put(state.parked, saved.id, Map.put(saved, :timer, timer))}
  end

  defp expire_if_due(state, id) do
    case state.parked[id] do
      nil ->
        state

      saved ->
        now = wall_now()
        live = Map.reject(saved.transfers, fn {_, at} -> is_integer(at) and at <= now end)

        cond do
          saved.expires <= now or
              (not saved.durable and live == %{} and saved.transfers != %{}) ->
            expire_link(state, id)

          live != saved.transfers ->
            saved = %{saved | transfers: live}
            state |> forget_link(id) |> remember_link(saved) |> park_claims(saved)

          :erlang.read_timer(saved.timer) == false ->
            remember_link(state, saved)

          true ->
            state
        end
    end
  end

  defp wall_now, do: System.system_time(:millisecond)

  defp forget_link(state, id) do
    Process.cancel_timer(state.parked[id].timer)
    %{state | parked: Map.delete(state.parked, id)}
  end

  defp expire_link(state, id) do
    saved = state.parked[id]
    state = forget_link(state, id)

    if saved.consumer,
      do: cleanup(state, saved.queue, saved.consumer, saved.generation),
      else: state
  end

  defp drop_parked(parked, queue) do
    Map.reject(parked, fn {_id, saved} ->
      if saved.queue == queue do
        Process.cancel_timer(saved.timer)
        true
      else
        false
      end
    end)
  end

  # This coordinator consumes ordered Connection outcome events before DOWN.
  # Monitoring the socket owner in Queue would race that final settlement
  # against a DOWN delivered independently to Queue. Queue instead monitors a
  # per-queue anchor that lives exactly as long as this coordinator unless the
  # coordinator fences that queue. Either death parks durable leases.
  defp register(state, key, route) do
    {kind, consumer} =
      case route.recovery do
        %{durable: true} = request when route.role == :receiver ->
          {:register_terminus, Terminus.encode_target(request)}

        %{durable: true} = request ->
          {:register_terminus, Terminus.encode(request)}

        _ ->
          {:register, :crypto.strong_rand_bytes(24)}
      end

    message = {kind, consumer, Map.fetch!(state.anchors, route.queue)}
    state = put_route(state, key, %{route | phase: :registering})

    case queue_request(state, route.queue, :register, message, key, %{consumer: consumer}) do
      {:ok, state} ->
        if kind == :register_terminus,
          do: reserve_name(state, route.recovery.id, route.queue),
          else: state

      {:error, :full, state} ->
        reject(state, key, error("amqp:resource-limit-exceeded", "queue request limit reached"))
    end
  end

  # Path 12. A fenced queue recovers leases when its anchor dies.
  defp cleanup(state, queue, consumer, generation) do
    if fenced?(state, queue) do
      state
    else
      case queue_request(state, queue, :disconnect, {:disconnect, consumer, generation}, nil, %{
             consumer: consumer
           }) do
        {:ok, state} -> state
        {:error, :full, state} -> fence(state, queue)
      end
    end
  end

  # Credit accounts for both queued admissions and outcomes waiting for
  # second settlement. Neither the delivery id nor the Link name alone
  # identifies an operation after a detach/reattach.
  defp charge_publication(state, route, tag, token) do
    if route.publication_credit > 0 and not Map.has_key?(route.publishing, tag) do
      left = route.publication_credit - 1

      route = %{
        route
        | credit: left > 0,
          publication_credit: left,
          publishing: Map.put(route.publishing, tag, token),
          resume_publications: Map.delete(route.resume_publications, tag)
      }

      {:ok, put_route(state, route.key, route)}
    else
      :error
    end
  end

  defp publish(state, route, token, raw, %{delivery_tag: %Value{value: tag}} = metadata) do
    key = route.key

    case charge_publication(state, route, tag, token) do
      {:ok, state} ->
        case publication_message(route, tag, raw, metadata, state.config) do
          {:enqueue, message} ->
            request = {:publish, route.consumer, route.generation, tag, message}
            data = %{delivery: token, tag: tag}

            case queue_request(state, route.queue, :publish, request, key, data) do
              {:ok, state} -> state
              {:error, :full, state} -> close_connection(state, elem(key, 0), :command_limit)
            end

          %Outcome.Rejected{} = outcome ->
            # A malformed fragmented message may already have a checkpoint.
            # Drop it in FIFO order before the next first fragment arrives.
            message = {:forget_publication, route.consumer, route.generation, tag}

            case queue_request(state, route.queue, :publication_discard, message, key, %{
                   tag: tag,
                   delivery: token,
                   outcome: outcome
                 }) do
              {:ok, state} -> state
              {:error, :full, state} -> fence(state, route.queue)
            end

          outcome ->
            publication_outcome(state, key, tag, token, outcome)
        end

      :error ->
        close_connection(state, elem(key, 0), :unadmitted_delivery)
    end
  end

  # A terminal resume only rebuilds the delivery-id for settlement. It
  # must never enqueue, including after consumption, expiry or compaction.
  defp publication_message(route, tag, raw, metadata, config) do
    case {Map.fetch(route.resume_publications, tag), metadata} do
      {{:ok, :accepted}, %{resumed: true, message_format: 0}} when raw == <<>> ->
        %Outcome.Accepted{}

      {{:ok, :accepted}, _} ->
        :unknown

      {:error, %{resumed: true}} ->
        :unknown

      _ ->
        prepare_message(route, raw, metadata, config)
    end
  end

  defp publication_outcome(state, key, _tag, _token, :unknown),
    do: close_connection(state, elem(key, 0), :queue_outcome_unknown)

  defp publication_outcome(state, key, tag, token, outcome),
    do: issue(state, key, {:publication_settle, tag}, {:settle, token, outcome})

  defp retire_publication(state, key, tag) do
    route = fetch_route!(state, key)
    message = {:forget_publication, route.consumer, route.generation, tag}

    case queue_request(state, route.queue, :publication_retire, message, key, %{tag: tag}) do
      {:ok, state} -> state
      {:error, :full, state} -> fence(state, route.queue)
    end
  end

  defp prepare_message(route, raw, %{message_format: 0} = metadata, config) do
    maximum = Keyword.get(config.queue_options, :max_message_bytes, 1_048_576)

    with {:ok, message, <<>>} <- Message.decode(raw, %Limits{max_value_bytes: maximum}),
         {:ok, durable?} <- profile_message(message.sections, config.profile) do
      arrived = Map.get_lazy(metadata, :arrived_at, fn -> System.system_time(:millisecond) end)
      deadline = Forwarding.deadline(message.sections, arrived)

      {:enqueue,
       {:enqueue, raw, %CoreMessage.Format{family: "amqp-1.0", identifier: 0},
        %CoreMessage.Index{routing: %{"address" => route.address}, expires_at: deadline},
        durable?}}
    else
      {:error, reason} -> refusal(reason)
      _ -> refusal(:decode_error)
    end
  end

  defp prepare_message(_, _, _, _),
    do: %Outcome.Rejected{error: error("amqp:not-implemented", "unsupported message format")}

  # No disposition is invented for an unknown publication outcome.
  defp settle_publication(state, key, _token, :unknown),
    do: close_connection(state, elem(key, 0), :queue_outcome_unknown)

  defp settle_publication(state, key, token, {:reject_durable, outcome}),
    do: issue(state, key, {:settle, outcome.error}, {:settle, token, outcome})

  defp settle_publication(state, key, token, outcome),
    do: issue(state, key, :settle, {:settle, token, outcome})

  defp publication(:not_executed, _profile), do: %Outcome.Released{}
  defp publication(:uncertain, _profile), do: :unknown

  defp publication({:known, {:ok, acceptance}}, profile),
    do: if(accepted(acceptance, profile) == :ok, do: %Outcome.Accepted{}, else: :unknown)

  defp publication({:known, {:error, reason}}, _profile), do: refusal(reason)

  # A stale lease or a conflicting terminal tag must never generate a
  # fresh settlement that could delete an earlier receipt.
  defp refusal(reason)
       when reason in [
              :persistence_failed,
              :unknown_outcome,
              :unresolved_publication,
              :inactive_publisher,
              :stale_consumer,
              :recovery_limit
            ],
       do: :unknown

  defp refusal(:durability_unsupported),
    do:
      {:reject_durable,
       %Outcome.Rejected{
         error: error("amqp:precondition-failed", "memory queue cannot accept durable messages")
       }}

  defp refusal(reason) when reason in [:queue_full, :message_too_large, :byte_limit],
    do: %Outcome.Rejected{error: error("amqp:resource-limit-exceeded", "queue capacity exceeded")}

  defp refusal(_reason),
    do: %Outcome.Rejected{error: error("amqp:decode-error", "message was not admitted")}

  defp accepted(:accepted_in_memory, :memory), do: :ok
  defp accepted({:accepted_durable, %GravitonMQ.Core.CommitRef{}}, :local_durable), do: :ok
  defp accepted(_, _), do: {:error, :unknown_outcome}

  defp profile_message(sections, profile) do
    header =
      case List.keyfind(sections, :header, 0) do
        {:header, %Value{type: :list, value: fields}} -> fields
        nil -> []
      end

    durable? = Enum.at(header, 0) == Value.boolean(true)

    if durable? and profile != :local_durable,
      do: {:error, :durability_unsupported},
      else: {:ok, durable?}
  end

  defp complete(state, %{kind: :send} = operation, result) do
    route = fetch_route!(state, operation.key)

    # A transport loss reports send completion before disconnect. Keep the
    # claim attached to the lease until the peer reconciles or time runs out.
    if route.recovery &&
         match?({:unknown, reason} when reason != :receiver_settled_without_outcome, result) do
      # Detach and End also complete outstanding sends. The ordered
      # lifecycle event owns cleanup and must leave other Sessions alone.
      put_route(state, operation.key, %{route | busy: :interrupted})
    else
      finish_send(state, operation, route, result)
    end
  end

  defp complete(state, %{kind: :publication_settle, key: key, tag: tag}, {:ok, _}),
    do: retire_publication(state, key, tag)

  defp complete(state, operation, {:ok, value}) do
    route = fetch_route!(state, operation.key)

    route =
      case operation.kind do
        :demand ->
          completed = System.monotonic_time()
          Telemetry.stage_span(:publisher_grant, route.waiting_since, completed, value)
          Telemetry.stage_span(:publisher_schedule, route.waiting_since, operation.started, value)
          Telemetry.stage_span(:publisher_flow, operation.started, completed, value)

          %{
            route
            | busy: nil,
              credit: true,
              publication_credit: value,
              credit_order: nil,
              credit_blocked: false,
              waiting_since: nil,
              credit_started: nil,
              credit_due: nil
          }

        :settle ->
          %{route | busy: nil, receiving: false}

        _ ->
          %{route | busy: nil}
      end

    put_route(state, operation.key, route)
  end

  defp complete(
         state,
         %{kind: :settle, rejection_error: %ProtocolError{} = error} = operation,
         _result
       ),
       do: detach(state, operation.key, error)

  # Another Link can have reserved the whole Session budget. Keep its
  # deliveries alive and throttle the blocked Link, even on a busy pump.
  defp complete(state, %{kind: :demand, key: key, started: started}, {:error, reason})
       when reason in [:demand_not_admitted, :operation_limit] do
    route = route(state, key)
    Telemetry.stage(:publisher_retry, started)
    timer = :erlang.start_timer(@capacity_retry, self(), {:retry_credit, key})
    put_route(state, key, %{route | busy: {:retry_credit, timer}, publication_credit: 0})
  end

  # A transport loss can complete a pending command before the lifecycle
  # event, even if its first write never reached the socket.
  defp complete(state, %{kind: kind, key: key}, result)
       when kind in [:settle, :demand, :publication_settle] do
    case route(state, key) do
      %{role: :receiver, recovery: %{durable: true}} = route ->
        if result in [{:error, :settlement_not_admitted}, {:error, :operation_limit}] do
          close_connection(state, elem(key, 0), :command_not_admitted)
        else
          put_route(state, key, %{route | busy: :interrupted})
        end

      _ ->
        detach(state, key, "link operation failed")
    end
  end

  defp complete(state, %{kind: :accept, key: key}, _result) do
    case route(state, key) do
      %{phase: :accepting, previous_expiry: at} = route when is_integer(at) ->
        # A transport interruption can finish the admission operation
        # before the socket owner reports its disconnection.
        state
        |> park_route(key, route)
        |> issue_untracked(elem(key, 0), elem(key, 1), {:detach, elem(key, 2)})

      _ ->
        detach(state, key, "link operation failed")
    end
  end

  defp complete(state, operation, _result),
    do: detach(state, operation.key, "link operation failed")

  defp finish_send(state, operation, route, result) do
    outcome =
      case result do
        {:ok, expired} when expired in [:expired_before_transfer, :aborted] ->
          %CoreOutcome.Retire{}

        {:ok, outcome} ->
          OutcomeMapper.to_core(outcome)

        {:error, {:outcome_known, outcome, _}} ->
          OutcomeMapper.to_core(outcome)

        _ ->
          %CoreOutcome.MakeAvailable{}
      end

    next = %{
      route
      | busy: if(route.recovery, do: route.busy),
        transfers: Map.delete(route.transfers, operation.delivery),
        settling: route.settling + 1,
        overlap:
          if(route.overlap == :eligible and match?({:ok, %Outcome.Accepted{}}, result),
            do: operation.delivery
          )
    }

    state = put_route(state, operation.key, next)
    message = {:settle, route.consumer, route.generation, operation.delivery, outcome}

    # Issued before any later cleanup disconnect of this route: one queue
    # serves the Manager's requests in order (final outcomes before DOWN).
    data = %{result: result}

    case queue_request(state, route.queue, :settle, message, operation.key, data) do
      {:ok, state} -> state
      {:error, :full, state} -> fence(state, route.queue)
    end
  end

  defp answered(state, %{kind: :publish, data: data} = entry, outcome) do
    if route_matches?(state, entry.key, entry.route_token) and
         route(state, entry.key).publishing[data.tag] == data.delivery do
      publication_outcome(
        state,
        entry.key,
        data.tag,
        data.delivery,
        publication(outcome, state.config.profile)
      )
    else
      state
    end
  end

  defp answered(state, %{kind: :publication_discard, data: data} = entry, {:known, :ok}) do
    if route_matches?(state, entry.key, entry.route_token) do
      publication_outcome(state, entry.key, data.tag, data.delivery, data.outcome)
    else
      state
    end
  end

  defp answered(state, %{kind: :publication_retire} = entry, {:known, :ok}) do
    if route_matches?(state, entry.key, entry.route_token) do
      route = route(state, entry.key)
      remaining = Map.delete(route.publishing, entry.data.tag)
      state |> put_route(entry.key, %{route | publishing: remaining}) |> schedule()
    else
      state
    end
  end

  defp answered(state, %{kind: :publication, key: nil}, {:known, :ok}), do: state

  defp answered(state, %{kind: :activate_target} = entry, {:known, {:error, :expired}}) do
    case take_route(state, entry) do
      {nil, state} -> state
      {_, state} -> detach(state, entry.key, error("amqp:not-found", "target expired"))
    end
  end

  defp answered(state, %{kind: :activate_target} = entry, {:known, :ok}) do
    case take_route(state, entry) do
      {nil, state} ->
        state

      {route, state} ->
        state |> put_route(entry.key, %{route | previous_expiry: nil}) |> schedule()
    end
  end

  defp answered(state, %{kind: kind} = entry, _)
       when kind in [:publication, :activate_target, :publication_retire, :publication_discard],
       do: fence(state, entry.queue)

  defp answered(state, %{kind: :park}, {:known, :ok}), do: state
  defp answered(state, %{kind: :park} = entry, _), do: fence(state, entry.queue)

  defp answered(state, %{kind: :resume} = entry, outcome) do
    {route, state} = take_route(state, entry)

    case {outcome, route} do
      {{:known, _}, nil} ->
        state

      {{:known, {:ok, {:publisher, records}}}, %{role: :receiver} = route} ->
        local =
          Map.new(records, fn
            %{"tag" => tag, "status" => "accepted"} -> {tag, :accepted}
            %{"tag" => tag, "prefix" => bytes} -> {tag, bytes}
          end)

        if route.previous_expiry > wall_now(),
          do: accept(state, entry.key, %{route | resume_publications: local}),
          else: reject(state, entry.key, error("amqp:not-found", "target expired"))

      {{:known, {:ok, retained}}, route} ->
        route = %{route | transfers: Map.new(retained), replay: Enum.map(retained, &elem(&1, 0))}

        if route.previous_expiry > wall_now(),
          do: accept(state, entry.key, route),
          else: reject(state, entry.key, error("amqp:not-found", "terminus expired"))

      {{:known, {:error, :expired}}, _} ->
        reject(state, entry.key, error("amqp:not-found", "terminus expired"))

      _ ->
        fence(state, entry.queue)
    end
  end

  # Path 4.
  defp answered(state, %{kind: :register} = entry, outcome) do
    {route, state} = take_route(state, entry)

    case {outcome, route} do
      {{:known, {:ok, generation}}, %{phase: :registering} = route} ->
        accept(state, entry.key, %{route | consumer: entry.data.consumer, generation: generation})

      {{:known, {:ok, generation}}, _removed_or_replaced} ->
        # Invariant: a lease registered for a route that no longer exists is
        # released at once, so no lease is orphaned.
        cleanup(state, entry.queue, entry.data.consumer, generation)

      _ ->
        cond do
          not registration_absent?(outcome) ->
            fence(state, entry.queue)

          outcome == :not_executed ->
            state |> release_name(entry) |> fence(entry.queue)

          is_nil(route) ->
            release_name(state, entry)

          true ->
            state |> release_name(entry) |> decide(entry.key, :deny)
        end
    end
  end

  defp answered(state, %{kind: :disconnect} = entry, {:known, :ok}),
    do: release_name(state, entry)

  defp answered(state, %{kind: :disconnect} = entry, {:known, {:error, :stale_consumer}}) do
    if Terminus.decode(entry.data.consumer), do: fence(state, entry.queue), else: state
  end

  # The queue may still hold this lease and its claims.
  defp answered(state, %{kind: :disconnect} = entry, _outcome), do: fence(state, entry.queue)

  # Path 6. A lost peer outcome fences: claims return and the message is
  # redelivered (at-least-once).
  defp answered(state, %{kind: :settle} = entry, outcome) do
    {route, state} = take_route(state, entry)

    case {outcome, route} do
      {{:known, _}, nil} ->
        state

      {{:known, :ok}, _route} ->
        if match?({:ok, _}, entry.data.result),
          do: continue_consumer(state, entry),
          else: detach(state, entry.key, "delivery interrupted")

      {{:known, {:error, _}}, _route} ->
        detach(state, entry.key, "settlement resource limit")

      {_not_executed_or_uncertain, _route} ->
        fence(state, entry.queue)
    end
  end

  # Path 10.
  defp answered(state, %{kind: :claim} = entry, outcome) do
    {route, state} = take_route(state, entry)
    capacity = entry.data.capacity

    case {outcome, route} do
      {{:known, _}, nil} ->
        # The route's cleanup disconnect was issued after this claim and
        # returns anything it claimed.
        state

      {{:known, {:ok, [{delivery, message, metadata}]}}, route} ->
        if entry.data[:grouped], do: Telemetry.stage(:claim_in_group, entry.started)

        case Forwarding.prepare(message.encoded_content, metadata, capacity.max_message_bytes) do
          {:ok, bytes} ->
            pending = pending_delivery(entry.key, delivery.id, bytes, message.index.expires_at)
            last_consumer = Map.put(state.last_consumer, entry.queue, route.generation)

            overlap = if entry.data[:eligible], do: :eligible

            %{state | last_consumer: last_consumer}
            |> put_route(entry.key, %{route | pending_delivery: pending, overlap: overlap})
            |> continue_consumer(entry)

          {:error, _} ->
            unfit(state, entry.key, route, delivery.id)
        end

      {{:known, :deferred}, _route} ->
        Telemetry.stage(:claim_deferred, entry.started)
        # The retirement already committed or the backlog was too small.
        # A settlement reply may have scheduled a wave while queue_ref was busy.
        schedule(state)

      {{:known, {:ok, []}}, _route} ->
        state |> drain_exhausted(entry.key, capacity) |> elem(0)

      {{:known, {:error, _}}, _route} ->
        detach(state, entry.key, "queue lease is unavailable")

      {_not_executed_or_uncertain, _route} ->
        # The claim may have executed; fencing releases it.
        fence(state, entry.queue)
    end
  end

  # Path 11.
  defp answered(state, %{kind: :unfit} = entry, outcome) do
    {route, state} = take_route(state, entry)

    cond do
      outcome in [:not_executed, :uncertain] -> fence(state, entry.queue)
      route -> detach(state, entry.key, "message cannot fit this link")
      true -> state
    end
  end

  # Paths 7–9.
  defp answered(state, %{kind: :status} = entry, outcome) do
    {waiters, status_waiters} = Map.pop(state.status_waiters, entry.queue, MapSet.new())
    state = %{state | status_waiters: status_waiters}

    case outcome do
      {:known, status} when is_map(status) ->
        cursor = Map.get(state.last_consumer, entry.queue, 0)
        keys = Enum.sort_by(waiters, &priority(&1, cursor))
        Telemetry.stage(:queue_status, entry.started, length(keys))

        pump_status(state, entry.queue, %{
          token: make_ref(),
          keys: keys,
          status: status,
          again: nil
        })

      _ ->
        fence(state, entry.queue)
    end
  end

  # Path 5. A gone Link or Connection means the publisher saw no disposition:
  # the documented unknown-outcome case.
  defp answered(state, %{kind: :enqueue} = entry, outcome) do
    case take_route(state, entry) do
      {nil, state} ->
        state

      {_route, state} ->
        settle_publication(
          state,
          entry.key,
          entry.data.delivery,
          publication(outcome, state.config.profile)
        )
    end
  end

  # Path 3.
  defp answered(state, %{kind: :watch_ack, started: started}, {:known, :ok}) do
    Telemetry.stage(:pump_ack, started)
    schedule(state)
  end

  defp answered(state, %{kind: :watch_ack} = entry, _outcome), do: fence(state, entry.queue)

  # Path 13: renew the watch, recover durable leases, then admit new routes.
  defp answered(state, %{kind: :restore_watch} = entry, {:known, :ok}) do
    case queue_request(state, entry.queue, :restore_ack, {:watch_ack, self()}, nil, %{}) do
      {:ok, state} -> state
      {:error, :full, state} -> start_probe(state, entry.queue, @probe_delay)
    end
  end

  defp answered(state, %{kind: :restore_ack} = entry, {:known, :ok}) do
    if fenced?(state, entry.queue) do
      owner = anchor()

      if state.config.profile == :local_durable do
        case queue_request(state, entry.queue, :inventory, {:recover_termini, owner}, nil, %{
               owner: owner
             }) do
          {:ok, state} ->
            state

          {:error, :full, state} ->
            Process.exit(owner, :kill)
            start_probe(state, entry.queue, @probe_delay)
        end
      else
        schedule(bind_queue(state, entry.queue, owner, []))
      end
    else
      state
    end
  end

  defp answered(state, %{kind: :inventory} = entry, {:known, {:ok, links}}),
    do: schedule(bind_queue(state, entry.queue, entry.data.owner, links))

  defp answered(state, %{kind: kind} = entry, _outcome)
       when kind in [:restore_watch, :restore_ack, :inventory] do
    if kind == :inventory, do: Process.exit(entry.data.owner, :kill)
    start_probe(state, entry.queue, @probe_delay)
  end

  # A claimed message can proceed immediately after a fresh capacity check.
  # After settlement, compete in the next wave with the other receivers.
  defp continue_consumer(state, entry) do
    # Only a retirement frees space. Never renew a publisher's own
    # deferral deadline on Released / Modified.
    state =
      case entry do
        %{kind: :claim} ->
          PublicationCredit.progress(state, entry.queue, :claim, now())

        %{data: %{result: {:ok, %outcome{}}}}
        when outcome in [Outcome.Accepted, Outcome.Rejected] ->
          PublicationCredit.progress(state, entry.queue, :retire, now())

        _ ->
          state
      end

    state =
      if entry.kind == :claim,
        do: elem(continue_route(state, entry.key, nil), 0),
        else: state

    schedule(state)
  end

  # Order the compact snapshots. Loading each entire route during sorting
  # would also copy partial messages. Validate its token and ticket only
  # when its bounded slice runs, before consulting current capacity.
  defp priority({_, _, _, {:consumer, generation}}, cursor),
    do: {0, generation <= cursor, generation}

  defp priority({_, _, _, {:publisher, order}}, _), do: {1, false, order}

  # A shared status reply may wake more Links than the pump budget. Keep one
  # batch per queue in private state. A new request during a batch gets a
  # fresh wave once the existing waiters have had their turns.
  defp pump_status(state, queue, batch) do
    started = System.monotonic_time()
    {keys, remaining} = Enum.split(batch.keys, state.config.max_pump_actions)

    state =
      Enum.reduce(keys, state, fn ticket, state ->
        pump_ticket(state, queue, ticket, batch.status)
      end)

    Telemetry.stage(:pump_status, started, length(keys))

    if remaining == [] do
      state = %{state | status_batches: Map.delete(state.status_batches, queue)}

      if batch.again && not fenced?(state, queue),
        do: elem(add_waiters(state, queue, batch.again), 0),
        else: state
    else
      send(self(), {:pump_status, queue, batch.token})
      %{state | status_batches: Map.put(state.status_batches, queue, %{batch | keys: remaining})}
    end
  end

  # A ticket already waiting on queue pressure often loses many consecutive
  # rounds under fan-in. Consult the current compact index first. We can skip
  # a second full route copy only for an unchanged ticket still deferred.
  # Every possible grant goes through the normal live route and budget checks.
  defp pump_ticket(state, queue, {key, _, _, {:publisher, _}} = ticket, status) do
    case :ets.lookup_element(state.routes, key, 3, nil) do
      {^queue, {true, due}, ^ticket} when is_integer(due) ->
        route = %{queue: queue, credit_due: due}

        cond do
          closing?(state, elem(key, 0)) or full?(state, status) -> state
          PublicationCredit.decide(state, route, status, now()) == :defer -> retry_pump(state)
          true -> run_ticket(state, queue, ticket, status)
        end

      _ ->
        run_ticket(state, queue, ticket, status)
    end
  end

  defp pump_ticket(state, queue, ticket, status), do: run_ticket(state, queue, ticket, status)

  defp run_ticket(state, queue, {key, token, order, _}, status) do
    case route(state, key) do
      %{queue: ^queue, token: ^token, credit_order: ^order} = route ->
        elem(continue_route(state, key, status, route), 0)

      _ ->
        state
    end
  end

  defp pump(state) do
    started = System.monotonic_time()
    keys = state.pump_remaining || direct_keys(state)
    {batch, remaining} = Enum.split(keys, state.config.max_pump_actions)

    state =
      Enum.reduce(batch, %{state | pump_remaining: remaining}, fn key, state ->
        {state, _action?} = pump_route(state, key)
        state
      end)

    state = if remaining == [], do: submit_wave_waiters(state), else: state
    Telemetry.stage(:pump, started, length(batch))

    if remaining != [] do
      send(self(), :pump)
      state
    else
      if state.pump_again do
        schedule(%{state | pump_scheduled: false, pump_again: false})
      else
        %{state | pump_scheduled: false}
      end
    end
  end

  defp pump_route(state, key), do: continue_route(state, key, nil)

  # `status` is the queue status this route waited for, or nil inside a wave.
  defp continue_route(state, key, status),
    do: continue_route(state, key, status, route(state, key))

  defp continue_route(state, key, status, candidate) do
    candidate = unless closing?(state, elem(key, 0)), do: candidate

    case candidate do
      %{
        phase: :active,
        busy: nil,
        queue_ref: nil,
        role: :receiver,
        credit: false,
        receiving: false
      } =
          route
      when map_size(route.publishing) == 0 and is_nil(route.previous_expiry) ->
        pump_publisher(state, key, route, status)

      %{phase: :active, busy: nil, queue_ref: nil, role: :sender} = route
      when route.settling == 0 or not is_nil(route.overlap) ->
        case sender_capacity(state, key, status, route) do
          :collect ->
            collect_waiter(state, route)

          # One optional claim behind an accepted settlement. Check fresh
          # credit here and again before sending the committed delivery.
          {:ok, %{messages: 1, bytes: bytes} = capacity}
          when route.settling == 1 and bytes > 0 and not is_map_key(capacity, :drain_token) ->
            message = {:claim_in_group, route.consumer, route.generation, route.overlap}
            state = put_route(state, key, %{route | overlap: nil})
            request_claim(state, key, route, capacity, message, false)

          {:ok, _} when route.settling > 0 ->
            {state, false}

          {:ok, %{messages: messages, bytes: bytes} = capacity} when messages > 0 and bytes > 0 ->
            pump_sender(state, key, route, capacity, status)

          {:ok, %{drain_token: _} = capacity} ->
            case status do
              nil ->
                need_status(state, route)

              %{ready: 0} when is_nil(route.pending_delivery) and route.replay == [] ->
                drain_exhausted(state, key, capacity)

              _ ->
                {state, false}
            end

          {:ok, _} ->
            {state, false}

          :busy ->
            {busy(state, elem(key, 0)), false}

          :closed ->
            {close_connection(state, elem(key, 0), :owner_not_responding), false}
        end

      _ ->
        {state, false}
    end
  end

  # An idle ordinary consumer needs queue status before it can claim. Once
  # one consumer has credit, its peers can join that queue's wave without
  # polling each Connection twice. Recollect outstanding tickets so an
  # intervening reply during a split wave cannot skip a consumer's turn.
  # Never infer demand from a batch whose first slice has already run.
  # Dispatch still checks actual capacity, including the latest drain token.
  defp sender_capacity(
         state,
         key,
         nil,
         %{
           queue: queue,
           settling: 0,
           overlap: nil,
           recovery: nil,
           pending_delivery: nil,
           replay: []
         } = route
       )
       when not is_map_key(state.status_batches, queue) and
              (is_map_key(state.wave_waiters, queue) or is_map_key(state.status_waiters, queue)) do
    cond do
      MapSet.member?(state.pump_busy, elem(key, 0)) -> :busy
      is_map_key(state.wave_waiters, queue) -> :collect
      MapSet.member?(state.status_waiters[queue], waiter(route)) -> :collect
      true -> capacity(state, key)
    end
  end

  defp sender_capacity(state, key, _status, _route), do: capacity(state, key)

  defp full?(state, status) do
    status.free_messages < 1 or status.free_bytes < state.config.publication_budgets.message_bytes
  end

  # Full queues can still accept agreed outcomes. Resumed bodies undergo
  # normal admission. Both paths share Session and Connection reservations.
  defp pump_publisher(state, key, route, status) do
    cond do
      not route.credit_blocked and PublicationCredit.capacity(state, key) == 0 ->
        {state, false}

      map_size(route.resume_publications) > 0 ->
        offer(state, key, route, :resume, status, nil)

      is_nil(status) ->
        # A direct recovery completed while its slice was queued. The
        # ordinary ticket is collected when this wave finishes.
        {state, false}

      full?(state, status) ->
        {block_publisher(state, key, route), false}

      true ->
        now = now()

        case PublicationCredit.decide(state, route, status, now) do
          :defer ->
            route =
              if route.credit_due,
                do: route,
                else: %{
                  route
                  | credit_due: now + @publisher_grace,
                    credit_started: System.monotonic_time()
                }

            {state |> block_publisher(key, route) |> retry_pump(), false}

          decision ->
            offer(state, key, route, decision, status, now)
        end
    end
  end

  defp block_publisher(state, key, %{credit_blocked: true} = route),
    do: put_route(state, key, route)

  defp block_publisher(state, key, route) do
    # A later ticket on another queue may already have yielded to this one.
    state = put_route(state, key, %{route | credit_blocked: true})
    if Map.has_key?(state.publisher_waiters, elem(key, 0)), do: schedule(state), else: state
  end

  defp offer(state, key, route, decision, status, now) do
    # Include a previously blocked ticket before testing the shared
    # allowance. Another queue may still own the last free slot.
    route = %{route | credit_blocked: false}
    state = put_route(state, key, route)
    capacity = PublicationCredit.allowance(state, key, route.credit_order)
    maximum = state.config.publication_budgets.message_bytes

    limit =
      if match?(%{durable: true}, route.recovery),
        do: min(capacity, state.config.max_pending_publications_per_link),
        else: min(capacity, 1)

    case decision do
      _ when limit == 0 ->
        {state, false}

      :resume ->
        slots = min(limit, map_size(route.resume_publications))
        grant(state, key, route, maximum, :publisher_wait, slots)

      :grant ->
        ceiling = min(limit, min(status.free_messages, div(status.free_bytes, maximum)))
        slots = PublicationCredit.window(state, route, status, ceiling, now)
        grant(state, key, route, maximum, :publisher_wait, slots)

      {:probe, next} ->
        next_grant = Map.put(state.next_grant, route.queue, next)
        grant(%{state | next_grant: next_grant}, key, route, maximum, :publisher_probe, 1)
    end
  end

  defp grant(state, key, route, maximum, stage, slots) do
    if route.credit_started, do: Telemetry.stage(stage, route.credit_started)

    state =
      put_route(state, key, %{
        route
        | credit_started: nil,
          credit_due: nil,
          publication_credit: slots
      })

    {issue(state, key, :demand, {:demand, elem(key, 2), slots, slots * maximum}), true}
  end

  defp pending_delivery(_key, delivery, bytes, nil), do: {delivery, bytes, nil, nil}

  defp pending_delivery(key, delivery, bytes, deadline) do
    delay = (deadline - System.system_time(:millisecond)) |> max(0) |> min(60_000)
    timer = :erlang.start_timer(delay, self(), {:pending_expiry, key})
    {delivery, bytes, deadline, timer}
  end

  defp pump_sender(
         state,
         key,
         %{pending_delivery: {delivery, bytes, deadline, timer}} = route,
         capacity,
         _status
       ) do
    cond do
      byte_size(bytes) > capacity.max_message_bytes ->
        {detach(state, key, "delivery exceeds negotiated link capacity"), true}

      byte_size(bytes) <= capacity.bytes ->
        if timer, do: Process.cancel_timer(timer)

        {opts, route} =
          if route.recovery do
            tag = Value.binary(Terminus.tag(route.consumer, delivery))
            transfers = Map.put(route.transfers, delivery, deadline)
            {[delivery_tag: tag], %{route | transfers: transfers}}
          else
            {[], route}
          end

        state = put_route(state, key, %{route | pending_delivery: nil})

        command =
          if deadline do
            opts = if delivery in route.replay, do: Keyword.put(opts, :resuming, true), else: opts
            {:send_until, elem(key, 2), bytes, deadline, opts}
          else
            {:send, elem(key, 2), bytes, opts}
          end

        {issue(state, key, {:send, delivery}, command), true}

      true ->
        {state, false}
    end
  end

  # Read one retained claim at a time, only after new credit. A replay
  # consumes neither a new queue attempt nor another in-flight slot.
  defp pump_sender(state, key, %{replay: [ref | _]} = route, capacity, _status) do
    deadline = route.transfers[ref]

    if is_integer(deadline) and deadline <= wall_now() do
      tag = Value.binary(Terminus.tag(route.consumer, ref))
      {issue(state, key, {:send, ref}, {:abort_resume, elem(key, 2), tag}), true}
    else
      message = {:read_claim, route.consumer, route.generation, ref}

      case queue_request(state, route.queue, :claim, message, key, %{capacity: capacity}) do
        {:ok, state} -> {state, true}
        {:error, :full, state} -> {state, false}
      end
    end
  end

  defp pump_sender(state, _key, %{transfers: transfers}, _capacity, _status)
       when map_size(transfers) >= @max_retained_claims,
       do: {state, false}

  # Collect competing consumers over the whole wave. A status request per
  # partial batch would let the same early batch win every sparse arrival.
  defp pump_sender(state, _key, route, _capacity, nil), do: collect_waiter(state, route)

  # An empty claim racing a later enqueue could steal the next turn. Queue
  # notifications wake the pump when a message becomes available.
  defp pump_sender(state, key, _route, capacity, %{ready: 0}),
    do: drain_exhausted(state, key, capacity)

  defp pump_sender(state, key, route, capacity, status) do
    message = {:claim, route.consumer, route.generation, 1, status.charge_limit}

    eligible =
      is_nil(route.recovery) and status.adaptive and
        status.ready > status.consumers and not Map.has_key?(capacity, :drain_token)

    request_claim(state, key, route, capacity, message, eligible)
  end

  defp request_claim(state, key, route, capacity, message, eligible) do
    data = %{capacity: capacity, grouped: elem(message, 0) == :claim_in_group, eligible: eligible}

    case queue_request(state, route.queue, :claim, message, key, data) do
      {:ok, state} ->
        {PublicationCredit.progress(state, route.queue, :request, now()), true}

      {:error, :full, state} ->
        {state, false}
    end
  end

  defp waiter(%{role: :sender} = route),
    do: {route.key, route.token, nil, {:consumer, route.generation}}

  defp waiter(route),
    do:
      {route.key, route.token, route.credit_order,
       {:publisher, PublicationCredit.priority(route)}}

  defp collect_waiter(state, %{queue: queue} = route) do
    key = waiter(route)
    keys = MapSet.put(Map.get(state.wave_waiters, queue, MapSet.new()), key)
    {put_in(state.wave_waiters[queue], keys), true}
  end

  defp submit_wave_waiters(state) do
    # Snapshot all eligible tickets at the same boundary. A reply finishing
    # between two pump slices must never promote just the later slice.
    waiting =
      Enum.reduce(publisher_waiters(state), state.wave_waiters, fn
        {queue, blocked, {key, _, _, _} = ticket}, acc ->
          if not closing?(state, elem(key, 0)) and
               (blocked or PublicationCredit.capacity(state, key) > 0) do
            Map.put(acc, queue, MapSet.put(Map.get(acc, queue, MapSet.new()), ticket))
          else
            acc
          end
      end)

    Enum.reduce(waiting, %{state | wave_waiters: %{}}, fn {queue, keys}, state ->
      if fenced?(state, queue), do: state, else: elem(add_waiters(state, queue, keys), 0)
    end)
  end

  # One status request per queue serves every route waiting on it.
  defp need_status(state, route),
    do: add_waiters(state, route.queue, MapSet.new([waiter(route)]))

  # Only this queue needs a follow-up. Scheduling every other queue here
  # could make two split batches wake each other indefinitely. Keep the
  # affected snapshots and check their identities again at dispatch.
  defp add_waiters(state, queue, keys) when is_map_key(state.status_batches, queue) do
    again = state.status_batches[queue].again
    keys = if again, do: MapSet.union(again, keys), else: keys
    {put_in(state.status_batches[queue].again, keys), false}
  end

  defp add_waiters(state, queue, keys) do
    case Map.fetch(state.status_waiters, queue) do
      {:ok, waiters} ->
        {%{
           state
           | status_waiters: Map.put(state.status_waiters, queue, MapSet.union(waiters, keys))
         }, true}

      :error ->
        case queue_request(state, queue, :status, :pump_status, nil, %{}) do
          {:ok, state} ->
            {%{state | status_waiters: Map.put(state.status_waiters, queue, keys)}, true}

          {:error, :full, state} ->
            {state, false}
        end
    end
  end

  defp unfit(state, key, route, delivery) do
    message =
      {:settle, route.consumer, route.generation, delivery, %CoreOutcome.MakeAvailable{}}

    case queue_request(state, route.queue, :unfit, message, key, %{}) do
      {:ok, state} -> state
      {:error, :full, state} -> fence(state, route.queue)
    end
  end

  defp drain_exhausted(state, key, %{drain_token: token}),
    do: {issue(state, key, :drain, {:drain_exhausted, elem(key, 2), token}), true}

  defp drain_exhausted(state, _key, _capacity), do: {state, false}

  defp issue(state, key, kind, command) do
    route = fetch_route!(state, key)
    reference = make_ref()

    operation = %{
      key: key,
      token: route.token,
      kind: kind,
      delivery: nil,
      started: System.monotonic_time()
    }

    operation =
      case kind do
        {:send, delivery} ->
          %{operation | kind: :send, delivery: delivery}

        {:publication_settle, tag} ->
          Map.merge(operation, %{kind: :publication_settle, tag: tag})

        {:settle, error} ->
          Map.merge(operation, %{kind: :settle, rejection_error: error})

        _ ->
          operation
      end

    case send_command(state, elem(key, 0), reference, {:session, elem(key, 1), command}) do
      :ok ->
        state = %{state | operations: Map.put(state.operations, reference, operation)}

        cond do
          operation.kind == :publication_settle ->
            state

          operation.kind == :send and route.recovery != nil ->
            # The next capacity call is ordered after this command. Its own
            # limits account for fragmented writes, credit and session windows.
            replay = List.delete(route.replay, operation.delivery)
            state |> put_route(key, %{route | replay: replay}) |> schedule()

          true ->
            put_route(state, key, %{route | busy: reference})
        end

      _ ->
        close_connection(state, elem(key, 0), :command_limit)
    end
  end

  defp issue_untracked(state, connection, sid, command) do
    case send_command(state, connection, make_ref(), {:session, sid, command}) do
      :ok -> state
      _ -> close_connection(state, connection, :command_limit)
    end
  end

  defp send_command(state, connection, reference, command) do
    case Map.get(state.connections, connection) do
      %{handle: handle} -> Connection.command(handle, reference, command)
      nil -> {:error, :closed}
    end
  end

  # One control request occupies queue_ref. Concurrent outcomes are
  # bounded separately by claims or charged publication credit.
  defp queue_request(state, queue, kind, message, key, data) do
    if QueueRequests.full?(state.requests) do
      {:error, :full, %{state | deferred: true}}
    else
      route = if key, do: route(state, key)
      started = System.monotonic_time()
      {request, token} = Queue.send_request(queue, Map.fetch!(state.exchanges, queue), message)

      fields = %{
        started: started,
        token: token,
        kind: kind,
        key: key,
        route_token: route && route.token,
        data: data
      }

      {:ok, entry, requests} =
        QueueRequests.add(state.requests, queue, fields, now() + @request_deadline)

      reqids = :gen_server.reqids_add(request, {queue, entry.id}, state.reqids)
      state = %{state | requests: requests, reqids: reqids}

      state =
        if route != nil and
             kind not in [:settle, :publish, :publication_retire, :publication_discard],
           do: put_route(state, key, %{route | queue_ref: entry.id}),
           else: state

      {:ok, arm_requests(state, queue)}
    end
  end

  defp queue_response(state, queue, id, response) do
    case QueueRequests.resolve(state.requests, queue, id) do
      {:pending, entry, requests} ->
        state = arm_requests(%{state | requests: requests}, queue)

        case entry.kind do
          kind when kind in [:claim, :settle, :enqueue, :publication_retire] ->
            Telemetry.stage(kind, entry.started)

          :publish ->
            Telemetry.stage(:enqueue, entry.started)

          :publication ->
            Telemetry.stage(:publication_checkpoint, entry.started)

          :activate_target ->
            Telemetry.stage(:publication_activate, entry.started)

          :resume when elem(elem(entry.key, 2), 1) == :receiver ->
            Telemetry.stage(:publication_resume, entry.started)

          _ ->
            :ok
        end

        outcome = Queue.response(Map.fetch!(state.exchanges, queue), entry.token, response)
        state |> answered(entry, outcome) |> resume_deferred()

      {:waiting, entry, requests} ->
        # Already classified at its deadline or fence; free its exchange slot.
        :ets.delete(Map.fetch!(state.exchanges, queue), entry.token)
        resume_deferred(%{state | requests: requests})

      {:unknown, _requests} ->
        state
    end
  end

  defp resume_deferred(%{deferred: true} = state) do
    if QueueRequests.full?(state.requests), do: state, else: schedule(%{state | deferred: false})
  end

  defp resume_deferred(state), do: state

  # One timer per queue, for its head deadline only.
  defp arm_requests(state, queue) do
    deadline = QueueRequests.next_deadline(state.requests, queue)

    case Map.get(state.request_timers, queue) do
      {_token, _timer, ^deadline} ->
        state

      current ->
        if current, do: Process.cancel_timer(elem(current, 1))
        timers = Map.delete(state.request_timers, queue)

        if deadline do
          token = make_ref()
          timer = Process.send_after(self(), {:queue_deadline, queue, token}, deadline, abs: true)
          %{state | request_timers: Map.put(timers, queue, {token, timer, deadline})}
        else
          %{state | request_timers: timers}
        end
    end
  end

  # The route that issued `entry`, with its request slot cleared, or nil when
  # that route was removed or replaced meanwhile.
  defp take_route(state, %{kind: :settle} = entry) do
    case route(state, entry.key) do
      %{token: token, settling: count} = route when token == entry.route_token and count > 0 ->
        route = %{route | settling: count - 1, overlap: nil}
        state = put_route(state, entry.key, route)
        {route(state, entry.key), state}

      _ ->
        {nil, state}
    end
  end

  defp take_route(state, entry) do
    case route(state, entry.key) do
      %{token: token, queue_ref: id} = route when token == entry.route_token and id == entry.id ->
        route = %{route | queue_ref: nil}
        state = put_route(state, entry.key, route)
        {route(state, entry.key), state}

      _ ->
        {nil, state}
    end
  end

  defp detach(state, key, %ProtocolError{} = error) do
    state =
      issue_untracked(
        state,
        elem(key, 0),
        elem(key, 1),
        {:detach, elem(key, 2), error}
      )

    remove_route(state, key)
  end

  defp detach(state, key, description),
    do: detach(state, key, error("amqp:resource-limit-exceeded", description))

  defp close_connection(state, connection, reason) do
    case Map.get(state.connections, connection) do
      %{closing: nil} = record ->
        Connection.close(connection, reason)
        token = make_ref()

        timer =
          Process.send_after(self(), {:force_close, connection, token}, state.config.send_timeout)

        record = %{record | closing: {timer, token}}
        %{state | connections: Map.put(state.connections, connection, record)}

      _ ->
        state
    end
  end

  defp remove_connection(state, connection) do
    case Map.pop(state.connections, connection) do
      {nil, _} ->
        state

      {record, connections} ->
        if record.closing, do: Process.cancel_timer(elem(record.closing, 0))
        Process.demonitor(record.monitor, [:flush])

        state = %{
          state
          | connections: connections,
            authenticating: MapSet.delete(state.authenticating, connection)
        }

        predicate = fn {conn, _, _} -> conn == connection end
        state |> park_routes(predicate) |> release_names(predicate) |> schedule()
    end
  end

  # Queue routes can retire before an asynchronous Detach reaches its owner.
  # The separate bounded reservations survive until the endpoint confirms it.
  defp release_names(state, predicate),
    do: %{state | link_names: MapSet.reject(state.link_names, predicate)}

  defp remove_routes(state, predicate) do
    Enum.reduce(route_keys(state), state, fn key, state ->
      if predicate.(key), do: remove_route(state, key), else: state
    end)
  end

  defp remove_route(state, key) do
    case :ets.take(state.routes, key) do
      [] ->
        state

      [{^key, route, _}] ->
        if match?({:retry_credit, _}, route.busy), do: Process.cancel_timer(elem(route.busy, 1))

        case route.pending_delivery do
          {_, _, _, timer} when is_reference(timer) -> Process.cancel_timer(timer)
          _ -> :ok
        end

        jobs =
          Enum.reduce(state.jobs, %{}, fn {ref, job}, jobs ->
            if job.key == key do
              Process.cancel_timer(job.timer)
              Process.demonitor(ref, [:flush])
              Process.exit(job.pid, :kill)
              jobs
            else
              Map.put(jobs, ref, job)
            end
          end)

        operations = Map.reject(state.operations, fn {_, op} -> op.key == key end)
        state = PublicationCredit.track(state, key, route.queue, route, nil)
        state = %{state | operations: operations, jobs: jobs}

        # A route still registering has no consumer yet; its late reply is
        # released by the register clause of answered/3.
        if route.consumer,
          do: cleanup(state, route.queue, route.consumer, route.generation),
          else: state
    end
  end

  # Fencing isolates one queue whose state may have diverged from this
  # coordinator. Killing its lease anchor makes Queue return every claim held
  # by this coordinator except those on durable Sources. Only that queue's Links are
  # detached. Messages stay in the queue process. Pending requests to it are
  # taken back (never executed) or covered by the killed anchor; abandoned
  # enqueues are answered before any Detach below.
  defp fence(state, queue) do
    case Map.pop(state.anchors, queue) do
      {nil, _} ->
        state

      {anchor, anchors} ->
        Process.exit(anchor, :kill)

        state = %{
          state
          | anchors: anchors,
            parked: drop_parked(state.parked, queue),
            queue_fences: state.queue_fences + 1,
            wave_waiters: Map.delete(state.wave_waiters, queue),
            last_consumer: Map.delete(state.last_consumer, queue),
            consumer_progress: Map.delete(state.consumer_progress, queue),
            retire_progress: Map.delete(state.retire_progress, queue),
            next_grant: Map.delete(state.next_grant, queue),
            status_waiters: Map.delete(state.status_waiters, queue),
            status_batches: Map.delete(state.status_batches, queue)
        }

        {abandoned, requests} = QueueRequests.abandon_all(state.requests, queue)
        state = arm_requests(%{state | requests: requests}, queue)
        table = Map.fetch!(state.exchanges, queue)

        state =
          Enum.reduce(abandoned, state, fn entry, state ->
            outcome = Queue.classify(table, entry.token)
            record_recall(entry, outcome, :publication_abandoned)
            abandoned(state, entry, outcome)
          end)

        state =
          state.routes
          |> :ets.select([
            {{:"$1", %{queue: queue, phase: :"$2"}, :_}, [{:"=/=", :"$2", :authorizing}],
             [{{:"$1", :"$2"}}]}
          ])
          |> Enum.reduce(state, fn
            {key, :registering}, state -> reject(state, key, unavailable())
            {key, _}, state -> detach(state, key, unavailable())
          end)

        state |> start_probe(queue, @probe_delay) |> schedule()
    end
  end

  defp abandoned(state, %{kind: kind} = entry, outcome) when kind in [:enqueue, :publish],
    do: answered(state, entry, outcome)

  defp abandoned(state, %{kind: :register} = entry, outcome) do
    if registration_absent?(outcome), do: release_name(state, entry), else: state
  end

  defp abandoned(state, %{kind: :disconnect} = entry, {:known, :ok}),
    do: release_name(state, entry)

  # The killed anchor handles outstanding lease requests.
  defp abandoned(state, _entry, _outcome), do: state

  defp start_probe(state, queue, delay \\ 0) do
    Process.send_after(self(), {:probe_queue, queue}, delay)
    state
  end

  defp probe(queue) do
    exit(if is_map(Queue.status(queue)), do: :available, else: :unavailable)
  end

  defp restore(state, queue, :available) do
    if fenced?(state, queue) do
      case queue_request(state, queue, :restore_watch, {:watch, self()}, nil, %{}) do
        {:ok, state} -> state
        {:error, :full, state} -> start_probe(state, queue, @probe_delay)
      end
    else
      state
    end
  end

  defp restore(state, queue, _reason), do: start_probe(state, queue, @probe_delay)

  defp anchor do
    coordinator = self()

    spawn(fn ->
      reference = Process.monitor(coordinator)

      receive do
        {:DOWN, ^reference, :process, _, _} -> :ok
      end
    end)
  end

  defp fenced?(state, queue), do: not Map.has_key?(state.anchors, queue)
  defp unavailable, do: error("amqp:internal-error", "queue is unavailable")

  # Stamp eligibility at the lifecycle transition, before a partial pump
  # can visit a freshly replenished Link ahead of a previous waiter.
  defp ticket(
         %{
           phase: :active,
           role: :receiver,
           busy: nil,
           queue_ref: nil,
           previous_expiry: nil,
           credit: false,
           receiving: false,
           credit_order: nil
         } = route
       )
       when map_size(route.publishing) == 0 do
    %{
      route
      | credit_order: System.unique_integer([:monotonic]),
        waiting_since: System.monotonic_time()
    }
  end

  defp ticket(route), do: route

  # A private row per Link. Loading and saving the Manager shell for one
  # event must not copy every other Link's recovery state and payloads.
  # Only the Manager owns the table and all transitions run in its mailbox.
  defp count_routes(state, fields, guards),
    do: :ets.select_count(state.routes, [{{:_, fields, :_}, guards, [true]}])

  defp route_keys(state), do: :ets.select(state.routes, [{{:"$1", :_, :_}, [], [:"$1"]}])

  # Ordinary publishers need queue status before they can do any work.
  # Index only a compact ticket beside the route, never its payload. A
  # consumer or a resumable outcome can run without waiting for status.
  defp index(%{phase: :active, busy: nil, queue_ref: nil, role: :sender} = route)
       when route.settling == 0 or not is_nil(route.overlap),
       do: :direct

  defp index(
         %{
           phase: :active,
           busy: nil,
           queue_ref: nil,
           role: :receiver,
           credit: false,
           receiving: false,
           previous_expiry: nil
         } = route
       )
       when map_size(route.publishing) == 0 do
    if map_size(route.resume_publications) > 0,
      do: :direct,
      else: {route.queue, {route.credit_blocked, route.credit_due}, waiter(route)}
  end

  defp index(_), do: :inactive

  defp direct_keys(state), do: :ets.select(state.routes, [{{:"$1", :_, :direct}, [], [:"$1"]}])

  defp publisher_waiters(state) do
    :ets.select(state.routes, [
      {{:_, :_, {:"$1", {:"$2", :_}, :"$3"}}, [], [{{:"$1", :"$2", :"$3"}}]}
    ])
  end

  defp route(state, key), do: :ets.lookup_element(state.routes, key, 2, nil)
  defp fetch_route!(state, key), do: :ets.lookup_element(state.routes, key, 2)

  defp put_route(state, key, route) do
    route = ticket(route)
    old = route(state, key)

    if old === route do
      state
    else
      state = PublicationCredit.track(state, key, route.queue, old, route)
      true = :ets.insert(state.routes, {key, route, index(route)})
      state
    end
  end

  defp route_matches?(state, key, token), do: match?(%{token: ^token}, route(state, key))

  defp closing?(state, connection),
    do: not match?(%{closing: nil}, Map.get(state.connections, connection))

  # Snapshot just before the first slice. All earlier wakeups are already
  # visible. Only changes between slices need a second pass.
  defp schedule(%{pump_scheduled: true, pump_remaining: nil} = state), do: state
  defp schedule(%{pump_scheduled: true} = state), do: %{state | pump_again: true}

  defp schedule(state) do
    send(self(), :pump)

    %{
      state
      | pump_scheduled: true,
        pump_remaining: nil,
        pump_again: false,
        pump_busy: MapSet.new()
    }
  end

  # GenServer.call uses a process alias, so a reply after timeout is dropped.
  defp capacity(state, {connection, sid, identity}) do
    if MapSet.member?(state.pump_busy, connection) do
      :busy
    else
      started = System.monotonic_time()

      try do
        {:ok, Connection.capacity(connection, sid, identity, @capacity_timeout)}
      after
        Telemetry.stage(:capacity_rpc, started)
      end
    end
  catch
    :exit, {:timeout, _} -> :busy
    :exit, _ -> :closed
  end

  defp busy(state, connection) do
    retry_pump(%{state | pump_busy: MapSet.put(state.pump_busy, connection)})
  end

  defp retry_pump(state) do
    if state.retry_timer do
      state
    else
      token = make_ref()
      Process.send_after(self(), {:pump_retry, token}, @capacity_retry)
      %{state | retry_timer: token}
    end
  end

  defp authorization_task(supervisor, callback) do
    {:ok, Task.Supervisor.async_nolink(supervisor, callback)}
  rescue
    _ -> :unavailable
  catch
    :exit, _ -> :unavailable
  end

  defp error(condition, description),
    do: %ProtocolError{condition: Value.symbol(condition), description: Value.string(description)}

  defp now, do: System.monotonic_time(:millisecond)
  defp data(shell), do: :ets.lookup_element(shell.table, :state, 2)

  defp save(shell, state) do
    :ets.insert(shell.table, {:state, state})
    {:noreply, shell}
  end

  @impl true
  def terminate(_, shell) do
    state = data(shell)

    Enum.each(state.connections, fn {connection, _} ->
      Connection.close(connection, :broker_stopped)
    end)

    Enum.each(state.jobs, fn {reference, job} ->
      Process.cancel_timer(job.timer)
      Process.demonitor(reference, [:flush])
      Process.exit(job.pid, :kill)
    end)
  end

  @impl true
  def format_status(status),
    do: Map.merge(status, %{state: :redacted, message: :redacted, reason: :redacted, log: []})

  defp protect(callback) do
    try do
      callback.()
    rescue
      exception ->
        :erlang.raise(
          :error,
          {:amqp_broker_callback_failed, exception.__struct__},
          private_stacktrace(__STACKTRACE__)
        )
    catch
      :exit, {:shutdown, reason} when is_atom(reason) ->
        exit({:shutdown, reason})

      kind, _ ->
        :erlang.raise(
          kind,
          {:amqp_broker_callback_failed, kind},
          private_stacktrace(__STACKTRACE__)
        )
    end
  end

  defp private_stacktrace(stacktrace),
    do:
      Enum.map(stacktrace, fn
        {module, function, arguments, location} when is_list(arguments) ->
          {module, function, length(arguments), location}

        frame ->
          frame
      end)
end
