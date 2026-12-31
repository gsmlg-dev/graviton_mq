defmodule GravitonMQ.Runtime.AMQP10.Queue do
  @moduledoc """
  Serialized owner of one bounded AMQP queue.

  Core owns transitions; this process owns consumer monitoring and coalesced
  watcher notifications. A controller may register a connection as the owner
  of a consumer lease. Both may subsequently claim, settle or disconnect that
  lease. Owner death releases volatile leases. A durable lease instead starts
  its bounded recovery interval, preserving the original claims.

  Memory admission returns `{:ok, :accepted_in_memory}` and retains no event
  log. Opt-in local durability returns `{:ok, {:accepted_durable, commit_ref}}`
  after the event WAL reaches that durable-through boundary. Up to 16 adjacent
  enqueues, single-credit claims, consumer retirements and publication
  retirements share a sync in mailbox order. Fresh durable registrations
  use separate groups of up to 16 ordered registration/deadline pairs.
  Each enqueue receives the same inclusive end reference for its group.
  Every persistent transition is synchronized before its effects escape.
  Recovery streams real logical events, validates stable identities and
  releases lost leases before admission. Failed/unknown storage freezes
  further transitions explicitly.
  A synchronous call timeout returns `{:error, :unknown_outcome}` because an
  admitted command may still execute. Asynchronous callers (`send_request/3`)
  classify a missed reply by taking the request back from their exchange:
  a request the queue never took is never executed. Queue loss is not proof
  that a message was never accepted.

  Claim byte limits use core charged units, including retained index and
  mutation data. A protocol adapter must separately bound its wire encoding.
  `watch_ack/2` clears a pending notification; watchers query current state
  after acknowledging to observe changes coalesced before that acknowledgement.
  """
  use GenServer

  alias GravitonMQ.Core.{Message, MessageId}
  alias GravitonMQ.Queue.{Event, Machine, Publications}

  alias GravitonMQ.Runtime.AMQP10.{
    GroupPolicy,
    Persistence,
    Publication,
    QueueRequests,
    StatusQuery,
    Terminus
  }

  alias GravitonMQ.Core.Outcome

  @max_generation 18_446_744_073_709_551_615
  @max_observers 16
  @group_size 16
  @group_bytes 8 * 1024 * 1024

  def start_link(argument) do
    initializer = if is_function(argument, 0), do: argument, else: fn -> argument end
    GenServer.start_link(__MODULE__, initializer)
  end

  def child_spec({config, address}) do
    %{
      id: {__MODULE__, make_ref()},
      start: {__MODULE__, :start_link, [fn -> {config, address} end]}
    }
  end

  def address(queue), do: request(queue, :address)
  def status(queue), do: request(queue, :status)
  def watch(queue, watcher), do: request(queue, {:watch, watcher})
  def watch_ack(queue, watcher), do: request(queue, {:watch_ack, watcher})

  def enqueue(queue, raw, wire_format, index, durable?),
    do: request(queue, {:enqueue, raw, wire_format, index, durable?})

  def register(queue, consumer_id, owner),
    do: request(queue, {:register, consumer_id, owner})

  def claim(queue, consumer_id, generation, count, charged_bytes),
    do: request(queue, {:claim, consumer_id, generation, count, charged_bytes})

  def settle(queue, consumer_id, generation, delivery_ref, outcome),
    do: request(queue, {:settle, consumer_id, generation, delivery_ref, outcome})

  def disconnect(queue, consumer_id, generation),
    do: request(queue, {:disconnect, consumer_id, generation})

  @impl true
  def init(initializer) do
    Process.flag(:sensitive, true)
    Process.flag(:trap_exit, true)
    protect(fn -> initialize(initializer.()) end)
  end

  defp initialize({%{queue_options: options, max_connections: maximum} = config, address})
       when is_integer(maximum) and maximum in 1..1024 and is_binary(address) and
              byte_size(address) in 1..255 do
    if String.valid?(address) and not String.contains?(address, <<0>>) do
      with {:ok, persistence, machine} <-
             Persistence.open(Map.get(config, :persistence), address, options) do
        data = %{
          address: address,
          machine: machine,
          group: nil,
          sync_streaks: {0, 0},
          expiry_timer: nil,
          persistence: persistence,
          storage_failure: nil,
          max_watchers: maximum,
          consumers: %{},
          publishers: 0,
          owners: %{},
          owner_refs: %{},
          watchers: %{},
          watcher_refs: %{}
        }

        # OTP's debug ring includes callback replies and states outside
        # format_status/1. Keep all queue data behind a private table handle.
        table = :ets.new(__MODULE__, [:set, :private])
        # Leases were released first so their deadlines count towards the
        # initial sweep, including time spent offline.
        data = data |> Map.put(:table, table) |> expire_due() |> arm_expiry()

        if data.storage_failure do
          Persistence.close(data.persistence)
          {:stop, data.storage_failure}
        else
          store(table, data)
          {:ok, %{table: table, wakeup: nil, group_marker: nil}}
        end
      else
        {:error, reason} -> {:stop, reason}
      end
    else
      {:stop, :invalid_options}
    end
  end

  defp initialize(_argument), do: {:stop, :invalid_options}

  @impl true
  def handle_call({:execute, table, token}, from, state) do
    protect(fn ->
      case take_request(table, token, elem(from, 0)) do
        {:ok, :health} when is_nil(state.group_marker) ->
          # The private failure latch is monotonic until restart. Sampling
          # here remains FIFO without copying any queue contents out of ETS.
          storage = if :ets.member(state.table, :failed), do: :failed, else: :ready
          put_result(table, token, %{storage: storage})
          {:reply, :ok, state}

        {:ok, :pump_status} when is_nil(state.group_marker) ->
          # A hint is valid only at this mailbox position and before expiry.
          # A pending batch must still share or cross the normal barrier.
          {deadline, hint} = :ets.lookup_element(state.table, :pump, 2)

          if is_nil(deadline) or deadline > System.system_time(:millisecond) do
            put_result(table, token, hint)
            {:reply, :ok, state}
          else
            execute(:pump_status, {from, table, token}, state)
          end

        {:ok, message} ->
          if message == :observe, do: StatusQuery.enter(table, token)
          execute(message, {from, table, token}, state)

        :abandoned ->
          {:reply, :ok, state}
      end
    end)
  end

  def handle_call(_message, _from, state) do
    protect(fn ->
      data = :ets.lookup_element(state.table, :state, 2)
      {:reply, {:error, :unsupported_command}, save(state, flush(data))}
    end)
  end

  # While a group is open only its owner can cross the barrier. Keep these
  # bounded waiters in separate private rows, so joining a commit copies
  # neither the committed queue nor the provisional messages and events.
  defp execute(message, waiter, %{group_marker: marker} = state) do
    if is_reference(marker) and join_group(message, waiter, state.table) do
      {:noreply, state}
    else
      execute_now(message, waiter, state)
    end
  end

  defp join_group({:pump_ack, watcher}, waiter, table),
    do: :ets.insert_new(table, {:ack, {watcher, waiter}})

  defp join_group(kind, waiter, table) when kind in [:health, :observe, :pump_status] do
    observers = :ets.lookup_element(table, :observers, 2, [])

    length(observers) < @max_observers and
      :ets.insert(table, {:observers, [{kind, waiter} | observers]})
  end

  defp join_group(_, _, _), do: false

  defp execute_now(message, waiter, state) do
    data = :ets.lookup_element(state.table, :state, 2)
    next = dispatch(message, waiter, data)
    {:noreply, save(state, next)}
  end

  # Stage adjacent data commands in mailbox order, including a claim of
  # a just-staged enqueue. Each intermediate state is replayable on its own.
  # FIFO reads, other commands, timers and monitors cross the barrier first.
  defp group_kind({:publish, _, _, _, {:enqueue, bytes, _, _, _}}) when is_binary(bytes),
    do: :enqueue

  defp group_kind({:enqueue, _, _, _, _}), do: :enqueue
  defp group_kind({:claim, _, _, 1, _}), do: :claim
  defp group_kind({:settle, _, _, _, %Outcome.Retire{}}), do: :retire
  defp group_kind({:forget_publication, _, _, _}), do: :publication
  defp group_kind({:register_terminus, _, _}), do: :registration
  defp group_kind(_), do: nil

  # Let one ordinary consumer use new credit behind its own retirement.
  # A miss has no effect. The consumer competes in the next ordered wave.
  defp dispatch({:claim_in_group, id, generation, ref}, waiter, data) do
    consumers = map_size(data.consumers) - data.publishers
    started = System.monotonic_time()

    with %{adaptive: true, machine: pending} <- data.group,
         %{consumer_id: ^id, generation: ^generation} <- Map.get(data.machine.claims, ref),
         false <- Map.has_key?(pending.claims, ref),
         false <- Map.has_key?(pending.lease_deadlines, id),
         true <- pending.ready_count > consumers,
         true <- pending.limits.max_inflight - map_size(pending.claims) > consumers,
         false <- Enum.any?(pending.claims, fn {_, claim} -> claim.consumer_id == id end),
         deadline = Machine.next_expiry(pending),
         true <- is_nil(deadline) or deadline > System.system_time(:millisecond) do
      stage(
        :claim,
        {:claim, id, generation, 1, charge_limit(pending.limits)},
        waiter,
        data,
        pending,
        true
      )
    else
      _ -> defer_claim(data, waiter, started)
    end
  end

  # Only one Manager wakeup can wait for this prefix. A second must see
  # the completed acknowledgement, even if it comes from another watcher.
  defp dispatch({:pump_ack, watcher}, waiter, data),
    do: dispatch_now({:watch_ack, watcher}, waiter, data)

  defp dispatch(:health, waiter, data) do
    data = flush(data)
    reply(waiter, health(data))
    data
  end

  defp dispatch(:observe, waiter, data), do: dispatch_now(:status, waiter, data)

  defp dispatch(request, waiter, %{persistence: p, storage_failure: nil} = data)
       when not is_nil(p) do
    kind = group_kind(request)

    # Do not consume a provisional lease or change the scheduling of data
    # commands behind a registration. Both directions cross a FIFO barrier.
    case data.group do
      %{kind: pending} when pending != kind and :registration in [pending, kind] ->
        dispatch_durable(kind, request, waiter, flush(data))

      _ ->
        dispatch_durable(kind, request, waiter, data)
    end
  end

  defp dispatch(request, waiter, data), do: dispatch_now(request, waiter, data)

  defp dispatch_durable(kind, request, waiter, data) do
    pending = if data.group, do: data.group.machine, else: data.machine
    deadline = Machine.next_expiry(pending)

    cond do
      data.storage_failure != nil or is_nil(kind) or
          (is_integer(deadline) and deadline <= System.system_time(:millisecond)) ->
        dispatch_now(request, waiter, data)

      # An idle single consumer needs no speculative copy, WAL size
      # estimate or extra round trip. Publication groups retain telemetry.
      is_nil(data.group) and kind in [:claim, :retire] and not adaptive?(data) and
          Process.info(self(), :message_queue_len) == {:message_queue_len, 0} ->
        dispatch_now(request, waiter, data)

      true ->
        stage(kind, request, waiter, data, pending, false)
    end
  end

  defp dispatch_now(request, {from, _, _} = waiter, data) do
    {:reply, result, next} = call(request, from, data |> flush() |> expire_due())
    reply(waiter, result)
    next
  end

  defp health(data), do: %{storage: if(data.storage_failure, do: :failed, else: :ready)}

  defp complete_observers(data, []), do: data

  defp complete_observers(data, [{:observers, observers}]) do
    # Run expiry once before both snapshots. Health alone never starts a sweep.
    data =
      if Enum.any?(observers, fn {k, _} -> k != :health end), do: expire_due(data), else: data

    pump = if List.keymember?(observers, :pump_status, 0), do: scheduling_hint(data)
    status = if List.keymember?(observers, :observe, 0), do: snapshot(data)

    Enum.each(Enum.reverse(observers), fn
      {:observe, waiter} -> reply(waiter, status)
      {:pump_status, waiter} -> reply(waiter, pump)
      {:health, waiter} -> reply(waiter, health(data))
    end)

    data
  end

  defp reply({from, table, token}, result) do
    put_result(table, token, result)
    GenServer.reply(from, :ok)
  end

  defp stage(kind, request, {{caller, _}, _, _} = waiter, data, pending, optional?) do
    started = System.monotonic_time()

    with {:ok, next, event, result, charge} <-
           prepare(request, caller, data, pending, make_ref()),
         {:ok, size} <- Persistence.group_cost(data.persistence, event, kind),
         group =
           data.group ||
             %{
               marker: make_ref(),
               adaptive: kind != :registration and adaptive?(data),
               events: [],
               waiters: [],
               remaining: min(@group_bytes, Persistence.group_budget(data.persistence, pending))
             },
         true <- size + charge <= group.remaining do
      group = %{
        # Keep per-kind timing for homogeneous groups. A mixed group gets
        # exactly one sample for its shared barrier.
        kind: if(data.group && data.group.kind != kind, do: :mixed, else: kind),
        marker: group.marker,
        adaptive: group.adaptive,
        machine: next,
        events: prepend_events(event, group.events),
        waiters: [{waiter, started, result} | group.waiters],
        remaining: group.remaining - size - charge
      }

      finish_stage(data, group)
    else
      _ when optional? ->
        # Never force a standalone claim on a missed optimization, e.g.
        # when the group lacks WAL or delivery headroom.
        defer_claim(data, waiter, started)

      :empty when is_nil(data.group) ->
        # Avoid a second scan of excluded or oversized messages.
        GravitonMQ.Runtime.Telemetry.queue(data.machine, started, {:ok, 0})
        reply(waiter, {:ok, []})
        data

      :empty ->
        # This claim sees exactly the prefix at its mailbox position. Later
        # enqueues cannot fill it. Charge one waiter but no WAL event.
        group = data.group
        finish_stage(data, %{group | waiters: [{waiter, started, {:ok, []}} | group.waiters]})

      # Re-evaluate after the earlier commit. Isolate capacity and validation
      # failures and retain support for individually larger WAL records.
      _ ->
        dispatch_now(request, waiter, data)
    end
  end

  defp prepend_events([registration, deadline], acc), do: [deadline, registration | acc]
  defp prepend_events(%Event{} = event, acc), do: [event | acc]

  defp defer_claim(%{group: nil} = data, waiter, _started) do
    reply(waiter, :deferred)
    data
  end

  defp defer_claim(%{group: group} = data, waiter, started) do
    finish_stage(data, %{group | waiters: [{waiter, started, :deferred} | group.waiters]})
  end

  defp finish_stage(data, group) do
    data = %{data | group: group}
    if length(group.waiters) == @group_size, do: flush(data), else: data
  end

  # Stage only new leases. Replacement can release outstanding claims and
  # must recheck ownership against committed state. No process monitors or
  # replies can escape the speculative machine.
  defp prepare({:register_terminus, id, owner}, caller, data, pending, op) do
    with false <- Map.has_key?(pending.consumers, id),
         :ok <- validate_terminus(pending, id),
         :ok <- live_owner(owner),
         :ok <- registration_controller(data, id, caller),
         {:ok, generation} <- next_generation(pending),
         {registered, [{:event, registration} | effects]} <-
           Machine.apply(pending, {:register_consumer, op, id, generation}),
         {:operation, ^op, {:ok, :registered}} <- List.last(effects),
         {next, [{:event, deadline}, {:operation, ^op, {:ok, :updated}}]} <-
           Machine.apply(registered, {:lease_deadline, op, id, generation, nil}) do
      {:ok, next, [registration, deadline], {:attach, id, generation, owner, caller}, 0}
    end
  end

  defp prepare({:enqueue, _, _, _, _} = request, _, _, pending, op) do
    with {next, [{:event, event}, {:available, _}, {:operation, ^op, {:ok, :enqueued}}]} <-
           Machine.apply(pending, {:enqueue, op, message(request)}) do
      {:ok, next, event, :receipt, 0}
    end
  end

  defp prepare({:publish, id, generation, tag, request}, caller, data, pending, op) do
    with :ok <- publisher(data, id, generation, caller),
         {next, [{:event, event}, {:available, _}, {:operation, ^op, {:ok, :enqueued}}]} <-
           Machine.apply(pending, publish_command(op, id, generation, tag, request)) do
      {:ok, next, event, :receipt, 0}
    end
  end

  defp prepare({:forget_publication, id, generation, tag}, caller, data, pending, op) do
    with :ok <- publisher(data, id, generation, caller),
         {next, [{:event, event}, {:operation, ^op, {:ok, :updated}}]} <-
           Machine.apply(pending, {:forget_publication, op, id, generation, tag}) do
      {:ok, next, event, :ok, 0}
    end
  end

  defp prepare({:claim, id, generation, 1, bytes}, caller, data, pending, op) do
    with :ok <- lease_controller(data, id, generation, caller),
         :ok <- claim_limit(pending, id, 1),
         {next,
          [{:event, event}, {:delivery, delivery, message, metadata}, {:operation, ^op, {:ok, 1}}]} <-
           Machine.apply(pending, {:claim, op, id, generation, 1, bytes}) do
      # Include the retained reply in the bounded group even though the WAL
      # event references only the message ID.
      {:ok, next, event, {:ok, [{delivery, message, metadata}]}, metadata.charged_bytes}
    else
      {_, [{:operation, ^op, {:ok, 0}}]} -> :empty
      _ -> :single
    end
  end

  defp prepare({:settle, id, generation, ref, outcome}, caller, data, pending, op) do
    with :ok <- lease_controller(data, id, generation, caller),
         {next, [{:event, event}, {:operation, ^op, {:ok, :settled}}]} <-
           Machine.apply(pending, {:settle, op, id, generation, ref, outcome}) do
      {:ok, next, event, :ok, 0}
    end
  end

  defp adaptive?(data) do
    GroupPolicy.adaptive?(
      data.sync_streaks,
      map_size(data.consumers) - data.publishers,
      data.machine
    )
  end

  defp committed(data, persistence, machine) do
    streaks = GroupPolicy.sample(data.sync_streaks, persistence)
    %{data | persistence: persistence, machine: machine, sync_streaks: streaks}
  end

  defp flush(%{group: nil} = data), do: data

  defp flush(%{group: group} = data) do
    events = Enum.reverse(group.events)
    [{_, first, _} | _] = waiters = Enum.reverse(group.waiters)

    count = length(events)
    sync_started = System.monotonic_time()
    result = Persistence.commit(data.persistence, events, data.machine, group.machine)
    synced = System.monotonic_time()

    # Capture both boundaries before invoking synchronous telemetry handlers.
    GravitonMQ.Runtime.Telemetry.stage_span(:group_wait, first, sync_started, count)
    GravitonMQ.Runtime.Telemetry.stage_span(:group_sync, sync_started, synced, count)

    if group.adaptive,
      do: GravitonMQ.Runtime.Telemetry.stage_span(:adaptive_group, first, sync_started, count)

    next =
      case result do
        {:ok, p} ->
          next = committed(data, p, group.machine)
          if group.kind == :registration, do: attach_group(next, waiters), else: next

        {:error, reason} ->
          %{data | storage_failure: reason}
      end

    stage =
      case group.kind do
        :enqueue -> :group_commit
        :claim -> :claim_group_commit
        :retire -> :retire_group_commit
        :publication -> :publication_group_commit
        :registration -> :registration_group_commit
        :mixed -> :mixed_group_commit
      end

    GravitonMQ.Runtime.Telemetry.stage(stage, first, count)

    for {waiter, started, prepared} <- waiters do
      result =
        cond do
          # No-op requests contributed no event to the uncertain prefix.
          next.storage_failure && prepared in [{:ok, []}, :deferred] ->
            {:error, :persistence_failed}

          next.storage_failure ->
            {:error, next.storage_failure}

          match?({:attach, _, _, _, _}, prepared) ->
            {:attach, _, generation, _, _} = prepared
            {:ok, generation}

          prepared == :receipt ->
            {:ok, {:accepted_durable, next.persistence.durable}}

          true ->
            prepared
        end

      unless result == :deferred,
        do: GravitonMQ.Runtime.Telemetry.queue(next.machine, started, result)

      reply(waiter, result)
    end

    next = notify(%{next | group: nil})

    next =
      case :ets.take(data.table, :ack) do
        [] ->
          next

        [{:ack, {watcher, {from, _, _} = waiter}}] ->
          {:reply, result, next} = call({:watch_ack, watcher}, from, next)
          reply(waiter, result)
          next
      end

    complete_observers(next, :ets.take(data.table, :observers))
  end

  defp attach_group(data, waiters) do
    Enum.reduce(waiters, data, fn
      {_, _, {:attach, id, generation, owner, controller}}, acc ->
        attach_consumer(acc, id, generation, owner, controller)

      # A missed optional follow-up may be waiting on this barrier.
      {_, _, :deferred}, acc ->
        acc
    end)
  end

  defp message({:enqueue, raw, wire_format, index, durable?}) do
    %Message{
      id: MessageId.new(:crypto.strong_rand_bytes(24)),
      encoded_content: raw,
      wire_format: wire_format,
      index: index,
      durable?: durable?
    }
  end

  defp publisher(state, id, generation, caller) do
    if state.persistence != nil and Terminus.publisher?(id),
      do: lease_controller(state, id, generation, caller),
      else: {:error, :invalid_publisher}
  end

  defp publish_command(op, id, generation, tag, request) do
    msg = message(request)

    {:publish, op, id, generation, tag, Publication.digest(msg.encoded_content), msg,
     System.system_time(:millisecond)}
  end

  # Queue charges include the retained index and mutations. The Connection
  # independently limits the outbound encoding.
  defp charge_limit(limits),
    do: min(limits.max_bytes, limits.max_message_bytes + limits.max_mutation_bytes)

  # The pump only needs available capacity and demand. In particular it
  # never needs to scan the outstanding publication receipts for their age.
  defp scheduling_hint(state) do
    pump_status(state)
    |> Map.put(:charge_limit, charge_limit(state.machine.limits))
    |> Map.put(:adaptive, adaptive?(state))
  end

  defp pump_status(state) do
    machine = state.machine

    %{
      ready: machine.ready_count,
      consumers: map_size(state.consumers) - state.publishers,
      free_messages:
        if(state.storage_failure,
          do: 0,
          else: machine.limits.max_messages - machine.message_count
        ),
      free_bytes: if(state.storage_failure, do: 0, else: machine.limits.max_bytes - machine.bytes)
    }
  end

  defp snapshot(state) do
    machine = state.machine

    Map.merge(pump_status(state), %{
      limits: machine.limits,
      profile: machine.profile,
      storage: if(state.storage_failure, do: :failed, else: :ready),
      durable_through: if(state.persistence, do: state.persistence.durable, else: :none),
      messages: machine.message_count,
      inflight: map_size(machine.claims),
      publishers: state.publishers,
      pending_publications: machine.pending_publications,
      accepted_publications: machine.pending_publications - machine.partial_publications,
      partial_publications: machine.partial_publications,
      publication_bytes: machine.publication_bytes,
      oldest_publication_ms: Publications.oldest_ms(machine, System.system_time(:millisecond)),
      bytes: machine.bytes,
      watchers: map_size(state.watchers),
      pending_watchers: Enum.count(state.watchers, fn {_pid, watcher} -> watcher.pending? end),
      event_sequence: machine.event_sequence
    })
  end

  defp call(:address, _from, state), do: {:reply, state.address, state}
  defp call(:pump_status, _from, state), do: {:reply, scheduling_hint(state), state}
  defp call(:status, _from, state), do: {:reply, snapshot(state), state}

  defp call({:enqueue, _, _, _, _} = request, _from, state) do
    message = message(request)

    {state, result, []} = transition(state, fn op -> {:enqueue, op, message} end)

    accepted =
      if state.persistence,
        do: {:accepted_durable, state.persistence.durable},
        else: :accepted_in_memory

    {:reply, success(result, accepted), state}
  end

  defp call(
         {:publish, id, generation, tag, {:enqueue, bytes, _, _, _} = request},
         {caller, _},
         state
       )
       when is_binary(bytes) do
    with :ok <- publisher(state, id, generation, caller) do
      {state, result, []} = transition(state, &publish_command(&1, id, generation, tag, request))

      case result do
        {:ok, :enqueued} ->
          {:reply, {:ok, {:accepted_durable, state.persistence.durable}}, state}

        {:error, reason} when reason in [:queue_full, :message_too_large, :invalid_message] ->
          # This publish definitively failed. Release only its partial
          # before the next queued fragment can use the one prefix slot.
          case state.machine.publications[id][tag] do
            %{"status" => "partial"} ->
              {state, cleanup, []} =
                transition(state, &{:forget_publication, &1, id, generation, tag})

              {:reply, if(match?({:ok, _}, cleanup), do: result, else: cleanup), state}

            _ ->
              {:reply, result, state}
          end

        error ->
          {:reply, error, state}
      end
    else
      error -> {:reply, error, state}
    end
  end

  defp call({:forget_publication, id, generation, tag}, {caller, _}, state) do
    with :ok <- publisher(state, id, generation, caller) do
      {state, result, []} = transition(state, &{:forget_publication, &1, id, generation, tag})
      {:reply, success(result), state}
    else
      error -> {:reply, error, state}
    end
  end

  defp call({:publication, id, generation, checkpoint}, {caller, _}, state) do
    with :ok <- publisher(state, id, generation, caller) do
      {state, result, []} = publication(state, id, generation, checkpoint)
      {:reply, success(result), state}
    else
      error -> {:reply, error, state}
    end
  end

  # Isolated fallback for replacements, due expiry and tight WAL limits.
  # A crash between these two commits leaves an ordinary registration,
  # which startup releases. The Attach may only succeed after both commits.
  defp call({:register_terminus, id, owner}, from, state) do
    with true <- state.persistence != nil,
         :ok <- validate_terminus(state.machine, id) do
      case call({:register, id, owner}, from, state) do
        {:reply, {:ok, generation}, state} ->
          {state, result, []} = deadline(state, id, generation, nil)
          {:reply, success(result, generation), state}

        other ->
          other
      end
    else
      false -> {:reply, {:error, :durability_unsupported}, state}
      {:error, _} = error -> {:reply, error, state}
    end
  end

  defp call({:register, id, owner}, {controller, _tag}, state) do
    with :ok <- live_owner(owner),
         :ok <- registration_controller(state, id, controller),
         {:ok, generation} <- next_generation(state.machine) do
      {next, result, []} =
        transition(state, fn op -> {:register_consumer, op, id, generation} end)

      case result do
        {:ok, :registered} ->
          next = next |> detach_consumer(id) |> attach_consumer(id, generation, owner, controller)
          {:reply, {:ok, generation}, next}

        {:error, _} = error ->
          {:reply, error, next}
      end
    else
      {:error, _} = error -> {:reply, error, state}
    end
  end

  defp call({:claim, id, generation, count, bytes}, {caller, _tag}, state) do
    with :ok <- lease_controller(state, id, generation, caller),
         :ok <- claim_limit(state.machine, id, count) do
      {state, result, deliveries} =
        transition(state, fn op -> {:claim, op, id, generation, count, bytes} end)

      case result do
        {:ok, count} when count == length(deliveries) -> {:reply, {:ok, deliveries}, state}
        {:error, _} = error -> {:reply, error, state}
      end
    else
      {:error, _} = error -> {:reply, error, state}
    end
  end

  defp call({:settle, id, generation, ref, outcome}, {caller, _tag}, state) do
    with :ok <- lease_controller(state, id, generation, caller) do
      {state, result, []} =
        transition(state, fn op -> {:settle, op, id, generation, ref, outcome} end)

      {:reply, success(result), state}
    else
      {:error, _} = error -> {:reply, error, state}
    end
  end

  defp call({:disconnect, id, generation}, {caller, _tag}, state) do
    with :ok <- lease_controller(state, id, generation, caller) do
      {state, result, []} = transition(state, fn op -> {:disconnect, op, id, generation} end)
      state = if match?({:ok, _}, result), do: detach_consumer(state, id), else: state
      {:reply, success(result), state}
    else
      {:error, _} = error -> {:reply, error, state}
    end
  end

  # Only references and absolute expiries cross the boot and Attach boundaries.
  defp call({:recover_termini, _}, _, %{storage_failure: reason} = state)
       when not is_nil(reason),
       do: {:reply, {:error, :persistence_failed}, state}

  defp call({:recover_termini, owner}, {controller, _}, state) do
    with :ok <- live_owner(owner),
         true <- Map.has_key?(state.watchers, controller),
         true <-
           Enum.all?(state.machine.lease_deadlines, fn {id, _} ->
             case state.consumers[id] do
               nil ->
                 true

               lease ->
                 not Process.alive?(lease.controller) or
                   (controller == lease.controller and not Process.alive?(lease.owner))
             end
           end) do
      recover_termini(state, owner, controller)
    else
      _ -> {:reply, {:error, :wrong_owner}, state}
    end
  end

  defp call({:park, id, generation, expires, offered}, {caller, _}, state) do
    with :ok <- lease_controller(state, id, generation, caller) do
      # A claim already in the mailbox at disconnect may never have been
      # offered on the wire. Release it before a subsequent reattachment.
      case reconcile(state, id, generation, fn ref -> ref in offered end, expires) do
        {:reply, {:ok, _}, state} -> {:reply, :ok, state}
        other -> other
      end
    else
      error -> {:reply, error, state}
    end
  end

  defp call({:resume, _, _, _, _}, _, %{storage_failure: reason} = state) when not is_nil(reason),
    do: {:reply, {:error, :persistence_failed}, state}

  defp call({:resume, id, generation, tags, expires}, {caller, _}, state) do
    with :ok <- lease_controller(state, id, generation, caller),
         true <- expires > System.system_time(:millisecond) do
      if Terminus.publisher?(id),
        do: resume_target(state, id, tags, expires),
        else: reconcile(state, id, generation, fn ref -> Terminus.tag(id, ref) in tags end, nil)
    else
      false -> {:reply, {:error, :expired}, state}
      error -> {:reply, error, state}
    end
  end

  defp call({:activate_target, id, generation, expires, keep}, {caller, _}, state)
       when is_list(keep) do
    with :ok <- publisher(state, id, generation, caller),
         true <- is_integer(expires) and expires > System.system_time(:millisecond) do
      {state, result, []} =
        transition(state, &{:activate_publisher, &1, id, generation, expires, keep})

      {:reply, success(result), state}
    else
      false -> {:reply, {:error, :expired}, state}
      error -> {:reply, error, state}
    end
  end

  defp call({:read_claim, _, _, _}, _, %{storage_failure: reason} = state)
       when not is_nil(reason),
       do: {:reply, {:error, :persistence_failed}, state}

  defp call({:read_claim, id, generation, ref}, {caller, _}, state) do
    with :ok <- lease_controller(state, id, generation, caller),
         %{consumer_id: ^id, generation: ^generation, message_id: mid} <-
           state.machine.claims[ref] do
      entry = Map.fetch!(state.machine.messages, mid)
      metadata = Map.take(entry, [:failure_count, :mutations])
      {:reply, {:ok, [{%{id: ref}, entry.message, metadata}]}, state}
    else
      _ -> {:reply, {:error, :unknown_delivery}, state}
    end
  end

  defp call({:watch, watcher}, {controller, _tag}, state) do
    cond do
      not local_pid?(watcher) ->
        {:reply, {:error, :invalid_watcher}, state}

      not Process.alive?(watcher) ->
        {:reply, {:error, :watcher_down}, state}

      Map.has_key?(state.watchers, watcher) ->
        registered = Map.fetch!(state.watchers, watcher)

        result =
          if controller in [watcher, registered.controller],
            do: :ok,
            else: {:error, :wrong_watcher}

        {:reply, result, state}

      map_size(state.watchers) >= state.max_watchers ->
        {:reply, {:error, :watcher_limit}, state}

      true ->
        ref = Process.monitor(watcher)
        registered = %{ref: ref, controller: controller, pending?: false}

        {:reply, :ok,
         %{
           state
           | watchers: Map.put(state.watchers, watcher, registered),
             watcher_refs: Map.put(state.watcher_refs, ref, watcher)
         }}
    end
  end

  defp call({:watch_ack, watcher}, {caller, _tag}, state) do
    case Map.fetch(state.watchers, watcher) do
      {:ok, registered} when caller == watcher or caller == registered.controller ->
        {:reply, :ok,
         %{state | watchers: Map.put(state.watchers, watcher, %{registered | pending?: false})}}

      {:ok, _} ->
        {:reply, {:error, :wrong_watcher}, state}

      :error ->
        {:reply, {:error, :not_watching}, state}
    end
  end

  defp call(_message, _from, state), do: {:reply, {:error, :unsupported_command}, state}

  # Keep the committed scheduling fields beside the private queue state.
  # Never install a speculative hint, even for a read-only pump request.
  defp store(table, %{group: nil} = data) do
    deadline = if data.expiry_timer, do: elem(data.expiry_timer, 0)
    true = :ets.insert(table, [{:state, data}, {:pump, {deadline, scheduling_hint(data)}}])
  end

  defp store(table, data), do: :ets.insert(table, {:state, data})

  # Keep only opaque markers in the public shell. A read, watch_ack, timer
  # or full batch can commit a group before its wakeup reaches the head.
  # Leave at most one wakeup outstanding, even across many such barriers.
  # If the old one was delayed, re-arm immediately. Never stack timers.
  defp save(state, data) do
    if data.storage_failure, do: :ets.insert(state.table, {:failed, true})
    store(state.table, arm_expiry(data))
    state = %{state | group_marker: data.group && data.group.marker}

    if is_nil(state.wakeup) and data.group != nil and data.group.adaptive do
      Process.send_after(self(), {:flush_group, state.group_marker}, 1)
      %{state | wakeup: state.group_marker}
    else
      arm_group(state)
    end
  end

  defp arm_group(%{wakeup: nil, group_marker: marker} = state) when is_reference(marker) do
    send(self(), {:flush_group, marker})
    %{state | wakeup: marker}
  end

  defp arm_group(state), do: state

  @impl true
  def handle_info(
        {:flush_group, marker} = message,
        %{wakeup: marker, group_marker: marker} = state
      )
      when is_reference(marker),
      do: flush_before_info(message, %{state | wakeup: nil})

  # An old wakeup must not split a later group. If needed, give that
  # group its own mailbox boundary without touching the queue contents.
  def handle_info({:flush_group, marker}, %{wakeup: marker} = state),
    do: {:noreply, arm_group(%{state | wakeup: nil})}

  def handle_info({:flush_group, _}, state), do: {:noreply, state}

  def handle_info(message, state), do: flush_before_info(message, state)

  defp flush_before_info(message, state) do
    protect(fn ->
      data = :ets.lookup_element(state.table, :state, 2)

      case info(message, flush(data)) do
        {:noreply, data} ->
          {:noreply, save(state, data)}

        {:stop, reason, data} ->
          true = :ets.insert(state.table, {:state, data})
          {:stop, reason, state}
      end
    end)
  end

  defp info({:timeout, timer, :expire}, %{expiry_timer: {_, timer}} = state),
    do: {:noreply, expire_due(%{state | expiry_timer: nil})}

  defp info({:DOWN, ref, :process, pid, _reason}, state) do
    cond do
      Map.get(state.owner_refs, ref) == pid -> release_owner(state, pid)
      Map.get(state.watcher_refs, ref) == pid -> {:noreply, remove_watcher(state, pid)}
      true -> {:noreply, state}
    end
  end

  defp info({:EXIT, owner, _reason}, %{persistence: %{owner: owner}} = state),
    do: {:noreply, notify(%{state | storage_failure: :persistence_failed})}

  defp info(_message, state), do: {:noreply, state}

  defp expire_due(%{storage_failure: failure} = state) when not is_nil(failure), do: state

  defp expire_due(state) do
    with deadline when is_integer(deadline) <- Machine.next_expiry(state.machine),
         now = System.system_time(:millisecond),
         true <- now >= deadline do
      case transition(state, fn op -> {:expire, op, now} end) do
        {next, {:ok, _}, []} -> next
        {next, {:error, reason}, []} -> %{next | storage_failure: reason}
      end
    else
      _ -> state
    end
  end

  # One timer per queue, not per message. The deadline is also rechecked
  # synchronously on calls so mailbox latency cannot expose an expired head.
  defp arm_expiry(state) do
    deadline = if is_nil(state.storage_failure), do: Machine.next_expiry(state.machine)

    case {deadline, state.expiry_timer} do
      {nil, nil} ->
        state

      {same, {same, _}} ->
        state

      {_, previous} ->
        if previous, do: Process.cancel_timer(elem(previous, 1))

        timer =
          if deadline do
            timeout = (deadline - System.system_time(:millisecond)) |> max(0) |> min(60_000)
            {deadline, :erlang.start_timer(timeout, self(), :expire)}
          end

        %{state | expiry_timer: timer}
    end
  end

  defp claim_limit(machine, id, count) do
    if Map.has_key?(machine.lease_deadlines, id) and
         (Terminus.publisher?(id) or machine.lease_deadlines[id] != nil or not is_integer(count) or
            Enum.count(machine.claims, fn {_, claim} -> claim.consumer_id == id end) + count >
              GravitonMQ.AMQP10.SessionEngine.max_resume_tags()),
       do: {:error, :recovery_limit},
       else: :ok
  end

  defp outstanding(machine, id), do: outstanding(machine, id, machine.claims)

  defp outstanding(machine, id, claims) do
    for {ref, %{consumer_id: ^id, message_id: mid}} <- claims do
      {ref, Map.fetch!(machine.messages, mid).message.index.expires_at}
    end
    |> Enum.sort_by(fn {ref, _} -> ref.value end)
  end

  defp publication(state, id, generation, {tag, prefix})
       when is_binary(tag) and (is_nil(prefix) or is_binary(prefix)) do
    # Leave room for the event envelope under a small WAL record limit.
    # A tag alone still permits recovery from byte zero.
    reserve = 1024 + 2 * byte_size(state.machine.node_id.value)

    prefix =
      if is_binary(prefix) and byte_size(prefix) + reserve <= state.persistence.max_record_bytes,
        do: :binary.copy(prefix)

    hash = Publication.digest(prefix)

    if Publication.valid_prefix?(prefix, hash, state.machine.limits.max_message_bytes) do
      transition(
        state,
        &{:checkpoint_publication, &1, id, generation, tag, prefix, hash,
         System.system_time(:millisecond)}
      )
    else
      {state, {:error, :invalid_checkpoint}, []}
    end
  end

  defp publication(state, _, _, _), do: {state, {:error, :invalid_checkpoint}, []}

  # Read from the serialized machine after earlier enqueues, even if their
  # owner lost the response. A missing peer tag gives up the receipt only.
  defp resume_target(state, id, tags, expires) do
    cond do
      not is_integer(expires) or state.machine.lease_deadlines[id] != expires ->
        {:reply, {:error, :expired}, state}

      not (is_list(tags) and length(tags) <= GravitonMQ.AMQP10.SessionEngine.max_resume_tags() and
             Enum.all?(tags, &(is_binary(&1) and byte_size(&1) <= 32)) and
               length(Enum.uniq(tags)) == length(tags)) ->
        {:reply, {:error, :invalid_publications}, state}

      true ->
        records = Map.get(state.machine.publications, id, %{})
        shared = for tag <- tags, record = records[tag], do: record
        {:reply, {:ok, {:publisher, shared}}, state}
    end
  end

  defp deadline(state, id, generation, expires) do
    if Map.fetch(state.machine.lease_deadlines, id) == {:ok, expires},
      do: {state, {:ok, :updated}, []},
      else: transition(state, fn op -> {:lease_deadline, op, id, generation, expires} end)
  end

  defp recover_termini(state, owner, controller) do
    now = System.system_time(:millisecond)

    initial = {:reply, {:ok, []}, state}
    claims = Enum.group_by(state.machine.claims, fn {_, claim} -> claim.consumer_id end)

    Enum.reduce_while(state.machine.lease_deadlines, initial, fn {id, expires}, acc ->
      {:reply, {:ok, links}, state} = acc
      spec = Terminus.decode(id)
      generation = Map.fetch!(state.machine.consumers, id)
      expires = expires || now + spec.seconds * 1_000
      {state, result, []} = deadline(state, id, generation, expires)

      case result do
        {:ok, _} ->
          state =
            state |> detach_consumer(id) |> attach_consumer(id, generation, owner, controller)

          saved =
            Map.merge(spec, %{
              consumer: id,
              generation: generation,
              durable: true,
              expires: expires,
              transfers: Map.new(outstanding(state.machine, id, Map.get(claims, id, [])))
            })

          {:cont, {:reply, {:ok, [saved | links]}, state}}

        error ->
          {:halt, {:reply, error, state}}
      end
    end)
  end

  defp reconcile(%{storage_failure: reason} = state, _, _, _, _)
       when not is_nil(reason),
       do: {:reply, {:error, :persistence_failed}, state}

  defp reconcile(state, id, generation, keep?, expires) do
    now = System.system_time(:millisecond)

    result =
      Enum.reduce_while(outstanding(state.machine, id), {:ok, [], state}, fn {ref, at} = item,
                                                                             acc ->
        {:ok, retained, state} = acc

        action =
          cond do
            is_integer(at) and at <= now -> %Outcome.Retire{}
            keep?.(ref) -> nil
            true -> %Outcome.MakeAvailable{}
          end

        if action do
          {next, result, []} =
            transition(state, fn op ->
              {:settle, op, id, generation, ref, action}
            end)

          case result do
            {:ok, _} -> {:cont, {:ok, retained, next}}
            error -> {:halt, {:reply, error, next}}
          end
        else
          {:cont, {:ok, [item | retained], state}}
        end
      end)

    case result do
      {:ok, retained, state} when is_map_key(state.machine.lease_deadlines, id) ->
        {state, result, []} = deadline(state, id, generation, expires)
        {:reply, success(result, Enum.reverse(retained)), state}

      {:ok, retained, state} ->
        {:reply, {:ok, Enum.reverse(retained)}, state}

      error ->
        error
    end
  end

  defp release_owner(state, pid) do
    owned = Map.fetch!(state.owners, pid).consumers |> Enum.sort()

    Enum.reduce_while(owned, {:noreply, state}, fn id, {:noreply, state} ->
      lease = Map.fetch!(state.consumers, id)

      {state, result, []} =
        case Map.fetch(state.machine.lease_deadlines, id) do
          {:ok, parked} ->
            expires =
              parked || System.system_time(:millisecond) + Terminus.decode(id).seconds * 1_000

            deadline(state, id, lease.generation, expires)

          :error ->
            transition(state, fn op -> {:disconnect, op, id, lease.generation} end)
        end

      case result do
        {:ok, _} ->
          {:cont, {:noreply, detach_consumer(state, id)}}

        {:error, :counter_exhausted} ->
          {:halt, {:stop, {:shutdown, :queue_counter_exhausted}, state}}

        {:error, _} ->
          {:halt, {:noreply, state}}
      end
    end)
  end

  defp transition(%{storage_failure: reason} = state, _command) when not is_nil(reason),
    do: {state, {:error, :persistence_failed}, []}

  defp transition(state, command) do
    started = System.monotonic_time()
    {next, result, deliveries} = apply_transition(state, command)
    GravitonMQ.Runtime.Telemetry.queue(next.machine, started, result)
    {next, result, deliveries}
  end

  defp apply_transition(state, command) do
    op = make_ref()
    {machine, effects} = Machine.apply(state.machine, command.(op))

    {result, deliveries, changed?} =
      Enum.reduce(effects, {nil, [], false}, fn
        {:operation, ^op, result}, {nil, deliveries, changed?} ->
          {result, deliveries, changed?}

        {:delivery, delivery, message, metadata}, {result, deliveries, changed?} ->
          {result, [{delivery, message, metadata} | deliveries], changed?}

        {:event, %Event{}}, {result, deliveries, _changed?} ->
          # Runtime synchronizes logical events before exposing effects in the
          # durable profile; the memory profile retains no historical log.
          {result, deliveries, true}

        {:available, _node_id}, {result, deliveries, _changed?} ->
          {result, deliveries, true}
      end)

    true = result != nil
    events = for {:event, %Event{} = event} <- effects, do: event

    # state.machine is the durable state preceding these events; persistence
    # may compact the log to it before appending.
    case Persistence.commit(state.persistence, events, state.machine, machine) do
      {:ok, persistence} ->
        state =
          if events == [],
            do: %{state | machine: machine},
            else: committed(state, persistence, machine)

        state = if changed?, do: notify(state), else: state
        {state, result, Enum.reverse(deliveries)}

      {:error, reason} ->
        {notify(%{state | storage_failure: reason}), {:error, reason}, []}
    end
  end

  defp notify(state) do
    watchers =
      Map.new(state.watchers, fn {pid, registered} ->
        unless registered.pending?, do: send(pid, {:amqp10_queue_changed, self()})
        {pid, %{registered | pending?: true}}
      end)

    %{state | watchers: watchers}
  end

  defp attach_consumer(state, id, generation, owner, controller) do
    {owner_info, owner_refs} =
      case Map.fetch(state.owners, owner) do
        {:ok, registered} ->
          {registered, state.owner_refs}

        :error ->
          ref = Process.monitor(owner)
          {%{ref: ref, consumers: MapSet.new()}, Map.put(state.owner_refs, ref, owner)}
      end

    owner_info = %{owner_info | consumers: MapSet.put(owner_info.consumers, id)}

    %{
      state
      | publishers: state.publishers + publisher_count(id),
        consumers:
          Map.put(state.consumers, id, %{
            generation: generation,
            owner: owner,
            controller: controller
          }),
        owners: Map.put(state.owners, owner, owner_info),
        owner_refs: owner_refs
    }
  end

  defp publisher_count(id), do: if(Terminus.publisher?(id), do: 1, else: 0)

  defp detach_consumer(state, id) do
    case Map.pop(state.consumers, id) do
      {nil, _} ->
        state

      {lease, consumers} ->
        state = %{state | publishers: state.publishers - publisher_count(id)}
        owner = Map.fetch!(state.owners, lease.owner)
        remaining = MapSet.delete(owner.consumers, id)

        if MapSet.size(remaining) == 0 do
          Process.demonitor(owner.ref, [:flush])

          %{
            state
            | consumers: consumers,
              owners: Map.delete(state.owners, lease.owner),
              owner_refs: Map.delete(state.owner_refs, owner.ref)
          }
        else
          %{
            state
            | consumers: consumers,
              owners: Map.put(state.owners, lease.owner, %{owner | consumers: remaining})
          }
        end
    end
  end

  defp remove_watcher(state, watcher) do
    {registered, watchers} = Map.pop!(state.watchers, watcher)
    Process.demonitor(registered.ref, [:flush])
    %{state | watchers: watchers, watcher_refs: Map.delete(state.watcher_refs, registered.ref)}
  end

  defp registration_controller(state, id, caller) do
    case Map.fetch(state.consumers, id) do
      :error -> :ok
      {:ok, lease} when caller == lease.controller or caller == lease.owner -> :ok
      {:ok, _} -> {:error, :wrong_owner}
    end
  end

  defp lease_controller(state, id, generation, caller) do
    case Map.fetch(state.consumers, id) do
      {:ok, %{generation: ^generation} = lease} ->
        # A controller request can precede DOWN in the mailbox even when
        # its lease anchor is already dead. Check at admission for both
        # staged and single commands. Already admitted writes may commit.
        cond do
          caller not in [lease.controller, lease.owner] -> {:error, :wrong_owner}
          not Process.alive?(lease.owner) -> {:error, :stale_consumer}
          true -> :ok
        end

      _ ->
        {:error, :stale_consumer}
    end
  end

  # Two nonces can name the same logical terminus. Replay requires a
  # unique identity even if a previous Attach lost its reply and cleanup
  # is still in the mailbox. Check the same invariant on the fallback.
  defp validate_terminus(machine, id) do
    case Terminus.decode(id) do
      nil ->
        {:error, :durability_unsupported}

      %{id: key} ->
        if Enum.any?(machine.lease_deadlines, fn {other, _} ->
             other != id and Terminus.decode(other).id == key
           end),
           do: {:error, :terminus_in_use},
           else: :ok
    end
  end

  defp next_generation(%{last_registration_generation: @max_generation}),
    do: {:error, :generation_exhausted}

  defp next_generation(machine), do: {:ok, machine.last_registration_generation + 1}

  defp live_owner(owner) do
    cond do
      not local_pid?(owner) -> {:error, :invalid_owner}
      not Process.alive?(owner) -> {:error, :owner_down}
      true -> :ok
    end
  end

  defp local_pid?(pid), do: is_pid(pid) and node(pid) == node()
  defp success({:ok, _}), do: :ok
  defp success({:error, _} = error), do: error
  defp success({:ok, _}, value), do: {:ok, value}
  defp success({:error, _} = error, _value), do: error

  @doc false
  # Synchronous form used by boot wiring, the probe, the stand-in test queue
  # and tests. The exchange belongs to the caller and is destroyed on caller
  # death. GenServer debug events contain only an opaque handle and token,
  # never request content or claimed messages.
  def request(queue, message) do
    table = :ets.new(__MODULE__, [:set, :public])
    token = make_ref()

    try do
      true = :ets.insert(table, {token, {:request, message}})

      case GenServer.call(queue, {:execute, table, token}) do
        :ok ->
          case :ets.take(table, token) do
            [{^token, {:result, result}}] -> result
            _ -> {:error, :queue_call_failed}
          end

        {:error, _} = error ->
          error
      end
    rescue
      _exception -> {:error, :queue_call_failed}
    catch
      :exit, {:timeout, _} -> {:error, :unknown_outcome}
      :exit, {:noproc, _} -> {:error, :closed}
      :exit, {:normal, _} -> {:error, :closed}
      :exit, {:shutdown, _} -> {:error, :closed}
      :exit, _reason -> {:error, :queue_call_failed}
    after
      :ets.delete(table)
    end
  end

  @doc false
  # Asynchronous form for the Manager and the status caller. `table` is a
  # `:public` table owned by the caller; the reply is only `:ok`, the result
  # stays in the table.
  def send_request(queue, table, message, token \\ make_ref()) do
    true = :ets.insert(table, {token, {:request, message}})
    {:gen_server.send_request(queue, {:execute, table, token}), token}
  end

  @doc false
  # Atomic take-back: `:not_executed`, `{:known, result}` or `:uncertain`.
  def classify(table, token), do: QueueRequests.classify(:ets.take(table, token))

  @doc false
  # Interprets a `check_response/3` or `receive_response/2` result.
  def response(table, token, {:reply, :ok}), do: classify(table, token)

  def response(table, token, {:reply, {:error, _} = error}) do
    :ets.delete(table, token)
    {:known, error}
  end

  def response(table, token, {:error, {_reason, _server}}), do: classify(table, token)
  def response(table, token, :timeout), do: classify(table, token)

  defp take_request(table, token, caller) do
    if :ets.info(table, :owner) == caller and :ets.info(table, :protection) == :public do
      case :ets.take(table, token) do
        [{^token, {:request, message}}] -> {:ok, message}
        _ -> :abandoned
      end
    else
      :abandoned
    end
  rescue
    ArgumentError -> :abandoned
  end

  defp put_result(table, {:observe, _} = token, result) do
    :ets.insert(table, StatusQuery.result(token, result))
  rescue
    ArgumentError -> :ok
  end

  defp put_result(table, token, result) do
    :ets.insert(table, {token, {:result, result}})
  rescue
    ArgumentError -> :ok
  end

  @impl true
  def terminate(_reason, state) do
    case :ets.lookup(state.table, :state) do
      [{:state, data}] -> Persistence.close(data.persistence)
      _ -> :ok
    end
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
          {:amqp_queue_callback_failed, exception.__struct__},
          private_stacktrace(__STACKTRACE__)
        )
    catch
      kind, _reason ->
        :erlang.raise(
          kind,
          {:amqp_queue_callback_failed, kind},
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
end
