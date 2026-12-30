defmodule GravitonMQ.Runtime.AMQP10.PublicationCredit do
  @moduledoc false

  # A shared status can wake hundreds of publishers. Count demand in flight
  # as well as ready messages. Each probe consumes one queue-wide interval.
  @publication_window 4
  @ready_per_consumer 2
  @probe_interval 100

  @durable_grace 500
  @memory_grace 100

  # Reserve a short window for the first durable claim, which can wait
  # behind synchronized enqueues. Retried requests can return empty when
  # all claim slots are in use or no ready message fits this consumer.
  # Keep expired entries until queue teardown so retries cannot rearm it.
  def progress(%{config: %{profile: :local_durable}} = state, queue, event, now) do
    deadlines =
      case event do
        :request ->
          Map.put_new(state.consumer_progress, queue, now + @durable_grace)

        action when action in [:claim, :retire] ->
          Map.put(state.consumer_progress, queue, now + @durable_grace)
      end

    state = %{state | consumer_progress: deadlines}

    if event == :retire,
      do: put_in(state.retire_progress[queue], now + @durable_grace),
      else: state
  end

  def progress(state, queue, :retire, now),
    do: %{state | consumer_progress: Map.put(state.consumer_progress, queue, now + @memory_grace)}

  def progress(state, _queue, _event, _now), do: state

  # Count each requested slot exactly once, through admission, settlement
  # and receipt removal. Replacing the requested grant with a smaller grant
  # returns its unused slots. Parked leases never participate in this count.
  def track(state, {connection, sid, _} = key, queue, old, new) do
    state = track_waiter(state, connection, key, ticket(old), ticket(new))
    links = active(new) - active(old)
    slots = reserved(new) - reserved(old)
    session = {connection, sid}

    state =
      if links == 0 do
        state
      else
        %{
          state
          | publishing_links: adjust(state.publishing_links, queue, links),
            session_links: adjust(state.session_links, session, links),
            connection_links: adjust(state.connection_links, connection, links)
        }
      end

    if slots == 0 do
      state
    else
      %{
        state
        | publications: adjust(state.publications, queue, slots),
          session_slots: adjust(state.session_slots, session, slots),
          connection_slots: adjust(state.connection_slots, connection, slots)
      }
    end
  end

  # Only eligible waiters compete for scarce shared slots. Keep the
  # original ticket while a full queue, pressure or an admission retry
  # temporarily removes its owner from this index.
  defp ticket(%{credit_order: order, busy: nil, credit_blocked: false, publication_credit: 0}),
    do: order

  defp ticket(_), do: nil

  defp track_waiter(state, _, _, same, same), do: state

  defp track_waiter(state, connection, key, _, nil) do
    rest = Map.delete(Map.fetch!(state.publisher_waiters, connection), key)

    if map_size(rest) == 0,
      do: %{state | publisher_waiters: Map.delete(state.publisher_waiters, connection)},
      else: put_in(state.publisher_waiters[connection], rest)
  end

  defp track_waiter(state, connection, key, _, order) do
    waiters = Map.get(state.publisher_waiters, connection, %{})
    put_in(state.publisher_waiters[connection], Map.put(waiters, key, order))
  end

  defp adjust(counts, key, delta) do
    case Map.get(counts, key, 0) + delta do
      0 -> Map.delete(counts, key)
      n when n > 0 -> Map.put(counts, key, n)
    end
  end

  defp active(%{phase: :active, role: :receiver}), do: 1
  defp active(_), do: 0

  defp reserved(%{phase: :active, role: :receiver} = route) do
    route.publication_credit + map_size(route.publishing) + if(route.receiving, do: 1, else: 0)
  end

  defp reserved(_), do: 0

  # A slot that would not fit the Session or Connection is never issued,
  # even on a queue pressure probe or a full-queue resume. Keep the actual
  # protocol check: other operations can change the budget asynchronously.
  def capacity(state, {connection, sid, _}) do
    budgets = state.config.publication_budgets
    session = {connection, sid}

    min(
      share(budgets.session, state.session_links[session], state.session_slots[session]),
      share(
        budgets.connection,
        state.connection_links[connection],
        state.connection_slots[connection]
      )
    )
  end

  defp share(limit, links, reserved) do
    min(limit - (reserved || 0), max(1, div(limit, links)))
  end

  # Status replies from different queues can arrive in either order.
  # Leave one slot for each older eligible waiter, limited by the spare
  # capacity of its Session. Never make a saturated Session block another.
  def allowance(state, {connection, sid, _} = key, order) do
    available = capacity(state, key)
    waiters = Map.get(state.publisher_waiters, connection, %{})

    if available == 0 or map_size(waiters) <= 1 do
      available
    else
      budgets = state.config.publication_budgets
      free = budgets.connection - Map.get(state.connection_slots, connection, 0)
      local = budgets.session - Map.get(state.session_slots, {connection, sid}, 0)

      older =
        Enum.reduce(waiters, %{}, fn
          {{_, other, _}, ticket}, counts when ticket < order ->
            Map.update(counts, other, 1, &(&1 + 1))

          _, counts ->
            counts
        end)

      promised =
        Enum.reduce(older, 0, fn {other, count}, sum ->
          slots = Map.get(state.session_slots, {connection, other}, 0)
          sum + min(count, budgets.session - slots)
        end)

      max(0, Enum.min([available, free - promised, local - Map.get(older, sid, 0)]))
    end
  end

  # One ticket per replenishment. Order survives split pump batches,
  # capacity retries and simultaneous deadlines.
  def priority(%{credit_order: order}) when is_integer(order), do: {0, order}
  def priority(_), do: {1, 0}

  # Once a lone Link is feeding active consumers, replenish in smaller
  # rounds to avoid filling the entire pressure window in a single burst.
  # Leave small grants alone. Competing Links share the low-water mark in
  # bounded rounds. Count even temporarily busy Links so a fast sender
  # cannot reclaim their entire share on every pump.
  def window(_state, _route, _status, 1, _now), do: 1

  def window(state, route, status, ceiling, now) do
    links = Map.fetch!(state.publishing_links, route.queue)
    reserved = Map.get(state.publications, route.queue, 0)
    consumers = status.consumers

    quantum =
      cond do
        links == 1 and consumers > 0 and now < Map.get(state.retire_progress, route.queue, now) ->
          max(4, @ready_per_consumer * consumers - status.ready)

        links == 1 ->
          ceiling

        consumers == 0 ->
          max(1, div(ceiling, links))

        true ->
          max(1, div(@ready_per_consumer * consumers, links))
      end

    room =
      if consumers == 0,
        do: status.free_messages,
        else: min(@publication_window * consumers - status.ready, status.free_messages)

    # When progress expires a blocked sender can still try one slot. The
    # queue enforces actual message and byte limits at enqueue time.
    max(1, Enum.min([ceiling, quantum, room - reserved]))
  end

  def decide(state, route, status, now) do
    queue = route.queue
    durable = state.config.profile == :local_durable

    outstanding = Map.get(state.publications, queue, 0)
    backlogged = status.ready >= @ready_per_consumer * status.consumers

    # A single status can wake many Links. Include grants made earlier
    # in this wave, and count ready messages against the same budget.
    busy =
      durable and
        (outstanding + status.ready >= @publication_window * status.consumers or
           outstanding >= status.free_messages)

    cond do
      status.consumers == 0 or now >= Map.get(state.consumer_progress, queue, now) ->
        :grant

      not busy and not backlogged ->
        :grant

      is_nil(route.credit_due) or now < route.credit_due ->
        :defer

      not durable ->
        :grant

      # An expired publisher can otherwise add 10 messages/s even while a
      # slow consumer retires only 5/s. Give an actual backlog time to drain.
      # Claims alone (including a release loop) never renew this guard.
      backlogged and now < Map.get(state.retire_progress, queue, now) ->
        :defer

      # An idle peer can hold a credit indefinitely. Keep probing, but never
      # reopen the entire window when many publishers age out together.
      now >= Map.get(state.next_grant, queue, now) ->
        {:probe, now + @probe_interval}

      true ->
        :defer
    end
  end
end
