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

  # Distinguish deadlines in the same millisecond. New routes or routes
  # removed since the status request follow the existing waiters.
  def priority(%{credit_due: due, credit_order: order}) when is_integer(due),
    do: {0, due, order}

  def priority(_), do: {1, 0, 0}

  # Count every reserved delivery against the same consumer-progress
  # budget used for one-credit Links. After the progress grace expires
  # allow one slot per waiting Link beyond the budget, never a whole new
  # window per Link. This also bounds simultaneous publisher startup.
  def window(_state, _route, _status, 1), do: 1
  def window(_state, _route, %{consumers: 0}, ceiling), do: ceiling

  def window(state, route, status, ceiling) do
    reserved = Map.get(state.publications, route.queue, 0)
    room = min(@publication_window * status.consumers - status.ready, status.free_messages)
    max(1, min(ceiling, room - reserved))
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
