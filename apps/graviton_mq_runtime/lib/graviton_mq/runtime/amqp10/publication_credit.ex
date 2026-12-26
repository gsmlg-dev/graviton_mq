defmodule GravitonMQ.Runtime.AMQP10.PublicationCredit do
  @moduledoc false

  # A shared status can wake hundreds of publishers. Count demand in flight
  # as well as ready messages. Each probe consumes one queue-wide interval.
  @publication_window 8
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

    %{state | consumer_progress: deadlines}
  end

  def progress(state, queue, :retire, now),
    do: %{state | consumer_progress: Map.put(state.consumer_progress, queue, now + @memory_grace)}

  def progress(state, _queue, _event, _now), do: state

  def decide(state, route, status, now) do
    queue = route.queue
    durable = state.config.profile == :local_durable

    busy =
      durable and Map.get(state.publications, queue, 0) >= @publication_window * status.consumers

    cond do
      status.consumers == 0 or now >= Map.get(state.consumer_progress, queue, now) ->
        :grant

      not busy and status.ready < @ready_per_consumer * status.consumers ->
        :grant

      is_nil(route.credit_due) or now < route.credit_due ->
        :defer

      not durable ->
        :grant

      # An idle peer can hold a credit indefinitely. Keep probing, but never
      # reopen the entire window when many publishers age out together.
      now >= Map.get(state.next_grant, queue, now) ->
        {:probe, now + @probe_interval}

      true ->
        :defer
    end
  end
end
