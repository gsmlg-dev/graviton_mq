defmodule GravitonMQ.Runtime.AMQP10.StatusQuery do
  @moduledoc false

  # Only operational reads use timed tokens. The caller owns the exchange,
  # including these two timestamps. No telemetry handler runs on the queue.
  # The completion stamp and result are published in a single ETS operation.
  def token, do: {:observe, make_ref()}

  def enter(table, {:observe, _} = token) do
    :ets.insert(table, {{:entered, token}, System.monotonic_time()})
  rescue
    ArgumentError -> :ok
  end

  def enter(_, _), do: :ok

  def result(token, value) do
    [{token, {:result, value}}, {{:completed, token}, System.monotonic_time()}]
  end

  def failed(started) do
    now = System.monotonic_time()
    emit(started, now, now, now, %{}, %{}, nil)
  end

  def emit(started, manager, submitted, finished, requests, queues, table) do
    measurements = %{
      duration: finished - started,
      manager_duration: manager - started,
      submission_duration: submitted - manager,
      collection_duration: finished - submitted,
      queries: map_size(requests),
      started: 0,
      completed: 0,
      unresponsive: 0,
      queue_wait_duration: 0,
      barrier_duration: 0
    }

    totals =
      Enum.reduce(requests, measurements, fn {address, {{_, token}, sent}}, acc ->
        acc =
          if queues[address] == :unresponsive,
            do: %{acc | unresponsive: acc.unresponsive + 1},
            else: acc

        measure(table, token, sent, finished, acc)
      end)

    :telemetry.execute([:graviton_mq, :amqp10, :status_query], totals, %{})
  end

  # A timeout can race the queue. An incomplete span ends at collection,
  # even if its missing timestamp arrives while we read the table. Report
  # maxima, never sum overlapping waits across independent queues.
  defp measure(table, token, sent, finished, acc) do
    case :ets.lookup_element(table, {:entered, token}, 2, nil) do
      entered when is_integer(entered) and entered <= finished ->
        done = :ets.lookup_element(table, {:completed, token}, 2, nil)
        completed = is_integer(done) and done <= finished
        stop = if completed, do: done, else: finished

        %{
          acc
          | started: acc.started + 1,
            completed: acc.completed + if(completed, do: 1, else: 0),
            queue_wait_duration: max(acc.queue_wait_duration, entered - sent),
            barrier_duration: max(acc.barrier_duration, stop - entered)
        }

      _ ->
        %{acc | queue_wait_duration: max(acc.queue_wait_duration, finished - sent)}
    end
  end
end
