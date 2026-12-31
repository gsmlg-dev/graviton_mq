defmodule GravitonMQ.Client.AMQP10.PublicationWindow do
  @moduledoc false

  alias GravitonMQ.AMQP10.Endpoint
  alias GravitonMQ.AMQP10.Outcome.Accepted

  # No payloads, tags, recovery IDs or callers. One trace per live operation,
  # one clock per blocked Link, one small history per active sender.
  defstruct links: %{}, traces: %{}, waiting: %{}

  @empty %{pending: 0, queued: 0, refusals: 0, last: nil, interval: nil}
  @durations %{fifo: 0, credit: 0, session: 0, writer: 0}
  @lookahead_us 10_000

  def full?(%{config: %{publication_window: :default}}, _, _), do: false

  def full?(state, {sid, link} = key, now) do
    case state.window.links[key] do
      %{pending: n} = history when n > 0 ->
        capacity = Endpoint.publication_capacity(state.endpoint, sid, link)
        capacity != nil and n >= limit(state.config.publication_window, history, capacity, now)

      _ ->
        false
    end
  end

  defp limit(:default, _, _, _), do: nil
  defp limit({:fixed, k}, _, _, _), do: k

  defp limit({:adaptive, k}, history, capacity, now) do
    # Count available new starts, never retract existing operations. Permit
    # one queued send on an idle Link so a future Flow can wake the sender.
    # Recent fast completions can bridge one credit replenishment gap.
    frames = min(capacity.session_frames, capacity.writer_frames)

    extra =
      if frames > 0 and capacity.credit == 0 and history.interval != nil and
           history.interval <= @lookahead_us and us(now - history.last) <= @lookahead_us,
         do: 1,
         else: 0

    emitted = history.pending - history.queued
    min(k, max(1, emitted + min(frames, capacity.credit) + extra))
  end

  def status(state, {sid, link} = key, now) do
    case Endpoint.publication_capacity(state.endpoint, sid, link) do
      nil ->
        {:error, :unknown_sender}

      capacity ->
        history = Map.get(state.window.links, key, @empty)

        oldest =
          Enum.reduce(state.window.traces, now, fn
            {_, %{key: ^key, admitted: time}}, min_time -> min(time, min_time)
            _, min_time -> min_time
          end)

        {age, reason} =
          case state.window.waiting[key] do
            nil ->
              {0, nil}

            queue ->
              trace = Map.fetch!(state.window.traces, :queue.head(queue))
              {us(now - trace.admitted), trace.reason}
          end

        setting = state.config.publication_window

        {:ok,
         Map.merge(capacity, %{
           setting: setting,
           window: limit(setting, history, capacity, now),
           pending: history.pending,
           queued: history.queued,
           unsettled: history.pending - history.queued,
           refusals: history.refusals,
           oldest_pending_us: us(now - oldest),
           oldest_wait_us: age,
           waiting_on: reason,
           completion_interval_us: history.interval
         })}
    end
  end

  def refused(window, key) do
    update_in(window.links[key], fn h ->
      history = h || @empty
      %{history | refusals: history.refusals + 1}
    end)
  end

  def admit(window, key, ref, submitted, now) do
    history = Map.get(window.links, key, @empty)
    queue = Map.get(window.waiting, key, :queue.new())
    reason = if history.queued == 0, do: :writer, else: :fifo

    trace = %{
      key: key,
      submitted: submitted,
      admitted: now,
      first: nil,
      reason: reason,
      since: now,
      times: @durations
    }

    history = %{history | pending: history.pending + 1, queued: history.queued + 1}

    %{
      window
      | links: Map.put(window.links, key, history),
        traces: Map.put(window.traces, ref, trace),
        waiting: Map.put(window.waiting, key, :queue.in(ref, queue))
    }
  end

  # After each batch of effects and on later write receipts, charge only the
  # head. Later sends accrue FIFO time lazily until promotion or cancellation.
  def refresh(window, endpoint, now) do
    Enum.reduce(window.waiting, window, fn {{sid, link}, queue}, acc ->
      ref = :queue.head(queue)
      trace = Map.fetch!(acc.traces, ref)

      reason =
        case Endpoint.publication_capacity(endpoint, sid, link) do
          %{credit: 0} -> :credit
          %{session_frames: 0} -> :session
          _ -> :writer
        end

      if trace.reason == reason do
        acc
      else
        put_in(acc.traces[ref], %{tick(trace, now) | reason: reason})
      end
    end)
  end

  def transfer(window, ref, now) do
    case window.traces[ref] do
      %{first: nil} = trace ->
        window = dequeue(window, trace.key, ref, now)
        put_in(window.traces[ref], %{tick(trace, now) | first: now})

      _ ->
        window
    end
  end

  def finish(window, ref, result, now) do
    case Map.pop(window.traces, ref) do
      {nil, _} ->
        {window, nil}

      {trace, traces} ->
        window = %{window | traces: traces}

        {window, trace} =
          if trace.first do
            {window, trace}
          else
            {dequeue(window, trace.key, ref, now), tick(trace, now)}
          end

        outcome = outcome(result)
        key = trace.key
        history = Map.fetch!(window.links, key)
        history = pace(%{history | pending: history.pending - 1}, outcome, now)
        first = trace.first || now

        measurements = %{
          count: 1,
          duration: now - trace.submitted,
          admission_duration: trace.admitted - trace.submitted,
          queue_duration: first - trace.admitted,
          fifo_duration: trace.times.fifo,
          credit_duration: trace.times.credit,
          session_duration: trace.times.session,
          writer_duration: trace.times.writer,
          settlement_duration: now - first
        }

        {put_in(window.links[key], history), {measurements, %{outcome: outcome}}}
    end
  end

  defp dequeue(window, key, ref, now) do
    queue = Map.fetch!(window.waiting, key)
    window = update_in(window.links[key].queued, &(&1 - 1))

    if :queue.head(queue) == ref do
      rest = :queue.tail(queue)

      if :queue.is_empty(rest) do
        %{window | waiting: Map.delete(window.waiting, key)}
      else
        next = :queue.head(rest)
        window = put_in(window.waiting[key], rest)
        update_in(window.traces[next], fn trace -> %{tick(trace, now) | reason: :writer} end)
      end
    else
      # A non-head timeout cannot release the current head.
      put_in(window.waiting[key], :queue.delete(ref, queue))
    end
  end

  defp tick(trace, now) do
    times = Map.update!(trace.times, trace.reason, &(&1 + now - trace.since))
    %{trace | times: times, since: now}
  end

  defp outcome({:ok, %Accepted{}}), do: :accepted
  defp outcome({:ok, _}), do: :other
  defp outcome({:unknown, _}), do: :unknown
  defp outcome(_), do: :error

  defp pace(%{last: nil} = history, :accepted, now), do: %{history | last: now}

  defp pace(history, :accepted, now) do
    gap = us(now - history.last)
    average = if history.interval, do: div(history.interval * 7 + gap, 8), else: gap
    %{history | last: now, interval: average}
  end

  defp pace(history, _, _), do: %{history | last: nil, interval: nil}

  defp us(native), do: System.convert_time_unit(native, :native, :microsecond)

  def forget(window, {:session, sid, {kind, link, _}})
      when kind in [:detached, :suspended, :refused] do
    %{window | links: Map.delete(window.links, {sid, link})}
  end

  def forget(window, {kind, sid, _}) when kind in [:session_ended, :session_error] do
    %{window | links: Map.reject(window.links, fn {{id, _}, _} -> id == sid end)}
  end

  def forget(window, _), do: window
end
