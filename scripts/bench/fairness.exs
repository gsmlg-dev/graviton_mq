Code.require_file("stats.exs", __DIR__)
Code.require_file("histogram.exs", __DIR__)

defmodule GravitonMQBench.TransferTiming do
  @moduledoc false
  alias GravitonMQBench.Histogram

  @transfer [:graviton_mq, :amqp10, :client_transfer]
  @publication [:graviton_mq, :amqp10, :client_publication]
  @durations [
    total_us: :duration,
    admission_us: :admission_duration,
    queue_us: :queue_duration,
    fifo_us: :fifo_duration,
    credit_us: :credit_duration,
    session_us: :session_duration,
    writer_us: :writer_duration,
    settlement_us: :settlement_duration
  ]
  @stages [
    pre_transfer_us: :pre,
    post_transfer_us: :post,
    admission_wait_us: :wait,
    admitted_to_transfer_us: :admitted
  ]

  def with_observer(version, run) do
    if Version.match?(version, ">= 0.10.0") do
      {:ok, _} = Application.ensure_all_started(:telemetry)
      table = :ets.new(__MODULE__, [:public, read_concurrency: true])
      publication? = Version.match?(version, ">= 0.17.0")
      events = if publication?, do: [@transfer, @publication], else: [@transfer]
      :ok = :telemetry.attach_many(__MODULE__, events, &__MODULE__.observe/4, table)

      try do
        run.({table, publication?})
      after
        :telemetry.detach(__MODULE__)
        :ets.delete(table)
      end
    else
      run.(nil)
    end
  end

  # One synchronous handler for all clients. Notifications and outcomes
  # from a given client arrive in send order at the same publisher worker.
  def observe(@transfer, %{monotonic_time: time, count: 1}, _metadata, table) do
    notify(
      table,
      {:bench_transfer, self(), System.convert_time_unit(time, :native, :microsecond)}
    )
  end

  def observe(@publication, %{count: 1} = times, %{outcome: :accepted}, table),
    do: notify(table, {:bench_publication, self(), times})

  # Preserve the original error classification on a failed operation.
  def observe(@publication, _, _, _), do: :ok

  defp notify(table, event) do
    case :ets.lookup(table, self()) do
      [{_, worker}] -> send(worker, event)
      [] -> :ok
    end
  end

  def register(nil, _client), do: nil

  def register({table, publication?}, client) do
    true = :ets.insert_new(table, {client, self()})

    %{
      waiting: :queue.new(),
      sent: %{},
      pre: %{},
      post: %{},
      wait: %{},
      admitted: %{},
      publication: if(publication?, do: Map.new(@durations, fn {key, _} -> {key, %{}} end))
    }
  end

  # Client events contain no identifiers. Aggregate the whole run, including
  # warmup and drain, separately from the measured-start Transfer samples.
  def publication(timing, times) do
    histograms =
      Enum.reduce(@durations, timing.publication, fn {key, measurement}, acc ->
        us = System.convert_time_unit(Map.fetch!(times, measurement), :native, :microsecond)
        Map.update!(acc, key, &Histogram.add(&1, us))
      end)

    %{timing | publication: histograms}
  end

  # Only admitted operations have a ref and produce a Transfer. One FIFO
  # sender Link per client, no retries after admission. The worker reads
  # its mailbox only after recording the ref, even on an immediate Transfer.
  def enqueue(nil, _ref), do: nil
  def enqueue(timing, ref), do: %{timing | waiting: :queue.in(ref, timing.waiting)}

  def transfer(timing, at) do
    case :queue.out(timing.waiting) do
      {{:value, ref}, waiting} ->
        %{timing | waiting: waiting, sent: Map.put(timing.sent, ref, at)}

      {:empty, _} ->
        raise "unexpected first Transfer"
    end
  end

  def complete(timing, ref, started, finished, window_start),
    do: complete(timing, ref, started, started, finished, window_start)

  def complete(nil, _ref, _started, _admitted, _finished, _window_start), do: nil

  def complete(timing, ref, started, admitted, finished, window_start) do
    {at, sent} = Map.pop(timing.sent, ref)

    unless at && started <= admitted && admitted <= at && at <= finished,
      do: raise("missing or invalid Transfer timestamp")

    if started >= window_start do
      %{
        timing
        | sent: sent,
          wait: Histogram.add(timing.wait, admitted - started),
          admitted: Histogram.add(timing.admitted, at - admitted),
          pre: Histogram.add(timing.pre, at - started),
          post: Histogram.add(timing.post, finished - at)
      }
    else
      %{timing | sent: sent}
    end
  end

  def summary(publishers) do
    if Enum.any?(publishers, &Map.get(&1, :timing)) do
      Enum.each(publishers, fn row ->
        timing = row.timing

        unless :queue.is_empty(timing.waiting) and map_size(timing.sent) == 0 and
                 Enum.all?(@stages, fn {_, key} -> count(timing[key]) == row.offered end) do
          raise "publisher #{row.index} Transfer samples do not match measured starts"
        end

        if timing.publication &&
             Enum.any?(timing.publication, fn {_, bins} -> count(bins) != row.count end) do
          raise "publisher #{row.index} client publication samples do not match total sends"
        end
      end)

      stages = Map.new(@stages, fn {key, field} -> {key, merge(publishers, [field])} end)

      if hd(publishers).timing.publication do
        client =
          Map.new(@durations, fn {key, _} -> {key, merge(publishers, [:publication, key])} end)

        Map.put(stages, :client_publication, client)
      else
        stages
      end
    else
      %{}
    end
  end

  defp count(bins), do: Enum.sum(Map.values(bins))

  defp merge(publishers, path) do
    publishers
    |> Enum.reduce(%{}, &Histogram.merge(get_in(&1.timing, path), &2))
    |> Histogram.summary()
  end
end

defmodule GravitonMQBench.Fairness do
  @moduledoc false
  alias GravitonMQBench.{Histogram, Stats, TransferTiming}

  def options(options) do
    publishers = Keyword.get(options, :publishers, 64)
    durable = Keyword.get(options, :durable_target, false)
    adaptive = Keyword.get(options, :adaptive, false)
    window = Keyword.get(options, :publish_window, 1)
    timeout = Keyword.get(options, :publish_timeout, 60)
    sync_delay = Keyword.get(options, :sync_delay_ms, 0)
    consumers = Keyword.get(options, :consumers, 4)
    delay = Keyword.get(options, :slow_ms, 0)
    duration = Keyword.get(options, :duration, 15)
    credit = Keyword.get(options, :credit, 1)

    unless publishers in 1..64, do: raise("--publishers must be in 1..64")
    unless window in 1..16, do: raise("--publish-window must be in 1..16")
    if adaptive and not durable, do: raise("--adaptive requires --durable-target")
    if window > 1 and not durable, do: raise("--publish-window > 1 requires --durable-target")
    unless timeout in 1..3_600, do: raise("--publish-timeout must be in 1..3600 seconds")

    if Keyword.has_key?(options, :publish_timeout) and not durable,
      do: raise("--publish-timeout requires --durable-target")

    unless sync_delay in 0..1000, do: raise("--sync-delay-ms must be in 0..1000")

    if Keyword.has_key?(options, :sync_delay_ms) and not durable,
      do: raise("--sync-delay-ms requires --durable-target")

    unless consumers in 1..16, do: raise("--consumers must be in 1..16")
    unless delay in 0..1000, do: raise("--slow-ms must be in 0..1000")
    unless duration in 1..86_400, do: raise("--duration must be in 1..86400 seconds")
    unless credit in 1..64, do: raise("--credit must be in 1..64")
    if consumers == 1 and delay > 0, do: raise("--slow-ms requires at least two receivers")
    if options[:memory_only], do: raise("fairness uses one local durable queue")

    %{
      ns: [publishers],
      durable_target: durable,
      adaptive: adaptive,
      publish_window: window,
      publish_timeout_ms: timeout * 1000,
      sync_delay_ms: sync_delay,
      consumers: consumers,
      slow_ms: delay,
      credit: credit,
      measure_ms: duration * 1000
    }
  end

  # Keep the publishers attached through drain. Otherwise removing a lease
  # during teardown can discard an unretired receipt and hide a missing ACK.
  def drained?(%{durable_target: true, ns: [n]}, %{
        "suspended_links" => 0,
        "queue" => %{
          "storage" => "ready",
          "messages" => 0,
          "inflight" => 0,
          "publishers" => n,
          "pending_publications" => 0
        }
      }),
      do: true

  def drained?(%{durable_target: false}, %{
        "queue" => %{"storage" => "ready", "messages" => 0, "inflight" => 0}
      }),
      do: true

  def drained?(_, _), do: false

  # 0.8.0 permits comparisons at window one but lacks these two stage events.
  def verify_receipts(%{durable_target: false}, _, _, _), do: :ok
  def verify_receipts(%{publish_window: 1}, "0.8.0", _, _), do: :ok

  def verify_receipts(_, _, expected, metrics) do
    settled = get_in(metrics, ["publication_settle_us", "count"])
    retired = get_in(metrics, ["publication_retire_us", "count"])

    if settled == expected and retired == expected do
      :ok
    else
      {:error,
       "expected #{expected} sender settlements and receipt retirements, " <>
         "observed #{inspect(settled)} and #{inspect(retired)}"}
    end
  end

  # One observer in the generator receives all {publisher, sequence} pairs
  # before each receiver's final report. An already contiguous prefix needs
  # only a counter. Retain gaps while a sleeping consumer holds earlier data.
  def track(ledger, {publisher, seq}, publishers)
      when publisher >= 0 and publisher < publishers and seq > 0 do
    {prefix, ahead} = Map.get(ledger, publisher, {0, MapSet.new()})

    cond do
      seq <= prefix or MapSet.member?(ahead, seq) ->
        raise "duplicate delivery #{inspect({publisher, seq})}"

      seq == prefix + 1 ->
        Map.put(ledger, publisher, advance(seq, ahead))

      MapSet.size(ahead) >= 16_384 ->
        raise "reorder buffer full for publisher #{publisher}"

      true ->
        Map.put(ledger, publisher, {prefix, MapSet.put(ahead, seq)})
    end
  end

  def track(_ledger, key, _publishers), do: raise("unexpected delivery #{inspect(key)}")

  defp advance(prefix, ahead) do
    if MapSet.member?(ahead, prefix + 1),
      do: advance(prefix + 1, MapSet.delete(ahead, prefix + 1)),
      else: {prefix, ahead}
  end

  def verify(counts, ledger) do
    Enum.each(counts, fn {publisher, count} ->
      {prefix, ahead} = Map.get(ledger, publisher, {0, MapSet.new()})

      unless count == prefix and MapSet.size(ahead) == 0 do
        raise "publisher #{publisher} expected 1..#{count}, contiguous #{prefix}, " <>
                "later deliveries #{MapSet.size(ahead)}"
      end
    end)
  end

  def collect(parent, publishers, consumers),
    do: collect(parent, publishers, consumers, %{}, %{}, [])

  defp collect(parent, publishers, consumers, ledger, e2e, rows) do
    receive do
      {:arrived, {index, _} = key, elapsed} ->
        ledger = track(ledger, key, publishers)

        e2e =
          if elapsed,
            do: Map.put(e2e, index, Histogram.add(Map.get(e2e, index, %{}), elapsed)),
            else: e2e

        collect(parent, publishers, consumers, ledger, e2e, rows)

      {:report, row} when consumers == 1 ->
        send(parent, {:consumed, self(), {ledger, e2e, [row | rows]}})

      {:report, row} ->
        collect(parent, publishers, consumers - 1, ledger, e2e, [row | rows])

      :stop ->
        :ok
    end
  end

  def arrived(state, key, sent, at) do
    sampled = Stats.in_window?(at, state.window_start, state.window_end)
    timed = Stats.in_window?(sent, state.window_start, state.window_end)
    send(state.parent, {:arrived, key, if(timed, do: at - sent)})

    %{
      state
      | total: state.total + 1,
        arrival_tail_us: max(0, at - state.window_end),
        in_window: state.in_window + if(sampled, do: 1, else: 0),
        unique_before_end: state.unique_before_end + if(at < state.window_end, do: 1, else: 0),
        e2e: if(timed, do: Histogram.add(state.e2e, at - sent), else: state.e2e),
        max_gap: if(sampled, do: max(state.max_gap, at - state.last), else: state.max_gap),
        last: if(sampled, do: at, else: state.last)
    }
  end

  # A completion at cutoff belongs to drain. A request started in the
  # measurement window still contributes to latency even if it drains late.
  def accepted(state, started, finished) do
    sampled = Stats.in_window?(finished, state.window_start, state.window_end)
    timed = Stats.in_window?(started, state.window_start, state.window_end)
    latency = finished - started
    # Integrate occupancy over just the measured interval. Include pending
    # warmup work and cap the contribution from requests still live at cutoff.
    overlap = min(finished, state.window_end) - max(started, state.window_start)

    %{
      state
      | accept_tail_us: max(0, finished - state.window_end),
        occupancy_us: state.occupancy_us + max(0, overlap),
        latency_us: state.latency_us + if(timed, do: latency, else: 0),
        measured: state.measured + if(sampled, do: 1, else: 0),
        completed_after_window:
          state.completed_after_window + if(finished >= state.window_end, do: 1, else: 0),
        samples: if(timed, do: Histogram.add(state.samples, latency), else: state.samples),
        max_gap: if(sampled, do: max(state.max_gap, finished - state.last), else: state.max_gap),
        last: if(sampled, do: finished, else: state.last)
    }
  end

  defp publisher_report(row, e2e, ms) do
    arrivals = Map.get(e2e, row.index, %{})

    unless Enum.sum(Map.values(row.samples)) == row.offered and
             Enum.sum(Map.values(arrivals)) == row.offered do
      raise "publisher #{row.index} latency samples do not match measured starts"
    end

    %{
      index: row.index,
      total: row.count,
      offered: row.offered,
      in_window: row.measured,
      rate: Stats.rate(row.measured, ms),
      mean_inflight: Float.round(row.occupancy_us / (ms * 1000), 4),
      mean_accept_us: mean_accept(row.latency_us, row.offered),
      max_gap_us: max(row.max_gap, row.window_end - row.last),
      completed_after_window: row.completed_after_window,
      accept_tail_us: row.accept_tail_us,
      accept_latency_us: Histogram.summary(row.samples),
      e2e_latency_us: Histogram.summary(arrivals)
    }
    |> Map.merge(admission_summary([row], ms))
    |> Map.merge(TransferTiming.summary([row]))
  end

  defp admission_summary([%{admission: _} | _] = publishers, ms) do
    %{
      submission_attempts: Enum.sum_by(publishers, & &1.admission.attempts),
      backpressure_count: Enum.sum_by(publishers, & &1.admission.rejections),
      deferred_submissions: Enum.sum_by(publishers, & &1.admission.deferred),
      # A timeout fails the whole run. Do not summarize partial results.
      admission_timeouts: 0,
      max_client_inflight: Enum.max(Enum.map(publishers, & &1.admission.peak)),
      mean_client_inflight:
        Float.round(Enum.sum_by(publishers, & &1.admission.occupancy_us) / (ms * 1000), 4)
    }
  end

  defp admission_summary(_, _), do: %{}

  defp mean_accept(_elapsed, 0), do: nil
  defp mean_accept(elapsed, n), do: Float.round(elapsed / n, 1)

  # Count warmup settlements as well so messages spanning cutoff can be
  # distinguished from those first seen during drain.
  def completed(state, at) do
    %{
      state
      | completed:
          state.completed +
            if(Stats.in_window?(at, state.window_start, state.window_end), do: 1, else: 0),
        completed_before_end:
          state.completed_before_end + if(at < state.window_end, do: 1, else: 0)
    }
  end

  def report(state) do
    %{
      index: state.index,
      slow_ms: state.slow_ms,
      total: state.total,
      arrival_tail_us: state.arrival_tail_us,
      in_window: state.in_window,
      unique_before_end: state.unique_before_end,
      completed: state.completed,
      completed_before_end: state.completed_before_end,
      e2e: state.e2e,
      max_gap_us: max(state.max_gap, state.window_end - state.last)
    }
  end

  # Publisher outcomes and receiver arrivals overlap. Only the time after
  # both observations can be attributed to the final settle and status wait.
  def drain(rows, publishers, elapsed) do
    accept = Enum.max(Enum.map(publishers, & &1.accept_tail_us))
    arrival = Enum.max(Enum.map(rows, & &1.arrival_tail_us))
    slow = for %{slow_ms: delay} = row <- rows, delay > 0, do: row

    %{
      slow_inflight_at_cutoff:
        Enum.sum_by(slow, &(&1.unique_before_end - &1.completed_before_end)),
      slow_arrivals_after_cutoff: Enum.sum_by(slow, &(&1.total - &1.unique_before_end)),
      last_accept_us: accept,
      last_arrival_us: arrival,
      arrival_after_accept_us: max(0, arrival - accept),
      settle_and_poll_us: max(0, elapsed - max(accept, arrival))
    }
  end

  def jain(values) do
    squares = Enum.sum_by(values, &(&1 * &1))
    if squares > 0, do: Float.round(Enum.sum(values) ** 2 / (length(values) * squares), 6)
  end

  def summary(rows, publishers, publisher_e2e, ms) do
    all = Enum.sort_by(rows, & &1.index)
    fast = Enum.filter(all, &(&1.slow_ms == 0))
    n = Enum.sum_by(all, & &1.in_window)
    e2e = Enum.reduce(all, %{}, &Histogram.merge(&1.e2e, &2))
    fast_e2e = Enum.reduce(fast, %{}, &Histogram.merge(&1.e2e, &2))
    accepted = Enum.reduce(publishers, %{}, &Histogram.merge(&1.samples, &2))

    rates = Enum.map(publishers, & &1.measured)
    if n == 0, do: raise("no consumer arrivals in sample window")
    if Enum.sum(rates) == 0, do: raise("no publisher completions in sample window")
    if map_size(accepted) == 0, do: raise("no publications started in sample window")
    if Enum.any?(fast, &(&1.in_window == 0)), do: raise("fast receiver made no progress")

    senders =
      publishers
      |> Enum.sort_by(& &1.index)
      |> Enum.map(&publisher_report(&1, publisher_e2e, ms))

    worst_p99 = for %{accept_latency_us: %{p99: p99}} <- senders, do: p99

    %{
      publishers: senders,
      publisher_max_gap_us: Enum.max(Enum.map(senders, & &1.max_gap_us)),
      publisher_max_p99_us: Enum.max(worst_p99),
      mean_inflight: Float.round(Enum.sum_by(publishers, & &1.occupancy_us) / (ms * 1000), 4),
      mean_accept_us:
        mean_accept(
          Enum.sum_by(publishers, & &1.latency_us),
          Enum.sum_by(publishers, & &1.offered)
        ),
      publisher_jain: jain(rates),
      publisher_min_rate: Stats.rate(Enum.min(rates), ms),
      idle_publishers: Enum.count(rates, &(&1 == 0)),
      jain: jain(Enum.map(all, & &1.in_window)),
      fast_jain: jain(Enum.map(fast, & &1.in_window)),
      fast_rate: Stats.rate(Enum.sum_by(fast, & &1.in_window), ms),
      fast_e2e_latency_us: Histogram.summary(fast_e2e),
      accept_latency_us: Histogram.summary(accepted),
      e2e_latency_us: Histogram.summary(e2e),
      receivers:
        Enum.map(all, fn row ->
          row
          |> Map.take([:index, :slow_ms, :total, :in_window, :completed, :max_gap_us])
          |> Map.put(:rate, Stats.rate(row.in_window, ms))
          |> Map.put(:e2e_latency_us, Histogram.summary(row.e2e))
        end)
    }
    |> Map.merge(admission_summary(publishers, ms))
    |> Map.merge(TransferTiming.summary(publishers))
  end
end
