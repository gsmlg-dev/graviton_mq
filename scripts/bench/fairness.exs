Code.require_file("stats.exs", __DIR__)
Code.require_file("histogram.exs", __DIR__)

defmodule GravitonMQBench.Fairness do
  @moduledoc false
  alias GravitonMQBench.{Histogram, Stats}

  def options(options) do
    publishers = Keyword.get(options, :publishers, 64)
    durable = Keyword.get(options, :durable_target, false)
    window = Keyword.get(options, :publish_window, 1)
    consumers = Keyword.get(options, :consumers, 4)
    delay = Keyword.get(options, :slow_ms, 0)
    duration = Keyword.get(options, :duration, 15)
    credit = Keyword.get(options, :credit, 1)

    unless publishers in 1..64, do: raise("--publishers must be in 1..64")
    unless window in 1..16, do: raise("--publish-window must be in 1..16")
    if window > 1 and not durable, do: raise("--publish-window > 1 requires --durable-target")
    unless consumers in 1..16, do: raise("--consumers must be in 1..16")
    unless delay in 0..1000, do: raise("--slow-ms must be in 0..1000")
    unless duration in 1..86_400, do: raise("--duration must be in 1..86400 seconds")
    unless credit in 1..64, do: raise("--credit must be in 1..64")
    if consumers == 1 and delay > 0, do: raise("--slow-ms requires at least two receivers")
    if options[:memory_only], do: raise("fairness uses one local durable queue")

    %{
      ns: [publishers],
      durable_target: durable,
      publish_window: window,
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

  def collect(parent, publishers, consumers, ledger \\ %{}, rows \\ []) do
    receive do
      {:arrived, key} ->
        collect(parent, publishers, consumers, track(ledger, key, publishers), rows)

      {:report, row} when consumers == 1 ->
        send(parent, {:consumed, self(), {ledger, [row | rows]}})

      {:report, row} ->
        collect(parent, publishers, consumers - 1, ledger, [row | rows])

      :stop ->
        :ok
    end
  end

  def arrived(state, key, sent, at) do
    send(state.parent, {:arrived, key})
    sampled = Stats.in_window?(at, state.window_start, state.window_end)
    timed = Stats.in_window?(sent, state.window_start, state.window_end)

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

  def report(state) do
    %{
      index: state.index,
      slow_ms: state.slow_ms,
      total: state.total,
      arrival_tail_us: state.arrival_tail_us,
      in_window: state.in_window,
      unique_before_end: state.unique_before_end,
      completed: state.completed,
      e2e: state.e2e,
      max_gap_us: max(state.max_gap, state.window_end - state.last)
    }
  end

  # Publisher outcomes and receiver arrivals overlap. Only the time after
  # both observations can be attributed to the final settle and status wait.
  def drain(rows, publishers, elapsed) do
    accept = Enum.max(Enum.map(publishers, & &1.accept_tail_us))
    arrival = Enum.max(Enum.map(rows, & &1.arrival_tail_us))

    %{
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

  def summary(rows, publishers, ms) do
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

    %{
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
  end
end
