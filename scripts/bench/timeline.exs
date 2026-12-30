defmodule GravitonMQBench.Timeline do
  @moduledoc false
  # One probe per VM, independent of the worker and broker mailboxes. Align
  # completion times once to the host clock. Durations always use monotonic time.
  @tick_ms 100
  @seconds 24
  @recent 8
  @status_keys [
    ready: :status_ready,
    unresponsive: :status_unresponsive,
    unavailable: :status_unavailable,
    timeout: :status_timeout,
    error: :status_error,
    storage_error: :status_storage_error
  ]
  @stages [:queue_deadline, :publication_recalled, :publication_abandoned]

  def start do
    owner = self()
    table = :ets.new(__MODULE__, [:public, :set])
    origin = System.monotonic_time(:microsecond)
    t = %{table: table, origin: origin, unix: System.os_time(:microsecond)}
    timer = spawn(fn -> tick(t, Process.monitor(owner), origin) end)
    Map.put(t, :timer, timer)
  end

  def stop(t) do
    ref = Process.monitor(t.timer)
    Process.exit(t.timer, :kill)

    receive do
      {:DOWN, ^ref, _, _, _} -> :ok
    end

    :ets.delete(t.table)
    :ok
  end

  def now_unix_us(t), do: t.unix + (System.monotonic_time(:microsecond) - t.origin)

  defp tick(t, monitor, prev) do
    receive do
      {:DOWN, ^monitor, _, _, _} -> :ok
    after
      @tick_ms ->
        now = System.monotonic_time(:microsecond)
        lag = max(0, now - prev - @tick_ms * 1000)
        count(t, :heartbeat_count)
        peak(t, :heartbeat_lag, now, lag, %{})
        tick(t, monitor, now)
    end
  end

  def observe([:graviton_mq, :amqp10, :stage], %{duration: d}, %{operation: op}, t)
      when op in @stages and is_integer(d) and d >= 0 do
    recent(t, op, %{kind: op, duration_us: us(d)})
  end

  def observe([:graviton_mq, :wal, op], %{duration: d} = m, %{mode: mode, status: status}, t)
      when op in [:sync, :append, :compact] and mode in [:events, :opaque] and
             status in [:ok, :unknown_outcome, :error] and is_integer(d) and d >= 0 do
    kind =
      case op do
        :sync -> :wal_sync
        :append -> :wal_append
        :compact -> :wal_compact
      end

    now = System.monotonic_time(:microsecond)
    key = {kind, mode}
    duration = us(d)

    fields = fn ->
      Enum.reduce(
        [
          queue_duration: :wait_us,
          wal_sync_duration: :file_us,
          checkpoint_sync_duration: :checkpoint_us,
          directory_sync_duration: :directory_us
        ],
        %{mode: mode, status: status},
        fn {field, name}, row ->
          case Map.get(m, field) do
            n when is_integer(n) and n >= 0 -> Map.put(row, name, us(n))
            _ -> row
          end
        end
      )
    end

    peak(t, key, now, duration, fields)

    if status != :ok do
      recent(
        t,
        {:wal_error, mode},
        Map.merge(fields.(), %{kind: kind, duration_us: duration}),
        now
      )
    end
  end

  def observe(_, _, _, _), do: :ok

  def status(t, elapsed_us, outcome)
      when outcome in [:ready, :unresponsive, :unavailable, :timeout, :error, :storage_error] and
             is_integer(elapsed_us) and elapsed_us >= 0 do
    now = System.monotonic_time(:microsecond)
    count(t, @status_keys[outcome])
    if elapsed_us > 750_000, do: count(t, :status_over_750ms)
    peak(t, :amqp_status, now, elapsed_us, %{status: outcome})

    if outcome != :ready or elapsed_us > 750_000 do
      recent(
        t,
        :status_miss,
        %{kind: :amqp_status, duration_us: elapsed_us, status: outcome},
        now
      )
    end

    :ok
  end

  defp us(n), do: System.convert_time_unit(n, :native, :microsecond)
  defp count(t, key), do: :ets.update_counter(t.table, key, {2, 1}, {key, 0})

  defp recent(t, key, item, now \\ System.monotonic_time(:microsecond)) do
    index = count(t, key)
    :ets.insert(t.table, {{:recent, key, rem(index, @recent)}, {index, now}, item})
    :ok
  end

  # Bounded per-source slots plus the all-run maximum. A hot WAL must never
  # evict status or deadline evidence. Compare before constructing the row.
  defp peak(t, key, now, duration, fields) do
    second = div(now - t.origin, 1_000_000)
    slot = {:second, key, rem(second, @seconds)}
    save_max(t, slot, {second, duration}, now, fields)
    save_max(t, {:max, key}, {0, duration}, now, fields)
  end

  defp save_max(t, slot, rank, now, fields) do
    case :ets.lookup_element(t.table, slot, 2, nil) do
      old when is_tuple(old) and old >= rank ->
        :ok

      old ->
        row = {slot, rank, {now, if(is_function(fields), do: fields.(), else: fields)}}

        saved =
          if old == nil,
            do: :ets.insert_new(t.table, row),
            else: :ets.select_replace(t.table, [{{slot, old, :_}, [], [{:const, row}]}]) == 1

        unless saved, do: save_max(t, slot, rank, now, fields)
    end
  end

  def snapshot(t) do
    rows = :ets.tab2list(t.table)
    now = System.monotonic_time(:microsecond)
    first = div(now - t.origin, 1_000_000) - @seconds + 1
    counts = for {k, n} <- rows, into: %{}, do: {k, n}
    maxima = for {{:max, k}, {_, d}, _} <- rows, into: %{}, do: {k, d}
    statuses = Map.new(@status_keys, fn {_, key} -> {key, Map.get(counts, key, 0)} end)

    events =
      rows
      |> Enum.flat_map(fn
        {{:recent, _, _}, {_, at}, item} ->
          [{at, item}]

        {{:second, key, _}, {s, d}, {at, fields}} when s >= first ->
          [{at, event(key, d, fields)}]

        {{:max, key}, {_, d}, {at, fields}} ->
          [{at, event(key, d, fields)}]

        _ ->
          []
      end)
      |> Enum.uniq()
      |> Enum.sort()
      |> Enum.map(fn {at, item} -> Map.put(item, :at_unix_us, t.unix + (at - t.origin)) end)

    Map.merge(statuses, %{
      start_unix_us: t.unix,
      elapsed_us: now - t.origin,
      events: events,
      heartbeat_count: Map.get(counts, :heartbeat_count, 0),
      heartbeat_max_lag_us: Map.get(maxima, :heartbeat_lag, 0),
      status_count: Enum.sum(Map.values(statuses)),
      status_max_us: Map.get(maxima, :amqp_status, 0),
      status_over_750ms: Map.get(counts, :status_over_750ms, 0)
    })
  end

  defp event({kind, _mode}, d, fields), do: event(kind, d, fields)
  defp event(kind, d, fields), do: Map.merge(fields, %{kind: kind, duration_us: d})
end
