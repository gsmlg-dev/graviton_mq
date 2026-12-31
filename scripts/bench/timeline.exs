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
  @query_times [
    duration: :query_us,
    manager_duration: :manager_us,
    submission_duration: :submission_us,
    collection_duration: :collection_us,
    queue_wait_duration: :queue_wait_us,
    barrier_duration: :barrier_us
  ]
  @query_counts [:queries, :started, :completed, :unresponsive]
  @query_fields Keyword.keys(@query_times) ++ @query_counts
  @maxima [
    manager_us: :status_manager_max_us,
    submission_us: :status_submission_max_us,
    collection_us: :status_collection_max_us,
    queue_wait_us: :status_queue_wait_max_us,
    barrier_us: :status_barrier_max_us
  ]

  def start do
    owner = self()
    table = :ets.new(__MODULE__, [:public, :set])
    statuses = Map.new(@status_keys, fn {_, key} -> {key, 0} end)

    :ets.insert(
      table,
      {:statuses,
       Map.merge(statuses, %{
         status_count: 0,
         status_max_us: 0,
         status_over_750ms: 0,
         status_periodic_count: 0,
         status_query_count: 0
       })}
    )

    origin = System.monotonic_time(:microsecond)
    t = %{table: table, origin: origin, unix: System.os_time(:microsecond)}
    timer = spawn(fn -> tick(t, Process.monitor(owner), origin) end)
    Map.put(t, :timer, timer)
  end

  def stop(t) do
    stop_heartbeat(t)
    :ets.delete(t.table)
    :ok
  end

  def stop_heartbeat(t) do
    ref = Process.monitor(t.timer)
    Process.exit(t.timer, :kill)

    receive do
      {:DOWN, ^ref, _, _, _} -> :ok
    end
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

  # The runtime emits this synchronously in the caller. Match the enclosing
  # probe, never the most recent event from some other caller or a health check.
  def observe([:graviton_mq, :amqp10, :status_query], m, _meta, t) do
    if Enum.all?(@query_fields, fn k -> is_integer(m[k]) and m[k] >= 0 end) do
      fields =
        Enum.reduce(@query_times, Map.take(m, @query_counts), fn {key, name}, fields ->
          Map.put(fields, name, us(m[key]))
        end)

      :ets.update_element(t.table, {:query, self()}, {2, fields})
    end

    :ok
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
    if op == :sync and mode == :events, do: count(t, :syncs)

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

  def measure_status(nil, call) do
    {elapsed, result} = :timer.tc(call)
    {elapsed, result, %{}}
  end

  def measure_status(t, call) do
    :ets.insert(t.table, {{:query, self()}, %{}})
    before = :ets.lookup_element(t.table, :syncs, 2, 0)
    {elapsed, result} = :timer.tc(call)
    syncs = :ets.lookup_element(t.table, :syncs, 2, 0) - before
    fields = :ets.lookup_element(t.table, {:query, self()}, 2)
    {elapsed, result, Map.put(fields, :wal_syncs, syncs)}
  after
    :ets.delete(t.table, {:query, self()})
  end

  def status(t, elapsed_us, outcome, fields \\ %{}, source \\ :foreground)
      when outcome in [:ready, :unresponsive, :unavailable, :timeout, :error, :storage_error] and
             is_integer(elapsed_us) and elapsed_us >= 0 and source in [:foreground, :periodic] do
    now = System.monotonic_time(:microsecond)
    fields = Map.merge(fields, %{status: outcome, source: source})
    record_status(t, elapsed_us, fields)
    peak(t, :amqp_status, now, elapsed_us, fields)

    if outcome != :ready or elapsed_us > 750_000 do
      recent(
        t,
        :status_miss,
        event(:amqp_status, elapsed_us, fields),
        now
      )
    end

    :ok
  end

  # Foreground and periodic probes can complete concurrently with a snapshot.
  # Publish the outcome, phase coverage and maxima in a single row.
  defp record_status(t, elapsed, fields) do
    old = :ets.lookup_element(t.table, :statuses, 2)
    outcome = @status_keys[fields.status]

    counts =
      %{
        old
        | status_count: old.status_count + 1,
          status_max_us: max(old.status_max_us, elapsed),
          status_over_750ms: old.status_over_750ms + if(elapsed > 750_000, do: 1, else: 0),
          status_periodic_count:
            old.status_periodic_count + if(fields.source == :periodic, do: 1, else: 0)
      }
      |> Map.update!(outcome, &(&1 + 1))
      |> record_phases(fields)

    if :ets.select_replace(t.table, [{{:statuses, old}, [], [{:const, {:statuses, counts}}]}]) ==
         0,
       do: record_status(t, elapsed, fields)
  end

  defp record_phases(counts, %{query_us: _} = fields) do
    counts = %{counts | status_query_count: counts.status_query_count + 1}

    Enum.reduce(@maxima, counts, fn {field, key}, acc ->
      Map.put(acc, key, max(Map.get(acc, key, 0), Map.fetch!(fields, field)))
    end)
  end

  defp record_phases(counts, _fields), do: counts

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

    Map.merge(counts.statuses, %{
      start_unix_us: t.unix,
      elapsed_us: now - t.origin,
      events: events,
      heartbeat_count: Map.get(counts, :heartbeat_count, 0),
      heartbeat_max_lag_us: Map.get(maxima, :heartbeat_lag, 0)
    })
  end

  defp event({kind, _mode}, d, fields), do: event(kind, d, fields)
  defp event(kind, d, fields), do: Map.merge(fields, %{kind: kind, duration_us: d})
end
