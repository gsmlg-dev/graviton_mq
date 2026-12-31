Code.require_file("histogram.exs", __DIR__)
Code.require_file("timeline.exs", __DIR__)

defmodule GravitonMQBench.Observation do
  @moduledoc false
  alias GravitonMQ.AMQP10.Outcome
  alias GravitonMQBench.{Histogram, Timeline}

  @events [
    [:graviton_mq, :amqp10, :status_query],
    [:graviton_mq, :amqp10, :stage],
    [:graviton_mq, :amqp10, :queue],
    [:graviton_mq, :wal, :sync],
    [:graviton_mq, :wal, :append],
    [:graviton_mq, :wal, :compact]
  ]

  def start(timeline \\ nil) do
    table = :ets.new(__MODULE__, [:public, :set, write_concurrency: true])
    :ok = :telemetry.attach_many(__MODULE__, @events, &__MODULE__.observe/4, {table, timeline})
    table
  end

  # A peer detach can carry a definitive outcome before settlement. Retain
  # its classification while treating the whole operation as a failure.
  def publication_category({:error, {:outcome_known, outcome, _}}),
    do: publication_category({:ok, outcome})

  def publication_category({:ok, %Outcome.Released{}}), do: :released
  def publication_category({:ok, %Outcome.Rejected{}}), do: :rejected
  def publication_category({:ok, %Outcome.Modified{}}), do: :modified
  def publication_category({:unknown, _}), do: :unknown
  def publication_category(_), do: :publication_error

  def interval do
    case Integer.parse(System.get_env("GRAVITON_BENCH_STATUS_MS", "1000")) do
      {ms, ""} when ms == 0 or ms in 100..60_000 -> ms
      _ -> raise "GRAVITON_BENCH_STATUS_MS must be 0 or 100..60000"
    end
  end

  # Each next poll waits for the previous result. It cannot queue a burst
  # of retries while the manager, listener or queue owner is blocked.
  def poll(0, _read), do: nil

  def poll(ms, read) do
    owner = self()
    spawn(fn -> poll(ms, read, Process.monitor(owner)) end)
  end

  defp poll(ms, read, ref) do
    receive do
      {:DOWN, ^ref, _, _, _} -> :ok
    after
      ms ->
        read.()
        poll(ms, read, ref)
    end
  end

  def status(timeline, address, call, source \\ :foreground) do
    {elapsed, result, phases} = Timeline.measure_status(timeline, call)

    outcome =
      case result do
        {:ok, %{queues: %{^address => %{storage: :ready}}}} ->
          :ready

        {:ok, %{queues: %{^address => %{storage: :failed}}}} ->
          :storage_error

        {:ok, %{queues: %{^address => value}}} when value in [:unresponsive, :unavailable] ->
          value

        {:error, :timeout} ->
          :timeout

        _ ->
          :error
      end

    Timeline.status(timeline, elapsed, outcome, phases, source)
    result
  end

  # No hook on native runs. A positive delay blocks the WAL owner immediately
  # before each real file sync. Checkpoint and directory sync remain unchanged.
  def sync_delay_options(_table, 0), do: []

  def sync_delay_options(table, delay) when delay in 1..1000 do
    [
      fault_injector: fn
        :wal_sync, _ ->
          start = System.monotonic_time()
          Process.sleep(delay)
          duration(table, :injected_sync, System.monotonic_time() - start)
          :ok

        _, _ ->
          :ok
      end
    ]
  end

  def observe(event, m, meta, {table, timeline}) do
    if timeline, do: Timeline.observe(event, m, meta, timeline)
    observe(event, m, meta, table)
  end

  def observe([_, :amqp10, :stage], m, %{operation: op}, table)
      when op in [
             :claim,
             :claim_in_group,
             :claim_deferred,
             :settle,
             :credit,
             :transfer,
             :enqueue,
             :queue_deadline,
             :publication_recalled,
             :publication_abandoned,
             :group_commit,
             :adaptive_group,
             :claim_group_commit,
             :retire_group_commit,
             :mixed_group_commit,
             :publication_settle,
             :publication_retire,
             :publication_group_commit,
             :registration_group_commit,
             :publication_checkpoint,
             :publication_resume,
             :publication_activate,
             :publisher_schedule,
             :publisher_flow,
             :pump_ack,
             :capacity_rpc,
             :group_wait,
             :group_sync,
             :publisher_grant,
             :publisher_retry,
             :publisher_wait,
             :pump,
             :queue_status,
             :pump_status,
             :publisher_probe
           ] do
    duration(table, op, m.duration)

    case op do
      :group_commit -> record(table, :group_size, m.count)
      :adaptive_group -> record(table, :adaptive_group_size, m.count)
      :claim_group_commit -> record(table, :claim_group_size, m.count)
      :retire_group_commit -> record(table, :retire_group_size, m.count)
      :mixed_group_commit -> record(table, :mixed_group_size, m.count)
      :publication_group_commit -> record(table, :publication_group_size, m.count)
      :registration_group_commit -> record_bin(table, :registration_group_size, m.count)
      :pump -> record(table, :pump_size, m.count)
      :pump_status -> record(table, :pump_status_size, m.count)
      :queue_status -> record(table, :queue_status_waiters, m.count)
      :publisher_grant -> record(table, :publisher_grant_size, m.count)
      _ -> :ok
    end
  end

  def observe([_, :amqp10, :queue], m, _, table) do
    duration(table, :queue, m.duration)
    record(table, :ready_count, m.ready)
    record(table, :inflight_count, m.inflight)

    if Map.has_key?(m, :pending_publications),
      do: record(table, :pending_publications, m.pending_publications)
  end

  def observe([_, :wal, :sync], m, _, table) do
    duration(table, :wal_sync, m.duration)
    if Map.has_key?(m, :queue_duration), do: duration(table, :wal_wait, m.queue_duration)

    if Map.has_key?(m, :wal_sync_duration),
      do: duration(table, :wal_file_sync, m.wal_sync_duration)

    if Map.has_key?(m, :checkpoint_sync_duration),
      do: duration(table, :checkpoint_sync, m.checkpoint_sync_duration)

    if Map.has_key?(m, :directory_sync_duration),
      do: duration(table, :directory_sync, m.directory_sync_duration)

    record(table, :sync_requests, m.requests)
  end

  def observe([_, :wal, :append], m, _, table) do
    duration(table, :wal_append, m.duration)
    # Exact bins stay bounded by the 1,024-record append limit. Never
    # estimate write or record totals by summing rounded histogram bounds.
    record_bin(table, :append_records, m.records)
    if Map.has_key?(m, :write_calls), do: record_bin(table, :append_write_calls, m.write_calls)
  end

  def observe(_, _, _, _), do: :ok

  defp duration(table, name, native),
    do: record(table, "#{name}_us", System.convert_time_unit(native, :native, :microsecond))

  defp record(table, name, value), do: record_bin(table, name, Histogram.upper(value))

  defp record_bin(table, name, bin) do
    key = {name, bin}
    :ets.update_counter(table, key, {2, 1}, {key, 0})
  end

  # One snapshot after the queue drains avoids serializing distributions in
  # every STATUS response. Missing events are absent, never zero estimates.
  def snapshot(table) do
    :ets.tab2list(table)
    |> Enum.group_by(fn {{name, _}, _} -> name end, fn {{_, bin}, count} -> {bin, count} end)
    |> Map.new(fn {name, bins} ->
      summary = Histogram.summary(Map.new(bins))

      if name in [:append_records, :append_write_calls, :registration_group_size] do
        total = Enum.sum_by(bins, fn {value, count} -> value * count end)
        {name, Map.put(summary, :total, total)}
      else
        {name, summary}
      end
    end)
  end
end
