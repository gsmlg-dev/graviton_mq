Code.require_file("histogram.exs", __DIR__)

defmodule GravitonMQBench.Observation do
  @moduledoc false
  alias GravitonMQBench.Histogram

  @events [
    [:graviton_mq, :amqp10, :stage],
    [:graviton_mq, :amqp10, :queue],
    [:graviton_mq, :wal, :sync],
    [:graviton_mq, :wal, :append]
  ]

  def start do
    table = :ets.new(__MODULE__, [:public, :set, write_concurrency: true])
    :ok = :telemetry.attach_many(__MODULE__, @events, &__MODULE__.observe/4, table)
    table
  end

  def observe([_, :amqp10, :stage], m, %{operation: op}, table)
      when op in [
             :claim,
             :settle,
             :credit,
             :transfer,
             :enqueue,
             :group_commit,
             :claim_group_commit,
             :retire_group_commit,
             :mixed_group_commit,
             :publication_settle,
             :publication_retire,
             :publication_group_commit,
             :publication_checkpoint,
             :publication_resume,
             :publication_activate,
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
      :claim_group_commit -> record(table, :claim_group_size, m.count)
      :retire_group_commit -> record(table, :retire_group_size, m.count)
      :mixed_group_commit -> record(table, :mixed_group_size, m.count)
      :publication_group_commit -> record(table, :publication_group_size, m.count)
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
    record(table, :append_records, m.records)
  end

  def observe(_, _, _, _), do: :ok

  defp duration(table, name, native),
    do: record(table, "#{name}_us", System.convert_time_unit(native, :native, :microsecond))

  defp record(table, name, value) do
    key = {name, Histogram.upper(value)}
    :ets.update_counter(table, key, {2, 1}, {key, 0})
  end

  # One snapshot after the queue drains avoids serializing distributions in
  # every STATUS response. Missing events are absent, never zero estimates.
  def snapshot(table) do
    :ets.tab2list(table)
    |> Enum.group_by(fn {{name, _}, _} -> name end, fn {{_, bin}, count} -> {bin, count} end)
    |> Map.new(fn {name, bins} -> {name, Histogram.summary(Map.new(bins))} end)
  end
end
