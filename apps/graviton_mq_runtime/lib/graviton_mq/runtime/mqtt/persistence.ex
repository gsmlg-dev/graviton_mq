defmodule GravitonMQ.Runtime.MQTT.Persistence do
  @moduledoc false
  # Each changed projection is a full snapshot. Install it once, either as
  # an append or as the base of a new generation of the same opaque WAL.
  alias GravitonMQ.Core.{CheckpointCodec, CommitRef}
  alias GravitonMQ.MQTT.Broker.Checkpoint
  alias GravitonMQ.Storage.WAL

  @record "mqtt-broker-snapshot/v1"

  def open(nil, machine, _now, _wall), do: {:ok, nil, machine}

  def open(config, machine, now, wall) do
    options = [
      path: config.directory,
      stream_id: config.stream_id,
      mode: :opaque,
      max_record_bytes: config.max_snapshot_bytes + 64,
      max_log_bytes: config.max_log_bytes,
      on_event: &GravitonMQ.Runtime.Telemetry.wal/3,
      fault_injector: config.fault_injector
    ]

    case WAL.start_link(options) do
      {:ok, owner} ->
        case recover(owner, config, machine, now, wall) do
          {:ok, persistence, machine} ->
            {:ok, persistence, machine}

          {:error, reason} ->
            WAL.close(owner)
            {:error, reason}
        end

      {:error, reason} ->
        {:error, {:mqtt_persistence_open, reason}}
    end
  end

  defp recover(owner, config, template, now, wall) do
    with {:ok, latest} <-
           WAL.fold_records(owner, :origin, nil, fn
             _reference, @record, bytes, _previous -> {:cont, bytes}
             _reference, _type, _bytes, _previous -> {:error, :checkpoint_record_type}
           end),
         {:ok, machine} <- restore(latest, template, config, now, wall),
         {:ok, usage} <- WAL.usage(owner) do
      persistence = %{
        owner: owner,
        config: config,
        saved: nil,
        usage: usage,
        durable: nil,
        max_bytes: snapshot_capacity(config)
      }

      # Rebase offline deadlines and migrate old snapshots before writing.
      # A full log can be replaced directly with this recovered projection.
      case commit(persistence, machine, now, wall) do
        {:ok, persistence} -> {:ok, persistence, machine}
        {:error, reason} -> {:error, {:mqtt_persistence_recovery, reason}}
      end
    end
  end

  defp restore(nil, template, _config, _now, _wall), do: {:ok, template}

  defp restore(bytes, template, config, now, wall) do
    # Load the role's closed schema atom set before safe ETF decoding in a new VM.
    # Unknown atoms in data are still rejected; decoding never creates atoms.
    with true <- Code.ensure_loaded?(Checkpoint),
         {:ok, snapshot} <- CheckpointCodec.decode(bytes, codec_options(config)),
         {:ok, machine} <- Checkpoint.restore(template, snapshot, now, wall) do
      {:ok, machine}
    else
      false -> {:error, :checkpoint_schema_unavailable}
      error -> error
    end
  end

  def commit(nil, _machine, _now, _wall), do: {:ok, nil}

  def commit(persistence, machine, now, wall) do
    case Checkpoint.prepare(machine, now, wall, persistence.saved, persistence.max_bytes) do
      :unchanged -> {:ok, persistence}
      {:ok, saved, bytes} -> persist(persistence, saved, bytes)
      {:error, _} -> {:error, :persistence_failed}
    end
  catch
    :exit, _ -> {:error, :unknown_outcome}
  end

  # The compacted header is larger than the original header. Every newly
  # admitted snapshot must fit in a generation of its own after recovery.
  defp snapshot_capacity(config) do
    {:ok, framing} = WAL.Codec.measure({@record, <<>>}, :opaque, config.max_snapshot_bytes + 64)
    header = WAL.Codec.compacted_header_size(config.stream_id)
    min(config.max_snapshot_bytes, config.max_log_bytes - header - framing)
  end

  # This broker is the sole writer. Start with the recovered WAL offsets and
  # advance by the codec's exact frame size only after a successful barrier.
  # The WAL still checks physical capacity and synchronizes the checkpoint.
  # Neither the previous encoded binary nor a usage call per write is needed.
  defp persist(%{usage: usage, config: config} = persistence, saved, bytes) do
    stream = config.stream_id
    record = {@record, bytes}

    with {:ok, size} <- WAL.Codec.measure(record, :opaque, config.max_snapshot_bytes + 64),
         {:ok, %CommitRef{stream_id: ^stream} = durable, usage} <-
           write_snapshot(persistence.owner, record, size, stream, usage) do
      {:ok, %{persistence | saved: saved, durable: durable, usage: usage}}
    else
      {:error, reason} -> {:error, failure(reason)}
      _ -> {:error, :unknown_outcome}
    end
  end

  defp write_snapshot(owner, record, size, stream, usage) do
    projected = usage.bytes + size

    if projected > usage.limit or
         (projected >= div(usage.limit, 2) and projected >= 2 * usage.base_bytes) do
      # The old generation stays authoritative until the checkpoint switch.
      # Do not append and sync the very same snapshot before switching.
      base = WAL.Codec.compacted_header_size(stream) + size

      with {:ok, durable} <- WAL.compact_records(owner, [record]),
           do: {:ok, durable, %{usage | bytes: base, base_bytes: base}}
    else
      with {:ok, durable} <- WAL.commit_records(owner, [record]),
           do: {:ok, durable, %{usage | bytes: projected}}
    end
  end

  defp failure(:unknown_outcome), do: :unknown_outcome
  defp failure({:io, _, _}), do: :unknown_outcome
  defp failure({:unknown_outcome, _, _}), do: :unknown_outcome
  defp failure({:poisoned, _}), do: :unknown_outcome
  defp failure(_), do: :persistence_failed

  def close(nil), do: :ok

  def close(persistence) do
    if Process.alive?(persistence.owner), do: WAL.close(persistence.owner), else: :ok
  catch
    :exit, _ -> :ok
  end

  defp codec_options(config), do: [max_bytes: config.max_snapshot_bytes, max_items: 500_000]
end
