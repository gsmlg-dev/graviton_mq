defmodule GravitonMQ.Runtime.Telemetry do
  @moduledoc """
  Broker observations. Durations are native time units. Metadata consists of
  bounded categories only. See docs/TELEMETRY.md for the event contract.
  """
  def wal(event, measurements, %{mode: mode, status: status})
      when event in [:sync, :append, :compact] and mode in [:events, :opaque] and
             status in [:ok, :error, :unknown_outcome] do
    :telemetry.execute(
      [:graviton_mq, :wal, event],
      Map.take(measurements, [
        :bytes,
        :duration,
        :records,
        :write_calls,
        :requests,
        :queue_duration,
        :wal_sync_duration,
        :checkpoint_sync_duration,
        :directory_sync_duration
      ]),
      %{mode: mode, status: status}
    )
  end

  def mqtt(step, state, started, count) do
    :telemetry.execute(
      [:graviton_mq, :mqtt, :transition],
      %{
        duration: System.monotonic_time() - started,
        count: count,
        connections: map_size(state.machine.connections),
        sessions: map_size(state.machine.sessions),
        prepared: map_size(state.machine.operations),
        writes: map_size(state.machine.writes)
      },
      %{
        operation: mqtt_op(step),
        storage: if(state.persistence, do: :durable, else: :memory),
        status: if(state.storage_failure, do: :error, else: :ok)
      }
    )
  end

  defp mqtt_op({:packet, _, _, %GravitonMQ.MQTT.Packet.Publish{qos: n}, _, _}) when n in 0..2,
    do: elem({:publish0, :publish1, :publish2}, n)

  defp mqtt_op({:packet, _, _, _, _, _}), do: :control

  defp mqtt_op(event)
       when is_tuple(event) and
              elem(event, 0) in [
                :connection_open,
                :connection_down,
                :protocol_error,
                :tick,
                :auth_result,
                :write_result,
                :host_operation
              ],
       do: elem(event, 0)

  defp mqtt_op(_), do: :other

  def stage(operation, started, count \\ 1),
    do: stage_span(operation, started, System.monotonic_time(), count)

  def stage_span(operation, started, finished, count)
      when operation in [
             :claim,
             :claim_in_group,
             :claim_deferred,
             :settle,
             :enqueue,
             :credit,
             :transfer,
             :group_commit,
             :adaptive_group,
             :claim_group_commit,
             :retire_group_commit,
             :mixed_group_commit,
             :publisher_wait,
             :publisher_schedule,
             :publisher_flow,
             :pump_ack,
             :capacity_rpc,
             :group_wait,
             :group_sync,
             :publisher_grant,
             :publisher_retry,
             :publication_settle,
             :publication_checkpoint,
             :publication_retire,
             :publication_group_commit,
             :registration_group_commit,
             :publication_resume,
             :publication_activate,
             :pump,
             :queue_status,
             :queue_deadline,
             :publication_recalled,
             :publication_abandoned,
             :pump_status,
             :publisher_probe
           ] do
    :telemetry.execute(
      [:graviton_mq, :amqp10, :stage],
      %{duration: finished - started, count: count},
      %{operation: operation}
    )
  end

  def amqp_status(status) do
    counts = %{
      connections: status.connections,
      links: status.links,
      suspended_links: status.suspended_links,
      waiting_publishers: status.waiting_publishers,
      publication_slots: status.publication_slots,
      deferred_publishers: status.deferred_publishers,
      operations: status.operations,
      queue_requests: status.queue_requests,
      queue_fences: status.queue_fences,
      queues: map_size(status.queues),
      unavailable: 0,
      unresponsive: 0,
      storage_failures: 0,
      publishers: 0,
      pending_publications: 0,
      accepted_publications: 0,
      partial_publications: 0,
      publication_bytes: 0,
      oldest_publication_ms: 0,
      consumers: 0,
      messages: 0,
      ready: 0,
      inflight: 0,
      bytes: 0
    }

    # Sum responsive queues only. Preserve the number of missing queues so
    # a partial observation cannot be mistaken for an empty, healthy broker.
    totals =
      Enum.reduce(status.queues, counts, fn
        {_, :unavailable}, acc ->
          %{acc | unavailable: acc.unavailable + 1}

        {_, :unresponsive}, acc ->
          %{acc | unresponsive: acc.unresponsive + 1}

        {_, q}, acc ->
          %{
            acc
            | storage_failures: acc.storage_failures + if(q.storage == :failed, do: 1, else: 0),
              publishers: acc.publishers + q.publishers,
              pending_publications: acc.pending_publications + q.pending_publications,
              accepted_publications: acc.accepted_publications + q.accepted_publications,
              partial_publications: acc.partial_publications + q.partial_publications,
              publication_bytes: acc.publication_bytes + q.publication_bytes,
              oldest_publication_ms: max(acc.oldest_publication_ms, q.oldest_publication_ms),
              consumers: acc.consumers + q.consumers,
              messages: acc.messages + q.messages,
              ready: acc.ready + q.ready,
              inflight: acc.inflight + q.inflight,
              bytes: acc.bytes + q.bytes
          }
      end)

    :telemetry.execute([:graviton_mq, :amqp10, :status], totals, %{})
  end

  def queue(machine, started, outcome) do
    :telemetry.execute(
      [:graviton_mq, :amqp10, :queue],
      %{
        duration: System.monotonic_time() - started,
        pending_publications: machine.pending_publications,
        messages: machine.message_count,
        ready: machine.ready_count,
        inflight: map_size(machine.claims),
        bytes: machine.bytes
      },
      %{status: status(outcome)}
    )
  end

  def amqp(event, endpoint, started) do
    type =
      case event do
        {:command, _, {:session, _, {kind, _, _, _}}} when kind in [:send, :demand] -> kind
        {:command, _, {:session, _, {:settle, _, _}}} -> :settle
        {:transport_down, _} -> :disconnect
        {:frame, _} -> :frame
        _ -> :control
      end

    :telemetry.execute(
      [:graviton_mq, :amqp10, :transition],
      %{duration: System.monotonic_time() - started, count: 1},
      %{operation: type, phase: endpoint.phase}
    )
  end

  def auth(protocol, kind, started, result) do
    status =
      if is_list(result) do
        if Enum.all?(result, &(&1 == :ok)), do: :ok, else: :error
      else
        status(result)
      end

    :telemetry.execute(
      [:graviton_mq, protocol, :auth],
      %{duration: System.monotonic_time() - started},
      %{kind: kind, status: status}
    )
  end

  defp status(:deny), do: :error
  defp status({:error, :unknown_outcome}), do: :unknown_outcome
  defp status({:error, _}), do: :error
  defp status(_), do: :ok
end
