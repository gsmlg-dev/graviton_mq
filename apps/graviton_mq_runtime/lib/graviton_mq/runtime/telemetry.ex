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

  def stage(operation, started, count \\ 1)
      when operation in [
             :claim,
             :settle,
             :enqueue,
             :credit,
             :transfer,
             :group_commit,
             :claim_group_commit,
             :retire_group_commit
           ] do
    :telemetry.execute(
      [:graviton_mq, :amqp10, :stage],
      %{duration: System.monotonic_time() - started, count: count},
      %{operation: operation}
    )
  end

  def queue(machine, started, outcome) do
    :telemetry.execute(
      [:graviton_mq, :amqp10, :queue],
      %{
        duration: System.monotonic_time() - started,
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
