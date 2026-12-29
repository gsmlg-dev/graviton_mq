defmodule GravitonMQ.Runtime.Health do
  @moduledoc false
  alias GravitonMQ.Runtime.{AMQP10, MQTT}

  # Each status call can block on a supervisor, owner, queue or listener.
  # Keep the caller's budget independent of the individual OTP timeouts.
  def check(instance, timeout) when is_integer(timeout) and timeout in 1..60_000 do
    started = System.monotonic_time()
    deadline = System.monotonic_time(:millisecond) + timeout

    tasks = for protocol <- [MQTT, AMQP10], do: Task.async(fn -> probe(protocol, instance) end)

    [mqtt, amqp10] =
      tasks
      |> Task.yield_many(
        timeout: max(0, deadline - System.monotonic_time(:millisecond)),
        on_timeout: :kill_task
      )
      |> Enum.map(fn
        {_, {:ok, status}} -> status
        {_, _} -> :timeout
      end)

    status =
      cond do
        mqtt == :disabled and amqp10 == :disabled -> :disabled
        mqtt in [:ready, :disabled] and amqp10 in [:ready, :disabled] -> :ready
        true -> :degraded
      end

    report = %{status: status, mqtt: mqtt, amqp10: amqp10}

    :telemetry.execute(
      [:graviton_mq, :health],
      %{duration: System.monotonic_time() - started},
      report
    )

    report
  end

  defp probe(protocol, instance) do
    case protocol.status(instance) do
      {:ok, %{storage: :ready}} -> :ready
      {:ok, %{storage: :failed}} -> :storage_error
      {:ok, %{queues: queues}} -> queues |> Map.values() |> queue_health()
      {:error, :timeout} -> :timeout
      {:error, reason} when reason in [:mqtt_not_enabled, :amqp10_not_enabled] -> :disabled
      _ -> :unavailable
    end
  catch
    _, _ -> :unavailable
  end

  defp queue_health(queues) do
    cond do
      Enum.any?(queues, &match?(%{storage: :failed}, &1)) -> :storage_error
      :unavailable in queues -> :unavailable
      :unresponsive in queues -> :timeout
      Enum.all?(queues, &match?(%{storage: :ready}, &1)) -> :ready
      true -> :unavailable
    end
  end
end
