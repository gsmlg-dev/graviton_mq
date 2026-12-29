defmodule GravitonMQ.Interop.SoakDiagnostics do
  @moduledoc false

  # Only fields constructed here can reach a diagnostic. Neither exception
  # messages nor the original status maps are safe to write to CI artifacts.
  defexception [:source, :reason, :elapsed_us, :manager]

  @impl true
  def message(error), do: "#{error.source} #{error.reason}"

  def fail!(source, reason), do: raise(__MODULE__, source: source, reason: reason)

  def failure(%__MODULE__{} = error) do
    Map.take(error, [:source, :reason, :elapsed_us, :manager])
  end

  def failure(%MatchError{}), do: %{source: :check, reason: :mismatch}
  def failure(_error), do: %{source: :driver, reason: :exception}

  @manager [:connections, :links, :operations, :queue_requests, :queue_fences]
  @mqtt [:connections, :sessions, :pending_deliveries, :prepared, :retained]
  @queue [:messages, :ready, :inflight, :bytes]

  # Keep the broker APIs' own deadlines and never substitute a previous
  # snapshot. Run the same checks during startup, sampling, drain and reopen.
  def inspect_brokers!(address, mqtt_status, amqp_status) do
    {mqtt, mqtt_us} = timed!(:mqtt_status, mqtt_status)
    if mqtt.storage != :ready, do: fail!(:mqtt_status, :storage_error)
    {amqp, amqp_us} = timed!(:amqp_status, amqp_status)
    manager = Map.take(amqp, @manager)

    queue =
      case Map.fetch(amqp.queues, address) do
        {:ok, %{storage: :ready} = queue} -> Map.take(queue, @queue)
        {:ok, %{storage: :failed}} -> :storage_error
        {:ok, sentinel} when sentinel in [:unresponsive, :unavailable] -> sentinel
        :error -> :missing
        _ -> :invalid_response
      end

    unless is_map(queue) do
      raise __MODULE__, source: :amqp_queue, reason: queue, elapsed_us: amqp_us, manager: manager
    end

    status = %{
      mqtt: Map.take(mqtt, @mqtt),
      amqp: Map.put(manager, :queue, queue),
      status_us: %{mqtt: mqtt_us, amqp: amqp_us}
    }

    {status, mqtt.listeners, amqp.listeners}
  end

  defp timed!(source, probe) do
    {elapsed, result} = :timer.tc(probe)

    case result do
      {:ok, status} when is_map(status) ->
        {status, elapsed}

      {:error, reason}
      when reason in [:not_running, :timeout, :mqtt_not_enabled, :amqp10_not_enabled] ->
        raise __MODULE__, source: source, reason: reason, elapsed_us: elapsed

      _ ->
        raise __MODULE__, source: source, reason: :invalid_response, elapsed_us: elapsed
    end
  end

  def host do
    %{
      run_queue: :erlang.statistics(:run_queue),
      load_1m: metric("/proc/loadavg", ~r/^([0-9.]+)/),
      memory_available_kib: metric("/proc/meminfo", ~r/^MemAvailable:\s+(\d+)/m),
      io_some_avg10: metric("/proc/pressure/io", ~r/^some avg10=([0-9.]+)/m)
    }
  end

  # Linux PSI may be absent or hidden by the container.
  defp metric(path, pattern) do
    with {:ok, raw} <- File.read(path),
         [_, value] <- Regex.run(pattern, raw),
         {number, ""} <- Float.parse(value) do
      number
    else
      _ -> nil
    end
  end
end
