Code.require_file("../bench/timeline.exs", __DIR__)

defmodule GravitonMQ.Interop.SoakDiagnostics do
  @moduledoc false
  alias GravitonMQBench.Timeline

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
  def inspect_brokers!(address, mqtt_status, amqp_status, timeline \\ nil) do
    {mqtt_us, result} = :timer.tc(mqtt_status)
    mqtt = checked!(:mqtt_status, result, mqtt_us)
    if mqtt.storage != :ready, do: fail!(:mqtt_status, :storage_error)
    probe = Timeline.measure_status(timeline, amqp_status)
    inspect_amqp!(address, mqtt, mqtt_us, timeline, probe)
  end

  defp inspect_amqp!(address, mqtt, mqtt_us, timeline, {amqp_us, result, phases}) do
    amqp = checked!(:amqp_status, result, amqp_us)
    manager = counters!(amqp, @manager, :amqp_status, amqp_us)

    queue =
      case amqp do
        %{queues: %{^address => %{storage: :ready} = queue}} ->
          counters!(queue, @queue, :amqp_queue, amqp_us)

        %{queues: %{^address => %{storage: :failed}}} ->
          :storage_error

        %{queues: %{^address => sentinel}} when sentinel in [:unresponsive, :unavailable] ->
          sentinel

        %{queues: queues} when is_map(queues) and not is_map_key(queues, address) ->
          :missing

        _ ->
          :invalid_response
      end

    unless is_map(queue) do
      raise __MODULE__, source: :amqp_queue, reason: queue, elapsed_us: amqp_us, manager: manager
    end

    status = %{
      mqtt: counters!(mqtt, @mqtt, :mqtt_status, mqtt_us),
      amqp: Map.put(manager, :queue, queue),
      status_us: %{mqtt: mqtt_us, amqp: amqp_us}
    }

    if timeline, do: Timeline.status(timeline, amqp_us, :ready, phases)
    {status, mqtt.listeners, amqp.listeners}
  rescue
    error in __MODULE__ ->
      if timeline && error.source in [:amqp_status, :amqp_queue] && is_integer(error.elapsed_us) do
        outcome =
          case error.reason do
            reason when reason in [:unavailable, :unresponsive, :timeout, :storage_error] ->
              reason

            _ ->
              :error
          end

        Timeline.status(timeline, error.elapsed_us, outcome, phases)
      end

      reraise error, __STACKTRACE__
  end

  # An allowlisted key is not enough. Never serialize unexpected values,
  # including exception text or identifiers in a malformed response.
  defp counters!(map, fields, source, elapsed) do
    Map.new(fields, fn key ->
      case Map.get(map, key) do
        n when is_integer(n) and n >= 0 -> {key, n}
        _ -> raise __MODULE__, source: source, reason: :invalid_response, elapsed_us: elapsed
      end
    end)
  end

  defp checked!(source, result, elapsed) do
    case result do
      {:ok, status} when is_map(status) ->
        status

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
