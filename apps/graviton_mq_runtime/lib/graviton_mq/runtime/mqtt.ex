defmodule GravitonMQ.Runtime.MQTT do
  @moduledoc false

  alias GravitonMQ.Runtime.MQTT.{Broker, Listener}

  def publish(instance, topic, payload, options),
    do: host(instance, {:publish, topic, payload, options})

  def subscribe(instance, filter, options), do: host(instance, {:subscribe, filter, options})
  def request(instance, subscription, count), do: host(instance, {:demand, subscription, count})
  def ack(instance, delivery), do: host(instance, {:ack, delivery})
  def unsubscribe(instance, subscription), do: host(instance, {:unsubscribe, subscription})

  @doc false
  def web_socket(instance, peer) do
    with {:ok, mqtt} <- mqtt(instance),
         {:ok, broker} <- child(mqtt, Broker),
         {:ok, supervisor} <- child(mqtt, :connections),
         config <- GenServer.call(broker, :web_socket_config),
         {:ok, reader} <-
           DynamicSupervisor.start_child(
             supervisor,
             {GravitonMQ.Runtime.MQTT.Connection, {Map.put(config, :peer, peer), broker, :ws}}
           ) do
      monitor = Process.monitor(reader)
      send(reader, {:accepted, self()})
      {:ok, %{reader: reader, monitor: monitor}}
    else
      _ -> {:error, :unavailable}
    end
  catch
    :exit, _ -> {:error, :unavailable}
  end

  def status(instance) do
    with {:ok, status} <- snapshot(instance, :observe) do
      # Slow diagnostic handlers must not block MQTT admission or ACKs.
      :telemetry.execute(
        [:graviton_mq, :mqtt, :status],
        Map.take(status, [:connections, :sessions, :retained, :pending_deliveries, :prepared]),
        %{}
      )

      {:ok, status}
    end
  end

  def health(instance), do: snapshot(instance, :health)

  defp snapshot(instance, request) do
    with {:ok, mqtt} <- mqtt(instance),
         {:ok, broker} <- child(mqtt, Broker),
         {:ok, listeners} <- listeners(mqtt) do
      try do
        status = GenServer.call(broker, request)

        listeners =
          Enum.flat_map(listeners, fn
            {{Listener, _}, listener, _, _} when is_pid(listener) -> [Listener.info(listener)]
            _ -> []
          end)

        {:ok, Map.put(status, :listeners, listeners)}
      catch
        :exit, {:timeout, _} -> {:error, :timeout}
        :exit, _reason -> {:error, :not_running}
      end
    end
  end

  defp host(instance, command) do
    with {:ok, mqtt} <- mqtt(instance), {:ok, broker} <- child(mqtt, Broker) do
      try do
        GenServer.call(broker, {:host, command})
      catch
        :exit, _reason -> {:error, :unknown_outcome}
      end
    end
  end

  defp mqtt(instance) do
    with {:ok, runtime} <- child(instance, GravitonMQ.Runtime.Supervisor),
         {:ok, mqtt} <- child(runtime, GravitonMQ.Runtime.MQTT.Supervisor),
         do: {:ok, mqtt}
  end

  # No `:listeners` child means none are configured.
  defp listeners(mqtt) do
    try do
      case List.keyfind(Supervisor.which_children(mqtt), :listeners, 0) do
        nil ->
          {:ok, []}

        {:listeners, pid, _, _} when is_pid(pid) ->
          children = Supervisor.which_children(pid)

          if Enum.all?(children, fn {_, child, _, _} -> is_pid(child) end),
            do: {:ok, children},
            else: {:error, :not_running}

        _restarting ->
          {:error, :not_running}
      end
    catch
      :exit, _reason -> {:error, :not_running}
    end
  end

  defp child(supervisor, id) do
    try do
      case List.keyfind(Supervisor.which_children(supervisor), id, 0) do
        {^id, pid, _, _} when is_pid(pid) -> {:ok, pid}
        nil -> {:error, :mqtt_not_enabled}
        _restarting -> {:error, :not_running}
      end
    catch
      :exit, _reason -> {:error, :not_running}
    end
  end
end
