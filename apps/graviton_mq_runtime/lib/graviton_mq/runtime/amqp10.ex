defmodule GravitonMQ.Runtime.AMQP10 do
  @moduledoc false

  alias GravitonMQ.Runtime.AMQP10.{Broker, Listener}

  @doc false
  def web_socket(instance, peer, secure) when is_boolean(secure) do
    with {:ok, runtime} <- child(instance, GravitonMQ.Runtime.Supervisor),
         {:ok, amqp} <- child(runtime, GravitonMQ.Runtime.AMQP10.Supervisor),
         {:ok, broker} <- child(amqp, Broker),
         {:ok, authenticator} <- child(amqp, GravitonMQ.Runtime.AMQP10.Authenticator),
         {:ok, supervisor} <- child(amqp, :connections),
         config <- GenServer.call(broker, :web_socket_config),
         true <-
           secure or config.sasl.mode == :disabled or config.sasl.allow_insecure_plain or
             "PLAIN" not in config.sasl.mechanisms,
         config <- put_in(config, [:sasl, :authenticator], authenticator),
         transport <- if(secure, do: :wss, else: :ws),
         {:ok, reader} <-
           DynamicSupervisor.start_child(
             supervisor,
             {GravitonMQ.Runtime.AMQP10.Connection,
              {Map.put(config, :peer, peer), broker, transport}}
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

  def status(instance), do: snapshot(instance, :status)
  def health(instance), do: snapshot(instance, :health)

  defp snapshot(instance, kind) do
    started = System.monotonic_time(:millisecond)

    with {:ok, runtime} <- child(instance, GravitonMQ.Runtime.Supervisor),
         {:ok, amqp} <- child(runtime, GravitonMQ.Runtime.AMQP10.Supervisor),
         {:ok, broker} <- child(amqp, Broker),
         {:ok, listeners} <- listeners(amqp) do
      try do
        listeners =
          Enum.flat_map(listeners, fn
            {{Listener, _}, pid, _, _} when is_pid(pid) -> [Listener.info(pid)]
            _ -> []
          end)

        {:ok, Map.put(Broker.status(broker, started, kind), :listeners, listeners)}
      catch
        :exit, {:timeout, _} -> {:error, :timeout}
        :exit, _ -> {:error, :not_running}
      end
    end
  end

  # No `:listeners` child means none are configured.
  defp listeners(amqp) do
    try do
      case List.keyfind(Supervisor.which_children(amqp), :listeners, 0) do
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
      :exit, _ -> {:error, :not_running}
    end
  end

  defp child(supervisor, id) do
    try do
      case List.keyfind(Supervisor.which_children(supervisor), id, 0) do
        {^id, pid, _, _} when is_pid(pid) -> {:ok, pid}
        nil -> {:error, :amqp10_not_enabled}
        _restarting -> {:error, :not_running}
      end
    catch
      :exit, _ -> {:error, :not_running}
    end
  end
end
