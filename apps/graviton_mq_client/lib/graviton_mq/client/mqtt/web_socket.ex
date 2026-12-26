defmodule GravitonMQ.Client.MQTT.WebSocket do
  @moduledoc false

  # The host opts in to this transport by starting its own :http_web_socket
  # application. The standalone client keeps only ex_ssl as a required driver.
  alias HTTP.WebSocket, as: WS
  alias HTTP.WebSocket.Event
  @compile {:no_warn_undefined, HTTP.WebSocket}

  def available(transport) when transport in [:ws, :wss] do
    if Code.ensure_loaded?(WS) and function_exported?(WS, :send_ack, 2) and
         function_exported?(WS, :acknowledge, 2) and
         is_pid(Process.whereis(WS.ConnectionSupervisor)),
       do: :ok,
       else: {:error, :http_web_socket_unavailable}
  end

  def available(_transport), do: :ok

  def valid_endpoint?(host, "/" <> _ = path) when byte_size(path) <= 2048 do
    host = host_string(host)

    valid_host =
      case :inet.parse_address(String.to_charlist(host)) do
        {:ok, _} -> true
        _ -> Regex.match?(~r/\A[A-Za-z0-9._-]+\z/, host)
      end

    valid_host and Regex.match?(~r/\A[!-~]+\z/, path) and
      not String.contains?(path, ["#", "?", "\\"])
  rescue
    ArgumentError -> false
    UnicodeConversionError -> false
  end

  def valid_endpoint?(_, _), do: false

  defp host_string(host) when is_tuple(host), do: host |> :inet.ntoa() |> List.to_string()
  defp host_string(host) when is_list(host), do: List.to_string(host)
  defp host_string(host), do: host

  def connect(config) do
    url = %URI{
      scheme: Atom.to_string(config.transport),
      host: host_string(config.host),
      port: config.port,
      path: config.websocket_path
    }

    ssl =
      if config.transport == :wss,
        do: Keyword.put(config.tls_options, :verify, :verify_peer),
        else: []

    max_bytes = config.limits.max_packet_size

    options = [
      owner: self(),
      delivery: :ack,
      binary_type: :array_buffer,
      http_version: :http1,
      telemetry_url: nil,
      connect_timeout: config.connect_timeout,
      opening_timeout: config.connect_timeout,
      write_timeout: config.send_timeout,
      close_timeout: config.send_timeout,
      max_message_size: max_bytes,
      max_frame_bytes: max(125, max_bytes),
      max_queue_events: 16,
      max_queue_bytes: 2 * max_bytes + 14,
      max_send_frames: 1,
      max_send_queue: max_bytes + 14,
      ssl: ssl
    ]

    case WS.new(url, ["mqtt"], options) do
      %{__struct__: WS, pid: pid} = socket when is_pid(pid) ->
        connection = %{socket: socket, monitor: Process.monitor(pid)}

        case opened(connection, config.connect_timeout) do
          :ok ->
            {:ok, connection}

          {:error, _} = error ->
            close(connection)
            error
        end

      _ ->
        {:error, :websocket_open_failed}
    end
  rescue
    ArgumentError -> {:error, :invalid_websocket_options}
  catch
    :exit, _ -> {:error, :websocket_open_failed}
  end

  defp opened(%{socket: socket, monitor: monitor}, timeout) do
    receive do
      {WS, ^socket, %{__struct__: Event.Open}} ->
        if WS.protocol(socket) == "mqtt", do: :ok, else: {:error, :websocket_subprotocol}

      {WS, ^socket, %{__struct__: event}} when event in [Event.Error, Event.Close] ->
        {:error, :websocket_open_failed}

      {:DOWN, ^monitor, :process, _, _} ->
        {:error, :closed}
    after
      timeout -> {:error, :timeout}
    end
  end

  # Admission alone is insufficient for :sent. Notify the MQTT machine only
  # after the local transport acknowledges the complete binary frame.
  def write(%{socket: socket, monitor: monitor}, bytes, timeout) do
    case WS.send_ack(socket, WS.array_buffer(bytes)) do
      {:ok, ref} ->
        receive do
          {WS, ^socket, {:send_result, ^ref, :ok}} -> :ok
          {WS, ^socket, {:send_result, ^ref, _}} -> {:error, :websocket_write_failed}
          {:DOWN, ^monitor, :process, _, _} -> {:error, :closed}
        after
          timeout -> {:error, :timeout}
        end

      {:error, _} ->
        {:error, :websocket_write_failed}
    end
  end

  def acknowledge(socket, ref), do: WS.acknowledge(socket, ref)

  def close(%{socket: socket, monitor: monitor}) do
    Process.demonitor(monitor, [:flush])
    WS.close(socket)
  end
end
