defmodule GravitonMQ.AMQP10WebSocket do
  @moduledoc """
  Optional AMQP 1.0 broker endpoint for a host running Gaoxy HTTP. Mount this Plug
  at the desired path after the host's origin and access policy. Set `:instance`
  to the running GravitonMQ supervisor. TLS, upgrade and framing belong to the host.
  """
  @protocol "sec-websocket-protocol"

  def init(opts) when is_list(opts) do
    max = Keyword.get(opts, :max_message_size, 1_048_576)
    unless is_integer(max) and max > 0, do: raise(ArgumentError, "invalid max_message_size")
    %{instance: Keyword.fetch!(opts, :instance), max: max}
  end

  def init({:session, instance, address, secure}) do
    case GravitonMQ.Runtime.AMQP10.web_socket(instance, address, secure) do
      {:ok, state} -> {:ok, state}
      {:error, _} -> {:stop, :normal, 1013, nil}
    end
  end

  def call(%{adapter: {Gaoxy.PlugAdapter, _}} = conn, opts) do
    headers = apply(Plug.Conn, :get_req_header, [conn, @protocol])

    if offered?(headers) do
      conn = apply(Plug.Conn, :put_resp_header, [conn, @protocol, "amqp"])

      limits = [
        max_frame_size: opts.max,
        max_message_size: opts.max,
        max_fragments: 256,
        max_push_frames: 1,
        compress: false
      ]

      apply(Plug.Conn, :upgrade_adapter, [
        conn,
        :websocket,
        {__MODULE__, {:session, opts.instance, conn.remote_ip, conn.scheme == :https}, limits}
      ])
    else
      apply(Plug.Conn, :send_resp, [conn, 400, "amqp subprotocol required"])
    end
    |> then(&apply(Plug.Conn, :halt, [&1]))
  end

  @doc false
  def offered?(headers) do
    Enum.any?(headers, fn value ->
      value |> String.split(",") |> Enum.any?(&(String.trim(&1) == "amqp"))
    end)
  end

  @doc false
  def handle_in({bytes, [opcode: :binary]}, state) when is_binary(bytes) do
    case GenServer.call(state.reader, {:ws_bytes, bytes}) do
      :ok -> {:ok, state}
      {:error, _} -> {:stop, :normal, 1002, state}
    end
  catch
    :exit, _ -> {:stop, :normal, 1011, state}
  end

  def handle_in(_, state), do: {:stop, :normal, 1003, state}

  @doc false
  def handle_info({:amqp10_ws_write, writer, token, bytes}, state),
    do: {:gaoxy_push, {:binary, bytes}, {writer, token}, state}

  def handle_info({:DOWN, ref, :process, _, _}, %{monitor: ref} = state),
    do: {:stop, :normal, state}

  def handle_info(_, state), do: {:ok, state}

  @doc false
  def terminate(_, %{reader: reader, monitor: monitor}) do
    Process.demonitor(monitor, [:flush])
    send(reader, {:ws_closed, self()})
    :ok
  end

  def terminate(_, _), do: :ok
end
