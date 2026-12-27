defmodule GravitonMQ.AMQP10WebSocketTest do
  use ExUnit.Case, async: false
  alias GravitonMQ.AMQP10WebSocket, as: WS
  alias GravitonMQ.AMQP10.Codec.Performative
  alias GravitonMQ.AMQP10.Performative.Open
  alias GravitonMQ.AMQP10.Value

  @header <<"AMQP", 0, 1, 0, 0>>
  @loopback {127, 0, 0, 1}

  defp broker(options \\ []) do
    config =
      Keyword.merge([container_id: "ws-node", auth: :anonymous, queues: ["orders"]], options)

    start_supervised!({GravitonMQ, name: nil, runtime_supervisor_name: nil, amqp10: config})
  end

  defp receive_bytes(ws, bytes), do: WS.handle_in({bytes, [opcode: :binary]}, ws)

  test "case sensitive subprotocol, binary messages and standalone header" do
    assert WS.offered?(["mqtt, amqp"])
    refute WS.offered?(["AMQP", "amqp1.0"])
    {:ok, ws} = WS.init({:session, broker(), @loopback, false})
    assert {:stop, :normal, 1003, _} = WS.handle_in({"x", [opcode: :text]}, ws)
    assert {:stop, :normal, 1002, _} = receive_bytes(ws, @header <> <<0>>)
    assert {:stop, :normal, 1002, _} = receive_bytes(ws, "AMQP")
    WS.terminate(:normal, ws)
  end

  test "an Open can span messages and pending writes wait for the correct host receipt" do
    {:ok, ws} = WS.init({:session, broker(), @loopback, false})
    assert {:ok, ^ws} = receive_bytes(ws, @header)
    assert_receive {:amqp10_ws_write, writer, first, @header} = push, 2_000
    assert {:gaoxy_push, {:binary, @header}, {^writer, ^first}, ^ws} = WS.handle_info(push, ws)
    {:ok, open} = Performative.encode(%Open{container_id: Value.string("peer")})
    size = byte_size(open) + 8
    assert {:ok, ^ws} = receive_bytes(ws, <<size::32, 2>>)
    assert {:ok, ^ws} = receive_bytes(ws, <<0, 0, 0>> <> open)
    send(writer, {:gaoxy_websocket_written, make_ref(), :ok})
    refute_receive {:amqp10_ws_write, _, _, _}, 50
    send(writer, {:gaoxy_websocket_written, first, :ok})
    assert_receive {:amqp10_ws_write, ^writer, second, <<_::64, response::binary>>}, 2_000
    assert {:ok, %Open{}, ""} = Performative.decode(response)
    send(writer, {:gaoxy_websocket_written, second, {:error, :closed}})
    assert_receive {:DOWN, _, :process, _, _} = down, 2_000
    assert {:stop, :normal, ^ws} = WS.handle_info(down, ws)
  end

  test "SASL header and Mechanisms require two separate binary push receipts" do
    {:ok, ws} = WS.init({:session, broker(), @loopback, false})
    header = <<"AMQP", 3, 1, 0, 0>>
    assert {:ok, ^ws} = receive_bytes(ws, header)
    assert_receive {:amqp10_ws_write, writer, first, ^header}, 2_000
    refute_receive {:amqp10_ws_write, ^writer, _, _}, 30
    send(writer, {:gaoxy_websocket_written, first, :ok})
    assert_receive {:amqp10_ws_write, ^writer, second, <<_::32, 2, 1, 0, 0, _::binary>>}, 2_000
    send(writer, {:gaoxy_websocket_written, second, :ok})
    WS.terminate(:normal, ws)
  end

  test "host loss releases the shared connection slot" do
    instance = broker(max_connections: 1)
    parent = self()

    host =
      spawn(fn ->
        {:ok, ws} = WS.init({:session, instance, @loopback, false})
        send(parent, {:reader, ws.reader})

        receive do
          :done -> :ok
        end
      end)

    assert_receive {:reader, reader}, 2_000
    ref = Process.monitor(reader)
    assert {:stop, :normal, 1013, nil} = WS.init({:session, instance, @loopback, false})
    send(host, :done)
    assert_receive {:DOWN, ^ref, :process, ^reader, _}, 2_000
  end

  defmodule Policy do
    def authenticate(_, _), do: {:error, :denied}
  end

  test "cleartext mounts cannot bypass the PLAIN listener policy" do
    instance = broker(auth: {Policy, []})
    assert {:stop, :normal, 1013, nil} = WS.init({:session, instance, @loopback, false})
    assert {:ok, ws} = WS.init({:session, instance, @loopback, true})
    WS.terminate(:normal, ws)
  end

  if System.get_env("GRAVITON_REQUIRE_AMQP_WS") == "1" do
    alias GravitonMQ.AMQP10Client, as: Client
    alias GravitonMQ.AMQP10.Outcome.Accepted
    alias GravitonMQ.AMQP10.Codec.Message

    test "HTTP upgrade, SASL and a multi-frame AMQP delivery over Gaoxy and HTTP.WebSocket" do
      {:ok, _} = Application.ensure_all_started(:gaoxy_http)
      {:ok, _} = Application.ensure_all_started(:http_web_socket)
      instance = broker()

      gaoxy =
        start_supervised!(
          {Gaoxy.HTTP, id: :amqp_ws, plug: {WS, [instance: instance]}, ip: @loopback, port: 0}
        )

      %{local: {:ok, {_, port}}} = apply(Gaoxy, :info, [gaoxy, :amqp_ws])

      client =
        start_supervised!(
          {Client,
           host: @loopback,
           port: port,
           transport: :ws,
           connect_timeout: 3_000,
           send_timeout: 3_000,
           container_id: "ws-client",
           sasl: :anonymous,
           max_frame_size: 512}
        )

      assert_receive {:graviton_mq, ^client, {:connected, _}}, 5_000
      assert {:ok, 0} = await_result(Client.open_session(client, 0))
      opts = [address: Value.string("orders")]
      assert {:ok, sender} = await_result(Client.attach(client, 0, "publish", :sender, opts))
      assert {:ok, reader} = await_result(Client.attach(client, 0, "read", :receiver, opts))
      assert {:ok, 1} = await_result(Client.request(client, 0, reader, 1, 1_048_576))
      {:ok, raw} = Message.encode_sections([{:data, Value.binary(:binary.copy("order", 800))}])
      assert {:ok, %Accepted{}} = await_result(Client.send_message(client, 0, sender, raw))
      assert_receive {:graviton_mq, ^client, {:delivery, ref, 0, ^reader, ^raw, _}}, 3_000
      assert {:ok, _} = await_result(Client.settle(client, ref, %Accepted{}))
    end

    defp await_result({:ok, ref}) do
      assert_receive {:graviton_mq, _, {:operation, ^ref, result}}, 3_000
      result
    end
  end
end
