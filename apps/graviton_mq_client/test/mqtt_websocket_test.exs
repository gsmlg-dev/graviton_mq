defmodule GravitonMQ.MQTTWebSocketConfigTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Client.MQTT.Config

  test "WS transport validates paths, TLS policy and independent packet bounds" do
    assert {:ok, %{websocket_path: "/mqtt", port: 80}} =
             Config.build(observer: self(), transport: :ws)

    assert {:ok, %{websocket_path: "/custom", port: 443}} =
             Config.build(observer: self(), transport: :wss, websocket_path: "/custom")

    for opts <- [
          [transport: :tcp, websocket_path: "/ignored"],
          [transport: :wss, tls_options: [verify: :verify_none]],
          [transport: :ws, websocket_path: "relative"],
          [transport: :ws, websocket_path: "/abc\r\n"],
          [transport: :ws, websocket_path: "/a#fragment"],
          [transport: :ws, websocket_path: "/" <> String.duplicate("x", 2048)],
          [transport: :ws, host: "a/b"],
          [transport: :ws, host: "name@host"]
        ] do
      assert {:error, :invalid_options} = Config.build([observer: self()] ++ opts)
    end
  end

  unless Code.ensure_loaded?(HTTP.WebSocket) do
    test "missing optional transport fails before starting a client" do
      assert {:error, :http_web_socket_unavailable} =
               GravitonMQ.MQTTClient.start_link(transport: :ws, client_id: "absent")
    end
  end
end

if Code.ensure_loaded?(HTTP.WebSocket) do
  Code.require_file("support/mosquitto.exs", __DIR__)

  defmodule GravitonMQ.MQTTWebSocketTest do
    use ExUnit.Case, async: false
    @compile {:no_warn_undefined, :ssl}
    @moduletag :tmp_dir
    alias GravitonMQ.Client.Test.Mosquitto
    alias GravitonMQ.MQTTClient
    alias GravitonMQ.MQTT.Codec.Packet
    alias GravitonMQ.MQTT.Packet.{Connect, Publish}

    defp listen(:ws, _) do
      {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
      on_exit(fn -> :gen_tcp.close(listener) end)
      {:ok, port} = :inet.port(listener)
      {port, [], fn -> :gen_tcp.accept(listener, 3_000) end, :gen_tcp}
    end

    defp listen(:wss, directory) do
      Mix.ensure_application!(:ssl)
      {:ok, _} = Application.ensure_all_started(:ssl)
      certs = Mosquitto.certificates!(%{openssl: System.find_executable("openssl")}, directory)

      {:ok, listener} =
        :ssl.listen(0, [
          :binary,
          active: false,
          ip: {127, 0, 0, 1},
          versions: [:"tlsv1.3"],
          certfile: String.to_charlist(certs.certificate),
          keyfile: String.to_charlist(certs.private_key)
        ])

      on_exit(fn -> :ssl.close(listener) end)
      {:ok, {_, port}} = :ssl.sockname(listener)

      accept = fn ->
        with {:ok, tcp} <- :ssl.transport_accept(listener, 3_000),
             do: :ssl.handshake(tcp, 3_000)
      end

      {port, [cacertfile: certs.ca_certificate], accept, :ssl}
    end

    defp client(transport, port, ssl) do
      start_supervised!(
        {MQTTClient,
         transport: transport,
         client_id: "websocket",
         host: "localhost",
         observer: self(),
         port: port,
         tls_options: ssl,
         websocket_path: "/custom"}
      )
    end

    defp upgrade(module, socket, subprotocol) do
      request = headers(module, socket, <<>>)
      assert request =~ "GET /custom HTTP/1.1"
      assert request =~ ~r/sec-websocket-protocol: mqtt/i
      [_, key] = Regex.run(~r/sec-websocket-key: ([^\r]+)\r/i, request)

      accept =
        :crypto.hash(:sha, key <> "258EAFA5-E914-47DA-95CA-C5AB0DC85B11") |> Base.encode64()

      :ok =
        module.send(socket, [
          "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n",
          "Sec-WebSocket-Accept: ",
          accept,
          "\r\n",
          subprotocol,
          "\r\n"
        ])
    end

    defp headers(module, socket, acc) do
      assert byte_size(acc) < 4096

      if String.ends_with?(acc, "\r\n\r\n") do
        acc
      else
        {:ok, bytes} = module.recv(socket, 0, 2_000)
        headers(module, socket, acc <> bytes)
      end
    end

    defp packet(module, socket) do
      {:ok, <<0x82, 1::1, length::7>>} = module.recv(socket, 2, 2_000)
      assert length in 1..125
      {:ok, key} = module.recv(socket, 4, 2_000)
      {:ok, masked} = module.recv(socket, length, 2_000)
      mask = binary_part(:binary.copy(key, 32), 0, length)
      assert {:ok, packet, <<>>} = Packet.decode(:crypto.exor(masked, mask), :v5)
      packet
    end

    for transport <- [:ws, :wss] do
      test "#{transport} selects mqtt, uses binary frames, streams packets and waits for PUBACK",
           %{tmp_dir: dir} do
        {port, ssl, accept, module} = listen(unquote(transport), dir)
        client = client(unquote(transport), port, ssl)
        {:ok, socket} = accept.()
        upgrade(module, socket, "Sec-WebSocket-Protocol: mqtt\r\n")
        assert %Connect{client_id: "websocket"} = packet(module, socket)
        # Split one MQTT CONNACK across independent binary messages.
        :ok = module.send(socket, <<0x82, 2, 0x20, 3, 0x82, 3, 0, 0, 0>>)
        assert_receive {:graviton_mq, ^client, {:connected, _}}, 2_000
        {:ok, ref} = MQTTClient.publish(client, "topic", <<255, 0>>, qos: 1)
        assert %Publish{packet_id: id, payload: <<255, 0>>} = packet(module, socket)
        refute_receive {:graviton_mq, ^client, {:operation, ^ref, _}}, 0
        :ok = module.send(socket, <<0x82, 4, 0x40, 2, id::16>>)
        assert_receive {:graviton_mq, ^client, {:operation, ^ref, {:ok, :puback}}}, 2_000
        # A single binary message can contain several complete packets.
        :ok = MQTTClient.request(client, 2)
        {:ok, bytes} = Packet.encode(%Publish{topic: "topic", payload: "data", qos: 0})
        :ok = module.send(socket, [<<0x82, 2 * byte_size(bytes)>>, bytes, bytes])

        for _ <- 1..2 do
          assert_receive {:graviton_mq, ^client, {:delivery, _id, %Publish{payload: "data"}}},
                         2_000
        end

        # MQTT permits only binary WebSocket messages.
        :ok = module.send(socket, <<0x81, 2, "hi">>)
        assert_receive {:graviton_mq, ^client, {:disconnected, _}}, 2_000
        :ok = module.close(socket)
      end
    end

    @tag :capture_log
    test "WSS refuses a peer outside the configured trust roots", %{tmp_dir: dir} do
      {port, _, accept, _} = listen(:wss, dir)
      client = client(:wss, port, cacertfile: Path.join(dir, "untrusted.pem"))

      case accept.() do
        {:ok, socket} ->
          # In TLS 1.3 the peer may finish the server flight before it sees
          # the client's fatal alert. No HTTP or MQTT bytes may follow.
          assert {:error, _} = :ssl.recv(socket, 0, 2_000)
          :ssl.close(socket)

        {:error, _} ->
          :ok
      end

      assert_receive {:graviton_mq, ^client, {:disconnected, _}}, 2_000
      refute_receive {:graviton_mq, ^client, {:connected, _}}, 0
    end

    test "missing mqtt subprotocol never carries CONNECT", %{tmp_dir: dir} do
      {port, ssl, accept, module} = listen(:ws, dir)
      client = client(:ws, port, ssl)
      {:ok, socket} = accept.()
      upgrade(module, socket, "")
      assert_receive {:graviton_mq, ^client, {:disconnected, _}}, 2_000
      assert {:ok, <<0x88, _::binary>>} = module.recv(socket, 0, 2_000)
      :ok = module.close(socket)
    end
  end
end
