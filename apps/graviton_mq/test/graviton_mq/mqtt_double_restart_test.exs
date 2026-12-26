Code.require_file("../../../graviton_mq_client/test/support/peer_process.exs", __DIR__)

defmodule GravitonMQ.MQTT.DoubleRestartTest do
  use ExUnit.Case, async: false
  @moduletag :tmp_dir
  @moduletag timeout: 120_000

  alias GravitonMQ.Client.Test.PeerProcess
  alias GravitonMQ.MQTT.Codec.Packet

  alias GravitonMQ.MQTT.Packet.{
    Connect,
    Connack,
    Subscribe,
    Suback,
    Publish,
    Pubrec,
    Pubrel,
    Pubcomp
  }

  @localhost {127, 0, 0, 1}
  @tcp [:binary, active: false]
  @timeout 25_000

  for sender <- [:client, :broker],
      cut <- [:publish, :pubrec, :pubrel, :pubcomp, :host],
      cut != :host or sender == :broker do
    test "QoS 2 from #{sender} survives dual SIGKILL at #{cut}", %{
      tmp_dir: directory
    } do
      run(directory, unquote(sender), unquote(cut))
    end
  end

  test "a second dual SIGKILL before DUP preserves a recovered host ACK", %{tmp_dir: directory} do
    run(directory, :broker, :pending_host_ack)
  end

  defp run(directory, sender, cut) do
    # Relay each packet in test code. Keep both sockets open through SIGKILL
    # so neither VM can checkpoint a transport-down transition before death.
    pair = start_pair(directory, sender, false)

    if sender == :client do
      # A separate offline subscription makes duplicate routing observable.
      seed(pair.port)
    else
      command(pair.client, "SUBSCRIBE")
      %Subscribe{} = relay(pair.rx, pair.tx)
      %Suback{reason_codes: [2]} = relay(pair.tx, pair.rx)
      done(pair.client, "SUBSCRIBE")
    end

    identity = publish(pair, sender, "once")

    %Publish{topic: "q", payload: "once", qos: 2, packet_id: id, dup: false} =
      forward(pair.tx, pair.rx, cut != :publish)

    if sender == :broker and cut != :publish do
      host(
        pair.client,
        if(cut in [:host, :pending_host_ack], do: "RECEIVE hold", else: "RECEIVE once")
      )
    end

    if cut in [:pubrec, :pubrel, :pubcomp] do
      %Pubrec{packet_id: ^id, reason_code: 0} = forward(pair.rx, pair.tx, cut != :pubrec)
    end

    if cut in [:pubrel, :pubcomp] do
      %Pubrel{packet_id: ^id, reason_code: 0} = forward(pair.tx, pair.rx, cut != :pubrel)
    end

    if cut == :pubcomp do
      %Pubcomp{packet_id: ^id, reason_code: 0} = forward(pair.rx, pair.tx, false)
      # Verify that retirement preceded PUBCOMP even if its receipt arrives late.
      if sender == :broker, do: host(pair.client, "EMPTY prior")
    end

    kill_pair(pair)
    pair = start_pair(directory, sender, true)

    # Deliberately ack the recovered host reference after CONNACK and BEFORE
    # forwarding the replayed PUBLISH. An early PUBREC breaks this exchange.
    pair =
      case {sender, cut} do
        {:broker, phase} when phase in [:host, :pending_host_ack] ->
          host(pair.client, "RECLAIM await_host")

          if phase == :pending_host_ack do
            kill_pair(pair)
            recovered = start_pair(directory, sender, true)
            host(recovered.client, "RECLAIM ack_pending")
            recovered
          else
            pair
          end

        {:broker, phase} when phase in [:pubrec, :pubrel] ->
          host(pair.client, "RECLAIM await_pubrel")
          pair

        _ ->
          pair
      end

    if cut in [:publish, :host, :pending_host_ack, :pubrec] do
      %Publish{topic: "q", payload: "once", qos: 2, packet_id: ^id, dup: true} =
        relay(pair.tx, pair.rx)

      if sender == :broker and cut == :publish, do: host(pair.client, "RECEIVE once")
      %Pubrec{packet_id: ^id, reason_code: 0} = relay(pair.rx, pair.tx)
    end

    %Pubrel{packet_id: ^id, reason_code: 0} = relay(pair.tx, pair.rx)
    expected = if cut == :pubcomp, do: 0x92, else: 0
    %Pubcomp{packet_id: ^id, reason_code: ^expected} = relay(pair.rx, pair.tx)

    if sender == :client do
      result = if cut == :pubcomp, do: {:error, {:pubcomp, 0x92}}, else: {:ok, :pubcomp}
      output = host(pair.client, "RESULT")
      assert output =~ "RESULT #{identity} #{inspect(result)}\n"
    end

    # One slot of demand and inflight credit. A leaked packet ID, duplicate
    # handshake, or repeated delivery would block or precede the next packet.
    host(pair.client, "EMPTY resumed")
    publish(pair, sender, "next")

    %Publish{topic: "q", payload: "next", qos: 2, packet_id: next, dup: false} =
      relay(pair.tx, pair.rx)

    if sender == :broker, do: host(pair.client, "RECEIVE next")
    %Pubrec{packet_id: ^next, reason_code: 0} = relay(pair.rx, pair.tx)
    %Pubrel{packet_id: ^next, reason_code: 0} = relay(pair.tx, pair.rx)
    %Pubcomp{packet_id: ^next, reason_code: 0} = relay(pair.rx, pair.tx)

    if sender == :client do
      done(pair.client, "PUBLISH next")
      verify_subscription(pair.port)
    else
      barrier(pair.tx)
    end

    host(pair.client, "EMPTY followup")
    command(pair.broker, "EMPTY")
    await(pair.broker, "EMPTY\n")
    kill_pair(pair)
  end

  defp publish(pair, :client, body) do
    command(pair.client, "PUBLISH " <> body)

    if body == "once" do
      output = done(pair.client, "PUBLISH once")
      [_, identity] = Regex.run(~r/ID ([0-9A-F]+:\d+)\n/, output)
      identity
    end
  end

  defp publish(pair, :broker, body) do
    command(pair.broker, "PUBLISH 2 q " <> body)
    if body == "once", do: await(pair.broker, "DURABLE q ")
    nil
  end

  defp start_pair(directory, sender, resumed) do
    broker = beam("mqtt_persistence_vm.exs", [Path.join(directory, "broker")], :broker)
    ready = await(broker, ~r/READY \d+ \d+\n/)
    [_, broker_pid, port] = Regex.run(~r/READY (\d+) (\d+)/, ready)
    port = String.to_integer(port)
    {:ok, listener} = :gen_tcp.listen(0, [ip: @localhost] ++ @tcp)
    {:ok, listen_port} = :inet.port(listener)

    client =
      beam(
        "mqtt_restart_client.exs",
        [Path.join(directory, "client"), Integer.to_string(listen_port)],
        :client
      )

    {:ok, downstream} = :gen_tcp.accept(listener, @timeout)
    :ok = :gen_tcp.close(listener)
    {:ok, upstream} = :gen_tcp.connect(@localhost, port, @tcp, @timeout)

    %Connect{clean_start: clean, client_id: "restart"} = relay(downstream, upstream)
    assert clean == not resumed
    %Connack{session_present: ^resumed, reason_code: 0} = relay(upstream, downstream)
    ready = await(client, ~r/CLIENT \d+\n/)
    [_, client_pid] = Regex.run(~r/CLIENT (\d+)/, ready)
    {tx, rx} = if sender == :client, do: {downstream, upstream}, else: {upstream, downstream}
    %{tx: tx, rx: rx, broker: broker, client: client, pids: [broker_pid, client_pid], port: port}
  end

  defp kill_pair(pair) do
    for beam <- [pair.broker, pair.client],
        do: assert(PeerProcess.snapshot(beam).exit_status == nil)

    {_, 0} = System.cmd("kill", ["-KILL" | pair.pids])
    for beam <- [pair.broker, pair.client], do: await(beam, 137)
    :gen_tcp.close(pair.tx)
    :gen_tcp.close(pair.rx)
  end

  defp beam(script, arguments, role) do
    apps =
      case role do
        :client -> [:graviton_mq_client]
        :broker -> [:graviton_mq_storage, :graviton_mq_runtime, :graviton_mq, :hell]
      end

    dependencies =
      apps ++ [:graviton_mq_core, :graviton_mq_amqp10, :graviton_mq_mqtt, :telemetry, :ex_ssl]

    paths =
      Enum.flat_map(dependencies, fn app ->
        ["-pa", Path.join(List.to_string(:code.lib_dir(app)), "ebin")]
      end)

    args =
      paths ++ ["--erl", "+S 2:2", Path.expand("../support/" <> script, __DIR__)] ++ arguments

    start_supervised!({PeerProcess, executable: System.find_executable("elixir"), args: args},
      id: make_ref()
    )
  end

  defp host(client, request) do
    command(client, request)
    done(client, request)
  end

  defp command(child, request), do: assert(PeerProcess.command(child, request <> "\n"))
  defp done(client, request), do: await(client, "DONE " <> request <> "\n")

  defp await(child, target),
    do: await(child, target, System.monotonic_time(:millisecond) + @timeout)

  defp await(child, target, deadline) do
    %{output: output, exit_status: status} = PeerProcess.snapshot(child)

    cond do
      target == 137 and status == 137 ->
        :ok

      status != nil or System.monotonic_time(:millisecond) >= deadline ->
        flunk("waiting for #{inspect(target)}, exit #{inspect(status)}: #{output}")

      target != 137 and output =~ target ->
        output

      true ->
        Process.sleep(10)
        await(child, target, deadline)
    end
  end

  defp relay(src, dest), do: forward(src, dest, true)

  defp forward(src, dest, deliver?) do
    {frame, packet} = frame(src)
    if deliver?, do: :ok = :gen_tcp.send(dest, frame)
    packet
  end

  # Only these small, fixed test packets use a one-byte Remaining Length.
  defp frame(socket) do
    {:ok, <<header, size>>} = :gen_tcp.recv(socket, 2, @timeout)
    assert size < 128

    body =
      if size > 0 do
        {:ok, bytes} = :gen_tcp.recv(socket, size, @timeout)
        bytes
      else
        <<>>
      end

    wire = <<header, size, body::binary>>
    {:ok, packet, <<>>} = Packet.decode(wire, :v5)
    {wire, packet}
  end

  defp subscriber(port, resumed) do
    {:ok, socket} = :gen_tcp.connect(@localhost, port, @tcp, @timeout)

    send_packet(socket, %Connect{
      version: :v5,
      clean_start: not resumed,
      client_id: "check",
      properties: [session_expiry_interval: 120]
    })

    {_, %Connack{session_present: ^resumed, reason_code: 0}} = frame(socket)
    socket
  end

  defp seed(port) do
    socket = subscriber(port, false)
    send_packet(socket, %Subscribe{packet_id: 1, subscriptions: [{"q", 1}]})
    {_, %Suback{reason_codes: [1]}} = frame(socket)
    :ok = :gen_tcp.send(socket, <<0xE0, 0>>)
    assert {:error, :closed} = :gen_tcp.recv(socket, 0, @timeout)
  end

  defp verify_subscription(port) do
    socket = subscriber(port, true)

    for body <- ["once", "next"] do
      {_, %Publish{qos: 1, topic: "q", payload: ^body, packet_id: id}} = frame(socket)
      :ok = :gen_tcp.send(socket, <<0x40, 2, id::16>>)
    end

    barrier(socket)
    :gen_tcp.close(socket)
  end

  defp barrier(socket) do
    :ok = :gen_tcp.send(socket, <<0xC0, 0>>)
    assert {:ok, <<0xD0, 0>>} = :gen_tcp.recv(socket, 2, @timeout)
  end

  defp send_packet(socket, packet) do
    {:ok, wire} = Packet.encode(packet)
    :ok = :gen_tcp.send(socket, wire)
  end
end
