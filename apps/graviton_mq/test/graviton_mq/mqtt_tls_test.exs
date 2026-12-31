Code.require_file("../../../graviton_mq_runtime/test/support/tls.exs", __DIR__)

defmodule GravitonMQ.MQTTBroker.TLSTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias GravitonMQ.MQTT.Codec.Packet
  alias GravitonMQ.MQTT.Packet.{Connack, Disconnect, Suback, Unsuback}
  alias GravitonMQ.Runtime.HellHandoff
  alias GravitonMQ.Runtime.MQTT.Listener
  alias GravitonMQ.Runtime.Test.TLS

  @compile {:no_warn_undefined, :ssl}
  @moduletag timeout: 30_000

  defmodule Policy do
    def authenticate(credentials, options) do
      send(options[:observer], {:peer, credentials.client_id, credentials.peer})
      {:ok, :client}
    end

    def authorize(_principal, _action, _resource, _options), do: :ok
  end

  setup_all do
    # Keep lazy code loading out of the separate 500 ms TLS and MQTT
    # CONNECT budgets. The cold diagnostic retains on-demand loading.
    unless System.get_env("GRAVITON_TLS_PROBE") == "cold" do
      TLS.ensure_ssl!()
      apps = [:ssl, :public_key, :ex_ssl, :graviton_mq_mqtt]
      modules = Enum.flat_map(apps, &Application.spec(&1, :modules))
      :ok = :code.ensure_modules_loaded(modules)
    end

    %{certificates: TLS.certificates!()}
  end

  test "a verified TLS 1.3 client completes CONNECT and PINGREQ; the server socket is TLS 1.3",
       %{certificates: certificates} do
    instance = broker(certificates)
    socket = tls_connected(port(instance), certificates, "tls-round-trip")
    assert_ping(socket)

    assert {:ok, information} = SSL.connection_information(server_socket(connection!(instance)))
    assert information[:protocol] == :"tlsv1.3"
    assert information[:peer_authenticated] == false
  end

  # T2
  test "a TLS 1.2-only client is refused during the handshake and reaches no owner",
       %{certificates: certificates} do
    instance = broker(certificates, auth: {Policy, observer: self()})

    assert {:error, {:tls_alert, {:protocol_version, _description}}} =
             TLS.connect(port(instance), certificates, versions: [:"tlsv1.2"])

    refute_receive {:peer, _client_id, _peer}, 100
    assert %{active: 0} = DynamicSupervisor.count_children(connections(instance))
    assert %{connections: 0, sessions: 0} = status(instance)
  end

  # T3: optional client certificate under verify_peer
  test "optional client certificates give exact peer facts and agree with ex_ssl",
       %{certificates: certificates} do
    instance =
      broker(certificates, [auth: {Policy, observer: self()}],
        cacertfile: certificates.ca,
        verify: :verify_peer,
        fail_if_no_peer_cert: false
      )

    port = port(instance)
    anonymous = tls_connected(port, certificates, "no-certificate")

    assert_receive {:peer, "no-certificate",
                    %{certificate: nil, certificate_verified: false, transport: :tls}}

    assert {:ok, information} = SSL.connection_information(server_socket(connection!(instance)))
    assert information[:peer_authenticated] == false
    :ok = :ssl.close(anonymous)
    assert eventually(fn -> status(instance).connections == 0 end)

    _identified =
      tls_connected(port, certificates, "with-certificate", TLS.client_identity(certificates))

    client_der = certificates.client_der

    assert_receive {:peer, "with-certificate",
                    %{certificate: ^client_der, certificate_verified: true, transport: :tls}}

    assert {:ok, information} = SSL.connection_information(server_socket(connection!(instance)))
    assert information[:peer_authenticated] == :client

    refused!(TLS.connect(port, certificates, TLS.stranger_identity(certificates)))
    refute_receive {:peer, "refused", _peer}, 200
  end

  # T3: required client certificate
  test "a required client certificate refuses an anonymous client and admits a trusted one",
       %{certificates: certificates} do
    instance =
      broker(certificates, [auth: {Policy, observer: self()}],
        cacertfile: certificates.ca,
        verify: :verify_peer,
        fail_if_no_peer_cert: true
      )

    port = port(instance)
    refused!(TLS.connect(port, certificates))
    refute_receive {:peer, "refused", _peer}, 200

    _identified = tls_connected(port, certificates, "required", TLS.client_identity(certificates))
    client_der = certificates.client_der
    assert_receive {:peer, "required", %{certificate: ^client_der, certificate_verified: true}}
  end

  # T3: verify_none requests no certificate
  test "a listener without verify_peer requests no client certificate",
       %{certificates: certificates} do
    instance = broker(certificates, auth: {Policy, observer: self()})

    _socket =
      tls_connected(
        port(instance),
        certificates,
        "not-requested",
        TLS.client_identity(certificates)
      )

    assert_receive {:peer, "not-requested",
                    %{certificate: nil, certificate_verified: false, transport: :tls}}
  end

  # T4 (listener level; replaces the old Connection-level handshake test)
  test "silent and stalled TLS peers are closed within connect_timeout before any Connection",
       %{certificates: certificates} do
    instance = broker(certificates, auth: {Policy, observer: self()}, connect_timeout: 300)

    for prefix <- [<<>>, <<22, 3, 1, 0, 64, 1, 0, 0, 60>>] do
      {:ok, raw} =
        :gen_tcp.connect({127, 0, 0, 1}, port(instance), [:binary, active: false], 1_000)

      started = System.monotonic_time(:millisecond)
      :ok = :gen_tcp.send(raw, prefix)
      assert {:error, :timeout} = :gen_tcp.recv(raw, 0, 150)
      assert %{active: 0} = DynamicSupervisor.count_children(connections(instance))
      assert %{connections: 0} = status(instance)
      assert :closed = closed(raw, started + 2_000)
      elapsed = System.monotonic_time(:millisecond) - started
      assert elapsed >= 250 and elapsed < 1_500, "closed after #{elapsed} ms"
    end

    refute_received {:peer, _client_id, _peer}
  end

  @tag :tls_connect_deadline
  test "a silent MQTT peer after TLS reaches the owner but never creates a session or a write",
       %{certificates: certificates} do
    instance = broker(certificates, auth: {Policy, observer: self()})
    %{owner: owner} = status(instance)
    id = make_ref()

    :ok =
      :telemetry.attach(
        id,
        [:graviton_mq, :mqtt, :transition],
        &__MODULE__.observe_connect/4,
        {owner, self()}
      )

    on_exit(fn -> :telemetry.detach(id) end)
    assert {:ok, socket} = TLS.connect(port(instance), certificates)
    on_exit(fn -> :ssl.close(socket) end)

    # Hell starts the MQTT Connection only after a successful server
    # handshake. Send no CONNECT and verify the owner's transition order.
    for {expected, active} <- [connection_open: 1, connection_down: 0] do
      assert_receive {:owner_step, operation, connections, sessions, writes}, 2_000
      assert {operation, connections, sessions, writes} == {expected, active, 0, 0}
    end

    assert {:error, :closed} = :ssl.recv(socket, 0, 2_000)
    assert %{owner: ^owner, connections: 0, sessions: 0} = status(instance)
    refute_received {:owner_step, :control, _, _, _}
    refute_received {:owner_step, :write_result, _, _, _}
    refute_received {:peer, _, _}
  end

  def observe_connect(_, counts, %{operation: operation}, {owner, observer})
      when owner == self() and operation != :tick do
    send(observer, {:owner_step, operation, counts.connections, counts.sessions, counts.writes})
  end

  def observe_connect(_, _, _, _), do: :ok

  # T5
  test "a Writer blocked by a non-reading TLS peer does not stop the peer's DISCONNECT",
       %{certificates: certificates} do
    instance =
      broker(certificates,
        send_timeout: 3_000,
        max_writer_bytes: 8_388_608,
        max_pending_bytes: 16_777_216
      )

    %{owner: owner} = status(instance)
    socket = tls_connected(port(instance), certificates, "slow-reader", recbuf: 8_192)
    subscribe!(socket)
    connection = connection!(instance)
    writer = :sys.get_state(connection).writer
    monitor = monitor!(connection)
    assert fill_until_blocked(instance, owner, writer)

    sent = System.monotonic_time(:millisecond)
    :ok = :ssl.send(socket, <<0xE0, 0>>)
    # The broker processes the DISCONNECT (ending the Clean Start session)
    # while the Writer is still blocked. It closes the Connection only once
    # the pending write settles, so the DOWN follows send_timeout.
    assert eventually(fn -> status(instance).sessions == 0 end)
    assert System.monotonic_time(:millisecond) - sent < 2_000
    assert {:ok, _queued} = in_tls_send(writer)
    assert %{connections: 1} = status(instance)
    assert_receive {:DOWN, ^monitor, :process, ^connection, _reason}, 4_000
    assert eventually(fn -> status(instance).connections == 0 end)
  end

  test "a Writer blocked by a non-reading TLS peer closes by send_timeout and never hangs",
       %{certificates: certificates} do
    instance =
      broker(certificates,
        send_timeout: 1_000,
        max_writer_bytes: 8_388_608,
        max_pending_bytes: 16_777_216
      )

    %{owner: owner} = status(instance)
    socket = tls_connected(port(instance), certificates, "stuck-reader", recbuf: 8_192)
    subscribe!(socket)
    connection = connection!(instance)
    writer = :sys.get_state(connection).writer
    monitor = monitor!(connection)
    assert fill_until_blocked(instance, owner, writer)
    assert_receive {:DOWN, ^monitor, :process, ^connection, _reason}, 4_000
    assert eventually(fn -> status(instance).connections == 0 end)
  end

  # T6 (spec §4.3; gsmlg-dev/http_fetch#169 fixed in ex_ssl rc.17). The
  # runtime sets active_chunk_size: 16_384 on TLS listeners. The Connection is
  # a sensitive process (no tracing), so its own bound observes the chunks:
  # it closes on held + arriving bytes > max_packet_size + 16_384 = 16_512, so
  # every delivery of the read-ahead stays within 16 KiB + 128 bytes.
  @tag :tls_pipeline
  test "more than 1 MiB of small packets pipelined to a suspended TLS Connection are all processed in order",
       %{certificates: certificates} do
    instance = broker(certificates, max_packet_size: 128, max_writer_packets: 100_000)
    if System.get_env("GRAVITON_TLS_PROBE") in ["1", "cold"], do: observe_pipeline(instance)
    socket = tls_connected(port(instance), certificates, "pipeline")
    connection = connection!(instance)
    monitor = monitor!(connection)
    count = 12_000
    filter = "pipeline/" <> String.duplicate("f", 81)
    # UNSUBSCRIBE of an absent filter: 97 bytes, answered by UNSUBACK 0x11.
    packets =
      for id <- 1..count, into: <<>>, do: <<0xA2, 95, id::16, 0, 90::16, filter::binary>>

    assert byte_size(packets) > 1_048_576
    :ok = :sys.suspend(connection)

    sender =
      try do
        sender = Task.async(fn -> :ssl.send(socket, [packets, <<0xC0, 0>>]) end)
        # Let ex_ssl read ahead while the Connection cannot arm.
        Process.sleep(300)
        sender
      after
        :ok = :sys.resume(connection)
      end

    deadline = System.monotonic_time(:millisecond) + 15_000
    {acks, rest} = receive_packets(socket, count, <<>>, {:unsuback, deadline})
    assert Enum.all?(acks, &match?(%Unsuback{reason_codes: [0x11]}, &1))
    assert Enum.map(acks, & &1.packet_id) == Enum.to_list(1..count)
    {[pingresp], <<>>} = receive_packets(socket, 1, rest, {:pingresp, deadline})
    assert pingresp.__struct__ == GravitonMQ.MQTT.Packet.Pingresp
    assert :ok = Task.await(sender, 15_000)
    refute_received {:DOWN, ^monitor, :process, ^connection, _reason}

    # The per-packet limit still applies.
    :ok = :ssl.send(socket, <<0x30, 0xFF, 0x7F>>)
    assert %Disconnect{reason_code: 0x95} = receive_packet(socket)
  end

  @tag :tls_pressure
  test "a suspended TLS writer drains admitted PINGRESPs before closing at the write limit",
       %{certificates: certificates} do
    instance = broker(certificates, max_writes: 2)
    socket = tls_connected(port(instance), certificates, "limited")
    writer = :sys.get_state(connection!(instance)).writer
    %{owner: owner} = status(instance)

    :ok = :sys.suspend(writer)

    try do
      # Wait for the CONNACK result before charging the two PINGRESPs.
      assert eventually(fn -> map_size(:sys.get_state(owner).machine.writes) == 0 end)
      :ok = :ssl.send(socket, :binary.copy(<<0xC0, 0>>, 3))
      assert eventually(fn -> status(instance).sessions == 0 end)
      [%{closing: :write_limit, pending: pending}] = Map.values(:sys.get_state(owner).connections)
      assert MapSet.size(pending) == 2
    after
      :ok = :sys.resume(writer)
    end

    assert {:ok, <<0xD0, 0, 0xD0, 0>>} = :ssl.recv(socket, 4, 2_000)
    assert {:error, :closed} = :ssl.recv(socket, 0, 2_000)
    assert eventually(fn -> status(instance).connections == 0 end)
  end

  # T7
  test "a TLS listener failure closes its own connections; the TCP sibling and owner state survive",
       %{certificates: certificates} do
    instance =
      broker(certificates,
        listeners: [
          tls_listener(certificates),
          [id: :tcp, transport: :tcp, ip: {127, 0, 0, 1}, port: 0]
        ]
      )

    %{owner: owner} = status(instance)
    tls = tls_connected(port(instance, :tls), certificates, "tls-casualty")
    tcp = tcp_connected(port(instance, :tcp), "tcp-survivor")
    listener = listener!(instance, :tls)
    listener_monitor = monitor!(listener)

    capture_log(fn ->
      Process.exit(listener, :kill)
      assert_receive {:DOWN, ^listener_monitor, :process, ^listener, :killed}, 1_000
      assert {:error, _closed} = :ssl.recv(tls, 0, 2_000)

      assert eventually(fn ->
               replacement = find_listener(instance, :tls)
               is_pid(replacement) and replacement != listener
             end)

      :ok = :gen_tcp.send(tcp, <<0xC0, 0>>)
      assert {:ok, <<0xD0, 0>>} = :gen_tcp.recv(tcp, 2, 1_000)
      assert eventually(fn -> match?(%{owner: ^owner, connections: 1}, status(instance)) end)

      replacement = tls_connected(port(instance, :tls), certificates, "tls-after")
      assert_ping(replacement)
    end)
  end

  # T8
  test "a TLS listener on a fixed port rebinds the same port after repeated kills",
       %{certificates: certificates} do
    port = free_port()
    instance = broker(certificates, listeners: [tls_listener(certificates, [], :tls, port)])
    %{owner: owner} = status(instance)

    capture_log(fn ->
      for round <- 1..3 do
        listener = listener!(instance, :tls)
        listener_monitor = monitor!(listener)
        Process.exit(listener, :kill)
        assert_receive {:DOWN, ^listener_monitor, :process, ^listener, :killed}, 1_000

        assert eventually(fn ->
                 replacement = find_listener(instance, :tls)
                 is_pid(replacement) and replacement != listener
               end)

        assert %{owner: ^owner} = status(instance)
        assert port(instance) == port
        assert_ping(tls_connected(port, certificates, "fixed-port-#{round}"))
      end
    end)
  end

  # T9 (spec §4.10). gsmlg-dev/http_fetch#168 is fixed in rc.17: Hell redacts
  # secret transport options, so an in-memory key is accepted. The password
  # is still passed to ex_ssl as a closure.
  test "a key password and an in-memory key never reach Hell telemetry, process status or logs",
       %{certificates: certificates} do
    password = TLS.password()
    handler = "s1b-privacy-#{System.unique_integer([:positive])}"

    :ok =
      :telemetry.attach_many(
        handler,
        [[:hell, :listener, :start], [:hell, :listener, :stop]],
        &__MODULE__.forward_telemetry/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler) end)
    # The detector itself finds an unredacted key.
    assert leaks?([key: {:PrivateKeyInfo, certificates.key_der}], certificates.key_der)

    in_memory = [
      id: :key,
      transport: :tls,
      ip: {127, 0, 0, 1},
      port: 0,
      tls_options: [
        certfile: certificates.certificate,
        key: {:PrivateKeyInfo, certificates.key_der}
      ]
    ]

    log =
      capture_log(fn ->
        instance =
          broker(certificates,
            listeners: [
              tls_listener(certificates, keyfile: certificates.encrypted_key, password: password),
              in_memory
            ]
          )

        for id <- [:tls, :key] do
          socket = tls_connected(port(instance, id), certificates, "privacy-#{id}")
          assert_ping(socket)
          connection = connection!(instance)
          listener = listener!(instance, id)
          server = :sys.get_state(listener).socket
          hell_listener = child(server, :listener)
          assert {:ok, handlers} = Hell.connection_pids(server)

          terms =
            [
              :sys.get_status(listener),
              :sys.get_status(connection),
              :sys.get_state(hell_listener),
              :sys.get_status(hell_listener),
              :sys.get_state(server),
              Supervisor.which_children(server)
            ] ++ Enum.map(handlers, &:sys.get_status/1)

          for term <- terms, secret <- [password, certificates.key_der] do
            refute leaks?(term, secret)
          end

          :ok = :ssl.close(socket)
          assert eventually(fn -> status(instance).connections == 0 end)
        end

        for id <- [:tls, :key] do
          listener = listener!(instance, id)
          listener_monitor = monitor!(listener)
          Process.exit(listener, :kill)
          assert_receive {:DOWN, ^listener_monitor, :process, ^listener, :killed}, 1_000

          assert eventually(fn ->
                   replacement = find_listener(instance, id)
                   is_pid(replacement) and replacement != listener
                 end)
        end
      end)

    refute leaks?(log, password)
    refute leaks?(log, certificates.key_der)
    events = telemetry_events([])
    assert Enum.count(events, &match?({[:hell, :listener, :start], _}, &1)) >= 4
    assert Enum.any?(events, &match?({[:hell, :listener, :stop], _}, &1))

    for {_event, metadata} <- events, secret <- [password, certificates.key_der] do
      refute leaks?(metadata, secret)
    end
  end

  def forward_telemetry(event, _measurements, metadata, test),
    do: send(test, {:telemetry, event, metadata})

  defp telemetry_events(events) do
    receive do
      {:telemetry, event, metadata} -> telemetry_events([{event, metadata} | events])
    after
      0 -> events
    end
  end

  # A secret leaks if its bytes, or its inspected form, appear in the printed
  # term. The inspected prefix (without the closing ">>") also catches a
  # truncated binary in a log line.
  defp leaks?(term, secret) do
    printed =
      if is_binary(term),
        do: term,
        else: inspect(term, limit: :infinity, printable_limit: :infinity)

    prefix =
      secret
      |> binary_part(0, min(byte_size(secret), 24))
      |> inspect(limit: :infinity)
      |> String.trim_trailing(">>")

    String.contains?(printed, secret) or String.contains?(printed, prefix)
  end

  # Opt-in so the telemetry callback does not change normal T6 scheduling.
  defp observe_pipeline(instance) do
    %{owner: owner, limits: %{max_writes: limit}} = status(instance)
    id = make_ref()
    peak = :atomics.new(1, [])

    :ok =
      :telemetry.attach_many(
        id,
        [
          [:graviton_mq, :mqtt, :transition],
          [:hell, :connection, :ready],
          [:hell, :connection, :stop]
        ],
        &__MODULE__.observe_tls/4,
        {owner, peak}
      )

    on_exit(fn ->
      :telemetry.detach(id)
      IO.puts("TLS pipeline peak_writes=#{:atomics.get(peak, 1)} max_writes=#{limit}")
    end)
  end

  def observe_tls(_, %{writes: writes}, _, {owner, peak}) when owner == self() do
    if writes > :atomics.get(peak, 1), do: :atomics.put(peak, 1, writes)
    :ok
  end

  # Run this probe in isolation. Hell spans are VM-wide and may outlive a test.
  def observe_tls([:hell, :connection, :ready], _, %{handler: HellHandoff}, _),
    do: IO.puts("TLS server stage=ready")

  def observe_tls(
        [:hell, :connection, :stop],
        %{duration: duration},
        %{handler: HellHandoff} = meta,
        _
      ) do
    error = if is_atom(meta[:error]), do: meta[:error] || :none, else: :other
    elapsed = System.convert_time_unit(duration, :native, :millisecond)
    IO.puts("TLS server stage=stop error=#{error} span_ms=#{elapsed}")
  end

  def observe_tls(_, _, _, _), do: :ok

  # Helpers (used by all MQTT TLS tests).

  defp broker(certificates, options \\ [], tls \\ []) do
    start_supervised!(
      {GravitonMQ,
       name: nil,
       runtime_supervisor_name: nil,
       mqtt:
         Keyword.merge(
           [
             auth: :anonymous,
             host_principal: :test_host,
             connect_timeout: 500,
             tick_interval: 10,
             listeners: [tls_listener(certificates, tls)]
           ],
           options
         )},
      id: make_ref()
    )
  end

  defp tls_listener(certificates, tls \\ [], id \\ :tls, port \\ 0),
    do: [
      id: id,
      transport: :tls,
      ip: {127, 0, 0, 1},
      port: port,
      tls_options: TLS.listener_options(certificates, tls)
    ]

  defp status(instance) do
    assert {:ok, status} = GravitonMQ.status(instance)
    status
  end

  defp port(instance, id \\ :tls) do
    %{port: port} = Enum.find(status(instance).listeners, &(&1.id == id))
    port
  end

  defp tls_connected(port, certificates, client_id, options \\ []) do
    started = System.monotonic_time(:millisecond)
    {:ok, socket} = tls_result!(TLS.connect(port, certificates, options), :handshake, started)
    on_exit(fn -> :ssl.close(socket) end)
    :ok = tls_result!(:ssl.send(socket, connect_packet(client_id)), :connect_write, started)
    assert %Connack{reason_code: 0} = receive_packet(socket, :connack)
    socket
  end

  defp tls_result!(result, stage, started, pending \\ nil)

  defp tls_result!({:error, reason}, stage, started, pending) do
    elapsed = System.monotonic_time(:millisecond) - started
    error = if is_atom(reason), do: reason, else: :transport_error
    remaining = if pending, do: " pending=#{pending}", else: ""
    flunk("TLS stage=#{stage} error=#{error} elapsed_ms=#{elapsed}#{remaining}")
  end

  defp tls_result!(result, _, _, _), do: result

  defp tcp_connected(port, client_id) do
    {:ok, socket} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1_000)
    on_exit(fn -> :gen_tcp.close(socket) end)
    :ok = :gen_tcp.send(socket, connect_packet(client_id))
    {:ok, <<0x20, _rest::binary>>} = :gen_tcp.recv(socket, 0, 1_000)
    socket
  end

  defp connect_packet(client_id) do
    # MQTT 5, Clean Start, keep alive 0, no credentials/Will, empty properties.
    body = <<0, 4, "MQTT", 5, 2, 0::16, 0, byte_size(client_id)::16, client_id::binary>>
    <<0x10, byte_size(body), body::binary>>
  end

  defp assert_ping(socket) do
    assert :ok = :ssl.send(socket, <<0xC0, 0>>)
    assert {:ok, <<0xD0, 0>>} = :ssl.recv(socket, 2, 2_000)
  end

  defp receive_packet(socket, stage \\ :packet) do
    {[packet], _rest} =
      receive_packets(socket, 1, <<>>, {stage, System.monotonic_time(:millisecond) + 2_000})

    packet
  end

  # Reads exactly `count` packets; returns them in wire order plus leftovers.
  defp receive_packets(socket, count, bytes, read, packets \\ [])

  defp receive_packets(_socket, 0, bytes, _read, packets), do: {Enum.reverse(packets), bytes}

  defp receive_packets(socket, count, bytes, {stage, deadline} = read, packets) do
    case Packet.decode(bytes, :v5) do
      {:ok, packet, rest} ->
        receive_packets(socket, count - 1, rest, read, [packet | packets])

      {:more, _needed} ->
        started = System.monotonic_time(:millisecond)
        remaining = max(deadline - started, 0)
        {:ok, more} = tls_result!(:ssl.recv(socket, 0, remaining), stage, started, count)

        receive_packets(socket, count, bytes <> more, read, packets)

      other ->
        flunk("unexpected MQTT bytes: #{inspect(other)}")
    end
  end

  defp mqtt_supervisor(instance) do
    instance
    |> child(GravitonMQ.Runtime.Supervisor)
    |> child(GravitonMQ.Runtime.MQTT.Supervisor)
  end

  defp connections(instance), do: child(mqtt_supervisor(instance), :connections)

  defp connection!(instance) do
    supervisor = connections(instance)

    assert eventually(fn -> match?([_], DynamicSupervisor.which_children(supervisor)) end)
    [{_id, connection, _type, _modules}] = DynamicSupervisor.which_children(supervisor)
    connection
  end

  # The MQTT Connection state is a plain map; :sys.get_state/1 bypasses the
  # redacting format_status/1 and also works while the process is suspended.
  defp server_socket(connection), do: :sys.get_state(connection).socket

  defp listener!(instance, id),
    do: child(child(mqtt_supervisor(instance), :listeners), {Listener, id})

  defp find_listener(instance, id) do
    case find_child(mqtt_supervisor(instance), :listeners) do
      nil -> nil
      listeners -> find_child(listeners, {Listener, id})
    end
  end

  defp child(supervisor, id) do
    pid = find_child(supervisor, id)
    assert is_pid(pid)
    pid
  end

  defp find_child(supervisor, id) do
    case List.keyfind(Supervisor.which_children(supervisor), id, 0) do
      {^id, pid, _type, _modules} when is_pid(pid) -> pid
      _ -> nil
    end
  end

  defp subscribe!(socket) do
    # SUBSCRIBE id 1, no properties, "load/#" at QoS 0.
    :ok = :ssl.send(socket, <<0x82, 12, 0, 1, 0, 0, 6, "load/#", 0>>)
    assert %Suback{packet_id: 1, reason_codes: [0]} = receive_packet(socket)
  end

  # Publishes 64 KiB host messages until the Writer is blocked in SSL.send.
  defp fill_until_blocked(instance, owner, writer, remaining \\ 400) do
    cond do
      blocked_in_tls_send?(writer) ->
        true

      remaining == 0 ->
        false

      true ->
        {:ok, reference} =
          GravitonMQ.publish(instance, "load/x", :binary.copy(<<1>>, 65_536), qos: 0)

        assert_receive {:graviton_mq, ^owner, {:operation, ^reference, _result}}, 2_000
        fill_until_blocked(instance, owner, writer, remaining - 1)
    end
  end

  # Blocked: inside SSL.send and still there 200 ms later without consuming a
  # queued write. One sample can catch an ordinary send in progress; queued
  # deliveries may still arrive meanwhile, so the queue may grow.
  defp blocked_in_tls_send?(writer) do
    with {:ok, queued} <- in_tls_send(writer),
         :ok <- Process.sleep(200),
         {:ok, later} when later >= queued <- in_tls_send(writer) do
      true
    else
      _other -> false
    end
  end

  defp in_tls_send(writer) do
    case Process.info(writer, [:current_stacktrace, :message_queue_len]) do
      [current_stacktrace: stack, message_queue_len: queued] ->
        if Enum.any?(stack, &match?({SSL, _, _, _}, &1)), do: {:ok, queued}, else: :error

      nil ->
        :error
    end
  end

  # TLS 1.3: the client may finish before the server rejects its certificate;
  # then the server's alert (or close) is the first read result.
  defp refused!({:error, _reason}), do: :ok

  defp refused!({:ok, socket}) do
    _ = :ssl.send(socket, connect_packet("refused"))
    assert {:error, _reason} = :ssl.recv(socket, 0, 2_000)
  end

  defp closed(raw, deadline) do
    case :gen_tcp.recv(raw, 0, max(deadline - System.monotonic_time(:millisecond), 0)) do
      {:ok, _bytes} -> closed(raw, deadline)
      {:error, reason} -> reason
    end
  end

  defp monitor!(pid) do
    monitor = Process.monitor(pid)
    _ = :sys.get_state(pid)
    monitor
  end

  defp free_port do
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(socket)
    :ok = :gen_tcp.close(socket)
    port
  end

  defp eventually(predicate, timeout \\ 2_000),
    do: eventually_until(predicate, System.monotonic_time(:millisecond) + timeout)

  defp eventually_until(predicate, deadline) do
    cond do
      predicate.() -> true
      System.monotonic_time(:millisecond) >= deadline -> false
      true -> Process.sleep(5) && eventually_until(predicate, deadline)
    end
  end
end
