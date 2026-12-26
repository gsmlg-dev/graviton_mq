defmodule GravitonMQ.Runtime.MQTT.ConfigTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.Runtime.MQTT.Config

  test "an enabled broker requires an explicit policy and accepts no implicit listener" do
    assert {:error, :invalid_mqtt_options} = Config.build([])

    assert {:ok, %{auth: :anonymous, auth_mode: :local, listeners: [], host_principal: nil}} =
             Config.build(auth: :anonymous)
  end

  defmodule Policy do
    def authenticate(_, _), do: {:ok, :anonymous}
    def authorize(_, _, _, _), do: :ok
  end

  test "a callback returning an anonymous principal cannot opt out of its deadline" do
    assert {:ok, %{auth_mode: :callback}} = Config.build(auth: {Policy, []})
    assert {:error, :invalid_mqtt_options} = Config.build(auth: {Policy, []}, auth_mode: :local)
  end

  test "normalizes explicit loopback ephemeral listeners and bounds" do
    assert {:ok, config} =
             Config.build(
               auth: :anonymous,
               host_principal: :trusted_host,
               max_connections: 4,
               max_packet_size: 512,
               listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
             )

    assert [%{id: 0, transport: :tcp, ip: {127, 0, 0, 1}, port: 0}] =
             Enum.map(config.listeners, &Map.take(&1, [:id, :transport, :ip, :port]))

    assert config.machine_options[:max_connections] == 4
    assert config.limits.max_packet_size == 512
  end

  test "rejects invalid resources, callbacks, version and listener configuration" do
    for options <- [
          [versions: [:v3_1]],
          [versions: [:v5, :v5]],
          [versions: []],
          [typo: true],
          [auth: nil],
          [auth: {__MODULE__, []}],
          [max_connections: 0],
          [max_pending_bytes: -1],
          [auth_concurrency: 0],
          [auth_timeout: 0],
          [send_timeout: 60_001],
          [max_inflight: 65_536],
          [receive_maximum: 65_536],
          [max_packet_size: 0],
          [persistence: []],
          [persistence: [directory: "relative", stream_id: "mqtt"]],
          [persistence: [directory: "/tmp/durable"]],
          [persistence: [directory: "/tmp/durable", stream_id: "mqtt", max_snapshot_bytes: 0]],
          [persistence: [directory: "/tmp/durable", stream_id: "mqtt", max_log_bytes: 1]],
          [listeners: [[port: 0]]],
          [listeners: [[transport: :websocket, ip: {127, 0, 0, 1}, port: 0]]],
          [listeners: [[transport: :tcp, ip: {300, 0, 0, 1}, port: 0]]],
          [listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: -1]]],
          [listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0, active: true]]],
          [
            listeners: [
              [id: :same, transport: :tcp, ip: {127, 0, 0, 1}, port: 0],
              [id: :same, transport: :tcp, ip: {127, 0, 0, 1}, port: 0]
            ]
          ]
        ] do
      assert {:error, :invalid_mqtt_options} =
               Config.build(Keyword.merge([auth: :anonymous], options))
    end
  end

  test "TLS listener options are validated by key with explicit error terms" do
    tls = fn options ->
      Config.build(
        auth: :anonymous,
        listeners: [[transport: :tls, ip: {127, 0, 0, 1}, port: 0, tls_options: options]]
      )
    end

    identity = [certfile: "cert.pem", keyfile: "key.pem"]

    assert {:ok, %{listeners: [%{transport: :tls, tls_options: ^identity}]}} = tls.(identity)
    assert {:error, {:invalid_tls_option, :certfile}} = tls.([])

    assert {:error, {:invalid_tls_option, :certfile}} =
             Config.build(
               auth: :anonymous,
               listeners: [[transport: :tls, ip: {127, 0, 0, 1}, port: 0]]
             )

    for key <-
          ~w(active packet send_timeout secure_renegotiate reuse_sessions honor_cipher_order)a do
      assert {:error, {:unsupported_tls_option, ^key}} = tls.(identity ++ [{key, true}])
    end

    assert {:error, {:unsupported_tls_option, :versions}} =
             tls.(identity ++ [versions: [:"tlsv1.3", :"tlsv1.2"]])

    # The runtime owns the per-delivery bound; it is not a user option.
    assert {:error, {:unsupported_tls_option, :active_chunk_size}} =
             tls.(identity ++ [active_chunk_size: 16_384])

    # In-memory identities are accepted (gsmlg-dev/http_fetch#168 is fixed).
    in_memory = [certs_keys: [%{cert: <<48>>, key: {:RSAPrivateKey, <<48>>}}]]
    assert {:ok, %{listeners: [%{tls_options: ^in_memory}]}} = tls.(in_memory)

    assert {:error, {:invalid_tls_option, :fail_if_no_peer_cert}} =
             tls.(identity ++ [fail_if_no_peer_cert: true])

    # TCP listeners still take no TLS options at all.
    assert {:error, :invalid_mqtt_options} =
             Config.build(
               auth: :anonymous,
               listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0, tls_options: identity]]
             )
  end

  test "Topic Alias limits pass through and are validated by the machine" do
    assert {:ok, config} =
             Config.build(
               auth: :anonymous,
               topic_alias_maximum: 0,
               max_outbound_topic_aliases: 4,
               max_alias_bytes: 134_217_728
             )

    assert config.machine_options[:topic_alias_maximum] == 0
    assert config.machine_options[:max_outbound_topic_aliases] == 4

    for options <- [
          [topic_alias_maximum: -1],
          [topic_alias_maximum: 65_536],
          [max_outbound_topic_aliases: 65_536],
          [max_alias_bytes: -1]
        ] do
      assert {:error, :invalid_mqtt_options} = Config.build([auth: :anonymous] ++ options),
             inspect(options)
    end

    for options <- [
          [max_alias_bytes: 0],
          [max_connections: 4_096, topic_alias_maximum: 65_535, max_alias_bytes: 134_217_728]
        ] do
      assert {:error, :alias_bytes_exceeded} = Config.build([auth: :anonymous] ++ options),
             inspect(options)
    end

    assert {:ok, config} =
             Config.build(auth: :anonymous, topic_alias_maximum: 0, max_alias_bytes: 0)

    assert config.machine_options[:max_alias_bytes] == 0
  end

  # Upgrade compatibility: before Topic Alias support any max_connections
  # started; without an explicit max_alias_bytes the machine derives the bound.
  test "configurations without max_alias_bytes start for any connection limit" do
    for max_connections <- [205, 4_096, 65_536] do
      assert {:ok, config} = Config.build(auth: :anonymous, max_connections: max_connections)
      refute Keyword.has_key?(config.machine_options, :max_alias_bytes)
    end
  end

  test "feature switches are booleans mapped to machine availability flags" do
    assert {:ok, config} = Config.build(auth: :anonymous, subscription_identifiers: false)
    assert config.machine_options[:subscription_identifiers] == 0
    assert {:ok, config} = Config.build(auth: :anonymous, subscription_identifiers: true)
    assert config.machine_options[:subscription_identifiers] == 1
    assert {:ok, config} = Config.build(auth: :anonymous)
    refute Keyword.has_key?(config.machine_options, :subscription_identifiers)

    assert {:error, :invalid_mqtt_options} =
             Config.build(auth: :anonymous, subscription_identifiers: 1)

    assert {:ok, config} = Config.build(auth: :anonymous, shared_subscriptions: false)
    assert config.machine_options[:shared_subscriptions] == 0
    assert {:ok, config} = Config.build(auth: :anonymous, shared_subscriptions: true)
    assert config.machine_options[:shared_subscriptions] == 1

    assert {:error, :invalid_mqtt_options} =
             Config.build(auth: :anonymous, shared_subscriptions: 0)
  end
end
