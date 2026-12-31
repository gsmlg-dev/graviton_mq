defmodule GravitonMQ.Client.AMQP10.Config do
  @moduledoc false

  alias GravitonMQ.AMQP10.Codec.Limits
  alias GravitonMQ.AMQP10.SASL.{Anonymous, Machine, Plain}
  alias GravitonMQ.Client.Transport

  @endpoint_keys ~w(hostname max_frame_size channel_max max_sessions max_pending_operations max_pending_controls max_write_frames max_write_bytes
    control_reserve_frames control_reserve_bytes operation_timeout_ms close_timeout_ms
    idle_timeout_ms session_options)a
  @keys [
          :id,
          :name,
          :host,
          :port,
          :transport,
          :websocket_path,
          :tls_options,
          :observer,
          :container_id,
          :connect_timeout,
          :send_timeout,
          :max_operations,
          :publication_window,
          :max_input_frames_per_turn,
          :max_input_bytes,
          :sasl,
          :allow_insecure_plain,
          :sasl_timeout,
          :reconnect,
          :reconnect_credit,
          :persistence
        ] ++ @endpoint_keys

  def build(options) when is_list(options) do
    # Keyword lookup and the Endpoint's map conversion resolve duplicates
    # differently. The connection and its saved binding must agree.
    if Keyword.keyword?(options) and map_size(Map.new(options)) == length(options) and
         Enum.all?(Keyword.keys(options), &(&1 in @keys)),
       do: assemble(options),
       else: {:error, :invalid_options}
  end

  def build(_options), do: {:error, :invalid_options}

  defp assemble(options) do
    transport = Keyword.get(options, :transport, :tcp)
    container_id = Keyword.get(options, :container_id)

    config = %{
      host: Keyword.get(options, :host, "localhost"),
      port:
        Keyword.get(options, :port, Map.get(%{tcp: 5672, tls: 5671, ws: 80, wss: 443}, transport)),
      websocket_path: Keyword.get(options, :websocket_path, "/amqp"),
      transport: transport,
      tls_options: Keyword.get(options, :tls_options, []),
      observer: Keyword.get(options, :observer),
      name: Keyword.get(options, :name),
      connect_timeout: Keyword.get(options, :connect_timeout, 2_000),
      send_timeout: Keyword.get(options, :send_timeout, 1_000),
      publication_window: Keyword.get(options, :publication_window, :default),
      max_operations: Keyword.get(options, :max_operations, 64),
      max_input_bytes: Keyword.get(options, :max_input_bytes, 1_048_576),
      max_input_frames_per_turn: Keyword.get(options, :max_input_frames_per_turn, 32),
      allow_insecure_plain: Keyword.get(options, :allow_insecure_plain, false),
      sasl_timeout: Keyword.get(options, :sasl_timeout, 5_000),
      persistence: Keyword.get(options, :persistence),
      reconnect_credit: Keyword.get(options, :reconnect_credit)
    }

    frame_size = Keyword.get(options, :max_frame_size, 65_536)
    sasl = sasl(Keyword.get(options, :sasl, :none))
    reconnect = reconnect(Keyword.get(options, :reconnect, []))

    valid =
      valid_host?(config.host) and
        ((transport in [:tcp, :tls] and not Keyword.has_key?(options, :websocket_path)) or
           (transport in [:ws, :wss] and
              GravitonMQ.Client.WebSocket.valid_endpoint?(config.host, config.websocket_path))) and
        is_integer(config.port) and config.port in 1..65_535 and
        is_binary(container_id) and container_id != "" and String.valid?(container_id) and
        is_pid(config.observer) and valid_name?(config.name) and
        is_integer(frame_size) and frame_size in 512..16_777_216 and
        valid_window?(config.publication_window) and
        is_integer(config.max_operations) and config.max_operations in 1..65_536 and
        is_integer(config.max_input_bytes) and config.max_input_bytes in 65_536..16_777_216 and
        config.max_input_bytes >= frame_size and
        is_integer(config.max_input_frames_per_turn) and
        config.max_input_frames_per_turn in 1..1_024 and
        is_integer(config.connect_timeout) and config.connect_timeout in 1..3_000 and
        is_integer(config.send_timeout) and config.send_timeout in 1..3_000 and
        Transport.valid_tls_options?(config.tls_options) and
        Keyword.get(config.tls_options, :verify, :verify_peer) == :verify_peer and
        Keyword.get(config.tls_options, :server_name_indication) != :disable and
        valid_session_options?(Keyword.get(options, :session_options, [])) and
        is_boolean(config.allow_insecure_plain) and
        is_integer(config.sasl_timeout) and config.sasl_timeout in 1..10_000 and
        sasl != :invalid and plain_transport?(sasl, transport, config.allow_insecure_plain) and
        encodable?(sasl, Keyword.get(options, :hostname), config.sasl_timeout) and
        reconnect != :invalid and valid_persistence?(config.persistence) and
        valid_credit?(config.reconnect_credit)

    if valid do
      endpoint =
        options
        |> Keyword.take(@endpoint_keys)
        |> Keyword.put(:container_id, container_id)
        |> Keyword.put(:max_frame_size, frame_size)
        |> Keyword.put_new(:max_pending_operations, config.max_operations)

      {:ok,
       config
       |> Map.put(:endpoint_options, endpoint)
       |> Map.put(:limits, %Limits{max_frame_size: frame_size})
       |> Map.put(:sasl, sasl)
       |> Map.put(:reconnect, reconnect)}
    else
      {:error, :invalid_options}
    end
  end

  defp valid_window?(:default), do: true
  defp valid_window?({mode, k}) when mode in [:adaptive, :fixed] and k in 1..65_536, do: true
  defp valid_window?(_), do: false

  # Normalized forms: :none | {:anonymous, trace | nil} |
  # {:plain, username, password | (-> password), authzid | nil}. The
  # credential (or provider) stays in redacted owner state for the connection
  # lifetime so a later reconnect can re-authenticate (owner Q11). A provider
  # runs in the owner's `handle_continue` before the SASL deadline is armed,
  # so it must return promptly; nothing here bounds it.
  defp sasl(:none), do: :none
  defp sasl(:anonymous), do: {:anonymous, nil}

  defp sasl({:anonymous, trace}) do
    case Anonymous.parse(trace) do
      {:ok, trace} -> {:anonymous, trace}
      {:error, _reason} -> :invalid
    end
  end

  defp sasl({:plain, username, password}), do: sasl({:plain, username, password, []})

  defp sasl({:plain, username, password, options}) when is_list(options) do
    authzid =
      if Keyword.keyword?(options) and Keyword.keys(options) -- [:authzid] == [],
        do: Keyword.get(options, :authzid),
        else: :invalid

    probe = if is_function(password, 0), do: "provided", else: password

    if authzid != :invalid and match?({:ok, _}, Plain.new(username, probe, authzid)),
      do: {:plain, username, password, authzid},
      else: :invalid
  end

  defp sasl(_sasl), do: :invalid

  defp valid_persistence?(nil), do: true

  defp valid_persistence?(options) do
    with true <- Keyword.keyword?(options),
         true <- Enum.all?(Keyword.keys(options), &(&1 in [:directory, :max_bytes, :io])),
         dir when is_binary(dir) <- options[:directory],
         true <- Path.type(dir) == :absolute,
         true <- Keyword.get(options, :max_bytes, 8_388_608) in 256..67_108_864,
         io when is_atom(io) <- Keyword.get(options, :io, GravitonMQ.Client.CheckpointStore.IO),
         true <- Code.ensure_loaded?(io) do
      Enum.all?(
        [open: 1, write: 2, sync: 1, close: 1, rename: 2, sync_directory: 1],
        fn {f, arity} -> function_exported?(io, f, arity) end
      )
    else
      _ -> false
    end
  end

  # Mirrors the MQTT client's reconnect policy (owner Q3): 0..100 attempts
  # (0 = one connection, the historical behaviour), exponential delay from
  # `delay` capped at `max_delay`, no jitter, no infinity. Unlike the MQTT
  # config, an invalid policy is reported as the AMQP config's single
  # `{:error, :invalid_options}`.
  defp reconnect(options) when is_list(options) do
    if Keyword.keyword?(options) and
         Enum.all?(Keyword.keys(options), &(&1 in [:max_attempts, :delay, :max_delay])) do
      policy = %{
        max_attempts: Keyword.get(options, :max_attempts, 0),
        delay: Keyword.get(options, :delay, 250),
        max_delay: Keyword.get(options, :max_delay, 5_000)
      }

      if is_integer(policy.max_attempts) and policy.max_attempts in 0..100 and
           is_integer(policy.delay) and policy.delay in 1..60_000 and
           is_integer(policy.max_delay) and policy.max_delay in policy.delay..60_000,
         do: policy,
         else: :invalid
    else
      :invalid
    end
  end

  defp reconnect(_options), do: :invalid

  # Match the SessionEngine capacity domain. Per-session limits, negotiated
  # message size and other Links' reservations are checked on each grant.
  defp valid_credit?(nil), do: true
  defp valid_credit?({slots, bytes}), do: slots in 1..0x7FFF_FFFF and bytes in 1..0x7FFF_FFFF
  defp valid_credit?(_other), do: false

  defp plain_transport?({:plain, _, _, _}, transport, allow_insecure_plain)
       when transport in [:tcp, :ws],
       do: allow_insecure_plain == true

  defp plain_transport?(_sasl, _transport, _allow_insecure_plain), do: true

  # A SASL frame is at most 512 octets; RFC 4616 permits longer messages.
  defp encodable?({:plain, username, password, authzid}, hostname, timeout)
       when is_binary(password) do
    with {:ok, plain} <- Plain.new(username, password, authzid),
         {:ok, _machine} <-
           Machine.new(role: :client, credentials: plain, hostname: hostname, timeout_ms: timeout) do
      true
    else
      _invalid -> false
    end
  end

  defp encodable?(_sasl, _hostname, _timeout), do: true

  defp valid_session_options?(options), do: is_list(options) and Keyword.keyword?(options)

  defp valid_host?(host) when is_binary(host),
    do: host != "" and String.valid?(host) and not String.contains?(host, <<0>>)

  defp valid_host?(host) when is_list(host),
    do: host != [] and Enum.all?(host, &(is_integer(&1) and &1 in 0..0x10FFFF))

  defp valid_host?(host) when is_tuple(host) and tuple_size(host) == 4,
    do: host |> Tuple.to_list() |> Enum.all?(&(is_integer(&1) and &1 in 0..255))

  defp valid_host?(host) when is_tuple(host) and tuple_size(host) == 8,
    do: host |> Tuple.to_list() |> Enum.all?(&(is_integer(&1) and &1 in 0..65_535))

  defp valid_host?(_host), do: false
  defp valid_name?(nil), do: true
  defp valid_name?(name) when is_atom(name), do: true
  defp valid_name?({:global, _name}), do: true
  defp valid_name?({:via, module, _name}) when is_atom(module), do: true
  defp valid_name?(_name), do: false
end
