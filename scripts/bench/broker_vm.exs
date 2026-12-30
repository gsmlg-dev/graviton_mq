# Broker VM for scripts/bench/run.exs (S5a). Runs without Mix:
#   elixir -pa <ebin>... scripts/bench/broker_vm.exs <mqtt|amqp> <memory|durable> <directory> <address>
# Prints "READY <os_pid> <mqtt_port> <amqp_port>" (0 = protocol not enabled),
# answers each "STATUS" stdin line with "STATUS <json>", and stops on stdin EOF.
[protocol, storage, directory, address | options] = System.argv()
true = protocol in ["mqtt", "amqp"] and storage in ["memory", "durable"]
{:ok, _} = Application.ensure_all_started(:graviton_mq_runtime)
:ok = Logger.configure(level: :warning)

alias GravitonMQBench.{Observation, Timeline}

{observations, timeline, interval} =
  case options do
    ["fairness" | _] ->
      Code.require_file("observation.exs", __DIR__)
      t = Timeline.start()
      {Observation.start(t), t, Observation.interval()}

    [] ->
      {nil, nil, 0}
  end

listeners = [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]

mqtt =
  [
    auth: :anonymous,
    listeners: listeners,
    max_connections: 256,
    max_sessions: 256,
    max_inflight: 1_024,
    # One subscriber may have a full window queued before its writer
    # runs. Allow 16 KiB bodies plus headers and control packets.
    max_writer_packets: 1_024 + 64,
    max_writer_bytes: 20 * 1_048_576,
    max_write_bytes: 20 * 1_048_576,
    max_pending_deliveries: 262_144,
    max_pending_bytes: 268_435_456,
    max_session_bytes: 268_435_456
  ] ++
    if(storage == "durable",
      do: [persistence: [directory: Path.join(directory, "mqtt"), stream_id: "s5a-bench-mqtt"]],
      else: []
    )

# Keep the one-slot setup usable with a compiled 0.8.0 broker. The default
# 4 MiB session reservation can otherwise cap a 16-slot run at four messages.
{target_options, wal_options} =
  case options do
    ["fairness", slots, delay] ->
      n = String.to_integer(slots)
      true = n in 1..16

      target =
        [
          max_recoverable_links: 64,
          endpoint_options: [session_options: [max_incoming_bytes: 16_777_216]]
        ] ++
          if(n == 1, do: [], else: [max_pending_publications_per_link: n])

      {target,
       GravitonMQBench.Observation.sync_delay_options(observations, String.to_integer(delay))}

    _ ->
      {[], []}
  end

amqp10 =
  [
    container_id: "s5a-bench",
    auth: :anonymous,
    queues: [address],
    listeners: listeners,
    max_connections: 256,
    max_auth_jobs: 128,
    queue_options: [max_messages: 1_000_000, max_bytes: 1_073_741_824]
  ] ++
    target_options ++
    if(storage == "durable",
      do: [
        persistence:
          [directory: Path.join(directory, "amqp"), stream_id: "s5a-bench-amqp"] ++ wal_options
      ],
      else: []
    )

protocol_options = if protocol == "mqtt", do: [mqtt: mqtt], else: [amqp10: amqp10]

{:ok, instance} =
  GravitonMQ.start_link([name: nil, runtime_supervisor_name: nil] ++ protocol_options)

amqp_status = fn source ->
  call = fn -> GravitonMQ.amqp10_status(instance) end
  if timeline, do: Observation.status(timeline, address, call, source), else: call.()
end

metrics = fn ->
  snapshot = Map.put(Timeline.snapshot(timeline), :status_interval_ms, interval)
  Map.put(Observation.snapshot(observations), :timeline, snapshot)
end

status = fn ->
  if protocol == "mqtt" do
    {:ok, status} = GravitonMQ.status(instance)

    Map.take(status, [:profile, :storage, :connections, :sessions, :pending_deliveries, :prepared])
  else
    {:ok, status} = amqp_status.(:foreground)

    queue =
      case Map.fetch!(status.queues, address) do
        %{} = queue ->
          Map.take(queue, [
            :storage,
            :messages,
            :ready,
            :inflight,
            :publishers,
            :pending_publications,
            :accepted_publications,
            :partial_publications,
            :publication_bytes,
            :oldest_publication_ms
          ])

        state ->
          %{state: state}
      end

    %{
      profile: status.profile,
      connections: status.connections,
      queue: queue,
      runtime_version: to_string(Application.spec(:graviton_mq_runtime, :vsn)),
      suspended_links: status.suspended_links
    }
  end
end

port = fn
  "mqtt" ->
    {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.status(instance)
    port

  "amqp" ->
    {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(instance)
    port
end

{mqtt_port, amqp_port} =
  if protocol == "mqtt", do: {port.("mqtt"), 0}, else: {0, port.("amqp")}

poller = if timeline, do: Observation.poll(interval, fn -> amqp_status.(:periodic) end)
IO.puts("READY #{System.pid()} #{mqtt_port} #{amqp_port}")

Stream.repeatedly(fn -> IO.gets("") end)
|> Enum.reduce_while(:running, fn
  "METRICS\n", state when observations != nil ->
    IO.puts("STATUS " <> IO.iodata_to_binary(:json.encode(metrics.())))
    {:cont, state}

  "STATUS\n", state ->
    IO.puts("STATUS " <> IO.iodata_to_binary(:json.encode(status.())))
    {:cont, state}

  "DIAG_METRICS\n", state when observations != nil ->
    IO.puts("DIAG_METRICS " <> IO.iodata_to_binary(:json.encode(metrics.())))
    {:cont, state}

  "DIAG_STATUS\n", state when observations != nil ->
    started = Timeline.now_unix_us(timeline)

    counters =
      case amqp_status.(:foreground) do
        {:ok, status} ->
          counts = Map.take(status, [:connections, :links, :queue_requests, :queue_fences])

          queue =
            case Map.fetch!(status.queues, address) do
              %{} = q ->
                Map.take(q, [:storage, :messages, :ready, :inflight, :pending_publications])

              other ->
                %{state: other}
            end

          Map.merge(counts, %{queues: map_size(status.queues), queue: queue})

        {:error, reason} ->
          %{error: reason}
      end

    at = Timeline.now_unix_us(timeline)
    result = Map.merge(counters, %{duration_us: at - started, at_unix_us: at})
    IO.puts("DIAG_STATUS " <> IO.iodata_to_binary(:json.encode(result)))
    {:cont, state}

  line, state when is_binary(line) ->
    {:cont, state}

  _eof_or_error, state ->
    {:halt, state}
end)

if poller, do: Process.exit(poller, :kill)
:ok = Supervisor.stop(instance)

if timeline do
  :ok = :telemetry.detach(Observation)
  Timeline.stop(timeline)
end

File.rm_rf!(directory)
