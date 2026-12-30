# Run through scripts/interop/run.py so Mosquitto/Artemis are real pinned peers:
# mix run --no-start scripts/interop/soak.exs --duration 10 --rate 10 --payload-bytes 2048 --logs /tmp/soak
# Optional --durable exercises both local broker WALs and reopens the drained stores.
# Power loss, TLS, clustering and external broker persistence are outside this probe.
Code.require_file("soak_diagnostics.exs", __DIR__)

defmodule GravitonMQ.Interop.Soak do
  alias GravitonMQ.Interop.SoakDiagnostics, as: Diagnostics
  alias GravitonMQBench.Timeline
  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message
  alias GravitonMQ.AMQP10Client, as: AMQP
  alias GravitonMQ.MQTTClient, as: MQTT

  @roles [:mqtt_client, :amqp_client, :mqtt_broker, :amqp_broker]

  def run(arguments) do
    config = options(arguments)
    File.mkdir_p!(config.logs)
    samples = Path.join(config.logs, "samples.jsonl")

    if File.exists?(samples) or File.exists?(Path.join(config.logs, "summary.json")),
      do: raise("choose a new soak evidence directory")

    {:ok, _} = Application.ensure_all_started(:ssl)
    if config.durable, do: File.mkdir!(Path.join(config.logs, "stores"))
    {:ok, _} = Application.ensure_all_started(:telemetry)
    # The top-level broker is linked to this driver. Keep the coordinator
    # alive long enough to record a broker exit and stop independent peers.
    previous = Process.flag(:trap_exit, true)

    try do
      execute(config, samples)
    after
      Process.flag(:trap_exit, previous)
    end
  end

  defp execute(config, samples) do
    timeline = Timeline.start()

    try do
      run_id = make_ref()

      observed = [
        [:graviton_mq, :amqp10, :stage],
        [:graviton_mq, :amqp10, :status_query] | wal_events()
      ]

      :ok = :telemetry.attach_many(run_id, observed, &Timeline.observe/4, timeline)

      try do
        measure(Map.put(config, :timeline, timeline), samples)
      after
        :telemetry.detach(run_id)
      end
    after
      Timeline.stop(timeline)
    end
  end

  defp measure(config, samples) do
    Process.put(:soak_workers, [])
    Process.put(:soak_os_pids, [])
    Process.put(:soak_broker, nil)
    Process.put(:soak_started, nil)
    Process.put(:soak_last_sample, nil)
    Process.put(:soak_phase, :setup)
    baseline = resources()
    {handler, counters} = track_wal()

    outcome =
      try do
        {:ok, broker} = broker(config)
        Process.put(:soak_broker, broker)

        {_, [%{port: mqtt_port}], [%{port: amqp_port}]} =
          inspect_brokers!(broker, config)

        parent = self()
        start_worker(:mqtt_client, fn -> mqtt_client(parent, config) end)
        start_worker(:amqp_client, fn -> amqp_client(parent, config) end)
        start_worker(:mqtt_broker, fn -> python_peer(parent, :mqtt, mqtt_port, config) end)
        start_worker(:amqp_broker, fn -> python_peer(parent, :amqp, amqp_port, config) end)
        workers = Process.get(:soak_workers)
        ready(broker, MapSet.new(), now() + 20_000)
        started = now()
        Process.put(:soak_started, started)
        Process.put(:soak_phase, :traffic)
        for worker <- workers, do: send(worker.pid, {:go, started})

        record(samples, %{
          event: :start,
          at_unix_us: Timeline.now_unix_us(config.timeline),
          config: Map.drop(config, [:logs, :address, :timeline]),
          baseline: baseline
        })

        results =
          collect(
            broker,
            config,
            baseline,
            samples,
            %{},
            %{},
            started,
            started + config.duration * 1000 + 15_000,
            started
          )

        Process.put(:soak_phase, :drain)
        eventually(fn -> drained?(broker, config) end, now() + 5_000)

        duration = now() - started
        final = broker_status(broker, config)
        verify_health!(broker)
        wal = wal_counts(counters)
        Process.put(:soak_phase, :reopen)
        reopened = verify_stores(broker, config, wal)

        %{
          status: :PASS,
          duration_ms: duration,
          wal: wal,
          reopened: reopened,
          roles: results,
          final_broker: final
        }
      rescue
        error -> failed(Diagnostics.failure(error), counters, config.timeline)
      catch
        :exit, _ -> failed(%{source: :driver, reason: :exit}, counters, config.timeline)
      after
        :telemetry.detach(handler)
      end

    Process.put(:soak_phase, :cleanup)
    cleanup_at = Timeline.now_unix_us(config.timeline)
    cleanup = cleanup(outcome.status)

    # Preserve the first failure even if cleanup also failed.
    outcome =
      if outcome.status == :PASS and not Enum.all?(Map.values(cleanup)) do
        Map.merge(
          outcome,
          failed(%{source: :cleanup, reason: :incomplete}, counters, config.timeline)
        )
      else
        outcome
      end

    # Give an in-flight sync a chance to finish during ordinary teardown.
    # The WAL pass criteria and last complete sample still refer to the run.
    summary =
      Map.merge(outcome, %{
        cleanup: cleanup,
        cleanup_started_at_unix_us: cleanup_at,
        timeline: Timeline.snapshot(config.timeline)
      })

    record(Path.join(config.logs, "summary.json"), summary)
    IO.puts(json(summary))

    if summary.status != :PASS,
      do: raise("soak failed: #{summary.error.source} #{summary.error.reason}")
  end

  defp failed(error, counters, timeline) do
    started = Process.get(:soak_started)
    broker = Process.get(:soak_broker)

    %{
      status: :FAIL,
      failed_at_unix_us: Timeline.now_unix_us(timeline),
      error: error,
      phase: Process.get(:soak_phase),
      elapsed_ms: if(started, do: now() - started),
      broker_alive: is_pid(broker) and Process.alive?(broker),
      last_sample: Process.get(:soak_last_sample),
      host: Diagnostics.host(),
      wal: wal_counts(counters)
    }
  end

  defp options(arguments) do
    {options, rest, invalid} =
      OptionParser.parse(arguments,
        strict: [
          durable: :boolean,
          duration: :integer,
          rate: :integer,
          payload_bytes: :integer,
          logs: :string
        ]
      )

    if rest != [] or invalid != [],
      do: raise("unknown soak arguments: #{inspect({rest, invalid})}")

    duration = Keyword.get(options, :duration, env_integer("GRAVITON_SOAK_SECONDS", 10))
    rate = Keyword.get(options, :rate, env_integer("GRAVITON_SOAK_RATE", 10))
    bytes = Keyword.get(options, :payload_bytes, env_integer("GRAVITON_SOAK_PAYLOAD_BYTES", 2048))

    unless duration in 5..86400 and rate in 1..50 and bytes in 16..16_384,
      do: raise("soak bounds: duration5..86400, rate1..50, payload16..16384")

    unique = System.unique_integer([:positive])

    %{
      durable: Keyword.get(options, :durable, false),
      duration: duration,
      rate: rate,
      payload_bytes: bytes,
      packet_limit: bytes + 1024,
      address: "graviton-g7-soak-#{unique}",
      logs:
        Path.expand(
          Keyword.get(
            options,
            :logs,
            System.get_env("GRAVITON_SOAK_LOGS") ||
              Path.join(System.tmp_dir!(), "graviton-soak-#{unique}")
          )
        )
    }
  end

  defp persistence(%{durable: false}, _), do: nil

  defp persistence(config, role) do
    limit = if role == :mqtt, do: :max_snapshot_bytes, else: :max_record_bytes

    [
      {limit, 524_288},
      directory: Path.join([config.logs, "stores", to_string(role)]),
      stream_id: "soak-#{role}",
      max_log_bytes: 2_097_152
    ]
  end

  # MQTT snapshots are opaque records. AMQP persists queue events.
  @slots [:append, :records, :sync, :compact, :errors]
  defp wal_events, do: for(op <- [:append, :sync, :compact], do: [:graviton_mq, :wal, op])

  defp track_wal do
    id = make_ref()
    counters = Map.new([:opaque, :events], &{&1, :counters.new(length(@slots), [])})
    :ok = :telemetry.attach_many(id, wal_events(), &__MODULE__.wal_event/4, counters)
    {id, counters}
  end

  def wal_event([_, :wal, op], measurements, metadata, counters) do
    ref = Map.fetch!(counters, metadata.mode)

    case {metadata.status, op} do
      {:ok, :append} ->
        :counters.add(ref, 1, 1)
        :counters.add(ref, 2, measurements.records)

      {:ok, :sync} ->
        :counters.add(ref, 3, 1)

      {:ok, :compact} ->
        :counters.add(ref, 4, 1)

      _ ->
        :counters.add(ref, 5, 1)
    end
  end

  defp wal_counts(counters) do
    Map.new([mqtt: :opaque, amqp: :events], fn {role, mode} ->
      counts =
        Map.new(Enum.with_index(@slots, 1), fn {name, i} ->
          {name, :counters.get(Map.fetch!(counters, mode), i)}
        end)

      {role, counts}
    end)
  end

  defp verify_stores(_, %{durable: false}, _), do: nil

  defp verify_stores(broker, config, wal) do
    for {role, counts} <- wal do
      unless counts.errors == 0 and counts.sync > 0 and counts.records > 0,
        do: Diagnostics.fail!(role, :invalid_wal_activity)
    end

    :ok = Supervisor.stop(broker, :normal, 5_000)
    {:ok, fresh} = broker(config)
    Process.put(:soak_broker, fresh)
    eventually(fn -> drained?(fresh, config) end, now() + 5_000)
    status = broker_status(fresh, config)
    verify_health!(fresh)
    true = status.mqtt.sessions == 1
    status
  end

  defp broker(config) do
    listener = [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]

    GravitonMQ.start_link(
      name: nil,
      runtime_supervisor_name: nil,
      mqtt: [
        persistence: persistence(config, :mqtt),
        auth: :anonymous,
        tick_interval: 20,
        listeners: listener,
        max_connections: 4,
        max_sessions: 4,
        max_inflight: 4,
        receive_maximum: 4,
        max_packet_size: config.packet_limit,
        max_prepared: 8,
        max_pending_deliveries: 8,
        max_pending_bytes: 1_048_576,
        max_offline_deliveries: 8,
        max_offline_bytes: 1_048_576
      ],
      amqp10: [
        persistence: persistence(config, :amqp),
        container_id: config.address,
        auth: :anonymous,
        queues: [config.address],
        listeners: listener,
        max_connections: 4,
        max_input_bytes: 65_536,
        queue_options: [
          max_messages: 8,
          max_bytes: 1_048_576,
          max_message_bytes: config.packet_limit,
          max_consumers: 4,
          max_inflight: 4,
          max_batch: 4
        ],
        endpoint_options: [max_frame_size: 512, session_options: session_options(config)]
      ]
    )
  end

  defp session_options(config) do
    [
      max_message_bytes: config.packet_limit,
      max_incoming_bytes: config.packet_limit * 4,
      max_outgoing_bytes: config.packet_limit * 4,
      max_incoming_deliveries: 4,
      max_outgoing_deliveries: 4,
      max_pending: 8,
      incoming_window: 64,
      outgoing_window: 64
    ]
  end

  defp start_worker(role, fun) do
    parent = self()

    {pid, monitor} =
      spawn_monitor(fn ->
        try do
          result = fun.()
          send(parent, {:done, self(), role, result})
        rescue
          error ->
            send(parent, {:failed, role, Diagnostics.failure(error).reason})
        catch
          kind, _ -> send(parent, {:failed, role, kind})
        end
      end)

    Process.put(:soak_workers, [
      %{pid: pid, monitor: monitor, role: role} | Process.get(:soak_workers)
    ])
  end

  defp mqtt_client(parent, config) do
    {:ok, client} =
      MQTT.start_link(
        host: "127.0.0.1",
        port: System.fetch_env!("GRAVITON_MQTT_TEST_PORT") |> String.to_integer(),
        client_id: config.address,
        observer: self(),
        session_expiry_interval: 0,
        max_operations: 4,
        max_inflight: 2,
        max_deliveries: 2,
        receive_maximum: 2,
        max_subscriptions: 2,
        max_packet_size: config.packet_limit,
        tick_interval: 20,
        keep_alive: 10,
        operation_timeout: 5_000
      )

    try do
      connected(client)
      {:ok, [2]} = operation(client, MQTT.subscribe(client, config.address, qos: 2))
      gate(parent)

      result =
        loop(config, parent, :mqtt_client, fn body, qos ->
          :ok = MQTT.request(client, 1)
          {:ok, publication} = MQTT.publish(client, config.address, body, qos: qos)
          expected = if qos == 1, do: :puback, else: :pubcomp
          {:ok, ^expected} = operation(client, {:ok, publication})

          receive do
            {:graviton_mq, ^client, {:delivery, delivery, packet}} ->
              true =
                packet.topic == config.address and packet.payload == body and packet.qos == qos

              :ok = MQTT.ack(client, delivery)
          after
            5_000 -> Diagnostics.fail!(:client, :delivery_timeout)
          end

          eventually(fn -> MQTT.status(client).deliveries == 0 end, now() + 5_000)
          status = MQTT.status(client)
          true = status.pending == 0 and status.phase == :connected
        end)

      :ok = MQTT.disconnect(client)
      result
    after
      stop_client(client)
    end
  end

  defp amqp_client(parent, config) do
    {:ok, client} =
      AMQP.start_link(
        host: System.fetch_env!("ARTEMIS_HOST"),
        port: System.fetch_env!("ARTEMIS_PORT") |> String.to_integer(),
        observer: self(),
        container_id: config.address,
        max_frame_size: 512,
        max_operations: 8,
        max_input_bytes: 65_536,
        session_options: session_options(config)
      )

    try do
      connected(client)
      {:ok, 1} = operation(client, AMQP.open_session(client, 1))
      receiver = {Value.string("soak-receiver"), :receiver}
      sender = {Value.string("soak-sender"), :sender}

      {:ok, ^receiver} =
        operation(
          client,
          AMQP.attach(client, 1, "soak-receiver", :receiver,
            address: Value.string(config.address),
            max_message_bytes: config.packet_limit
          )
        )

      {:ok, ^sender} =
        operation(
          client,
          AMQP.attach(client, 1, "soak-sender", :sender, address: Value.string(config.address))
        )

      gate(parent)

      result =
        loop(config, parent, :amqp_client, fn body, _qos ->
          {:ok, raw} = Message.encode_sections([{:data, Value.binary(body)}])
          {:ok, 1} = operation(client, AMQP.request(client, 1, receiver, 1, config.packet_limit))

          {:ok, %Outcome.Accepted{}} =
            operation(client, AMQP.send_message(client, 1, sender, raw))

          reference =
            receive do
              {:graviton_mq, ^client,
               {:delivery, ref, 1, ^receiver, received, %{message_format: 0}}} ->
                {:ok, decoded, <<>>} = Message.decode(received)

                bodies =
                  for {kind, %Value{type: :binary, value: bytes}} <- decoded.sections,
                      kind in [:data, :amqp_value],
                      do: bytes

                true = IO.iodata_to_binary(bodies) == body
                ref
            after
              5_000 -> Diagnostics.fail!(:client, :delivery_timeout)
            end

          {:ok, %Outcome.Accepted{}} =
            operation(client, AMQP.settle(client, reference, %Outcome.Accepted{}))

          status = AMQP.status(client)

          true =
            status.pending == 0 and status.phase == :active and status.buffered_bytes <= 65_536
        end)

      {:ok, _} = operation(client, AMQP.close(client))
      result
    after
      stop_client(client)
    end
  end

  defp gate(parent) do
    send(parent, {:ready, self()})

    receive do
      {:go, _started} -> :ok
      :stop -> raise("soak stopped before start")
    after
      20_000 -> raise("soak start gate timeout")
    end
  end

  defp connected(client) do
    receive do
      {:graviton_mq, ^client, {:connected, _peer}} ->
        :ok

      {:graviton_mq, ^client, {:disconnected, _}} ->
        Diagnostics.fail!(:client, :connect_failed)
    after
      5_000 -> Diagnostics.fail!(:client, :connect_timeout)
    end
  end

  defp operation(client, {:ok, reference}) do
    receive do
      {:graviton_mq, ^client, {:operation, ^reference, result}} ->
        result

      {:graviton_mq, ^client, {:disconnected, _}} ->
        Diagnostics.fail!(:client, :operation_interrupted)

      :stop ->
        raise("soak role stopped")
    after
      5_000 -> Diagnostics.fail!(:client, :operation_timeout)
    end
  end

  defp operation(client, _result) do
    receive do
      {:graviton_mq, ^client, {:disconnected, _}} ->
        Diagnostics.fail!(:client, :disconnected)
    after
      0 -> Diagnostics.fail!(:client, :admission_failed)
    end
  end

  defp loop(config, parent, role, roundtrip) do
    start = now()

    state = %{
      iterations: 0,
      maximum_latency_us: 0,
      qos1: 0,
      qos2: 0,
      hash: :crypto.hash_init(:sha256)
    }

    result =
      iterations(config, parent, role, roundtrip, start, start + config.duration * 1000, state)

    if result.iterations < max(2, div(config.duration * config.rate, 4)),
      do: Diagnostics.fail!(role, :insufficient_progress)

    result
    |> Map.delete(:hash)
    |> Map.put(:sha256, :crypto.hash_final(result.hash) |> Base.encode16(case: :lower))
    |> Map.put(:duration_ms, now() - start)
    |> Map.put(:sent_bytes, result.iterations * config.payload_bytes)
    |> Map.put(:received_bytes, result.iterations * config.payload_bytes)
  end

  defp iterations(config, parent, role, roundtrip, start, deadline, state) do
    if now() >= deadline do
      state
    else
      receive do
        :stop -> raise("soak role stopped")
      after
        0 -> :ok
      end

      before = System.monotonic_time(:microsecond)
      count = state.iterations + 1
      pattern = :binary.list_to_bin(Enum.to_list(0..255))

      body =
        <<count::64,
          binary_part(
            :binary.copy(pattern, div(config.payload_bytes + 255, 256)),
            0,
            config.payload_bytes - 8
          )::binary>>

      qos = 1 + rem(count - 1, 2)
      roundtrip.(body, qos)
      elapsed = System.monotonic_time(:microsecond) - before

      state = %{
        state
        | iterations: count,
          maximum_latency_us: max(state.maximum_latency_us, elapsed),
          qos1: state.qos1 + if(role == :mqtt_client and qos == 1, do: 1, else: 0),
          qos2: state.qos2 + if(role == :mqtt_client and qos == 2, do: 1, else: 0),
          hash: :crypto.hash_update(state.hash, body)
      }

      send(parent, {:progress, self(), role, Map.take(state, [:iterations, :maximum_latency_us])})
      target = start + div(count * 1000, config.rate)
      Process.sleep(max(0, target - now()))
      iterations(config, parent, role, roundtrip, start, deadline, state)
    end
  end

  defp python_peer(parent, role, port_number, config) do
    executable =
      System.fetch_env!(
        if role == :mqtt, do: "GRAVITON_PAHO_PYTHON", else: "GRAVITON_PROTON_PYTHON"
      )

    script = Path.join(__DIR__, "soak_peer.py")

    args = [
      "-u",
      script,
      Atom.to_string(role),
      "--port",
      to_string(port_number),
      "--address",
      config.address,
      "--duration",
      to_string(config.duration),
      "--rate",
      to_string(config.rate),
      "--payload-bytes",
      to_string(config.payload_bytes)
    ]

    args = if config.durable, do: args ++ ["--durable"], else: args

    port =
      Port.open({:spawn_executable, executable}, [
        :binary,
        :exit_status,
        :stderr_to_stdout,
        {:line, 16_384},
        {:args, args}
      ])

    send(parent, {:os_peer, self(), Port.info(port, :os_pid) |> elem(1)})

    try do
      peer_events(port, parent, role, now() + config.duration * 1000 + 25_000, nil)
    after
      if Port.info(port) != nil, do: Port.close(port)
    end
  end

  defp peer_events(port, parent, role, deadline, result) do
    receive do
      {^port, {:data, {:eol, line}}} ->
        event = :json.decode(line)

        case event["event"] do
          "ready" ->
            send(parent, {:ready, self()})

            receive do
              {:go, _} -> true = Port.command(port, "GO\n")
              :stop -> true = Port.command(port, "STOP\n")
            after
              20_000 -> raise("independent peer start gate timeout")
            end

          "error" ->
            Diagnostics.fail!(:independent_peer, :peer_error)

          "progress" ->
            send(parent, {:progress, self(), broker_role(role), event})

          "done" ->
            :ok

          _ ->
            raise("unexpected independent peer event")
        end

        result = if event["event"] == "done", do: event, else: result
        peer_events(port, parent, role, deadline, result)

      {^port, {:data, {:noeol, _}}} ->
        raise("independent peer exceeded line bound")

      {^port, {:exit_status, 0}} when not is_nil(result) ->
        result

      {^port, {:exit_status, _status}} ->
        Diagnostics.fail!(:independent_peer, :early_exit)

      :stop ->
        if Port.info(port), do: Port.command(port, "STOP\n")
        peer_events(port, parent, role, now() + 6_000, result)
    after
      max(0, deadline - now()) -> Diagnostics.fail!(:independent_peer, :peer_timeout)
    end
  end

  defp broker_role(:mqtt), do: :mqtt_broker
  defp broker_role(:amqp), do: :amqp_broker

  defp ready(broker, ready, deadline) do
    if MapSet.size(ready) == length(@roles) do
      :ok
    else
      receive do
        {:ready, pid} ->
          ready(broker, MapSet.put(ready, pid), deadline)

        {:os_peer, _pid, os_pid} ->
          Process.put(:soak_os_pids, [os_pid | Process.get(:soak_os_pids)])
          ready(broker, ready, deadline)

        {:failed, role, reason} ->
          Diagnostics.fail!(role, reason)

        {:EXIT, ^broker, _} ->
          Diagnostics.fail!(:broker, :not_running)

        {:DOWN, _monitor, :process, pid, _reason} ->
          worker_down!(pid)
      after
        max(0, deadline - now()) -> Diagnostics.fail!(:driver, :setup_timeout)
      end
    end
  end

  defp collect(
         broker,
         config,
         baseline,
         samples,
         progress,
         results,
         started,
         deadline,
         next_sample
       ) do
    cond do
      map_size(results) == length(@roles) ->
        results

      now() >= deadline ->
        Diagnostics.fail!(:driver, :overall_timeout)

      now() >= next_sample ->
        sample = resources()

        for {field, bound} <- [
              beam_bytes: baseline.beam_bytes + 134_217_728,
              processes: baseline.processes + 256,
              fds: baseline.fds + 64,
              ports: baseline.ports + 64,
              rss_bytes: 536_870_912,
              mailbox: 512
            ] do
          if Map.fetch!(sample, field) > bound, do: Diagnostics.fail!(:resource_limit, field)
        end

        status = broker_status(broker, config)

        if status.mqtt.pending_deliveries > 8 or status.mqtt.prepared > 8,
          do: Diagnostics.fail!(:mqtt_status, :backlog_limit)

        if status.amqp.queue.messages > 8 or status.amqp.queue.inflight > 4,
          do: Diagnostics.fail!(:amqp_queue, :backlog_limit)

        entry = %{
          event: :sample,
          at_unix_us: Timeline.now_unix_us(config.timeline),
          elapsed_ms: now() - started,
          resources: sample,
          host: Diagnostics.host(),
          progress: progress,
          broker: status
        }

        record(samples, entry)
        Process.put(:soak_last_sample, entry)

        collect(
          broker,
          config,
          baseline,
          samples,
          progress,
          results,
          started,
          deadline,
          now() + 1000
        )

      true ->
        receive do
          {:progress, pid, role, count} ->
            info = Process.info(pid, [:memory, :message_queue_len]) || []

            if info != [] and Keyword.fetch!(info, :message_queue_len) > 64,
              do: Diagnostics.fail!(role, :mailbox_limit)

            entry = %{progress: count, worker: Map.new(info)}

            collect(
              broker,
              config,
              baseline,
              samples,
              Map.put(progress, role, entry),
              results,
              started,
              deadline,
              next_sample
            )

          {:done, _pid, role, result} ->
            collect(
              broker,
              config,
              baseline,
              samples,
              progress,
              Map.put(results, role, result),
              started,
              deadline,
              next_sample
            )

          {:failed, role, reason} ->
            Diagnostics.fail!(role, reason)

          {:EXIT, ^broker, _} ->
            Diagnostics.fail!(:broker, :not_running)

          {:DOWN, _monitor, :process, _pid, :normal} ->
            collect(
              broker,
              config,
              baseline,
              samples,
              progress,
              results,
              started,
              deadline,
              next_sample
            )

          {:DOWN, _monitor, :process, pid, _reason} ->
            worker_down!(pid)
        after
          min(250, max(0, next_sample - now())) ->
            collect(
              broker,
              config,
              baseline,
              samples,
              progress,
              results,
              started,
              deadline,
              next_sample
            )
        end
    end
  end

  defp worker_down!(pid) do
    worker = Enum.find(Process.get(:soak_workers), &(&1.pid == pid))
    Diagnostics.fail!(worker.role, :worker_exit)
  end

  defp verify_health!(broker) do
    case GravitonMQ.health(broker) do
      %{status: :ready, mqtt: :ready, amqp10: :ready} -> :ok
      %{mqtt: reason} when reason != :ready -> Diagnostics.fail!(:mqtt_health, reason)
      %{amqp10: reason} -> Diagnostics.fail!(:amqp_health, reason)
    end
  end

  defp inspect_brokers!(broker, config) do
    Diagnostics.inspect_brokers!(
      config.address,
      fn -> GravitonMQ.status(broker) end,
      fn -> GravitonMQ.amqp10_status(broker) end,
      config.timeline
    )
  end

  defp broker_status(broker, config) do
    {status, _, _} = inspect_brokers!(broker, config)
    status
  end

  defp drained?(broker, config) do
    state = broker_status(broker, config)

    state.mqtt.connections == 0 and state.mqtt.pending_deliveries == 0 and
      state.mqtt.prepared == 0 and
      state.amqp.connections == 0 and state.amqp.queue.messages == 0 and
      state.amqp.queue.inflight == 0
  end

  defp resources do
    status = File.read!("/proc/self/status")
    [_, rss] = Regex.run(~r/^VmRSS:\s+(\d+)/m, status)

    %{
      beam_bytes: :erlang.memory(:total),
      processes: :erlang.system_info(:process_count),
      ports: :erlang.system_info(:port_count),
      fds: length(File.ls!("/proc/self/fd")),
      rss_bytes: String.to_integer(rss) * 1024,
      mailbox: Process.info(self(), :message_queue_len) |> elem(1)
    }
  end

  defp cleanup(status) do
    workers = Process.get(:soak_workers, [])
    for worker <- workers, Process.alive?(worker.pid), do: send(worker.pid, :stop)
    deadline = now() + 8_000

    for worker <- workers do
      wait_stopped(worker.pid, deadline)
      if Process.alive?(worker.pid), do: Process.exit(worker.pid, :kill)
    end

    # Port closure can precede reaping the helper. Use the same bounded
    # cleanup deadline and report any surviving OS process.
    os_pids = Process.get(:soak_os_pids, [])
    for os_pid <- os_pids, do: wait_for_exit(os_pid, deadline)

    broker = Process.get(:soak_broker)

    %{
      workers_stopped: Enum.all?(workers, &(not Process.alive?(&1.pid))),
      broker_stopped: stop_broker(broker, status),
      python_peers_stopped: Enum.all?(os_pids, &(not File.exists?("/proc/#{&1}")))
    }
  end

  # A failed shutdown must not discard an earlier diagnostic.
  defp stop_broker(nil, _), do: true

  defp stop_broker(broker, status) do
    # Require a successful orderly stop for a passing run.
    if status == :PASS or Process.alive?(broker), do: Supervisor.stop(broker, :normal, 5_000)
    not Process.alive?(broker)
  catch
    :exit, _ -> false
  end

  defp wait_for_exit(os_pid, deadline) do
    if File.exists?("/proc/#{os_pid}") and now() < deadline do
      Process.sleep(20)
      wait_for_exit(os_pid, deadline)
    end
  end

  defp wait_stopped(pid, deadline) do
    if Process.alive?(pid) and now() < deadline do
      Process.sleep(20)
      wait_stopped(pid, deadline)
    end
  end

  defp stop_client(client) do
    if Process.alive?(client), do: GenServer.stop(client, :normal, 5_000)
  end

  defp eventually(predicate, deadline) do
    unless predicate.() do
      if now() >= deadline, do: Diagnostics.fail!(:driver, :drain_timeout)
      Process.sleep(10)
      eventually(predicate, deadline)
    end
  end

  defp env_integer(name, default),
    do: System.get_env(name, to_string(default)) |> String.to_integer()

  defp now, do: System.monotonic_time(:millisecond)
  defp record(path, event), do: File.write!(path, json(event) <> "\n", [:append])
  defp json(value), do: value |> portable() |> :json.encode() |> IO.iodata_to_binary()

  defp portable(value) when is_map(value),
    do: Map.new(value, fn {key, child} -> {to_string(key), portable(child)} end)

  defp portable(value) when is_list(value), do: Enum.map(value, &portable/1)
  defp portable(nil), do: :null
  defp portable(value) when is_boolean(value), do: value
  defp portable(value) when is_atom(value), do: Atom.to_string(value)
  defp portable(value), do: value
end

GravitonMQ.Interop.Soak.run(System.argv())
