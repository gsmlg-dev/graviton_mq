# S5a throughput and latency baseline, the load generator VM. From the umbrella root:
#   mix run --no-start scripts/bench/run.exs --profile full --out /tmp/s5a
# Spec: docs/superpowers/specs/2026-11-13-s5a-performance-baseline-design.md.
# Drives our own MQTT 5.0 and AMQP 1.0 clients against a broker in a second,
# Mix-free VM (scripts/bench/broker_vm.exs). The figures are not
# interoperability evidence, and no threshold is asserted.
Code.require_file("fairness.exs", __DIR__)
Code.require_file("observation.exs", __DIR__)

defmodule GravitonMQBench.Run do
  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message
  alias GravitonMQ.AMQP10Client, as: AMQP
  alias GravitonMQ.MQTTClient, as: MQTT
  alias GravitonMQBench.{Fairness, Observation, Stats, Timeline, TransferTiming}

  @broker_script Path.join(__DIR__, "broker_vm.exs")
  @broker_apps [
    :graviton_mq_core,
    :graviton_mq_amqp10,
    :graviton_mq_mqtt,
    :graviton_mq_storage,
    :graviton_mq_runtime,
    :graviton_mq,
    :telemetry,
    :ex_ssl,
    :hell
  ]
  @profiles %{
    "full" => %{warmup_ms: 5_000, measure_ms: 20_000, ns: [1, 8, 64]},
    "smoke" => %{warmup_ms: 1_000, measure_ms: 3_000, ns: [1, 8]},
    "fanin" => %{warmup_ms: 1_000, measure_ms: 15_000, ns: [64]},
    "fairness" => %{warmup_ms: 1_000, measure_ms: 15_000, ns: [64]}
  }
  @scenarios [
    %{id: "mqtt_qos0_mem", protocol: :mqtt, storage: "memory", qos: 0},
    %{id: "mqtt_qos1_mem", protocol: :mqtt, storage: "memory", qos: 1},
    %{id: "mqtt_qos1_durable", protocol: :mqtt, storage: "durable", qos: 1},
    %{id: "amqp_mem", protocol: :amqp, storage: "memory", durable: false},
    %{id: "amqp_durable", protocol: :amqp, storage: "durable", durable: true}
  ]
  # <<publisher::16, sequence::32, sent_at_us::signed-64>> precedes the padding.
  @header_bytes 14
  @credit 64
  # Spec §8 fixes READY (20 s) and broker stop (10 s). The client bounds are
  # generous because durable acceptance waits for synchronization on a real disk.
  @ready_ms 20_000
  @stop_ms 10_000
  @client_timeout_ms 60_000
  @operation_ms 65_000
  @connect_all_ms 120_000
  @consume_idle_ms 60_000
  @drain_ms 60_000
  @diagnostic_ms 1_500

  defmodule PublicationFailure do
    defexception [:message, :category, :elapsed_us]
  end

  def main(arguments) do
    config = options(arguments)
    File.mkdir_p!(config.out)
    File.mkdir_p!(config.data_root)
    environment = environment(config)

    results =
      for scenario <- config.scenarios, n <- config.profile.ns do
        IO.puts("running #{scenario.id} n=#{n}")
        run_scenario(config, scenario, n)
      end

    document = %{
      accounting_version: 2,
      spec:
        if(config.profile_name == "fairness",
          do: "scripts/bench/README.md",
          else: "docs/superpowers/specs/2026-11-13-s5a-performance-baseline-design.md"
        ),
      profile: config.profile_name,
      environment: environment,
      results: results
    }

    path = Path.join(config.out, "results.json")
    File.write!(path, json(document) <> "\n")
    Enum.each(results, &IO.puts(summary_line(&1)))
    IO.puts("wrote #{path}")
    failed = Enum.count(results, &(&1.status == "failed"))
    IO.puts("#{length(results) - failed} passed, #{failed} failed")
    if failed > 0, do: System.halt(1)
  end

  defp options(arguments) do
    {options, rest, invalid} =
      OptionParser.parse(arguments,
        strict: [
          profile: :string,
          out: :string,
          payload_bytes: :integer,
          data_dir: :string,
          memory_only: :boolean,
          publishers: :integer,
          durable_target: :boolean,
          publish_window: :integer,
          publish_timeout: :integer,
          sync_delay_ms: :integer,
          consumers: :integer,
          slow_ms: :integer,
          credit: :integer,
          duration: :integer
        ]
      )

    if rest != [] or invalid != [],
      do: raise("unknown arguments: #{inspect({rest, invalid})}")

    name = Keyword.get(options, :profile, "full")

    profile =
      Map.get(@profiles, name) || raise("--profile must be full, smoke, fanin or fairness")

    fairness_options = [
      :publishers,
      :durable_target,
      :publish_window,
      :publish_timeout,
      :sync_delay_ms,
      :consumers,
      :slow_ms,
      :credit,
      :duration
    ]

    if name != "fairness" and Keyword.take(options, fairness_options) != [],
      do: raise("publisher and receiver options require --profile fairness")

    profile =
      if name == "fairness", do: Map.merge(profile, Fairness.options(options)), else: profile

    if name == "fanin" and options[:memory_only] == true,
      do: raise("--profile fanin runs the two durable scenarios")

    out = Keyword.get(options, :out) || raise("--out <directory> is required")
    bytes = Keyword.get(options, :payload_bytes, 256)

    unless bytes in 16..16_384, do: raise("--payload-bytes must be in 16..16384")

    %{
      scenarios:
        cond do
          name == "fairness" ->
            durable = Enum.find(@scenarios, &(&1.id == "amqp_durable"))
            [Map.merge(durable, %{id: "amqp_fairness", fairness: profile})]

          name == "fanin" ->
            Enum.filter(@scenarios, &(&1.storage == "durable"))

          options[:memory_only] ->
            Enum.filter(@scenarios, &(&1.storage == "memory"))

          true ->
            @scenarios
        end,
      profile_name: name,
      profile: profile,
      out: Path.expand(out),
      payload_bytes: bytes,
      data_root: Path.expand(Keyword.get(options, :data_dir, System.tmp_dir!()))
    }
  end

  defp run_scenario(config, %{fairness: %{durable_target: true}} = scenario, n) do
    case Application.load(:graviton_mq_client) do
      :ok -> :ok
      {:error, {:already_loaded, :graviton_mq_client}} -> :ok
    end

    version = to_string(Application.spec(:graviton_mq_client, :vsn))

    TransferTiming.with_observer(version, fn table ->
      scenario(config, Map.put(scenario, :transfer_table, table), n)
    end)
  end

  defp run_scenario(config, scenario, n), do: scenario(config, scenario, n)

  defp scenario(config, scenario, n) do
    driver = if Map.has_key?(scenario, :fairness), do: Timeline.start()

    try do
      execute(config, scenario, n, driver)
    after
      if driver, do: Timeline.stop(driver)
    end
  end

  defp execute(config, scenario, n, driver) do
    unique = Base.encode16(:crypto.strong_rand_bytes(8))
    name = "#{scenario.id}-#{n}-#{unique}"
    directory = Path.join(config.data_root, "graviton-s5a-" <> name)
    File.mkdir!(directory)
    Process.put(:bench_workers, [])
    Process.put(:bench_log, [])
    Process.put(:bench_broker, nil)

    {broker, outcome} =
      try do
        case start_broker(scenario, directory, "s5a-" <> name) do
          {:ok, broker} -> {broker, measure(config, scenario, n, broker, "s5a-" <> name)}
          {:error, reason, broker} -> {broker, {:error, reason}}
        end
      rescue
        error -> {Process.get(:bench_broker), {:error, Exception.message(error)}}
      end

    result =
      case outcome do
        {:ok, measured} ->
          measured =
            if driver,
              do: put_in(measured, [:broker, "timeline", "driver"], Timeline.snapshot(driver)),
              else: measured

          Map.merge(base(config, scenario, n, "passed", nil), measured)

        {:error, error} ->
          {reason, details} =
            case error do
              {reason, %{} = details} -> {reason, details}
              reason -> {reason, %{category: :benchmark}}
            end

          failed = base(config, scenario, n, "failed", reason)

          if driver do
            details = Map.put(details, :at_unix_us, Timeline.now_unix_us(driver))
            failure = diagnose(broker, details)
            snapshot = Timeline.snapshot(driver)

            failure =
              case failure do
                %{metrics: %{"timeline" => %{}}} ->
                  put_in(failure, [:metrics, "timeline", "driver"], snapshot)

                _ ->
                  Map.put(failure, :driver, snapshot)
              end

            Map.put(failed, :failure, failure)
          else
            failed
          end
      end

    stop_workers()
    stopped = stop_broker(broker)
    File.rm_rf!(directory)
    flush_mailbox()

    case {result.status, stopped} do
      {"passed", {:error, reason}} -> base(config, scenario, n, "failed", reason)
      _ -> result
    end
  end

  defp diagnose(%{amqp_port: port} = broker, details) when port > 0 do
    metrics = diagnostic(broker.port, "DIAG_METRICS")
    status = diagnostic(broker.port, "DIAG_STATUS")
    Map.merge(details, %{metrics: metrics, status: status})
  end

  defp diagnose(_broker, details), do: Map.put(details, :probe, :not_ready)

  # Only one request per diagnostic kind and broker VM. Ordinary STATUS
  # replies (including late ones) and later worker failures stay in the mailbox.
  defp diagnostic(port, command) do
    prefix = command <> " "
    size = byte_size(prefix)

    if Port.command(port, command <> "\n", [:nosuspend]) do
      receive do
        {^port, {:data, {:eol, <<^prefix::binary-size(size), body::binary>>}}} ->
          :json.decode(body)

        {^port, {:exit_status, _}} ->
          %{error: :closed}
      after
        @diagnostic_ms -> %{error: :timeout}
      end
    else
      %{error: :busy}
    end
  catch
    _, _ -> %{error: :unavailable}
  end

  defp base(config, scenario, n, status, reason) do
    flags =
      Map.take(Map.get(scenario, :fairness, %{}), [
        :durable_target,
        :publish_window,
        :publish_timeout_ms,
        :sync_delay_ms,
        :credit
      ])

    Map.merge(flags, %{
      id: scenario.id,
      n: n,
      payload_bytes: config.payload_bytes,
      status: status,
      reason: reason,
      throughput: nil,
      consume_rate: nil,
      accept_latency_us: nil,
      e2e_latency_us: nil,
      duplicates: nil
    })
  end

  defp start_broker(scenario, directory, address) do
    paths =
      Enum.flat_map(@broker_apps, fn app ->
        ["-pa", app |> :code.lib_dir() |> List.to_string() |> Path.join("ebin")]
      end)

    flags =
      case scenario do
        %{fairness: %{durable_target: true, publish_window: n, sync_delay_ms: delay}} ->
          ["fairness", to_string(n), to_string(delay)]

        %{fairness: _} ->
          ["fairness"]

        _ ->
          []
      end

    port =
      Port.open({:spawn_executable, System.find_executable("elixir")}, [
        :binary,
        :exit_status,
        :stderr_to_stdout,
        {:line, 65_536},
        args:
          paths ++
            [
              @broker_script,
              Atom.to_string(scenario.protocol),
              scenario.storage,
              directory,
              address
            ] ++ flags
      ])

    {:os_pid, wrapper} = Port.info(port, :os_pid)
    broker = %{port: port, os_pids: [wrapper], mqtt_port: 0, amqp_port: 0}
    Process.put(:bench_broker, broker)
    deadline = now_ms() + @ready_ms

    case await_ready(port, deadline) do
      {:ok, os_pid, mqtt_port, amqp_port} ->
        broker = %{
          broker
          | os_pids: Enum.uniq([os_pid, wrapper]),
            mqtt_port: mqtt_port,
            amqp_port: amqp_port
        }

        Process.put(:bench_broker, broker)
        {:ok, broker}

      {:error, reason} ->
        {:error, reason, broker}
    end
  end

  defp await_ready(port, deadline) do
    receive do
      {^port, {:data, {:eol, "READY " <> fields}}} ->
        [os_pid, mqtt_port, amqp_port] =
          fields |> String.split(" ") |> Enum.map(&String.to_integer/1)

        {:ok, os_pid, mqtt_port, amqp_port}

      {^port, {:data, {_, line}}} ->
        log(line)
        await_ready(port, deadline)

      {^port, {:exit_status, status}} ->
        {:error, "broker VM exited with status #{status} before READY: #{log_tail()}"}
    after
      max(deadline - now_ms(), 0) -> {:error, "broker VM printed no READY within 20 s"}
    end
  end

  defp measure(config, scenario, n, broker, address) do
    parent = self()
    window = %{warmup_ms: config.profile.warmup_ms, measure_ms: config.profile.measure_ms}

    consumers = get_in(scenario, [:fairness, :consumers]) || 1

    collector =
      if Map.has_key?(scenario, :fairness),
        do: spawn_worker(:ledger, fn -> Fairness.collect(parent, n, consumers) end)

    subscribers =
      for index <- 0..(consumers - 1) do
        spawn_worker({:subscriber, index}, fn ->
          receiver = Map.merge(scenario, %{index: index, collector: collector})
          subscriber(parent, receiver, broker, address, config.payload_bytes)
        end)
      end

    with :ok <- await_ready_workers(broker, subscribers, now_ms() + @connect_all_ms),
         publishers =
           for(
             index <- 0..(n - 1),
             do:
               spawn_worker({:publisher, index}, fn ->
                 publisher(parent, scenario, broker, address, index, config.payload_bytes)
               end)
           ),
         :ok <- await_ready_workers(broker, publishers, now_ms() + @connect_all_ms) do
      start = now_us()
      window_start = start + window.warmup_ms * 1000
      window_end = window_start + window.measure_ms * 1000

      for pid <- subscribers,
          do: send(pid, {:go, window_start, window_end, List.to_tuple(publishers)})

      for pid <- publishers, do: send(pid, {:go, window_start, window_end})

      timeout = get_in(scenario, [:fairness, :publish_timeout_ms]) || @client_timeout_ms
      deadline = div(window_end, 1000) + timeout + 10_000

      with {:ok, published} <-
             collect_published(broker, Map.new(publishers, &{&1, nil}), deadline),
           counts = Map.new(published, fn {_pid, result} -> {result.index, result.count} end),
           {:ok, consumed, details} <-
             finish(scenario, broker, subscribers, collector, counts, Map.values(published)) do
        expected = counts |> Map.values() |> Enum.sum()
        offered = published |> Map.values() |> Enum.map(& &1.offered) |> Enum.sum()
        measured = published |> Map.values() |> Enum.map(& &1.measured) |> Enum.sum()

        throughput =
          if Map.get(scenario, :qos) == 0,
            do: Stats.rate(consumed.unique_in_window, window.measure_ms),
            else: Stats.rate(measured, window.measure_ms)

        drain_us = max(0, Map.get(consumed, :drained_at, now_us()) - window_end)

        details =
          if collector do
            Map.put(
              details,
              :drain,
              Fairness.drain(consumed.drain_rows, Map.values(published), drain_us)
            )
          else
            details
          end

        {:ok,
         Map.merge(details, %{
           throughput: throughput,
           offered_rate: Stats.rate(offered, window.measure_ms),
           accepted_rate: if(Map.get(scenario, :qos) != 0, do: throughput),
           delivered_rate: Stats.rate(consumed.unique_in_window, window.measure_ms),
           subscriber_completion_rate: Stats.rate(consumed.completed, window.measure_ms),
           outstanding_at_window_end: expected - consumed.unique_before_end,
           drain_us: drain_us,
           consume_rate: Stats.rate(consumed.in_window, window.measure_ms),
           published: expected
         })}
      end
    end
  end

  defp finish(scenario, broker, [subscriber], nil, counts, published) do
    send(subscriber, {:finish, Enum.sum(Map.values(counts))})

    with {:ok, consumed} <- await_consumed(broker, subscriber),
         accounting = Stats.accounting(counts, consumed.seen),
         :ok <- verify_accounting(broker, counts, consumed, accounting),
         {:ok, _} <- await_drained(broker, scenario, now_ms() + @drain_ms) do
      {:ok, consumed,
       %{
         delivered: accounting.delivered,
         duplicates: accounting.duplicates,
         accept_latency_us: Stats.latency_summary(Enum.flat_map(published, & &1.samples)),
         e2e_latency_us: Stats.latency_summary(consumed.e2e)
       }}
    end
  end

  defp finish(%{fairness: opts} = scenario, broker, subscribers, collector, counts, published) do
    # Stop the receivers only when all confirmed enqueues have been settled.
    # The slow receiver can still have an entire window of work at cutoff.
    deadline = now_ms() + @drain_ms + opts.slow_ms * opts.credit

    with {:ok, status} <- await_drained(broker, scenario, deadline),
         drained_at = now_us(),
         _ = Enum.each(subscribers, &send(&1, {:finish, :drained})),
         {:ok, {ledger, publisher_e2e, rows}} <- await_consumed(broker, collector),
         :ok <- Fairness.verify(counts, ledger),
         {:ok, metrics} <-
           await_metrics(
             broker,
             opts,
             status["runtime_version"],
             Enum.sum(Map.values(counts)),
             now_ms() + 5_000
           ) do
      arrivals = Enum.sum_by(rows, & &1.in_window)

      consumed = %{
        in_window: arrivals,
        unique_in_window: arrivals,
        completed: Enum.sum_by(rows, & &1.completed),
        unique_before_end: Enum.sum_by(rows, & &1.unique_before_end),
        drained_at: drained_at,
        drain_rows: rows
      }

      details = Fairness.summary(rows, published, publisher_e2e, opts.measure_ms)

      {:ok, consumed,
       Map.merge(details, %{
         delivered: Enum.sum_by(rows, & &1.total),
         duplicates: 0,
         broker: metrics,
         runtime_version: status["runtime_version"],
         drained_queue: status["queue"]
       })}
    end
  end

  # The queue can report zero receipts just before the broker processes
  # the last retirement reply. Wait for that observation independently.
  defp await_metrics(broker, opts, version, count, deadline) do
    with {:ok, metrics} <- broker_status(broker, "METRICS") do
      case Fairness.verify_receipts(opts, version, count, metrics) do
        :ok ->
          {:ok, metrics}

        error ->
          if now_ms() >= deadline do
            error
          else
            Process.sleep(50)
            await_metrics(broker, opts, version, count, deadline)
          end
      end
    end
  end

  defp spawn_worker(role, fun) do
    parent = self()

    {pid, _monitor} =
      spawn_monitor(fn ->
        try do
          fun.()
        rescue
          error ->
            details =
              case error do
                %PublicationFailure{} -> Map.take(error, [:category, :elapsed_us])
                _ -> %{category: :worker}
              end

            reason = Exception.format(:error, error, __STACKTRACE__)
            send(parent, {:failed, {"#{inspect(role)} failed: #{reason}", details}})
        catch
          kind, reason ->
            message = "#{inspect(role)} failed: #{inspect({kind, reason})}"
            send(parent, {:failed, {message, %{category: :worker}}})
        end
      end)

    Process.put(:bench_workers, [pid | Process.get(:bench_workers)])
    pid
  end

  defp await_ready_workers(_broker, [], _deadline), do: :ok

  defp await_ready_workers(broker, pending, deadline) do
    port = broker.port

    receive do
      {:ready, pid} ->
        await_ready_workers(broker, List.delete(pending, pid), deadline)

      {:failed, failure} ->
        {:error, failure}

      {:DOWN, _, :process, _, reason} when reason != :normal ->
        {:error, "worker exited: #{inspect(reason)}"}

      {^port, {:exit_status, status}} ->
        {:error, "broker VM exited with status #{status}"}

      {^port, {:data, {_, line}}} ->
        log(line)
        await_ready_workers(broker, pending, deadline)
    after
      max(deadline - now_ms(), 0) -> {:error, "clients did not connect within 120 s"}
    end
  end

  defp collect_published(broker, pending, deadline) do
    port = broker.port

    if Enum.all?(pending, fn {_pid, result} -> result != nil end) do
      {:ok, pending}
    else
      receive do
        {:published, pid, result} ->
          collect_published(broker, Map.put(pending, pid, result), deadline)

        {:failed, failure} ->
          {:error, failure}

        {:DOWN, _, :process, _, reason} when reason != :normal ->
          {:error, "worker exited: #{inspect(reason)}"}

        {^port, {:exit_status, status}} ->
          {:error, "broker VM exited with status #{status}: #{log_tail()}"}

        {^port, {:data, {_, line}}} ->
          log(line)
          collect_published(broker, pending, deadline)
      after
        max(deadline - now_ms(), 0) -> {:error, "publishers did not finish"}
      end
    end
  end

  defp await_consumed(broker, subscriber, deadline \\ now_ms() + @consume_idle_ms + @drain_ms) do
    port = broker.port

    receive do
      {:consumed, ^subscriber, consumed} ->
        {:ok, consumed}

      {:failed, failure} ->
        {:error, failure}

      {:DOWN, _, :process, _, reason} when reason != :normal ->
        {:error, "worker exited: #{inspect(reason)}"}

      {^port, {:exit_status, status}} ->
        {:error, "broker VM exited with status #{status}: #{log_tail()}"}

      {^port, {:data, {_, line}}} ->
        log(line)
        await_consumed(broker, subscriber, deadline)
    after
      max(deadline - now_ms(), 0) -> {:error, "receivers did not report totals"}
    end
  end

  defp await_drained(broker, scenario, deadline) do
    expected_profile = if scenario.storage == "durable", do: "local_durable", else: "memory"

    case broker_status(broker) do
      {:ok, %{"profile" => profile}} when profile != expected_profile ->
        {:error, "broker profile #{profile}, expected #{expected_profile}"}

      {:ok, status} ->
        cond do
          drained?(scenario, status) ->
            {:ok, status}

          now_ms() >= deadline ->
            {:error, "not drained: #{inspect(status)}"}

          true ->
            Process.sleep(50)
            await_drained(broker, scenario, deadline)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp drained?(%{protocol: :mqtt}, status),
    do:
      status["storage"] == "ready" and status["pending_deliveries"] == 0 and
        status["prepared"] == 0

  defp drained?(%{fairness: opts}, status), do: Fairness.drained?(opts, status)

  defp drained?(%{protocol: :amqp}, status),
    do: match?(%{"messages" => 0, "inflight" => 0}, status["queue"])

  defp broker_status(broker, command \\ "STATUS") do
    port = broker.port
    true = Port.command(port, command <> "\n")
    await_status(port, now_ms() + @operation_ms)
  end

  defp await_status(port, deadline) do
    receive do
      {:failed, failure} ->
        {:error, failure}

      {:DOWN, _, :process, _, reason} when reason != :normal ->
        {:error, "worker exited: #{inspect(reason)}"}

      {^port, {:data, {:eol, "STATUS " <> json}}} ->
        {:ok, :json.decode(json)}

      {^port, {:data, {_, line}}} ->
        log(line)
        await_status(port, deadline)

      {^port, {:exit_status, status}} ->
        {:error, "broker VM exited with status #{status}: #{log_tail()}"}
    after
      max(deadline - now_ms(), 0) -> {:error, "broker VM did not answer STATUS"}
    end
  end

  # Each publisher owns one connection. MQTT waits for every result.
  defp publisher(parent, %{protocol: :mqtt} = scenario, broker, address, index, bytes) do
    {:ok, client} =
      MQTT.start_link(
        host: "127.0.0.1",
        port: broker.mqtt_port,
        client_id: "#{address}-publisher-#{index}",
        observer: self(),
        session_expiry_interval: 0,
        handshake_timeout: @client_timeout_ms,
        operation_timeout: @client_timeout_ms
      )

    connected(client)
    expected = if scenario.qos == 0, do: :sent, else: :puback

    publish = fn payload, sequence ->
      {:ok, ^expected} =
        operation(client, MQTT.publish(client, address, payload, qos: scenario.qos))

      if scenario.qos == 0 do
        receive do
          {:bench_delivered, ^sequence} -> :ok
        after
          @operation_ms -> raise("QoS 0 publication #{sequence} was not delivered within 65 s")
        end
      end
    end

    run_publisher(parent, index, bytes, scenario.qos != 0, publish)
    :ok = MQTT.disconnect(client)
    stop_client(client)
  end

  defp publisher(parent, %{protocol: :amqp} = scenario, broker, address, index, bytes) do
    client = amqp_connect(broker, "#{address}-publisher-#{index}", [])
    name = "publisher-#{index}"

    durable_target = get_in(scenario, [:fairness, :durable_target])
    target = if durable_target, do: [resume_timeout: 120, durable_terminus: true], else: []

    {:ok, sender} =
      operation(
        client,
        AMQP.attach(client, 1, name, :sender, [address: Value.string(address)] ++ target)
      )

    header = if scenario.durable, do: [{:header, Value.list([Value.boolean(true)])}], else: []

    publish = fn payload, sequence ->
      {:ok, raw} = Message.encode_sections(header ++ [{:data, Value.binary(payload)}])

      if durable_target do
        AMQP.send_message(client, 1, sender, raw,
          delivery_tag: Value.binary(<<index::16, sequence::32>>),
          timeout: scenario.fairness.publish_timeout_ms
        )
      else
        {:ok, %Outcome.Accepted{}} = operation(client, AMQP.send_message(client, 1, sender, raw))
      end
    end

    mode =
      cond do
        durable_target -> {:durable, client, scenario.fairness, scenario.transfer_table}
        Map.has_key?(scenario, :fairness) -> :fairness
        true -> :ordinary
      end

    run_publisher(parent, index, bytes, true, publish, mode)

    if durable_target do
      receive do
        :stop ->
          :ok

        {:bench_transfer, ^client, _} ->
          raise("unexpected Transfer after last acceptance")

        {:graviton_mq, ^client, {:operation, _, result}} ->
          raise("unexpected sender result after last acceptance: #{inspect(result)}")

        {:graviton_mq, ^client, {:disconnected, reason}} ->
          raise("publisher disconnected before drain: #{inspect(reason)}")
      end
    end

    {:ok, :closed} = operation(client, AMQP.close(client))
    stop_client(client)
  end

  defp run_publisher(parent, index, bytes, record_accept?, publish, mode \\ :ordinary) do
    send(parent, {:ready, self()})

    receive do
      {:go, window_start, window_end} ->
        state = %{
          index: index,
          padding: :binary.copy(<<0>>, bytes - @header_bytes),
          publish: publish,
          record_accept?: record_accept?,
          window_start: window_start,
          window_end: window_end,
          count: 0,
          measured: 0,
          offered: 0,
          accept_tail_us: 0,
          last: window_start,
          max_gap: 0,
          completed_after_window: 0,
          occupancy_us: 0,
          latency_us: 0,
          samples: if(mode == :ordinary, do: [], else: %{})
        }

        result =
          case mode do
            {:durable, client, opts, table} ->
              state = Map.put(state, :timing, TransferTiming.register(table, client))
              publish_pending(state, client, opts, %{})

            _ ->
              publish_loop(state)
          end

        send(
          parent,
          {:published, self(),
           Map.take(result, [
             :index,
             :count,
             :offered,
             :measured,
             :samples,
             :timing,
             :accept_tail_us,
             :last,
             :window_end,
             :max_gap,
             :occupancy_us,
             :latency_us,
             :completed_after_window
           ])}
        )
    after
      @connect_all_ms + @ready_ms -> raise("publisher start gate timeout")
    end
  end

  defp publish_loop(state) do
    started = now_us()

    if started >= state.window_end do
      state
    else
      {state, _} = submit(state, started)
      publish_loop(accepted(state, started, now_us()))
    end
  end

  # Fill the client window and then replenish one slot per observed outcome.
  # Results may arrive in any order. Keep independent timestamps through drain.
  defp publish_pending(state, client, opts, pending) do
    started = now_us()

    cond do
      started < state.window_end and map_size(pending) < opts.publish_window ->
        {state, {:ok, ref}} = submit(state, started)
        state = %{state | timing: TransferTiming.enqueue(state.timing, ref)}
        publish_pending(state, client, opts, Map.put(pending, ref, started))

      map_size(pending) == 0 ->
        state

      true ->
        receive do
          {:bench_transfer, ^client, at} ->
            state = %{state | timing: TransferTiming.transfer(state.timing, at)}
            publish_pending(state, client, opts, pending)

          {:graviton_mq, ^client, {:operation, ref, {:ok, %Outcome.Accepted{}}}} ->
            finished = now_us()
            {sent, pending} = Map.pop!(pending, ref)

            timing =
              TransferTiming.complete(state.timing, ref, sent, finished, state.window_start)

            state = %{state | timing: timing}
            publish_pending(Fairness.accepted(state, sent, finished), client, opts, pending)

          {:graviton_mq, ^client, {:operation, ref, result}} ->
            started = Map.get(pending, ref)

            raise PublicationFailure,
              message: "publication failed: #{inspect(result)}",
              category: Observation.publication_category(result),
              elapsed_us: started && now_us() - started

          {:graviton_mq, ^client, {:disconnected, reason}} ->
            raise("publisher disconnected: #{inspect(reason)}")
        after
          opts.publish_timeout_ms + 5_000 -> raise("sender operation timed out")
        end
    end
  end

  defp submit(state, started) do
    sequence = state.count + 1
    if sequence > 0xFFFFFFFF, do: raise("publisher sequence exhausted")
    payload = <<state.index::16, sequence::32, started::signed-64, state.padding::binary>>
    result = state.publish.(payload, sequence)
    offered = state.offered + if(started >= state.window_start, do: 1, else: 0)
    {%{state | count: sequence, offered: offered}, result}
  end

  defp accepted(%{samples: samples} = state, started, finished) when is_map(samples),
    do: Fairness.accepted(state, started, finished)

  defp accepted(state, started, finished) do
    measured? = Stats.in_window?(finished, state.window_start, state.window_end)

    %{
      state
      | accept_tail_us: max(0, finished - state.window_end),
        measured: state.measured + if(measured?, do: 1, else: 0),
        samples:
          if(started >= state.window_start and state.record_accept?,
            do: [finished - started | state.samples],
            else: state.samples
          )
    }
  end

  defp mqtt_delivery_result!(_client, _command, :ok), do: :ok

  defp mqtt_delivery_result!(client, command, error) do
    # A delivery already queued at the observer may precede the disconnect.
    # Preserve that first failure even when its notification is still queued.
    reason =
      receive do
        {:graviton_mq, ^client, {:disconnected, why}} -> why
      after
        0 -> :not_reported
      end

    raise "subscriber #{command} failed #{inspect(error)}, disconnect #{inspect(reason)}"
  end

  # Subscriber/receiver: one connection, consumes everything.
  defp subscriber(parent, %{protocol: :mqtt} = scenario, broker, address, _bytes) do
    {:ok, client} =
      MQTT.start_link(
        host: "127.0.0.1",
        port: broker.mqtt_port,
        client_id: "#{address}-subscriber",
        observer: self(),
        session_expiry_interval: 0,
        handshake_timeout: @client_timeout_ms,
        operation_timeout: @client_timeout_ms,
        max_deliveries: 1_024,
        receive_maximum: 1_024
      )

    connected(client)
    qos = scenario.qos
    {:ok, [^qos]} = operation(client, MQTT.subscribe(client, address, qos: qos))
    :ok = MQTT.request(client, 1_024)

    take = fn freed, state ->
      receive do
        {:graviton_mq, ^client, {:delivery, delivery, packet}} ->
          state = received(state, packet.payload)
          mqtt_delivery_result!(client, :ack, MQTT.ack(client, delivery))
          state = completed(state)

          if freed + 1 >= 256 do
            mqtt_delivery_result!(client, :request, MQTT.request(client, freed + 1))
            {0, state}
          else
            {freed + 1, state}
          end

        {:graviton_mq, ^client, {:disconnected, reason}} ->
          raise("subscriber disconnected: #{inspect(reason)}")
      after
        100 -> {freed, state}
      end
    end

    run_subscriber(parent, qos == 0, take)
    :ok = MQTT.disconnect(client)
    stop_client(client)
  end

  defp subscriber(parent, %{protocol: :amqp} = scenario, broker, address, bytes) do
    link_bytes = bytes + 1_024
    name = if scenario.collector, do: "receiver-#{scenario.index}", else: "receiver"
    credit = get_in(scenario, [:fairness, :credit]) || @credit
    delay = if scenario.index == 0, do: get_in(scenario, [:fairness, :slow_ms]) || 0, else: 0
    client = amqp_connect(broker, "#{address}-#{name}", max_operations: 512)

    {:ok, receiver} =
      operation(
        client,
        AMQP.attach(client, 1, name, :receiver,
          address: Value.string(address),
          max_message_bytes: link_bytes
        )
      )

    {:ok, ^credit} =
      operation(client, AMQP.request(client, 1, receiver, credit, credit * link_bytes))

    take = fn freed, state ->
      receive do
        {:graviton_mq, ^client, {:delivery, delivery, 1, ^receiver, raw, %{message_format: 0}}} ->
          state = received(state, binary_part(raw, byte_size(raw) - bytes, bytes))
          if delay > 0, do: Process.sleep(delay)
          {:ok, _settle} = AMQP.settle(client, delivery, %Outcome.Accepted{})
          {freed, state}

        {:graviton_mq, ^client, {:operation, _settle, {:ok, %Outcome.Accepted{}}}} ->
          state = completed(state)

          if freed + 1 >= min(16, credit) do
            {:ok, _request} =
              AMQP.request(client, 1, receiver, freed + 1, (freed + 1) * link_bytes)

            {0, state}
          else
            {freed + 1, state}
          end

        {:graviton_mq, ^client, {:operation, _request, {:ok, granted}}}
        when is_integer(granted) ->
          {freed, state}

        {:graviton_mq, ^client, {:operation, _reference, result}} ->
          raise("receiver operation failed: #{inspect(result)}")

        {:graviton_mq, ^client, {:disconnected, reason}} ->
          raise("receiver disconnected: #{inspect(reason)}")
      after
        100 -> {freed, state}
      end
    end

    run_subscriber(parent, false, take, scenario.collector, scenario.index, delay)
    {:ok, :closed} = operation(client, AMQP.close(client))
    stop_client(client)
  end

  defp run_subscriber(parent, notify?, take, collector \\ nil, index \\ 0, delay \\ 0) do
    send(parent, {:ready, self()})

    receive do
      {:go, window_start, window_end, publishers} ->
        state = %{
          notify?: notify?,
          publishers: publishers,
          window_start: window_start,
          window_end: window_end,
          seen: %{},
          e2e: if(collector, do: %{}, else: []),
          parent: collector,
          index: index,
          slow_ms: delay,
          total: 0,
          arrival_tail_us: 0,
          max_gap: 0,
          last: window_start,
          in_window: 0,
          unique_in_window: 0,
          unique_before_end: 0,
          completed: 0,
          expected: nil,
          quiet_since: nil
        }

        state = consume(take, 0, state)

        if collector do
          send(collector, {:report, Fairness.report(state)})
        else
          send(
            parent,
            {:consumed, self(),
             Map.take(state, [
               :seen,
               :e2e,
               :in_window,
               :unique_in_window,
               :unique_before_end,
               :completed
             ])}
          )
        end

        receive do
          :stop -> :ok
        after
          @drain_ms + @operation_ms -> :ok
        end
    after
      @connect_all_ms + @ready_ms -> raise("subscriber start gate timeout")
    end
  end

  # After {:finish, expected}, consumption ends when every expected key was
  # seen, or when nothing arrived for @consume_idle_ms (the gate then fails).
  defp consume(take, freed, state) do
    state =
      receive do
        {:finish, expected} -> %{state | expected: expected, quiet_since: now_us()}
      after
        0 -> state
      end

    cond do
      state.expected == :drained ->
        state

      state.expected != nil and map_size(state.seen) >= state.expected ->
        state

      state.expected != nil and now_us() - state.quiet_since >= @consume_idle_ms * 1000 ->
        state

      true ->
        {freed, state} = take.(freed, state)
        consume(take, freed, state)
    end
  end

  # At the receiver this is local MQTT ack completion or a completed AMQP
  # settlement operation. Neither is proof of a remote durable commit.
  defp completed(state) do
    if Stats.in_window?(now_us(), state.window_start, state.window_end),
      do: %{state | completed: state.completed + 1},
      else: state
  end

  defp verify_accounting(broker, counts, consumed, accounting) do
    case Stats.verdict(accounting) do
      :ok ->
        :ok

      {:error, reason} ->
        sample = Stats.missing_sample(counts, consumed.seen)
        {:error, "#{reason}, sample #{inspect(sample)}, status #{inspect(broker_status(broker))}"}
    end
  end

  defp received(%{parent: pid} = state, <<publisher::16, seq::32, sent::signed-64, _::binary>>)
       when is_pid(pid),
       do: Fairness.arrived(state, {publisher, seq}, sent, now_us())

  defp received(state, <<publisher::16, sequence::32, sent_at::signed-64, _::binary>>) do
    at = now_us()
    key = {publisher, sequence}
    first? = not Map.has_key?(state.seen, key)

    if state.notify? and publisher < tuple_size(state.publishers),
      do: send(elem(state.publishers, publisher), {:bench_delivered, sequence})

    %{
      state
      | quiet_since: if(state.quiet_since, do: at, else: nil),
        seen: Map.update(state.seen, key, 1, &(&1 + 1)),
        e2e:
          if(first? and sent_at >= state.window_start and sent_at < state.window_end,
            do: [at - sent_at | state.e2e],
            else: state.e2e
          ),
        unique_before_end:
          state.unique_before_end + if(first? and at < state.window_end, do: 1, else: 0),
        unique_in_window:
          state.unique_in_window +
            if(first? and Stats.in_window?(at, state.window_start, state.window_end),
              do: 1,
              else: 0
            ),
        in_window:
          state.in_window + if(at >= state.window_start and at < state.window_end, do: 1, else: 0)
    }
  end

  defp received(_state, payload),
    do: raise("malformed benchmark payload of #{byte_size(payload)} bytes")

  defp amqp_connect(broker, container_id, options) do
    {:ok, client} =
      AMQP.start_link(
        [
          host: {127, 0, 0, 1},
          port: broker.amqp_port,
          container_id: container_id,
          observer: self(),
          operation_timeout_ms: @client_timeout_ms
        ] ++
          options
      )

    connected(client)
    {:ok, 1} = operation(client, AMQP.open_session(client, 1))
    client
  end

  defp connected(client) do
    receive do
      {:graviton_mq, ^client, {:connected, _peer}} ->
        :ok

      {:graviton_mq, ^client, {:disconnected, reason}} ->
        raise("connect failed: #{inspect(reason)}")
    after
      @operation_ms -> raise("client connection timeout")
    end
  end

  defp operation(client, {:ok, reference}) do
    receive do
      {:graviton_mq, ^client, {:operation, ^reference, result}} ->
        result

      {:graviton_mq, ^client, {:disconnected, reason}} ->
        raise("operation interrupted: #{inspect(reason)}")
    after
      @operation_ms -> raise("client operation timeout")
    end
  end

  defp operation(_client, admission), do: raise("command admission failed: #{inspect(admission)}")

  defp stop_client(client) do
    if Process.alive?(client), do: GenServer.stop(client, :normal, 5_000)
  end

  defp stop_workers do
    workers = Process.get(:bench_workers, [])
    for pid <- workers, do: send(pid, :stop)
    deadline = now_ms() + 8_000
    Enum.each(workers, &wait_dead(&1, deadline))
    for pid <- workers, Process.alive?(pid), do: Process.exit(pid, :kill)
  end

  defp wait_dead(pid, deadline) do
    if Process.alive?(pid) and now_ms() < deadline do
      Process.sleep(20)
      wait_dead(pid, deadline)
    end
  end

  # Closes the broker VM's stdin (EOF), waits up to 10 s, then kills it.
  defp stop_broker(nil), do: :ok

  defp stop_broker(broker) do
    try do
      Port.close(broker.port)
    rescue
      ArgumentError -> :already_closed
    end

    deadline = now_ms() + @stop_ms
    Enum.each(broker.os_pids, &wait_exited(&1, deadline))
    survivors = Enum.filter(broker.os_pids, &os_alive?/1)
    for pid <- survivors, do: System.cmd("kill", ["-KILL", Integer.to_string(pid)])

    if survivors == [],
      do: :ok,
      else: {:error, "broker VM did not stop within 10 s and was killed"}
  end

  defp wait_exited(os_pid, deadline) do
    if os_alive?(os_pid) and now_ms() < deadline do
      Process.sleep(20)
      wait_exited(os_pid, deadline)
    end
  end

  defp os_alive?(os_pid) do
    case File.read("/proc/#{os_pid}/stat") do
      {:ok, stat} -> not String.contains?(stat, ") Z ")
      {:error, _} -> false
    end
  end

  defp flush_mailbox do
    receive do
      _message -> flush_mailbox()
    after
      0 -> :ok
    end
  end

  defp log(line), do: Process.put(:bench_log, Enum.take([line | Process.get(:bench_log, [])], 20))
  defp log_tail, do: Process.get(:bench_log, []) |> Enum.reverse() |> Enum.join(" | ")

  defp environment(config) do
    %{
      commit: command("git", ["rev-parse", "HEAD"]),
      dirty: command("git", ["status", "--porcelain"]) != "",
      cpu_model: cpu_model(),
      logical_cores: :erlang.system_info(:logical_processors),
      memory_bytes: memory_bytes(),
      otp: otp_version(),
      elixir: System.version(),
      schedulers_online: System.schedulers_online(),
      data_directory: config.data_root,
      filesystem: filesystem(config.data_root),
      block_device: command("findmnt", ["-n", "-o", "SOURCE", "-T", config.data_root]),
      warmup_ms: config.profile.warmup_ms,
      measure_ms: config.profile.measure_ms,
      payload_bytes: config.payload_bytes
    }
  end

  defp command(executable, arguments) do
    case System.find_executable(executable) do
      nil ->
        "unavailable"

      path ->
        case System.cmd(path, arguments, stderr_to_stdout: true) do
          {output, 0} -> String.trim(output)
          {output, status} -> "unavailable (#{status}: #{String.trim(output)})"
        end
    end
  end

  defp cpu_model do
    with {:ok, info} <- File.read("/proc/cpuinfo"),
         [_, model] <- Regex.run(~r/^model name\s*:\s*(.+)$/m, info) do
      String.trim(model)
    else
      _ -> "unavailable"
    end
  end

  defp memory_bytes do
    with {:ok, info} <- File.read("/proc/meminfo"),
         [_, kib] <- Regex.run(~r/^MemTotal:\s+(\d+) kB$/m, info) do
      String.to_integer(kib) * 1024
    else
      _ -> nil
    end
  end

  defp otp_version do
    path = Path.join([:code.root_dir(), "releases", System.otp_release(), "OTP_VERSION"])

    case File.read(path) do
      {:ok, version} -> String.trim(version)
      {:error, _} -> System.otp_release()
    end
  end

  defp filesystem(directory) do
    case command("df", ["-T", directory]) |> String.split("\n") do
      [_header, row | _] -> row |> String.split() |> Enum.at(1, "unavailable")
      _ -> "unavailable"
    end
  end

  defp summary_line(%{status: "failed"} = result),
    do: "FAIL #{result.id} n=#{result.n}: #{result.reason}"

  defp summary_line(result) do
    "PASS #{result.id} n=#{result.n}: #{result.throughput} msg/s, " <>
      "consume #{result.consume_rate} msg/s, " <>
      "accept p50/p95/p99/p999/max #{latency(result.accept_latency_us)} us, " <>
      "e2e #{latency(result.e2e_latency_us)} us, duplicates #{result.duplicates}"
  end

  defp latency(nil), do: "-"

  defp latency(summary),
    do: "#{summary.p50}/#{summary.p95}/#{summary.p99}/#{summary.p999}/#{summary.max}"

  defp now_ms, do: System.monotonic_time(:millisecond)
  defp now_us, do: System.monotonic_time(:microsecond)
  defp json(value), do: value |> portable() |> :json.encode() |> IO.iodata_to_binary()

  defp portable(value) when is_map(value),
    do: Map.new(value, fn {key, child} -> {to_string(key), portable(child)} end)

  defp portable(value) when is_list(value), do: Enum.map(value, &portable/1)
  defp portable(nil), do: :null
  defp portable(value) when is_boolean(value), do: value
  defp portable(value) when is_atom(value), do: Atom.to_string(value)
  defp portable(value), do: value
end

GravitonMQBench.Run.main(System.argv())
