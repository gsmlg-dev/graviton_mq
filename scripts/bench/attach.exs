# Run in a dedicated VM. No other instance may emit WAL events during a phase.
Code.require_file("observation.exs", __DIR__)
Code.require_file("stats.exs", __DIR__)

defmodule GravitonMQBench.Attach do
  @moduledoc false
  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message
  alias GravitonMQ.AMQP10Client, as: Client
  alias GravitonMQBench.{Observation, Stats, Timeline}

  @address "attach"
  @timeout 65_000
  @interval 10

  def main(args) do
    {options, []} =
      OptionParser.parse!(args,
        strict: [
          data_dir: :string,
          publishers: :integer,
          sync_delay_ms: :integer,
          require_ready: :boolean
        ]
      )

    n = Keyword.get(options, :publishers, 64)
    delay = Keyword.get(options, :sync_delay_ms, 0)
    true = n in 1..64 and delay in 0..1000
    {:ok, _} = Application.ensure_all_started(:graviton_mq_runtime)
    {:ok, _} = Application.ensure_all_started(:graviton_mq_client)
    root = Path.expand(Keyword.get(options, :data_dir, System.tmp_dir!()))
    File.mkdir_p!(root)
    directory = Path.join(root, "attach-#{System.pid()}-#{System.unique_integer([:positive])}")
    File.mkdir!(directory)

    try do
      run(directory, n, delay, options[:require_ready])
    after
      File.rm_rf!(directory)
    end
  end

  defp run(directory, n, delay, strict) do
    injected = :ets.new(:delay, [:public])

    wal =
      [directory: directory, stream_id: "attach"] ++
        Observation.sync_delay_options(injected, delay)

    {:ok, broker} =
      GravitonMQ.start_link(
        name: nil,
        runtime_supervisor_name: nil,
        amqp10: [
          container_id: "bench",
          auth: :anonymous,
          queues: [@address],
          listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]],
          max_connections: 256,
          max_auth_jobs: 128,
          max_recoverable_links: 64,
          persistence: wal
        ]
      )

    try do
      {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)

      receivers =
        for i <- 1..4 do
          name = "consumer-#{i}"
          client = connect(port, name)

          {:ok, link} =
            result(
              client,
              Client.attach(client, 1, name, :receiver,
                address: Value.string(@address),
                max_message_bytes: 1024
              )
            )

          {:ok, ^n} = result(client, Client.request(client, 1, link, n, n * 1024))
          client
        end

      senders = for i <- 1..n, do: {connect(port, "sender-#{i}"), i}
      {attached, cold} = phase(broker, fn read -> attach(senders, read) end)

      steady =
        if cold.failed == 0 do
          {_, steady} = phase(broker, fn read -> publish(attached, read) end)
          steady
        end

      report = %{
        runtime: to_string(Application.spec(:graviton_mq_runtime, :vsn)),
        client: to_string(Application.spec(:graviton_mq_client, :vsn)),
        publishers: n,
        sync_delay_ms: delay,
        cold: cold,
        steady: steady || :null
      }

      IO.puts(["ATTACH_RESULT ", :json.encode(report)])

      if cold.failed > 0, do: raise("only #{cold.attached}/#{n} successful Attach operations")
      true = cold.status_periodic_count > 0 and steady.status_periodic_count > 0
      true = steady.settled == n and steady.retired == n
      true = cold.records == 2 * n
      true = cold.syncs > 0 and steady.syncs > 0

      if Version.match?(report.runtime, ">= 0.15.0") do
        true = cold.syncs in 1..n
        true = cold.registration_group_size.max in 2..32
        true = cold.registration_group_size.total == 2 * n
        true = cold.registration_group_size.count == cold.syncs
      end

      for client <- receivers ++ Enum.map(senders, &elem(&1, 0)) do
        {:ok, :closed} = result(client, Client.close(client))
        if Process.alive?(client), do: GenServer.stop(client)
      end

      if strict && cold.misses + steady.misses > 0, do: raise("status missed")
    after
      Supervisor.stop(broker, :normal, @timeout)
    end
  end

  defp phase(broker, run) do
    timeline = Timeline.start()
    table = Observation.start(timeline)

    read = fn source ->
      Observation.status(timeline, @address, fn -> GravitonMQ.amqp10_status(broker) end, source)
    end

    try do
      {result, detail} = run.(read)
      stats = Observation.snapshot(table)
      status = Timeline.snapshot(timeline)
      samples = Enum.filter(status.events, &(&1.kind == :amqp_status))

      stage_us =
        for key <-
              ~w(publisher_schedule publisher_flow pump_ack group_wait group_sync capacity_rpc enqueue queue_status pump_status claim_in_group claim_deferred),
            %{count: count, p99: p99} <- [stats[key <> "_us"]],
            into: %{},
            do: {key, %{count: count, p99: p99}}

      summary =
        status
        |> Map.drop([:events, :heartbeat_count, :heartbeat_max_lag_us])
        |> Map.merge(%{
          stage_us: stage_us,
          misses: status.status_count - status.status_ready,
          samples: samples,
          syncs: get_in(stats, ["wal_sync_us", :count]) || 0,
          records: get_in(stats, [:append_records, :total]) || 0,
          registration_group_size: stats[:registration_group_size] || :null,
          settled: get_in(stats, ["publication_settle_us", :count]) || 0,
          retired: get_in(stats, ["publication_retire_us", :count]) || 0
        })

      {result, Map.merge(summary, detail)}
    after
      :ok = :telemetry.detach(Observation)
      # Detaching cannot cancel an in-flight callback. Keep the two phases'
      # separate ETS tables alive until the script owner exits after broker
      # shutdown. A stale callback must never detach the next phase's handler.
      Timeline.stop_heartbeat(timeline)
    end
  end

  defp connect(port, name) do
    {:ok, client} =
      Client.start_link(
        host: {127, 0, 0, 1},
        port: port,
        container_id: name,
        operation_timeout_ms: 60_000
      )

    receive do
      {:graviton_mq, ^client, {:connected, _}} -> :ok
      {:graviton_mq, ^client, {:disconnected, reason}} -> raise inspect(reason)
    after
      @timeout -> raise "connect timeout"
    end

    {:ok, 1} = result(client, Client.open_session(client, 1))
    client
  end

  defp result(client, {:ok, ref}) do
    receive do
      {:graviton_mq, ^client, {:operation, ^ref, result}} -> result
      {:graviton_mq, ^client, {:disconnected, reason}} -> raise inspect(reason)
    after
      @timeout -> raise "operation timeout"
    end
  end

  defp result(_, error), do: error

  defp attach(senders, read) do
    parent = self()

    tasks =
      for {client, i} <- senders do
        Task.async(fn ->
          send(parent, {:waiting, self()})

          receive do
            :start ->
              response =
                result(
                  client,
                  Client.attach(client, 1, "sender-#{i}", :sender,
                    address: Value.string(@address),
                    resume_timeout: 120,
                    durable_terminus: true
                  )
                )

              {client, i, response, now_us()}
          end
        end)
      end

    for %{pid: pid} <- tasks do
      receive do
        {:waiting, ^pid} -> :ok
      after
        @timeout -> raise "start gate timeout"
      end
    end

    # The polling task releases all senders, then immediately starts its first
    # status call. Never put an individual Attach reply on the start path.
    sampler =
      Task.async(fn ->
        started = now_us()
        for task <- tasks, do: send(task.pid, :start)
        poll(read)
        started
      end)

    rows = Task.await_many(tasks, @timeout)
    send(sampler.pid, :stop)
    started = Task.await(sampler, @timeout)
    attached = for {client, i, {:ok, link}, _} <- rows, do: {client, i, link}
    n = length(senders)

    if length(attached) == n, do: drain(read, n, now_us() + @timeout * 1000)
    times = for {_, _, {:ok, _}, at} <- rows, do: at - started

    {attached,
     %{
       attached: length(attached),
       failed: n - length(attached),
       gate_to_attach_us: Stats.latency_summary(times) || :null
     }}
  end

  defp poll(read) do
    read.(:periodic)

    receive do
      :stop -> :ok
    after
      @interval -> poll(read)
    end
  end

  defp publish(attached, read) do
    sampler = Task.async(fn -> poll(read) end)
    started = now_us()

    sent =
      for {client, i, link} <- attached do
        {:ok, raw} =
          Message.encode_sections(
            header: Value.list([Value.boolean(true)]),
            data: Value.binary(<<i::16>>)
          )

        command = Client.send_message(client, 1, link, raw, delivery_tag: Value.binary(<<i::16>>))
        {client, command, raw}
      end

    for {client, command, _} <- sent do
      {:ok, %Outcome.Accepted{}} = result(client, command)
    end

    accepted = now_us()

    deliveries =
      for _ <- sent do
        receive do
          {:graviton_mq, client, {:delivery, delivery, 1, _, raw, %{message_format: 0}}} ->
            {client, Client.settle(client, delivery, %Outcome.Accepted{}), raw}
        after
          @timeout -> raise "delivery timeout"
        end
      end

    for {client, command, _} <- deliveries do
      {:ok, %Outcome.Accepted{}} = result(client, command)
    end

    true =
      Enum.sort(Enum.map(sent, &elem(&1, 2))) == Enum.sort(Enum.map(deliveries, &elem(&1, 2)))

    n = length(sent)
    drain(read, n, now_us() + @timeout * 1000)
    drained = now_us()
    send(sampler.pid, :stop)
    Task.await(sampler, @timeout)

    receive do
      {:graviton_mq, _, {:delivery, _, _, _, _, _}} -> raise "unexpected extra delivery"
    after
      0 -> :ok
    end

    {:ok,
     %{
       accepted: n,
       delivered: n,
       accept_all_us: accepted - started,
       drained_us: drained - started
     }}
  end

  defp drain(read, n, deadline) do
    case read.(:foreground) do
      {:ok,
       %{
         suspended_links: 0,
         queue_fences: 0,
         queues: %{
           @address => %{
             storage: :ready,
             consumers: 4,
             publishers: ^n,
             messages: 0,
             inflight: 0,
             pending_publications: 0
           }
         }
       }} ->
        :ok

      _ ->
        if now_us() >= deadline, do: raise("queue did not drain")
        Process.sleep(@interval)
        drain(read, n, deadline)
    end
  end

  defp now_us, do: System.monotonic_time(:microsecond)
end

GravitonMQBench.Attach.main(System.argv())
