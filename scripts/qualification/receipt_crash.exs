# One disposable broker VM. Only its parent drives these commands over stdin.
[root, version, run, count] = System.argv()
count = String.to_integer(count)
{:ok, _} = Application.ensure_all_started(:graviton_mq)

for app <- ~w(graviton_mq graviton_mq_core graviton_mq_storage graviton_mq_mqtt
              graviton_mq_amqp10 graviton_mq_runtime)a do
  ^version = to_string(Application.spec(app, :vsn))
end

listeners = [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]

{:ok, broker} =
  GravitonMQ.start_link(
    name: nil,
    runtime_supervisor_name: nil,
    mqtt: [
      auth: :anonymous,
      persistence: [directory: Path.join(root, "mqtt"), stream_id: run <> ".mqtt5"],
      listeners: listeners
    ],
    amqp10: [
      container_id: "receipt-crash",
      auth: :anonymous,
      max_recoverable_links: 1,
      max_pending_publications_per_link: count,
      queues: ["orders"],
      queue_options: [max_messages: count, max_message_bytes: 4096],
      persistence: [directory: Path.join(root, "amqp"), stream_id: run <> ".amqp10"],
      listeners: listeners
    ]
  )

{:ok, %{listeners: [%{port: mqtt}]}} = GravitonMQ.status(broker)
{:ok, %{listeners: [%{port: amqp}]}} = GravitonMQ.amqp10_status(broker)
IO.puts("READY #{System.pid()} #{mqtt} #{amqp}")

for command <- IO.stream(:stdio, :line) do
  backlog =
    case String.trim(command) do
      "seed" -> 0
      "full" -> count
      "empty" -> 0
    end

  :ok =
    Enum.reduce_while(1..500, :timeout, fn _, _ ->
      {:ok, %{profile: :local_durable, storage: :ready} = m} =
        GravitonMQ.status(broker)

      {:ok, %{queues: %{"orders" => %{profile: :local_durable, storage: :ready} = q}}} =
        GravitonMQ.amqp10_status(broker)

      if m.sessions == 1 and m.pending_deliveries == backlog and m.connections == 0 and
           m.prepared == 0 and
           q.messages == backlog and q.ready == backlog and q.inflight == 0 and
           q.pending_publications == 0 and q.consumers == 0 and q.publishers == 0 do
        {:halt, :ok}
      else
        Process.sleep(20)
        {:cont, :timeout}
      end
    end)

  IO.puts("CHECKED #{String.trim(command)}")
end

Supervisor.stop(broker)
