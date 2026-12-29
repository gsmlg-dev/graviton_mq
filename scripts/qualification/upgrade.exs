# Driven by upgrade.sh. Use public APIs from each build, including the old
# serializers. Never generate source data with the target implementation.
defmodule Upgrade do
  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message
  alias GravitonMQ.AMQP10Client, as: AMQP
  alias GravitonMQ.MQTTClient, as: MQTT

  @ip {127, 0, 0, 1}
  @listeners [[transport: :tcp, ip: @ip, port: 0]]
  @timeout 15_000

  def run([stage, directory, version]) do
    {mqtt_count, orders} =
      case stage do
        "write" -> {0, []}
        "recover" -> {2, ["old-1", "old-2"]}
        "verify" -> {0, ["new"]}
      end

    count = length(orders)
    {:ok, _} = Application.ensure_all_started(:graviton_mq)
    {:ok, _} = Application.ensure_all_started(:graviton_mq_client)

    for app <- ~w(graviton_mq graviton_mq_core graviton_mq_storage graviton_mq_mqtt
        graviton_mq_amqp10 graviton_mq_runtime graviton_mq_client)a do
      actual = to_string(Application.spec(app, :vsn))
      if actual != version, do: raise("#{app} expected #{version}, loaded #{actual}")
    end

    {:ok, broker} =
      GravitonMQ.start_link(
        name: nil,
        runtime_supervisor_name: nil,
        mqtt: [
          auth: :anonymous,
          host_principal: :host,
          persistence: [directory: Path.join(directory, "mqtt"), stream_id: "mqtt-upgrade"],
          listeners: @listeners
        ],
        amqp10: [
          container_id: "upgrade",
          auth: :anonymous,
          queues: ["orders"],
          persistence: [directory: Path.join(directory, "amqp"), stream_id: "amqp-upgrade"],
          listeners: @listeners
        ]
      )

    {:ok, %{pending_deliveries: ^mqtt_count, listeners: [%{port: port}]}} =
      GravitonMQ.status(broker)

    {:ok,
     %{
       queues: %{"orders" => %{messages: ^count, ready: ^count}},
       listeners: [%{port: amqp_port}]
     }} =
      GravitonMQ.amqp10_status(broker)

    {:ok, client} =
      MQTT.start_link(
        host: @ip,
        port: port,
        client_id: "upgrade",
        observer: self(),
        max_deliveries: 2,
        keep_alive: 0,
        session_expiry_interval: 300,
        persistence: [directory: Path.join(directory, "client")]
      )

    connected(client)
    mqtt(stage, broker, client)
    amqp(stage, broker, amqp_port, orders)

    receive do
      {:graviton_mq, _, {:recovered_delivery, _, _, _}} -> raise "unexpected recovery"
      {:graviton_mq, _, {:delivery, _, _}} -> raise "duplicate MQTT delivery"
      {:graviton_mq, _, {:delivery, _, _, _, _, _}} -> raise "duplicate AMQP delivery"
      {:graviton_mq, _, {:storage_error, reason}} -> raise "storage error: #{inspect(reason)}"
      {:graviton_mq, _, {:disconnected, reason}} -> raise "disconnect: #{inspect(reason)}"
    after
      0 -> :ok
    end
  end

  defp mqtt("write", broker, client) do
    {:ok, [2]} = operation(MQTT.subscribe(client, "q", qos: 2))
    _first = publish(broker, client, "first")
    second = publish(broker, client, "second")
    # PUBREC must follow PUBLISH order. One host decision is still outstanding
    # and the other is saved behind it, with no PUBREC on the wire yet.
    :ok = MQTT.ack(client, second)
    %{phase: :connected, deliveries: 2} = MQTT.status(client)
    {:ok, %{pending_deliveries: 2}} = GravitonMQ.status(broker)
  end

  defp mqtt(stage, broker, client) do
    if stage == "recover" do
      first = recovered(client, "first", :await_host)
      _second = recovered(client, "second", :ack_pending)
      :ok = MQTT.ack(client, first)
    end

    drained(broker, client)
    # A fresh exchange must use the stored subscription on both new boots.
    ref = publish(broker, client, stage)
    :ok = MQTT.ack(client, ref)
    drained(broker, client)
  end

  defp publish(broker, client, payload) do
    :ok = MQTT.request(client, 1)
    {:ok, {:accepted_durable, _}} = operation(GravitonMQ.publish(broker, "q", payload, qos: 2))

    receive do
      {:graviton_mq, ^client, {:delivery, ref, %{topic: "q", qos: 2, payload: actual}}} ->
        ^payload = actual
        ref
    after
      @timeout -> raise "missing MQTT delivery #{payload}"
    end
  end

  defp recovered(client, payload, phase) do
    receive do
      {:graviton_mq, ^client,
       {:recovered_delivery, ref, %{topic: "q", qos: 2, payload: ^payload}, saved}} ->
        ^phase = saved
        ref
    after
      @timeout -> raise "missing recovered MQTT delivery #{payload}"
    end
  end

  defp drained(broker, client) do
    eventually(fn ->
      match?(%{phase: :connected, deliveries: 0, pending: 0}, MQTT.status(client)) and
        match?({:ok, %{pending_deliveries: 0}}, GravitonMQ.status(broker))
    end)
  end

  defp amqp(stage, broker, port, orders) do
    {:ok, client} =
      AMQP.start_link(host: @ip, port: port, container_id: "upgrade-client", observer: self())

    "upgrade" = connected(client)
    {:ok, 1} = operation(AMQP.open_session(client, 1))

    if orders != [] do
      {:ok, link} =
        operation(AMQP.attach(client, 1, "receive", :receiver, address: Value.string("orders")))

      count = length(orders)
      {:ok, ^count} = operation(AMQP.request(client, 1, link, count, count * 1_048_576))

      for order <- orders do
        expected = message(order)

        receive do
          {:graviton_mq, ^client, {:delivery, ref, 1, ^link, actual, _}} ->
            ^expected = actual
            {:ok, _} = operation(AMQP.settle(client, ref, %Outcome.Accepted{}))
        after
          @timeout -> raise "missing AMQP delivery #{order}"
        end
      end

      queue_size(broker, 0)
    end

    # A live marker distinguishes replay of post-upgrade settlements from an
    # accidentally empty store when the target starts for the second time.
    outgoing =
      case stage do
        "write" -> ["old-1", "old-2"]
        "recover" -> ["new"]
        "verify" -> []
      end

    if outgoing != [] do
      {:ok, link} =
        operation(AMQP.attach(client, 1, "send", :sender, address: Value.string("orders")))

      for order <- outgoing do
        {:ok, %Outcome.Accepted{}} = operation(AMQP.send_message(client, 1, link, message(order)))
      end

      queue_size(broker, length(outgoing))
    end
  end

  defp message(order) do
    {:ok, raw} =
      Message.encode_sections([
        {:header, Value.list([Value.boolean(true)])},
        {:data, Value.binary(order)}
      ])

    raw
  end

  defp queue_size(broker, count) do
    eventually(fn ->
      match?(
        {:ok, %{queues: %{"orders" => %{messages: ^count, ready: ^count}}}},
        GravitonMQ.amqp10_status(broker)
      )
    end)
  end

  defp connected(client) do
    receive do
      {:graviton_mq, ^client, {:connected, peer}} -> peer
    after
      @timeout -> raise "connection timeout"
    end
  end

  defp operation({:ok, ref}) do
    receive do
      {:graviton_mq, _, {:operation, ^ref, result}} -> result
    after
      @timeout -> raise "missing operation result"
    end
  end

  defp eventually(check, remaining \\ 1000)
  defp eventually(_, 0), do: raise("timed out waiting for durable state")

  defp eventually(check, remaining) do
    unless check.() do
      Process.sleep(10)
      eventually(check, remaining - 1)
    end
  end
end

# The v0.8.0 build introduced durable publish receipts. Exercise the
# original queue owner directly so that both compaction and the crash point
# between admission and second settlement are deterministic.
[stage, directory, version] = System.argv()
marker = Path.join(directory, "baseline")
if stage == "write", do: File.write!(marker, version)

if File.read!(marker) == "0.8.0" do
  defmodule PublisherUpgrade do
    alias GravitonMQ.Core.Message
    alias GravitonMQ.Runtime.AMQP10.{Persistence, Queue, Terminus}
    alias GravitonMQ.Storage.WAL

    @prefix <<0, 83, 117, 160, 8, 97, 98>>
    @raw @prefix <> "cdefgh"

    def run(stage, directory) do
      File.mkdir_p!(directory)

      config = %{
        queue_options: [],
        max_connections: 2,
        persistence: %{
          directory: directory,
          stream_id: "publisher-upgrade",
          max_record_bytes: 8192,
          max_log_bytes: 1_048_576,
          fault_injector: nil
        }
      }

      if stage == "write" do
        {:ok, queue} = Queue.start_link({config, "orders"})
        id = Terminus.encode_target(%{id: <<1::256>>, principal: <<2::256>>, seconds: 300})
        {:ok, g} = Queue.request(queue, {:register_terminus, id, self()})
        :ok = Queue.request(queue, {:publication, id, g, {"old", @prefix}})
        :ok = GenServer.stop(queue)
        compact(config, 3)
      end

      {:ok, queue} = Queue.start_link({config, "orders"})
      :ok = Queue.watch(queue, self())

      {:ok, [%{consumer: id, generation: g, expires: expires}]} =
        Queue.request(queue, {:recover_termini, self()})

      resume = {:resume, id, g, ["old", "new"], expires}

      publish =
        {:enqueue, @raw, %Message.Format{family: "amqp-1.0", identifier: 0}, %Message.Index{},
         true}

      hash = :crypto.hash(:sha256, @raw)

      case stage do
        "write" ->
          # Append the real v1 admission to the compacted v3 partial.
          {:ok, {:publisher, %{"prefix" => @prefix}}} = Queue.request(queue, resume)
          :ok = Queue.request(queue, {:activate_target, id, g, expires, true})
          {:ok, {:accepted_durable, _}} = Queue.request(queue, {:publish, id, g, "old", publish})

        "recover" ->
          {:ok, {:publisher, [%{"tag" => "old", "status" => "accepted", "digest" => ^hash}]}} =
            Queue.request(queue, resume)

          :ok = Queue.request(queue, {:activate_target, id, g, expires, ["old"]})
          {:ok, {:accepted_durable, _}} = Queue.request(queue, {:publish, id, g, "new", publish})
          :ok = GenServer.stop(queue)
          compact(config, 4)

        "verify" ->
          {:ok,
           {:publisher,
            [%{"tag" => "old", "digest" => ^hash}, %{"tag" => "new", "digest" => ^hash}]}} =
            Queue.request(queue, resume)

          :ok = Queue.request(queue, {:activate_target, id, g, expires, ["old", "new"]})
          :ok = Queue.request(queue, {:forget_publication, id, g, "old"})
          %{ready: 2, pending_publications: 1, accepted_publications: 1} = Queue.status(queue)
      end
    end

    defp compact(config, version) do
      {:ok, p, machine} = Persistence.open(config.persistence, "orders", config.queue_options)
      {:ok, [_, chunk] = base} = Persistence.compaction_events(machine, "orders", 8192)
      %{"version" => ^version} = :erlang.binary_to_term(chunk.data["bytes"], [:safe])
      {:ok, _} = WAL.compact(p.owner, base)
      Persistence.close(p)
    end
  end

  PublisherUpgrade.run(stage, Path.join(directory, "publisher"))
end

Upgrade.run(System.argv())
# No client disconnect or orderly OTP shutdown before reopening the stores.
System.halt(0)
