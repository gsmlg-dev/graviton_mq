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

baseline = File.read!(marker)

# upgrade.sh restricts the supported baseline releases. Every one since
# 0.9.0 exercises the multi-publication window through all three stages.
if Version.match?(baseline, ">= 0.8.0") do
  defmodule PublisherUpgrade do
    alias GravitonMQ.Core.{Message, Outcome}
    alias GravitonMQ.Runtime.AMQP10.{Persistence, Queue, Terminus}
    alias GravitonMQ.Storage.WAL

    @prefix <<0, 83, 117, 160, 8, 97, 98>>
    @raw @prefix <> "cdefgh"

    def run(baseline, stage, directory) do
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

      case baseline do
        "0.8.0" ->
          singleton(stage, config)

        _ ->
          window(stage, %{config | queue_options: [max_messages: 16]})
      end
    end

    defp singleton(stage, config) do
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

    # The old VM writes a full 16-tag v4 snapshot, then a non-contiguous
    # activation mask and a tagged withdrawal in its WAL tail. Neither
    # operation may delete the corresponding enqueued message.
    defp window("write", config) do
      {:ok, queue} = Queue.start_link({config, "orders"})
      id = Terminus.encode_target(%{id: <<1::256>>, principal: <<2::256>>, seconds: 300})
      {:ok, g} = Queue.request(queue, {:register_terminus, id, self()})
      for n <- 1..15, do: publish(queue, id, g, n)
      :ok = Queue.request(queue, {:publication, id, g, {<<16>>, @prefix}})
      :ok = GenServer.stop(queue)
      compact(config, 4)

      {queue, id, g} = resume_window(config, [], [7], 15)
      :ok = Queue.request(queue, {:forget_publication, id, g, <<3>>})
    end

    defp window("recover", config) do
      {queue, id, g} = resume_window(config, [7, 3], [], 15)
      publish(queue, id, g, 16)

      %{free_messages: 0, accepted_publications: 14, partial_publications: 0} =
        Queue.status(queue)

      :ok = Queue.request(queue, {:forget_publication, id, g, <<15>>})
      :ok = GenServer.stop(queue)
      compact(config, 4)
    end

    defp window("verify", config) do
      {queue, id, g} = resume_window(config, [7, 3, 15], [], 16)
      :ok = Queue.request(queue, {:forget_publication, id, g, <<16>>})
      %{ready: 16, accepted_publications: 12, partial_publications: 0} = Queue.status(queue)

      {:ok, reader} = Queue.register(queue, "reader", self())
      {:ok, deliveries} = Queue.claim(queue, "reader", reader, 16, 65_536)
      expected = Enum.map(1..16, &body/1)
      ^expected = Enum.map(deliveries, fn {_, message, _} -> message.encoded_content end)

      for {delivery, _, _} <- deliveries do
        :ok = Queue.settle(queue, "reader", reader, delivery.id, %Outcome.Retire{})
      end

      %{messages: 0, inflight: 0, pending_publications: 12} = Queue.status(queue)
    end

    defp body(n), do: @prefix <> <<n::48>>

    defp publish(queue, id, g, n) do
      request =
        {:enqueue, body(n), %Message.Format{family: "amqp-1.0", identifier: 0}, %Message.Index{},
         true}

      {:ok, {:accepted_durable, _}} = Queue.request(queue, {:publish, id, g, <<n>>, request})
    end

    defp resume_window(config, missing, drop, ready) do
      {:ok, queue} = Queue.start_link({config, "orders"})
      :ok = Queue.watch(queue, self())

      {:ok, [%{consumer: id, generation: g, expires: expires}]} =
        Queue.request(queue, {:recover_termini, self()})

      offered = for n <- 16..1//-1, do: <<n>>
      {:ok, {:publisher, records}} = Queue.request(queue, {:resume, id, g, offered, expires})
      tags = for n <- 16..1//-1, n not in missing, do: <<n>>
      ^tags = Enum.map(records, & &1["tag"])
      count = length(tags)
      %{ready: ^ready, pending_publications: ^count} = Queue.status(queue)

      for %{"tag" => <<n>>} = record <- records do
        if n == 16 and ready == 15 do
          digest = :crypto.hash(:sha256, @prefix)
          %{"status" => "partial", "prefix" => @prefix, "digest" => ^digest} = record
        else
          digest = :crypto.hash(:sha256, body(n))
          %{"status" => "accepted", "digest" => ^digest} = record
        end
      end

      keep = for <<n>> <- tags, n not in drop, do: <<n>>
      :ok = Queue.request(queue, {:activate_target, id, g, expires, keep})
      {queue, id, g}
    end

    defp compact(config, version) do
      {:ok, p, machine} = Persistence.open(config.persistence, "orders", config.queue_options)
      {:ok, [_ | chunks] = base} = Persistence.compaction_events(machine, "orders", 8192)
      bytes = Enum.map_join(chunks, & &1.data["bytes"])
      %{"version" => ^version} = :erlang.binary_to_term(bytes, [:safe])
      {:ok, _} = WAL.compact(p.owner, base)
      Persistence.close(p)
    end
  end

  PublisherUpgrade.run(baseline, stage, Path.join(directory, "publisher"))
end

Upgrade.run(System.argv())
# No client disconnect or orderly OTP shutdown before reopening the stores.
System.halt(0)
