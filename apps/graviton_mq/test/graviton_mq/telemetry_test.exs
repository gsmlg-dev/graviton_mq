defmodule GravitonMQ.TelemetryTest do
  use ExUnit.Case, async: false

  def record(name, measurements, metadata, observer) do
    send(observer, {name, measurements, metadata})
  end

  setup do
    id = make_ref()

    names = [
      [:graviton_mq, :health],
      [:graviton_mq, :amqp10, :status],
      [:graviton_mq, :amqp10, :status_query],
      [:graviton_mq, :mqtt, :transition],
      [:graviton_mq, :mqtt, :auth],
      [:graviton_mq, :mqtt, :status],
      [:graviton_mq, :wal, :sync]
    ]

    :ok = :telemetry.attach_many(id, names, &__MODULE__.record/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
  end

  test "health reports carry bounded labels only" do
    b =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         amqp10: [auth: :anonymous, container_id: "secret", queues: ["secret"]]}
      )

    report = GravitonMQ.health(b)
    refute_received {[:graviton_mq, :amqp10, :status_query], _, _}
    assert report == %{status: :ready, mqtt: :disabled, amqp10: :ready}
    assert_receive {[:graviton_mq, :health], %{duration: duration} = measurements, ^report}
    assert is_integer(duration) and duration >= 0 and map_size(measurements) == 1
  end

  def hold_status(_event, _measurements, _metadata, observer) do
    send(observer, {:observing, self()})

    receive do
      :release -> :ok
    after
      5_000 -> :ok
    end
  end

  test "a slow status observer cannot stall the MQTT owner or either health probe" do
    instance =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         mqtt: [auth: :anonymous],
         amqp10: [auth: :anonymous, container_id: "health", queues: ["a"]]}
      )

    handler = make_ref()

    :ok =
      :telemetry.attach(
        handler,
        [:graviton_mq, :mqtt, :status],
        &__MODULE__.hold_status/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler) end)
    task = Task.async(fn -> GravitonMQ.status(instance) end)
    assert_receive {:observing, pid}, 2_000

    try do
      assert pid == task.pid
      assert %{status: :ready, mqtt: :ready, amqp10: :ready} = GravitonMQ.health(instance)
      refute_received {[:graviton_mq, :amqp10, :status], _, _}
      refute_received {:observing, _}
    after
      send(pid, :release)
    end

    assert {:ok, %{storage: :ready}} = Task.await(task)
  end

  test "AMQP status preserves partial coverage while omitting addresses and identities" do
    broker =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         amqp10: [auth: :anonymous, container_id: "secret", queues: ["one", "two"]]}
      )

    assert {:ok, status} = GravitonMQ.amqp10_status(broker)
    assert_receive {[:graviton_mq, :amqp10, :status], %{queues: 2, messages: 0}, meta}
    assert meta == %{}
    assert_receive {[:graviton_mq, :amqp10, :status_query], query, metadata}
    assert metadata == %{}
    assert %{queries: 2, started: 2, completed: 2, unresponsive: 0} = query
    assert map_size(query) == 10
    assert Enum.all?(query, fn {_, value} -> is_integer(value) and value >= 0 end)

    assert query.duration ==
             query.manager_duration + query.submission_duration + query.collection_duration

    assert query.queue_wait_duration <= query.duration
    assert query.barrier_duration <= query.duration

    queue = %{
      status.queues["one"]
      | messages: 3,
        ready: 2,
        inflight: 1,
        publishers: 3,
        pending_publications: 4,
        accepted_publications: 3,
        partial_publications: 1,
        publication_bytes: 45,
        oldest_publication_ms: 500,
        consumers: 1,
        storage: :failed,
        bytes: 300
    }

    queues = %{
      "one" => queue,
      "two" => queue,
      "secret" => :unavailable,
      "blocked" => :unresponsive
    }

    GravitonMQ.Runtime.Telemetry.amqp_status(%{status | queues: queues})
    assert_receive {[:graviton_mq, :amqp10, :status], counts, metadata}
    assert metadata == %{}

    assert counts == %{
             connections: 0,
             links: 0,
             suspended_links: 0,
             waiting_publishers: 0,
             publication_slots: 0,
             deferred_publishers: 0,
             operations: 0,
             queue_requests: 0,
             queue_fences: 0,
             queues: 4,
             unavailable: 1,
             unresponsive: 1,
             storage_failures: 2,
             messages: 6,
             ready: 4,
             inflight: 2,
             publishers: 6,
             pending_publications: 8,
             accepted_publications: 6,
             partial_publications: 2,
             publication_bytes: 90,
             oldest_publication_ms: 500,
             consumers: 2,
             bytes: 600
           }
  end

  test "MQTT events expose counts and fixed labels for live network traffic" do
    b =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         mqtt: [auth: :anonymous, listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]]}
      )

    {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.status(b)
    {:ok, s} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 1000)
    :ok = :gen_tcp.send(s, <<16, 19, 0, 4, "MQTT", 5, 2, 0, 30, 0, 0, 6, "secret">>)
    assert {:ok, <<32, _::binary>>} = :gen_tcp.recv(s, 0, 1000)
    :ok = :gen_tcp.send(s, <<0x32, 17, 0, 6, "secret", 0, 1, 0, "secret">>)
    assert {:ok, <<64, _::binary>>} = :gen_tcp.recv(s, 0, 1000)
    assert {:ok, %{sessions: 1}} = GravitonMQ.status(b)
    assert_receive {[:graviton_mq, :mqtt, :status], %{sessions: 1, connections: 1}, status}, 1000
    assert status == %{}

    assert_receive {[:graviton_mq, :mqtt, :transition], measures, %{operation: :publish1} = meta},
                   1000

    assert meta == %{operation: :publish1, status: :ok, storage: :memory}
    assert measures.count == 1
    assert Enum.all?(measures, fn {_, v} -> is_integer(v) and v >= 0 end)

    assert_receive {[:graviton_mq, :mqtt, :auth], %{duration: _},
                    %{kind: :authenticate, status: :ok}},
                   1000

    assert_receive {[:graviton_mq, :mqtt, :auth], %{duration: _},
                    %{kind: :authorize, status: :ok}},
                   1000

    :gen_tcp.close(s)
  end

  test "WAL observer drops arbitrary fields and preserves unknown outcomes" do
    GravitonMQ.Runtime.Telemetry.wal(:sync, %{duration: 42, requests: 3, path: "secret"}, %{
      stream_id: "secret",
      mode: :opaque,
      status: :unknown_outcome
    })

    assert_receive {[:graviton_mq, :wal, :sync], measures, meta}
    assert measures == %{duration: 42, requests: 3}
    assert meta == %{mode: :opaque, status: :unknown_outcome}
  end
end
