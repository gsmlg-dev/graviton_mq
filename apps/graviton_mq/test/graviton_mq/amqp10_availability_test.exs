defmodule GravitonMQ.AMQP10.AvailabilityTest do
  use ExUnit.Case, async: true

  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message, as: MessageCodec
  alias GravitonMQ.AMQP10Client, as: Client
  alias GravitonMQ.Runtime.AMQP10.{Broker, Queue}

  # A pending queue request is classified at its 5 s deadline.
  @moduletag timeout: 30_000

  def capture_query(_, measurements, _, caller) do
    if self() == caller, do: send(caller, {:query, measurements})
  end

  defp observe_queries do
    handler = make_ref()

    :ok =
      :telemetry.attach(
        handler,
        [:graviton_mq, :amqp10, :status_query],
        &__MODULE__.capture_query/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(handler) end)
  end

  test "a suspended queue delays only its own Links and is fenced at the request deadline" do
    broker = broker!()
    supervisor = amqp_supervisor(broker)
    manager = child(supervisor, Broker)
    orders = child(supervisor, {Queue, "orders"})
    other = child(supervisor, {Queue, "other"})
    connections = child(supervisor, :connections)

    for body <- ["first", "second"], do: enqueue!(orders, "orders", message(body))

    consumer = client!(broker)
    link = attach!(consumer, "orders-consumer", :receiver, "orders")
    assert {:ok, 1} = operation(Client.request(consumer, 0, link, 1, 1_048_576), consumer)
    assert_receive {:graviton_mq, ^consumer, {:delivery, unsettled, 0, ^link, _, _}}, 2_000
    assert %{ready: 1, inflight: 1, consumers: 1} = Queue.status(orders)

    bystander = client!(broker)
    publisher = attach!(bystander, "other-publisher", :sender, "other")
    reader = attach!(bystander, "other-consumer", :receiver, "other")
    connection_count = DynamicSupervisor.count_children(connections).active
    :sys.suspend(orders)

    try do
      deadline = System.monotonic_time(:millisecond) + 5_000
      # The Manager sends the settle to the suspended queue; it is never taken.
      assert {:ok, _} =
               operation(Client.settle(consumer, unsettled, %Outcome.Accepted{}), consumer)

      within!(500, fn ->
        assert {:ok, %Outcome.Accepted{}} =
                 operation(
                   Client.send_message(bystander, 0, publisher, message("unaffected")),
                   bystander
                 )
      end)

      within!(500, fn -> attach!(bystander, "other-late", :receiver, "other") end)

      within!(500, fn ->
        assert {:ok, 1} =
                 operation(Client.request(bystander, 0, reader, 1, 1_048_576), bystander)

        assert_receive {:graviton_mq, ^bystander, {:delivery, reference, 0, ^reader, _, _}}, 500

        assert {:ok, _} =
                 operation(Client.settle(bystander, reference, %Outcome.Accepted{}), bystander)
      end)

      assert System.monotonic_time(:millisecond) < deadline,
             "bystander work must complete before the 5 s request deadline"

      # The Manager answers status at once; the stalled queue is reported as
      # :unresponsive (not fenced yet) within the 1 s status deadline (Q6).
      observe_queries()
      status = within!(1_000, fn -> GravitonMQ.amqp10_status(broker) end)
      assert_received {:query, %{queries: 2, started: 1, completed: 1, unresponsive: 1} = sample}
      assert sample.queue_wait_duration >= sample.collection_duration
      assert sample.duration >= sample.queue_wait_duration
      assert {:ok, %{queues: %{"orders" => :unresponsive, "other" => %{}}} = status_map} = status
      assert status_map.queue_requests >= 1
      assert status_map.queue_fences == 0
      assert %{status: :degraded, amqp10: :timeout} = GravitonMQ.health(broker, 2_000)

      assert child(supervisor, Broker) == manager
      refute_received {:graviton_mq, ^consumer, {:session, 0, {:detached, ^link, _}}}

      # The settle was not executed: the queue is fenced at its deadline.
      assert_receive {:graviton_mq, ^consumer, {:session, 0, {:detached, ^link, error}}}, 7_000
      assert {:peer_detach, %{condition: %Value{value: "amqp:internal-error"}}} = error

      assert {:ok, %{queues: %{"orders" => :unavailable}, queue_fences: 1}} =
               within!(1_000, fn -> GravitonMQ.amqp10_status(broker) end)

      assert %{status: :degraded, amqp10: :unavailable} = GravitonMQ.health(broker)
      assert child(supervisor, Broker) == manager
      assert DynamicSupervisor.count_children(connections).active == connection_count

      # A new Link on the fenced queue is refused explicitly, not hung.
      assert {:error, _} =
               operation(
                 Client.attach(consumer, 0, "refused", :receiver, address: Value.string("orders")),
                 consumer
               )
    after
      :sys.resume(orders)
    end

    # The fenced lease is released by the queue: no claimed message is lost.
    eventually!(fn -> match?(%{ready: 2, inflight: 0, consumers: 0}, Queue.status(orders)) end)
    eventually!(fn -> Queue.status(other).messages == 0 end)

    # The probe restores the queue and new Links work again.
    eventually!(
      fn ->
        match?({:ok, %{queues: %{"orders" => %{ready: 2}}}}, GravitonMQ.amqp10_status(broker))
      end,
      5_000
    )

    assert %{status: :ready, amqp10: :ready} = GravitonMQ.health(broker)
    link = attach!(consumer, "orders-again", :receiver, "orders")
    assert {:ok, 1} = operation(Client.request(consumer, 0, link, 1, 1_048_576), consumer)
    assert_receive {:graviton_mq, ^consumer, {:delivery, _, 0, ^link, _, _}}, 2_000
    assert child(supervisor, Broker) == manager
  end

  test "a Connection busier than the capacity timeout is retried, not closed" do
    broker = broker!()
    supervisor = amqp_supervisor(broker)
    orders = child(supervisor, {Queue, "orders"})
    consumer = client!(broker)
    link = attach!(consumer, "busy-consumer", :receiver, "orders")
    assert {:ok, 1} = operation(Client.request(consumer, 0, link, 1, 1_048_576), consumer)

    [{_, connection, _, _}] =
      supervisor |> child(:connections) |> DynamicSupervisor.which_children()

    monitor = Process.monitor(connection)
    raw = message("delayed")
    :sys.suspend(connection)

    try do
      # The queue change pumps the sender route while its Connection is busy.
      enqueue!(orders, "orders", raw)
      Process.sleep(300)
    after
      :sys.resume(connection)
    end

    assert_receive {:graviton_mq, ^consumer, {:delivery, reference, 0, ^link, ^raw, _}}, 2_000
    assert {:ok, _} = operation(Client.settle(consumer, reference, %Outcome.Accepted{}), consumer)
    refute_received {:DOWN, ^monitor, _, _, _}
    assert Process.alive?(connection)
    eventually!(fn -> Queue.status(orders).messages == 0 end)
  end

  test "a pending register and cleanup disconnect on a stalled queue do not stall other queues" do
    broker = broker!()
    supervisor = amqp_supervisor(broker)
    orders = child(supervisor, {Queue, "orders"})
    holder = client!(broker)
    held = attach!(holder, "orders-held", :receiver, "orders")
    assert %{consumers: 1} = Queue.status(orders)
    bystander = client!(broker)
    publisher = attach!(bystander, "other-publisher", :sender, "other")
    late = client!(broker)
    :sys.suspend(orders)

    try do
      # Register (path 4) and cleanup disconnect (path 12) wait for the queue.
      assert {:ok, attaching} =
               Client.attach(late, 0, "orders-late", :receiver, address: Value.string("orders"))

      assert {:ok, _} = Client.detach(holder, 0, held)

      within!(500, fn ->
        assert {:ok, %Outcome.Accepted{}} =
                 operation(
                   Client.send_message(bystander, 0, publisher, message("unaffected")),
                   bystander
                 )
      end)

      refute_received {:graviton_mq, ^late, {:operation, ^attaching, _}}
      # The register was never taken: at its deadline the Link is refused.
      assert {:error, _} = operation({:ok, attaching}, late)
    after
      :sys.resume(orders)
    end

    eventually!(fn -> match?(%{consumers: 0, inflight: 0}, Queue.status(orders)) end)
  end

  test "two stalled queues answer status within 1 s and fence independently (B2)" do
    broker = broker!(["orders", "other", "third"])
    supervisor = amqp_supervisor(broker)

    stalled =
      for address <- ["orders", "other"], do: {address, child(supervisor, {Queue, address})}

    held =
      for {address, queue} <- stalled do
        enqueue!(queue, address, message(address))
        client = client!(broker)
        link = attach!(client, "#{address}-consumer", :receiver, address)
        assert {:ok, 1} = operation(Client.request(client, 0, link, 1, 1_048_576), client)
        assert_receive {:graviton_mq, ^client, {:delivery, delivery, 0, ^link, _, _}}, 2_000
        {client, link, delivery}
      end

    bystander = client!(broker)
    third = attach!(bystander, "third-publisher", :sender, "third")
    Enum.each(stalled, fn {_, queue} -> :sys.suspend(queue) end)

    try do
      for {client, _link, delivery} <- held,
          do:
            assert(
              {:ok, _} = operation(Client.settle(client, delivery, %Outcome.Accepted{}), client)
            )

      assert {:ok,
              %{queues: %{"orders" => :unresponsive, "other" => :unresponsive, "third" => %{}}}} =
               within!(1_000, fn -> GravitonMQ.amqp10_status(broker) end)

      within!(500, fn ->
        assert {:ok, %Outcome.Accepted{}} =
                 operation(Client.send_message(bystander, 0, third, message("third")), bystander)
      end)

      for {client, link, _delivery} <- held do
        assert_receive {:graviton_mq, ^client, {:session, 0, {:detached, ^link, _}}}, 7_000
      end

      assert {:ok,
              %{queues: %{"orders" => :unavailable, "other" => :unavailable, "third" => %{}}} =
                status} = within!(1_000, fn -> GravitonMQ.amqp10_status(broker) end)

      assert status.queue_fences == 2
    after
      Enum.each(stalled, fn {_, queue} -> :sys.resume(queue) end)
    end

    for {_, queue} <- stalled do
      eventually!(fn -> match?(%{ready: 1, inflight: 0, consumers: 0}, Queue.status(queue)) end)
    end
  end

  test "an enqueue the queue never took is Released and leaves no copy (B5, owner Q5)" do
    broker = broker!()
    supervisor = amqp_supervisor(broker)
    orders = child(supervisor, {Queue, "orders"})
    publisher = client!(broker)
    sender = attach!(publisher, "orders-publisher", :sender, "orders")
    # Attach can complete before the queue status used to grant credit.
    # Suspend only once Flow arrived, so this exercises an abandoned enqueue
    # and does not accidentally time out the preceding status request.
    eventually!(fn ->
      endpoint = :sys.get_state(publisher).endpoint
      GravitonMQ.AMQP10.Endpoint.send_capacity(endpoint, 0, sender).messages > 0
    end)

    :sys.suspend(orders)

    try do
      assert {:ok, %Outcome.Released{}} =
               operation(
                 Client.send_message(publisher, 0, sender, message("not-executed")),
                 publisher
               )

      assert Client.status(publisher).phase == :active
      assert {:ok, %{queue_fences: 0}} = GravitonMQ.amqp10_status(broker)
    after
      :sys.resume(orders)
    end

    Process.sleep(200)
    assert %{messages: 0, ready: 0} = Queue.status(orders)
  end

  test "a timed-out status call stays an exit and its late handler does not fail the Manager" do
    broker = broker!()
    manager = broker |> amqp_supervisor() |> child(Broker)
    monitor = Process.monitor(manager)
    assert {:error, :unsupported_command} = GenServer.call(manager, :sync)
    tables = fn -> Enum.count(:ets.all(), &(:ets.info(&1, :owner) == manager)) end
    owned = tables.()
    :sys.suspend(manager)

    try do
      # The 5 s Manager call times out; that is an exit, never a result.
      observe_queries()
      assert {:timeout, _} = catch_exit(Broker.status(manager))
      assert_received {:query, %{queries: 0, started: 0, completed: 0} = sample}
      assert sample.duration == sample.manager_duration
      assert sample.collection_duration == 0
    after
      :sys.resume(manager)
    end

    # The Manager then serves the stale call and deletes the handed-over table.
    assert {:ok, %{queues: %{"orders" => %{}, "other" => %{}}}} = GravitonMQ.amqp10_status(broker)
    eventually!(fn -> tables.() == owned end)
    refute_received {:DOWN, ^monitor, :process, ^manager, _}
    assert broker |> amqp_supervisor() |> child(Broker) == manager
  end

  defp broker!(queues \\ ["orders", "other"]) do
    config = [
      container_id: "broker-#{System.unique_integer([:positive])}",
      auth: :anonymous,
      queues: queues,
      endpoint_options: [max_frame_size: 512],
      listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
    ]

    start_supervised!({GravitonMQ, name: nil, runtime_supervisor_name: nil, amqp10: config},
      id: make_ref()
    )
  end

  defp client!(broker) do
    assert {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)

    client =
      start_supervised!(
        {Client,
         host: {127, 0, 0, 1},
         port: port,
         container_id: "client-#{System.unique_integer([:positive])}",
         max_frame_size: 512},
        id: make_ref()
      )

    assert_receive {:graviton_mq, ^client, {:connected, _}}, 2_000
    assert {:ok, 0} = operation(Client.open_session(client, 0), client)
    client
  end

  defp attach!(client, name, role, address) do
    assert {:ok, identity} =
             operation(
               Client.attach(client, 0, name, role, address: Value.string(address)),
               client
             )

    identity
  end

  defp enqueue!(queue, address, raw) do
    assert {:ok, :accepted_in_memory} =
             Queue.enqueue(
               queue,
               raw,
               %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0},
               %GravitonMQ.Core.Message.Index{routing: %{"address" => address}},
               false
             )
  end

  defp message(body) do
    {:ok, raw} = MessageCodec.encode_sections([{:data, Value.binary(body)}])
    raw
  end

  defp operation({:ok, reference}, client) do
    assert_receive {:graviton_mq, ^client, {:operation, ^reference, result}}, 8_000
    result
  end

  defp amqp_supervisor(broker),
    do:
      broker
      |> child(GravitonMQ.Runtime.Supervisor)
      |> child(GravitonMQ.Runtime.AMQP10.Supervisor)

  defp child(supervisor, identity) do
    {_, pid, _, _} = List.keyfind(Supervisor.which_children(supervisor), identity, 0)
    assert is_pid(pid)
    pid
  end

  defp within!(milliseconds, callback) do
    started = System.monotonic_time(:millisecond)
    result = callback.()
    elapsed = System.monotonic_time(:millisecond) - started
    assert elapsed < milliseconds, "took #{elapsed} ms, limit #{milliseconds} ms"
    result
  end

  defp eventually!(predicate, timeout \\ 2_000),
    do: until!(predicate, System.monotonic_time(:millisecond) + timeout)

  defp until!(predicate, deadline) do
    unless predicate.() do
      assert System.monotonic_time(:millisecond) < deadline
      Process.sleep(10)
      until!(predicate, deadline)
    end
  end
end
