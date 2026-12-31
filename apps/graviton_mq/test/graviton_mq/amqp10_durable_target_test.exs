defmodule GravitonMQ.AMQP10.DurableTargetTest do
  use ExUnit.Case, async: false
  @moduletag :tmp_dir
  @moduletag timeout: 60_000
  @single_slot [session_options: [max_incoming_bytes: 1_048_576]]

  alias GravitonMQ.AMQP10Client, as: Client
  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message
  alias GravitonMQ.Runtime.AMQP10.{Broker, Queue}

  def record_deadline(_event, measurements, %{operation: stage}, {manager, test})
      when self() == manager and
             stage in [:queue_deadline, :publication_recalled, :publication_abandoned],
      do: send(test, {stage, measurements})

  def record_deadline(_, _, _, _), do: :ok

  test "an unexecuted durable publication is Released at its deadline without a receipt", %{
    tmp_dir: dir
  } do
    {broker, port} = start_broker(dir, 2)
    sender = client(dir, port)
    assert {:ok, 1} = op(sender, Client.open_session(sender, 1))
    link = sender_link(sender, "stalled")
    wait_for(fn -> capacity(sender, link) == 1 end)

    supervisor =
      broker
      |> child(GravitonMQ.Runtime.Supervisor)
      |> child(GravitonMQ.Runtime.AMQP10.Supervisor)

    queue = child(supervisor, {Queue, "orders"})
    manager = child(supervisor, Broker)
    observe_deadlines(manager)
    assert {:ok, raw} = Message.encode_sections([{:data, Value.binary("recalled")}])
    :sys.suspend(queue)

    try do
      assert {:ok, ref} =
               Client.send_message(sender, 1, link, raw, delivery_tag: Value.binary(<<1>>))

      assert_receive {:graviton_mq, ^sender, {:operation, ^ref, {:ok, %Outcome.Released{}}}},
                     7_000

      assert_receive {:queue_deadline, %{count: 1}}
      assert_receive {:publication_recalled, %{count: 1, duration: duration}}
      assert System.convert_time_unit(duration, :native, :millisecond) >= 4_999
      refute_received {:publication_abandoned, _}
    after
      :sys.resume(queue)
    end

    await_publications(broker, "orders", 0, 1)
    assert {:ok, %{queue_fences: 0}} = GravitonMQ.amqp10_status(broker)
    publish_one(sender, link, raw, 2)
    await_publications(broker, "orders", 1, 1)
  end

  defp observe_deadlines(manager) do
    id = make_ref()
    event = [:graviton_mq, :amqp10, :stage]
    :ok = :telemetry.attach(id, event, &__MODULE__.record_deadline/4, {manager, self()})
    on_exit(fn -> :telemetry.detach(id) end)
  end

  defp child(supervisor, id) do
    {^id, pid, _, _} = List.keyfind(Supervisor.which_children(supervisor), id, 0)
    pid
  end

  test "a late durable registration reserves its name on other queues until cleanup commits",
       %{tmp_dir: dir} do
    {broker, _manager, second, armed, wal} = paused_registration(dir)

    try do
      assert_name_locked(second)
      :atomics.put(armed, 1, 1)
    after
      send(wal, :continue)
    end

    # The late registration succeeded with no route. Its disconnect must
    # commit before another queue can durably claim the same identity.
    assert_receive {:sync, ^wal}, 5_000

    try do
      assert_name_locked(second)
    after
      send(wal, :continue)
    end

    wait_for(fn ->
      match?(
        {:ok, %{queue_requests: 0, queue_fences: 0, queues: %{"orders" => %{publishers: 0}}}},
        GravitonMQ.amqp10_status(broker)
      )
    end)

    link = sender_link(second, "shared", 1, "items")
    wait_for(fn -> capacity(second, link) == 1 end)
    kill(second)

    wait_for(fn ->
      match?(
        {:ok, %{connections: 0, suspended_links: 1, queue_requests: 0}},
        GravitonMQ.amqp10_status(broker)
      )
    end)

    stop_supervised!(:target_broker)
    {broker, _} = start_broker(dir, 2, queues: ["orders", "items"])

    assert {:ok,
            %{
              suspended_links: 1,
              queues: %{"orders" => %{publishers: 0}, "items" => %{publishers: 1}}
            }} =
             GravitonMQ.amqp10_status(broker)
  end

  test "a fenced registration protects only its own identity until the inventory is rebound",
       %{tmp_dir: dir} do
    {broker, manager, sender, _, wal} = paused_registration(dir)

    try do
      assert_receive {:queue_deadline, %{count: 1}}, 7_000
      assert %{queue_fences: 1, queues: %{"orders" => :unavailable}} = manager_status(manager)
      assert_name_locked(sender)
      other = sender_link(sender, "unrelated", 1, "items")
      wait_for(fn -> capacity(sender, other) == 1 end)
      # The pending lease and this working Link now occupy both slots.
      assert_refused(sender, "third", "amqp:resource-limit-exceeded")
      assert %{queues: %{"orders" => :unavailable}} = manager_status(manager)
    after
      send(wal, :continue)
    end

    wait_for(fn ->
      match?(
        {:ok,
         %{
           suspended_links: 1,
           queue_fences: 1,
           queues: %{"orders" => %{publishers: 1}, "items" => %{publishers: 1}}
         }},
        GravitonMQ.amqp10_status(broker)
      )
    end)

    # The archived lease is present again. A normal Attach still cannot
    # steal its name without reconciling the original terminus.
    assert_name_locked(sender)
  end

  test "a fence releases both the timed-out and abandoned registrations taken back before execution",
       %{tmp_dir: dir} do
    {broker, port} = start_broker(dir, 2, queues: ["orders", "items"])
    first = client(dir, port)
    assert {:ok, 1} = op(first, Client.open_session(first, 1))

    supervisor =
      broker
      |> child(GravitonMQ.Runtime.Supervisor)
      |> child(GravitonMQ.Runtime.AMQP10.Supervisor)

    manager = child(supervisor, Broker)
    queue = child(supervisor, {Queue, "orders"})
    observe_deadlines(manager)
    :ok = :sys.suspend(queue)

    try do
      # Neither request can leave its exchange. The first deadline fences
      # orders and atomically recalls the second request as well.
      for {name, count} <- [{"head", 1}, {"tail", 2}] do
        assert {:ok, _} = attach_sender(first, name, 1, "orders")
        wait_for(fn -> manager_status(manager).queue_requests == count end)
      end

      kill(first)
      wait_for(fn -> match?(%{connections: 0, links: 0}, manager_status(manager)) end)
      assert_receive {:queue_deadline, %{count: 1}}, 7_000
      assert %{queue_fences: 1, queues: %{"orders" => :unavailable}} = manager_status(manager)

      other_dir = Path.join(dir, "other")
      File.mkdir!(other_dir)
      second = client(other_dir, port)
      assert {:ok, 1} = op(second, Client.open_session(second, 1))

      for name <- ["head", "tail"] do
        link = sender_link(second, name, 1, "items")
        wait_for(fn -> capacity(second, link) == 1 end)
      end

      assert %{queues: %{"orders" => :unavailable}} = manager_status(manager)
    after
      :ok = :sys.resume(queue)
    end

    await_publications(broker, "orders", 0, 0)
    await_publications(broker, "items", 0, 2)
  end

  test "a restarted Manager waits for missing lease inventories before admitting fresh identities",
       %{tmp_dir: dir} do
    {broker, port} = start_broker(dir, 2, queues: ["orders", "items"])
    first = client(dir, port)
    assert {:ok, 1} = op(first, Client.open_session(first, 1))
    link = sender_link(first, "shared")
    wait_for(fn -> capacity(first, link) == 1 end)
    kill(first)
    await_queue(broker, 0, 0)

    supervisor =
      broker
      |> child(GravitonMQ.Runtime.Supervisor)
      |> child(GravitonMQ.Runtime.AMQP10.Supervisor)

    manager = child(supervisor, Broker)
    queue = child(supervisor, {Queue, "orders"})
    :ok = :sys.suspend(queue)

    second =
      try do
        kill(manager)

        wait_for(fn ->
          case List.keyfind(Supervisor.which_children(supervisor), Broker, 0) do
            {Broker, pid, _, _} when is_pid(pid) -> pid != manager
            _ -> false
          end
        end)

        # The Manager survives a timeout on its initial watch. Wait for
        # wiring to finish without querying the stalled queue itself.
        replacement = child(supervisor, Broker)
        assert %{queues: %{"orders" => :unavailable}} = manager_status(replacement, 10_000)
        assert {:ok, %{listeners: [%{port: next_port}]}} = GravitonMQ.amqp10_status(broker)

        other_dir = Path.join(dir, "other")
        File.mkdir!(other_dir)
        second = client(other_dir, next_port)
        assert {:ok, 1} = op(second, Client.open_session(second, 1))
        assert_refused(second, "shared", "amqp:internal-error")
        second
      after
        :ok = :sys.resume(queue)
      end

    await_publications(broker, "orders", 0, 1)
    assert_name_locked(second)
    link = sender_link(second, "unrelated", 1, "items")
    wait_for(fn -> capacity(second, link) == 1 end)
  end

  defp paused_registration(dir) do
    # Allow time for the real 5 s deadline and the independent Link
    # exchange before the fault injector gives up on the test process.
    {armed, pause} = pause_wal(15_000)
    queues = ["orders", "items"]
    {broker, port} = start_broker(dir, 2, fault: pause, queues: queues)
    first = client(dir, port)
    other_dir = Path.join(dir, "other")
    File.mkdir!(other_dir)
    second = client(other_dir, port)

    for sender <- [first, second],
        do: assert({:ok, 1} = op(sender, Client.open_session(sender, 1)))

    manager =
      broker
      |> child(GravitonMQ.Runtime.Supervisor)
      |> child(GravitonMQ.Runtime.AMQP10.Supervisor)
      |> child(Broker)

    observe_deadlines(manager)
    :atomics.put(armed, 1, 1)
    assert {:ok, ref} = attach_sender(first, "shared", 1, "orders")
    assert_receive {:sync, wal}, 5_000

    try do
      refute_received {:graviton_mq, ^first, {:operation, ^ref, _}}
      kill(first)

      wait_for(fn ->
        match?(%{connections: 1, links: 0, queue_fences: 0}, manager_status(manager))
      end)

      {broker, manager, second, armed, wal}
    rescue
      error ->
        send(wal, :continue)
        reraise error, __STACKTRACE__
    end
  end

  # Read the Manager part of status only while the queue is deliberately paused.
  defp manager_status(manager, timeout \\ 5_000) do
    exchange = :ets.new(:status, [:public])
    token = make_ref()

    try do
      :ok = GenServer.call(manager, {:status, exchange, token}, timeout)
      :ets.lookup_element(exchange, token, 2)
    after
      :ets.delete(exchange)
    end
  end

  defp assert_name_locked(sender), do: assert_refused(sender, "shared", "amqp:resource-locked")

  defp assert_refused(sender, name, condition) do
    assert {:error, :unsupported_link} = op(sender, attach_sender(sender, name, 1, "items"))

    assert_receive {:graviton_mq, ^sender,
                    {:session, 1,
                     {:detached, {%Value{value: ^name}, :sender}, {:peer_detach, error}}}},
                   2_000

    assert error.condition == Value.symbol(condition)
  end

  test "a client killed during enqueue recovers its outcome explicitly on a new broker", %{
    tmp_dir: dir
  } do
    lost_outcome(dir, :client_death)
  end

  test "a broker Disposition write failure preserves the receipt for a restarted sender", %{
    tmp_dir: dir
  } do
    lost_outcome(dir, :write_failure)
  end

  test "durable Target credit defaults to one and bounds invalid windows" do
    options = [auth: :anonymous, container_id: "test", queues: ["orders"]]
    config = GravitonMQ.Runtime.AMQP10.Config
    assert {:ok, %{max_pending_publications_per_link: 1}} = config.build(options)

    for size <- [0, 17, 1.0, nil] do
      assert {:error, :invalid_options} =
               config.build(Keyword.put(options, :max_pending_publications_per_link, size))
    end
  end

  test "a saturated Session leaves its other Target attached until reservations free", %{
    tmp_dir: dir
  } do
    {_broker, port} = start_broker(dir, 32, window: 16, endpoint_options: @single_slot)
    sender = client(dir, port)
    assert {:ok, 1} = op(sender, Client.open_session(sender, 1))
    first = sender_link(sender, "first")
    wait_for(fn -> capacity(sender, first) == 1 end)
    second = sender_link(sender, "second")
    assert {:ok, raw} = Message.encode_sections([{:data, Value.binary("after detach")}])

    assert {:ok, ref} =
             Client.send_message(sender, 1, second, raw, delivery_tag: Value.binary("x"))

    refute_receive {:graviton_mq, ^sender, {:operation, ^ref, _}}, 150
    assert {:ok, _} = op(sender, Client.detach(sender, 1, first))
    assert {:ok, %Outcome.Accepted{}} = op(sender, {:ok, ref})
  end

  test "two durable Targets take turns on a single Session reservation without detaching", %{
    tmp_dir: dir
  } do
    assert_turns(dir, "orders", 1, @single_slot)
  end

  test "one Session rotates a single reservation between different queues", %{tmp_dir: dir} do
    assert_turns(dir, "items", 1, @single_slot)
  end

  test "independent Sessions share a single Connection operation across queues", %{tmp_dir: dir} do
    assert_turns(dir, "items", 2, max_pending_operations: 1)
  end

  test "a full queue cannot hold a Session reservation needed by another queue", %{tmp_dir: dir} do
    {broker, sender, orders, items, raw} = full_orders(dir)
    for tag <- 1..2, do: publish_one(sender, items, raw, tag)
    await_publications(broker, "items", 2, 1)
    assert capacity(sender, orders) == 0
    assert capacity(sender, items) == 0

    consume_order(broker, sender, raw)
    wait_for(fn -> capacity(sender, orders) == 1 end)
    assert capacity(sender, items) == 0
  end

  test "a queue that regains room during a sibling grant keeps the older ticket", %{tmp_dir: dir} do
    {broker, sender, orders, items, raw} = full_orders(dir)
    consume_order(broker, sender, raw)
    # The existing grant cannot be revoked. Both queues will still have
    # room after it is consumed, so the older waiter must win the next slot.
    assert capacity(sender, orders) == 0
    assert capacity(sender, items) == 1
    publish_one(sender, items, raw, 1)
    wait_for(fn -> capacity(sender, orders) == 1 end)
    assert capacity(sender, items) == 0
    await_publications(broker, "items", 1, 1)
  end

  test "a slow final settlement holds only its own slot and a fragmented send is timed once", %{
    tmp_dir: dir
  } do
    {armed, pause} = pause_wal()

    {broker, port} =
      start_broker(dir, 12,
        fault: pause,
        window: 1,
        endpoint_options: [max_frame_size: 512, session_options: [max_incoming_bytes: 2_097_152]]
      )

    slow = client(dir, port)
    fast = client(dir, port, "other-sender")
    for sender <- [slow, fast], do: assert({:ok, 1} = op(sender, Client.open_session(sender, 1)))
    left = sender_link(slow, "left")
    right = sender_link(fast, "right")
    wait_for(fn -> capacity(slow, left) == 1 and capacity(fast, right) == 1 end)
    id = make_ref()

    :ok =
      :telemetry.attach(
        id,
        [:graviton_mq, :amqp10, :client_transfer],
        &__MODULE__.record_transfer/4,
        self()
      )

    on_exit(fn -> :telemetry.detach(id) end)
    assert {:ok, raw} = Message.encode_sections([{:data, Value.binary(:binary.copy("a", 2048))}])
    :atomics.put(armed, 1, 1)
    start = System.monotonic_time()
    {:ok, ref} = Client.send_message(slow, 1, left, raw, delivery_tag: Value.binary("held"))
    assert_receive {:sync, wal}, 5_000
    wait_for(fn -> capacity(slow, left) == 0 end)
    :ok = :sys.suspend(slow)
    send(wal, :continue)

    try do
      for tag <- 1..4, do: publish_one(fast, right, raw, tag)

      wait_for(fn ->
        match?(
          {:ok,
           %{
             publication_slots: 2,
             queues: %{"orders" => %{ready: 5, pending_publications: 1, accepted_publications: 1}}
           }},
          GravitonMQ.amqp10_status(broker)
        )
      end)
    after
      :ok = :sys.resume(slow)
    end

    assert {:ok, %Outcome.Accepted{}} = op(slow, {:ok, ref})
    await_publications(broker, "orders", 5, 2)

    for sender <- [slow, fast, fast, fast, fast] do
      assert_receive {:transfer, ^sender, %{monotonic_time: at, count: 1} = measures, metadata}
      assert metadata == %{} and map_size(measures) == 2
      assert at >= start
    end

    refute_received {:transfer, _, _, _}
  end

  def record_transfer(_, measures, meta, pid), do: send(pid, {:transfer, self(), measures, meta})

  test "a restarted client recovers sixteen receipts with a one-slot broker and a full queue",
       %{tmp_dir: dir} do
    {armed, pause} = pause_wal()
    {broker, port} = start_broker(dir, 16, fault: pause, window: 16)
    first = client(dir, port)
    assert {:ok, 1} = op(first, Client.open_session(first, 1))
    link = sender_link(first, "publish")
    wait_for(fn -> capacity(first, link) == 16 end)
    :atomics.put(armed, 1, 1)

    messages =
      for index <- 1..16 do
        tag = Value.binary(<<index>>)
        {:ok, raw} = Message.encode_sections([{:data, Value.binary(<<"order", index>>)}])
        assert {:ok, _} = Client.send_message(first, 1, link, raw, delivery_tag: tag)
        {tag, raw}
      end

    assert_receive {:sync, wal}, 5_000
    wait_for(fn -> capacity(first, link) == 0 end)
    :ok = :sys.suspend(first)
    send(wal, :continue)

    wait_for(fn ->
      match?(
        {:ok, %{queues: %{"orders" => %{accepted_publications: 16, ready: 16}}}},
        GravitonMQ.amqp10_status(broker)
      )
    end)

    kill(first)
    await_queue(broker, 16, 16)
    stop_supervised!(:target_broker)
    {broker, ^port} = start_broker(dir, 16, port: port)
    second = client(dir, port)

    assert_receive {:graviton_mq, ^second,
                    {:sender_recovery, 1, ^link, %{resumable: tags, unknown: []}}},
                   5_000

    assert Enum.sort(tags) == Enum.sort(Enum.map(messages, &elem(&1, 0)))
    assert_receive {:graviton_mq, ^second, {:restore_complete, %{failed: 0}}}, 5_000

    for {tag, raw} <- Enum.reverse(messages) do
      assert {:ok, %Outcome.Accepted{}} =
               op(second, Client.resume_message(second, 1, link, tag, raw))
    end

    kill(second)
    await_queue(broker, 16, 0)
  end

  defp full_orders(dir) do
    {broker, port} =
      start_broker(dir, 2,
        window: 16,
        endpoint_options: @single_slot,
        queues: ["orders", "items"],
        max_pump_actions: 1
      )

    sender = client(dir, port)
    assert {:ok, 1} = op(sender, Client.open_session(sender, 1))
    assert {:ok, raw} = Message.encode_sections([{:data, Value.binary("full queue")}])

    orders = sender_link(sender, "orders")
    for tag <- 1..2, do: publish_one(sender, orders, raw, tag)
    await_publications(broker, "orders", 2, 1)
    items = sender_link(sender, "items", 1, "items")
    wait_for(fn -> capacity(sender, items) == 1 end)
    {broker, sender, orders, items, raw}
  end

  defp publish_one(sender, link, raw, tag) do
    wait_for(fn -> capacity(sender, link) == 1 end)
    opts = [delivery_tag: Value.binary(<<tag>>)]

    assert {:ok, %Outcome.Accepted{}} =
             op(sender, Client.send_message(sender, 1, link, raw, opts))
  end

  defp consume_order(broker, sender, raw) do
    assert {:ok, reader} =
             op(
               sender,
               Client.attach(sender, 1, "reader", :receiver, address: Value.string("orders"))
             )

    assert {:ok, 1} = op(sender, Client.request(sender, 1, reader, 1, 1_048_576))
    assert_receive {:graviton_mq, ^sender, {:delivery, ref, 1, ^reader, ^raw, _}}, 5_000
    assert {:ok, _} = op(sender, Client.settle(sender, ref, %Outcome.Accepted{}))
    await_publications(broker, "orders", 1, 1)
  end

  defp assert_turns(dir, other_queue, other_sid, endpoint_options) do
    queues = ["orders", other_queue]

    {broker, port} =
      start_broker(dir, 32,
        window: 16,
        endpoint_options: endpoint_options,
        queues: Enum.uniq(queues),
        max_pump_actions: 1
      )

    sender = client(dir, port)

    for sid <- 1..other_sid do
      assert {:ok, ^sid} = op(sender, Client.open_session(sender, sid))
    end

    first = sender_link(sender, "first")
    wait_for(fn -> capacity(sender, first) == 1 end)
    second = sender_link(sender, "second", other_sid, other_queue)

    wait_for(fn ->
      match?(
        {:ok, %{waiting_publishers: 1, publication_slots: 1}},
        GravitonMQ.amqp10_status(broker)
      )
    end)

    assert {:ok, raw} = Message.encode_sections([{:data, Value.binary("shared budget")}])

    for round <- 1..3 do
      # Queue a send on the blocked Link before consuming the sole grant.
      # Replenishing the same Link immediately would strand the waiting send.
      assert capacity(sender, second, other_sid) == 0

      assert {:ok, waiting} =
               Client.send_message(sender, other_sid, second, raw,
                 delivery_tag: Value.binary(<<2, round>>)
               )

      assert {:ok, active} =
               Client.send_message(sender, 1, first, raw,
                 delivery_tag: Value.binary(<<1, round>>)
               )

      assert {:ok, %Outcome.Accepted{}} = op(sender, {:ok, active})
      assert {:ok, %Outcome.Accepted{}} = op(sender, {:ok, waiting})
      wait_for(fn -> capacity(sender, first) == 1 end)
    end

    for {queue, links} <- Enum.frequencies(queues),
        do: await_publications(broker, queue, links * 3, links)
  end

  defp await_publications(broker, queue, messages, links) do
    wait_for(fn ->
      match?(
        {:ok,
         %{
           queues: %{
             ^queue => %{
               ready: ^messages,
               messages: ^messages,
               pending_publications: 0,
               publishers: ^links
             }
           }
         }},
        GravitonMQ.amqp10_status(broker)
      )
    end)
  end

  defp capacity(sender, link, sid \\ 1) do
    endpoint = :sys.get_state(sender).endpoint
    endpoint.connection.sessions_by_identity[sid].links_by_identity[link].credit
  end

  defp wait_for(check, tries \\ 500)
  defp wait_for(_check, 0), do: flunk("timed out waiting for publication state")

  defp wait_for(check, tries) do
    unless check.() do
      Process.sleep(10)
      wait_for(check, tries - 1)
    end
  end

  defp sender_link(client, name, sid \\ 1, queue \\ "orders") do
    assert {:ok, link} = op(client, attach_sender(client, name, sid, queue))
    link
  end

  defp attach_sender(client, name, sid, queue) do
    Client.attach(client, sid, name, :sender,
      address: Value.string(queue),
      resume_timeout: 120,
      durable_terminus: true
    )
  end

  defp pause_wal(timeout \\ 8_000) do
    armed = :atomics.new(1, [])
    parent = self()

    pause = fn
      :wal_sync, _ ->
        if :atomics.exchange(armed, 1, 0) == 1 do
          send(parent, {:sync, self()})

          receive do
            :continue -> :ok
          after
            timeout -> {:error, :eio}
          end
        else
          :ok
        end

      _, _ ->
        :ok
    end

    {armed, pause}
  end

  defp lost_outcome(dir, failure) do
    {armed, pause} = pause_wal()
    {broker, port} = start_broker(dir, 2, fault: pause)
    first = client(dir, port)
    assert {:ok, 1} = op(first, Client.open_session(first, 1))
    link = sender_link(first, "send-orders")

    tag = Value.binary("first")
    {:ok, raw} = Message.encode_sections([{:data, Value.binary("private publication")}])
    :atomics.put(armed, 1, 1)
    assert {:ok, ref} = Client.send_message(first, 1, link, raw, delivery_tag: tag)
    assert_receive {:sync, wal}, 5_000
    refute_received {:graviton_mq, ^first, {:operation, ^ref, _}}

    case failure do
      :client_death ->
        kill(first)
        send(wal, :continue)
        await_queue(broker, 1, 1)

      :write_failure ->
        # Hold the peer open while the broker writes a Disposition to a
        # socket with its send side closed. The Session error precedes DOWN.
        :ok = :sys.suspend(first)
        {:ok, local} = :inet.sockname(:sys.get_state(first).socket)

        [server] =
          for socket <- Port.list(),
              Port.info(socket, :name) == {:name, ~c"tcp_inet"},
              :inet.sockname(socket) == {:ok, {{127, 0, 0, 1}, port}},
              :inet.peername(socket) == {:ok, local},
              do: socket

        :ok = :gen_tcp.shutdown(server, :write)
        send(wal, :continue)
        await_queue(broker, 1, 1)
        kill(first)
    end

    refute File.read!(Path.join([dir, "durable-sender", "checkpoint"])) =~ "private publication"
    stop_supervised!(:target_broker)

    {broker, ^port} = start_broker(dir, 2, port: port)
    second = client(dir, port)

    assert_receive {:graviton_mq, ^second,
                    {:sender_recovery, 1, ^link, %{resumable: [^tag], unknown: []}}},
                   5_000

    assert_receive {:graviton_mq, ^second, {:restore_complete, %{failed: 0}}}, 5_000

    assert {:error, :resume_not_admitted} =
             Client.resume_message(second, 1, link, tag, raw <> "changed")

    assert {:ok, %Outcome.Accepted{}} =
             op(second, Client.resume_message(second, 1, link, tag, raw))

    assert {:ok, %Outcome.Accepted{}} =
             op(
               second,
               Client.send_message(second, 1, link, raw, delivery_tag: Value.binary("second"))
             )

    kill(second)
    await_queue(broker, 2, 0)
  end

  defp client(dir, port, container \\ "durable-sender") do
    options = [
      host: {127, 0, 0, 1},
      port: port,
      container_id: container,
      persistence: [directory: Path.join(dir, container)],
      reconnect: [max_attempts: 2, delay: 100]
    ]

    pid = start_supervised!({Client, options}, restart: :temporary, id: make_ref())
    assert_receive {:graviton_mq, ^pid, {:connected, "stable-broker"}}, 5_000
    pid
  end

  defp op(client, {:ok, ref}) do
    assert_receive {:graviton_mq, ^client, {:operation, ^ref, result}}, 5_000
    result
  end

  defp kill(pid) do
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, :killed}, 5_000
  end

  @tag :proton_interop
  test "prefix, lost acceptance and final settlement each survive a new broker and Proton sender",
       %{tmp_dir: dir} do
    for {phase, messages, pending} <- [
          {"start", 0, 1},
          {"publish", 1, 1},
          {"repeat", 1, 1},
          {"confirm", 1, 0},
          {"cleared", 1, 0}
        ] do
      {broker, port} = start_broker(dir, 1)

      {output, status} =
        System.cmd(
          System.fetch_env!("GRAVITON_PROTON_PYTHON"),
          [
            Path.expand("../support/amqp10_durable_target_peer.py", __DIR__),
            Integer.to_string(port),
            phase
          ],
          stderr_to_stdout: true
        )

      assert status == 0, "#{phase} #{output}"
      await_queue(broker, messages, pending)
      stop_supervised!(:target_broker)
    end
  end

  defp start_broker(dir, limit, options \\ []) do
    default_endpoint = [session_options: [max_incoming_bytes: 16_777_216]]

    broker =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         amqp10: [
           container_id: "stable-broker",
           auth: :anonymous,
           max_recoverable_links: 2,
           max_pending_publications_per_link: Keyword.get(options, :window, 1),
           max_pump_actions: Keyword.get(options, :max_pump_actions, 16),
           endpoint_options: Keyword.get(options, :endpoint_options, default_endpoint),
           queues: Keyword.get(options, :queues, ["orders"]),
           queue_options: [max_messages: limit],
           persistence: [
             directory: Path.join(dir, "broker"),
             stream_id: "restart",
             fault_injector: options[:fault]
           ],
           listeners: [
             [transport: :tcp, ip: {127, 0, 0, 1}, port: Keyword.get(options, :port, 0)]
           ]
         ]},
        id: :target_broker
      )

    assert {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)
    {broker, port}
  end

  defp await_queue(broker, messages, pending, retries \\ 250) do
    case GravitonMQ.amqp10_status(broker) do
      {:ok,
       %{
         connections: 0,
         suspended_links: 1,
         queues: %{
           "orders" => %{
             ready: ^messages,
             messages: ^messages,
             pending_publications: ^pending,
             consumers: 0,
             publishers: 1
           }
         }
       }} ->
        :ok

      _ when retries > 0 ->
        Process.sleep(20)
        await_queue(broker, messages, pending, retries - 1)

      other ->
        flunk(inspect(other))
    end
  end
end
