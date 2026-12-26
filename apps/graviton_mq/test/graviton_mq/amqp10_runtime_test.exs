defmodule GravitonMQ.AMQP10.RuntimeTest do
  use ExUnit.Case, async: true
  import ExUnit.CaptureLog

  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message, as: MessageCodec
  alias GravitonMQ.AMQP10.Codec.Value, as: ValueCodec
  alias GravitonMQ.AMQP10Client, as: Client
  alias GravitonMQ.Runtime.AMQP10.{Broker, Listener, Queue}

  @moduletag timeout: 10_000

  test "the historical empty instance keeps AMQP disabled until explicitly configured" do
    instance = start_supervised!({GravitonMQ, name: nil, runtime_supervisor_name: nil})
    assert {:error, :amqp10_not_enabled} = GravitonMQ.amqp10_status(instance)
  end

  test "non-closing detach and reattach reauthorize both link roles and reset credit" do
    parent = self()

    authorize = fn _, action, address ->
      send(parent, {:authorize_link, action, address})
      :allow
    end

    broker = broker!(authorize: authorize)
    publisher = client!(broker)
    receiver = client!(broker)
    sender = attach!(publisher, "publisher", :sender)
    reader = attach!(receiver, "reader", :receiver)
    assert_receive {:authorize_link, :send, "orders"}
    assert_receive {:authorize_link, :receive, "orders"}

    for n <- 1..2 do
      raw = message("round-#{n}")

      assert {:ok, %Outcome.Accepted{}} =
               operation(Client.send_message(publisher, 0, sender, raw), publisher)

      refute_receive {:graviton_mq, ^receiver, {:delivery, _, _, _, _, _}}, 30
      assert {:ok, 1} = operation(Client.request(receiver, 0, reader, 1, 1_048_576), receiver)
      assert_receive {:graviton_mq, ^receiver, {:delivery, ref, 0, ^reader, ^raw, _}}, 2_000
      assert {:error, :suspend_not_admitted} = Client.suspend(receiver, 0, reader)
      assert {:ok, _} = operation(Client.settle(receiver, ref, %Outcome.Accepted{}), receiver)
      eventually!(fn -> queue_status(broker).messages == 0 end)
      assert {:ok, ^reader} = operation(Client.suspend(receiver, 0, reader), receiver)
      assert {:ok, ^sender} = operation(Client.suspend(publisher, 0, sender), publisher)
      eventually!(fn -> queue_status(broker).consumers == 0 end)

      assert {:error, :attach_not_admitted} =
               Client.attach(receiver, 0, "reader", :receiver, address: Value.string("changed"))

      if n == 1 do
        assert {:error, :recovery_not_admitted} =
                 Client.recover_link(receiver, 0, "reader", :sender)

        assert {:ok, ^sender} =
                 operation(Client.recover_link(publisher, 0, "publisher", :sender), publisher)

        assert {:ok, ^reader} =
                 operation(Client.recover_link(receiver, 0, "reader", :receiver), receiver)

        assert %{intent: %{links: 1}} = Client.status(receiver)
        assert %{intent: %{links: 1}} = Client.status(publisher)
      else
        assert ^sender = attach!(publisher, "publisher", :sender)
        assert ^reader = attach!(receiver, "reader", :receiver)
      end

      assert_receive {:authorize_link, :send, "orders"}
      assert_receive {:authorize_link, :receive, "orders"}
    end

    assert {:ok, ^reader} = operation(Client.detach(receiver, 0, reader), receiver)
    assert {:ok, ^sender} = operation(Client.detach(publisher, 0, sender), publisher)
  end

  test "a suspended receiver cannot recover after access is revoked" do
    access = :atomics.new(1, [])

    broker =
      broker!(
        authorize: fn _, :receive, "orders" ->
          if :atomics.add_get(access, 1, 1) == 1, do: :allow, else: :deny
        end
      )

    receiver = client!(broker)
    reader = attach!(receiver, "reader", :receiver)
    assert {:ok, ^reader} = operation(Client.suspend(receiver, 0, reader), receiver)

    assert {:error, :unsupported_link} =
             operation(Client.recover_link(receiver, 0, "reader", :receiver), receiver)

    assert :atomics.get(access, 1) == 2
    assert %{intent: %{links: 0}} = Client.status(receiver)
    eventually!(fn -> queue_status(broker).consumers == 0 end)
  end

  test "receiver Session replacement moves multiple claims without replacing the Connection" do
    broker = broker!(max_recoverable_links: 2)
    {client, conn, identity} = recovering_receiver(broker, 10)
    assert {:ok, 7} = operation(Client.open_session(client, 7), client)

    assert {:ok, other} =
             operation(
               Client.attach(client, 0, "second", :receiver,
                 address: Value.string("orders"),
                 resume_timeout: 10
               ),
               client
             )

    assert {:error, :duplicate_session_identity} = Client.replace_session(client, 0, 7)
    assert {:error, :invalid_session_identity} = Client.replace_session(client, 0, -1)
    assert {:error, :replacement_not_admitted} = Client.replace_session(client, 7, 1)
    assert {:error, :replacement_not_admitted} = Client.replace_session(client, 99, 1)
    sender = attach!(client, "mixed", :sender)
    assert {:error, :replacement_not_admitted} = Client.replace_session(client, 0, 1)
    assert {:ok, ^sender} = operation(Client.detach(client, 0, sender), client)

    deliveries =
      for n <- 1..3 do
        raw = message(:binary.copy("body-#{n}", 300))
        {old, tag} = send_and_receive(broker, client, identity, raw)
        {raw, tag, old}
      end

    assert {:ok, 0} = operation(Client.replace_session(client, 0, 9), client)
    assert_receive {:graviton_mq, ^client, {:restored, {:session, 9}, {:ok, 9}}}, 2_000

    for link <- [identity, other] do
      assert_receive {:graviton_mq, ^client, {:restored, {:link, 9, ^link}, {:ok, ^link}}}, 2_000
    end

    assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 3, failed: 0}}}, 2_000
    assert %{owner: :active, sessions: 2, generation: 0} = Client.status(client)
    assert Process.alive?(conn)
    assert %{messages: 3, inflight: 3, ready: 0} = queue_status(broker)
    refute_receive {:graviton_mq, ^client, {:delivery, _, _, _, _, _}}, 30
    assert {:ok, 0} = operation(Client.open_session(client, 0), client)
    assert {:ok, 3} = operation(Client.request(client, 9, identity, 3, 196_608), client)

    for {raw, tag, old} <- deliveries do
      assert_receive {:graviton_mq, ^client,
                      {:delivery, fresh, 9, ^identity, ^raw, %{delivery_tag: ^tag, resumed: true}}},
                     2_000

      assert {:error, :stale_delivery} = Client.settle(client, old, %Outcome.Accepted{})
      assert {:ok, _} = operation(Client.settle(client, fresh, %Outcome.Accepted{}), client)
    end

    assert {:ok, 7} = operation(Client.end_session(client, 7), client)
    eventually!(fn -> queue_status(broker).messages == 0 end)
  end

  test "the broker can deny a replacement Link after the old Session ends" do
    access = :atomics.new(1, [])

    broker =
      broker!(
        max_recoverable_links: 1,
        authorize: fn _, :receive, "orders" ->
          if :atomics.add_get(access, 1, 1) == 1, do: :allow, else: :deny
        end
      )

    {client, conn, identity} = recovering_receiver(broker, 10)
    assert {:ok, 0} = operation(Client.replace_session(client, 0, 9), client)

    assert_receive {:graviton_mq, ^client,
                    {:restored, {:link, 9, ^identity}, {:error, :unsupported_link}}},
                   2_000

    assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 1, failed: 1}}}, 2_000
    assert %{intent: %{sessions: 1, links: 0}} = Client.status(client)
    assert Process.alive?(conn)
    assert :atomics.get(access, 1) == 2
  end

  test "a recovered link resumes the same unsettled tag only after fresh credit" do
    parent = self()

    broker =
      broker!(
        max_recoverable_links: 1,
        authorize: fn _, action, _ ->
          send(parent, {:access, action})
          :allow
        end
      )

    {client, conn, identity} = recovering_receiver(broker, 10)
    assert_receive {:access, :receive}
    raw = message(:binary.copy("resumed", 250))
    {old, tag} = send_and_receive(broker, client, identity, raw)
    Process.exit(conn, :kill)
    assert_receive {:graviton_mq, ^client, {:reconnecting, 1}}, 2_000
    assert_receive {:graviton_mq, ^client, {:restore_complete, %{failed: 0}}}, 3_000
    assert_receive {:access, :receive}
    assert {:error, :stale_delivery} = Client.settle(client, old, %Outcome.Accepted{})
    assert %{messages: 1, ready: 0, inflight: 1, consumers: 1} = queue_status(broker)
    refute_receive {:graviton_mq, ^client, {:delivery, _, _, _, _, _}}, 60
    assert {:ok, 1} = operation(Client.request(client, 0, identity, 1, 1_048_576), client)

    assert_receive {:graviton_mq, ^client,
                    {:delivery, fresh, 0, ^identity, ^raw, %{delivery_tag: ^tag, resumed: true}}},
                   2_000

    refute fresh == old
    assert {:ok, _} = operation(Client.settle(client, fresh, %Outcome.Accepted{}), client)
    eventually!(fn -> queue_status(broker).messages == 0 end)
    assert {:ok, %{suspended_links: 0}} = GravitonMQ.amqp10_status(broker)
    assert {:ok, _} = operation(Client.detach(client, 0, identity), client)
    eventually!(fn -> queue_status(broker).consumers == 0 end)
  end

  test "lost receiver with no reconnect releases its lease at the negotiated timeout" do
    broker = broker!(max_recoverable_links: 1)
    {client, _, identity} = recovering_receiver(broker, 1)
    send_and_receive(broker, client, identity, message("orphan"))
    :ok = GenServer.stop(client)
    eventually!(fn -> match?({:ok, %{suspended_links: 1}}, GravitonMQ.amqp10_status(broker)) end)
    assert %{inflight: 1, ready: 0} = queue_status(broker)
    eventually!(fn -> match?(%{inflight: 0, ready: 1, consumers: 0}, queue_status(broker)) end)
    assert {:ok, %{suspended_links: 0}} = GravitonMQ.amqp10_status(broker)
  end

  test "a parked claim never outlives its message expiry" do
    broker = broker!(max_recoverable_links: 1)
    {client, _, identity} = recovering_receiver(broker, 30)
    queue = child(amqp_supervisor(broker), {Queue, "orders"})
    raw = message("short lived")
    expiry = System.system_time(:millisecond) + 800

    assert {:ok, :accepted_in_memory} =
             Queue.enqueue(
               queue,
               raw,
               %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0},
               %GravitonMQ.Core.Message.Index{
                 routing: %{"address" => "orders"},
                 expires_at: expiry
               },
               false
             )

    assert {:ok, 1} = operation(Client.request(client, 0, identity, 1, 1_048_576), client)
    assert_receive {:graviton_mq, ^client, {:delivery, _, 0, ^identity, ^raw, _}}, 2_000
    :ok = GenServer.stop(client)
    eventually!(fn -> match?({:ok, %{suspended_links: 1}}, GravitonMQ.amqp10_status(broker)) end)
    eventually!(fn -> match?(%{messages: 0, inflight: 0, consumers: 0}, queue_status(broker)) end)
    assert {:ok, %{suspended_links: 0}} = GravitonMQ.amqp10_status(broker)
  end

  test "an idle receiver restores with an empty map and receives ordinary deliveries" do
    broker = broker!(max_recoverable_links: 1)
    {client, conn, identity} = recovering_receiver(broker, 10)
    Process.exit(conn, :kill)
    assert_receive {:graviton_mq, ^client, {:restore_complete, %{failed: 0}}}, 3_000
    {ref, _} = send_and_receive(broker, client, identity, message("fresh"))
    assert {:ok, _} = operation(Client.settle(client, ref, %Outcome.Accepted{}), client)
    eventually!(fn -> queue_status(broker).messages == 0 end)
  end

  test "recovery is opt-in and active links count toward the limit" do
    for cap <- [0, 1] do
      broker = broker!(if cap == 0, do: [], else: [max_recoverable_links: cap])
      if cap == 1, do: recovering_receiver(broker, 5)
      peer = client!(broker)

      assert {:error, _} =
               operation(
                 Client.attach(peer, 0, "extra", :receiver,
                   address: Value.string("orders"),
                   resume_timeout: 5
                 ),
                 peer
               )

      assert queue_status(broker).consumers == cap
    end
  end

  test "reconnect cannot bypass revoked authorization or consume a retained delivery" do
    allowed = :atomics.new(1, [])

    broker =
      broker!(
        max_recoverable_links: 1,
        authorize: fn _, _, _ ->
          if :atomics.get(allowed, 1) == 0, do: :allow, else: :deny
        end
      )

    {client, conn, identity} = recovering_receiver(broker, 1)
    send_and_receive(broker, client, identity, message("denied"))
    :atomics.put(allowed, 1, 1)
    Process.exit(conn, :kill)
    assert_receive {:graviton_mq, ^client, {:restored, {:link, 0, ^identity}, {:error, _}}}, 2_000
    eventually!(fn -> match?(%{ready: 1, inflight: 0}, queue_status(broker)) end)
    refute_received {:graviton_mq, ^client, {:delivery, _, _, _, _, _}}
  end

  test "a memory broker refuses a durable source without silently downgrading" do
    broker = broker!(max_recoverable_links: 2)
    client = client!(broker)

    assert {:error, _} =
             operation(
               Client.attach(client, 0, "durable", :receiver,
                 address: Value.string("orders"),
                 durable_terminus: true,
                 resume_timeout: 30
               ),
               client
             )

    assert %{consumers: 0} = queue_status(broker)
    assert {:ok, %{suspended_links: 0}} = GravitonMQ.amqp10_status(broker)
  end

  @tag :tmp_dir
  test "sixteen durable deliveries recover after losing the Manager, then settle in reverse order",
       %{tmp_dir: path} do
    broker =
      broker!(
        max_recoverable_links: 1,
        listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: free_port()]],
        persistence: [directory: path, stream_id: "sixteen"]
      )

    {client, _, identity} = recovering_receiver(broker, 20, true)
    queue = child(amqp_supervisor(broker), {Queue, "orders"})
    Enum.each(1..17, fn n -> enqueue!(queue, message(<<n>>), nil) end)
    assert {:ok, 16} = operation(Client.request(client, 0, identity, 16, 1_048_576), client)
    previous = receive_batch(client, identity, 16, false)
    assert length(Enum.uniq_by(previous, &elem(&1, 1))) == 16
    assert %{inflight: 16, ready: 1} = queue_status(broker)
    Process.exit(child(amqp_supervisor(broker), Broker), :kill)
    assert_receive {:graviton_mq, ^client, {:restore_complete, %{failed: 0}}}, 4_000
    assert %{inflight: 16, ready: 1, consumers: 1} = queue_status(broker)
    refute_receive {:graviton_mq, ^client, {:delivery, _, _, _, _, _}}, 60
    assert {:ok, 16} = operation(Client.request(client, 0, identity, 16, 1_048_576), client)
    recovered = receive_batch(client, identity, 16, true)

    assert Enum.map(recovered, &Tuple.delete_at(&1, 2)) ==
             Enum.map(previous, &Tuple.delete_at(&1, 2))

    for {_, _, ref} <- previous do
      assert {:error, :stale_delivery} = Client.settle(client, ref, %Outcome.Accepted{})
    end

    ops =
      for {_, _, ref} <- Enum.reverse(recovered),
          do: Client.settle(client, ref, %Outcome.Accepted{})

    for op <- ops, do: assert({:ok, _} = operation(op, client))
    eventually!(fn -> match?(%{ready: 1, inflight: 0}, queue_status(broker)) end)
    assert {:ok, 1} = operation(Client.request(client, 0, identity, 1, 1_048_576), client)
    [{last, _, ref}] = receive_batch(client, identity, 1, false)
    assert last == message(<<17>>)
    assert {:ok, _} = operation(Client.settle(client, ref, %Outcome.Accepted{}), client)
    assert {:ok, _} = operation(Client.detach(client, 0, identity), client)
    eventually!(fn -> match?(%{messages: 0, consumers: 0}, queue_status(broker)) end)
  end

  @tag :tmp_dir
  test "parked message deadlines are independent of each other and the durable source",
       %{tmp_dir: path} do
    broker =
      broker!(max_recoverable_links: 1, persistence: [directory: path, stream_id: "expiry"])

    {client, _, identity} = recovering_receiver(broker, 30, true)
    queue = child(amqp_supervisor(broker), {Queue, "orders"})
    enqueue!(queue, message("short"), System.system_time(:millisecond) + 850)
    enqueue!(queue, message("long"), nil)
    assert {:ok, 2} = operation(Client.request(client, 0, identity, 2, 1_048_576), client)
    assert length(receive_batch(client, identity, 2, false)) == 2
    :ok = GenServer.stop(client)

    eventually!(fn ->
      match?(%{messages: 1, inflight: 1, ready: 0, consumers: 1}, queue_status(broker))
    end)

    assert {:ok, %{suspended_links: 1}} = GravitonMQ.amqp10_status(broker)
  end

  @tag :tmp_dir
  test "expiry after reconciliation aborts only the agreed tag when credit resumes",
       %{tmp_dir: path} do
    broker = broker!(max_recoverable_links: 1, persistence: [directory: path, stream_id: "abort"])
    {client, conn, identity} = recovering_receiver(broker, 30, true)
    queue = child(amqp_supervisor(broker), {Queue, "orders"})
    at = System.system_time(:millisecond) + 1_500
    enqueue!(queue, message("expired after Attach"), at)
    enqueue!(queue, message("sibling"), nil)
    assert {:ok, 2} = operation(Client.request(client, 0, identity, 2, 1_048_576), client)
    [_, {body, tag, _}] = receive_batch(client, identity, 2, false)
    Process.exit(conn, :kill)
    assert_receive {:graviton_mq, ^client, {:restore_complete, %{failed: 0}}}, 3_000
    assert System.system_time(:millisecond) < at
    Process.sleep(max(0, at - System.system_time(:millisecond) + 20))
    assert {:ok, 2} = operation(Client.request(client, 0, identity, 2, 1_048_576), client)
    assert_receive {:graviton_mq, ^client, {:session, 0, {:aborted, ^identity, _}}}, 2_000
    [{^body, ^tag, ref}] = receive_batch(client, identity, 1, true)
    assert {:ok, _} = operation(Client.settle(client, ref, %Outcome.Accepted{}), client)
    eventually!(fn -> match?(%{messages: 0, inflight: 0, consumers: 1}, queue_status(broker)) end)
  end

  @tag :tmp_dir
  @tag timeout: 30_000
  test "interrupted first fragment restarts at byte zero after losing both owners", %{
    tmp_dir: root
  } do
    port = free_port()

    broker =
      broker!(
        max_recoverable_links: 1,
        listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: port]],
        persistence: [directory: Path.join(root, "queue"), stream_id: "partial"]
      )

    queue = child(amqp_supervisor(broker), {Queue, "orders"})
    raw = message(:binary.copy("fragment-", 640))
    enqueue!(queue, raw, nil)
    {:ok, listener} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: false])
    {:ok, proxy_port} = :inet.port(listener)
    store = Path.join(root, "client")

    options = [
      host: {127, 0, 0, 1},
      port: proxy_port,
      container_id: "partial-receiver",
      max_frame_size: 512,
      reconnect: [max_attempts: 3, delay: 100],
      persistence: [directory: store]
    ]

    observer = self()
    first_relay = Task.async(fn -> relay(listener, port, observer) end)
    first = start_supervised!({Client, options}, restart: :temporary, id: make_ref())
    assert_receive {:graviton_mq, ^first, {:connected, _}}, 5_000
    assert {:ok, 0} = operation(Client.open_session(first, 0), first)

    assert {:ok, link} =
             operation(
               Client.attach(first, 0, "fragments", :receiver,
                 address: Value.string("orders"),
                 max_message_bytes: 8192,
                 durable_terminus: true,
                 resume_timeout: 60
               ),
               first
             )

    assert {:ok, 1} = operation(Client.request(first, 0, link, 1, 8192), first)
    assert_receive {:first_fragment, tag, prefix}, 5_000
    assert byte_size(prefix) in 1..511 and binary_part(raw, 0, byte_size(prefix)) == prefix
    checkpoint = Path.join(store, "checkpoint")
    eventually!(fn -> File.read!(checkpoint) =~ tag.value end)
    refute File.read!(checkpoint) =~ prefix
    refute_received {:graviton_mq, ^first, {:delivery, _, _, _, _, _}}

    ref = Process.monitor(first)
    Process.exit(first, :kill)
    assert_receive {:DOWN, ^ref, :process, ^first, :killed}, 5_000
    Task.shutdown(first_relay, :brutal_kill)
    eventually!(fn -> match?({:ok, %{suspended_links: 1}}, GravitonMQ.amqp10_status(broker)) end)
    sup = amqp_supervisor(broker)
    manager = child(sup, Broker)
    Process.exit(manager, :kill)

    eventually!(fn ->
      is_pid(find_child(sup, Broker)) and find_child(sup, Broker) != manager and
        match?(
          {:ok, %{listeners: [%{port: ^port}], suspended_links: 1}},
          GravitonMQ.amqp10_status(broker)
        )
    end)

    next_relay = Task.async(fn -> relay(listener, port, nil) end)
    second = start_supervised!({Client, options}, restart: :temporary, id: make_ref())
    assert_receive {:graviton_mq, ^second, {:restore_complete, %{restored: 2, failed: 0}}}, 5_000
    refute_receive {:graviton_mq, ^second, {:delivery, _, _, _, _, _}}, 60
    assert {:ok, 1} = operation(Client.request(second, 0, link, 1, 8192), second)
    [{^raw, ^tag, delivery}] = receive_batch(second, link, 1, true)
    assert {:ok, _} = operation(Client.settle(second, delivery, %Outcome.Accepted{}), second)
    eventually!(fn -> queue_status(broker).messages == 0 end)
    assert {:ok, :closed} = operation(Client.close(second), second)
    Task.shutdown(next_relay, :brutal_kill)
    :gen_tcp.close(listener)
  end

  # Forward the real handshake. With an observer, stop precisely after the
  # first broker Transfer even if several frames arrived in one TCP segment.
  defp relay(listener, port, observer) do
    {:ok, client} = :gen_tcp.accept(listener, 5_000)
    {:ok, upstream} = :gen_tcp.connect({127, 0, 0, 1}, port, [:binary, active: false], 5_000)
    spawn_link(fn -> copy_bytes(client, upstream) end)

    if observer do
      {:ok, header} = :gen_tcp.recv(upstream, 8, 5_000)
      :ok = :gen_tcp.send(client, header)
      relay_frame(upstream, client, observer)
    else
      copy_bytes(upstream, client)
    end
  end

  defp copy_bytes(input, output) do
    with {:ok, bytes} <- :gen_tcp.recv(input, 0),
         :ok <- :gen_tcp.send(output, bytes),
         do: copy_bytes(input, output)
  end

  defp relay_frame(upstream, client, observer) do
    {:ok, <<size::32>>} = :gen_tcp.recv(upstream, 4, 5_000)
    {:ok, <<2, 0, _channel::16, body::binary>> = frame} = :gen_tcp.recv(upstream, size - 4, 5_000)
    :ok = :gen_tcp.send(client, <<size::32, frame::binary>>)

    case GravitonMQ.AMQP10.Codec.Performative.decode(body) do
      {:ok, %GravitonMQ.AMQP10.Performative.Transfer{more: %{value: true}, delivery_tag: tag},
       prefix} ->
        send(observer, {:first_fragment, tag, prefix})

        receive do
          :stop -> :ok
        after
          10_000 -> :timeout
        end

      _ ->
        relay_frame(upstream, client, observer)
    end
  end

  defp enqueue!(queue, raw, expires) do
    assert {:ok, {:accepted_durable, _}} =
             Queue.enqueue(
               queue,
               raw,
               %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0},
               %GravitonMQ.Core.Message.Index{
                 routing: %{"address" => "orders"},
                 expires_at: expires
               },
               true
             )
  end

  defp receive_batch(client, identity, count, resumed?) do
    for _ <- 1..count do
      assert_receive {:graviton_mq, ^client,
                      {:delivery, ref, 0, ^identity, raw, %{delivery_tag: tag} = meta}},
                     2_000

      assert Map.get(meta, :resumed, false) == resumed?
      {raw, tag, ref}
    end
  end

  defp recovering_receiver(broker, seconds, durable \\ false) do
    {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)

    client =
      start_supervised!(
        {Client,
         host: {127, 0, 0, 1},
         port: port,
         container_id: "stable-reader",
         max_frame_size: 512,
         reconnect: [max_attempts: 2, delay: 150, max_delay: 150]},
        id: make_ref()
      )

    assert_receive {:graviton_mq, ^client, {:connected, _}}, 2_000
    assert {:ok, 0} = operation(Client.open_session(client, 0), client)

    assert {:ok, identity} =
             operation(
               Client.attach(client, 0, "recover", :receiver,
                 address: Value.string("orders"),
                 max_message_bytes: 65_536,
                 durable_terminus: durable,
                 resume_timeout: seconds
               ),
               client
             )

    [{_, conn, _, _}] =
      broker |> amqp_supervisor() |> child(:connections) |> DynamicSupervisor.which_children()

    {client, conn, identity}
  end

  defp send_and_receive(broker, client, identity, raw) do
    peer = client!(broker)
    link = attach!(peer, "publisher", :sender)
    assert {:ok, %Outcome.Accepted{}} = operation(Client.send_message(peer, 0, link, raw), peer)
    assert {:ok, 1} = operation(Client.request(client, 0, identity, 1, 1_048_576), client)

    assert_receive {:graviton_mq, ^client,
                    {:delivery, ref, 0, ^identity, ^raw, %{delivery_tag: tag}}},
                   2_000

    {ref, tag}
  end

  test "the runtime commits before Accepted and retires only after a receiver outcome" do
    broker = broker!()
    sender = client!(broker)
    send_link = attach!(sender, "sender", :sender)
    raw = message("authoritative-body")

    assert {:ok, %Outcome.Accepted{}} =
             operation(Client.send_message(sender, 0, send_link, raw), sender)

    assert %{ready: 1, inflight: 0} = queue_status(broker)
    receiver = client!(broker)
    receive_link = attach!(receiver, "receiver", :receiver)
    assert {:ok, 1} = operation(Client.request(receiver, 0, receive_link, 1, 1_048_576), receiver)

    assert_receive {:graviton_mq, ^receiver, {:delivery, reference, 0, ^receive_link, ^raw, _}},
                   2_000

    assert %{ready: 0, inflight: 1, messages: 1} = queue_status(broker)
    assert {:ok, _} = operation(Client.settle(receiver, reference, %Outcome.Accepted{}), receiver)
    eventually!(fn -> queue_status(broker).messages == 0 end)
  end

  test "Modified merges annotations and increments delivery-count without rewriting bare content" do
    broker = broker!()
    sender = client!(broker)
    send_link = attach!(sender, "sender", :sender)

    {:ok, prefix} =
      MessageCodec.encode_sections([
        {:header,
         Value.list([
           Value.boolean(false),
           Value.ubyte(4),
           Value.null(),
           Value.boolean(false),
           Value.uint(7)
         ])},
        {:delivery_annotations,
         Value.map([{Value.symbol("x-opt-hop-private"), Value.string("drop")}])},
        {:message_annotations,
         Value.map([
           {Value.symbol("x-opt-keep"), Value.uint(3)},
           {Value.symbol("x-opt-replace"), Value.string("old")}
         ])}
      ])

    # Deliberately noncanonical binary32 body. Its bytes are authoritative.
    body = <<0, 0x53, 0x75, 0xB0, 4::32, "body">>
    raw = prefix <> body

    assert {:ok, %Outcome.Accepted{}} =
             operation(Client.send_message(sender, 0, send_link, raw), sender)

    receiver = client!(broker)
    link = attach!(receiver, "receiver", :receiver)
    assert {:ok, 1} = operation(Client.request(receiver, 0, link, 1, 1_048_576), receiver)
    assert_receive {:graviton_mq, ^receiver, {:delivery, first, 0, ^link, forwarded, _}}, 2_000
    {:ok, first_message, <<>>} = MessageCodec.decode(forwarded)
    refute List.keymember?(first_message.sections, :delivery_annotations, 0)

    annotations =
      Value.map([
        {Value.symbol("x-opt-replace"), Value.string("new")},
        {Value.symbol("x-opt-added"), Value.boolean(true)}
      ])

    {:ok, encoded} = ValueCodec.encode(annotations)

    modified = %Outcome.Modified{
      delivery_failed?: true,
      message_annotations: annotations,
      encoded_message_annotations: encoded
    }

    assert {:ok, _} = operation(Client.settle(receiver, first, modified), receiver)
    assert {:ok, 1} = operation(Client.request(receiver, 0, link, 1, 1_048_576), receiver)
    assert_receive {:graviton_mq, ^receiver, {:delivery, second, 0, ^link, redelivery, _}}, 2_000
    assert String.ends_with?(redelivery, body)
    {:ok, decoded, <<>>} = MessageCodec.decode(redelivery)
    assert {:header, %Value{value: fields}} = List.keyfind(decoded.sections, :header, 0)
    assert Enum.at(fields, 4) == Value.uint(8)

    assert {:message_annotations, %Value{value: entries}} =
             List.keyfind(decoded.sections, :message_annotations, 0)

    assert Map.new(entries) ==
             Map.new([{Value.symbol("x-opt-keep"), Value.uint(3)} | annotations.value])

    assert {:ok, _} = operation(Client.settle(receiver, second, %Outcome.Accepted{}), receiver)
    eventually!(fn -> queue_status(broker).messages == 0 end)
  end

  test "a temporary writer budget retains the queued delivery until capacity wakes" do
    broker = broker!(endpoint_options: [max_frame_size: 512, session_options: [max_fragments: 2]])
    receiver = client!(broker)
    link = attach!(receiver, "receiver", :receiver)
    supervisor = amqp_supervisor(broker)
    connections = child(supervisor, :connections)
    [{_, connection, _, _}] = DynamicSupervisor.which_children(connections)
    queue = child(supervisor, {Queue, "orders"})
    {generation, write_id} = occupy_writer(connection, 200)
    first = message(:binary.copy("x", 967))
    second = message("second")

    for raw <- [first, second] do
      assert {:ok, :accepted_in_memory} =
               Queue.enqueue(
                 queue,
                 raw,
                 %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0},
                 %GravitonMQ.Core.Message.Index{routing: %{"address" => "orders"}},
                 false
               )
    end

    assert {:ok, 2} = operation(Client.request(receiver, 0, link, 2, 2_097_152), receiver)
    refute_receive {:graviton_mq, ^receiver, {:delivery, _, _, _, _, _}}, 50
    refute_receive {:graviton_mq, ^receiver, {:session, 0, {:detached, ^link, _}}}, 50
    assert %{ready: 1, inflight: 1, consumers: 1} = Queue.status(queue)

    # An actual write receipt releases endpoint capacity and supplies the wakeup.
    send(connection, {:amqp10_write, generation, write_id, :ok})
    assert_receive {:graviton_mq, ^receiver, {:delivery, first_ref, 0, ^link, ^first, _}}, 2_000
    assert {:ok, _} = operation(Client.settle(receiver, first_ref, %Outcome.Accepted{}), receiver)
    assert_receive {:graviton_mq, ^receiver, {:delivery, second_ref, 0, ^link, ^second, _}}, 2_000

    assert {:ok, _} =
             operation(Client.settle(receiver, second_ref, %Outcome.Accepted{}), receiver)

    eventually!(fn -> Queue.status(queue).messages == 0 end)
  end

  test "a delivery expiring under writer backpressure leaves credit available" do
    broker = broker!(endpoint_options: [max_frame_size: 512, session_options: [max_fragments: 2]])
    receiver = client!(broker)
    link = attach!(receiver, "receiver", :receiver)
    supervisor = amqp_supervisor(broker)

    [{_, connection, _, _}] =
      supervisor |> child(:connections) |> DynamicSupervisor.which_children()

    queue = child(supervisor, {Queue, "orders"})
    {generation, write_id} = occupy_writer(connection, 200)
    deadline = System.system_time(:millisecond) + 750
    live = message("live")

    for {raw, expiry} <- [{message(:binary.copy("x", 700)), deadline}, {live, nil}] do
      assert {:ok, :accepted_in_memory} =
               Queue.enqueue(
                 queue,
                 raw,
                 %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0},
                 %GravitonMQ.Core.Message.Index{
                   routing: %{"address" => "orders"},
                   expires_at: expiry
                 },
                 false
               )
    end

    assert {:ok, 1} = operation(Client.request(receiver, 0, link, 1, 1_048_576), receiver)
    eventually!(fn -> match?(%{messages: 2, inflight: 1}, Queue.status(queue)) end)
    eventually!(fn -> Queue.status(queue).messages == 1 end)
    send(connection, {:amqp10_write, generation, write_id, :ok})
    assert_receive {:graviton_mq, ^receiver, {:delivery, ref, 0, ^link, raw, _}}, 2_000
    assert raw == live
    assert {:ok, _} = operation(Client.settle(receiver, ref, %Outcome.Accepted{}), receiver)
    eventually!(fn -> Queue.status(queue).messages == 0 end)
  end

  test "a pending delivery survives another Link advancing its wire ID constructor" do
    broker = broker!(endpoint_options: [max_frame_size: 512, session_options: [max_fragments: 2]])
    receiver = client!(broker)
    blocked = attach!(receiver, "blocked", :receiver)
    other = attach!(receiver, "other", :receiver)
    supervisor = amqp_supervisor(broker)

    [{_, connection, _, _}] =
      supervisor |> child(:connections) |> DynamicSupervisor.which_children()

    queue = child(supervisor, {Queue, "orders"})
    {generation, write_id} = occupy_writer(connection, 200)
    first = message(:binary.copy("x", 967))
    second = message("other-link")

    for raw <- [first, second] do
      assert {:ok, :accepted_in_memory} =
               Queue.enqueue(
                 queue,
                 raw,
                 %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0},
                 %GravitonMQ.Core.Message.Index{routing: %{"address" => "orders"}},
                 false
               )
    end

    assert {:ok, 1} = operation(Client.request(receiver, 0, blocked, 1, 1_048_576), receiver)
    eventually!(fn -> match?(%{ready: 1, inflight: 1, consumers: 2}, Queue.status(queue)) end)
    identity = {Value.string("blocked"), :sender}
    capacity = GravitonMQ.Runtime.AMQP10.Connection.capacity(connection, 0, identity)
    assert byte_size(first) == capacity.max_message_bytes
    assert byte_size(first) > capacity.bytes

    # The other Link emits wire delivery-id 0 while this claim waits. Its send
    # advances the Session's next ID to 1, whose constructor needs another byte.
    assert {:ok, 1} = operation(Client.request(receiver, 0, other, 1, 1_048_576), receiver)
    assert_receive {:graviton_mq, ^receiver, {:delivery, ref, 0, ^other, ^second, _}}, 2_000
    assert {:ok, _} = operation(Client.settle(receiver, ref, %Outcome.Accepted{}), receiver)
    capacity = GravitonMQ.Runtime.AMQP10.Connection.capacity(connection, 0, identity)
    assert byte_size(first) == capacity.max_message_bytes
    refute_receive {:graviton_mq, ^receiver, {:session, 0, {:detached, ^blocked, _}}}, 50
    assert %{messages: 1, ready: 0, inflight: 1, consumers: 2} = Queue.status(queue)
    send(connection, {:amqp10_write, generation, write_id, :ok})

    assert_receive {:graviton_mq, ^receiver, {:delivery, first_ref, 0, ^blocked, ^first, _}},
                   2_000

    assert {:ok, _} = operation(Client.settle(receiver, first_ref, %Outcome.Accepted{}), receiver)
    eventually!(fn -> Queue.status(queue).messages == 0 end)
  end

  test "a message above the permanent fragment limit still refuses the receiving Link" do
    broker = broker!(endpoint_options: [max_frame_size: 512, session_options: [max_fragments: 2]])
    receiver = client!(broker)
    link = attach!(receiver, "receiver", :receiver)
    queue = broker |> amqp_supervisor() |> child({Queue, "orders"})

    assert {:ok, :accepted_in_memory} =
             Queue.enqueue(
               queue,
               message(:binary.copy("x", 1100)),
               %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0},
               %GravitonMQ.Core.Message.Index{routing: %{"address" => "orders"}},
               false
             )

    assert {:ok, 1} = operation(Client.request(receiver, 0, link, 1, 1_048_576), receiver)
    assert_receive {:graviton_mq, ^receiver, {:session, 0, {:detached, ^link, _}}}, 2_000
    eventually!(fn -> match?(%{ready: 1, inflight: 0, consumers: 0}, Queue.status(queue)) end)
  end

  test "disconnect returns a delivery retained while waiting for writer capacity" do
    broker = broker!(endpoint_options: [max_frame_size: 512, session_options: [max_fragments: 2]])
    receiver = client!(broker)
    link = attach!(receiver, "receiver", :receiver)
    supervisor = amqp_supervisor(broker)

    [{_, connection, _, _}] =
      supervisor |> child(:connections) |> DynamicSupervisor.which_children()

    queue = child(supervisor, {Queue, "orders"})
    occupy_writer(connection, 200)

    assert {:ok, :accepted_in_memory} =
             Queue.enqueue(
               queue,
               message(:binary.copy("x", 700)),
               %GravitonMQ.Core.Message.Format{family: "amqp-1.0", identifier: 0},
               %GravitonMQ.Core.Message.Index{routing: %{"address" => "orders"}},
               false
             )

    assert {:ok, 1} = operation(Client.request(receiver, 0, link, 1, 1_048_576), receiver)
    eventually!(fn -> match?(%{ready: 0, inflight: 1, consumers: 1}, Queue.status(queue)) end)
    event_sequence = Queue.status(queue).event_sequence
    refute_receive {:graviton_mq, ^receiver, {:delivery, _, _, _, _, _}}, 50
    assert Queue.status(queue).event_sequence == event_sequence
    assert {:ok, :closed} = operation(Client.close(receiver), receiver)
    eventually!(fn -> match?(%{ready: 1, inflight: 0, consumers: 0}, Queue.status(queue)) end)
  end

  test "memory admission accepts expiry and discards stale publications before delivery" do
    broker = broker!()
    sender = client!(broker)
    link = attach!(sender, "publisher", :sender)

    {:ok, durable} = MessageCodec.encode_sections([{:header, Value.list([Value.boolean(true)])}])

    assert {:ok,
            %Outcome.Rejected{error: %{condition: %Value{value: "amqp:precondition-failed"}}}} =
             operation(Client.send_message(sender, 0, link, durable), sender)

    headers = [
      [{:header, Value.list([Value.null(), Value.null(), Value.uint(0)])}],
      [{:properties, Value.list(List.duplicate(Value.null(), 8) ++ [Value.timestamp(0)])}],
      [
        {:header, Value.list([Value.null(), Value.null(), Value.uint(60_000)])},
        {:properties, Value.list(List.duplicate(Value.null(), 8) ++ [Value.timestamp(-1)])}
      ]
    ]

    for sections <- headers do
      {:ok, raw} = MessageCodec.encode_sections(sections ++ [{:data, Value.binary("expired")}])

      assert {:ok, %Outcome.Accepted{}} =
               operation(Client.send_message(sender, 0, link, raw), sender)

      assert queue_status(broker).messages == 0
    end

    absolute = System.system_time(:millisecond) + 30_000
    properties = Value.list(List.duplicate(Value.null(), 8) ++ [Value.timestamp(absolute)])

    {:ok, raw} =
      MessageCodec.encode_sections([
        {:header, Value.list([Value.null(), Value.null(), Value.uint(60_000)])},
        {:properties, properties},
        {:data, Value.binary("live")}
      ])

    assert {:ok, %Outcome.Accepted{}} =
             operation(Client.send_message(sender, 0, link, raw), sender)

    receiver = client!(broker)
    reader = attach!(receiver, "reader", :receiver)
    assert {:ok, 1} = operation(Client.request(receiver, 0, reader, 1, 1_048_576), receiver)

    assert_receive {:graviton_mq, ^receiver, {:delivery, reference, 0, ^reader, forwarded, _}},
                   2_000

    assert {:ok,
            %{
              sections: [
                {:header, %{value: [_, _, ttl]}},
                {:properties, ^properties},
                {:data, %{value: "live"}}
              ]
            }, <<>>} = MessageCodec.decode(forwarded)

    assert ttl.type == :uint and ttl.value in 1..30_000
    assert {:ok, _} = operation(Client.settle(receiver, reference, %Outcome.Accepted{}), receiver)
    eventually!(fn -> queue_status(broker).messages == 0 end)
  end

  test "an asynchronous ACL is bounded and its timeout denies before granting credit" do
    observer = self()

    authorize = fn _, action, address ->
      send(observer, {:auth_requested, self(), action, address})

      receive do
        :allow_link -> :allow
      after
        5_000 -> :deny
      end
    end

    broker = broker!(authorize: authorize, max_auth_jobs: 1, auth_timeout: 600)
    first = client!(broker)
    first_operation = Client.attach(first, 0, "pending", :sender, address: Value.string("orders"))
    assert_receive {:auth_requested, task, :send, "orders"}, 1_000
    second = client!(broker)

    assert {:error, _} =
             operation(
               Client.attach(second, 0, "bounded", :sender, address: Value.string("orders")),
               second
             )

    refute_receive {:auth_requested, _, _, _}, 20
    assert {:error, _} = operation(first_operation, first)
    eventually!(fn -> not Process.alive?(task) end)
    assert %{messages: 0, consumers: 0} = queue_status(broker)
    assert {:ok, %{auth_jobs: 0, links: 0}} = GravitonMQ.amqp10_status(broker)
  end

  test "a denied direction does not inherit the permitted peer role" do
    broker =
      broker!(
        authorize: fn
          :anonymous, :send, "orders" -> :allow
          _, _, _ -> :deny
        end
      )

    sender = client!(broker)
    link = attach!(sender, "permitted", :sender)

    assert {:ok, %Outcome.Accepted{}} =
             operation(Client.send_message(sender, 0, link, message("queued")), sender)

    receiver = client!(broker)

    assert {:error, _} =
             operation(
               Client.attach(receiver, 0, "denied", :receiver, address: Value.string("orders")),
               receiver
             )

    assert %{ready: 1, inflight: 0, consumers: 0} = queue_status(broker)
  end

  test "Manager failure closes old connections and surviving queues release their leases" do
    broker = broker!()
    sender = client!(broker)
    send_link = attach!(sender, "sender", :sender)

    assert {:ok, %Outcome.Accepted{}} =
             operation(Client.send_message(sender, 0, send_link, message("restart")), sender)

    receiver = client!(broker)
    link = attach!(receiver, "receiver", :receiver)
    assert {:ok, 1} = operation(Client.request(receiver, 0, link, 1, 1_048_576), receiver)
    assert_receive {:graviton_mq, ^receiver, {:delivery, _, 0, ^link, _, _}}, 2_000
    assert queue_status(broker).inflight == 1
    supervisor = amqp_supervisor(broker)
    manager = child(supervisor, Broker)
    queue = child(supervisor, {Queue, "orders"})
    monitor = Process.monitor(manager)

    capture_log(fn ->
      Process.exit(manager, :kill)
      assert_receive {:DOWN, ^monitor, :process, ^manager, :killed}

      eventually!(fn ->
        is_pid(find_child(supervisor, Broker)) and find_child(supervisor, Broker) != manager
      end)

      eventually!(fn -> match?(%{ready: 1, inflight: 0, consumers: 0}, Queue.status(queue)) end)
    end)

    assert child(supervisor, {Queue, "orders"}) == queue
    assert queue_status(broker).messages == 1
  end

  test "a listener failure closes its connections and restarts with the owner and queues retained" do
    broker = broker!()
    sender = client!(broker)
    link = attach!(sender, "sender", :sender)

    assert {:ok, %Outcome.Accepted{}} =
             operation(Client.send_message(sender, 0, link, message("retained")), sender)

    supervisor = amqp_supervisor(broker)
    owner = child(supervisor, Broker)
    queue = child(supervisor, {Queue, "orders"})

    [{_, connection, _, _}] =
      supervisor |> child(:connections) |> DynamicSupervisor.which_children()

    connection_monitor = Process.monitor(connection)
    listener = listener(supervisor, 0)
    listener_monitor = Process.monitor(listener)

    capture_log(fn ->
      Process.exit(listener, :kill)
      assert_receive {:DOWN, ^listener_monitor, :process, ^listener, :killed}, 1_000
      # Hell closes the sockets of the listener's handlers (accepted 2026-11-12).
      assert_receive {:DOWN, ^connection_monitor, :process, ^connection, _reason}, 1_000

      eventually!(fn ->
        replacement = find_listener(supervisor, 0)
        is_pid(replacement) and replacement != listener
      end)

      eventually!(fn ->
        match?({:ok, %{connections: 0}}, GravitonMQ.amqp10_status(broker))
      end)
    end)

    assert child(supervisor, Broker) == owner
    assert child(supervisor, {Queue, "orders"}) == queue
    assert queue_status(broker).messages == 1

    replacement = client!(broker)
    attach!(replacement, "receiver", :receiver)
    assert {:ok, %{connections: 1}} = GravitonMQ.amqp10_status(broker)
  end

  test "a listener on a fixed port rebinds the same port after repeated kills" do
    port = free_port()
    broker = broker!(listeners: [[id: :tcp, transport: :tcp, ip: {127, 0, 0, 1}, port: port]])
    assert {:ok, %{listeners: [%{port: ^port}]}} = GravitonMQ.amqp10_status(broker)
    supervisor = amqp_supervisor(broker)
    owner = child(supervisor, Broker)

    capture_log(fn ->
      # Three restarts is the most the listener supervisor's default
      # intensity (3 in 5 s) absorbs.
      for _round <- 1..3 do
        listener = listener(supervisor, :tcp)
        listener_monitor = Process.monitor(listener)
        Process.exit(listener, :kill)
        assert_receive {:DOWN, ^listener_monitor, :process, ^listener, :killed}, 1_000

        eventually!(fn ->
          replacement = find_listener(supervisor, :tcp)
          is_pid(replacement) and replacement != listener
        end)

        assert {:ok, %{listeners: [%{port: ^port}]}} = GravitonMQ.amqp10_status(broker)
        assert child(supervisor, Broker) == owner
        client = client_on!(port)
        attach!(client, "sender", :sender)
      end
    end)
  end

  test "a listener failure leaves its sibling listener and that listener's connections alone" do
    broker =
      broker!(
        listeners: [
          [id: :a, transport: :tcp, ip: {127, 0, 0, 1}, port: 0],
          [id: :b, transport: :tcp, ip: {127, 0, 0, 1}, port: 0]
        ]
      )

    assert {:ok, %{listeners: listeners}} = GravitonMQ.amqp10_status(broker)
    assert [:a, :b] = listeners |> Enum.map(& &1.id) |> Enum.sort()
    %{port: b_port} = Enum.find(listeners, &(&1.id == :b))
    client = client_on!(b_port)
    supervisor = amqp_supervisor(broker)
    a = listener(supervisor, :a)
    b = listener(supervisor, :b)
    a_monitor = Process.monitor(a)

    capture_log(fn ->
      Process.exit(a, :kill)
      assert_receive {:DOWN, ^a_monitor, :process, ^a, :killed}, 1_000

      eventually!(fn ->
        replacement = find_listener(supervisor, :a)
        is_pid(replacement) and replacement != a
      end)
    end)

    assert listener(supervisor, :b) == b
    link = attach!(client, "sender", :sender)

    assert {:ok, %Outcome.Accepted{}} =
             operation(Client.send_message(client, 0, link, message("sibling")), client)

    assert {:ok, %{connections: 1, listeners: listeners}} = GravitonMQ.amqp10_status(broker)
    assert [:a, :b] = listeners |> Enum.map(& &1.id) |> Enum.sort()
  end

  test "a listener restarted while its owner fails does not stall the AMQP supervisor" do
    broker = broker!()
    supervisor = amqp_supervisor(broker)
    owner = child(supervisor, Broker)
    listener = listener(supervisor, 0)
    started = System.monotonic_time(:millisecond)

    capture_log(fn ->
      Process.exit(listener, :kill)
      Process.exit(owner, :kill)

      until!(
        fn ->
          replacement = find_child(supervisor, Broker)

          is_pid(replacement) and replacement != owner and
            match?({:ok, %{listeners: [_]}}, GravitonMQ.amqp10_status(broker))
        end,
        started + 3_000
      )

      client = client!(broker)
      attach!(client, "sender", :sender)
    end)

    assert System.monotonic_time(:millisecond) - started < 3_000
  end

  test "an AMQP instance without listeners starts no listener supervisor and reports none" do
    broker = broker!(listeners: [])
    assert find_child(amqp_supervisor(broker), :listeners) == nil
    assert {:ok, %{listeners: []}} = GravitonMQ.amqp10_status(broker)
  end

  test "Manager debug status excludes a forwarded message and captured authorization data" do
    secret = "private-amqp-#{System.unique_integer([:positive])}"
    authorize = fn _, _, _ -> if byte_size(secret) > 0, do: :allow, else: :deny end
    broker = broker!(authorize: authorize)
    manager = broker |> amqp_supervisor() |> child(Broker)
    :sys.log(manager, true)
    sender = client!(broker)
    link = attach!(sender, "sender", :sender)

    assert {:ok, %Outcome.Accepted{}} =
             operation(Client.send_message(sender, 0, link, message(secret)), sender)

    assert queue_status(broker).messages == 1
    refute inspect(:sys.get_status(manager)) =~ secret
  end

  defp broker!(options \\ []) do
    config =
      Keyword.merge(
        [
          container_id: "broker-#{System.unique_integer([:positive])}",
          auth: :anonymous,
          queues: ["orders"],
          endpoint_options: [max_frame_size: 512],
          listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
        ],
        options
      )

    start_supervised!({GravitonMQ, name: nil, runtime_supervisor_name: nil, amqp10: config},
      id: make_ref()
    )
  end

  defp client!(broker) do
    assert {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)
    client_on!(port)
  end

  defp client_on!(port) do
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

  defp attach!(client, name, role) do
    assert {:ok, identity} =
             operation(
               Client.attach(client, 0, name, role, address: Value.string("orders")),
               client
             )

    identity
  end

  defp message(body) do
    {:ok, raw} = MessageCodec.encode_sections([{:data, Value.binary(body)}])
    raw
  end

  defp occupy_writer(connection, free_bytes) do
    caller = self()

    :sys.replace_state(connection, fn shell ->
      state = :ets.lookup_element(shell.table, :state, 2)
      endpoint = state.endpoint
      id = endpoint.next_write_id

      bytes =
        endpoint.options.max_write_bytes - endpoint.options.control_reserve_bytes - free_bytes

      endpoint = %{
        endpoint
        | next_write_id: id + 1,
          writes: Map.put(endpoint.writes, id, %{bytes: bytes, owner: :connection}),
          write_bytes: endpoint.write_bytes + bytes
      }

      :ets.insert(shell.table, {:state, %{state | endpoint: endpoint}})
      send(caller, {:occupied_writer, endpoint.generation, id})
      shell
    end)

    assert_receive {:occupied_writer, generation, id}
    {generation, id}
  end

  defp operation({:ok, reference}, client) do
    assert_receive {:graviton_mq, ^client, {:operation, ^reference, result}}, 3_000
    result
  end

  defp queue_status(broker) do
    assert {:ok, %{queues: %{"orders" => status}}} = GravitonMQ.amqp10_status(broker)
    status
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

  defp listener(supervisor, id) do
    pid = find_listener(supervisor, id)
    assert is_pid(pid)
    pid
  end

  defp find_listener(supervisor, id) do
    case find_child(supervisor, :listeners) do
      nil -> nil
      listeners -> find_child(listeners, {Listener, id})
    end
  end

  defp free_port do
    {:ok, socket} = :gen_tcp.listen(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(socket)
    :ok = :gen_tcp.close(socket)
    port
  end

  defp find_child(supervisor, identity) do
    case List.keyfind(Supervisor.which_children(supervisor), identity, 0) do
      {_, pid, _, _} when is_pid(pid) -> pid
      _ -> nil
    end
  end

  defp eventually!(predicate), do: until!(predicate, System.monotonic_time(:millisecond) + 2_000)

  defp until!(predicate, deadline) do
    unless predicate.() do
      assert System.monotonic_time(:millisecond) < deadline
      Process.sleep(5)
      until!(predicate, deadline)
    end
  end
end
