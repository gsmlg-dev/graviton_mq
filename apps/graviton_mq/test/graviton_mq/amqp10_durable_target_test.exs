defmodule GravitonMQ.AMQP10.DurableTargetTest do
  use ExUnit.Case, async: false
  @moduletag :tmp_dir
  @moduletag timeout: 60_000

  alias GravitonMQ.AMQP10Client, as: Client
  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message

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
    {_broker, port} = start_broker(dir, 32, nil, 0, 16, 1_048_576)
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

  test "a restarted client recovers sixteen receipts with a one-slot broker and a full queue",
       %{tmp_dir: dir} do
    {armed, pause} = pause_wal()
    {broker, port} = start_broker(dir, 16, pause, 0, 16)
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
    {broker, ^port} = start_broker(dir, 16, nil, port)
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

  defp capacity(sender, link) do
    endpoint = :sys.get_state(sender).endpoint
    endpoint.connection.sessions_by_identity[1].links_by_identity[link].credit
  end

  defp wait_for(check, tries \\ 500)
  defp wait_for(_check, 0), do: flunk("timed out waiting for publication state")

  defp wait_for(check, tries) do
    unless check.() do
      Process.sleep(10)
      wait_for(check, tries - 1)
    end
  end

  defp sender_link(client, name) do
    assert {:ok, link} =
             op(
               client,
               Client.attach(client, 1, name, :sender,
                 address: Value.string("orders"),
                 resume_timeout: 120,
                 durable_terminus: true
               )
             )

    link
  end

  defp pause_wal do
    armed = :atomics.new(1, [])
    parent = self()

    pause = fn
      :wal_sync, _ ->
        if :atomics.exchange(armed, 1, 0) == 1 do
          send(parent, {:sync, self()})

          receive do
            :continue -> :ok
          after
            8_000 -> {:error, :eio}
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
    {broker, port} = start_broker(dir, 2, pause)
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

    refute File.read!(Path.join([dir, "sender", "checkpoint"])) =~ "private publication"
    stop_supervised!(:target_broker)

    {broker, ^port} = start_broker(dir, 2, nil, port)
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

  defp client(dir, port) do
    options = [
      host: {127, 0, 0, 1},
      port: port,
      container_id: "durable-sender",
      persistence: [directory: Path.join(dir, "sender")],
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

  defp start_broker(dir, limit, fault \\ nil, bind \\ 0, window \\ 1, bytes \\ 16_777_216) do
    broker =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         amqp10: [
           container_id: "stable-broker",
           auth: :anonymous,
           max_recoverable_links: 2,
           max_pending_publications_per_link: window,
           endpoint_options: [session_options: [max_incoming_bytes: bytes]],
           queues: ["orders"],
           queue_options: [max_messages: limit],
           persistence: [
             directory: Path.join(dir, "broker"),
             stream_id: "restart",
             fault_injector: fault
           ],
           listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: bind]]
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
