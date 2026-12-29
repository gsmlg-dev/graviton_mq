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

  defp lost_outcome(dir, failure) do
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

    {broker, port} = start_broker(dir, 2, pause)
    first = client(dir, port)
    assert {:ok, 1} = op(first, Client.open_session(first, 1))

    assert {:ok, link} =
             op(
               first,
               Client.attach(first, 1, "send-orders", :sender,
                 address: Value.string("orders"),
                 resume_timeout: 120,
                 durable_terminus: true
               )
             )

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

  defp start_broker(dir, limit, fault \\ nil, bind \\ 0) do
    broker =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         amqp10: [
           container_id: "stable-broker",
           auth: :anonymous,
           max_recoverable_links: 2,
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
