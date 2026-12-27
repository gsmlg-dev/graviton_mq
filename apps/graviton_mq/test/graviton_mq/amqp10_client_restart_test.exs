defmodule GravitonMQ.AMQP10ClientRestartTest do
  use ExUnit.Case, async: false

  alias GravitonMQ.AMQP10Client, as: Client
  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message

  @moduletag :tmp_dir
  @moduletag timeout: 60_000

  setup %{tmp_dir: dir} do
    parent = self()

    broker =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         amqp10: [
           container_id: "stable-broker",
           auth: :anonymous,
           queues: ["orders"],
           max_recoverable_links: 2,
           authorize: fn _, action, queue ->
             send(parent, {:authorized, action, queue})
             :allow
           end,
           persistence: [directory: Path.join(dir, "broker"), stream_id: "restart"],
           listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
         ]},
        id: make_ref()
      )

    assert {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)

    options = [
      host: {127, 0, 0, 1},
      port: port,
      container_id: "durable-client",
      persistence: [directory: Path.join(dir, "receiver")],
      reconnect: [max_attempts: 2, delay: 100]
    ]

    %{broker: broker, options: options}
  end

  test "only unsettled tags survive repeated client deaths and a new owner must reauthorize",
       %{broker: broker, options: options} do
    first = client!(options)
    assert {:ok, 5} = op(first, Client.open_session(first, 5, incoming_window: 128))

    assert {:ok, receiver} =
             op(
               first,
               Client.attach(first, 5, "r", :receiver,
                 address: Value.string("orders"),
                 max_message_bytes: 4096,
                 durable_terminus: true,
                 resume_timeout: 60
               )
             )

    assert_receive {:authorized, :receive, "orders"}

    sender =
      client!(options |> Keyword.delete(:persistence) |> Keyword.put(:container_id, "source"))

    assert {:ok, 1} = op(sender, Client.open_session(sender, 1))

    assert {:ok, link} =
             op(sender, Client.attach(sender, 1, "s", :sender, address: Value.string("orders")))

    for n <- 1..64 do
      {:ok, raw} = Message.encode_sections([{:data, Value.binary("private-body-#{n}")}])
      assert {:ok, %Outcome.Accepted{}} = op(sender, Client.send_message(sender, 1, link, raw))
    end

    first_batch = deliveries(first, receiver, 64, false)
    assert length(Enum.uniq_by(first_batch, &elem(&1, 1))) == 64

    refute File.read!(Path.join(options[:persistence][:directory], "checkpoint")) =~
             "private-body"

    stop!(first)
    eventually!(fn -> status(broker).suspended_links == 1 end)

    second = client!(options)
    restored!(second, receiver)

    for {_, _, old} <- first_batch do
      assert {:error, :invalid_delivery} = Client.settle(second, old, %Outcome.Accepted{})
    end

    second_batch = deliveries(second, receiver, 64, true)
    assert pairs(second_batch) == pairs(first_batch)
    {_, _, settled} = Enum.at(second_batch, 8)
    assert {:ok, _} = op(second, Client.settle(second, settled, %Outcome.Accepted{}))
    eventually!(fn -> status(broker).queues["orders"].messages == 63 end)
    stop!(second)
    eventually!(fn -> status(broker).suspended_links == 1 end)

    third = client!(options)
    restored!(third, receiver)
    last = deliveries(third, receiver, 63, true)
    assert pairs(last) == List.delete_at(pairs(first_batch), 8)

    for {_, _, ref} <- Enum.reverse(last) do
      assert {:ok, _} = op(third, Client.settle(third, ref, %Outcome.Accepted{}))
    end

    eventually!(fn -> status(broker).queues["orders"].messages == 0 end)
    stop!(third)
    eventually!(fn -> status(broker).suspended_links == 1 end)
    fourth = client!(options)
    restored!(fourth, receiver)
    assert {:ok, _} = op(fourth, Client.detach(fourth, 5, receiver))
    stop!(fourth)

    fifth = client!(options)
    assert_receive {:graviton_mq, ^fifth, {:restore_complete, %{restored: 1, failed: 0}}}, 5_000
    assert %{intent: %{sessions: 1, links: 0}} = Client.status(fifth)
    assert {:ok, _} = op(fifth, Client.end_session(fifth, 5))
    stop!(fifth)
    assert %{intent: %{sessions: 0, links: 0}} = Client.status(client!(options))
  end

  test "a recorded acceptance is replayed as a local report, never a second Transfer",
       %{broker: broker, options: options} do
    first = client!(options)
    assert {:ok, 1} = op(first, Client.open_session(first, 1))

    assert {:ok, link} =
             op(first, Client.attach(first, 1, "s", :sender, address: Value.string("orders")))

    {:ok, raw} = Message.encode_sections([{:data, Value.binary("private-body")}])

    assert {:ok, %Outcome.Accepted{}} =
             op(first, Client.send_message(first, 1, link, raw, recovery_id: "opA"))

    assert {:error, :duplicate_recovery_id} =
             Client.send_message(first, 1, link, raw, recovery_id: "opA")

    refute File.read!(Path.join(options[:persistence][:directory], "checkpoint")) =~
             "private-body"

    stop!(first)

    second = client!(options)
    assert_receive {:graviton_mq, ^second, {:recovered_publication, "opA", :accepted}}, 5_000
    assert_receive {:graviton_mq, ^second, {:restore_complete, %{restored: 2, failed: 0}}}, 5_000
    assert :ok = Client.ack_publication(second, "opA")
    stop!(second)

    third = client!(options)
    assert_receive {:graviton_mq, ^third, {:restore_complete, %{restored: 2, failed: 0}}}, 5_000
    refute_received {:graviton_mq, ^third, {:recovered_publication, _, _}}
    assert {:error, :unknown_publication} = Client.ack_publication(third, "opA")
    assert status(broker).queues["orders"].messages == 1
  end

  defp client!(options) do
    client = start_supervised!({Client, options}, restart: :temporary, id: make_ref())
    assert_receive {:graviton_mq, ^client, {:connected, "stable-broker"}}, 5_000
    client
  end

  defp stop!(client) do
    monitor = Process.monitor(client)
    Process.exit(client, :kill)
    assert_receive {:DOWN, ^monitor, :process, ^client, :killed}, 5_000
  end

  defp restored!(client, receiver) do
    assert_receive {:authorized, :receive, "orders"}, 5_000

    assert_receive {:graviton_mq, ^client, {:restored, {:link, 5, ^receiver}, {:ok, ^receiver}}},
                   5_000

    assert_receive {:graviton_mq, ^client, {:restore_complete, %{restored: 2, failed: 0}}}, 5_000
    refute_receive {:graviton_mq, ^client, {:delivery, _, _, _, _, _}}, 60
  end

  defp deliveries(client, receiver, count, resumed) do
    assert {:ok, ^count} = op(client, Client.request(client, 5, receiver, count, count * 4096))

    for _ <- 1..count do
      assert_receive {:graviton_mq, ^client, {:delivery, ref, 5, ^receiver, raw, meta}}, 5_000
      assert Map.get(meta, :resumed, false) == resumed
      {raw, meta.delivery_tag, ref}
    end
  end

  defp pairs(batch), do: Enum.map(batch, &Tuple.delete_at(&1, 2))

  defp op(client, {:ok, ref}) do
    assert_receive {:graviton_mq, ^client, {:operation, ^ref, result}}, 5_000
    result
  end

  defp status(broker) do
    {:ok, status} = GravitonMQ.amqp10_status(broker)
    status
  end

  defp eventually!(predicate, retries \\ 250)
  defp eventually!(predicate, 0), do: assert(predicate.())

  defp eventually!(predicate, retries) do
    unless predicate.() do
      Process.sleep(20)
      eventually!(predicate, retries - 1)
    end
  end
end
