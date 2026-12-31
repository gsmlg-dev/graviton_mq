Code.require_file("support/peer_process.exs", __DIR__)

defmodule GravitonMQ.AMQP10Client.SenderRecoveryProtonTest do
  use ExUnit.Case, async: false

  alias GravitonMQ.AMQP10.{Outcome, Value}
  alias GravitonMQ.AMQP10.Codec.Message
  alias GravitonMQ.AMQP10Client, as: Client
  alias GravitonMQ.Client.Test.PeerProcess

  @moduletag :artemis_interop
  @peer Path.join(__DIR__, "support/amqp_sender_recovery_peer.py")

  test "a Proton receiver resumes a cut sender after byte six and validates the original body" do
    recover_fragment(&Client.send_message/5)
  end

  test "immediate admission preserves recovery after the first Transfer and a transport loss" do
    recover_fragment(&try_until_credit/5)
  end

  defp try_until_credit(client, session, link, bytes, opts, attempts \\ 200) do
    case Client.try_send_message(client, session, link, bytes, opts) do
      {:error, :backpressure} when attempts > 0 ->
        Process.sleep(10)
        try_until_credit(client, session, link, bytes, opts, attempts - 1)

      result ->
        result
    end
  end

  test "an adaptive window starts fresh before explicit Proton fragment recovery" do
    recover_fragment(&Client.send_message/5, {:adaptive, 4})
  end

  defp recover_fragment(publish, window \\ :default) do
    {peer, client, link} = sender!(false, window)
    tag = Value.binary("tag-one")
    body = :binary.copy("0123456789", 128)
    {:ok, raw} = Message.encode_sections([{:data, Value.binary(body)}])
    assert {:ok, original} = publish.(client, 1, link, raw, delivery_tag: tag)
    assert_receive {:graviton_mq, ^client, {:operation, ^original, {:unknown, _}}}, 5_000

    assert_receive {:graviton_mq, ^client,
                    {:sender_recovery, 1, ^link, %{resumable: [^tag], unknown: []}}},
                   5_000,
                   PeerProcess.snapshot(peer).output

    assert {:ok, %{setting: ^window, pending: 0, completion_interval_us: nil, refusals: 0}} =
             Client.publication_status(client, 1, link)

    assert {:ok, replay} = Client.resume_message(client, 1, link, tag, raw)

    assert_receive {:graviton_mq, ^client, {:operation, ^replay, {:ok, %Outcome.Accepted{}}}},
                   5_000,
                   PeerProcess.snapshot(peer).output

    assert {:ok, _} = Client.close(client)
    assert await(peer, :finished) =~ "resumed fragment matched"
  end

  test "Proton resumes 15 terminal receipts and one fragment in reverse order on a durable sender" do
    {peer, client, link} = sender!(true)
    tags = for i <- 0..15, do: Value.binary(<<i>>)

    attempts =
      for tag <- tags do
        body = if tag.value == <<15>>, do: :binary.copy("partial", 100), else: tag.value
        {:ok, raw} = Message.encode_sections([{:data, Value.binary(body)}])
        assert {:ok, op} = Client.send_message(client, 1, link, raw, delivery_tag: tag)
        {tag, raw, op}
      end

    for {_, _, op} <- attempts do
      assert_receive {:graviton_mq, ^client, {:operation, ^op, {:unknown, _}}},
                     5_000,
                     PeerProcess.snapshot(peer).output
    end

    assert_receive {:graviton_mq, ^client,
                    {:sender_recovery, 1, ^link, %{resumable: ^tags, unknown: []}}},
                   5_000,
                   PeerProcess.snapshot(peer).output

    operations =
      for {tag, raw, _} <- Enum.reverse(attempts) do
        assert {:ok, op} = Client.resume_message(client, 1, link, tag, raw)
        op
      end

    for op <- operations do
      assert_receive {:graviton_mq, ^client, {:operation, ^op, {:ok, %Outcome.Accepted{}}}},
                     5_000,
                     PeerProcess.snapshot(peer).output
    end

    assert {:ok, _} = Client.close(client)
    assert await(peer, :finished) =~ "16 publications settled"
  end

  defp sender!(durable, window \\ :default) do
    python = System.fetch_env!("GRAVITON_PROTON_PYTHON")
    args = if durable, do: [@peer, "batch"], else: [@peer]
    peer = start_supervised!({PeerProcess, executable: python, args: args})
    port = await(peer, :ready)

    client =
      start_supervised!(
        {Client,
         container_id: "sender",
         host: "127.0.0.1",
         port: port,
         publication_window: window,
         reconnect: [max_attempts: 1, delay: 10]}
      )

    assert_receive {:graviton_mq, ^client, {:connected, "proton-target"}}, 5_000
    assert {:ok, open} = Client.open_session(client, 1)
    assert_receive {:graviton_mq, ^client, {:operation, ^open, {:ok, 1}}}, 5_000

    assert {:ok, attach} =
             Client.attach(client, 1, "resume", :sender,
               address: Value.string("q"),
               resume_timeout: 30,
               durable_terminus: durable
             )

    assert_receive {:graviton_mq, ^client, {:operation, ^attach, {:ok, link}}}, 5_000
    {peer, client, link}
  end

  defp await(peer, stage, remaining \\ 500) do
    %{output: output, exit_status: status} = PeerProcess.snapshot(peer)

    cond do
      stage == :finished and status == 0 ->
        output

      status != nil or remaining == 0 ->
        flunk("Proton peer failed: #{output}")

      stage == :ready and Regex.match?(~r/^ready [0-9]+\n/, output) ->
        [_, port] = Regex.run(~r/^ready ([0-9]+)\n/, output)
        String.to_integer(port)

      true ->
        Process.sleep(10)
        await(peer, stage, remaining - 1)
    end
  end
end
