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
    python = System.fetch_env!("GRAVITON_PROTON_PYTHON")
    peer = start_supervised!({PeerProcess, executable: python, args: [@peer]})
    port = await(peer, :ready)

    client =
      start_supervised!(
        {Client,
         container_id: "sender",
         host: "127.0.0.1",
         port: port,
         reconnect: [max_attempts: 1, delay: 10]}
      )

    assert_receive {:graviton_mq, ^client, {:connected, "proton-target"}}, 5_000
    assert {:ok, open} = Client.open_session(client, 1)
    assert_receive {:graviton_mq, ^client, {:operation, ^open, {:ok, 1}}}, 5_000

    assert {:ok, attach} =
             Client.attach(client, 1, "resume", :sender,
               address: Value.string("q"),
               resume_timeout: 30
             )

    assert_receive {:graviton_mq, ^client, {:operation, ^attach, {:ok, link}}}, 5_000
    tag = Value.binary("tag-one")
    body = :binary.copy("0123456789", 128)
    {:ok, raw} = Message.encode_sections([{:data, Value.binary(body)}])
    assert {:ok, original} = Client.send_message(client, 1, link, raw, delivery_tag: tag)
    assert_receive {:graviton_mq, ^client, {:operation, ^original, {:unknown, _}}}, 5_000

    assert_receive {:graviton_mq, ^client,
                    {:sender_recovery, 1, ^link, %{resumable: [^tag], unknown: []}}},
                   5_000,
                   PeerProcess.snapshot(peer).output

    assert {:ok, replay} = Client.resume_message(client, 1, link, tag, raw)

    assert_receive {:graviton_mq, ^client, {:operation, ^replay, {:ok, %Outcome.Accepted{}}}},
                   5_000,
                   PeerProcess.snapshot(peer).output

    assert {:ok, _} = Client.close(client)
    assert await(peer, :finished) =~ "resumed fragment matched"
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
