Code.require_file("../../../graviton_mq_client/test/support/peer_process.exs", __DIR__)

defmodule GravitonMQ.AMQP10.DurableResumeProtonTest do
  use ExUnit.Case, async: false
  @moduletag :proton_interop
  @moduletag :tmp_dir
  @moduletag timeout: 60_000

  alias GravitonMQ.Client.Test.PeerProcess

  @peer Path.expand("../support/amqp10_durable_resume_peer.py", __DIR__)

  test "live unsettled tags survive SIGKILL and partial settlement survives a second crash",
       %{tmp_dir: directory} do
    options = [
      name: nil,
      runtime_supervisor_name: nil,
      amqp10: [
        container_id: "durable-resume-broker",
        auth: :anonymous,
        max_recoverable_links: 4,
        queues: ["orders"],
        persistence: [directory: directory, stream_id: "durable-resume"],
        listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
      ]
    ]

    beam = broker_vm!(options)
    peer = child!(System.fetch_env!("GRAVITON_PROTON_PYTHON"), ["-B", @peer, port!(beam)])
    await!(peer, &(&1.output =~ "HELD=3"))

    for {accepted, remaining} <- [{1, 2}, {2, 0}] do
      crash!(beam)
      assert :ok = PeerProcess.restart(beam)
      assert PeerProcess.command(peer, port!(beam) <> "\n")
      await!(peer, &(&1.output =~ "ACCEPTED=#{accepted}"))

      # Receiver-first settlement gets no wire acknowledgement. Wait for
      # retirement before the next crash while the Link is still attached.
      wait_for_queue!(beam, remaining, 1)
    end

    assert PeerProcess.command(peer, "close\n")
    result = await!(peer, &(&1.exit_status == 0))
    assert result.output =~ "PASS resumed=3+2 accepted=1+2"
    wait_for_queue!(beam, 0, 0)
    crash!(beam)

    recovered = start_supervised!({GravitonMQ, options})

    assert {:ok,
            %{
              suspended_links: 0,
              queues: %{"orders" => %{messages: 0, inflight: 0, ready: 0, consumers: 0}}
            }} =
             GravitonMQ.amqp10_status(recovered)
  end

  test "a live Target receipt survives SIGKILL before sender settlement", %{tmp_dir: directory} do
    options = [
      name: nil,
      runtime_supervisor_name: nil,
      amqp10: [
        container_id: "target-crash",
        auth: :anonymous,
        max_recoverable_links: 1,
        queues: ["orders"],
        queue_options: [max_messages: 1],
        persistence: [directory: directory, stream_id: "target-crash"],
        listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
      ]
    ]

    beam = broker_vm!(options)
    sender = Path.expand("../support/amqp10_durable_target_peer.py", __DIR__)
    python = System.fetch_env!("GRAVITON_PROTON_PYTHON")
    peer = child!(python, ["-B", sender, port!(beam), "hold"])
    observed = await!(peer, &(&1.output =~ "ACCEPTED="))

    expected =
      Base.encode16(:crypto.hash(:sha256, <<0, 83, 117, 160, 8, "abcdefgh">>), case: :lower)

    assert observed.output =~ "ACCEPTED=pending #{expected}"
    crash!(beam)
    await!(peer, &(&1.exit_status == 0))

    assert :ok = PeerProcess.restart(beam)
    resumed = child!(python, ["-B", sender, port!(beam), "confirm"])
    await!(resumed, &(&1.exit_status == 0))
    assert PeerProcess.command(beam, "target\n")
    await!(beam, &(&1.output =~ "RETIRED"))
    crash!(beam)
    recovered = start_supervised!({GravitonMQ, options})

    assert {:ok, %{queues: %{"orders" => %{ready: 1, messages: 1, pending_publications: 0}}}} =
             GravitonMQ.amqp10_status(recovered)
  end

  test "a full Target window survives three SIGKILLs and reconciles against an external ledger",
       %{tmp_dir: root} do
    beam =
      broker_vm!(
        name: nil,
        runtime_supervisor_name: nil,
        amqp10: [
          container_id: "publication-window",
          auth: :anonymous,
          max_recoverable_links: 1,
          max_pending_publications_per_link: 16,
          queues: ["orders"],
          queue_options: [max_messages: 16, max_message_bytes: 4096],
          persistence: [directory: Path.join(root, "queue"), stream_id: "crash"],
          listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
        ]
      )

    python = System.fetch_env!("GRAVITON_PROTON_PYTHON")
    script = Path.expand("../support/amqp10_publication_window_peer.py", __DIR__)
    ledger = Path.join(root, "accepted.txt")

    # 15 terminal + one partial, then 5 range-settled, then all retired.
    # A later Attach still offers retired tags in reverse order.
    for {phase, expected} <- [{1, "15 15 1"}, {2, "16 11 0"}, {3, "16 0 0"}] do
      peer = child!(python, ["-B", script, port!(beam), to_string(phase), ledger])
      await!(peer, &(&1.output =~ "HELD=#{phase}"))
      assert PeerProcess.command(beam, "receipts #{expected}\n")
      await!(beam, &(&1.output =~ "RECEIPTS=#{expected}"))
      crash!(beam)
      await!(peer, &(&1.exit_status == 0))
      assert :ok = PeerProcess.restart(beam)
    end

    assert PeerProcess.command(beam, "receipts 16 0 0\n")
    await!(beam, &(&1.output =~ "RECEIPTS=16 0 0"))
    reader = child!(python, ["-B", script, port!(beam), "4", ledger])
    result = await!(reader, &(&1.exit_status == 0))
    assert result.output =~ "VERIFIED=16"
    wait_for_queue!(beam, 0, 0)
  end

  defp broker_vm!(options) do
    script = """
    {:ok, _} = Application.ensure_all_started(:graviton_mq)
    {:ok, broker} = GravitonMQ.start_link(#{inspect(options)})
    {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)
    IO.puts("AMQP_PORT=" <> Integer.to_string(port))

    for command <- IO.stream(:stdio, :line) do
      case String.trim(command) do
        "crash" -> System.cmd("kill", ["-KILL", System.pid()])
        "target" ->
          :ok = Enum.reduce_while(1..500, :timeout, fn _, _ ->
            case GravitonMQ.amqp10_status(broker) do
              {:ok, %{queues: %{"orders" => %{ready: 1, messages: 1, pending_publications: 0}}}} ->
                {:halt, :ok}
              _ ->
                Process.sleep(10)
                {:cont, :timeout}
            end
          end)
          IO.puts("RETIRED")
        command ->
          {target, marker, expected} = case command do
            "queue " <> expected ->
              [count, consumers] = Enum.map(String.split(expected), &String.to_integer/1)
              {%{messages: count, inflight: count, ready: 0, consumers: consumers}, "QUEUE=", expected}
            "receipts " <> expected ->
              [count, accepted, partial] = Enum.map(String.split(expected), &String.to_integer/1)
              {%{messages: count, ready: count, accepted_publications: accepted,
                 partial_publications: partial, pending_publications: accepted + partial}, "RECEIPTS=", expected}
          end
          :ok = Enum.reduce_while(1..500, :timeout, fn _, _ ->
            case GravitonMQ.amqp10_status(broker) do
              {:ok, %{queues: %{"orders" => queue}}} when is_map(queue) ->
                if Map.take(queue, Map.keys(target)) == target do
                  {:halt, :ok}
                else
                  Process.sleep(10)
                  {:cont, :timeout}
                end
            end
          end)
          IO.puts(marker <> expected)
      end
    end
    """

    dependencies = ~w(graviton_mq_core graviton_mq_storage graviton_mq_amqp10 graviton_mq_mqtt
                      graviton_mq_runtime graviton_mq telemetry ex_ssl hell)a

    paths =
      Enum.flat_map(dependencies, fn app ->
        ["-pa", Path.join(List.to_string(:code.lib_dir(app)), "ebin")]
      end)

    child!(System.find_executable("elixir"), paths ++ ["--erl", "+S 2:2", "-e", script])
  end

  defp child!(executable, args),
    do: start_supervised!({PeerProcess, executable: executable, args: args}, id: make_ref())

  defp port!(beam) do
    result = await!(beam, &Regex.match?(~r/AMQP_PORT=\d+\n/, &1.output))
    [_, port] = Regex.run(~r/AMQP_PORT=(\d+)/, result.output)
    port
  end

  defp wait_for_queue!(beam, messages, consumers) do
    expected = "#{messages} #{consumers}"
    assert PeerProcess.command(beam, "queue #{expected}\n")
    await!(beam, &(&1.output =~ "QUEUE=#{expected}"))
  end

  defp crash!(beam) do
    assert PeerProcess.command(beam, "crash\n")
    await!(beam, &(&1.exit_status == 137))
  end

  defp await!(child, predicate, attempts \\ 1000) do
    snapshot = PeerProcess.snapshot(child)

    cond do
      predicate.(snapshot) ->
        snapshot

      snapshot.exit_status != nil or attempts == 0 ->
        flunk("Unexpected child process state: #{inspect(snapshot)}")

      true ->
        Process.sleep(10)
        await!(child, predicate, attempts - 1)
    end
  end
end
