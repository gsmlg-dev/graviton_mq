defmodule GravitonMQ.AMQP10.ResumeProtonTest do
  use ExUnit.Case, async: false

  @moduletag :proton_interop
  @moduletag timeout: 30_000

  setup do
    broker =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         amqp10: [
           container_id: "resume-#{System.unique_integer([:positive])}",
           auth: :anonymous,
           max_recoverable_links: 2,
           queues: ["orders"],
           listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
         ]}
      )

    assert {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)

    %{broker: broker, port: Integer.to_string(port)}
  end

  test "a new Proton peer resumes an unsettled broker delivery only after fresh credit", ctx do
    resume_after(ctx, "drop")
  end

  test "End with an unsettled transfer preserves the connection and permits recovery", ctx do
    resume_after(ctx, "end")
  end

  test "Proton replaces the Session on the same TCP connection and grants fresh credit",
       %{broker: broker, port: port} do
    assert peer([port, "replace"]) == "PASS resumed=1 accepted=1"
    await_disconnected(broker, 0, 0)
  end

  test "Proton requests a suffix on a new Session and verifies the original encoded message",
       %{broker: broker, port: port} do
    assert peer([port, "offset"]) == "PASS resumed=1 accepted=1 offset=3"
    await_disconnected(broker, 0, 0)
  end

  test "closed Detach with an unsettled transfer preserves the connection and releases the claim",
       %{broker: broker, port: port} do
    assert peer([port, "detach"]) =~ ~r/^[0-9a-f]+$/
    await_disconnected(broker, 0, 1)
  end

  test "a Proton sender resumes a partial publication and settlement removes its tag", %{
    broker: broker,
    port: port
  } do
    {output, status} =
      System.cmd(
        System.fetch_env!("GRAVITON_PROTON_PYTHON"),
        [Path.expand("../support/amqp10_target_peer.py", __DIR__), port],
        stderr_to_stdout: true
      )

    assert status == 0, output
    assert String.trim(output) == "PASS target offset=7 accepted=1"
    await_disconnected(broker, 0, 1)
  end

  defp resume_after(%{broker: broker, port: port}, mode) do
    # The second process has no shared connection, session or link object.
    tag = peer([port, mode])
    assert tag =~ ~r/^[0-9a-f]+$/
    await_disconnected(broker, 1, 0)

    assert peer([port, "resume", tag]) == "PASS resumed=1 accepted=1"
    await_disconnected(broker, 0, 0)
  end

  defp peer(args) do
    {output, status} =
      System.cmd(
        System.fetch_env!("GRAVITON_PROTON_PYTHON"),
        [Path.expand("../support/amqp10_resume_peer.py", __DIR__) | args],
        stderr_to_stdout: true
      )

    assert status == 0, output
    String.trim(output)
  end

  defp await_disconnected(broker, count, ready, retries \\ 200) do
    messages = count + ready
    status = GravitonMQ.amqp10_status(broker)

    case status do
      {:ok,
       %{
         connections: 0,
         suspended_links: ^count,
         queues: %{
           "orders" => %{messages: ^messages, inflight: ^count, ready: ^ready, consumers: ^count}
         }
       }} ->
        :ok

      _ when retries > 0 ->
        Process.sleep(10)
        await_disconnected(broker, count, ready, retries - 1)

      _ ->
        flunk(
          "expected #{count} suspended link(s) and #{ready} ready message(s), got #{inspect(status)}"
        )
    end
  end
end
