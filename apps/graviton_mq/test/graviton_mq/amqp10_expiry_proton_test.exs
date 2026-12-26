defmodule GravitonMQ.AMQP10.ExpiryProtonTest do
  use ExUnit.Case, async: false

  @moduletag :proton_interop
  @moduletag timeout: 30_000

  test "Proton observes expiry, reduced TTL and unchanged absolute expiry over TCP" do
    broker =
      start_supervised!(
        {GravitonMQ,
         name: nil,
         runtime_supervisor_name: nil,
         amqp10: [
           container_id: "expiry-#{System.unique_integer([:positive])}",
           auth: :anonymous,
           queues: ["expiry"],
           endpoint_options: [max_frame_size: 512],
           listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 0]]
         ]}
      )

    assert {:ok, %{listeners: [%{port: port}]}} = GravitonMQ.amqp10_status(broker)

    {output, status} =
      System.cmd(
        System.fetch_env!("GRAVITON_PROTON_PYTHON"),
        [Path.expand("../support/amqp10_expiry_peer.py", __DIR__), "amqp://127.0.0.1:#{port}"],
        stderr_to_stdout: true
      )

    assert status == 0, output
    assert output =~ "PASS accepted=7 expired=4 delivered=3"

    assert {:ok, %{queues: %{"expiry" => %{messages: 0, inflight: 0}}}} =
             GravitonMQ.amqp10_status(broker)
  end
end
