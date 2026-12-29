# elixir scripts/interop/soak_diagnostics_test.exs
Code.require_file("soak_diagnostics.exs", __DIR__)
ExUnit.start()

defmodule GravitonMQ.Interop.SoakDiagnosticsTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Interop.SoakDiagnostics, as: Diagnostics

  @address "private-routing-key"
  @mqtt %{
    connections: 1,
    sessions: 1,
    pending_deliveries: 1,
    prepared: 0,
    retained: 0,
    storage: :ready,
    listeners: [],
    private: @address
  }
  @amqp %{
    connections: 1,
    links: 2,
    operations: 3,
    queue_fences: 1,
    queue_requests: 2,
    listeners: [],
    private: @address
  }
  @queue %{messages: 1, ready: 0, inflight: 1, bytes: 512, storage: :ready, private: @address}

  defp status(mqtt, amqp) do
    Diagnostics.inspect_brokers!(@address, fn -> mqtt end, fn -> amqp end)
  end

  defp queues(entries), do: {:ok, Map.put(@amqp, :queues, entries)}

  test "successful samples expose only counters and both timings" do
    {sample, [], []} = status({:ok, @mqtt}, queues(%{@address => @queue}))
    assert sample.mqtt.pending_deliveries == 1
    assert sample.amqp.queue == %{messages: 1, ready: 0, inflight: 1, bytes: 512}
    assert sample.status_us.amqp >= 0 and sample.status_us.mqtt >= 0
    refute inspect(sample) =~ @address
  end

  test "queue failures abort on the first call with manager counters and no address" do
    for {queues, reason} <- [
          {%{@address => :unresponsive}, :unresponsive},
          {%{@address => :unavailable}, :unavailable},
          {%{@address => %{storage: :failed}}, :storage_error},
          {%{@address => @address}, :invalid_response},
          {%{}, :missing}
        ] do
      error =
        assert_raise Diagnostics, fn ->
          Diagnostics.inspect_brokers!(@address, fn -> {:ok, @mqtt} end, fn ->
            send(self(), :called)
            queues(queues)
          end)
        end

      assert_received :called
      refute_received :called
      report = Diagnostics.failure(error)

      assert %{
               source: :amqp_queue,
               reason: ^reason,
               manager: %{queue_fences: 1, queue_requests: 2}
             } = report

      assert is_integer(report.elapsed_us)
      refute inspect(report) =~ @address
    end
  end

  test "status timeout, stopped broker and storage failures are distinct" do
    for reason <- [:not_running, :timeout] do
      mqtt = assert_raise Diagnostics, fn -> status({:error, reason}, :unused) end
      assert %{source: :mqtt_status, reason: ^reason} = Diagnostics.failure(mqtt)

      amqp = assert_raise Diagnostics, fn -> status({:ok, @mqtt}, {:error, reason}) end
      assert %{source: :amqp_status, reason: ^reason} = Diagnostics.failure(amqp)
    end

    storage =
      assert_raise Diagnostics, fn -> status({:ok, %{@mqtt | storage: :failed}}, :unused) end

    assert %{source: :mqtt_status, reason: :storage_error} = Diagnostics.failure(storage)
  end

  test "unexpected API results and exception text stay out of summaries" do
    error = assert_raise Diagnostics, fn -> status({:error, @address}, :unused) end
    assert %{reason: :invalid_response} = Diagnostics.failure(error)
    refute inspect(Diagnostics.failure(error)) =~ @address

    assert %{source: :driver, reason: :exception} ==
             Diagnostics.failure(RuntimeError.exception(@address))

    assert %{source: :check, reason: :mismatch} ==
             Diagnostics.failure(%MatchError{term: @address})
  end
end
