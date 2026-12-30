# elixir scripts/interop/soak_diagnostics_test.exs
Code.require_file("soak_diagnostics.exs", __DIR__)
ExUnit.start()

defmodule GravitonMQ.Interop.SoakDiagnosticsTest do
  use ExUnit.Case, async: true
  alias GravitonMQ.Interop.SoakDiagnostics, as: Diagnostics
  alias GravitonMQBench.Timeline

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

  defp with_timeline(fun) do
    timeline = Timeline.start()

    try do
      fun.(timeline)
    after
      Timeline.stop(timeline)
    end
  end

  defp timed_status(timeline, amqp_status) do
    Diagnostics.inspect_brokers!(@address, fn -> {:ok, @mqtt} end, amqp_status, timeline)
  end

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

  test "AMQP API and queue errors are recorded once and never converted into successful polls" do
    with_timeline(fn t ->
      timed_status(t, fn -> queues(%{@address => @queue}) end)

      for result <- [
            {:error, :timeout},
            {:error, :not_running},
            queues(%{@address => :unavailable}),
            queues(%{@address => %{storage: :failed}})
          ] do
        assert_raise Diagnostics, fn -> timed_status(t, fn -> result end) end
      end

      assert_raise Diagnostics, fn ->
        Diagnostics.inspect_brokers!(
          @address,
          fn -> {:error, :timeout} end,
          fn ->
            flunk("AMQP should not run after a failed MQTT probe")
          end,
          t
        )
      end

      assert %{
               status_count: 5,
               status_ready: 1,
               status_unavailable: 1,
               status_timeout: 1,
               status_storage_error: 1,
               status_error: 1
             } = Timeline.snapshot(t)
    end)
  end

  test "a missed queue deadline retains a later sync completion, without retrying the probe" do
    with_timeline(fn t ->
      error =
        assert_raise Diagnostics, fn ->
          timed_status(t, fn ->
            send(self(), :called)
            Process.sleep(760)

            Timeline.observe(
              [:graviton_mq, :amqp10, :status_query],
              %{
                duration: System.convert_time_unit(760_000, :microsecond, :native),
                manager_duration: 0,
                submission_duration: 0,
                collection_duration: System.convert_time_unit(760_000, :microsecond, :native),
                queue_wait_duration: System.convert_time_unit(25_000, :microsecond, :native),
                barrier_duration: System.convert_time_unit(735_000, :microsecond, :native),
                queries: 1,
                unresponsive: 1,
                started: 1,
                completed: 0,
                detail: @address
              },
              %{address: @address},
              t
            )

            queues(%{@address => :unresponsive})
          end)
        end

      assert_received :called
      refute_received :called
      assert %{reason: :unresponsive, elapsed_us: elapsed} = Diagnostics.failure(error)
      failed_at = Timeline.now_unix_us(t)

      Timeline.observe(
        [:graviton_mq, :wal, :sync],
        %{
          duration: System.convert_time_unit(800_000, :microsecond, :native),
          wal_sync_duration: System.convert_time_unit(775_000, :microsecond, :native)
        },
        %{mode: :events, status: :ok, private: @address},
        t
      )

      report = Timeline.snapshot(t)
      assert report.status_unresponsive == 1 and report.status_over_750ms == 1
      assert report.status_max_us == elapsed
      assert report.status_query_count == 1
      assert report.status_queue_wait_max_us == 25_000
      assert report.status_barrier_max_us == 735_000
      assert report.status_collection_max_us == 760_000

      assert %{at_unix_us: poll_at, wal_syncs: 0, completed: 0, started: 1, unresponsive: 1} =
               Enum.find(report.events, &(&1.kind == :amqp_status))

      assert %{at_unix_us: sync_at, file_us: 775_000} =
               Enum.find(report.events, &(&1.kind == :wal_sync))

      assert poll_at <= failed_at and failed_at <= sync_at
      refute inspect(report) =~ @address
    end)
  end

  test "malformed counters fail closed and cannot inject private data into the report" do
    with_timeline(fn t ->
      for result <- [
            {:ok, Map.merge(@amqp, %{links: @address, queues: %{@address => :unresponsive}})},
            queues(%{@address => %{@queue | ready: @address}})
          ] do
        error = assert_raise Diagnostics, fn -> timed_status(t, fn -> result end) end
        assert %{reason: :invalid_response} = Diagnostics.failure(error)
        refute inspect(Diagnostics.failure(error)) =~ @address
      end

      report = Timeline.snapshot(t)
      assert report.status_error == 2
      refute inspect(report) =~ @address
    end)
  end
end
