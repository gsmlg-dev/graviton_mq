# mix run --no-start scripts/bench/fairness_test.exs
Code.require_file("publications.exs", __DIR__)
{:ok, _} = Application.ensure_all_started(:telemetry)
ExUnit.start()

defmodule GravitonMQBench.FairnessTest do
  use ExUnit.Case
  alias GravitonMQ.AMQP10.Outcome
  alias GravitonMQBench.{Fairness, Histogram, Observation, Publications, Timeline, TransferTiming}
  alias GravitonMQBench.Publications.PublicationFailure

  test "publisher failures retain definitive outcomes across peer detach" do
    for {outcome, category} <- [
          {%Outcome.Released{}, :released},
          {%Outcome.Rejected{}, :rejected},
          {%Outcome.Modified{}, :modified}
        ] do
      result = {:error, {:outcome_known, outcome, {:peer_detach, nil}}}
      assert Observation.publication_category(result) == category
      assert Observation.publication_category({:ok, outcome}) == category
    end

    assert Observation.publication_category({:unknown, :timeout}) == :unknown
    result = {:error, {:outcome_known, %Outcome.Accepted{}, :timeout}}
    assert Observation.publication_category(result) == :publication_error
  end

  test "status delay and unresponsive responses are separate measurements" do
    t = Timeline.start()
    assert Observation.poll(0, fn -> flunk("disabled") end) == nil
    Timeline.status(t, 750_000, :ready)
    Timeline.status(t, 750_001, :ready)
    assert Timeline.snapshot(t).status_over_750ms == 1

    for value <- [:unresponsive, :unavailable, %{storage: :failed}] do
      reply = {:ok, %{queues: %{"sensitive-address" => value}}}
      assert Observation.status(t, "sensitive-address", fn -> reply end) == reply
    end

    for reason <- [:timeout, :not_running] do
      reply = {:error, reason}
      assert Observation.status(t, "sensitive-address", fn -> reply end) == reply
    end

    summary = Timeline.snapshot(t)
    assert summary.status_count == 7
    assert summary.status_ready == 2
    assert summary.status_max_us >= 750_001
    assert summary.status_over_750ms >= 1
    assert summary.status_timeout == 1
    assert summary.status_error == 1
    assert summary.status_storage_error == 1
    assert summary.status_unresponsive == 1
    assert summary.status_unavailable == 1
    assert summary.status_periodic_count == 0
    assert summary.status_query_count == 0
    refute Map.has_key?(summary, :status_manager_max_us)
    refute inspect(summary) =~ "sensitive-address"
    assert :ok = Timeline.stop(t)
    refute Process.alive?(t.timer)
    assert :undefined == :ets.info(t.table)
  end

  defp query(wait) do
    native = fn n -> System.convert_time_unit(n, :microsecond, :native) end

    %{
      duration: native.(wait + 90),
      manager_duration: native.(10),
      submission_duration: native.(20),
      collection_duration: native.(wait + 60),
      queue_wait_duration: native.(wait),
      barrier_duration: native.(50),
      queries: 1,
      started: 1,
      completed: 1,
      unresponsive: 0,
      detail: "private"
    }
  end

  test "per-call query phases, foreground and periodic probes remain separate" do
    t = Timeline.start()
    Observation.start(t)
    on_exit(fn -> :telemetry.detach(Observation) end)
    event = [:graviton_mq, :amqp10, :status_query]
    owner = self()

    poller =
      Task.async(fn ->
        Observation.status(
          t,
          "private",
          fn ->
            :telemetry.execute(event, %{query(350) | unresponsive: 1, completed: 0}, %{})
            send(owner, :measured)

            receive do
              :continue -> {:ok, %{queues: %{"private" => :unresponsive}}}
            end
          end,
          :periodic
        )
      end)

    assert_receive :measured, 1_000
    :telemetry.execute(event, query(999), %{})

    Observation.status(t, "private", fn ->
      :telemetry.execute(event, query(25), %{address: "private"})

      for mode <- [:events, :opaque] do
        :telemetry.execute([:graviton_mq, :wal, :sync], %{duration: 0, requests: 1}, %{
          mode: mode,
          status: :ok
        })
      end

      {:error, :timeout}
    end)

    send(poller.pid, :continue)
    Task.await(poller)

    Observation.status(t, "private", fn ->
      :telemetry.execute(event, %{query(1) | completed: "private"}, %{})
      {:error, :not_running}
    end)

    report = Timeline.snapshot(t)
    assert report.status_periodic_count == 1
    assert report.status_count == 3 and report.status_query_count == 2
    assert report.status_manager_max_us == 10 and report.status_submission_max_us == 20
    assert report.status_collection_max_us == 410 and report.status_queue_wait_max_us == 350
    assert report.status_barrier_max_us == 50
    samples = Map.new(for %{kind: :amqp_status} = e <- report.events, do: {e.status, e})

    assert %{source: :periodic, unresponsive: 1, completed: 0, queue_wait_us: 350, wal_syncs: 1} =
             samples.unresponsive

    assert %{
             source: :foreground,
             unresponsive: 0,
             completed: 1,
             queue_wait_us: 25,
             query_us: 115,
             wal_syncs: 1
           } = samples.timeout

    refute Map.has_key?(samples.error, :query_us)
    refute inspect(report) =~ "private"
    Timeline.stop(t)
  end

  test "concurrent status counters stay coherent and history fits the broker line" do
    t = Timeline.start()
    event = [:graviton_mq, :amqp10, :status_query]

    for _ <- 1..4 do
      Task.async(fn ->
        for n <- 1..50 do
          {_, _, fields} =
            Timeline.measure_status(t, fn -> Timeline.observe(event, query(n), %{}, t) end)

          Timeline.status(t, 750_001, :unresponsive, fields, :periodic)
          counts = Timeline.snapshot(t)
          assert counts.status_count == counts.status_query_count
          assert counts.status_count == counts.status_periodic_count
          assert counts.status_count == counts.status_over_750ms
          assert counts.status_count == counts.status_unresponsive
        end
      end)
    end
    |> Task.await_many(10_000)

    assert Timeline.snapshot(t).status_count == 200
    assert Timeline.snapshot(t).status_queue_wait_max_us == 50
    # Fill each WAL operation, error ring, queue deadline ring and status
    # slot. Advance time synthetically through the last 24 s of a one-hour run.
    for s <- 3_570..3_600 do
      sample = %{t | origin: t.origin - s * 1_000_000}
      d = System.convert_time_unit(9_999_999 - s, :microsecond, :native)

      {_, _, fields} =
        Timeline.measure_status(sample, fn ->
          Timeline.observe(event, query(5_000_000), %{}, sample)
        end)

      Timeline.status(sample, 8_000_000 - s, :unresponsive, fields, :periodic)
      Timeline.status(sample, 7_000_000 - s, :unresponsive, fields)

      for op <- [:queue_deadline, :publication_recalled, :publication_abandoned] do
        Timeline.observe(
          [:graviton_mq, :amqp10, :stage],
          %{duration: d},
          %{operation: op},
          sample
        )
      end

      for mode <- [:opaque, :events], op <- [:append, :compact, :sync] do
        m =
          if op == :sync do
            %{
              duration: d,
              wal_sync_duration: d,
              queue_duration: d,
              checkpoint_sync_duration: d,
              directory_sync_duration: d
            }
          else
            %{duration: d}
          end

        Timeline.observe([:graviton_mq, :wal, op], m, %{mode: mode, status: :ok}, sample)

        Timeline.observe(
          [:graviton_mq, :wal, op],
          %{duration: d - 1},
          %{mode: mode, status: :unknown_outcome},
          sample
        )
      end
    end

    summary = Timeline.snapshot(%{t | origin: t.origin - 3_600_000_000})
    assert Enum.count(summary.events, &(&1.kind == :amqp_status)) <= 24 + 1 + 8
    # Leave space for heartbeats and non-timeline summary fields.
    assert IO.iodata_length(:json.encode(summary)) < 52_000
    Timeline.stop(t)
  end

  test "observations correlate WAL stages with deadlines without labels from the peer" do
    t = Timeline.start()
    table = Observation.start(t)
    on_exit(fn -> :telemetry.detach(Observation) end)
    native = fn n -> System.convert_time_unit(n, :microsecond, :native) end
    event = [:graviton_mq, :wal, :sync]

    :telemetry.execute(
      event,
      %{
        duration: native.(500_000),
        requests: 1,
        queue_duration: native.(20),
        wal_sync_duration: native.(300_000),
        checkpoint_sync_duration: native.(120_000),
        directory_sync_duration: native.(80_000)
      },
      %{mode: :events, status: :ok, address: "never-copy"}
    )

    Timeline.observe(
      event,
      %{duration: 0, queue_duration: "never-copy"},
      %{
        mode: :opaque,
        status: :unknown_outcome,
        detail: "never-copy"
      },
      t
    )

    for op <- [:queue_deadline, :publication_recalled, :publication_abandoned], n <- 1..22 do
      :telemetry.execute([:graviton_mq, :amqp10, :stage], %{duration: native.(n), count: 1}, %{
        operation: op,
        address: "never-copy"
      })
    end

    events = Timeline.snapshot(t).events
    assert events == Enum.sort_by(events, & &1.at_unix_us)

    assert Enum.any?(
             events,
             &match?(
               %{
                 kind: :wal_sync,
                 mode: :events,
                 status: :ok,
                 wait_us: 20,
                 duration_us: 500_000,
                 file_us: 300_000,
                 checkpoint_us: 120_000,
                 directory_us: 80_000
               },
               &1
             )
           )

    assert Enum.any?(
             events,
             &match?(%{kind: :wal_sync, mode: :opaque, status: :unknown_outcome}, &1)
           )

    assert Observation.snapshot(table)["queue_deadline_us"].count == 22

    for op <- [:queue_deadline, :publication_recalled, :publication_abandoned] do
      assert for(%{kind: ^op, duration_us: d} <- events, do: d) == Enum.to_list(15..22)
    end

    refute IO.iodata_to_binary(:json.encode(events)) =~ "never-copy"
    Timeline.stop(t)
  end

  test "WAL peaks survive expiry while time buckets and error samples stay bounded" do
    t = Timeline.start()
    event = [:graviton_mq, :wal, :sync]
    native = fn n -> System.convert_time_unit(n, :microsecond, :native) end
    meta = %{mode: :events, status: :ok}

    # Advance the bucket index without sleeping or changing the host clock.
    for s <- 0..60 do
      sample = %{t | origin: t.origin - s * 1_000_000}
      Timeline.observe(event, %{duration: native.(1000 - s)}, meta, sample)
      Timeline.observe(event, %{duration: native.(s)}, %{meta | status: :error}, sample)
    end

    current = Timeline.snapshot(%{t | origin: t.origin - 60_000_000})
    assert Enum.count(current.events, &(&1.kind == :wal_sync)) <= 24 + 1 + 8
    summary = Timeline.snapshot(%{t | origin: t.origin - 100_000_000})
    rows = for %{kind: :wal_sync} = row <- summary.events, do: row
    assert for(%{status: :ok, duration_us: n} <- rows, do: n) == [1000]
    assert for(%{status: :error, duration_us: n} <- rows, do: n) == Enum.to_list(53..60)
    Timeline.stop(t)
  end

  test "a single observer routes first Transfers by client PID and detaches after the run" do
    event = [:graviton_mq, :amqp10, :client_transfer]

    emit = fn ->
      time = System.convert_time_unit(-123, :microsecond, :native)
      :telemetry.execute(event, %{monotonic_time: time, count: 1}, %{})
    end

    TransferTiming.with_observer("0.10.0", fn table ->
      emit.()
      refute_received {:bench_transfer, _, _}

      client =
        spawn_link(fn ->
          receive do
            :emit -> emit.()
          end
        end)

      TransferTiming.register(table, client)
      TransferTiming.register(table, self())
      assert length(:telemetry.list_handlers(event)) == 1
      send(client, :emit)
      assert_receive {:bench_transfer, ^client, -123}
      refute_received {:bench_transfer, _, _}
    end)

    assert :telemetry.list_handlers(event) == []

    for version <- ["0.8.0", "0.9.0"] do
      TransferTiming.with_observer(version, fn table ->
        timing = TransferTiming.register(table, self())
        assert is_nil(timing)
        assert TransferTiming.summary([%{timing: timing}]) == %{}
      end)
    end
  end

  test "FIFO Transfers and reverse outcomes split only measured starts through drain" do
    TransferTiming.with_observer("0.10.0", fn table ->
      timing =
        table
        |> TransferTiming.register(self())
        |> TransferTiming.enqueue(:warmup)
        |> TransferTiming.enqueue(:first)
        |> TransferTiming.enqueue(:second)
        |> TransferTiming.transfer(15)
        |> TransferTiming.transfer(18)
        |> TransferTiming.transfer(20)
        |> TransferTiming.complete(:second, 14, 29, 10)
        |> TransferTiming.complete(:first, 10, 50, 10)
        |> TransferTiming.complete(:warmup, 8, 80, 10)

      assert timing.pre == %{6 => 1, 8 => 1}
      assert timing.post == %{9 => 1, 32 => 1}
      assert_raise RuntimeError, ~r/unexpected/, fn -> TransferTiming.transfer(timing, 81) end

      for t <- [nil, 9, 16] do
        queued = TransferTiming.enqueue(timing, :next)
        sent = if t, do: TransferTiming.transfer(queued, t), else: queued

        assert_raise RuntimeError, ~r/timestamp/, fn ->
          TransferTiming.complete(sent, :next, 10, 15, 10)
        end
      end

      for invalid <- [%{timing | post: %{}}, TransferTiming.enqueue(timing, :extra)] do
        assert_raise RuntimeError, ~r/Transfer samples/, fn ->
          TransferTiming.summary([%{timing: invalid, index: 0, offered: 2}])
        end
      end
    end)
  end

  test "sender count, durability and per-Link publication window are bounded" do
    assert %{ns: [64], durable_target: false, publish_window: 1} = Fairness.options([])

    opts = [publishers: 1, durable_target: true, publish_window: 16]
    assert %{ns: [1], durable_target: true, publish_window: 16} = Fairness.options(opts)

    for n <- [0, 65],
        do:
          assert_raise(RuntimeError, ~r/--publishers/, fn -> Fairness.options(publishers: n) end)

    for n <- [0, 17] do
      assert_raise RuntimeError, ~r/--publish-window/, fn ->
        Fairness.options(durable_target: true, publish_window: n)
      end
    end

    assert_raise RuntimeError, ~r/requires --durable-target/, fn ->
      Fairness.options(publish_window: 2)
    end
  end

  test "the durable publication timeout is finite and opt-in" do
    assert Fairness.options(durable_target: true).publish_timeout_ms == 60_000

    assert Fairness.options(durable_target: true, publish_timeout: 180).publish_timeout_ms ==
             180_000

    for opts <- [
          [publish_timeout: 180],
          [durable_target: true, publish_timeout: 0],
          [durable_target: true, publish_timeout: 3601]
        ] do
      assert_raise RuntimeError, ~r/--publish-timeout/, fn -> Fairness.options(opts) end
    end
  end

  test "only a positive durable sync delay installs a hook and only WAL file sync waits" do
    assert Fairness.options(durable_target: true).sync_delay_ms == 0
    assert Observation.sync_delay_options(nil, 0) == []

    for opts <- [
          [sync_delay_ms: 1],
          [durable_target: true, sync_delay_ms: -1],
          [durable_target: true, sync_delay_ms: 1001]
        ] do
      assert_raise RuntimeError, ~r/--sync-delay-ms/, fn -> Fairness.options(opts) end
    end

    table = Observation.start()
    on_exit(fn -> :telemetry.detach(Observation) end)
    opts = Fairness.options(durable_target: true, sync_delay_ms: 2)
    [fault_injector: inject] = Observation.sync_delay_options(table, opts.sync_delay_ms)

    for op <- [:append_write, :checkpoint_sync, :checkpoint_write, :directory_sync],
        do: assert(inject.(op, 0) == :ok)

    assert Observation.snapshot(table) == %{}
    assert inject.(:wal_sync, 0) == :ok
    assert %{"injected_sync_us" => %{count: 1, p50: elapsed}} = Observation.snapshot(table)
    assert elapsed > 0
  end

  test "append totals use exact records and write calls even above 127" do
    table = Observation.start()
    on_exit(fn -> :telemetry.detach(Observation) end)
    event = [:graviton_mq, :wal, :append]
    :telemetry.execute(event, %{duration: 0, records: 128, write_calls: 128}, %{status: :ok})
    :telemetry.execute(event, %{duration: 0, records: 1024, write_calls: 1}, %{status: :ok})
    metrics = Observation.snapshot(table)
    assert %{total: 1152, count: 2, p50: 128} = metrics.append_records
    assert %{total: 129, count: 2, max: 128} = metrics.append_write_calls
  end

  test "receipt drain requires all attached publishers, zero receipts and two complete counts" do
    opts = Fairness.options(publishers: 1, durable_target: true, publish_window: 16)

    queue = %{
      "messages" => 0,
      "inflight" => 0,
      "storage" => "ready",
      "publishers" => 1,
      "pending_publications" => 0
    }

    status = %{"suspended_links" => 0, "queue" => queue}
    assert Fairness.drained?(opts, status)
    refute Fairness.drained?(opts, %{status | "suspended_links" => 1})

    refute Fairness.drained?(opts, %{
             status
             | "queue" => Map.delete(queue, "pending_publications")
           })

    for {field, value} <- [
          {"publishers", 0},
          {"pending_publications", 1},
          {"inflight", 1},
          {"messages", 1},
          {"storage", "failed"}
        ] do
      refute Fairness.drained?(opts, put_in(status, ["queue", field], value))
    end

    metrics = %{
      "publication_settle_us" => %{"count" => 100},
      "publication_retire_us" => %{"count" => 100}
    }

    assert :ok = Fairness.verify_receipts(opts, "0.9.0", 100, metrics)

    for op <- Map.keys(metrics), count <- [99, 101] do
      assert {:error, _} =
               Fairness.verify_receipts(opts, "0.9.0", 100, put_in(metrics, [op, "count"], count))
    end

    assert {:error, _} = Fairness.verify_receipts(opts, "0.9.0", 100, %{})
    assert {:error, _} = Fairness.verify_receipts(opts, "0.8.0", 100, %{})
    assert :ok = Fairness.verify_receipts(%{opts | publish_window: 1}, "0.8.0", 100, %{})
  end

  test "drain accounts for overlapping sender and receiver tails only once" do
    for {accepted, arrived} <- [{100, 300}, {300, 100}, {0, 0}, {300, 300}] do
      stages =
        Fairness.drain(
          [%{arrival_tail_us: arrived}, %{arrival_tail_us: 0}],
          [%{accept_tail_us: 0}, %{accept_tail_us: accepted}],
          500
        )

      assert stages.last_arrival_us == arrived
      assert stages.last_accept_us == accepted
      assert stages.arrival_after_accept_us == max(0, arrived - accepted)

      assert stages.last_accept_us + stages.arrival_after_accept_us + stages.settle_and_poll_us ==
               500
    end
  end

  test "ordered prefixes collapse after interleaved receivers fill a gap" do
    ledger = Enum.reduce([{1, 3}, {0, 1}, {1, 2}, {1, 1}], %{}, &Fairness.track(&2, &1, 2))
    assert :ok = Fairness.verify(%{0 => 1, 1 => 3}, ledger)
    assert {3, pending} = ledger[1]
    assert MapSet.size(pending) == 0
    assert_raise RuntimeError, ~r/duplicate/, fn -> Fairness.track(ledger, {1, 2}, 2) end
  end

  test "a duplicate above the gap, loss and unexpected sequences cannot cancel out" do
    ledger = Fairness.track(%{}, {0, 2}, 1)
    assert_raise RuntimeError, ~r/duplicate/, fn -> Fairness.track(ledger, {0, 2}, 1) end
    assert_raise RuntimeError, ~r/contiguous 0/, fn -> Fairness.verify(%{0 => 1}, ledger) end
    assert_raise RuntimeError, ~r/unexpected/, fn -> Fairness.track(ledger, {1, 1}, 1) end
    assert_raise RuntimeError, ~r/unexpected/, fn -> Fairness.track(ledger, {0, 0}, 1) end
    assert_raise RuntimeError, ~r/contiguous 0/, fn -> Fairness.verify(%{0 => 1}, %{}) end
  end

  test "histograms report nearest ranks as bounded upper estimates" do
    for value <- 0..10_000 do
      bound = Histogram.upper(value)
      assert value <= bound and bound <= value * (1 + 1 / 64)
      if value < 128, do: assert(value == bound)
    end

    bin = Enum.reduce(1..100, %{}, &Histogram.add(&2, &1))

    assert %{count: 200, p50: 50, p95: 95, p99: 99, p999: 100, max: 100} =
             Histogram.summary(Histogram.merge(bin, bin))

    refute Histogram.summary(%{})
  end

  test "warmup, delivery, drain and longest silent interval use the correct boundaries" do
    state = %{
      parent: self(),
      index: 1,
      slow_ms: 0,
      window_start: 10,
      window_end: 20,
      total: 0,
      arrival_tail_us: 0,
      completed: 0,
      completed_before_end: 0,
      in_window: 0,
      unique_before_end: 0,
      last: 10,
      max_gap: 0,
      e2e: %{}
    }

    row =
      state
      |> Fairness.arrived({0, 1}, 1, 2)
      |> Fairness.completed(5)
      |> Fairness.arrived({0, 2}, 9, 10)
      |> Fairness.completed(11)
      |> Fairness.arrived({0, 3}, 10, 13)
      |> Fairness.arrived({0, 4}, 19, 20)
      |> Fairness.completed(20)
      |> Fairness.report()

    assert row.max_gap_us == 7
    assert row.total == 4
    assert row.in_window == 2
    assert row.unique_before_end == 3
    assert row.completed == 1 and row.completed_before_end == 2
    slow = %{row | index: 0, slow_ms: 200}
    drain = Fairness.drain([row, slow], [%{accept_tail_us: 0}], 100)
    assert drain.slow_inflight_at_cutoff == 1
    assert drain.slow_arrivals_after_cutoff == 1
    assert Histogram.summary(row.e2e).count == 2
    assert Fairness.jain([5, 5]) == 1.0
    assert Fairness.jain([5, 0]) == 0.5
    assert Fairness.jain([0, 0]) == nil
  end

  defp sender(index, count, offered) do
    %{
      index: index,
      count: count,
      offered: offered,
      samples: %{},
      measured: 0,
      window_start: 10,
      window_end: 1010,
      last: 10,
      max_gap: 0,
      occupancy_us: 0,
      latency_us: 0,
      completed_after_window: 0,
      accept_tail_us: 0
    }
  end

  test "adaptive mode is opt-in for durable senders" do
    refute Fairness.options(durable_target: true).adaptive
    assert Fairness.options(durable_target: true, adaptive: true).adaptive
    assert_raise RuntimeError, ~r/--adaptive/, fn -> Fairness.options(adaptive: true) end
  end

  defp run_publisher(publish, opts, table) do
    Process.put(:time, 1)
    state = Map.merge(sender(0, 0, 0), %{publish: publish, padding: <<>>})
    Publications.run(state, self(), opts, table, fn -> Process.get(:time) end)
  end

  defp accepted(ref),
    do: send(self(), {:graviton_mq, self(), {:operation, ref, {:ok, %Outcome.Accepted{}}}})

  test "backpressure retries a single immutable offer only on completion, even past cutoff" do
    publish = fn payload, seq ->
      send(self(), {:encoded, seq})
      tag = make_ref()

      fn timeout ->
        send(self(), {:attempt, seq, payload, tag, timeout})

        case {seq, Process.get(:time)} do
          {1, 1} ->
            send(self(), {:bench_transfer, self(), 18})
            Process.put(:time, 20)
            {:ok, :first}

          {2, 20} ->
            send(self(), {:bench_transfer, self(), 25})
            Process.put(:time, 50)
            {:ok, :second}

          {3, 50} ->
            accepted(:second)
            Process.put(:time, 500)
            {:error, :backpressure}

          {3, 500} ->
            refute_received {:graviton_mq, _, _}
            accepted(:first)
            Process.put(:time, 2550)
            {:error, :backpressure}

          {3, 2550} ->
            refute_received {:graviton_mq, _, _}
            send(self(), {:bench_transfer, self(), 2552})
            accepted(:third)
            Process.put(:time, 2600)
            {:ok, :third}
        end
      end
    end

    opts = %{adaptive: true, publish_window: 4, publish_timeout_ms: 5}
    result = TransferTiming.with_observer("0.16.0", &run_publisher(publish, opts, &1))
    assert result.count == 3 and result.offered == 2 and result.measured == 1
    assert result.completed_after_window == 2
    assert_received {:encoded, 3}
    refute_received {:encoded, 3}
    payload = <<0::16, 3::32, 50::signed-64>>
    assert_received {:attempt, 3, ^payload, tag, 5}
    assert_received {:attempt, 3, ^payload, ^tag, 5}
    assert_received {:attempt, 3, ^payload, ^tag, 3}

    rows = [%{index: 0, slow_ms: 0, in_window: 2, e2e: %{50 => 2}}]
    summary = Fairness.summary(rows, [result], %{0 => %{50 => 2}}, 1)
    assert summary.submission_attempts == 5 and summary.backpressure_count == 2
    assert summary.deferred_submissions == 1 and summary.admission_timeouts == 0
    assert summary.accept_latency_us.p99 == Histogram.upper(2550)
    assert summary.pre_transfer_us.p99 == Histogram.upper(2502)
    assert summary.admission_wait_us.p99 == Histogram.upper(2500)
    assert summary.admitted_to_transfer_us.p99 == 5
    assert summary.max_client_inflight == 2
    assert summary.mean_client_inflight == 1.48
    assert summary.mean_inflight == 2.44
    refute Map.has_key?(summary, :client_publication)

    drained = %{setting: {:adaptive, 4}, pending: 0, queued: 0, unsettled: 0, refusals: 2}
    assert :ok = Publications.verify_drained!(opts, result, drained)

    for {field, value} <- [setting: :default, pending: 1, queued: 1, unsettled: 1, refusals: 1] do
      assert_raise RuntimeError, ~r/does not reconcile/, fn ->
        Publications.verify_drained!(opts, result, Map.put(drained, field, value))
      end
    end
  end

  test "unrecoverable refusal and expired admission budget fail without spinning" do
    opts = %{adaptive: true, publish_window: 2, publish_timeout_ms: 1}
    refuse = fn _, _ -> fn _ -> {:error, :backpressure} end end

    assert %{category: :unexpected_backpressure} =
             assert_raise(PublicationFailure, fn -> run_publisher(refuse, opts, nil) end)

    publish = fn
      _, 1 ->
        fn _ -> {:ok, :first} end

      _, 2 ->
        fn _ ->
          send(self(), :refused)
          accepted(:first)
          Process.put(:time, 1001)
          {:error, :backpressure}
        end
    end

    assert %{category: :admission_timeout, elapsed_us: 1000} =
             assert_raise(PublicationFailure, fn -> run_publisher(publish, opts, nil) end)

    assert_received :refused
    refute_received :refused

    assert %{category: :unexpected_backpressure} =
             assert_raise(PublicationFailure, fn ->
               run_publisher(publish, %{opts | adaptive: false}, nil)
             end)
  end

  test "client publication telemetry covers warmup and drain separately from measured starts" do
    event = [:graviton_mq, :amqp10, :client_publication]
    native = fn n -> System.convert_time_unit(n, :microsecond, :native) end

    times = %{
      count: 1,
      duration: native.(30),
      admission_duration: native.(3),
      queue_duration: native.(17),
      fifo_duration: native.(5),
      credit_duration: native.(9),
      session_duration: native.(2),
      writer_duration: native.(1),
      settlement_duration: native.(10)
    }

    publish = fn _, seq ->
      fn _ ->
        at = Process.get(:time) + 20

        :telemetry.execute(
          [:graviton_mq, :amqp10, :client_transfer],
          %{count: 1, monotonic_time: native.(at)},
          %{}
        )

        :telemetry.execute(event, times, %{outcome: :accepted})
        accepted(seq)
        Process.put(:time, if(seq == 1, do: 31, else: 1100))
        {:ok, seq}
      end
    end

    opts = %{adaptive: false, publish_window: 1, publish_timeout_ms: 5}
    row = TransferTiming.with_observer("0.17.0", &run_publisher(publish, opts, &1))
    assert :telemetry.list_handlers(event) == []
    assert row.count == 2 and row.offered == 1
    summary = TransferTiming.summary([row])
    assert summary.pre_transfer_us.count == 1
    stages = summary.client_publication
    assert Enum.all?(stages, fn {_, h} -> h.count == 2 end)
    assert stages.total_us.p99 == 30 and stages.admission_us.p99 == 3
    assert stages.queue_us.p99 == 17 and stages.fifo_us.p99 == 5 and stages.credit_us.p99 == 9

    assert stages.session_us.p99 == 2 and stages.writer_us.p99 == 1 and
             stages.settlement_us.p99 == 10

    assert_raise RuntimeError, ~r/publication samples/, fn ->
      TransferTiming.summary([%{row | count: 3}])
    end
  end

  test "publisher gaps count window edges and latency follows offers through drain" do
    # Reverse-order completions, a warmup offer at cutoff, one idle sender.
    active =
      sender(0, 5, 3)
      |> Fairness.accepted(1, 4)
      |> Fairness.accepted(3, 10)
      |> Fairness.accepted(705, 710)
      |> Fairness.accepted(10, 1010)
      |> Fairness.accepted(1009, 1012)

    quiet = sender(1, 1, 0) |> Fairness.accepted(2, 1015)
    rows = [%{index: 0, slow_ms: 0, in_window: 2, e2e: %{12 => 3}}]
    summary = Fairness.summary(rows, [quiet, active], %{0 => %{12 => 3}}, 1)
    assert [first, second] = summary.publishers
    assert first.index == 0 and first.in_window == 2 and first.total == 5
    assert first.rate == 2000 and first.max_gap_us == 700
    assert first.offered == first.accept_latency_us.count and first.e2e_latency_us.count == 3
    assert first.completed_after_window == 2 and first.accept_tail_us == 2
    assert first.mean_accept_us == 336.0 and first.mean_inflight == 1.006
    assert second.mean_accept_us == nil and second.mean_inflight == 1.0
    assert summary.mean_inflight == 2.006 and summary.mean_accept_us == 336.0
    assert summary.publisher_max_p99_us == Histogram.upper(1000)
    assert first.accept_latency_us.p99 == summary.publisher_max_p99_us
    assert second.rate == 0 and second.max_gap_us == 1000
    refute second.accept_latency_us
    refute second.e2e_latency_us
    assert summary.publisher_max_gap_us == 1000
    assert summary.idle_publishers == 1

    assert_raise RuntimeError, ~r/latency samples/, fn ->
      Fairness.summary(rows, [active, quiet], %{1 => %{12 => 3}}, 1)
    end
  end

  test "the ledger merges all receivers per publisher, excluding warmup timestamps" do
    parent = self()
    pid = spawn_link(fn -> Fairness.collect(parent, 2, 2) end)
    send(pid, {:arrived, {0, 2}, 3})
    send(pid, {:arrived, {1, 1}, 0})
    send(pid, {:report, :first})
    send(pid, {:arrived, {0, 1}, nil})
    send(pid, {:arrived, {0, 3}, 3})
    send(pid, {:report, :second})
    assert_receive {:consumed, ^pid, {ledger, arrivals, [:second, :first]}}
    assert :ok = Fairness.verify(%{0 => 3, 1 => 1}, ledger)
    assert arrivals == %{0 => %{3 => 2}, 1 => %{0 => 1}}
  end

  test "64 senders with 16 outstanding sends each reconcile through drain" do
    ledger =
      for sequence <- 16..1//-1, publisher <- 0..63, reduce: %{} do
        acc -> Fairness.track(acc, {publisher, sequence}, 64)
      end

    assert :ok = Fairness.verify(Map.new(0..63, &{&1, 16}), ledger)

    senders =
      TransferTiming.with_observer("0.10.0", fn table ->
        empty = TransferTiming.register(table, self())

        for index <- 0..63 do
          queued = Enum.reduce(1..16, empty, &TransferTiming.enqueue(&2, &1))
          sent = Enum.reduce(1..16, queued, &TransferTiming.transfer(&2, 50 + index + &1))
          state = Map.put(sender(index, 16, 16), :timing, sent)

          Enum.reduce(1..16, state, fn seq, state ->
            started = 10 + seq
            finished = 900 + seq * 10
            timing = TransferTiming.complete(state.timing, seq, started, finished, 10)
            Fairness.accepted(%{state | timing: timing}, started, finished)
          end)
        end
      end)

    arrivals = Map.new(0..63, &{&1, %{50 => 16}})
    rows = [%{index: 0, slow_ms: 0, in_window: 1_024, e2e: %{50 => 1_024}}]
    summary = Fairness.summary(rows, senders, arrivals, 1)
    assert summary.publisher_jain == 1.0 and summary.idle_publishers == 0
    assert summary.publisher_max_gap_us == 900
    assert summary.accept_latency_us.count == 1024
    assert summary.pre_transfer_us.count == 1024 and summary.pre_transfer_us.p99 == 103
    assert summary.post_transfer_us.count == 1024

    assert Enum.all?(summary.publishers, fn row ->
             row.pre_transfer_us.p99 == 40 + row.index and row.post_transfer_us.count == 16
           end)

    assert Enum.all?(summary.publishers, &(&1.completed_after_window == 6))
  end

  test "only the designated receiver is excluded from the fast group" do
    row = %{total: 10, in_window: 5, completed: 4, e2e: %{12 => 5}, max_gap_us: 4, slow_ms: 0}

    rows = [
      Map.put(row, :index, 2),
      Map.put(row, :index, 1),
      Map.merge(row, %{index: 0, slow_ms: 3, in_window: 1})
    ]

    publishers = [%{sender(0, 15, 15) | samples: %{12 => 15}, measured: 5}, sender(1, 0, 0)]
    arrivals = %{0 => %{12 => 15}}
    summary = Fairness.summary(rows, publishers, arrivals, 1000)
    assert summary.publisher_jain == 0.5
    assert summary.idle_publishers == 1
    assert summary.publisher_min_rate == 0.0
    assert summary.fast_jain == 1.0 and summary.jain < 1.0
    assert summary.fast_rate == 10
    assert summary.fast_e2e_latency_us.count == 10
    assert summary.e2e_latency_us.count == 15

    assert_raise RuntimeError, ~r/no publications started/, fn ->
      Fairness.summary(rows, [%{samples: %{}, measured: 1}], %{}, 1000)
    end

    assert_raise RuntimeError, ~r/no publisher completions/, fn ->
      Fairness.summary(rows, [%{samples: %{12 => 1}, measured: 0}], %{}, 1000)
    end

    assert_raise RuntimeError, ~r/no progress/, fn ->
      Fairness.summary([Map.put(hd(rows), :in_window, 0) | tl(rows)], publishers, arrivals, 1000)
    end
  end

  test "WAL sub-stages use native time and AMQP group size uses raw counts" do
    table = Observation.start()
    on_exit(fn -> :telemetry.detach(Observation) end)
    us = fn n -> System.convert_time_unit(n, :microsecond, :native) end

    :telemetry.execute(
      [:graviton_mq, :wal, :sync],
      %{
        requests: 1,
        duration: us.(60),
        queue_duration: us.(3),
        wal_sync_duration: us.(20),
        checkpoint_sync_duration: us.(23),
        directory_sync_duration: us.(15)
      },
      %{}
    )

    :telemetry.execute([:graviton_mq, :amqp10, :stage], %{duration: us.(86), count: 16}, %{
      operation: :group_commit
    })

    for {op, count} <- [
          claim_group_commit: 4,
          retire_group_commit: 3,
          mixed_group_commit: 6,
          adaptive_group: 9,
          publication_settle: 1,
          publication_retire: 1,
          publication_group_commit: 12,
          registration_group_commit: 32,
          publication_checkpoint: 1,
          publication_resume: 1,
          publication_activate: 1,
          pump: 12,
          pump_status: 8,
          queue_status: 64,
          queue_deadline: 1,
          publication_recalled: 1,
          publication_abandoned: 1,
          publisher_schedule: 1,
          publisher_flow: 1,
          pump_ack: 1,
          capacity_rpc: 1,
          group_wait: 1,
          group_sync: 1,
          publisher_grant: 8,
          publisher_retry: 1,
          publisher_wait: 1,
          publisher_probe: 1
        ] do
      :telemetry.execute([:graviton_mq, :amqp10, :stage], %{duration: us.(56), count: count}, %{
        operation: op
      })
    end

    :telemetry.execute(
      [:graviton_mq, :amqp10, :queue],
      %{duration: us.(3), ready: 1, inflight: 2, pending_publications: 14},
      %{}
    )

    result = Observation.snapshot(table)
    assert result.pending_publications.p99 == 14
    assert result.publication_group_size.p99 == 12
    assert result.registration_group_size.total == 32
    assert result["registration_group_commit_us"].p99 == 56

    assert result["queue_deadline_us"].p99 == 56

    for op <- ~w(settle retire group_commit checkpoint resume activate recalled abandoned),
        do: assert(result["publication_#{op}_us"].p99 == 56)

    assert result.mixed_group_size.p99 == 6
    assert result["mixed_group_commit_us"].p99 == 56
    assert result.adaptive_group_size.p99 == 9
    assert result["adaptive_group_us"].p99 == 56
    assert result["publisher_wait_us"].p99 == 56
    assert result["publisher_probe_us"].p99 == 56
    assert result["publisher_retry_us"].p99 == 56
    assert result["publisher_grant_us"].p99 == 56
    assert result.publisher_grant_size.p99 == 8
    assert result.pump_size.p99 == 12
    assert result.pump_status_size.p99 == 8
    assert result.queue_status_waiters.p99 == 64

    for metric <-
          ~w(pump_us pump_status_us queue_status_us publisher_schedule_us publisher_flow_us pump_ack_us capacity_rpc_us group_wait_us group_sync_us) do
      assert result[metric].p99 == 56
    end

    assert result.claim_group_size.p99 == 4
    assert result.retire_group_size.p99 == 3
    assert result["claim_group_commit_us"].p99 == 56
    assert result["retire_group_commit_us"].p99 == 56
    assert result["wal_wait_us"].p99 == 3
    assert result["wal_file_sync_us"].p99 == 20
    assert result["checkpoint_sync_us"].p99 == 23
    assert result["directory_sync_us"].p99 == 15
    assert result["group_commit_us"].p99 == 86
    assert result.group_size.p99 == 16
    refute Map.has_key?(result, "settle_us")
  end
end
