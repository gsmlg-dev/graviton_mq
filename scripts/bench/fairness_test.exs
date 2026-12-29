# mix run --no-start scripts/bench/fairness_test.exs
Code.require_file("fairness.exs", __DIR__)
Code.require_file("observation.exs", __DIR__)
{:ok, _} = Application.ensure_all_started(:telemetry)
ExUnit.start()

defmodule GravitonMQBench.FairnessTest do
  use ExUnit.Case
  alias GravitonMQBench.{Fairness, Histogram, Observation}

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
      in_window: 0,
      unique_before_end: 0,
      last: 10,
      max_gap: 0,
      e2e: %{}
    }

    row =
      state
      |> Fairness.arrived({0, 1}, 1, 2)
      |> Fairness.arrived({0, 2}, 9, 10)
      |> Fairness.arrived({0, 3}, 10, 13)
      |> Fairness.arrived({0, 4}, 19, 20)
      |> Fairness.report()

    assert row.max_gap_us == 7
    assert row.total == 4
    assert row.in_window == 2
    assert row.unique_before_end == 3
    assert Histogram.summary(row.e2e).count == 2
    assert Fairness.jain([5, 5]) == 1.0
    assert Fairness.jain([5, 0]) == 0.5
    assert Fairness.jain([0, 0]) == nil
  end

  test "only the designated receiver is excluded from the fast group" do
    row = %{total: 10, in_window: 5, completed: 4, e2e: %{12 => 5}, max_gap_us: 4, slow_ms: 0}

    rows = [
      Map.put(row, :index, 2),
      Map.put(row, :index, 1),
      Map.merge(row, %{index: 0, slow_ms: 3, in_window: 1})
    ]

    publishers = [%{samples: %{12 => 5}, measured: 5}, %{samples: %{}, measured: 0}]
    summary = Fairness.summary(rows, publishers, 1000)
    assert summary.publisher_jain == 0.5
    assert summary.idle_publishers == 1
    assert summary.publisher_min_rate == 0.0
    assert summary.fast_jain == 1.0 and summary.jain < 1.0
    assert summary.fast_rate == 10
    assert summary.fast_e2e_latency_us.count == 10
    assert summary.e2e_latency_us.count == 15

    assert_raise RuntimeError, ~r/no publications started/, fn ->
      Fairness.summary(rows, [%{samples: %{}, measured: 1}], 1000)
    end

    assert_raise RuntimeError, ~r/no publisher completions/, fn ->
      Fairness.summary(rows, [%{samples: %{12 => 1}, measured: 0}], 1000)
    end

    assert_raise RuntimeError, ~r/no progress/, fn ->
      Fairness.summary([Map.put(hd(rows), :in_window, 0) | tl(rows)], publishers, 1000)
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
          publication_settle: 1,
          publication_retire: 1,
          publication_group_commit: 12,
          publication_checkpoint: 1,
          publication_resume: 1,
          publication_activate: 1,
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

    for op <- ~w(settle retire group_commit checkpoint resume activate),
        do: assert(result["publication_#{op}_us"].p99 == 56)

    assert result.mixed_group_size.p99 == 6
    assert result["mixed_group_commit_us"].p99 == 56
    assert result["publisher_wait_us"].p99 == 56
    assert result["publisher_probe_us"].p99 == 56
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
