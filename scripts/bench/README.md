# AMQP durable queue benchmark

Run from the umbrella root with a writable local volume in `$DATA` and a
different results directory in `$OUT`. Use the [production lock
mode](../../docs/qualification/2026-12-26-linux-locks.md) appropriate to the
volume. The generator starts a second BEAM for each broker and connects
through loopback TCP. All peers are GravitonMQ clients. Use
[interoperability tests](../interop/README.md) separately.

```sh
mix compile --warnings-as-errors
mix run --no-compile --no-start scripts/bench/fairness_test.exs
for delay in 0 200; do
  mix run --no-compile --no-start scripts/bench/run.exs --profile fairness \
    --data-dir "$DATA" --out "$OUT/four-$delay" --slow-ms "$delay"
done
```

By default the profile starts 64 publisher connections with one unsettled
delivery each. Each publisher and receiver has its own connection, Session
and Link on the same queue. Set the same credit for both runs. Compare
the fast receivers' combined arrival rate, p99 and longest gap with and
without delay, allowing for one fewer fast receiver. Repeat the pair on
the same idle volume.

| Option | Default | Range | Meaning |
| --- | ---: | ---: | --- |
| `--publishers` | 64 | 1–64 | Independent connections sending durable messages |
| `--durable-target` | off | flag | Request a durable Target with receiver-settle-mode second |
| `--publish-window` | 1 | 1–16 | Pending client sends per Link. Values over one require `--durable-target` |
| `--consumers` | 4 | 1–16 | Competing receivers |
| `--credit` | 1 | 1–64 | Slots per receiver, replenished in batches of min(16, credit) after local settlement completion |
| `--slow-ms` | 0 | 0–1000 | Receiver 0 sleeps after each arrival before settling. A positive value requires at least two receivers |
| `--duration` | 15 | 1–86400 | Measurement seconds, following one second of warmup |
| `--payload-bytes` | 256 | 16–16384 | Message body size including the sequence header |

Use `--consumers 1 --credit 64` to diagnose the durable AMQP scenario in
`--profile fanin`. Set `--duration 3600` or `--duration 86400` for sustained
runs. Reserve room for the WAL and compaction. Avoid recompiling during a
run. The driver creates and removes a fresh directory for each run. It
writes `results.json` under `--out` after shutdown.

## Comparing publisher windows

Keep the publisher count, receiver credit and delay constant. Start with
one publisher to see how many receipts one Link holds. Repeat at higher
fan-in to measure contention. For example, run the following cases in
both orders on the same volume, with different output paths for repeats.

```sh
benchmark() {
  scenario="$1"
  shift
  mix run --no-compile --no-start scripts/bench/run.exs --profile fairness \
    --publishers 1 --consumers 4 --credit 1 --slow-ms 200 --duration 120 \
    --data-dir "$DATA" --out "$OUT/$scenario" "$@"
}
benchmark ordinary
benchmark durable-one --durable-target --publish-window 1
benchmark durable-sixteen --durable-target --publish-window 16
```

All three runs send durable messages to a local durable queue. The
ordinary sender uses receiver-settle-mode first. A durable Target requests
120 s recovery, uses unique binary tags per Link and finishes each send
after the final sender Disposition write. The client keeps only volatile
intent in these runs. The broker allows up to 64 recoverable Links and
reserves up to 16 MiB per Session for incoming deliveries, so 16 slots
can fit at 1 MiB each. Queue pressure can grant fewer. At high fan-in or
on slow volumes, the warmup burst can occupy all sender slots for several
seconds. Allow enough time for fresh sends and completions during the
sample window. A run with no measured starts or completions fails.

The generator correlates completions by operation reference and refills
one slot per acceptance. The requested window includes sends waiting for
credit. To check actual queue concurrency, inspect
`broker.pending_publications.max` with one sender. The queue samples cover
all Links in the multi-publisher case. Inspect `broker.publication_settle_us`
for the broker's settlement round trip and `broker.publication_retire_us`
for the durable removal request. These can overlap other operations.
`broker.publication_group_size` counts receipts in retirement-only groups.
Mixed batches contribute to `broker.mixed_group_size` instead.

Publishers keep their durable Links attached until the queue has no
messages, claims or pending receipts. The driver checks that all publisher
leases remain active and that settlement and retirement counts both match
the total number of publishes, including warmup and drain. The last
`drained_queue` status and `runtime_version` appear in each successful
fairness result. For comparisons, run this same script by absolute path
from a compiled 0.8.0 checkout with window one. That version has no
per-receipt stage events, so only the two event count checks are omitted.

## Reading the results

- [Accounting v2](../../docs/TELEMETRY.md#benchmark-accounting) applies.
  Rates and receiver gaps use the half-open arrival window. A gap includes
  silence from window start or until window end. End-to-end latency includes
  drain for messages started during measurement. A slow receiver's delay
  applies after observing the message, so it affects future deliveries.
- `jain` is the square of the sum of receiver arrival counts divided by
  their count of receivers times the sum of their squares. Equal counts
  give 1. The `fast_` fields exclude receiver 0 only when delayed.
  Inspect each receiver's sample size before interpreting tail estimates.
  `publisher_jain` uses publisher completions in the same window.
  `publisher_min_rate` is the slowest sender's completion rate in messages
  per second. `idle_publishers` counts senders with zero completions
  during measurement, even when all their sends finish during drain.
- Only this profile uses bounded histograms. All distribution statistics
  (including max) are **upper bounds** using nearest ranks. Bins are exact
  through 127 units, then 64 per doubling, with less than 1.563% rounding
  overhead. Counts, rates, longest gaps and total drain time are direct.
  The original full, smoke and fanin profiles retain exact samples.
- Fairness reports `drain_us` from window close to the first observed
  empty queue after publishers finish. The `drain` fields `last_accept_us`
  and `last_arrival_us` measure overlapping tails from the same cutoff,
  clamped at zero. Add only `last_accept_us`, `arrival_after_accept_us`
  and `settle_and_poll_us` to get the total. The last component includes
  polling (50 ms retry interval), scheduling and settlement. It cannot
  isolate storage latency.
- The `broker` section aggregates [Telemetry](../../docs/TELEMETRY.md)
  through final drain, including startup and warmup. Durations are in
  microseconds. WAL file, checkpoint and directory sync each contribute
  to total sync. Queue depth samples are event-weighted. `group_size`
  counts publications in enqueue-only batches. `claim_group_size` and
  `retire_group_size` measure single-kind consumer batches.
  `mixed_group_size` counts all records in a mixed FIFO batch, with a
  shared `mixed_group_commit_us` timing. Each staged batch belongs to
  only one of these distributions. `publisher_wait_us` and
  `publisher_probe_us` measure completed waits for normal and probe
  decisions, respectively. Compare them with `credit_us` to separate
  intentional pressure delays from Connection command latency. Stages can
  overlap. Missing events are omitted. Observation adds synchronous work
  to the broker.
- Success requires a drained durable queue, accepted publications, progress
  by each undelayed receiver and complete per-publisher sequences, including
  warmup. A duplicate anywhere across receivers fails this profile. The
  generator retains a contiguous prefix per publisher and at most 16,384
  later sequences per gap. Overflow, unknown results, missing data or an
  unexpected sequence fail the run. Failures produce a reason and a nonzero
  exit code. No throughput or latency objective is asserted.

## MQTT capacity in the baseline profiles

The smoke, fan-in and full profiles use one MQTT subscriber. The broker can
have 1,024 QoS 1 deliveries in flight even with only eight publishers.
The benchmark reserves space for that window plus 64 control packets in
each writer. Its per-writer and aggregate write byte limits are 20 MiB,
enough for one window of 16 KiB bodies plus protocol overhead. Production
defaults are unchanged. Use the same benchmark scripts for both versions
when comparing results. A disconnect or an unsuccessful acknowledgement
still fails the run.
