# AMQP durable consumer benchmark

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

The profile starts 64 publisher connections with one unsettled delivery
each. Each receiver has its own connection, Session and Link on the same
queue. Set the same credit for both runs. Compare the fast receivers'
combined arrival rate, p99 and longest gap with and without delay, allowing
for one fewer fast receiver. Repeat the pair on the same idle volume.

| Option | Default | Range | Meaning |
| --- | ---: | ---: | --- |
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
