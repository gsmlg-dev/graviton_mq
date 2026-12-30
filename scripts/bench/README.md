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
| `--publish-timeout` | 60 | 1–3600 | Per-send deadline in seconds, including the wait for credit. Requires `--durable-target` |
| `--sync-delay-ms` | 0 | 0–1000 | Sleep before each WAL file sync. Requires `--durable-target`. Zero leaves the storage path untouched |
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
from a compiled 0.9.0 checkout, keeping storage and timing options fixed.
Version 0.8.0 works with window one. That version has no
per-receipt stage events, so the two receipt event count checks are omitted.
Clients 0.8.0 and 0.9.0 also lack first-Transfer timing and omit the
two latency segments described below.

### Repeated scheduling comparison

From the 0.12.0 checkout on Linux, compile each checkout separately in
the same Mix environment. Put `TMPDIR` on the volume to measure, set
`OUT` to a new absolute directory outside the checkouts, and run the
[comparison](../qualification/publisher_windows.sh) on one idle host.
The example assumes a sibling checkout of 0.11.0.

```sh
export ERL_FLAGS="+S 4:4"
for tree in ../v0.11.0 .; do
  (cd "$tree" && mix deps.get && mix compile --force --warnings-as-errors) || exit 1
done
python3 -B scripts/qualification/publisher_windows_test.py
TMPDIR="$DATA" bash scripts/qualification/publisher_windows.sh ../v0.11.0 "$OUT" 30
```

The third argument sets measurement seconds (default 120, CI uses 30).
The optional fourth argument selects one publisher count (1, 8 or 64).
Use `--window 1`, `--window 4` or `--window 16` for a single window.
For example, append `64 --window 1` to the command above for 12 runs.
Each run uses the current driver, a fresh broker and data directory,
four receivers with one credit each, one receiver delayed by 200 ms,
one second of warmup and a 180-second send deadline.

The default matrix measures 64 publishers at windows 1, 4 and 16, and
one publisher at windows 4 and 16. Each workload runs on the native
storage path and then with an added 5 ms per WAL file sync. Set
`--sync-delay-ms` on the comparison to substitute a different delay in
milliseconds (1–1000) or zero for native runs only. The two versions
run back to back in each cell. The leading version alternates between
adjacent cells and between the three rounds. Budget 60 measurement
windows plus VM startup, warmup and drain for the default matrix.

Positive delays install the existing fault injector in both versions.
The WAL owner sleeps at `:wal_sync`, then performs the real WAL sync,
checkpoint write, checkpoint sync, rename and directory sync. The
hook preserves per-record append calls in both versions, so use native
runs to assess write coalescing. Compare versions **within each delay**
to study how scheduling responds to synchronous storage waits. Sleeping
in the owner cannot reproduce device queueing or prove power-loss safety.

Raw reports go to
`$OUT/v<version>-p<count>-w<window>-d<delay>-r<repeat>/results.json`.
Only a completed matrix produces `$OUT/summary.json`. Each log record
has a prefix followed by one JSON object.

- `CREDIT_RESULT` (`samples`) reports one validated run. `starts` and
  `completions` count in-window events. Latency histograms report p99,
  group sizes and granted slots report p50, and queue depth fields
  `max_ready` and `max_pending` report maxima. `syncs_per_publish` divides
  the number of WAL sync events by all publications including warmup
  and drain. `records_per_append` divides total appended records by
  append operations. On 0.12.0, `writes_per_record` counts calls to
  `:file.pwrite/3` for appends per record. Checkpoint and compaction
  writes are excluded. The 0.11.0 broker lacks write call telemetry.
  `injected_sync_count`, `injected_sync_p50_us` and `injected_sync_us`
  give the number, median and p99 of elapsed sleeps on delayed runs.
  Timer resolution and scheduling can affect those durations. The sleeps
  are included in both `wal_file_sync_us` and `wal_sync_us`.
- `CREDIT_MEDIAN` (`medians`) reports the median of three run values for
  each metric present in all three runs, plus the lowest sender Jain
  index and highest idle count. A median p99 summarizes three p99s.
- `CREDIT_COMPARISON` (`comparisons`) divides the current median by the
  corresponding 0.11.0 median. Higher throughput and lower latency or
  drain ratios are better. Throughput ratios use completions over equal durations
  to avoid rate rounding. A zero denominator yields a null latency ratio.

A failed send, missing outcome, duplicate, incomplete drain, missing
receipt or timing sample, or idle receiver or publisher fails either
version. Each run needs measured starts and completions. All sync stages
must have the same sample count. A delayed run must record one injected
sleep per sync. Its p50 must reach the configured delay within one
millisecond and its p99 cannot exceed WAL file sync p99. Native runs
must record no sleeps. With these small records a 0.12.0 run must show
write coalescing if any multi-record appends occur on the native path
and exactly one write per record with the fault injector.
`targets` reports whether
the minimum publisher Jain index reached 0.99, whether median throughput
reached 95% of 0.11.0 and whether both median acceptance and end-to-end
p99 improved over 0.11.0. These performance targets are observations
sensitive to the host, storage and sample duration. They do not determine
the exit status.

At 64 publishers and window 16, up to 1,024 operations can be waiting at
cutoff. Set a finite timeout appropriate to the volume. The send deadline
is recorded as `publish_timeout_ms`. It does not change the measurement
window, the Target recovery timeout or the separate queue drain check.
A timeout or a disconnect still fails the run.

### Diagnosing a failed fairness run

The first failure remains in `reason`. A run that fails before cleanup
also records `failure.category`. For an unsuccessful durable publication
the category identifies `released`, `rejected`, `modified`, `unknown`
or `publication_error`. When the operation is still tracked, `elapsed_us`
measures the time since submission, including time waiting for credit.
Other failures are classified as `worker` or `benchmark`.

After broker startup the driver requests `failure.metrics` and then
`failure.status` before stopping the workers. Each request gets its own
1.5-second reply budget. Separate response prefixes prevent a late
ordinary status reply from replacing a diagnostic. Inspect `queue_fences`,
`queue_requests` and the queue state alongside the WAL and queue timings.
On 0.12.0, `queue_deadline_us` counts classified request deadlines.
`publication_recalled_us` counts publications withdrawn at their own
deadline, and `publication_abandoned_us` counts those withdrawn on a
queue fence. These are aggregate distributions across all Links.
The snapshots can differ in time. A blocked operation may still be
absent from the timing histograms. A missing probe reports an error or
`probe: not_ready` and leaves the original failure and exit code intact.
Successful runs send no diagnostic requests.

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
- `publishers` lists each sender by index. `total` includes warmup,
  `offered` counts starts during measurement, `in_window` counts completions
  during measurement and `completed_after_window` counts completions at or
  after cutoff. `rate` uses completions. `max_gap_us` includes the silent
  intervals before the first and after the last completion in the window.
  `publisher_max_gap_us` is the longest of those gaps across publishers.
  `accept_tail_us` measures how long the final acceptance took after cutoff.
- Each sender's `accept_latency_us` and `e2e_latency_us` cover the same
  measured starts through drain. The first includes client-side queuing,
  credit wait and final settlement write for durable senders. The second
  uses arrival at any receiver. No measured starts yields null histograms.
  `publisher_max_p99_us` is the largest per-sender acceptance p99 among
  sampled senders. Check it alongside idle counts and the aggregate p99.
- With `--durable-target` and client 0.10.0 or later, each publisher
  and the overall result split acceptance latency at the first Transfer.
  `pre_transfer_us` covers request creation, payload encoding, client
  scheduling and waiting for credit or Session windows. `post_transfer_us`
  runs from just before frame encoding and transport write until the
  driver observes acceptance, including the final settlement write.
  The two intervals add up per request. Their p99s need not add up.
  One synchronous Telemetry handler routes timestamps by client process.
  Each client sends on one FIFO Link without retries, so the driver pairs
  first Transfers in submission order and outcomes by operation reference.
  Both distributions must cover every measured start, including sends
  that complete during drain. Missing timestamps fail the run.
- `mean_inflight` measures the average number of pending client sends
  per sender or across the whole run. Each request contributes its time
  from start to completion clipped to the sample window, even if started
  during warmup. Divide their sum by the window duration. This includes
  time waiting for credit. `mean_accept_us` averages the full elapsed
  times of measured starts, including drain. These two means use direct
  timestamps, independent of histogram binning.
- Only this profile uses bounded histograms. All distribution statistics
  (including max) are **upper bounds** using nearest ranks. Bins are exact
  through 127 units, then 64 per doubling, with less than 1.563% rounding
  overhead. Append record and write-call histograms use exact bins
  through the 1,024-record limit. Counts, rates, longest gaps and total
  drain time are direct.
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
  only one of these distributions. `adaptive_group_size` and
  `adaptive_group_us` separately track the final number of events
  and elapsed staging time before flush when adaptive waiting applies.
  These samples overlap the group counts above. `publisher_wait_us` and
  `publisher_probe_us` measure completed waits for normal and probe
  decisions, respectively. `publisher_grant_us` tracks elapsed time from
  eligibility to successful grant and `publisher_grant_size` reports
  granted slots. `publisher_retry_us` tracks Session credit retries.
  Compare them with `credit_us` to separate intentional pressure delays
  from Connection command latency. Stages can
  overlap. On 0.11.0 and later, compare `pump_us`, `queue_status_us` and
  `pump_status_us` with their event counts. The raw histograms
  `pump_size`, `queue_status_waiters` and `pump_status_size` count direct
  visits, tickets in a shared reply and tickets inspected per reply slice.
  The repeated comparison reports their timing p99, the number of samples
  and the median waiter count. Missing events are omitted. Observation adds synchronous work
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
