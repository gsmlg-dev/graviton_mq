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
| `--adaptive` | off | flag | Opt into adaptive client admission up to the requested window. Requires `--durable-target` and client 0.17.0 or newer |
| `--publish-timeout` | 60 | 1–3600 | Per-offer deadline in seconds, including local retries and the wait for credit. Requires `--durable-target` |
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
benchmark adaptive-sixteen --durable-target --publish-window 16 --adaptive
```

All four runs send durable messages to a local durable queue. The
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
credit. With `--adaptive`, a local `:backpressure` refusal returns no
operation reference. The worker keeps one deferred offer per publisher,
waits for an outstanding completion, then retries that same offer with
its original sequence, tag, payload, start time and remaining timeout.
It finishes deferred offers even after cutoff. No admitted operation is
resubmitted. A refusal with no pending sends, a refusal on a fixed window
or a timeout fails the run.

To check actual queue concurrency, inspect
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
`drained_queue` status, `client_version` and `runtime_version` appear in
each successful durable fairness result. With client 0.17.0 the driver also
reads each sender's `publication_status/3` after timing drain and before
closing Links. It checks the configured policy, zero pending, queued
and unsettled operations, and the local refusal count.

For comparisons, run this same script by absolute path from a compiled
0.9.0 checkout, keeping storage and timing options fixed.
Version 0.8.0 works with window one. That version has no
per-receipt stage events, so the two receipt event count checks are omitted.
Clients 0.8.0 and 0.9.0 also lack first-Transfer timing and omit the
latency segments described below.

### Repeated scheduling comparison

From the 0.17.0 checkout on Linux, compile each checkout separately in
the same Mix environment. Put `TMPDIR` on the volume to measure, set
`OUT` to a new absolute directory outside the checkouts, and run the
[comparison](../qualification/publisher_windows.sh) on one idle host.
The example assumes a sibling checkout of 0.16.0.

```sh
export ERL_FLAGS="+S 4:4"
for tree in ../v0.16.0 .; do
  (cd "$tree" && mix deps.get && mix compile --force --warnings-as-errors) || exit 1
done
python3 -B scripts/qualification/publisher_windows_test.py
TMPDIR="$DATA" bash scripts/qualification/publisher_windows.sh ../v0.16.0 "$OUT" 30
```

The third argument sets measurement seconds (default 120, CI uses 30).
The optional fourth argument selects one publisher count (1, 8 or 64).
Use `--window 1`, `--window 4` or `--window 16` for a single window.
For example, append `64 --window 1` to the command above for 20 runs.
Each run uses the current driver, a fresh broker and data directory,
four receivers with one credit each, one receiver delayed by 200 ms,
one second of warmup and a 180-second send deadline.

The release matrix keeps both clients on fixed windows. It measures
64 publishers at windows 1, 4 and 16, and
one publisher at windows 4 and 16. Each workload runs on the native
storage path and then with an added 5 ms per WAL file sync. Set
`--sync-delay-ms` on the comparison to substitute a different delay in
milliseconds (1–1000) or zero for native runs only. The two versions
run back to back in each cell. The leading version alternates between
adjacent cells and between five rounds. Budget 100 measurement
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
The same directory contains `benchmark.log`. The driver writes
`$OUT/summary.json` after all rounds, even if some samples failed. Records
with the following prefixes contain one JSON object each.

- `CREDIT_RESULT` (`samples`) reports one validated run. `starts` and
  `completions` count in-window events. Latency histograms report p99,
  group sizes and granted slots report p50, and queue depth fields
  `max_ready` and `max_pending` report maxima. `syncs_per_publish` divides
  the number of WAL sync events by all publications including warmup
  and drain. `records_per_append` divides total appended records by
  append operations. On both releases, `writes_per_record` counts calls to
  `:file.pwrite/3` for appends per record. Checkpoint and compaction
  writes are excluded.
  `injected_sync_count`, `injected_sync_p50_us` and `injected_sync_us`
  give the number, median and p99 of elapsed sleeps on delayed runs.
  Timer resolution and scheduling can affect those durations. The sleeps
  are included in both `wal_file_sync_us` and `wal_sync_us`.
  Both versions report status counts, outcomes, periodic probe counts,
  heartbeat lag, query counts and maxima for all five query phases.
  Each completed status read needs a runtime query event unless it failed
  or timed out before discovery. The CSV includes both sets of timings.
  Both versions and all controls require `registration_groups` to match
  the number of timed registration commits. `registration_records` must
  equal twice the publisher count. Each group holds up to 16 pairs.
  The [stage breakdown](diagnostics.md#isolating-manager-scheduling-barriers)
  adds one p99 in microseconds and one event count per observed stage to
  JSON and CSV. Both releases and all controls must report
  `publisher_flow`, `group_wait`, `group_sync` and `capacity_rpc`.
  Missing optional stages and client events unavailable on 0.16.0 leave
  blank CSV cells. A measured zero is retained. See the [admission
  measurements](diagnostics.md#diagnosing-admission-pressure) for the
  difference between timed offers and client events.
- `CREDIT_STATUS_EVENT` includes the cell and repeat for each retained
  non-ready or slow AMQP status probe. See the [timeline guide](diagnostics.md)
  for phase overlap and sampling bounds. Count misses from `status_misses`
  across runs. The bounded timeline may omit events and a ready reply can
  exceed 750 ms.
- `CREDIT_MEDIAN` (`medians`) reports each metric present in every repeat,
  its median across runs, the lowest sender Jain index and highest idle
  count. `worst` names the repeat responsible for each extreme. Report
  per-run p99s alongside the median of p99s.
- `CREDIT_DRAIN` (`drains`) groups each complete cell and variant by
  `slow_inflight_at_cutoff`. Each entry retains repeat IDs and medians of
  the drain components and `slow_arrivals_after_cutoff`. The full comparison
  includes both groups.
- `CREDIT_COMPARISON` (`comparisons`) divides each treatment median by its
  paired baseline median. Higher throughput and lower latency or
  drain ratios are better. Throughput ratios use completions over equal durations
  to avoid rate rounding. A zero denominator yields a null latency ratio.
  Stage p99 ratios require observations on both sides.
  `paired` keeps each pair separate and `worst_pair` identifies extremes.
- `CREDIT_FAILURE` retains failed samples. `CREDIT_INCOMPLETE` marks cells
  without a complete set of valid pairs. Such cells have no median.
  `CREDIT_CSV` lines at the end form a compact CSV after removing the prefix.

A failed send, missing outcome, duplicate, incomplete drain, missing
receipt or timing sample, or idle receiver or publisher fails either
version. Each run needs measured starts and completions. All sync stages
must have the same sample count. A delayed run must record one injected
sleep per sync. Its p50 must reach the configured delay within one
millisecond and its p99 cannot exceed WAL file sync p99. Native runs
must record no sleeps. With these small records both releases must show
write coalescing if any multi-record appends occur on the native path
and exactly one write per record with the fault injector.
`targets` reports whether
the minimum publisher Jain index reached 0.99, whether median throughput
reached 95% of the control and whether both median acceptance and end-to-end
p99 improved over the control. Track pre-Transfer p99 separately. These performance targets are observations
sensitive to the host, storage and sample duration. They do not determine
the exit status.

At 64 publishers and window 16, up to 1,024 operations can be waiting at
cutoff. Set a finite timeout appropriate to the volume. The send deadline
is recorded as `publish_timeout_ms`. It does not change the measurement
window, the Target recovery timeout or the separate queue drain check.
A timeout or a disconnect still fails the run.

### Isolating scheduling and polling costs

For each control, prepare a fresh, disposable copy of the candidate at
the **same commit** before compiling. Keep the normal candidate build.
Set `CONTROL` to a row below, `COPY` to the new checkout and `OUT` to a
fresh absolute path. The preparation script checks that the compiler
inputs match the candidate, then applies only the selected change. The
runner checks the inputs again and verifies that Mix resolves distinct
compiled Queue and AMQP client modules before launching the first comparison.

| CONTROL | Change relative to the fixed candidate |
| --- | --- |
| `adaptive` | Compile identical sources. Run the copy with fixed admission and the main checkout with `--adaptive` |
| `strict_status` | Flush the current group before answering a Manager scheduling hint (`:pump_status`). Keep watch acknowledgements eligible to share the commit |
| `strict_ack` | Flush before processing a Manager watch acknowledgement (`:pump_ack`). Keep scheduling hints eligible to share the commit |
| `strict_barriers` | Apply both changes above to test their interaction. Operational status reads can still share a committed boundary in all controls |
| `no_followup` | Disable the optional consumer claim behind its outstanding retirement. Keep adaptive batching, ordinary claim rotation and publisher credit unchanged |
| `no_poll` | Compile identical sources and set `GRAVITON_BENCH_STATUS_MS=0` only when running the control. Retain foreground status, drain checks and heartbeats |

```sh
python3 -B scripts/qualification/ablation.py "$CONTROL" "$COPY"
(cd "$COPY" && mix deps.get && mix compile --force --warnings-as-errors) || exit 1
TMPDIR="$DATA" bash scripts/qualification/publisher_windows.sh "$COPY" "$OUT" 30 --control "$CONTROL"
```

For 0.17.0, release CI runs three independent jobs. Each comparison
alternates the leading variant over five pairs per cell on the same host
and volume. Dimensions below are publishers × requested window.

| Job | Native storage | Added 5 ms per sync | Runs | Ratio numerator / denominator |
| --- | --- | --- | ---: | --- |
| `release` | 1×4, 1×16, 64×1, 64×4, 64×16 | Same five cells | 100 | 0.17.0 fixed / 0.16.0 fixed |
| `adaptive` | 1×4, 1×16, 64×1, 64×4, 64×16 | 64×16 | 60 | 0.17.0 adaptive / 0.17.0 fixed |
| `strict_status` | 1×4, 1×16, 64×4 | 64×16 | 40 | 0.17.0 fixed / 0.17.0 strict scheduling hint |

The remaining controls are available for local diagnosis with the same
cells as `strict_status`. Pass `--sync-delay-ms 0` to select
only native workloads, or append `--repeats 1` for a short wiring check.
The runner pins the poll interval to 1,000 ms everywhere except the
`no_poll` control. It verifies the reported interval and foreground
reads in both builds. It requires at least one periodic probe on runs of
three seconds or more with polling enabled, and zero in `no_poll`.
A `no_followup` run with a grouped or deferred follow-up claim fails.

Different jobs can run on different hosts. Compare
the candidate to its paired copy within each job. Compare both single
barrier controls with the combined control by looking at the direction
and magnitude of their paired changes. A query that forces a commit
can also change when the next acknowledgement arrives. Adding the
single-control improvements would ignore this interaction. Check file,
checkpoint, directory, whole sync and injected delay distributions.
`claim_in_group_count` and `claim_deferred_count` track successful
follow-up deliveries and missed opportunities. Check delivery rates,
fairness, gaps, drain and the status and heartbeat evidence together.

### Diagnosing a failed fairness run

See the [timeline guide](diagnostics.md) for probe settings, a controlled
queue pause and how to correlate the two VMs. The first failure remains in `reason`. A run that fails before cleanup
also records `failure.category`. For an unsuccessful durable publication
the category identifies `released`, `rejected`, `modified`, `unknown`
or `publication_error`. A deadline before admission yields
`admission_timeout`. A local refusal outside the permitted retry path
yields `unexpected_backpressure`. When the operation is still tracked, `elapsed_us`
measures the time since submission, including time waiting for credit.
Other failures are classified as `worker` or `benchmark`.

After broker startup the driver requests `failure.metrics` and then
`failure.status` before stopping the workers. Each request gets its own
1.5-second reply budget. Separate response prefixes prevent a late
ordinary status reply from replacing a diagnostic. Inspect `queue_fences`,
`queue_requests` and the queue state alongside the WAL and queue timings.
Since 0.12.0, `queue_deadline_us` counts classified request deadlines.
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
  Each client sends on one FIFO Link. Only admitted operations have a
  reference. The driver pairs first Transfers in admission order and
  outcomes by operation reference.
  Both distributions must cover every measured start, including sends
  that complete during drain. Missing timestamps fail the run.
- `admission_wait_us` covers the original offer start through the start
  of the successful submission call, including preparation and any local
  retries. `admitted_to_transfer_us` covers that call start through the
  first Transfer. These split `pre_transfer_us` per measured offer.
  `accept_latency_us` and `e2e_latency_us` both start at the original offer.
- `mean_inflight` measures the average number of pending offers
  per sender or across the whole run. Each request contributes its time
  from start to completion clipped to the sample window, even if started
  during warmup. Divide their sum by the window duration. This includes
  time waiting for credit. `mean_accept_us` averages the full elapsed
  times of measured starts, including drain. These two means use direct
  timestamps, independent of histogram binning. `mean_client_inflight`
  uses the same clipping from the start of the successful submission call,
  excluding any wait to retry. `max_client_inflight` is the largest
  number of admitted operations awaiting outcomes on any one publisher.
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
  isolate storage latency. `slow_inflight_at_cutoff` counts deliveries
  observed by delayed receivers before cutoff whose local settlement
  was still outstanding. `slow_arrivals_after_cutoff` counts their arrivals
  at or after cutoff. These include sends started during warmup.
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

## Concurrent durable Target Attach

Use a dedicated Linux VM for the script and a private writable volume.
This probe runs the broker and clients in the same BEAM over loopback
TCP. It isolates registration from connection setup and publication.
Run this alone so no other broker contributes WAL events.
Compile both trees with `mix compile --force --warnings-as-errors`
as in the [release comparison](#repeated-scheduling-comparison).
Set `BASELINE` to the 0.16.0 checkout. To reproduce the CI matrix, use a
new absolute path for `ATTACH_OUT` and set `TMPDIR` to the measured volume.

```sh
TMPDIR="$DATA" python3 -B scripts/qualification/attach.py "$BASELINE" "$ATTACH_OUT"
```

The driver runs five alternating pairs per delay with 64 publishers.
Each `ATTACH_RUN` log line and the corresponding entry in `summary.json`
identify the release, delay, repeat, exit code and raw log. The CI artifact
`durable-target-attach` retains all 20 logs and the summary. Both versions
must complete the workload and supply the five status phase counters.
A missing status reply fails the candidate. The comparison retains
baseline misses for diagnosis. To check a single pair per delay:

```sh
driver="$PWD/scripts/bench/attach.exs"
for delay in 0 5; do
  (cd "$BASELINE" && mix run --no-compile --no-start "$driver" \
    --publishers 64 --data-dir "$DATA" --sync-delay-ms "$delay")
  mix run --no-compile --no-start "$driver" --publishers 64 \
    --data-dir "$DATA" --sync-delay-ms "$delay" --require-ready
done
```

The default is 64 publishers (range 1–64)
and native synchronization. A delay of 5 ms sleeps before every WAL
file sync and enables individual writes. Each run creates and removes
a fresh subdirectory under `--data-dir` (default system temp directory).

The `ATTACH_RESULT` JSON line identifies both application versions.
Read the exit status too. Any failed Attach, missing acceptance,
unexpected delivery, missing receipt retirement, incomplete drain or
failed close fails the run. A partial Attach result skips publication.
A process or setup failure can leave no result. Preserve failed runs
separately from complete comparisons.

- **Cold** begins after attaching four ordinary receivers and opening
  one Session per publisher. A common start signal releases all sender
  tasks. Each requests a fresh recoverable Target for 120 seconds.
  `gate_to_attach_us` measures the gate to each successful client Attach
  result. Its maximum is the time to the final success. No publications
  occur here. Count two appended records per Target. Since 0.15.0,
  `registration_group_size` reports exact records per group. Its total
  must equal twice the Target count and each group must match one sync.
- **Steady** uses exactly those attached Links. Send one durable message
  per Target, await all acceptances, settle all deliveries, compare the
  complete encoded messages and confirm an empty queue with all leases
  still active. `accept_all_us` and `drained_us` start at the first send
  loop. Use the fairness profile for sustained throughput and p99.
- Each phase keeps a separate `stage_us` map of observed operations in
  `ATTACH_RUN` and `summary.json`. Each entry reports `count` and `p99`.
  Check registration and first delivery separately. A stage that did
  not run, such as enqueue during registration, has no entry.
- Each phase has its own WAL and status counters. A background caller
  takes a public status immediately, then waits 10 ms after each response
  before polling again. The foreground verifies drain. Both count toward
  `status_count`. `misses` counts every non-ready result. Successful
  reads above 750 ms remain separate from a missing queue reply.
  `--require-ready` fails on any miss in either phase. The `samples` field
  contains peaks and recent anomalies from the [timeline](diagnostics.md).
  `elapsed_us` also includes instrumentation and verification overhead.
