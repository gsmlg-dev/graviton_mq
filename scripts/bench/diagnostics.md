# Diagnosing AMQP fairness failures

Run the [fairness driver](README.md) from the current tree against both
compiled versions. Both 0.16.0 and 0.17.0 report the public call, WAL
completions and detailed query phases. Use the same host, volume,
scheduler settings and sampling interval for both sides of a comparison.

```sh
GRAVITON_BENCH_STATUS_MS=1000 mix run --no-compile --no-start scripts/bench/run.exs \
  --profile fairness --durable-target --publishers 1 --publish-window 1 \
  --publish-timeout 180 --consumers 4 --credit 1 --slow-ms 200 --duration 30 \
  --data-dir "$DATA" --out "$OUT/diagnostics"
```

Each result in `results.json` includes `broker.timeline` on success.
For a failure before cleanup, start with `reason`, `failure.category`,
`failure.elapsed_us` when available, and `failure.at_unix_us` when the
driver began diagnostics. A known Released, Modified or Rejected outcome
keeps its category across peer detach. Every failed operation still fails
the run.

1. Open `failure.metrics.timeline`. Compare the times of
   `queue_deadline`, `publication_recalled` and `publication_abandoned`.
   A deadline concerns a queue request of any kind. A recall indicates a
   publication withdrawn before execution at its own deadline. Abandonment
   indicates one withdrawn before execution during a queue fence, possibly
   triggered by another request. Read the corresponding `*_us.count`
   histograms under `failure.metrics` for totals across all Links.
2. Look for overlapping `wal_append`, `wal_sync`, `wal_compact` and
   `amqp_status` events. Compare `heartbeat_lag` in the broker timeline
   with `timeline.driver.events` in the load generator. Late wakeups on both
   sides can indicate host contention. A responsive heartbeat can coexist
   with a blocked queue or WAL process.
3. Inspect the later `failure.status` for `queue_fences`, `queue_requests`
   and the current queue state. Its `duration_us` and `at_unix_us` cover
   the final status probe, which runs after the metrics snapshot. Both
   diagnostic requests have separate 1.5 s reply limits. If the broker
   cannot supply metrics, inspect `failure.driver` and the probe error.

For example, suspending the queue in an isolated test broker after the
first publisher grant produced three unresponsive status observations,
then a queue deadline after about five seconds, a publication abandoned
on the fence, and a Released outcome. The driver still had most of its
180 s send budget. Raising that budget would leave the independent queue
deadline unchanged.

## Diagnosing admission pressure

Use the [paired controls](README.md#isolating-scheduling-and-polling-costs)
with `CONTROL=adaptive`. Both builds must report runtime and client
version 0.17.0 and run with periodic status probes enabled. The
`adaptive` variant alone opts in. Read its ratios against the fixed
variant in `vs_0.17.0`. Compare the same cell and repeat before
interpreting a change in throughput, latency or fairness.

1. Verify the whole-run ledger. `submission_attempts` includes warmup
   and retries through drain. It must equal `published + backpressure_count`.
   `deferred_submissions` counts distinct offers refused at least once.
   The fixed window allows no refusals. All successful runs require
   `admission_timeouts = 0`, equal send and delivery counts, zero duplicates,
   complete settlement and retirement evidence and an empty queue. Inspect
   `CREDIT_FAILURE` for `admission_timeout` and `unexpected_backpressure`.
   A failed run leaves its cell incomplete.
2. Compare `starts`, `completions`, `publisher_jain` and `publisher_max_gap_us`.
   Both `accept_latency_us` and `e2e_latency_us` retain the initial offer
   time, including for deferred operations completed after cutoff.
   If `admitted_to_transfer_us` falls while `admission_wait_us` rises,
   inspect the full `pre_transfer_us` and acceptance distributions.
   A queue can move into the caller. Check both `mean_inflight` and
   `mean_client_inflight` across all publishers alongside the per-publisher
   peak `max_client_inflight`.
3. In 0.17.0, `client_publication` covers every successful client operation,
   including warmup and drain. Each histogram count must equal `published`.
   The comparison exports its p99s with a `client_` prefix. Inspect
   `total_us`, `admission_us`, `queue_us` and `settlement_us`. Break
   `queue_us` down by `fifo_us`, `credit_us`, `session_us` and `writer_us`.
   Client timings exclude earlier local refusals. Use the driver's
   measured-start histograms for the full cost. Percentiles of individual
   stages need not add up to the percentile of the whole operation.
4. Check `CREDIT_DRAIN` for the repeat IDs with and without an outstanding
   slow delivery at cutoff. A slow receiver may receive more during drain.
   Read `slow_arrivals_after_cutoff`, `last_accept_us`, `last_arrival_us`
   and `settle_and_poll_us` together. A subgroup can contain a single run.
   Keep all repeats in the main comparison.

## Distinguishing registration from traffic

Use the [concurrent Attach probe](README.md#concurrent-durable-target-attach)
to reproduce an early miss. It takes separate snapshots during registration
and after all Attach operations finish. Compare `cold.misses` with
`steady.misses`, and read `samples` in the corresponding phase.
Each successful Target registration adds two WAL records. Both versions
batch adjacent registrations. Compare `cold.syncs`
with `cold.registration_group_size.count` and inspect the number of records
in each group. Setup, including ordinary receiver registration, occurs
before the cold counters start. The probe polls at a fixed 10 ms after
each result. The fairness poll settings below only affect the fairness
driver.

## Isolating Manager scheduling barriers

Use the [paired controls](README.md#isolating-scheduling-and-polling-costs)
on the same candidate commit. If `strict_status` helps, inspect the
pre-Transfer wait alongside the queue status and commit histograms.
If `strict_ack` helps, check the interval between scheduling waves
and the consumer claim counts. Check both against `strict_barriers`
for a combined effect. Track registration time, first-batch drain and
sustained p99 separately. A scheduling hint can serve many Links, so
its p99 cannot be subtracted from a per-publication p99.

The fairness comparison reports a p99 in microseconds (`<stage>_us`)
and sample count (`<stage>_count`) for each observed stage. The Attach
probe groups the same measurements by phase under `stage_us`. Counts
measure completed observations. One grant can cover multiple messages
and one commit can cover multiple queue requests.

| Stage | Interval |
| --- | --- |
| `publisher_schedule` | Time from eligibility until the Manager requests a successful grant |
| `publisher_flow` | Grant request through completion of the demand RPC |
| `pump_ack` | Time from sending a watch acknowledgement to receiving a successful queue reply |
| `group_wait` | First staged request in a group to the start of its commit |
| `group_sync` | Time inside the persistence commit, including work beyond the WAL file sync |
| `capacity_rpc` | Time spent querying capacity on a remote Connection |
| `enqueue` | Queue publication request through its reply |

Compare scheduling and Flow separately when grants slow down. Compare
group wait and commit separately when enqueue time grows. Even two
adjacent stages can have their largest values on different requests.
Adding their p99s does not recover the p99 of the whole operation.

## Reading the probes

The broker polls `GravitonMQ.amqp10_status/1` once per second by default.
The next poll waits `status_interval_ms` after the previous one returns.
Set `GRAVITON_BENCH_STATUS_MS` to 100–60000 or use zero to disable background
polling when measuring its cost. Explicit drain and diagnostic reads
still run. Periodic samples are observations and do not retry messages,
extend deadlines or change the driver's drain checks.

| Measurement | Meaning |
| --- | --- |
| `status_count`, `status_max_us` | Completed AMQP status reads and longest elapsed time, including discovery and reply processing |
| `status_periodic_count` | Completed background reads included in `status_count`. A zero poll interval must produce zero such reads |
| `status_query_count` | Reads with a matching runtime `status_query` event. Discovery may fail before a query begins |
| `status_ready`, `status_storage_error` | Queue status reported storage ready or failed |
| `status_unresponsive`, `status_unavailable` | No usable queue reply under the shared 750 ms budget, or a fenced queue |
| `status_timeout`, `status_error` | Status call timeout, or another unsuccessful response |
| `status_over_750ms` | Wall duration measured with the monotonic clock exceeded 750,000 µs, including late ready replies. This count can overlap any status outcome |
| `heartbeat_count`, `heartbeat_max_lag_us` | Wakeups and maximum excess delay over 100 ms in a separate process in each VM |

Every retained `amqp_status` sample identifies the `source` as `foreground`
or `periodic`. Its `wal_syncs` is the number of AMQP WAL sync completions
observed between the two samples bracketing this call. MQTT syncs are
excluded. A long outstanding sync may still be absent. Compare against
later WAL events before drawing conclusions.

For calls that reach the runtime probe, `query_us` covers the query up to
the runtime measurement. Look at these fields on the **same sample**.
The corresponding `status_<phase>_max_us` values are per-run maxima
and may come from different calls.

| Phase | Meaning |
| --- | --- |
| `manager_us` | Public discovery and Manager response |
| `submission_us` | Submission of unfenced queue requests |
| `collection_us` | Gathering replies under the common deadline |
| `queue_wait_us` | Longest observed interval from submission to queue handling |
| `barrier_us` | Longest observed queue handling interval through the reply boundary, including any deferred commit |

Use `queries`, `started`, `completed` and `unresponsive` to interpret
partial observations. If a queue has no entry stamp, its wait runs
through the end of collection. If it entered but its result is missing,
its barrier runs through that same endpoint. These spans are observations
up to the cutoff. Queue activity overlaps submission and collection, so
summing all five times double-counts work. The queue
barrier also includes scheduling and other processing. It cannot isolate
device time. A call without a matching probe has no phase fields.

Each event uses `at_unix_us` for its observed completion and
`duration_us` for elapsed time. For heartbeats the duration is excess
delay alone. The VM records a single Unix time anchor at `start_unix_us`
and derives all later timestamps from the monotonic clock. Compare
overlaps approximately across VMs. Clock adjustments between startups,
timer resolution, polling and the act of recording an event can affect
ordering. The two snapshots cover different start and end times.

For a WAL sync, `wait_us` precedes the operation. Optional `file_us`,
`checkpoint_us` and `directory_us` measure individual sync stages inside
it. The file stage includes any injected sync delay. WAL `mode` separates
AMQP events (`events`) from opaque MQTT records (`opaque`) in the shared
[soak runner](../interop/README.md). Status is `ok`, `error` or
`unknown_outcome`. Only completed operations emit WAL events. An empty
interval can include an in-flight operation.

The timeline keeps one peak per second for the latest 24 one-second
buckets plus the overall maximum per WAL operation and mode, status
probe and heartbeat. Separate buffers keep eight recent events per
deadline or withdrawal kind, eight slow or unsuccessful status reads,
and eight WAL errors per mode. Identical samples are folded together.
The timeline excludes peer identifiers, addresses and payloads. It
supports time correlation across the workload. It cannot identify the
request behind a specific WAL batch or establish causality by itself.
