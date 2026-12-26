# Telemetry events

The broker runtime and network client use the existing `telemetry` package.
The storage application remains independent. Its `:on_event` callback is wired
to the runtime by each durable broker. A standalone WAL caller can supply its
own three-argument callback. All handlers run synchronously in the emitting
process. Keep them short and avoid calling the owner from a handler.

Each name below is a list of atoms with prefix `[:graviton_mq]`. Durations are
in BEAM native time units. Convert with `System.convert_time_unit/3` before
exporting. Counts are instantaneous observations unless identified as a batch.
Labels use finite categories. Do not add addresses, stream IDs, principal data,
client IDs, topics, reason strings, payloads or raw exception details.

| Event suffix | Measurements | Metadata |
| --- | --- | --- |
| `[:health]` | duration | status, mqtt, amqp10 |
| `[:mqtt, :transition]` | duration, count, connections, sessions, prepared, writes | operation, storage, status |
| `[:mqtt, :status]` | connections, sessions, retained, pending_deliveries, prepared | empty |
| `[:amqp10, :transition]` | duration, count | operation, phase |
| `[:amqp10, :stage]` | duration, count | operation |
| `[:amqp10, :queue]` | duration, messages, ready, inflight, bytes | status |
| `[:mqtt, :auth]` and `[:amqp10, :auth]` | duration | kind, status |
| `[:mqtt, :client]` and `[:amqp10, :client]` | count | event |
| `[:wal, :append]`, `[:wal, :sync]`, `[:wal, :compact]` | duration, bytes, records, requests | mode, status |

`GravitonMQ.health(instance, timeout_ms)` probes both local status paths in
parallel. The default shared budget is 1,000 ms. Callers may choose 1–60,000
ms. An owner or listener failure can end the probe earlier. The emitted
metadata is exactly the returned map. `status` is `:disabled` when neither
protocol is enabled, `:ready` when every enabled protocol reports ready,
and `:degraded` otherwise. Each protocol reports one of `:ready`, `:disabled`,
`:timeout`, `:storage_error` or `:unavailable`. For AMQP, failed queue storage
takes precedence over fenced queues and unresponsive queues if status
returns before the budget. Expiry stops only probe tasks. This samples
local owners, configured listeners and AMQP queues. Remote reachability,
client authentication and a future disk write require separate checks.
The budget excludes the caller's synchronous health telemetry handlers.
A probe also emits the existing MQTT status event when enabled.

MQTT transition timing includes persistence and effect dispatch. A grouped
authorization result carries the number of decisions. A subscriber ACK group
uses `:control` with the number of packets in the group. Individual publication
events are classified by incoming QoS. Storage is `:memory` or `:durable`.
Status here reports the owner's storage health. For an application decision,
use the operation result or protocol acknowledgement. The status event is
emitted on a status request. Poll the aggregate only at the needed frequency.

AMQP endpoint timing measures the protocol transition before effects. Queue
timing includes persistence. Authentication and authorization observations
measure completed callbacks or policy checks. A task killed by a timeout may
never emit a result. Client events include connection changes, reconnect
attempts and deliveries. AMQP also reports restoration completion and
exhausted retries. MQTT reports protocol completion and storage failure.

WAL mode is `:events` or `:opaque`. The status categories are `:ok`, `:error`
and `:unknown_outcome`. Use sync request counts to observe sharing at a single
WAL owner. One snapshot may represent multiple MQTT decisions even when the
WAL sees one request. A durable AMQP queue can issue one WAL request for
up to 16 enqueues, single-credit claims or Retire settlements of a single kind.
Compare `records` with `requests` on an append and
correlate with queue results. An append alone is insufficient to count
successfully synchronized publications. A large AMQP recovery can append multiple chunks before
one final sync. No event replaces an acknowledgement or a durable CommitRef.

## Durable queue and storage timing

The AMQP stage event measures elapsed time at the owner boundary. Its only
metadata is the operation. Count is one except for a group.

| Operation | Start and end |
| --- | --- |
| `:credit` | Publisher demand command to its completion |
| `:transfer` | Send command to its resolution, potentially including remote settlement |
| `:claim`, `:enqueue`, `:settle` | Queue request to the Manager receiving an on-time reply, including queue wait and storage work |
| `:group_commit` | First staged enqueue to commit result before releasing replies, with the number of enqueues in the group |
| `:claim_group_commit` | First staged single-credit claim to commit result, with claim count |
| `:retire_group_commit` | First staged Retire settlement to commit result, with settlement count |

A serial claim or retirement that bypasses staging has no group sample.
Grouped counts include attempted transitions. Check queue and WAL status
separately for failures.

These intervals overlap. Do not add them to estimate end-to-end latency or
interpret a completed interval as success. Timed out or abandoned queue
requests can lack samples. Transfer duration is not a socket write timer.

A grouped WAL sync can add `queue_duration` from submission of the first
commit request to receipt by the WAL owner. Successful file synchronization
adds `wal_sync_duration`, `checkpoint_sync_duration` and
`directory_sync_duration` for the individual operations including any
injected delay and directory open. The outer sync also covers work such
as writing and renaming the checkpoint. Missing fields mean no sample.
The [benchmark](../scripts/bench/README.md) exports bounded histograms in
microseconds for the fairness profile.

## Benchmark accounting

The S5a driver writes `accounting_version: 2`. Rates use a half-open sample
window. Offers are counted at publish start, acceptance at completion, unique
delivery at first observation, and subscriber completion after the local
acknowledgement or settlement operation. A QoS 0 submission has no protocol
acceptance rate. The sample can include completions of warmup traffic.
Latency follows publications begun during the sample through their eventual
delivery, including drain. Final accounting reconciles every publication,
including warmup. `outstanding_at_window_end` measures publication starts
minus unique arrivals through the end of the sample. `drain_us` tracks the
remaining drain. The driver retains p50, p95, p99, p999 and max in microseconds.
Use `--memory-only` for explicitly limited runs. The default includes both
durable scenarios. Use `--profile fanin` to run both durable scenarios with
64 publishers, a one-second warmup and a 15-second sample. Set `--data-dir`
to the target filesystem explicitly. See the [fan-in measurements](qualification/2026-12-26-consumer-fairness.md).
