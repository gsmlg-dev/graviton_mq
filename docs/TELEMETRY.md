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
| `[:amqp10, :status]` | connections, links, suspended_links, waiting_publishers, deferred_publishers, publication_slots, operations, queue_requests, queue_fences, queues, unavailable, unresponsive, storage_failures, consumers, publishers, pending_publications, accepted_publications, partial_publications, publication_bytes, oldest_publication_ms, messages, ready, inflight, bytes | empty |
| `[:amqp10, :status_query]` | duration, manager_duration, submission_duration, collection_duration, queue_wait_duration, barrier_duration, queries, started, completed, unresponsive | empty |
| `[:amqp10, :transition]` | duration, count | operation, phase |
| `[:amqp10, :client_backpressure]` | count | reason (`window`, `not_ready`) |
| `[:amqp10, :client_publication]` | count, duration, admission_duration, queue_duration, fifo_duration, credit_duration, session_duration, writer_duration, settlement_duration | outcome (`accepted`, `other`, `error`, `unknown`) |
| `[:amqp10, :client_transfer]` | monotonic_time, count | empty |
| `[:amqp10, :stage]` | duration, count | operation |
| `[:amqp10, :queue]` | duration, messages, ready, inflight, bytes, pending_publications | status |
| `[:mqtt, :auth]` and `[:amqp10, :auth]` | duration | kind, status |
| `[:mqtt, :client]` and `[:amqp10, :client]` | count | event |
| `[:wal, :append]`, `[:wal, :sync]`, `[:wal, :compact]` | duration, bytes, records, requests, optional write_calls and sync timings | mode, status |

`GravitonMQ.health(instance, timeout_ms)` probes both local protocols in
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
Starting with 0.12.0, health emits only the health event. It checks
listeners, owner availability, queue fences and storage failures. It skips
session and route aggregates and does not run an AMQP expiry sweep.
An idle AMQP queue reads its private failure flag in mailbox order.
A blocked owner can still time out. No previous reading substitutes for it.

Request full status explicitly for counts. Both protocol status events run
in the requesting process. A slow handler adds to the call latency without
holding up the broker owner. Avoid recursive calls from handlers.
Each MQTT owner or AMQP queue can retain up to 16 operational queries
(health and status together) alongside one staged group. A further query
forces a barrier. Results reflect committed state and may include writes
admitted while the query was outstanding. An AMQP status also accounts
for due expiry. Ordinary AMQP pump reads use the same observer budget.
One pump acknowledgement can wait separately. Direct queue status, watch
acknowledgement and recovery probes retain their FIFO boundary.

Direct `status/1` and `amqp10_status/1` owner or listener calls return
`{:error, :timeout}` on a call timeout, distinct from a missing instance
(`{:error, :not_running}`). Within a successful AMQP response, a queue
missing the shared 750 ms deadline can report `:unresponsive`. A fenced
queue reports `:unavailable`. The soak driver treats both as failures.

MQTT transition timing includes persistence and effect dispatch. A grouped
authorization result carries the number of decisions. A subscriber ACK group
uses `:control` with the number of packets in the group. Individual publication
events are classified by incoming QoS. Storage is `:memory` or `:durable`.
Status here reports the owner's storage health. For an application decision,
use the operation result or protocol acknowledgement. The status event is
emitted on a status request. Poll the aggregate only at the needed frequency.

The AMQP status caller emits an aggregate after collecting queue replies.
The Manager's counts and the individual queues' counts are sampled at
different instants. `queues` includes fenced and timed-out queues. Check
`unavailable` and `unresponsive` before interpreting the sums. Only queues
that answered contribute consumers, messages, ready, inflight and bytes.
`storage_failures` counts responding queues reporting failed storage.
`queue_fences` is cumulative for this Manager. `deferred_publishers` counts
Links in a soft pressure wait up to the decision to issue demand.
`waiting_publishers` counts tickets from eligibility until a successful
grant, including hard capacity waits, demand in progress and retries.
`publication_slots` sums all active publisher reservations, including
unused credit and received messages awaiting settlement or cleanup.
A pending demand can contribute to both the waiting and slot counts.

The client emits `client_transfer` once before encoding the first
non-aborted Transfer of a send, after Link credit and Session windows
permit it. The timestamp is local BEAM monotonic time in native units.
Use it only with the same VM's timestamps. Continuations are excluded.
A resumed send can produce a new sample. A write can still fail.

The client emits `client_publication` just before notifying the caller of
each completed new send, including an interrupted send and a storage
failure after admission. `accepted` denotes a successful Accepted result.
Other successful outcomes use `other`. Failures use the result envelope
(`error` or `unknown`). No resumed send, refusal or rejected command adds a
completion sample. A killed process cannot emit a final observation.

- `duration` starts at the admitted API attempt and ends after the completion
  checkpoint. For callers on another node it starts at owner receipt.
  `admission_duration` includes mailbox, validation and initial checkpoint
  work. A retry starts another API attempt. Retain a separate application
  timestamp to include previous refusals and the caller's waiting time.
- `queue_duration` runs from admission to the first Transfer event. Charge
  time behind an earlier new send on the same Link to `fifo_duration`.
  At the head, attribute the observed interval to missing Link credit
  first, then a closed Session window. Other local delay, including effect
  processing, fragment scheduling and writer constraints, contributes to
  `writer_duration`. This residual cannot isolate socket blocking.
- `settlement_duration` covers everything after that first Transfer event,
  including encoding, subsequent fragments, transport and settlement. If
  no first frame is emitted, queue time ends at completion and settlement
  time is zero. The three major intervals sum to the total. The four queue
  components sum to queue time. These identities hold per sample before
  unit conversion. Percentiles of separate distributions need not add up.

`client_backpressure` counts explicit refusals from the optional Link
window (`window`) or an immediate send that would have queued
(`not_ready`). Neither event carries a Link identifier or message content.
Inspect individual Links via [publication status](AMQP10_CLIENT.md#publisher-backpressure).

`publishers` counts durable Target leases. `pending_publications` counts
records, including parked ones. It is the sum of `accepted_publications`
and `partial_publications`. `publication_bytes` covers retained tag, digest
and prefix bytes, excluding object overhead and enqueued messages.
`oldest_publication_ms` is the maximum age since each current admission
or partial checkpoint, using Unix wall time and flooring at zero.
Pre-0.9 records have no timestamp. They contribute to counts and bytes
but are excluded from age. Zero can mean no known timestamp. Aggregates
sum responsive queues and take the maximum age. Per-transition queue
samples include the pending count, which can repeat across a shared commit.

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
up to 16 enqueues, single-credit claims, Retire settlements and publication receipt removals in FIFO order.
One group can include different operations.
Compare `records` with `requests` on an append and
correlate with queue results. An append alone is insufficient to count
successfully synchronized publications. A large AMQP recovery can append multiple chunks before
one final sync. No event replaces an acknowledgement or a durable CommitRef.

On a successful append, `write_calls` counts Erlang `:file.pwrite/3`
submissions for frames in that request. The count excludes checkpoint
and compaction writes. It cannot establish the number of kernel calls
or device operations. Omission denotes an unobserved value. Compare the
sum of calls with the sum of records over the same successful appends.

## AMQP status query timing

Since 0.14.0 a full status read that reaches the Manager call emits
`[:graviton_mq, :amqp10, :status_query]` on the calling process.
Health probes skip it. An earlier failure to discover the instance or
its listeners can leave only the outer call result. A Manager exit
emits the elapsed Manager interval with zero requests and preserves
the exit. Continue to check the public return value and storage status.

All durations use native units. The first three intervals partition
`duration` up to the end of collection, before calling handlers.

| Measurement | Interval |
| --- | --- |
| `manager_duration` | Public discovery, listener information and the Manager call |
| `submission_duration` | Obtaining the Manager result and submitting concurrent queue reads |
| `collection_duration` | Gathering results under the original shared deadline |
| `queue_wait_duration` | Maximum time from sending a queue request to the queue taking it |
| `barrier_duration` | Maximum time from queue entry through preparing its committed result, including any group wait, synchronization and expiry work |

`queries` counts submitted reads, excluding fenced queues. `started` and
`completed` count entry and result stamps visible through the end of
collection. A missing entry extends the observed wait to that cutoff.
An entry without a result extends the observed barrier to the cutoff.
`unresponsive` counts missing results in the returned status. Each queue
has one pair of stamps in the caller's transient exchange. Stamps never
replace a reply, change a deadline or expose a queue identity. The two
maxima can refer to different queues and overlap the first three
intervals. Use [per-call samples](../scripts/bench/diagnostics.md) for
WAL completion counts and time correlation.

## Durable queue and storage timing

The AMQP stage event measures elapsed time at the owner boundary. Its only
metadata is the operation. Count is one except for scheduling stages,
groups and credit grants.

| Operation | Start and end |
| --- | --- |
| `:pump` | One direct scheduling slice, including ticket collection and submission on the last slice. Count is direct route visits and can be zero |
| `:queue_status` | Shared internal status submission through receipt and ordering. Count is candidate tickets before stale checks |
| `:queue_deadline` | Queue request to classification of an expired request by the Manager. A stale timer emits nothing. Includes already known and uncertain results |
| `:publication_recalled` | Enqueue or durable publication to retrieval of its unexecuted request at its own deadline |
| `:publication_abandoned` | Enqueue or durable publication to retrieval of its unexecuted request during queue fencing. The request need not have reached its own deadline |
| `:pump_status` | One slice dispatching a shared reply. Count is tickets inspected, including stale entries |
| `:publisher_wait` | First soft deferral to normal decision to issue publisher demand |
| `:publisher_probe` | First soft deferral to timed probe decision under pressure |
| `:credit` | Publisher demand command to its completion |
| `:publisher_grant` | First eligibility through successful demand, including retries. Count is the actual number of slots |
| `:publisher_schedule` | First eligibility through issue of the successful demand command. Includes earlier retries, pressure, other waiters and queue reads |
| `:publisher_flow` | Issue of that final demand command through its successful completion at the Manager. Both parts of a successful grant use its actual slot count |
| `:capacity_rpc` | One synchronous consumer capacity call including timeout or exit. Excludes skipped probes and a Connection already marked busy |
| `:pump_ack` | Submission of a Manager watch acknowledgement through its successful reply, including any group wait |
| `:group_wait` | First staged command through the start of persistence, including group preparation and mailbox time, for every staged group |
| `:group_sync` | Entry to return of the persistence commit for that group, including admission checks and any compaction. Both group stages count attempted records, including registration pairs |
| `:publisher_retry` | Demand command through retryable capacity refusal, excluding the subsequent delay |
| `:transfer` | Send command to its resolution, potentially including remote settlement |
| `:claim`, `:enqueue`, `:settle` | Queue request to the Manager receiving an on-time reply, including queue wait and storage work |
| `:claim_in_group` | Successful follow-up claim behind a retirement, timed through the Manager receiving the result on a live route. Included in ordinary on-time claim timing |
| `:claim_deferred` | Optional follow-up that returned to the ordinary wave. No claim event was appended |
| `:adaptive_group` | First staged command to start of commit for each group selected by the slow-sync policy. Count is staged records. Includes groups cut short by another barrier or a full batch |
| `:group_commit` | First staged enqueue to commit result before releasing replies, with the number of enqueues in the group |
| `:claim_group_commit` | First staged single-credit claim to commit result, with claim count |
| `:retire_group_commit` | First staged Retire settlement to commit result, with settlement count |
| `:publication_checkpoint` | First fragment checkpoint request through queue reply |
| `:publication_resume`, `:publication_activate` | Durable Target lookup and activation, each timed from queue submission to reply |
| `:publication_settle` | Broker settlement command to its completion, including the sender Disposition on success |
| `:publication_retire` | Tagged cleanup after sender settlement or abort, through queue reply |
| `:publication_group_commit` | First staged publication retirement to commit result, with record count |
| `:registration_group_commit` | First staged durable registration to commit result before replies. Count is WAL records, two per new Source or Target, up to 32. Excludes isolated fallback. Check storage status for failures |
| `:mixed_group_commit` | First staged command to commit result for a group of different kinds, with total record count |

`:enqueue` includes durable Target publication requests. The queue, stage
and WAL timings overlap. A stage sample alone does not prove success.
Publisher wait and probe are mutually exclusive. A publisher that never
deferred, or lost its Link before credit was selected, produces neither.
Inspect the two with `deferred_publishers` to include waiting Links.
For each successful grant the two parts share the same boundary. The
`:credit` distribution also includes failed attempts. A publisher waiting
on its previous receipt retirement has no new ticket yet. Compare the
client's time before the first Transfer with both `:publication_retire`
and `:publisher_schedule`. Neither a command completion nor a grant
timestamps receipt by the peer. The two group stages use timestamps
taken before their handlers run. Compare `:group_sync` with the narrower
WAL sync measurement. Do not add or subtract percentiles from different
distributions. These events have no Link, queue or peer labels.

The adaptive interval overlaps the corresponding group timing. It includes
preparation and mailbox time even if a timer never fires. Mixed groups
emit only the mixed timing among the commit operations. The other group timings count
homogeneous groups. A serial claim or retirement that bypasses staging
has no group sample.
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
