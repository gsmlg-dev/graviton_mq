# ADR 0008: Local durability and role-owned recovery

- Status: Accepted implementation direction under the owner-authorized G6
- Date: 2026-10-30
- Implementation/acceptance: bounded local Linux G6 exit qualified in
  [the G6 record](../qualification/2026-10-30-g6-local-durability.md); subsequent
  clause review and final profile evidence are recorded in
  [G7 qualification](../qualification/2026-10-30-g7-local-qualification.md)

## Responsibility and layering

Preserve separate append and durable-through boundaries. A durable acceptance
effect may run only after its selected state/log boundary is synchronized.
Write, sync or checkpoint failure is an explicit failure or unknown result;
the running owner must stop using uncertain storage rather than acknowledge
success. Memory profile results remain explicitly memory-only.

`graviton_mq_storage` owns physical WAL records, checksums, positions, bounded
streaming reads and crash recovery. Its core storage behaviour retains logical
Queue.Event operations. MQTT protocol state is not disguised as Queue.Event:
an opaque stream has separate `append_records`/`fold_records` operations with
binary record type/payload. Each stream selects events or opaque records;
the logical event API rejects an opaque stream. Role-owned runtime adapters
own snapshot schemas, validation and transitions after recovery. Storage must
not import protocol or broker runtime modules.

Persistent MQTT broker data includes sessions, subscriptions, retained content,
Will jobs and incoming/outgoing QoS ownership. Host PIDs/references, callbacks,
credentials, sockets, timers, active authentication and local host subscription
ownership are transient. Recovery re-establishes runtime resources, treats
lost active connections explicitly and rebases elapsed-time deadlines using
a stored wall-clock boundary. It does not silently restart protocol timers
with their full original duration.

The independent client continues to exclude broker storage/runtime/composition
dependencies. Its local persistence adapter belongs to the client package;
the host may select a storage callback. Persist stable operation identities,
session and QoS phases before their wire/host effects; public call references
and caller PIDs remain transient. Recovered operations report their stable
identity to the new observer. A client process/VM restart is distinct from
transport reconnect and needs its own Mosquitto qualification.

## Filesystem profile

The first qualified filesystem profile is local Linux, with existing parent
directories and one serialized owner per WAL directory. Create only the leaf
directory and sync its parent; file creation and checkpoint replacement require
sync of the leaf directory. A checkpoint publishes a checksummed stream ID,
position and end offset only after the WAL, checkpoint file and directory
steps succeed. Failed/unknown publication poisons the open writer.

Use an abstract Unix socket bound to the directory device/inode to hold a
kernel-owned exclusivity lock. Alias paths must resolve to the same lock;
owner/VM death releases it without stale lockfile deletion. Test a second
independent BEAM, process/VM death and alias paths. Unsupported platforms or
directory synchronization fail explicitly. This local profile adds no
distributed filesystem or multi-node durability claim.

Recovery rejects stream/version/checksum/position corruption and damage within
a confirmed durable prefix. Only a demonstrably incomplete tail beyond that
boundary may be truncated. Complete unacknowledged appends can survive and
remain possible outcomes; they are not proof of a prior successful ACK.
Record/log limits and streaming early halt bound memory and disk admission.

G6 exits require actual crash/restart, partial-write and failed/uncertain-sync
evidence, including independent MQTT peers and AMQP queue recovery. G7 adds
CI, model/fuzz/soak/resources and clean installed-consumer qualification.

## Amendment — 2026-11-08: WAL compaction and recovery repair

Status: committed as `696dca0` on `main` (2026-11-08); Linux tests passed
locally; independent-peer requalification pending. The original decisions above are unchanged except where stated.

`WAL.compact/2` (event streams) and `WAL.compact_records/2` (opaque streams)
replace the whole durable log with caller-supplied base items; `WAL.usage/1`
reports log, base and limit bytes. Compaction requires every appended record to
be durable and is serialized with append/sync. The complete base is measured
before any file is created and must fit `max_log_bytes`. It is written to a new
generation file `events.<n>.wal` whose version 2 header names the generation,
base position and base end offset; the file and its directory are synchronized.
The single commit point is the atomic rename of a version 2 checkpoint naming
that generation. A crash before the rename recovers the old generation, after
it the new one. Base items take fresh positions after the current position, so
positions and durable-through references never go backwards. Success is
reported only after the checkpoint directory sync; removing the old generation
afterwards is garbage collection, repeated on every successful open, and its
failure does not fail the compaction. A failed compaction before the commit
poisons the owner. A never-compacted log keeps `events.wal` and the version 1
header/checkpoint byte-for-byte; both versions remain readable.

Owners compact when the log is at least half of `max_log_bytes` and at least
twice its base size, on open, and once (then retry) after an append rejected
by the log limit, which writes nothing. `max_log_bytes` is thus no longer a
lifetime cap, but the compacted live state must still fit. MQTT compacts to its
latest committed snapshot. An AMQP queue compacts its durable machine state to
the identity event followed by `queue_snapshot/v1` chunk events (deterministic
ETF, decoded with `:safe`, compressed ETF refused), which replay verifies
exactly.

Recovery is amended: an invalid tail, not only an incomplete one, at or beyond
the durable checkpoint is truncated, because it was never acknowledged; read
I/O errors are never treated as a tail. A log without a checkpoint that holds
at most a (partial) header of this stream is reinitialized. Any other log
without a checkpoint, or generation files without a checkpoint, remain an
error, as does a checkpoint naming a missing generation.

Evidence: `wal_codec_test.exs` and `queue_compaction_test.exs` ran on macOS.
`wal_compaction_test.exs`, the compaction crash matrix in `wal_crash_test.exs`,
the `wal_fault_test.exs` additions, `durable_queue_test.exs` and
`mqtt/persistence_test.exs` require Linux; before commit they were exercised
only through a non-repository scratch harness with the platform check stubbed.
On 2026-11-08 they passed for `696dca0` within the complete required sequence
on a local NixOS Linux x86_64 host (Elixir 1.18.5/OTP 28).

## Amendment — 2026-12-26: Group commit and snapshot admission

`WAL.commit/2` accepts logical events and `WAL.commit_records/2` accepts
opaque records. A single WAL owner coalesces already queued requests in
mailbox order. The first request posts a flush marker immediately. A group
ends at that marker, at a different command, or when adding a batch would
exceed 64 requests, 1,024 records or 64 MiB. No group spans multiple WAL
owners. Each caller receives the final record position of its own batch only
after the directory sync for the entire group. `durable_through/1` returns
the highest durable position. The original append and explicit sync API
remains available. Closing drains outstanding commit waiters but leaves any
ordinary unsynchronized tail alone.

An invalid batch or pre-write capacity failure excludes only that request.
Any write or checkpoint failure rejects all waiting commits and poisons the
owner. A surviving complete prefix remains possible on recovery. Both broker
adapters retain the distinction between definitive admission failure and
unknown outcome. AMQP's multi-batch lease release retains one final sync
after appending all chunks. Per-queue serialization limits opportunities
for concurrent AMQP callers to share a barrier.

The MQTT broker groups up to 16 consecutive publication decisions in a
single state projection before invoking the WAL. This permits independent
publishers to share a synchronization boundary while keeping a single
state-machine owner. Unchanged projections skip validation and serialization.
If preparation of a network publication only allocates a pending authorization
ID, that transient ID needs no separate sync. A changed projection is still
committed before the associated success or delivery effect.
Changed projections reserve bounded headroom for recovery clock rebasing,
loss of online sessions and shared-delivery movement. The compacted header
and frame count toward the effective limit. If an append encounters the
hard log limit, the complete new projection can replace the previous
generation directly via the existing atomic compaction protocol.
The previous generation stays available until publication of the checkpoint.
The filesystem must have temporary space for both files.

For AMQP, a replayable event history can be smaller than its equivalent
snapshot. Skip a non-shrinking optional compaction. A hard-limit replacement
installs the complete next state. With live leases, preflight the release
events or the post-release base near the limit. This supersedes the
2026-11-08 assumption that every valid history must fit its compacted form.
An old full history with no room for lease cleanup may require a larger
log limit. See the [AMQP broker guide](../AMQP10_BROKER.md).

Regression coverage lives in `wal_group_commit_test.exs`,
`broker_checkpoint_test.exs` and `mqtt_persistence_test.exs`. The last
includes a 20 KiB retained payload with a 65,536 byte snapshot budget and
a 70,000 byte WAL, two consecutive reopens, and a separate blocked-directory
sync test correlating a shared broker commit with transition telemetry.

## Amendment — 2026-12-26 — Native ownership and retained leases

Working tree only. Linux writers obtain a directory flock via a small
first-party NIF shared by the WAL and independent MQTT client. The default
also requires the previous abstract socket to protect mixed deployments.
Only fully migrated installations may select the explicit flock-only mode.
[Native qualification](../qualification/2026-12-26-linux-locks.md) covers
build prerequisites, owner death and the compatibility boundary.

An AMQP static Source may opt into unsettled-state durability. A second
log for protocol state would need an atomic commit with queue claims and
retirements. Instead, a versioned opaque consumer ID and a protocol-neutral
lease deadline live in the same stream as those claims. A new logical event
marks the lease active or records its absolute deadline. A compacted queue
containing retained leases uses a version 2 snapshot inside the existing
chunk envelope. Older readers cannot resume these histories. The queue
budgets for both interrupted ownership and eventual release. See
[durable Source qualification](../qualification/2026-12-26-durable.md)
for replay, upgrade and failure evidence.

## Amendment — 2026-12-27 — MQTT snapshot writes

The single MQTT owner seeds its usage counters from the verified WAL on open.
It measures new framed snapshots with the WAL codec and advances the counters
only after successful synchronization. At the projected compaction threshold
or hard-cap overflow, install the full snapshot as the base of the next
generation in one operation. The old file remains authoritative until the
atomic checkpoint switch. The on-disk encoding and the directory sync
requirement are unchanged. Commit positions are opaque and monotone.
Applications must not infer a delivery count from their differences.

The owner may coalesce adjacent asynchronous subscriber PUBACK and PUBCOMP
packets, each at most 256 bytes, into a separate FIFO group of up to 16.
Switching between publication decisions and terminal ACKs forces a flush.
PUBREC, calls, timers and disconnects remain barriers. A failed or uncertain
write fences the owner and closes affected connections before more sends.
Reopening after a lost sync result may reveal a committed group. No
successful dispatch is inferred from that uncertain result.

## Amendment — 2026-12-30 — Storage latency and observation

An AMQP queue is the sole writer to its WAL. The common commit reply now
carries exact log use and sync time. Reuse this for group admission and
recovery headroom checks. The WAL still checks capacity on every append.
Reopen reads fresh usage. Generation replacement and a multi-batch release
invalidate the sample until another measured commit. No durable format changes.

Within each append, the WAL gathers up to 64 adjacent frames or 256 KiB
of iodata per write. A larger frame is written alone. An installed fault
callback keeps the old per-frame boundaries because it can inspect the
preceding file contents. A short or failed write still poisons the owner.
Shared writes confer no atomicity on records beyond the confirmed prefix.

The WAL owner still posts its flush marker immediately. The AMQP queue
above it may use [one bounded timer](../AMQP10_BROKER.md#local-durable-queues)
when two recent barriers were expensive and multiple consumers can share
backlogged work. This trades a small scheduling delay for fewer syncs
without changing any byte cap, recovery reserve or successful reply boundary.

The exception to the normal call barrier is an operational query.
Public status and health callers can share a staged group's outcome,
up to 16 queries per owner per batch. A further query forces a flush.
The caller may observe a later commit during its request. Scheduling
reads and protocol operations retain their original ordering. Storage
failures remain visible even if a query arrived before the failed sync.
