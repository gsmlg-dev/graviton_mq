# AMQP 1.0 single-node broker

The initial G4 broker uses the same standalone and embedded lifecycle as MQTT.
It is explicitly enabled; the default instance opens no listener. The
[capability matrix](CAPABILITIES.md) records qualification and remaining stages.

```elixir
children = [
  {GravitonMQ,
   name: :messages,
   runtime_supervisor_name: :messages_runtime,
   amqp10: [
     container_id: "orders-broker",
     auth: :anonymous,
     queues: ["orders", "audit"],
     authorize: fn
       :anonymous, :send, "orders" -> :allow
       :anonymous, :receive, "orders" -> :allow
       _, _, _ -> :deny
     end,
     queue_options: [max_messages: 10_000, max_bytes: 67_108_864],
     listeners: [[transport: :tcp, ip: {127, 0, 0, 1}, port: 5672]]
   ]}
]
Supervisor.start_link(children, strategy: :one_for_one)
```

Hosts use `runtime: false` for the broker dependency and supervise this child.
Standalone `GravitonMQ.Application` passes its `:default_instance` configuration
to the same API. `:name` and `:runtime_supervisor_name` are exact OTP names;
two named instances need distinct pairs. No atoms are derived from addresses.
MQTT and AMQP can be explicitly configured on the same instance and retain
separate queues, topic/session state, listeners and running owners. There is
no cross-protocol bridge.

`GravitonMQ.amqp10_status(instance)` returns `{:ok, status}`, with `:profile`,
`:listeners`, connection/link/auth/operation counts and queue capacity counts.
It returns `{:error, :amqp10_not_enabled}` for an instance without AMQP.
This is a local observation API; use an actual AMQP network client to publish
or receive. The independent Elixir client is described in
[AMQP10_CLIENT.md](AMQP10_CLIENT.md). Installing a client never starts a broker.

## Profile and responsibility

Only named, preconfigured move queues are supported. The default memory profile
uses protocol ID 0 with optional SASL (below), non-dynamic termini, format-zero
messages, unsettled senders and receiver-first settlement. A persistent
broker also supports receiver-second for durable publishing Targets.
Unsupported termini, copy
distribution, required capabilities and settlement modes are rejected. Unknown
addresses receive an error Detach after a null Attach. There are no implicit
queues or successful placeholder operations.

`auth` is mandatory and explicit: `:anonymous` or `{module, options}` with the
`GravitonMQ.Runtime.AMQP10.Auth` behaviour (`authenticate(credentials,
options)`). The optional `authorize/3` callback receives the connection's
principal, the peer action `:send` or `:receive`, and the configured address.
Only `:allow` admits the Link. Tasks, concurrency and deadlines are bounded;
denial, timeout and callback exceptions grant no Link or credit. Authorization
applies to the Link lifetime. ACL revalidation on an already admitted Link is
unavailable.

### SASL (S2, 2026-11-12, unreleased)

SASL (AMQP 1.0 Part 5 §5.3) supports ANONYMOUS and PLAIN only, without a
security layer, over TCP and implicit-TLS listeners.

| Option | Default | Meaning |
| --- | --- | --- |
| `sasl` | `:optional` under `auth: :anonymous`; `:required` under `{module, options}` | `:optional` accepts peers with or without SASL; `:required` answers a no-SASL header with `AMQP 3 1 0 0` and closes; `:disabled` answers a SASL header with `AMQP 0 1 0 0` and closes |
| `sasl_mechanisms` | `["ANONYMOUS"]` / `["PLAIN"]` | Ordered, duplicate-free subset of `"PLAIN"` and `"ANONYMOUS"` |
| `allow_insecure_plain` | `false` | Must be `true` to offer PLAIN while any listener uses `transport: :tcp` |
| `sasl_timeout` | 5,000 ms (1..10,000) | Bounds the header wait, the exchange and the post-outcome AMQP header |
| `max_sasl_jobs` | 16 (1..128) | Concurrent authentication callbacks, separate from `max_auth_jobs` |
| `auth_timeout` | 2,000 ms (1..3,000) | Existing Link-authorization bound, also applied to each authentication callback |

Start fails with `:sasl_required_for_authentication` for a module policy with
`sasl: :optional | :disabled` (no unauthenticated bypass),
`:plain_requires_authentication` for `"PLAIN"` under `auth: :anonymous`,
`:plain_requires_tls` for PLAIN on a TCP listener without the opt-in, and
`:invalid_sasl_mechanisms` for an empty, duplicate or unknown mechanism list.

Under `auth: :anonymous`, no-SASL and SASL ANONYMOUS peers get principal
`:anonymous`; no callback runs, and PLAIN is not offered. A module policy
invokes `authenticate/2` for PLAIN and for a listed `"ANONYMOUS"`
(`mechanism: :anonymous`, with the optional trace). Credentials carry
`mechanism`, `username`, `password`, `authzid`, `trace`, `hostname` and
`peer: %{ip, port, transport, certificate, certificate_verified}`; the callback
owns verification (constant-time comparison) and the `authzid` policy. Its
`{:ok, principal}` becomes the first argument of `authorize/3` and is retained
for the connection lifetime, so it must not contain secrets. Until a principal
is reported, Link admission is denied without calling `authorize/3`;
`:unauthenticated` is reserved for that state, always denied, and refused at
SASL (`sys`) if a callback returns it.

| Callback result or peer input | sasl-outcome |
| --- | --- |
| `{:ok, principal}` | `ok`, then the AMQP header exchange and Open |
| `{:error, _}`, unoffered mechanism, invalid PLAIN/ANONYMOUS message | `auth` |
| Invalid return, exception or exit | `sys` |
| `auth_timeout` deadline, exhausted `max_sasl_jobs`, unavailable Authenticator | `sys-temp` |

A failure outcome is flushed and the socket is closed. Protocol violations
(out-of-order or malformed body, frame above 512 octets, empty frame, second
sasl-init, a sasl-response without a challenge) and the `sasl_timeout`
deadline close without an outcome. Callbacks run in sensitive tasks under a
dedicated `:sasl_tasks` supervisor started by the policy-holding
`Authenticator`; transport loss kills a running callback and late results are
ignored. Passwords, usernames, authzid, initial responses and policy options
are never logged, returned, put into status, published in the Listener's
connection specification or stored in the Broker (Manager) state. Privacy
tests assert this for the password and the policy options; usernames and
authzid rely on the redacting `Inspect` of the SASL structs. `amqp10_status/1` adds `authenticating` (count) and `sasl_failures` by code
(`auth`, `sys`, `sys_perm`, `sys_temp`). EXTERNAL, SCRAM, other mechanisms,
SASL security layers and the TLS-upgrade header (protocol ID 2) are not
implemented; credential storage, lockout and rate limiting belong to the host.

Upgrade note (S2): the broker now always waits for the client's protocol
header before sending its own, in every `sasl` mode (previously it sent
`AMQP 0 1 0 0` and Open immediately after accept). A silent peer is closed by
`sasl_timeout`, also under `sasl: :disabled`, instead of the Open deadline. A
malformed or unsupported header receives the supported header and a socket
close, but no AMQP Close frame, because the Endpoint is not started. Existing
`auth: :anonymous` configurations need no change: no-SASL peers still connect
and `authorize/3` still receives `:anonymous`; peers that default to SASL
ANONYMOUS, such as Proton with `sasl_enabled=True`, now connect too.

The default broker sends Accepted after the queue takes memory responsibility.
It rejects durable messages in memory mode. Memory Accepted does not imply
disk durability or consumer processing.
Accepted by a receiving peer retires responsibility; Released requeues;
Rejected discards under this profile. Dead-letter action is unsupported.
Modified retains ordered annotation deltas, delivery-failed and per-consumer
undeliverable-here exclusions. Exclusions end with that consumer lease.

Both memory and durable queues enforce Header `ttl` and Properties
`absolute-expiry-time`. The first deadline wins. A relative TTL starts when
the Connection receives the complete message, before the broker queues its
work. Expiry is inclusive, so a zero TTL can be Accepted and discarded without
delivery. Ready messages expire regardless of queue position. The broker checks
the deadline again before handing a delivery to the sending Endpoint and
reduces an existing TTL to the remaining milliseconds. Expiry while waiting
for writer capacity retires the message without consuming receiver credit.
An already started transfer can settle normally. Release or loss of its lease
preserves the original deadline for any redelivery.

Durable replay and compaction preserve absolute Unix millisecond deadlines.
The queue sweeps overdue entries after reclaiming lost leases on startup.
Keep the host clock synchronized as wall clock changes affect these deadlines.
Older builds cannot replay the new `messages_expired/v1` records.

The broker supports non-closing Detach and reattachment of a quiescent Link
on its original live Session. A suspended Link retains its identity and sender
delivery count within the configured Link bound. Detach releases its handles,
queue lease and credit. Reattachment verifies the same termini and authorizes
access again. For recovery by name and direction (AMQP Transport §2.6.3
Figure 2.36), the broker supplies the suspended Target when the sender
omits it or the suspended Source when the receiver omits it. It authorizes
the recovered queue address before responding. Unknown identities, an
omitted peer-owned terminus or a conflicting address cause refusal.
The default profile releases claims on disconnect. It only supports
suspending a quiescent Link within the original Session.

### Recoverable Links

Set `max_recoverable_links` in the AMQP options to enable resumption.
The default is zero and the maximum is 1024. Active and parked Sources and
Targets share this admission limit. Each recoverable Source occupies one
queue consumer lease with up to 64 claims. Queue count and byte limits still apply. The Manager retains
references and deadlines for these deliveries and prepares only one pending
outbound view at a time. `amqp10_status/1` reports `suspended_links`.

The [receiver](AMQP10_CLIENT.md#receiver-link-recovery) selects a static
Source with `link-detach` expiry and a timeout of 1–300 seconds. End or
transport loss starts retention. A closing Detach releases the lease.
Recoverable Links exclude same-Session suspension. On Attach the Manager
checks both containers, name, direction, queue, principal, durability and
timeout and invokes authorization again. A plain Attach cannot take over a
reserved name. Use verified TLS and stable, distinct authenticated principals
on untrusted networks. Anonymous peers share a principal. A container ID
alone cannot authenticate a peer.

| Requested Source | Required broker profile | Owner loss |
| --- | --- | --- |
| Volatile, timeout set | Memory or local durable | The Manager can resume it while alive. Owner loss releases its claims. |
| `durable=2` (unsettled-state) | Local durable and recoverable Links enabled | Queue WAL replay restores the lease, including an empty Source. |

The client can [replace a receiver Session](AMQP10_CLIENT.md#replacing-a-receiver-session)
without reconnecting. End parks the old Session's recoverable Sources.
The replacement Begin and Attach use fresh Session state. Reusing a channel
number does not preserve credit or delivery IDs. Authorization and the
original lease deadline still apply. To resume an unfinished Transfer the
receiver must report its tag and the queue must still hold the claim.

Complete unsettled maps support up to 64 unique binary tags per side.
The active window stays at 16 if either frame limit or the local writer's
control capacity after its 512-byte reserve is below 4096 bytes.
The entire Attach must fit one frame. A receiver can offer a `Received`
section number and byte offset for a retained prefix. The sender validates
the position against the encoded sections and repeats it on the first
resumed Transfer when sending a suffix. A null state requests a restart at
byte zero. The broker uses a full replay when forwarding a TTL header
because updating the remaining TTL can change the encoded prefix.
The queue releases unmatched local claims and ignores peer-only tags.
Common claims replay in original claim order, each with its own tag, a new
delivery ID and `resume=true` on the first Transfer. Grant fresh credit.
An expired parked message is retired independently of other claims. Expiry
of the Source releases any remaining claims for ordinary queue processing.
If a common tag expires after Attach but before replay, the sender uses a
zero-payload resumed, aborted Transfer on fresh credit and retires that
claim. Other tags on the Link remain eligible.

### Recovering a publication

A [resumable sender](AMQP10_CLIENT.md#sender-link-recovery) requests a
static Target with link-detach expiry and a 1–300 second timeout. End or
connection loss can park the unsettled publications on the Link. Use a fresh
binary delivery tag of at most 32 bytes for every logical publication
throughout the recovery interval. The sender owns the original encoding.

| Target | Broker | Settlement | Recovery |
| --- | --- | --- | --- |
| Volatile (default) | Memory or local durable | Receiver first | One partial delivery in memory while the Manager survives |
| Unsettled state (`durable=2`) | Local durable | Receiver second | Up to 16 entries in the queue WAL, including at most one partial delivery |

For a durable Target, configure persistence and a nonzero
`max_recoverable_links`. The broker refuses incompatible settlement modes.
Each Target occupies one of the queue's `max_consumers` lease slots but
cannot claim messages. Queue status counts these leases in `publishers`,
separately from `consumers`. The `pending_publications` count includes
parked partials and outstanding receipts. The [queue measurements](TELEMETRY.md)
also show the split, storage bytes and oldest known age without tag or message data.

`max_pending_publications_per_link` is a top-level AMQP broker option.
The default is **1**. It accepts integers **1–16** and applies only to
durable Targets. A grant is a batch. The broker waits until the sender
uses or returns all its credit and all the batch's receipts retire before
issuing the next batch. One slow settlement can therefore delay new sends
on its Link. Other publishers can use the remaining budget while the
first Link waits for settlement. Consumers keep their own claim rotation.

- Each slot reserves the negotiated maximum message size. With a 1 MiB
  maximum and the default 4 MiB incoming Session budget, at most four slots
  fit. For 16, set `endpoint_options: [session_options: [max_incoming_bytes:
  16_777_216]]` or reduce the maximum message size. Allow room for all
  active Links in the Session, pending operations and outgoing controls.
  The Manager limits the sum of outstanding publisher reservations by
  Session bytes, incoming deliveries, pending operations and control
  capacity. The Connection also caps the sum across Sessions at
  `max_pending_operations`. A grant can use at most an equal share of
  each limit across that owner's active publishing Links, rounded down
  with a minimum of one if space remains. The protocol engine can still
  reduce a grant or reject demand. A refusal returns the reservation and
  retries after 50 ms with the same place in line.
- A sender can hold an issued credit indefinitely. Use separate Connections
  or leave enough spare capacity to isolate idle publishers. Returning
  unused credit via drain makes it available again. A partial delivery
  keeps its own reservation through completion or abort.
- The queue's free slots, free bytes and consumer progress can further
  reduce a grant. A recovered set can be larger than the current grant.
  The broker can settle it over multiple grants, including after a
  configuration change. Credit for an agreed recovery is independent of
  current queue capacity. A resumed body still undergoes normal admission.
- Recovery requires a complete map fitting the negotiated frame and write
  budgets. Up to 64 offered tags are compared with the stored set. An
  optional prefix can fall back to a whole-message replay. If the complete
  reply with every shared terminal state still cannot fit, Attach fails.
  Increase the frame budget before retrying within the original deadline.

1. The queue synchronizes the lease before Attach. The lease identity binds
   the local and remote containers, role, Link name, authenticated principal,
   timeout and a fresh nonce. Only the original queue and principal can
   resume it, subject to a new authorization decision.
2. The first incomplete Transfer checkpoints its tag and at most 64 KiB
   of prefix plus its SHA-256 digest. This extra storage is bounded by
   the lease count and is separate from the queue's message byte budget.
   An unusable or oversized prefix falls back to a tag alone. The broker
   reconstructs the Received section and offset from verified bytes.
3. A complete valid message creates one `publication_accepted/v2` event.
   It includes the message, tag, digest and receipt. The queue can group
   it with other admissions. The broker sends an unsettled Accepted only
   after sync. The receipt survives consumption, expiry and compaction.
4. Reattachment reads the queue's committed state in mailbox order. A
   shared partial tag can resume from the advertised position or byte zero.
   A shared Accepted tag uses an empty resumed Transfer and a fresh
   delivery ID, even on a full queue. It never re-enters admission.
   The sender settles each outcome, individually or using ranges.
   A tagged retirement never clears a neighbouring receipt. The queue can
   synchronize multiple retirements together. In-flight queue replies are
   bound to the original route token. Stale replies cannot settle a new Link.
5. A complete sender map omitting the tag gives up recovery for that
   delivery. Abort, closing Detach and lease expiry also remove recovery
   state. None removes a successfully enqueued message. An absent tag
   leaves the result unknown. Reconcile by business ID before retrying.

Only Accepted is stored as a terminal outcome. A lost rejection or release
can require application reconciliation. The selected profile excludes
configuration-only durability, incomplete unsettled maps and transactions.

### Persistent lease identity and expiry

A fresh durable Source or Target consumes a recovery slot when the
Manager submits its registration. The key covers both containers, the
Link name and role across **all** queue addresses. Losing the route or
timing out a write leaves the reservation intact. A new Attach with that
name receives `amqp:resource-locked` until a known refusal, a committed
disconnect or the fenced queue's ordered inventory releases it. A resume
still checks the saved address, principal, timeout and unsettled map.
An unrelated name can use a remaining slot on a healthy queue. If a
new Manager cannot obtain an initial watch on a persistent queue, it
temporarily refuses new recoverable identities until it has inventoried
all surviving queues. Otherwise an unseen lease could be recreated on
another queue. Ordinary fences keep their known reservations. A queue
also rejects a different nonce for the same retained identity before
writing a history that would violate the replay uniqueness check.

A new lease writes two existing events in order, `consumer_registered`
and `lease_deadline/v1` with an active (null) deadline. Up to 16
registrations in mailbox order can share one WAL sync. The queue installs
monitors and releases generations only after the commit succeeds. An
Attach and credit still require that success. An owner that dies during
sync cannot use the lease. Startup releases an unmatched registration
as an ordinary consumer and parks each complete pair. A group can leave
a valid prefix after an uncertain write. Reconcile unsettled tags even
when the peer never saw an Attach response.

The queue WAL is the only persistence boundary. For a Source the 16-byte
tag derives from the opaque lease ID and a stable queue claim reference.
A settled claim disappears from the next inventory. Original bytes stay
in the queue. A full replay keeps the original attempt count. Only a new
claim gets a new tag.

Recorded park deadlines are absolute Unix milliseconds. If the VM dies
before recording a disconnect, the first successful recovery starts the
interval and records its deadline before admission. This can extend retention
by offline time after abrupt loss. A subsequent restart keeps a recorded
deadline. Keep the clock synchronized. If the configured cap shrinks,
existing leases still occupy slots until expiry or closure. Setting the cap
to zero refuses reattachments and leaves expired leases to cleanup.

Keep the same store, queues, stream ID, container ID and stable principal
representation across restarts. Snapshots 1–3 and v1 publication events
still load. New snapshots with publication tables use version 4.
Activation atomically clears the old deadline and keeps exactly the
shared records. The journal encodes that subset as a 16-bit mask over
the original tags in ascending binary order. The old deadline remains
in force through Attach and until the queue confirms activation. Only
then can the broker grant credit. Emission does not guarantee remote receipt.
Do not roll old binaries back onto upgraded histories. Keep a pre-upgrade
backup. See [qualification and migration](qualification/2026-12-26-durable.md).

### Outbound delivery and failure handling

Authoritative encoded message content remains unchanged in the queue.
Outbound views remove delivery annotations, update Header delivery-count for
delivery-failed attempts, clear an explicit first-acquirer claim and merge
Modified message annotations. The conservative false first-acquirer value
allows acquisition by another Link without promising otherwise. Original bare
message bytes, including noncanonical encodings, are retained verbatim.

Outside the retention window, closure returns unresolved claims. The instance Manager
serializes final known outcomes before processing Connection DOWN; each queue
monitors a per-queue lease anchor that lives exactly as long as that settlement
coordinator, rather than racing its own independent Connection DOWN against a
final outcome. Manager failure closes old sockets and returns its leases in
surviving queues. Queue failure loses that queue's memory state and restarts
dependent owners. VM/process memory loss has no WAL or restart recovery in G4.
Interrupted possible publications can have an unknown outcome; the client must
not infer successful disk storage or retry with an exactly-once claim.

Since the 2026-11-08 maintenance changes, an unanswered or uncertain lease
command (register, claim, settle or disconnect) or status/watch call fences
only that queue instead of stopping the Manager. The Manager kills that queue's lease
anchor, so the queue returns every claim held there when it next runs; it
detaches the queue's attached Links with `amqp:internal-error` "queue is
unavailable", refuses new attaches with the same error, and reports the queue as
`:unavailable` in `amqp10_status/1`. An enqueue whose outcome is unknown (call
timeout or storage uncertainty) only closes the publishing Connection without a
disposition and does not fence: enqueue holds no lease, so no claim state
diverges; a truly unresponsive queue is fenced by its next status or lease
command, and a queue whose storage failed stays observable as
`storage: :failed`. The fenced queue is probed every second outside the Manager and restored when it answers. Messages stay in the queue
process. An actual queue crash still restarts later owners as above.
Evidence: `amqp10_availability_test.exs` and `amqp10_boundaries_test.exs`;
independent-peer requalification of the unknown-enqueue change passed its CI
interoperability run (42501601934). The 2026-11-08 limit "the first
unanswered call still blocks the Manager for 5 seconds" is removed by S3
below.

### Asynchronous Manager (S3, 2026-11-13, unreleased)

The instance Manager no longer makes blocking calls to queue owners. Each
request goes to the queue through `:gen_server.send_request/2` and a
Manager-owned exchange table, with a **5-second request deadline** per
request, tracked per queue in FIFO order with one timer for the head entry.
An unresponsive queue therefore delays only its own Links; other queues,
attaches, deliveries and settlements continue. Only the initial watch and
durable lease inventory block at boot. Each route has at most one ordinary
queue request plus up to 16 independent settlements. A global cap of
4,096 pending requests refuses new Link admission
(`amqp:resource-limit-exceeded`) and defers pump work while full.

At its deadline a request is classified by an atomic take-back from the
exchange: still there as a request means **not executed** (the queue never
took it and never will); a written result means **known** (used as the
reply); absent means **uncertain** (taken, not answered). A queue DOWN is
classified the same way.

| Request | Not executed | Uncertain or queue DOWN |
| --- | --- | --- |
| `enqueue` (publish) | the Transfer is settled `Released`; the Connection survives and the sender may resend | close the publishing Connection without a disposition (unknown outcome, as before); no fence |
| `register` (attach) | reject the Link and fence the queue | reject the Link and fence the queue |
| `park`, `resume`, `settle`, `claim`, pump `status`, unfit `settle`, cleanup `disconnect`, `watch_ack` | fence the queue | fence the queue |
| restore `watch`/`watch_ack` of a fenced queue | re-probe | re-probe |

Fencing kills the lease anchor, releases volatile claims, parks durable
leases, detaches Links with `amqp:internal-error` and refuses new attaches.
At admission the queue checks that the lease owner is still alive. This
rejects a stale settlement even if it arrived before the owner's DOWN
notification. Writes admitted before the owner died can still commit.
Status reports `:unavailable` until probe and restoration complete.
Fencing also abandons the queue's pending requests. The Manager issues
`Released` for unexecuted `enqueue` and durable `publish` requests
**before** initiating the publisher Link's Detach. The same outcome can
follow a request's own deadline without a fence. The
[stage events](TELEMETRY.md#durable-queue-and-storage-timing)
distinguish the two paths. A disconnected sender may miss the disposition.
Late replies from a fenced queue are
ignored. A late `register` reply for a route that is gone issues a
`disconnect`, so no lease is orphaned. If the Manager dies, a request the
queue has not taken never executes, and the killed anchor returns every
claim. Messages whose settlement was lost are redelivered (at-least-once);
nothing here is exactly-once.

`amqp10_status/1` adds `queue_requests` (pending count) and `queue_fences`
(cumulative count). Each queue's value is a status map, `:unavailable`
(fenced) or the new `:unresponsive` (not fenced, missed the status deadline).
The 750 ms queue deadline starts at public API entry, before supervisor and
listener discovery. All queue requests share that deadline, reserving 250 ms
of the one-second target for scheduler delay and collecting results. Blocking
supervisor or listener calls can exceed this target. Also,
the Manager round trip keeps its 5-second call timeout, so if the Manager
itself is unresponsive, `amqp10_status/1` can still wait up to 5 seconds (and
then reports `{:error, :timeout}`). A missing broker still reports
`{:error, :not_running}`. Callers that handled only the latter error need
to handle the timeout separately from a stopped service.

Upgrade note (S3): hosts matching queue status values must handle
`:unresponsive`, and a definitively not-executed enqueue is now settled
`Released` instead of closing the publishing Connection. Wire behaviour is
otherwise unchanged.

Evidence: local fault-injection tests B1–B8 (`amqp10_availability_test.exs`,
`amqp10_boundaries_test.exs`, `amqp10_manager_requests_test.exs` with a
stand-in queue that takes a request and never answers, and the pure
`queue_requests_test.exs`) cover the async Manager, fences, Released before
Detach, restore deadline and re-probe, and `:unresponsive` status; they are
recorded in the [S3 plan execution log](superpowers/plans/2026-11-13-s3-amqp-reconnect-manager.md#execution-log)
and passed in Tests run 43223447801 and the `checks` job of CI run
43223448120 for `375f677`. The `interoperability` job of that run, which
reruns the Proton → broker suites against this Manager, passed.

## Local durable queues

Add `persistence: [directory: "/var/lib/my-app/amqp", stream_id: "my-app/amqp-primary"]`
inside the `:amqp10` configuration to select `profile: :local_durable`.
The parent must exist. A real opaque WAL at the base directory establishes
exclusive broker ownership and its stable stream identity. Each preconfigured
queue has a hashed child directory and its own logical-event WAL. Directory
aliases and a second broker with a different queue list cannot share ownership.
The profile is local Linux with actual file and directory synchronization.
Follow the [native build and lock migration guide](qualification/2026-12-26-linux-locks.md)
before opening an existing store.

Durable-header messages are admitted in this mode. Queue transitions append
real protocol-independent Queue.Event values and synchronize their selected
durable-through boundary before delivering claims, notifying watchers or
sending publisher Accepted. The internal queue receipt is
`{:ok, {:accepted_durable, commit_ref}}`. Original encoded messages, stable queue
incarnation/identities and exact retirement/rejection/release/Modified decisions
are retained. Append ordering alone never establishes successful acceptance.

Fresh [lease registrations](#persistent-lease-identity-and-expiry)
form separate groups. The first posts an immediate mailbox marker and
the group stops at 16 requests, 8 MiB, a conflicting command or the
remaining WAL budget. Admission includes both frames, a restart
deadline and a future disconnect per lease. Replacements, expiry work
and tight record or log limits take the isolated path, which can require
two separate commits. Registering a new ID skips the claim scan and the
exclusion cleanup that a replacement still needs.

A queue batches adjacent enqueues, single-credit claims, Retire settlements
and publication receipt removals that arrive before the flush. A group can
mix all four in FIFO order. The limit is 16 requests, an 8 MiB budget
or available log headroom, whichever comes
first. Claims also charge their retained reply and crash-release reservation.
Ordinarily an idle consumer proceeds directly and a group posts an
immediate flush message. At group admission, at least two consumer leases
must be registered, excluding publishing Targets, to delay a flush.
Either of the following conditions then activates a single 1 ms timer.

- The last two successful event commits each spent at least 4 ms
  synchronizing the WAL, checkpoint and directory. At least two committed
  messages remain, including claims.
- The last four such commits each spent at least 800 µs synchronizing.
  At least two messages remain **ready**. This longer streak keeps a queue
  holding only in-flight claims off this path.

A faster commit resets the corresponding streak. A commit with no timing
sample resets both. A no-op preserves both. The timer is a scheduling
target and actual wait depends on the mailbox and scheduler.
There is at most one flush wakeup per queue. Each group has a unique marker.
A stale wakeup re-arms the current group immediately without splitting it
or starting a second timer. Full batches, direct `Queue.status/1` and
`Queue.watch_ack/2`, recovery probes, multi-claims, other settlements,
disconnects, maintenance timers, monitors and due expiry cross the
barrier first. Large individual events retain the configured record limit.

During ordinary scheduling the Manager needs a fresh view of available
capacity and demand. A `:pump_status` hint can share a group with
[operational queries](TELEMETRY.md). It reflects the entire committed
group after expiry. It skips the publication age scan. Between groups the
queue reads the compact fields from its private table at the request's
mailbox position. Each committed state replaces those fields. A due
expiry requires a sweep and a fresh hint. Public status still visits
the owner and reports a missing response explicitly. One pending
`:pump_ack` can wait for the same commit. The queue sends any notification,
clears the watch and replies to the Manager, which schedules another wave.
A second acknowledgement forces a barrier. The owner stores the one
pending acknowledgement and up to 16 shared observers in separate
private ETS rows while a group is open. Joining a group can therefore
avoid copying committed and provisional messages. Only the queue owner
can drain the rows. A seventeenth observer forces a barrier. Even after
an uncertain sync the owner clears both rows. Hints then show zero free
capacity and operational queries report storage failure. An acknowledgement
only re-arms notifications. An empty single-credit claim
uses a request slot without emitting a record. It sees the prefix at its
original position even when later enqueues join the group.

Enqueues in the same group share the last durable CommitRef. A successful
claim, settlement or watcher notification waits for the same sync boundary.
Uncertain writes freeze that queue. A publishing Connection closes without
an outcome. Recovery can replay a complete prefix of a partially written
group. Applications must reconcile uncertain outcomes.

### Consumer capacity checks

An idle ordinary consumer needs a committed scheduling hint before
claiming work. When one consumer has already requested a hint in this
wave, peers on the same queue can join without another preliminary
Connection call. When the exact ticket already awaits a response, a
subsequent wave can skip the duplicate probe. A partially dispatched
batch cannot establish that a ticket still has a turn. A later wave
retains its normal checks in that case.

The Manager still rotates tickets by generation and checks the live
Link, current credit, drain token and session capacity at dispatch.
Zero credit alone cannot start a regular wave. Pending deliveries,
recovery, settlement overlap and replay keep their existing checks.
The Manager does not cache the result of a capacity call.

### Sharing a retirement with the next claim

When adaptive waiting is active and ready messages outnumber consumers,
one ordinary, non-recoverable receiver can use fresh credit after an
Accepted outcome to request another claim behind that retirement. The
Manager checks Session and Link capacity and excludes drain. The queue
checks the original delivery and generation against committed state and
requires its removal in the current adaptive group. The new claim must
leave at least one ready message and one in-flight slot per registered
consumer in aggregate. The queue checks lease ownership, exclusions,
expiry and log headroom again. These checks do not reserve particular
messages for individual consumers.

A miss consumes no message or credit. The Link returns to the normal
rotation. On success the retirement and claim still produce two ordered
WAL records. Delivery waits for their shared sync and another capacity
check. A follow-up claim cannot trigger another shortcut. Recovery,
sparse arrivals and drain continue through the ordinary rotation.

### Publisher scheduling

The Manager keeps each Link and its compact scheduling entry together
in a private ETS row. One callback can update a Link without copying
every other Link's recovery data. The first pump slice collects eligible
consumers and resumable outcomes. Wakeups before that slice coalesce.
Changes during a split wave can request one more pass.

The Manager gives each publishing Link a ticket when it becomes eligible
for its next grant. A ticket lasts until demand succeeds or the Link
goes away. Each pump gathers waiters across all batches before asking
for queue status. It snapshots ordinary publisher tickets together at
the end of the wave. A publisher with no spare Session or Connection
capacity waits for a release. A previously blocked queue can still be
checked so its oldest ticket can regain priority. Consumers rotate first,
then publishers in ticket order. A wakeup during a split status response
requests a follow-up for that queue alone. Each slice checks attachment
and ticket identity again before acting. `max_pump_actions` bounds direct
route visits and status dispatches per slice. Selecting compact keys and
ordering tickets still scale with the number of Links.
A status reply belongs to one attachment and grant round. Replies from
different queues can race. The Manager leaves a slot for each older
eligible waiter up to its Session's free budget. A full or throttled queue
temporarily yields its place. A later positive status restores the original
ticket. An unresponsive queue is subject to the queue request deadline.

For ordinary traffic and durable traffic alike, reservations start before
the demand command. A clipped grant returns the difference. A transfer
replaces its reservation with an admission or an outstanding receipt.
Detach and connection loss release active slots. Parked records continue
to occupy storage. An agreed recovery uses the shared Session and
Connection budgets even when it bypasses the queue's free-space check.

For a queue with C consumers and P active publishing Links, a single
durable Link can use its configured window subject to available space.
When C is positive and a retirement occurred within the last 500 ms, a
new normal grant for that lone publisher is additionally limited to
`max(4, 2 * C - ready)`. This leaves small windows unchanged and reduces
burst size while a backlog drains. All existing capacity limits still
apply. A claim alone cannot enable this rule. Expiry of the progress
interval restores the previous ceiling. Recovery of agreed outcomes
and timed probes keep their own paths.
When P exceeds one, a grant is capped at `max(1, floor(2 * C / P))`
while consumers are present. With no consumers the Manager divides the
remaining per-grant ceiling by P, with a minimum of one if capacity allows.
The Manager counts active Links even while they settle. This keeps a
fast Link from consuming a slow Link's share every round. Ordinary Links
still receive one slot at a time. There is no cross-queue delivery order.

An already deferred ordinary publisher can stay blocked using only its
current ticket, deadline and queue pressure. The Manager verifies the
queue, Link identity and original ticket in its private route index.
A closing connection or full queue needs no extra retry timer. Every
possible grant still reloads the active route and checks capacity,
Session and Connection budgets and older eligible tickets. A pressure
check cannot issue demand by itself.

While consumers make progress, the Manager defers new publisher credit at
two ready messages per registered consumer. A durable queue also defers at
four combined ready messages and outstanding grants per consumer, or when
outstanding grants cover the free message slots in the current status reply.
The count includes every reserved slot from demand through settlement
and durable receipt retirement. Later publishers see grants made earlier
in the same wave. With registered consumers, once progress expires, each
waiting publisher can exceed the shared budget by one slot. The per-Link
maximum is independent of that soft queue-wide budget. The first durable claim request
starts a 500 ms grace period. A successful claim or retirement renews it.
Empty retries cannot extend it, even if all claim slots are full. A memory
queue uses 100 ms following retirement.

A deferred publisher becomes eligible for a probe after one second. When
the durable queue has at least two ready messages per consumer and a
retirement in the last 500 ms, probes wait for the backlog to drain.
Claims alone cannot extend this guard. Otherwise, while the soft window
is full a durable queue allows one probe per 100 ms across all publishers,
considering older eligible tickets first. Status exposes `waiting_publishers`,
`deferred_publishers` and `publication_slots`. See the
[wait and commit measurements](TELEMETRY.md). A one-second wait
does not guarantee a grant. This prevents a burst when many deadlines expire
together. Memory queues keep the per-publisher fallback. Normal grants resume
when pressure eases, progress expires or the last consumer leaves. Existing
credit and hard queue capacity checks still apply. See the
[short-run comparison](qualification/2026-12-26-phase4.md).

Startup streams and validates history, reconstructs bounded queue state and
releases volatile and expired leases through synchronized events before serving
traffic. Live durable Sources and Targets follow the recovery rules above. A broker owner
or whole BEAM failure can redeliver an unsettled claim without losing
authoritative bytes or Modified failure counts
and annotation deltas. Unknown writes/synchronization poison the queue and
suppress successful effects; a timed-out possible operation remains unknown.
Only an incomplete or invalid tail beyond the confirmed prefix is truncated; a
log with no checkpoint that holds at most a (partial) header is reinitialized.
Durable-prefix corruption, any other log without a checkpoint, or an
incompatible queue identity/configuration rejects startup.

`:max_record_bytes` defaults to 2 MiB and `:max_log_bytes` to 1 GiB per queue.
They are finite admission bounds; size a record for the logical event framing
as well as the message bytes. Since 2026-11-08 the queue WAL is compacted, so
`:max_log_bytes` is no longer a lifetime cap. On open and before an append,
a log occupying at least half its limit and at least twice its compacted
base is a candidate for compaction. The new base contains the identity
event followed by `queue_snapshot/v1` chunks (deterministic ETF, decoded
with `:safe`, compressed ETF refused). Replay restores state and counters.
Opportunistic compaction skips a snapshot that would grow the log. A valid
short history can therefore still reopen even when its snapshot is too
large. If the append does not fit, the complete next state can replace
the previous generation atomically.

Before confirming a transition with active leases, the queue budgets for
crash deadlines and eventual claim and consumer releases. Near the limit,
it measures the events or checks that both suspended and released states
can be installed as new bases. If neither fits, admission fails. An old full log can still
require increasing `:max_log_bytes` to release leases or resume consumption.
A failed compaction poisons the queue. See [ADR 0008](adr/0008-local-durability-profiles.md) for the commit
design. Evidence: `queue_compaction_test.exs` (platform-independent) and
`durable_queue_test.exs` plus the storage WAL tests, which are Linux-only and
passed for `696dca0` on a local NixOS Linux host on 2026-11-08. Dead-letter actions, distributed
durability and hardware power-loss qualification remain outside this increment.
G6 integrated gates and installed consumers are recorded separately from
focused Proton/process/VM recovery evidence.

## Optional WebSocket endpoint

[Reproduce the separate WS and WSS checks](../scripts/qualification/amqp_wss.md)
with an external Gaoxy host, the Elixir client and Qpid Proton.

Mount `GravitonMQ.AMQP10WebSocket` as a Plug on Gaoxy HTTP with
`instance: broker` and the desired path (clients default to `/amqp`).
The host owns TLS, origin checks and HTTP access policy. Use a trusted
HTTPS scheme for WSS. The AMQP authenticator sees the peer IP and
`:ws` or `:wss`, with no verified peer certificate. The same connection
pool, SASL policy and queue authorizer serve both transports. An insecure
PLAIN mount requires explicit opt-in. The host must support Gaoxy write
receipts. The writer waits for a successful push before releasing credits.

Require the case-sensitive `amqp` subprotocol and binary messages.
Send each eight-byte SASL or AMQP protocol header separately. Protocol
frames may span messages or share a message. `max_message_size` defaults
to 1 MiB. Align this with the AMQP input and frame limits on both ends.

## Bounds and transport

Defaults are 64 connections, 16 concurrent authorization tasks and a 2-second
authorization/handshake bound. Each queue allows 10,000 messages, 64 MiB of
logical charged data, a 1 MiB charged message limit, 1,024 consumer leases and
1,024 inflight claims. Charges include content, identities, index and mutation
data. They differ from AMQP wire message-size limits. Small queue limits also
reduce advertised inbound message capacity. Over-capacity admission fails
explicitly; an already queued message that cannot fit a receiving Link remains
queued and that Link receives an error.

Pure Endpoint/SessionEngine limits separately bound sessions, links, windows,
fragments, incoming/outgoing bytes, ledgers, pending operations and reserved
control writes. Running shells bound input bytes, per-turn frames, command/
event handoffs, writer frames/bytes and pump route inspections. Slow or failed
socket writes do not block queue transitions. Local shutdown deadlines and
lease cleanup are finite; an uncertain local queue cleanup fences that queue
(above), whose killed lease anchor releases the leases, so none remain orphaned.
A Connection that misses the 25 ms capacity query is skipped for that pump turn
and retried after 50 ms; it is not closed. Socket input is event-driven with
`active: :once`, re-armed only after bounded input drains, with no periodic
polling (`connection_input_test.exs`).

The shared decoder bounds zero-width array elements (constructors `0x41`–`0x45`)
by `Codec.Limits.max_zero_width_elements` (default 65,536), cumulatively per
top-level decode (one performative) and shared across all sections of one
message, one annotation check and one raw composite-field walk;
excess fails with `:zero_width_element_limit` before allocation. Begin accepts
any uint incoming/outgoing window. After a clean local Detach, in-flight peer
Flow/Transfer for that handle is tolerated until the peer's Detach; such a
Transfer still counts against the Session window and delivery-id sequence.
After an error Detach, errant-link handling is unchanged.

TCP listeners default to loopback and port zero. TLS is opt-in:

```elixir
listeners: [[
  transport: :tls,
  ip: {127, 0, 0, 1},
  port: 5671,
  tls_options: [certfile: ~c"server.pem", keyfile: ~c"server.key"]
]]
```

TLS listeners (S1b, 2026-11-13) accept through `hell` with
`ex_ssl`; the runtime neither references nor starts OTP `:ssl`, and the host
does not need to start it. They negotiate **TLS 1.3 only**: TLS 1.2 and older
clients are refused during the handshake. `tls_options` are validated before
any socket opens against the same allowlist as MQTT (see the key table in
[MQTT_BROKER.md](MQTT_BROKER.md)): `certfile`, `keyfile`, `cacertfile`,
`cert`, `key` (an in-memory private key is accepted), `certs_keys`,
`password`, `cacerts`, `verify`, `fail_if_no_peer_cert`, `depth`, `ciphers`
(TLS 1.3 suites), `versions` (exactly `[:"tlsv1.3"]`),
`alpn_preferred_protocols`, `sni_hosts` and `sni_fun`, with a required default
identity. Any other key, including the OTP `:ssl` options this listener used
to pass through (`verify_fun`, `partial_chain`, `crl_check`, TLS 1.2
`versions`, `depth: 0`) and socket options, fails start with
`{:unsupported_tls_option, key}`. `active_chunk_size` is owned by the runtime
and rejected from users: the runtime sets 16,384 bytes per active-once
delivery, so `max_input_bytes` behaves as on TCP. Malformed values fail with
`{:invalid_tls_option, key}`; errors carry the key only. Unreadable files, a
bad key or a wrong password fail with `{:listener_setup_failed, :tls}`.

There is no TLS session resumption and no client-certificate revocation
checking. `connect_timeout` (default 2,000 ms, 1..3,000) bounds the TLS
handshake, including the server flight and `sni_fun`; the protocol-header
deadline starts after it, so a client gets at most 2 × `connect_timeout` for
TLS plus its header. Concurrent TLS connections per listener, handshakes
included, are bounded at `max_connections + 3`. A failed handshake closes
only that socket and emits no endpoint event. A TLS listener failure closes
that listener's live connections, as for TCP; the Manager and queues
survive. This anonymous profile does not convert a client certificate into
an application principal. Peer trust and hostname verification belong to the
connecting client; the independent Proton tests cover trusted and wrong CA
behavior. Callbacks and message content are excluded from ordinary OTP status,
debug-ring state/events and sanitized failure details.

The [clause inventory](qualification/2026-10-30-amqp10-requirement-inventory.md)
records selected-profile obligations and their source/unit/peer/recovery
evidence. Shared scalar/array wire support and opt-in local persistence have
dedicated tests; see [G6 qualification](qualification/2026-10-30-g6-local-durability.md)
and the [G7 local record](qualification/2026-10-30-g7-local-qualification.md)
for exact source, resource/model/fuzz/soak and installation evidence. See [Phase 5](qualification/2026-12-26-phase5.md)
for the current queue batching and upgrade checks.
Transactions, clustering, Raft, management UI and bridges are outside the Goal.
