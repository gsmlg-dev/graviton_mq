# Independent AMQP 1.0 client

`graviton_mq_client` installs a native, host-supervised AMQP client without
broker runtime, storage, listeners, or a broker Application. It shares the
pure AMQP Endpoint and SessionEngine with the broker role. Starting
a client opens an outgoing network connection; it does not start a broker.

For WebSocket connections start the host-provided `:http_web_socket`
application first. Select `transport: :ws` (port 80) or `:wss` (443, verified
TLS), with `websocket_path: "/amqp"` by default. The path is part of the
checkpoint identity. The HTTP driver must support acknowledged sends and
receives. A missing driver returns `{:error, :http_web_socket_unavailable}`.
Use the [amqp subprotocol](AMQP10_BROKER.md#optional-websocket-endpoint).
The existing SASL and AMQP operations are unchanged.

```elixir
alias GravitonMQ.AMQP10.{Outcome, Value}
alias GravitonMQ.AMQP10Client, as: Client

children = [
  {Client, container_id: "orders-worker", host: "broker.example", port: 5671,
    transport: :tls, observer: self(),
    tls_options: [cacertfile: "/etc/ssl/broker-ca.pem"]}
]

{:ok, host} = Supervisor.start_link(children, strategy: :one_for_one)
[{_, client, _, _}] = Supervisor.which_children(host)
# Wait for {:graviton_mq, client, {:connected, remote_container_id}}.
{:ok, opened} = Client.open_session(client, 1)
# Wait for {:graviton_mq, client, {:operation, opened, {:ok, 1}}}.
{:ok, attached} = Client.attach(client, 1, "orders", :receiver,
  address: Value.string("orders"), max_message_bytes: 65_536)
# Wait for attachment's operation completion before granting credit.
link = {Value.string("orders"), :receiver}
{:ok, requested} = Client.request(client, 1, link, 1, 65_536)
# Deliveries include {client, session_id, token}; retain that opaque reference.
# {:ok, settled} = Client.settle(client, delivery_reference, %Outcome.Accepted{})
```

The host owns the observer process and must keep it alive. Under a supervisor,
set `:observer` explicitly to the intended application receiver. The child
specification captures its creator as the default observer; it never chooses
the child-starting supervisor. `:name` is an exact OTP name and `:id` an
optional supervisor child identity. No string is converted to an atom.

## Operation and delivery responsibility

All commands return admission `{:ok, reference}` or an immediate local
`{:error, reason}`. Admission does not imply peer acceptance. Completion goes
to the calling process:

```elixir
{:graviton_mq, client, {:operation, reference, result}}
```

`open_session`, `attach`, `detach`, `end_session`, and `close` wait for the
corresponding peer handshake. `send_message/5` accepts authoritative encoded
format-zero message bytes and completes with a terminal `Outcome.Accepted`,
`Rejected`, `Released`, or `Modified` after settlement. For a durable Target,
the sender must also write its final Disposition successfully. `Received`
progress and a successful Transfer write alone do not complete publication.
No outcome proves consumer business processing. Disk durability depends
on the broker storage profile and message durability.

A never-emitted operation fails with `{:error, reason}`. A possibly emitted
operation interrupted by timeout, transport loss, or endpoint closure returns
`{:unknown, reason}`. If a terminal outcome is already known but settlement
is interrupted, `{:error, {:outcome_known, outcome, reason}}` preserves it.
The client never automatically replays an uncertain publication.

### Publisher backpressure

Use `try_send_message/5` with the same arguments as `send_message/5` when
the caller should retain work until the Link can start a Transfer. The owner
checks admission and starts the send in one turn, so concurrent callers
cannot each consume the same credit. An otherwise valid send that would
wait for Link credit, a Session window or writer capacity returns
`{:error, :backpressure}`. It leaves no queued bytes, operation, timer,
delivery tag or checkpoint record. No completion follows. The caller can
retry the same tag and recovery ID after another operation completes or
after a bounded delay. Limit the overall retry time. An undersized writer
budget may never fit the first Transfer. A call timeout or exit leaves the
outcome unknown because the owner may still execute a queued command.
Only an explicit backpressure refusal gives the retry guarantee above.

Local limits and validation errors such as `:operation_limit` and
`:send_not_admitted` still apply. An admitted send returns
`{:ok, reference}` and uses the usual completion, timeout and recovery
rules. Checkpoint and socket writes can still take time. Later fragments
may wait for more Session window. Use `send_message/5` to allow bounded
queueing before the first Transfer and `resume_message/6` for recovery.

#### Per-sender publication window

Set `publication_window` on the client at startup. The setting applies
independently to every attached sender, shared across all callers.
It covers new `send_message/5` and `try_send_message/5` requests through
their terminal operation result. A queued message consumes a slot. So does
a fragmented or unsettled send. The setting does not change negotiated
credit, the broker's durable Target limit (default one), or the existing
limits for `resume_message/6`. Explicit recovery can make progress even if
new work is blocked.

| Setting | Admission |
| --- | --- |
| `:default` | Existing operation, byte, delivery and recovery limits only |
| `{:fixed, k}` | At most k outstanding new sends per Link |
| `{:adaptive, k}` | At most k, with new starts limited by current Link credit, Session frames and writer headroom |

Both limits accept integers from 1 through 65,536. Stricter limits still
apply. This range is a configuration bound. The durable Target supports
up to 16 outstanding deliveries. The optional check happens after local
tag, recovery ID and owner capacity checks and before the protocol engine
validates the full message. A refused message can still fail validation
when retried.

In adaptive mode an idle Link can queue one ordinary send even at zero
credit. An immediate send always needs an actual first Transfer. Otherwise,
add the number already started to the smallest of available credit, local
and peer Session frames, and writer slots. The writer estimate respects
control reserves and the Session write cap, allowing 64 bytes per potential
start. It cannot predict actual fragment sizes. When credit alone runs
out, allow one waiting send if the last Accepted completion was within
10 ms and the estimated interval is at most 10 ms. The second Accepted
completion sets the first estimate. Later gaps contribute one eighth of
the updated average. Another outcome resets the estimate. Clamp the result
between one and k. A smaller window never cancels previously admitted work.

Both APIs return `{:error, :backpressure}` when the window is full. Bound
the caller's backlog as well. For example, retain one deferred publication,
wait for an outstanding completion, then retry the same bytes and identifiers
with the time remaining from the original submission. A refusal has no
completion of its own. Avoid retry loops on unknown outcomes.

`publication_status(client, session, link)` returns `{:ok, snapshot}` on an
active sender or `{:error, :unknown_sender}` otherwise. The snapshot includes
`setting`, `window` (nil for the default), `credit`, `session_frames`,
`writer_frames`, `pending`, `queued`, `unsettled`, `oldest_pending_us`,
`oldest_wait_us`, `waiting_on`, `refusals` and `completion_interval_us`.
Pending equals queued plus started but unfinished. Ages start at admission
and are zero for an empty population. The waiting reason is nil without a
queued head. Refusals count both backpressure paths. History ends at Link
teardown or suspension, Session loss or Connection loss. No status call
reserves a slot. Query sparingly as ages scan the client's live sends.
See [telemetry](TELEMETRY.md) for the exact timing boundaries.

### Receiving deliveries

The observer receives:

```elixir
{:graviton_mq, client,
 {:delivery, delivery_reference, session_id, link_identity, original_bytes,
  %{message_format: 0}}}
```

`request/5` reserves finite delivery slots and worst-case message bytes before
granting Link credit. Session windows separately count Transfer frames.
`settle/3` explicitly accepts, releases, rejects, or modifies a delivery.
Original encoded message bytes remain authoritative, including across
fragment assembly. Local/remote channels and handles are independent;
Links remain Session-owned data.

## Limits, transport and initial profile

Defaults are 64 host operations, 16 Sessions, 16 Links per Session, 64 outgoing
and 64 incoming deliveries per Session, a 1 MiB message bound, 4 MiB retained
bytes per direction per Session, a 64 KiB incoming frame bound, and a 1 MiB
input buffer. A turn processes at most 32 envelopes; socket reads remain
passive while buffered envelopes drain. Finite writer pools retain capacity
for control/Close frames. Fragmentation follows the peer's advertised frame
bound; the local bound applies only to incoming frames.

Use `session_options` for Session limits, `:timeout` on individual operations,
and `operation_timeout_ms` for the endpoint default (10 seconds). Session
`operation_timeout` overrides that inherited default. Idle deadlines and
heartbeat writes use generation/token-fenced timers. Owner/observer shutdown
closes the actual socket and cancels timers. `status/1` exposes bounded counts,
without payloads or credentials; OTP status and failure reports are redacted.

TCP defaults to port 5672, TLS to 5671. TLS verifies the certificate chain and
hostname using system CAs or a supplied CA. `verify_none`, disabling SNI, and
overriding owner framing/read/write options are rejected.

The client supports raw AMQP protocol ID 0 (`sasl: :none`, default) or SASL
ANONYMOUS/PLAIN (S2, 2026-11-12, unreleased): `sasl: :anonymous |
{:anonymous, trace} | {:plain, user, password} | {:plain, user, password,
authzid: id}`. The password may be a zero-arity function; it runs once per
connect in the owner, after the socket connects and before the `sasl_timeout`
deadline (default 5,000 ms, 1..10,000) is armed, so it must return promptly.
PLAIN over `:tcp` or `:ws` requires `allow_insecure_plain: true`; invalid
values and PLAIN credentials whose sasl-init would exceed the 512-octet SASL
frame fail `start_link/1` with `{:error, :invalid_options}`. The sasl-init
hostname is the configured Open `hostname` (or absent). A SASL client never
falls back to raw AMQP: it disconnects with `{:sasl, :auth | :sys | :sys_perm |
:sys_temp | {:unknown, code}}`, `:sasl_not_offered` (the peer answered
`AMQP 0 1 0 0`), `:sasl_mechanism_not_offered`, `:sasl_protocol_error` (for
example a sasl-challenge), `:sasl_timeout` or `:invalid_sasl_credentials` (a
provider raised or returned a non-binary), and `{:connected, _}` is sent only
after Open. The credential, or its provider, stays in redacted owner state for
the connection lifetime; an evaluated provider result does not outlive
sasl-init. EXTERNAL, SCRAM and the TLS-upgrade header are not implemented.

The current profile uses format-zero messages, nontransactional unsettled
senders, static termini and no filters. Either role can request a recoverable
peer terminus. Durable Targets use receiver-settle-mode second. Other Links
use receiver-first settlement.
Unsupported negotiation is rejected explicitly. Reconnect is opt-in (below).
On the original Session, only quiescent Links support suspend and reattach.
[Receiver Link recovery](#receiver-link-recovery) and
[sender Link recovery](#sender-link-recovery) can preserve up to 64 unsettled
tags per Link across Connections. Durable senders are limited to 16.
For [client process restart](#client-process-restart),
enable the optional local checkpoint.
Broker queue persistence is a separate responsibility. General homogeneous arrays and all scalar wire
families are available; application properties still require simple scalar/null
values. Exact flow/sequence/failure evidence and its limits are recorded in
the [clause inventory](qualification/2026-10-30-amqp10-requirement-inventory.md).
This bounded profile does not claim every AMQP 1.0 feature.

## Reconnect (S3, 2026-11-13, unreleased)

A reconnect is a **new AMQP Connection**: new socket, a full TLS handshake,
a new SASL exchange, a new protocol header and Open. The Sessions and Links on
it have fresh handles and delivery IDs. By default the peer discards Link
state on disconnect. Either role can explicitly negotiate its bounded
recovery profile below. Delivery remains at least once. Deduplicate by an
application identity when processing has external effects.

```elixir
{GravitonMQ.AMQP10Client,
  container_id: "orders-worker", host: "broker.example", transport: :tls,
  observer: self(),
  reconnect: [max_attempts: 5,     # 0..100, default 0
              delay: 250,          # 1..60_000 ms, default 250
              max_delay: 5_000]}   # delay..60_000 ms, default 5_000
```

The delay before attempt *n* is `min(max_delay, delay * 2^(n-1))`, the MQTT
client's formula, with no jitter. The attempt counter resets to 0 when the
peer's Open arrives, not at TCP connect, so a peer that accepts TCP and then
refuses SASL or Open cannot reset the budget. An unknown key or out-of-range
value fails `start_link/1` with `{:error, :invalid_options}`. The default
`max_attempts: 0` keeps the previous behaviour: one connection, then a stopped
but inspectable owner. `connect_timeout`, `sasl_timeout` and the Open deadline
apply to each attempt.

### Retry classification

| Disconnect reason | Action |
| --- | --- |
| `:closed`, `{:transport, _}`; `{:connect, r}` for `r` in `econnrefused`, `econnreset`, `econnaborted`, `ehostunreach`, `enetunreach`, `nxdomain`, `timeout`, `etimedout`, `closed`; `{:write_failed, _}` except an encode failure | retry |
| receive idle timeout, Open timeout, `:sasl_timeout`, `{:sasl, :sys_temp}` | retry |
| peer Close with `amqp:connection:forced`, or a peer Close without error that the host did not request | retry |
| `{:sasl, :auth \| :sys \| :sys_perm \| {:unknown, _}}`, `:sasl_not_offered`, `:sasl_mechanism_not_offered`, `:sasl_protocol_error`, `:invalid_sasl_credentials` | terminal |
| any other `{:connect, _}`, including TLS alerts (verification, hostname, protocol) | terminal |
| decode or protocol errors, a peer Close with any other condition, an encode `{:write_failed, _}`, `:owner_stopped`, host `close/1` | terminal |

The Endpoint reports a Close the client itself started as
`{:disconnected, :normal | :close_timeout | :closed}`, never as
`:idle_timeout` or `:open_timeout`. The owner therefore records why it began
closing (host close, receive idle, Open timeout or protocol error) and
classifies on both; the `{:disconnected, reason}` event keeps the Endpoint's
reason. A terminal reason or an exhausted budget leaves the owner with
`owner: :stopped`: it holds no socket or timer, keeps answering `status/1`
and does not exit. The host decides whether to stop or restart it.

### Owner phases and commands

`status/1` reports `owner: :connecting | :active | :restoring | :offline |
:stopped`, beside `phase` (the Endpoint phase, unchanged), `generation`,
`attempt`, `next_retry_ms` (remaining backoff, or `nil`), `intent: %{sessions:
s, links: l}` and `restoring` (outstanding restoration items). It shows no
host, credential, address or payload.

- During the initial connection, commands keep the Endpoint's answers
  (`{:error, :not_connected}`). After a loss, in `:offline` and while
  reconnecting, every command returns `{:error, :disconnected}` at once;
  nothing is queued.
- While restoring, a command on a Session or Link still waiting for
  restoration returns `{:error, :restoring}`. With persistence enabled,
  `open_session/3`, `attach/5` and `recover_link/4` also return that error
  for new identities until `{:restore_complete, _}`. This reserves capacity
  for saved declarations waiting in later batches. Already restored Links
  can send, request credit and settle deliveries during restoration.
- `close/1` in any phase cancels the retry timer and stops the owner. While
  offline or reconnecting it replies `{:ok, ref}` and sends
  `{:operation, ref, {:ok, :closed}}` at once. A `close/1` issued while the
  Endpoint is already closing (after an idle or Open timeout or a protocol
  error) is accepted, is final and completes with `{:ok, :closed}` once the
  transport is released; the owner does not reconnect (`0312b11`).
- Delivery references carry the Connection generation and Session incarnation.
  `settle/3` with a reference from an earlier Connection or ended Session
  returns `{:error, :stale_delivery}` and writes nothing, even if the host
  reuses a Session ID.

### Same-Session Link reattachment

Use `suspend/3` for a quiescent Link with no pending deliveries, partial
transfer or drain. A local receiver must also have exhausted its credit.
Wait for `{:operation, reference, {:ok, link_identity}}` and the observer
event `{:session, sid, {:suspended, link_identity, :link_suspended}}`.
Call `attach/5` again on that Session with the same name, role and address.
This rebinds handles, preserves sender delivery count and requires fresh
receiver demand. A busy Link returns `{:error, :suspend_not_admitted}`.
The peer can decline suspension by closing the Link. This operation is
available only on the default profile and ends with the Session.

Alternatively, call `recover_link(client, sid, name, role)` for a suspended
Link when the host only has its identity and direction. Following AMQP
Transport §2.6.3 Figure 2.36, the client sends Attach without a Target for
a sender or without a Source for a receiver. The peer must supply that
terminus for the same address. An unknown local identity returns
`{:error, :recovery_not_admitted}`. A missing or conflicting peer terminus
completes with `{:error, :unsupported_link}`. After success, grant fresh
receiver credit. A later connection loss restores the addressed declaration
through an ordinary Attach.

### Receiver Link recovery

Use a stable and unique client `container_id`. Enable reconnect to recover
from transport loss. Same-Connection Session replacement also works with
automatic reconnect disabled. Set
`resume_timeout` on a receiving `attach/5` to 1–300 seconds. The broker
must enable [recoverable Links](AMQP10_BROKER.md#recoverable-links).
The Source requests `link-detach` expiry. Add `durable_terminus: true`
to request `durable=2`. The default is volatile. A memory-only broker
refuses a durable Source. The client refuses a downgrade or missing map.
Each opted-in Link can hold up to 64 unsettled tags if both endpoints
allow frames of at least 4 KiB and the local writer has at least 4 KiB
of control capacity after its 512-byte reserve. Smaller limits cap the
active window at 16. Session byte budgets, credit and the actual encoded
Attach size apply independently.
For example, with a 64 KiB message cap, 16 slots reserve 1 MiB. Large names
or long tags can prevent a complete Attach fitting a 512-byte frame.
An oversized map fails as a whole. No tags are silently dropped.

By default the client keeps copied tags and broker identity only in memory.
A changed container produces `{:error, :remote_container_changed}`
before tags leave the client. A reconnect Attach includes a complete map of
binary tags with null state or a Received position, including an explicit
empty map when applicable. Each side may report up to 64 tags. The receiver
forgets local-only tags and ignores sender-only tags without granting replay. Absence from the
map does not prove acceptance. Only common tags resume. Each needs new
credit. A full replay has
`metadata.resumed == true`, its original `metadata.delivery_tag` and a fresh
settlement reference. Settle each independently using `settle/3`. Old
references are invalid. No implicit retry occurs for interrupted publications.

Inspect each `{:restored, ...}` result. An expired or unavailable Source,
revoked permission or changed principal can require a new declaration.
The broker's durable lease alone cannot restore a dead client process.
Receiver Links reject incomplete maps and terminal delivery states in maps.

For a partially received Transfer the live client can retain one first
fragment per receiver, up to 64 KiB. The next Attach can request a suffix
by AMQP section number and byte offset. A peer that chooses to resume there
must echo the exact Received position on the first resumed Transfer. The
client assembles the retained prefix and the suffix once, then forgets the
prefix. An explicit replay from zero replaces the prefix. When a position
is unavailable or would exceed the frame limit, the client requests replay
from zero. Only complete messages reach the observer.

### Sender Link recovery

Use a stable container identity and set `resume_timeout: 30` on a sender
to request a recoverable Target with `link-detach` expiry. The timeout range
is 1–300 seconds. Volatile Targets recover interrupted transfers. Add
`durable_terminus: true` to negotiate `durable=2` and receiver-settle-mode
`second` together. A changed address, timeout, expiry, durability or
settlement mode fails the Link. A persistent client checkpoint is independent
of broker storage.

A GravitonMQ durable Target requires the broker's `:local_durable` profile
and grants one credit by default. Set the broker's
`:max_pending_publications_per_link` to **1–16** to allow a batch of
outstanding publications on the same Link. At most one can have a partial
transfer in progress. The others can have independent `Accepted` receipts.
The client admits up to 16 sends on a durable sender, including pending
operations waiting for credit. Session delivery, byte and operation limits
can further reduce the window. The broker replenishes credit after the
previous grant is exhausted and its receipts are retired.

The broker sends an unsettled outcome. The client replies with a settled
sender Disposition and waits for its write receipt before reporting success.
On write failure, the operation reports
`{:error, {:outcome_known, outcome, reason}}`. The client retains the tag
and digest for reconciliation.
A successful write does not prove that the peer received the frame.
An old receipt can still exist on the broker if the connection fails here.
Before saving a new digest the client blocks immediate reuse of every
settled tag in the current grant until the peer issues fresh credit from
zero with a matching delivery count. This guard retains at most 16 tags
in memory. The application owns tag uniqueness across reconnects,
processes and peers.

The complete recovery Attach must fit the negotiated frame and writer
budgets. With short names and one-byte tags a 512-byte frame can carry
all 16 entries. Longer tags or names may require a larger frame. A
receiver can omit the partial position and request replay from byte
zero. If the full set of tags and terminal outcomes still cannot fit,
restoration fails. For upgrades a sender can still offer up to 64 tags
saved by an older client. At most 16 can appear in the durable Target
reply.

1. On each `send_message/5` supply `delivery_tag: Value.binary(bytes)` with
   at most 32 bytes. Choose a **fresh tag for every logical publication**
   and keep it unique across reconnects and process restarts for as long
   as recovery is possible, even after local success. Retain the original
   complete encoded message in your application. The client
   records the tag and a SHA-256 digest before transmission. It never saves
   the publication body to disk. A publication interrupted after emission
   can still finish with an unknown result.
2. After reconnection inspect the observer's Link restoration result, then
   `{:sender_recovery, sid, link, %{resumable: shared, unknown: missing}}`.
   Both lists contain AMQP binary tags in original admission order. A failed
   restoration can report every retained tag as unknown. A changed container
   cannot receive the saved tags. Target-only tags are ignored. An absent
   tag provides no evidence of acceptance or rejection.
3. For each shared tag call
   `resume_message(client, sid, link, tag, original_encoded_message, options)`.
   Resume the tags in any order. Each call returns a separate operation.
   The options default to `[]`. The client verifies the full digest, then
   waits for fresh credit and session window. It uses a new delivery ID.
   A null state restarts at byte zero. A `Received` position sends the suffix.
   For a shared `Accepted` state on a durable Target the resumed Transfer
   carries **no message bytes**. The broker repeats its unsettled `Accepted`
   without enqueuing the message again. Supplying only a suffix, a different
   message or a tag outside the agreed set fails admission. Use fresh
   delivery tags for new traffic once every required resume has begun
   transmission. A further disconnect retains unconfirmed tags, including
   resumes still waiting for credit. The application must resume them
   explicitly again. If the original bytes are unavailable, detach and
   reconcile the outcome at the application level.
4. Wait for the new operation's own result. There is no automatic resend or
   second completion of the old operation. For persistent publication
   reports, choose a separate `recovery_id` for each attempt. Only send an
   unknown publication as a new delivery if the application can tolerate
   duplicates. Use a stable business identity for deduplication.

The implementation follows [AMQP Transport §2.6.13](https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html)
for complete maps. See the [controlled network tests](../apps/graviton_mq_client/test/amqp10_reconnect_test.exs)
and [independent Proton codec peer](../apps/graviton_mq_client/test/support/amqp_sender_recovery_peer.py).
The latter verifies a reversed 16-entry recovery with 15 payload-free
outcomes, one partial Transfer resuming at byte 12 and out-of-order
Disposition ranges.

### Replacing a receiver Session

Use `replace_session(client, old_id, new_id)` to move all receivers of one
Session to a fresh Session on the same Connection. The old Session must
have at least one Link. Every Link must be an attached, locally declared
receiver with `resume_timeout`. Outstanding operations must finish first.
Unsettled deliveries, unfinished incoming messages and unused credit are
allowed. The new ID must be an unused unsigned 32-bit integer.

1. The client checks that each complete unsettled map fits the peer's
   negotiated frame size. An ineligible Session or oversized Attach returns
   `{:error, :replacement_not_admitted}` before End. Invalid or occupied IDs
   return `:invalid_session_identity` or `:duplicate_session_identity`.
2. On admission the client replaces the saved declaration, synchronizing
   it before sending End if persistence is enabled. Wait for
   `{:operation, ref, {:ok, old_id}}`. This confirms the End exchange only.
   The client keeps the Connection and other Sessions open. The new Session
   reuses the old Session's options and capacity, including at `max_sessions: 1`.
3. Check the observer's `{:restored, {:session, new_id}, result}` and
   `{:restored, {:link, new_id, identity}, result}` events, then
   `{:restore_complete, counts}`. The counts cover just this replacement.
   During replacement, new Sessions, new attachments and another replacement
   return `{:error, :restoring}`. Each recovered receiver requires fresh
   `request/5`, even with `reconnect_credit` configured.
4. For a partial Transfer the receiver may offer a saved in-memory
   prefix. A full replay also remains valid. Only the complete message
   reaches the observer. Settle with its new reference.

An End operation timeout reports `{:unknown, :timeout}` once. The client keeps
the new identity reserved until the peer answers or the connection closes.
A late successful End starts restoration. A peer End error cancels the
replacement. The original Session close deadline still applies. A failed Begin or
Attach drops the failed declarations and reports the failures. The previous
Session is never reinstated. Transport loss during End can report an unknown
operation result. In this case regular reconnect or checkpoint restart uses
the new ID and restores all saved Sessions. Expired or refused Links can
require explicit reattachment. Ordinary `end_session/2` continues to forget
the Session and its Links.

### Client process restart

For an independently supervised Linux client, set
`persistence: [directory: "/var/lib/orders/reader"]`. The parent directory
must exist. Use a private directory for one owner on local storage. See
[Linux lock modes](qualification/2026-12-26-linux-locks.md). The default
is no checkpoint. The default checkpoint limit is 8 MiB and `:max_bytes`
accepts 256–67,108,864 bytes. Budget for every declared Session and Link,
up to 64 tags per resumable Link, 32 additional digest bytes per sender
tag, encoding overhead and unacknowledged publication reports. Synchronous file and directory flushes add latency. A full store
stops the client just like another failed write.

Top-level client options must have unique keys. Duplicate keys fail with
`{:error, :invalid_options}` before dialing or opening a checkpoint.
The versioned checkpoint contains a digest of the client container, exact
configured host, port, AMQP hostname, transport, SASL mechanism and, for
PLAIN, user and authorization identity. Restart with the same values.
The observer, keys, trust roots and credentials come from the new owner.
Passwords can rotate. Use verified TLS to authenticate the broker.
A changed binding fails startup before dialing. With stored declarations
the new Open must present the saved broker container. A mismatch disconnects
with `:remote_container_changed` before any Begin or Attach. The original
record remains available. Persistent mode requires a nonempty UTF-8 peer
container of up to 255 bytes.

The file also contains successful Session and Link declarations, queue
addresses, copied unsettled tags and sender digests. Version 0.6.0
checkpoints remain readable. Do not downgrade a checkpoint containing
resumable senders or more than 16 tags on one Link. Keep a pre-upgrade
backup for rollback. The file never contains credentials, payloads,
old credit, channels, handles, delivery IDs or process references.
Each change is synchronized before its success, delivery or restoration
notification. Detach and End remove declarations before sending the command.
Stopping the process or closing the Connection preserves declarations. To
retire them explicitly, detach or end the Session first. Reopen the directory
only after the old process has exited. A stopped but inspectable process
still owns its lock.

A restarted client with saved declarations restores them after its first
successful Open, with fresh SASL and TLS as configured. It uses the same
restoration events and fresh-credit rules as a reconnect. A previously
issued reference is invalid. Interrupted receiver settlements reconcile
with the broker using the remaining tags. For simultaneous broker restart
also enable a durable Source on a persistent broker. For a partially received
Transfer only the initial tag survives. The sender must restart at byte zero.
An abort removes the tag without delivering partial bytes. Delivery remains
at least once.

For optional publication tracking, pass a unique non-secret binary
`recovery_id` of 1–64 bytes to `send_message/5` or `resume_message/6`.
It is local to this client.
The ID is synchronized before the first write. A terminal outcome class
is synchronized before ordinary completion. On every process restart the
observer gets `{:recovered_publication, id, result}` before dialing. The
result is `:accepted`, `:released`, `:rejected`, `:modified`, `:failed`
(before emission), `{:outcome_known, class}` (settlement interrupted) or
`:unknown`. A crash with a pending record is always unknown. No publication
is retransmitted automatically, including an unknown send. Reconcile such results with
the application before deciding whether to retry. Details such as peer
annotations and error text remain live-only. Without a recovery ID there
is no persistent publication report.

Call `ack_publication/2` after the application durably handles the original
completion or a recovered report. This synchronously removes the record.
Duplicate IDs, acknowledgement of an in-progress operation and more than
`max_operations` retained records are refused. Use a new ID for each
operation. Reusing an acknowledged ID does not provide deduplication.

Corruption, over-limit or incompatible state fails startup. An unsuccessful
checkpoint write emits `{:storage_error, reason}`, suppresses success,
closes the transport and ends the owner normally. A rename or directory
sync failure may leave the new state present on restart. Inspect the
directory and restart after correcting the failure. Use a backup taken
with the client stopped. The checksum detects accidental corruption only.

### Restoration

The owner's bounded **intent** includes each Session's identity and
`open_session` options, and a Link's `{name, role}` identity and `attach/5`
options. An entry is added only when the host's `open_session/3` or
`attach/5` completes `{:ok, _}`, and removed when the host admits
`end_session/2`, `detach/3` or `suspend/3` or the peer ends or detaches that item (with or
without an error). An operation in flight at the loss gets its own
`{:unknown | :error, _}` result and is not restored. The intent stores no credit or credentials.
Recoverable Links add the peer identity and up to 64 tags. A sender retains
one digest per tag. A receiver can retain one bounded volatile prefix.
The number of entries is bounded by `max_sessions` × `max_links`.

After each successful Open of a reconnect, Sessions are reopened in ascending
identity order, and each Session's Links re-attached in their completion
order with the same identity and options. At most `min(8, free operations)`
restoration operations are outstanding, so host commands are not starved.
The observer receives:

```elixir
{:graviton_mq, client, {:disconnected, reason}}
{:graviton_mq, client, {:reconnecting, attempt}}       # only when a retry is scheduled
{:graviton_mq, client, {:connected, remote_container_id}}
{:graviton_mq, client, {:restored, {:session, sid}, result}}
{:graviton_mq, client, {:restored, {:link, sid, link_identity}, result}}
{:graviton_mq, client, {:restored, {:credit, sid, link_identity}, result}} # opt-in
{:graviton_mq, client, {:restore_complete, %{restored: n, failed: m}}}
{:graviton_mq, client, {:reconnect_exhausted, attempts}}  # only with max_attempts > 0
```

`result` is `{:ok, _}`, `{:error, reason}` or `{:unknown, reason}`. A failed
Session or Link is dropped from intent. The Links of a Session that failed to restore are
reported `{:error, :session_not_restored}` and dropped. `{:restore_complete,
_}` follows every reconnect, even with empty intent. The first successful
connection emits it only when restoring persisted declarations. If no `{:reconnecting, _}` follows a
`{:disconnected, _}`, the owner has stopped.

A restoration interrupted by another transport loss is not reported; its
entries stay declared and are retried on the next connection. This includes
an operation deadline or session error that arrives while the Endpoint is
already closing (for example after a receive idle timeout): it counts as an
interruption, not as the peer's decision, and the declaration is kept
(`f96595c`).

Restoration establishes a fresh Connection, SASL and TLS as configured,
Sessions and Links. By default, call `request/5` after a receiver's successful
Link report. To grant fresh credit automatically, set the top-level client
option `reconnect_credit: {slots, bytes}`, for example `{2, 2_097_152}`.
Both budgets are integers in `1..2_147_483_647`. The default is `nil`.
This submits one demand per successfully restored receiver on reconnection,
regardless of old outstanding credit. New declarations and same-Session
reattachments require manual demand. The receiver remains in restoration
until its separate credit report. Wait for that report before requesting more.

Each grant counts separately in `restore_complete`. A successful report
contains `{:ok, actual_slots}` according to the normal message-size and
Session limits. A failed grant reports `{:error, :demand_not_admitted}`
and leaves the receiver attached for a manual request with a smaller budget.
The client never automatically replays publications. Retrying an `{:unknown, _}` send can
duplicate it. Use a stable application identity such as Properties
`message-id` for deduplication, settle redeliveries through their new
references and re-declare failed Sessions and Links.

Each attempt builds a new SASL exchange: a password provider runs once per
attempt, so it may return a rotated secret. Each TLS attempt performs a full,
verified handshake without session reuse; a changed or untrusted server
certificate on reconnect is a terminal TLS alert. One socket and one retry
timer exist at a time; the old socket is closed before the retry is
scheduled, and the timer is cancelled by `close/1`, observer death and
termination.

Limitation (half-open loss): after a silent network loss, a peer may keep the
old Link with the same name and container id until its own connection TTL
expires. Re-attach may then be refused or redelivery delayed; the refusal is
reported per Link through `{:restored, …, {:error, _}}`.

Interop note (Artemis address routing): Artemis 2.41.0 auto-creates a bare
address as MULTICAST when no `default-address-routing-type` is set. A receiver
then gets a temporary subscription queue that is deleted together with its
connection, including an unsettled message, so nothing is redelivered after a
reconnect. Use an ANYCAST queue for redelivery across reconnects, for example
an `anycast://` address with the acceptor's `anycastPrefix`, as the R2 test
does. The client sends no source capabilities to select routing.

Evidence: local tests `amqp10_reconnect_test.exs`, `amqp10_intent_test.exs`,
`privacy_test.exs` and `tls_transport_test.exs` (OTP `:ssl` test peer) PASS
in Tests run 43223447801 and the `checks` job of CI run 43223448120. Against
Artemis 2.41.0 with independent Proton 0.40.0 senders and receivers, all nine
reconnect cases R1–R6 and F1–F3 (`amqp10_artemis_reconnect_test.exs`, through
a multi-accept cut proxy) passed in the `interoperability` job of the same
run for `375f677`.

External role qualification uses Apache ActiveMQ Artemis 2.41.0 and independent
Qpid Proton 0.40.0 senders/receivers. The interop suite is enabled by
`ARTEMIS_HOST`, `ARTEMIS_PORT`, and `GRAVITON_PROTON_PYTHON`. See the
[capability matrix](CAPABILITIES.md) for exact evidence and remaining stages.
