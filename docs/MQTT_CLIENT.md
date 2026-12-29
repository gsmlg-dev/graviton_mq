# Independent MQTT client

G1 implementation: `graviton_mq_client`, using the pure
`GravitonMQ.MQTT.Client` machine and shared packet codecs. This is an outgoing
network role. It neither installs nor starts a broker, listener, queue, or
broker storage application. G5 adds QoS2 with independent Mosquitto qualification;
G6 adds opt-in client-owned local recovery below. The AMQP client has separate
G3 evidence.

## Protocol version

The default is `:v5`. Set `version: :v3_1_1` with a nonempty `:client_id`
for protocol level 4. In that profile `:clean_start` is the Clean Session
flag. Set it to false for a persistent Session. A password requires a
username. Omit MQTT 5 properties, alias limits, subscription options beyond
QoS, `:session_expiry_interval` and `:receive_maximum`. The client maps a
successful identifier-only UNSUBACK to one success for its single filter.
Level 4 checkpoints include a `:wire_version` marker. Existing unmarked
checkpoints remain level 5. Restoring with a different version fails.

The client checks `:max_packet_size` against the configured wire format on
send, receive and replay. A level 4 QoS 1 PUBLISH with a one-byte topic and
122 payload bytes has Remaining Length 127 and occupies 129 bytes in total.
It fits a 129-byte limit. One more payload byte expands the Remaining Length
field to two bytes and makes the packet 131 bytes long.

## Installation and host supervision

The client package uses the pure AMQP/MQTT libraries, core, network
dependencies and Telemetry. It has no dependency on the broker.
Source/package versions must be selected independently of these examples;
this Goal does not publish packages.

```elixir
# Host mix.exs, once that version is available from the selected source:
{:graviton_mq_client, "~> 0.1"}

# Host children; use an application-owned observer process:
{GravitonMQ.MQTTClient,
 name: MyApp.MQTTClient,
 observer: MyApp.MQTTReceiver.pid(),
 host: "broker.example",
 port: 8883,
 transport: :tls,
 tls_options: [cacertfile: "/etc/myapp/broker-ca.pem"],
 client_id: "myapp-client",
 keep_alive: 30,
 session_expiry_interval: 60,
 reconnect: [max_attempts: 5, delay: 250, max_delay: 5_000]}
```

Names are exact OTP names; no atom is derived from Client ID or endpoint.
Different unnamed client endpoints/IDs have distinct child IDs; `:id` can
explicitly distinguish otherwise identical children. A client has a transient
child spec: unexpected crashes restart, but normal observer death stops that
child without a restart loop. Hosts control restart policy with ordinary OTP
child-spec overrides. Credentials are hidden from supervisor start metadata
and client status reports. Keep actual credentials out of source files.

TCP is available with `transport: :tcp` and an explicit port. TLS verifies
the trust chain and DNS/IP identity. A supplied `server_name_indication`
selects the intended peer identity; without one, tuple IP addresses are
verified against IP SANs. No failed TLS handshake falls back to TCP.

## Optional WebSocket transport

A host that needs MQTT over HTTP/1.1 WebSocket can add and start
`{:http_web_socket, "== 1.0.0-rc.17"}` in its own application. This
release uses the same `ex_ssl` version as the client. TCP and TLS do not
load the optional WebSocket driver. Selecting `:ws` or `:wss` without
the driver and its supervisor returns `{:error, :http_web_socket_unavailable}`.

Use `transport: :ws` (default port 80) or `transport: :wss` (default port
443). `websocket_path` defaults to `"/mqtt"` and accepts an absolute ASCII
path up to 2,048 bytes without a query or fragment. Supply a host name or
IP address separately through `:host`. WSS uses peer verification and the
host's `:tls_options`, including private CA trust. Authentication data
belongs in MQTT CONNECT. The client sends CONNECT only after the peer
selects the case-sensitive `mqtt` subprotocol.

Outgoing MQTT packets use binary frames. The client waits for a local
write completion before signaling a send to its protocol machine. Incoming
binary messages feed the same packet stream as TCP, so a message can contain
multiple packets or part of one. Text data closes the connection. The
`:max_packet_size` setting also bounds each reassembled WebSocket message.
Receive events use acknowledged delivery with at most 16 pending events and
a byte budget of twice that limit plus 14 bytes. An oversized aggregate can
therefore close the connection even when its individual packets would fit.

The optional peer tests in `mqtt_websocket_test.exs` require the driver on
the test code path and its application started. They exercise a loopback
HTTP/1.1 peer over TCP and TLS 1.3, including subprotocol selection, a failed
trust check, masked client frames and MQTT packet boundaries.

## Operations and completion

```elixir
alias GravitonMQ.MQTTClient, as: Client

{:ok, subscription} = Client.subscribe(MyApp.MQTTClient, "devices/+/status", qos: 1)
{:ok, publication} = Client.publish(MyApp.MQTTClient, "devices/one/status", "online", qos: 1)
{:ok, removal} = Client.unsubscribe(MyApp.MQTTClient, "devices/+/status")
```

Each return value is local admission. The calling process later receives:

```elixir
{:graviton_mq, client_pid, {:operation, subscription, {:ok, [granted_qos]}}}
{:graviton_mq, client_pid, {:operation, publication, {:ok, :puback}}}
{:graviton_mq, client_pid, {:operation, removal, {:ok, [reason_code]}}}
```

QoS0 completion is `{:ok, :sent}` after socket acceptance, without proof of
remote receipt. QoS1 completion requires a real positive PUBACK; negative
PUBACK retains its reason code as `{:error, {:puback, code}}`. QoS2 completes
at PUBCOMP (`{:ok, :pubcomp}`); negative PUBREC/PUBCOMP retain their packet
name and reason code. This is no business exactly-once guarantee. SUBACK and
UNSUBACK preserve per-filter reason codes, including rejection or a lower
grant. Invalid/local unsupported requests return `{:error, reason}` without
an operation reference. Packet/inflight/operation limits reject admission
explicitly; requests are not buffered indefinitely while offline.

Timeout after a possible send, disconnect without a recoverable session, and
lost remote session state report `{:error, :unknown_outcome}`. A publication
is not silently retried as a fresh host operation. An operation timeout closes
the connection so a late acknowledgement cannot match a reused Packet ID.
No completion promises subscriber processing or disk durability.

## Receiving with bounded ownership

The observer grants delivery demand and explicitly acknowledges ownership:

```elixir
:ok = Client.request(client_pid, 1)

receive do
  {:graviton_mq, ^client_pid, {:delivery, delivery_ref, packet}} ->
    # Process or transfer ownership of packet.topic / packet.payload here.
    :ok = Client.ack(client_pid, delivery_ref)
end
```

PUBACK for inbound QoS1 follows the observer's acknowledgement. While the
original delivery is outstanding, a matching DUP retains its handle. On
reconnect, the client waits for the matching PUBLISH and sends PUBACK in
arrival order on the current connection. A durable client retires the old
identifier in the checkpoint before issuing PUBACK. Loss of PUBACK can lead
to a new delivery with a new handle, even for the same payload and identifier.
An old write receipt cannot retire that new delivery. Use an application key
for deduplication. This applies to MQTT 5 and 3.1.1. For MQTT 5, changes to
remaining expiry and interleaving of property types are allowed. Repeated
User Properties retain their order. Pending deliveries are bounded by the
client configuration. MQTT 5 advertises Receive Maximum and
`:topic_alias_maximum` (default 0).

For inbound QoS 2 the host ACK permits PUBREC. A matching PUBREL retires
the delivery, packet ID and receive slot before the client issues PUBCOMP.
A durable client commits that transition before the socket write. A peer
that received PUBCOMP can use the slot immediately with any free ID, even
if the local write receipt was lost. If the peer missed PUBCOMP, replaying
PUBREL completes the handshake without a second delivery. MQTT 5 replies
with PUBCOMP 0x92 for the retired ID. MQTT 3.1.1 sends only the ID.
See [MQTT 5 §§4.3.3 and 4.9](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)
and [MQTT 3.1.1 §4.3.3](https://docs.oasis-open.org/mqtt/mqtt/v3.1.1/os/mqtt-v3.1.1-os.html).

Inbound aliases
above the advertised maximum terminate with 0x94 and unknown aliases with 0x82;
deliveries carry the resolved topic without the `topic_alias` property. Maximum
Packet Size limits the wire packet only: a resolved aliased publication may
exceed the client's receive limit and is still delivered; only one beyond the
protocol maximum terminates with 0x95. Received properties remain typed and ordered. Queued message
expiry uses supplied elapsed-time facts; expired queued publications do not
become host deliveries. Observer death cleans up owned sockets and timers.

## Negotiation, time and reconnect

The client enforces peer Maximum QoS, Receive Maximum, Maximum Packet Size,
Retain Available and subscription capabilities. It observes server keep alive
and requires PINGRESP. Enhanced authentication is explicitly unsupported;
username/password are CONNECT fields. Pure decode does not authenticate.

Transport loss can trigger the configured finite retry/backoff policy; the
default has zero retries. Connection generations fence stale socket/timer
events. Protocol/authentication failures and intentional `disconnect/1` stop
automatic retry. The stopped owner remains inspectable through `status/1`.
Transport loss closes the dead socket and cancels its keep-alive tick and
handshake timer before the retry decision, so a loss with no retry left holds
no socket or timer while `status/1` keeps working (`mqtt_client_test.exs`).

Only a live local session plus a successful CONNACK Session Present permits
inflight QoS1/2 PUBLISH retransmission, with the original Packet ID and DUP.
For inbound QoS2 an acknowledged delivery survives reconnect without an
unsolicited PUBREC. If the host acknowledges a recovered `:await_host`
delivery after CONNACK and before the broker's retransmission arrives, the
client records the host decision and waits for PUBLISH on this connection
before sending PUBREC. Until the first PUBREC the client requires DUP
and matching message content after alias resolution, allowing the remaining
expiry interval to change. Later duplicate PUBLISH packets repeat PUBREC
without another host delivery. PUBREL proceeds directly to PUBCOMP.

Both protocol versions order PUBREC by PUBLISH arrival on the current
connection. A recovered delivery only joins this queue when its PUBLISH
arrives. The client's saved delivery IDs and the order of host decisions
do not determine wire order. If PUBREL arrives while a repeat PUBREC is
waiting, the client cancels that reply before releasing the identifier.
The queue is transient and requires no checkpoint migration.

For outbound QoS2,
after positive PUBREC the client resumes PUBREL with that ID, without replaying
PUBLISH. Send and receive quotas reset on each connection. Under MQTT 5
§4.9 each PUBCOMP restores numeric quota up to the initial limit, including
a reply to a resumed PUBREL. The client also tracks IDs of QoS 1/2 PUBLISH
packets sent on this connection (§3.3.4, MQTT-3.3.4-7). With Receive Maximum
1, PUBCOMP for an old ID cannot unlock another new or DUP PUBLISH while a
different current ID awaits PUBACK, PUBCOMP or negative PUBREC. PUBREL can
still proceed. These IDs are connection-local and never enter the checkpoint.

If the remote session was lost, pending
possibly sent operations become unknown and the observer receives
`{:subscriptions_lost, grants}`; the host must explicitly resubscribe and
observe new SUBACKs. No periodic publication retry occurs on a healthy socket.
Opt-in owner/VM restart recovery uses the G6 local store below; ordinary
transport reconnect alone is not evidence of persistent recovery.

Default bounds are 16 outbound QoS1/2 inflight, 32 operations, 32 inbound
deliveries, 1,024 subscription filters, and a 1 MiB packet. Options
`:max_inflight`, `:max_operations`, `:max_deliveries`, `:max_subscriptions`,
`:receive_maximum`, and `:max_packet_size` adjust those bounds. `:properties`
accepts supported CONNECT properties; configure the size/receive/alias bounds
through dedicated options rather than overriding their wire properties.

`:topic_alias_maximum` (inbound, default 0) and `:max_outbound_topic_aliases`
(default 0) enable Topic Aliases; both are off by default. Outbound aliases are
bounded by the peer's CONNACK Topic Alias Maximum, assigned by the client to the
first N distinct topics per connection and reset on every reconnect; a
publication is sent with an alias only if the aliased form fits the peer's
Maximum Packet Size. A caller-supplied `topic_alias` property stays rejected
locally (`:topic_aliases_unsupported`). `subscribe/3` accepts
`subscription_identifier: 1..268_435_455` when the peer advertises
Subscription Identifiers (otherwise it is rejected locally with
`:subscription_identifiers_not_available`); received identifiers
arrive in the delivery properties as `subscription_identifier` entries.

## Local persistence and recovery ownership

Shared subscriptions follow the peer's advertised capability in both the
memory and the persistent profile. A persistent client checkpoints a granted
`$share/...` filter like any other filter; after a restart with Session
Present 0 it is reported in `{:subscriptions_lost, grants}`. The checkpoint
version stays 1; a client release before S4 rejects such a checkpoint with
`:invalid_checkpoint_schema`. Checkpointed publications never carry a
`topic_alias` property.

Configure a nonempty stable `:client_id` and
`persistence: [directory: "/var/lib/my-app/mqtt-client", max_bytes: 8_388_608]`.
The parent directory must exist. The client package owns this Linux adapter;
it installs no broker storage/runtime/composition application. A shared
inode/device lock excludes aliases, other clients, broker WALs and independent
BEAMs from the same directory. Use distinct directories per owner. The
[Linux build and migration guide](qualification/2026-12-26-linux-locks.md)
describes the native compiler, default dual lock and transition from
previous releases.

Versioned checksummed checkpoints retain subscriptions, inflight QoS1/2 packet
IDs and phases, incoming ownership, stable operation IDs, deadlines and a bounded
terminal-result outbox. Credentials, CONNECT, callbacks, caller PIDs/references,
sockets and timers are supplied afresh. A bounded term parser rejects compressed
ETF, new atoms, runtime handles, excessive bytes/depth/items and invalid role
schemas before recovery. Startup also rejects a different Client ID.

File synchronization, atomic replacement and directory synchronization precede
wire and host effects. Every validated reopen re-establishes that boundary
before exposing recovered ownership or terminal success. Partial/unpublished
temporary files are not recovery checkpoints. A checkpoint is rewritten only
when its retained content changes; keep-alive and timer steps that leave it
unchanged do not rewrite it (`mqtt_checkpoint_test.exs`; the Linux-only
`mqtt_persistence_fault_test.exs` cases passed for `696dca0` on a local Linux
host on 2026-11-08). Failed/uncertain publication
poisons the owner, closes its connection and emits `{:storage_error, reason}`;
it cannot send ordinary success. A possible operation remains unknown.

Persistent admission sends the caller
`{:operation_identity, public_ref, {store_uuid, sequence}}` inside the usual
`{:graviton_mq, client, event}` envelope. Recovery sends the new observer
`{:recovered_operation, stable_id, kind}` and terminal
`{:recovered_operation_result, stable_id, result}` events. Previously delivered
incoming ownership uses
`{:recovered_delivery, {new_client_pid, delivery_id}, packet, phase}`.
Acknowledge the new reference only for QoS 0/1 at `nil` or QoS 2 at
`:await_host`. For QoS 1 and 2, `:ack_pending` means the host decision is
already durable and the client is waiting for the matching PUBLISH or an
earlier host ACK before sending PUBACK or PUBREC. It is derived from the
existing checkpoint fields. Do not process the payload again or acknowledge
it at `:ack_pending` or `:await_pubrel`. Another crash can repeat an outbox
event. Deduplicate recovery events by stable identity.

Checkpoint version 1 remains compatible. After validation, restore retires
old QoS 1 entries marked `ack_sent` and old QoS 2 entries at `:completing`.
Both may have reached the peer. QoS 2 entries at `:await_pubrel` still own
their IDs even though they also have `ack_sent` set. The
[checkpoint tests](../apps/graviton_mq_client/test/mqtt_checkpoint_test.exs)
exercise these states together. The
[fault tests](../apps/graviton_mq_client/test/mqtt_persistence_fault_test.exs)
kill the client after directory sync and before PUBCOMP on both wire versions.

A terminal unknown host result does not retire MQTT protocol responsibility.
Unacknowledged QoS1/2 PUBLISH/PUBREL and their Packet Identifiers remain saved
until handshake completion or actual session loss/expiry, including after
retry exhaustion, explicit disconnect and supervisor shutdown. Recovery does
not recreate an expired host timer or turn its prior unknown result into
ordinary success. It reports later protocol progress separately as
`{:recovered_protocol_result, stable_id, result}`. This event describes the
remote handshake and cannot establish whether a subscriber processed a message.

Message expiry and operation deadlines include wall-clock downtime. Known
offline Session Expiry retains its exact age. An online snapshot cannot know
when a later process/VM crash disconnected its socket; recovery starts a finite
local window then and asks the peer through Session Present, rather than
counting healthy online time as offline expiry.
Backward wall-clock movement rejects recovery. Remote Session Present still
determines whether inflight PUBLISH/PUBREL can resume; local disk state cannot
fabricate a remote session. The qualified cases include real Mosquitto 2.1.2
QoS2 ownership, process kill, SIGKILL followed by a fresh BEAM, phase-specific
replay, expiry, partial writes and sync/rename/directory-sync faults.

### Simultaneous client and broker restart

The [dual restart test](../apps/graviton_mq/test/graviton_mq/mqtt_double_restart_test.exs)
runs the client and broker in separate BEAM processes on Linux. A TCP
relay withholds one MQTT 5 packet, keeps both sockets open and sends SIGKILL
to both processes. Fresh processes reopen the same client checkpoint and
broker WAL. Both require a retained Session. The cases cover process crashes
on one host and do not simulate host power loss.

| Withheld before the peer receives it | First replay by the sender | Expected completion |
| --- | --- | --- |
| PUBLISH or PUBREC | DUP PUBLISH with the original ID | PUBREC, PUBREL, PUBCOMP |
| PUBREL | PUBREL with the original ID | PUBCOMP |
| PUBCOMP after confirmed local retirement | PUBREL with the original ID | PUBCOMP with reason 0x92 (Packet Identifier not found) |

Each row runs in both directions. In the last row a publishing client
reports `{:error, {:pubcomp, 0x92}}` under the original stable operation
identity. The publication may already have reached a subscriber. Do not
treat this as proof of nondelivery. An offline subscription checks for
duplicate routing. A ninth case kills both processes after an incoming host
delivery but before the host ACK, then acknowledges the recovered reference
before DUP PUBLISH. A tenth case kills both processes again after that
host ACK but before DUP. Recovery reports `:ack_pending` and completes
without another host ACK. Every case checks a subsequent exchange with a
single inflight slot. The
[separate Mosquitto test](../apps/graviton_mq_client/test/mqtt_persistence_mosquitto_test.exs)
delays the replay from Mosquitto 2.1.2 after client restart and checks
the single PUBREC and PUBCOMP directly on the wire.

## Qualification

See [capabilities](CAPABILITIES.md) for current PASS/NOT RUN evidence. Run
the repository gates first, then the pinned Mosquitto suite:

```sh
GRAVITON_MOSQUITTO_BIN=/absolute/path/to/mosquitto-2.1.2/bin/mosquitto \
  mix test apps/graviton_mq_client/test/mqtt_mosquitto_test.exs \
    apps/graviton_mq_client/test/mqtt_session_mosquitto_test.exs \
    apps/graviton_mq_client/test/mqtt_qos2_mosquitto_test.exs --trace --seed 0
```

The helper verifies version 2.1.2, uses ephemeral loopback listeners, and
cleans up its own peers. Tests exercise independent Mosquitto publishers and
subscribers, real grants/acknowledgements, limits, authentication/ACL rejection,
keep alive, reconnect, TLS trust/hostname failures, and host cleanup. Without
the explicit binary the tagged tests are excluded, so ordinary `mix test`
alone does not establish interoperability. Archive consumers additionally
verify the client-only dependency closure and network exchange when
`GRAVITON_MQTT_TEST_PORT` names a running qualification peer.

The live-session test drops an actual broker PUBACK through a transparent TCP
proxy while the same Mosquitto process stays alive. Reconnect must report
Session Present, retransmit the original Packet ID/body with DUP, and finish
the original operation only after a second real PUBACK. This proves memory
session resumption, without proving process/VM recovery or exactly-once delivery.
