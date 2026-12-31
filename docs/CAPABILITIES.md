# Capability and qualification matrix

## [0.17.0 GitHub source release](releases/0.17.0.md)

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP sender](AMQP10_CLIENT.md#publisher-backpressure) | Optional fixed or adaptive admission per Link across ordinary and immediate sends | Defaults unchanged. No automatic retry or replay. Explicit recovery keeps its existing limits |
| [Client timing](TELEMETRY.md) | Per-Link depth and ages, accepted attempts split by admission, FIFO, credit, Session, writer and settlement | Client events cover admitted operations. The host owns retry time |
| [Qualification](qualification/2026-12-31-phase17.md) | Independent admission and pump controls, slow receiver drain split, MQTT TLS deadline checks, 14 upgrade baselines | Single node. A faster pipeline can still leave work queued in the caller |

## [0.16.0 GitHub source release](releases/0.16.0.md)

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP scheduling](AMQP10_BROKER.md#consumer-capacity-checks) | Coalesce preliminary consumer checks and isolate grouped observers from message storage | Dispatch checks fresh credit. Default publisher window remains one |
| [Stage telemetry](TELEMETRY.md) | Separate scheduling, Flow, capacity, watch acknowledgement, group preparation and persistence | Successful grants exclude failed final attempts. Group sync includes more than the WAL sync |
| [Qualification](qualification/2026-12-31-phase16.md) | Five scheduling controls, cold Attach and first delivery, TLS diagnostics, 13 upgrade baselines | Single node. Tail latency and filesystem performance require measurement on the target host |

## [0.15.0 GitHub source release](releases/0.15.0.md)

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP durable Links](AMQP10_BROKER.md#persistent-lease-identity-and-expiry) | Grouped fresh Source and Target registrations. Identity reservations span queue addresses and fencing | 16 requests, 32 records per group. Uncertain outcomes can recover a prefix. Tight limits use isolated commits |
| [MQTT broker](MQTT_BROKER.md#bounded-tls-writes) | FIFO sends of up to 32 queued TLS packets with individual results and charges | Each packet at most 512 bytes for grouping. Existing write limits still apply |
| [Qualification](qualification/2026-12-31-phase15.md) | Concurrent cold Attach, post-attach verification, sustained publisher comparisons and 12 upgrade baselines | Storage and host dependent. Single node only. Physical power loss untested |

## [0.14.0 GitHub source release](releases/0.14.0.md)

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP scheduling](AMQP10_BROKER.md#local-durable-queues) | Two sync-cost thresholds, compact committed hints and pressure checks for deferred tickets | One timer per group. No increase in credit, group size or timeouts |
| [Operational status](TELEMETRY.md#amqp-status-query-timing) | Caller timings, queue entry and completion coverage, maximum queue wait and barrier spans | A blocked queue can still miss its deadline. Unfinished spans stop at collection |
| [Qualification](qualification/2026-12-31-phase14.md) | Five alternating pairs per workload, three isolated controls, eleven upgrade baselines | Host-specific performance, no physical power loss or multi-node qualification |

## [0.13.0 GitHub source release](releases/0.13.0.md)

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP scheduling](AMQP10_BROKER.md#sharing-a-retirement-with-the-next-claim) | Committed pump hints, coalesced watcher acknowledgements, one optional follow-up claim for backlogged ordinary Links | Fresh credit and room for competing consumers required. No recovery or drain shortcut |
| [Diagnostics](../scripts/bench/diagnostics.md) | Bounded timelines for deadlines, recalled publications, WAL stages, status and independent heartbeats | Completed events only. Coincidence alone cannot identify a device or scheduler fault |
| [Qualification](qualification/2026-12-31-phase13.md) | Five pairs per cell, isolated controls and ten upgrade baselines | Results depend on storage, scheduling and load. No power-cut or multi-node guarantee |

## [0.12.0 GitHub source release](releases/0.12.0.md)

| Area | Available | Boundary |
| --- | --- | --- |
| [Storage](adr/0008-local-durability-profiles.md) | Contiguous WAL appends share bounded writes. Successful syncs supply exact log usage | Fault injection keeps per-record writes. Recovery can expose a valid prefix of an uncertain group |
| [AMQP scheduling](AMQP10_BROKER.md#publisher-scheduling) | One short coalescing timer under sustained slow syncs and backlog. Smaller lone publisher grants during consumer progress | 16 events and 8 MiB per group. Default credit one. Granted credit remains valid |
| [Health](TELEMETRY.md) | Fresh lightweight probes, shared post-commit observations, caller-side status handlers | A stuck owner still times out. Request full status explicitly for totals |
| [Qualification](qualification/2026-12-30-phase12.md) | Native and delayed WAL comparisons, nine upgrade baselines, receipt reconciliation | Process loss and device power loss require separate evidence |

## [0.11.0 GitHub source release](releases/0.11.0.md)

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP scheduling](AMQP10_BROKER.md#publisher-scheduling) | Private Link rows, one ticket snapshot per wave, queue-specific follow-up and stale flush suppression | The shared status still requires a ticket scan. Link actions are sliced. Existing grants and durable receipt rules are unchanged |
| [AMQP client](AMQP10_CLIENT.md#publisher-backpressure) | `try_send_message/5` refuses a send that would queue before its first Transfer | Later fragments, network writes and checkpoints can wait. A call exit leaves an unknown outcome |
| [Status](TELEMETRY.md) | MQTT and AMQP status call timeouts report `:timeout`. Soak failures retain the last valid sample and bounded diagnostics | A queue can independently report `:unavailable` or `:unresponsive`. A sample cannot establish the cause of a timeout |
| [Qualification](qualification/2026-12-29-phase11.md) | Three releases, nine workload cells, three rounds, eight upgrade baselines | Host-specific measurements. Production-volume endurance and power-loss testing remain separate |

## [0.10.0 GitHub source release](releases/0.10.0.md)

| Area | Available | Boundary |
| --- | --- | --- |
| [Publishing](AMQP10_BROKER.md#recovering-a-publication) | Smaller grants for competing Links, oldest eligible waiter first, shared Session and Connection reservations across queues | Existing grants are irrevocable. An idle sender can hold the last slot. No global FIFO guarantee |
| [Recovery](qualification/2026-12-29-phase10.md) | Settle agreed outcomes on full queues, restore v4 tag tables from 0.9.0, recover across reduced grants | Same complete-map requirement, one partial per durable Link, window 1–16, default 1 |
| [Telemetry](TELEMETRY.md) | Waiting publishers, charged slots, grant size and latency, demand retries and first Transfer timing | No identifying labels. An emitted frame can still fail |
| [Comparisons](../scripts/bench/README.md#comparing-publisher-windows) | Sender gaps, measured starts, per-Link latency, drain and receipt checks | Compare on the same storage. Large client windows can increase time waiting to send |

## [0.9.0 GitHub source release](releases/0.9.0.md)

These rows supersede the corresponding earlier limits.

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP broker](AMQP10_BROKER.md#recovering-a-publication) | Per-tag receipts, atomic reattachment and grouped retirement. Three SIGKILLs with external Proton ledger reconciliation | 1–16 outstanding on a durable Target, default 1. One partial, complete maps only |
| [AMQP client](AMQP10_CLIENT.md#sender-link-recovery) | Explicit multi-tag resume after process loss, reverse order and disjoint settlement ranges against Proton | Original encoded bytes and unique tags belong to the application. No inference for missing tags |
| [Persistence](qualification/2026-12-29-phase9.md) | Replay singleton v3 snapshots and v1 events, write v4 publication tables, reopen and selectively retire | No downgrade in place. Process kills do not test physical power loss |
| [Observability](TELEMETRY.md) | Receipt counts, bytes, oldest known age, settlement and cleanup durations, [window benchmark](../scripts/bench/README.md) | Unknown ages excluded. Per-Link windows do not cap total queue backlog |
| [AMQP WSS](../scripts/qualification/amqp_wss.md) | Linux default sampler check with locked external Gaoxy host and independent Proton peer | Requires visible cgroup memory controller. No HTTP dependency in the umbrella |

## [0.8.0 GitHub source release](releases/0.8.0.md)

These entries supersede the corresponding limits below.

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP durable Target](AMQP10_BROKER.md#recovering-a-publication) | Persist tag and bounded prefix, commit Accepted with enqueue, explicitly resume after either peer restarts | Opt-in local durable queue, receiver second, one delivery per Target, complete maps only. Absent tags remain unknown |
| [AMQP client](AMQP10_CLIENT.md#sender-link-recovery) | Verify original bytes and send an empty resumed Transfer for shared Accepted. Wait for final settlement write | Application retains original bytes and allocates fresh tags. No automatic retry |
| [AMQP WSS](../scripts/qualification/amqp_wss.md) | TLS 1.3 with external Gaoxy, HTTP.WebSocket and independent Proton codec | Isolated memory sampler in the local test host. No mTLS or proxy coverage |
| [MQTT 3.1.1](MQTT_CLIENT.md) | Broker and client measure level 4 packets in their own wire format, including restored sends | Exact 16-byte CONNECT and 129-byte PUBLISH tested. MQTT 5 remains default |
| [WAL compaction](../scripts/qualification/wal_compaction.exs) | Batch up to 64 frames and 256 KiB per generation write | Larger records written individually. No change to durability barriers |
| [Drain measurement](../scripts/bench/README.md) | Separate publisher tail, later arrivals and final settlement plus polling | Controlled workload. Physical power-loss testing and a day on target storage are outstanding |

See [qualification and upgrade notes](qualification/2026-12-29-phase8.md).

## [0.7.0 GitHub source release](releases/0.7.0.md)

These entries supersede the corresponding limits in earlier versions.

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP sender recovery](AMQP10_CLIENT.md#sender-link-recovery) | Reconcile delivery tags and explicitly resume the original bytes after reauthorization | Tag and digest in client checkpoints, volatile broker Target, no inference from missing tags |
| [AMQP receiver recovery](AMQP10_BROKER.md#recoverable-links) | Up to 64 tags per complete map, first-fragment recovery using Received positions | Frame and control limits below 4 KiB retain a 16-slot active window. One volatile prefix per Link up to 64 KiB |
| [AMQP over WebSocket](AMQP10_BROKER.md#optional-websocket-endpoint) | Optional Gaoxy Plug and HTTP.WebSocket client with binary frames and push receipts | Host owns TLS and origin policy. Real WS exchange exercised with an isolated host memory sampler. AMQP WSS has configuration coverage only |
| [Durable queues](TELEMETRY.md) | FIFO groups mixing enqueue, single claim and Retire. Pace overdue grants while a ready backlog drains. Measure mixed syncs and publisher waits | Up to 16 operations, 8 MiB and WAL headroom. No hard latency guarantee |
| [MQTT 5.0 and 3.1.1](MQTT_BROKER.md) | Order acknowledgements by current connection arrival, process multiple MQTT packets in large WebSocket messages | Existing per-packet limits apply. Application decisions can delay later acknowledgements |
| [Durability qualification](../scripts/qualification/durable_soak.md) | Reproducible four-role Linux soak with post-restart evidence checks | Target-volume 24-hour and physical power interruption tests remain outstanding |

See [qualification and limits](qualification/2026-12-27-phase7.md).

## [0.6.0 GitHub source release](releases/0.6.0.md)

The following rows supersede earlier recovery, batching and pacing limits.

| Area | Available | Boundary |
| --- | --- | --- |
| [MQTT client](MQTT_CLIENT.md) | Persist inbound QoS 2 completion before sending PUBCOMP, including v1 checkpoint migration | The host must distinguish waiting for a decision from a saved decision |
| [MQTT broker](MQTT_BROKER.md) | Safe identifier reuse, terminal ACK groups, direct WAL generation switch | Snapshot size and directory sync still bound durable admission |
| [AMQP client](AMQP10_CLIENT.md#replacing-a-receiver-session) | Replace a receiver Session on the same connection and restore multiple resumable Links | Complete maps, 16 unsettled tags per side per Link, replay from byte zero |
| [AMQP broker](AMQP10_BROKER.md) | Pace publishers by ready messages, outstanding grants and free slots during durable consumer progress | A timed probe can exceed this soft window. Queue capacity checks remain authoritative |
| [Local health](TELEMETRY.md) | One timeout budget across both status paths, fixed telemetry categories | Remote connections and future writes require separate probes |

See the [upgrade, failure and load evidence](qualification/2026-12-27-phase6.md).

## [0.5.1 GitHub source release](releases/0.5.1.md)

- MQTT 5 and 3.1.1 preserve unsent host decisions on inbound QoS 1.
  Recovery can report `:ack_pending`. Lost PUBACK can cause redelivery.
- Persistent AMQP queues batch single-credit claims and Retire settlements
  independently. The maximum is 16 per group. Recovery can replay a prefix.
- [Upgrade and sustained-load checks](qualification/2026-12-26-phase5.md)
  exercise single-node Linux stores, including a second restart.

## [0.5.0 GitHub source release](releases/0.5.0.md)

See [Phase 4 qualification](qualification/2026-12-26-phase4.md) for tests,
performance samples and open issues. These entries supersede the 0.4.0 rows
below. Review the new MQTT recovery phase before deploying.

| Area | Available | Boundary |
| --- | --- | --- |
| [AMQP client](AMQP10_CLIENT.md) | Persistent declarations, up to 16 unsettled receiver tags per recoverable Link, optional publication outcome records | Resume with new credit and complete maps. Partial deliveries restart from byte zero. Uncertain sends need reconciliation |
| [MQTT client](MQTT_CLIENT.md) | Recovered host decisions wait for a matching QoS 2 retransmission. A second crash exposes `:ack_pending` | Requires retained Session and host handling of the new phase |
| [MQTT broker](MQTT_BROKER.md) | Built-in anonymous decisions wait in FIFO order without a callback deadline | External callbacks retain their deadline. Connection and storage timeouts still apply |
| [AMQP broker](AMQP10_BROKER.md) | Queue-wide pacing of overdue grants under durable consumer pressure | Soft admission control. No per-publisher service bound |
| [Measurements](TELEMETRY.md) | AMQP stages, WAL sync components and a multi-receiver benchmark | Shared-host samples only. See the qualification record for earlier failures and retests |

## [0.4.0 GitHub source release](releases/0.4.0.md)

These changes build on `6e935b85`. The following rows
supersede earlier limitations for this release. See the
[first qualification](qualification/2026-12-26-stabilization.md),
[recovery and group commit checks](qualification/2026-12-26-recovery.md) and
[durable Source qualification](qualification/2026-12-26-durable.md)
for test conditions, gaps and deployment cautions.

| Area | Available | Boundary |
| --- | --- | --- |
| MQTT QoS 2 | Recovery before and after PUBREC, matching retransmission phase | Requires the peer to retain the Session |
| Local storage | WAL group commit, AMQP queue enqueue groups, recovery capacity checks and snapshot replacement | [Native Linux flock](qualification/2026-12-26-linux-locks.md) verified on ext4. GitHub CI passed dual mode. Hardware power loss remains untested |
| Scheduling | Bounded ACK processing and receiver rotation, [measurements](qualification/2026-12-26-consumer-fairness.md) | Short runs on a shared host |
| Observability | [Client, runtime and WAL events](TELEMETRY.md) | Synchronous handlers |
| AMQP 1.0 | TTL and absolute expiry, same-Session reattachment, reconnect credit and [receiver recovery](AMQP10_CLIENT.md#receiver-link-recovery) | Up to 16 tags on a static Source, optional broker WAL recovery, live client process, complete maps only |
| MQTT 3.1.1 | [Client](MQTT_CLIENT.md) and [broker](MQTT_BROKER.md), QoS 0/1/2 | Opt-in, no MQTT 3.1 |
| MQTT WebSocket | Optional WS/WSS client and Gaoxy HTTP Plug | HTTP host owns broker TLS and origin checks |

## Earlier qualification (2026-11-12)

Latest release: **0.3.0**, published from release commit `e63f29a`, whose
library code is `438acf4`; hosted CI run 42501601934 for `438acf4` passed
1,215 tests with all four independent peers (Mosquitto, Paho, Artemis and
Proton), the four-role soak and installed consumers. The four network roles
are qualified for the selected profiles in the table below; its limitation
column lists what is not supported. Dated paragraphs further down are
historical records.

Unreleased on `main` (no version bump or release is authorized): S1a owned
transport (broker plain TCP through `hell`, client TLS through `ex_ssl`;
[ADR 0009](adr/0009-owned-network-stack.md)), S2 AMQP SASL ANONYMOUS/PLAIN in
both AMQP roles, and S4 MQTT Topic Alias, Subscription Identifiers and shared
subscriptions in both MQTT roles. Hosted CI run 43177284736 (CI) and
43177284490 (Tests) for `4967d89` passed with all three: 1,536 tests, 0
failures, with Mosquitto 2.1.2, Paho 2.1.0, Artemis 2.41.0 (security enabled)
and Proton 0.40.0, the 300 s four-role soak (300,077 ms, final broker state
empty, cleanup complete), seven archives and three installed consumers. S1b
(broker TLS listeners on `hell`/`ex_ssl`, TLS 1.3 only) is complete: hosted
CI run 43223448120 (`interoperability` and `checks` PASS) and Tests run
43223447801 (PASS) for `375f677` include its Paho, Mosquitto and Proton TLS
cases and the installed-consumer TLS check (MQTT5/AMQP1 broker rows). S3
(AMQP client reconnect and the asynchronous broker Manager) is complete: the
same runs include Artemis 2.41.0 reconnect cases R1–R6 and F1–F3 (AMQP1
client row) and the broker fault-injection tests B1–B8 (AMQP1 broker row).
S5, S6 and S7 were pending at that point. See [active scope](ACTIVE_SCOPE.md).

The published `0.2.1` maintenance release corrects AMQP transient send-capacity
handling and rejects shared subscriptions before persistent MQTT-client admission.
(Unreleased S4 lifts that rejection: persistent clients now checkpoint shared
subscriptions.)
The [maintenance qualification](qualification/2026-11-08-v0.2.1-release.md)
records 1,127 passing tests, hosted checks, public package/installation
verification and the initial intermittent validation failures.
The version-specific records below retain their original scope and results.

The published `0.3.0` release (2026-11-08 UTC) ships the post-0.2.1 review
fixes described below. Its [qualification record](qualification/2026-11-09-v0.3.0-release.md)
records hosted CI run 42501601934 for `438acf4`: 1,215 tests with all four
independent peers, zero failures, plus the four-role soak and installed
archive consumers, and the verified Hex/GitHub publication. The 2026-11-08 notes below predate that run.

Maintenance update, 2026-11-08 (committed as `696dca0`, unreleased): post-0.2.1
review fixes are described in [active scope](ACTIVE_SCOPE.md). Rows below cite
their new tests. Linux: the complete
required sequence passed for `696dca0` on 2026-11-08 on a local
NixOS Linux x86_64 host (Elixir 1.18.5/OTP 28, not the pinned `.tool-versions`),
0 failures, including all Linux-only WAL/durable tests; independent-peer tests
were excluded there. Hosted CI run 42500780476 passed `checks`; its
interoperability job had one Proton failure (queue reported `:unavailable`
instead of `storage: :failed` after a failed sync) and skipped later steps. The
follow-up `438acf4` stops fencing on unknown enqueue outcomes; its hosted CI
run 42501601934 passed the independent-peer requalification.

Working-tree evidence, initiated 2026-10-29 and rechecked 2026-10-30. Review baseline and checked HEAD:
`66b4a6c161f521cb6b6379ad4f952dcdc7f3447a`. Existing uncommitted MQTT5-only
amendments were present. This matrix is updated with implementation evidence;
authorization in [active scope](ACTIVE_SCOPE.md) is not a completion claim.

Release update, 2026-10-30: **v0.2.0 is published** from
`0b23da0fcbae9b91dacfdd2bd4384a4449a17694`. Hosted CI, all four independent
network paths, recovery, sustained traffic and three public Hex consumers
passed. Seven public package archives match the GitHub assets and all 145
library files match the released source. See the
[release qualification](qualification/2026-10-30-v0.2.0-release.md) and its
[machine-readable record](qualification/2026-10-30-v0.2.0-release.json).

PASS means the named check ran successfully. NOT RUN means evidence is still
required. UNIMPLEMENTED and UNSUPPORTED describe distinct product boundaries.
No published package, throughput, security certification, or disk durability
is inferred from unit or package tests.

## Independently qualified network roles

| Role | Requirements / implementation | Unit evidence | External interoperability | Recovery evidence | Current limitation |
| --- | --- | --- | --- | --- | --- |
| MQTT5 client | OASIS MQTT5 §§3–4, 7; `apps/graviton_mq_client` and pure `GravitonMQ.MQTT.Client` | PASS: shared client/QoS2/terminal/property tests, shell/checkpoint/store/fault tests; [clause ledger](qualification/2026-10-30-mqtt5-clause-audit.md). 2026-11-08: content-change-only checkpoint rewrite (`mqtt_checkpoint_test.exs`; Linux `mqtt_persistence_fault_test.exs` passed locally on Linux) and socket/timer release on final transport loss (`mqtt_client_test.exs`). 2026-11-12 S1a (unreleased, committed): TLS through `ex_ssl` 1.0.0-rc.14 ([ADR 0009](adr/0009-owned-network-stack.md)) offering TLS 1.3 and 1.2 by default; unsupported TLS options fail at connect explicitly; local TLS tests PASS against an OTP `:ssl` peer (`tls_transport_test.exs`); Mosquitto TLS requalification PASS in hosted CI run 43150172756 for `8a368af` (Mosquitto 2.1.2, Paho 2.1.0, Artemis 2.41.0, Proton 0.40.0; 1,253 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS). 2026-11-12 S4 (unreleased): optional inbound/outbound Topic Aliases (`:topic_alias_maximum`, `:max_outbound_topic_aliases`, both default 0; inbound resolved before delivery, `topic_alias` stripped), `subscription_identifier:` subscribe option and persistent shared subscriptions; pure and shell tests PASS locally (`client_alias_test.exs`, `topic_alias_test.exs`, `mqtt_shared_subscription_test.exs`); Mosquitto 2.1.2 both directions PASS in hosted CI run 43177284736 for `4967d89` (1,536 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS): outbound aliases bounded by Mosquitto's maximum, Mosquitto `max_topic_alias_broker` aliases resolved and reset on reconnect, Sub-IDs delivered, memory and persistent members sharing one group (`mqtt_feature_mosquitto_test.exs`, observed by the independent `mqtt_wire_tap.exs` relay); T0 peer-capability probes PASS (`mqtt_peer_capabilities_test.exs`) | PASS: Mosquitto2.1.2 send/receive, QoS0/1/2, negotiation, keep alive, TCP/TLS, negative ACKs and controlled reconnect; additional Paho2.1.0 metadata tests both directions | PASS: lost PUBACK/PUBREC/PUBCOMP, host-owned incoming delivery, session loss, owner/whole-VM recovery and failed/uncertain local synchronization | Memory and opt-in Linux local durable profiles; enhanced auth unavailable, Topic Alias Maximum configurable (default 0); local selected-profile qualification is recorded below |
| MQTT5 broker | MQTT5 §§3–4, 7; pure Topic/Broker, `apps/graviton_mq_runtime/.../mqtt`, public host API | PASS: topic/session/Will/expiry/QoS2, runtime pressure/auth/privacy, checkpoint/WAL barrier tests. 2026-11-08: held post-CONNECT packets and takeover (`broker_connect_hold_test.exs`); WAL compaction (`mqtt/persistence_test.exs`, passed locally on Linux). 2026-11-12 S1a (unreleased, committed): plain-TCP listeners accept through `hell` 1.0.0-rc.14 ([ADR 0009](adr/0009-owned-network-stack.md)); a TCP listener failure closes its own connections while the owner and its state survive, sibling listeners are isolated; TLS listeners unchanged on OTP `:ssl`; local `mix test` PASS (`hell_handoff_test.exs`, `mqtt_connection_test.exs`); independent-peer requalification PASS in hosted CI run 43150172756 for `8a368af` (Mosquitto 2.1.2, Paho 2.1.0, Artemis 2.41.0, Proton 0.40.0; 1,253 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS). 2026-11-12 S4 (unreleased): Topic Alias inbound (Topic Alias Maximum 10 by default) and optional outbound, Subscription Identifiers, shared subscriptions with quota-aware round-robin tiers and §4.8.2 redistribution, No Local on a shared filter now DISCONNECT 0x82 (was 0x81); snapshot v2 with v1 read-time upgrade (`broker_checkpoint_test.exs`, `mqtt/persistence_test.exs`); pure tests (`broker_alias_test.exs`, `broker_subscription_identifier_test.exs`, `broker_shared_test.exs`, `broker_shared_redistribution_test.exs`), raw-socket and owner-restart tests (`mqtt_feature_test.exs`, `mqtt_feature_persistence_test.exs`) PASS locally; Paho 2.1.0 and mosquitto_pub/sub peers (`mqtt_feature_paho_test.exs`, `mqtt_feature_mosquitto_test.exs`) PASS in hosted CI run 43177284736 for `4967d89` (1,536 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS). Shared QoS2 in-flight resume and session-end discard are covered by pure and raw-socket tests only (no peer case). Known deviation: an inbound Topic Alias of 0 gets DISCONNECT 0x81 (codec malformed), not 0x94 as §3.3.4 lists. 2026-11-13 S1b (unreleased, committed `72924ad`..`a124d3f`): TLS listeners accept through `hell`/`ex_ssl` 1.0.0-rc.17 ([ADR 0009](adr/0009-owned-network-stack.md)) on the same `HellHandoff` path as TCP; TLS 1.3 only; TLS options validated against one allowlist (`{:unsupported_tls_option, key}` / `{:invalid_tls_option, key}`), in-memory `key` accepted, `active_chunk_size` runtime-owned (16,384) and rejected from users; a TLS listener failure closes its own connections, as for TCP; concurrent TLS connections, handshakes included, bounded at `max_connections + 3`; the runtime neither references nor starts OTP `:ssl` (`extra_applications: [:crypto]`); local tests `hell_handoff_test.exs`, `tls_options_test.exs`, `mqtt_tls_test.exs`, `amqp10_tls_test.exs`, `connection_input_test.exs` PASS in Tests run 43223447801 and the `checks` job of CI run 43223448120 for `375f677`; independent peers PASS in the `interoperability` job of run 43223448120: `Paho TLS round trip PASS cipher=('TLS_AES_128_GCM_SHA256', 'TLSv1.3', 128) openssl=OpenSSL 3.0.13`, `TLS1.2-only refused: TLSV1_ALERT_PROTOCOL_VERSION` (Paho with a TLS 1.2 maximum; both in `mqtt_tls_paho_test.exs`), `Mosquitto TLS: broker protocol=tlsv1.3; peer OpenSSL 3.0.13` (`mqtt_mosquitto_test.exs`); installed consumers: `Broker TLS 1.3 listener round trip PASS; OTP :ssl not started` for the main and the embedding consumer, all installed-package checks PASS | PASS: Mosquitto2.1.2/Paho2.1.0 TCP/TLS, host/network, real two-instance isolation, QoS2 cut/resume, mixed quota and ordered PUBREL resume; exact metadata live/retained/recovered | PASS: process/whole-VM recovery of session/subscription/retained/inflight/Will obligations; PUBACK/PUBREC/PUBCOMP withheld until durable-through; failed/uncertain sync closes admission | QoS0/1/2, configurable Maximum QoS0/1; Topic Alias inbound on (10), outbound off by default; shared subscriptions and Subscription Identifiers on, each with a switch; `max_alias_bytes` derived from the limits unless set (an explicit smaller value fails startup); snapshot v2 is not readable by pre-S4 releases (no downgrade); shared subscriptions and Sub-IDs are not available to the host API; broker TLS is TLS 1.3 only (since S1b; no session resumption, no client-certificate revocation checking); since 2026-11-08 an expiry-0 takeover ends the old session (Session Present 0; previously resumed) and compacted live state must fit `max_log_bytes`; local selected-profile qualification is recorded below |
| AMQP1 client | OASIS AMQP1 Parts1–3; pure Endpoint/SessionEngine, `apps/graviton_mq_client/.../amqp10` | PASS: exact wire/message/array tests, bounded endpoint/session/credit/serial/settlement tests and shell/config/pressure tests; [clause ledger](qualification/2026-10-30-amqp10-clause-audit.md). 2026-11-12 S1a (unreleased, committed): TLS through `ex_ssl` 1.0.0-rc.14 ([ADR 0009](adr/0009-owned-network-stack.md)) offering TLS 1.3 and 1.2 by default; unsupported TLS options fail at connect explicitly; local TLS tests PASS against an OTP `:ssl` peer (`tls_transport_test.exs`); Artemis TLS requalification PASS in hosted CI run 43150172756 for `8a368af` (Mosquitto 2.1.2, Paho 2.1.0, Artemis 2.41.0, Proton 0.40.0; 1,253 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS). 2026-11-12 S2 (unreleased): SASL ANONYMOUS/PLAIN client (Part 5), default `sasl: :none`, no fallback to raw AMQP; pure codec/machine and shell tests PASS locally (`codec/sasl_test.exs`, `sasl/machine_test.exs`, `amqp10_sasl_client_test.exs`; self-to-self `amqp10_sasl_test.exs` is extra evidence only); independent evidence PASS in hosted CI run 43177284736 for `4967d89`: client → Artemis 2.41.0 with `security-enabled=true` and `GuestLoginModule credentialsInvalidate=true` (no guest fallback for invalid credentials), A1 ANONYMOUS over TCP, A2 PLAIN over verified TLS, A3 wrong password refused with `{:sasl, :auth}` (`amqp10_artemis_sasl_test.exs`); the no-SASL Artemis suites also passed with security enabled (1,536 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS). 2026-11-13 S3 (unreleased): opt-in bounded reconnect (`reconnect: [max_attempts: 0..100 (default 0), delay, max_delay]`, exponential backoff without jitter, budget reset at the peer's Open), retry/terminal classification, generation fencing with `{:error, :stale_delivery}`, automatic restoration of declared Sessions and Links (credit not restored) with `{:restored, …}`/`{:restore_complete, …}` events, status keys `owner`, `attempt`, `next_retry_ms`, `intent`, `restoring`; local tests `amqp10_reconnect_test.exs`, `amqp10_intent_test.exs`, `privacy_test.exs`, `tls_transport_test.exs` PASS in Tests run 43223447801 and the `checks` job of CI run 43223448120 for `375f677` | PASS: Artemis2.41.0 with Proton0.40.0 send/receive, fragmentation, release/redelivery, uint32 wrap, lost/unknown outcome and verified TLS including wrong-CA/hostname rejection; Proton late-settlement cases | PASS: bounded non-reading-peer failure, explicit failed/unknown completion and transport cleanup. 2026-11-13 S3: reconnect PASS against Artemis 2.41.0 with independent Proton 0.40.0 in the `interoperability` job of CI run 43223448120 for `375f677`: all nine cases R1–R6 and F1–F3 (`amqp10_artemis_reconnect_test.exs`: cut, unsettled delivery voided and redelivered after new credit on an ANYCAST queue, lost Disposition reported unknown without replay, refusal backoff, SASL PLAIN over verified TLS per attempt, idle-timeout detection, exhaustion, wrong password terminal, `close/1` during backoff); an earlier run 43214315813 at `83567a7` failed only R2 because a bare Artemis address auto-created as MULTICAST, fixed in the test by `anycast://` (`375f677`); client process/VM recovery UNIMPLEMENTED | Volatile format0/optional SASL ANONYMOUS+PLAIN (client default `sasl: :none`)/initially-unsettled/receiver-first profile; homogeneous scalar/compound/described arrays supported; Link-name/error-path repairs are covered by the final gates; no protocol resumption (S3 reconnect opens a new Connection and new Links; credit and `{:unknown, _}` resends need host action; a half-open peer may refuse re-attach until its TTL expires) |
| AMQP1 broker | AMQP1 Parts1–3; Queue.Machine/Forwarding, `apps/graviton_mq_runtime/.../amqp10`, opt-in public lifecycle | PASS: independent queue model, pure protocol, runtime/auth/pressure, storage replay/fault/barrier tests. 2026-11-08: per-queue fencing and busy-Connection retry (`amqp10_availability_test.exs`, `amqp10_boundaries_test.exs`), active-once input (`connection_input_test.exs`), compaction replay (`queue_compaction_test.exs`); Linux `durable_queue_test.exs` and WAL `wal_compaction_test.exs`/`wal_crash_test.exs`/`wal_fault_test.exs` passed locally on Linux; independent-peer requalification passed in CI run 42501601934. 2026-11-12 S1a (unreleased, committed): plain-TCP listeners accept through `hell` 1.0.0-rc.14 ([ADR 0009](adr/0009-owned-network-stack.md)); a TCP listener failure closes its own connections while the owner and its state survive, sibling listeners are isolated; TLS listeners unchanged on OTP `:ssl`; local `mix test` PASS (`hell_handoff_test.exs`, `amqp10_runtime_test.exs`); independent-peer requalification PASS in hosted CI run 43150172756 for `8a368af` (Mosquitto 2.1.2, Paho 2.1.0, Artemis 2.41.0, Proton 0.40.0; 1,253 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS). 2026-11-12 S2 (unreleased): SASL ANONYMOUS/PLAIN server (Part 5) with a host `Auth` callback, principal passed to `authorize/3`, header deferral and bounded `:sasl_tasks`; pure codec/machine and shell tests PASS locally (`codec/sasl_test.exs`, `sasl/machine_test.exs`, `amqp10/connection_test.exs`, `amqp10_sasl_test.exs`); independent evidence PASS in hosted CI run 43177284736 for `4967d89`: Proton 0.40.0 → broker P1–P7 (`amqp10_sasl_proton_test.exs`: default ANONYMOUS, no-SASL unchanged, PLAIN over verified TLS with a wrong password refused, PLAIN over TCP only with opt-in, no-SASL and ANONYMOUS refused by required/PLAIN-only policies) (1,536 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS). 2026-11-13 S1b (unreleased, committed `72924ad`..`a124d3f`): TLS listeners accept through `hell`/`ex_ssl` 1.0.0-rc.17 ([ADR 0009](adr/0009-owned-network-stack.md)) on the same `HellHandoff` path as TCP; TLS 1.3 only; TLS options validated against one allowlist (`{:unsupported_tls_option, key}` / `{:invalid_tls_option, key}`), in-memory `key` accepted, `active_chunk_size` runtime-owned (16,384) and rejected from users; a TLS listener failure closes its own connections, as for TCP; concurrent TLS connections, handshakes included, bounded at `max_connections + 3`; the runtime neither references nor starts OTP `:ssl` (`extra_applications: [:crypto]`); local tests `hell_handoff_test.exs`, `tls_options_test.exs`, `mqtt_tls_test.exs`, `amqp10_tls_test.exs`, `connection_input_test.exs` PASS in Tests run 43223447801 and the `checks` job of CI run 43223448120 for `375f677`; independent peer PASS in the `interoperability` job of run 43223448120: `Proton TLS: broker protocol=tlsv1.3; host OpenSSL 3.0.13 ...; peer OpenSSL 3.0.13` (`amqp10_proton_test.exs`); installed consumers: `Broker TLS 1.3 listener round trip PASS; OTP :ssl not started` for the main and the embedding consumer, all installed-package checks PASS. 2026-11-13 S3 (unreleased): asynchronous Manager → queue requests (`send_request` with a 5 s deadline, three-way take-back classification, per-queue fences without blocking the Manager; the boot `watch` is the only blocking call), a never-executed enqueue settled `Released`, `Released` before Detach on fence, `amqp10_status/1` bounded at 1 s (750 ms queue part) with `queue_requests`, `queue_fences` and `:unresponsive`; local fault-injection B1–B8 (`amqp10_availability_test.exs`, `amqp10_boundaries_test.exs`, `amqp10_manager_requests_test.exs`, `queue_requests_test.exs`; [S3 plan log](superpowers/plans/2026-11-13-s3-amqp-reconnect-manager.md#execution-log)) PASS in Tests run 43223447801 and the `checks` job of CI run 43223448120 for `375f677`; that run's `interoperability` job, which includes the Proton → broker suites, passed | PASS: Proton0.40.0 fragmentation, zero credit, drain, annotations, settlement/release/redelivery, TCP/verified TLS, two-instance isolation and durable queue path | PASS: queue-owner/whole-VM recovery, abandoned lease release, Modified data, durable retirement and uncertain I/O; Accepted withheld until selected durable-through | Memory and opt-in local durable named move queues; SASL ANONYMOUS/PLAIN only (no EXTERNAL/SCRAM, no TLS-upgrade header); broker TLS is TLS 1.3 only (since S1b; no session resumption, no client-certificate revocation checking); broker always waits for the client protocol header; volatile termini, no Link resumption; TTL/absolute-expiry refused; since S3 an unanswered queue request fences only its queue at its 5-second deadline without blocking the Manager (a not-executed enqueue is settled `Released`, an uncertain one closes its Connection); `amqp10_status/1` can still wait up to 5 s if the Manager itself is unresponsive; compacted queue state must fit `max_log_bytes`; local selected-profile qualification is recorded below |

Empty lifecycle tests remain foundation evidence. G2 adds actual MQTT routing,
dual-instance state isolation, network/host delivery and standalone/embedded
archive exchanges. G4 adds actual AMQP memory queues and Proton evidence. No client
starts a broker as an installation side effect. Self-to-self exchanges are
additional evidence only.

The final integrated [G7 gates and installation checks](qualification/2026-10-30-g7-local-qualification.md)
passed **1,117 tests, zero failures**, all eight root commands with all peer
groups enabled, zero compilation warnings, 6,738 source references across
seven applications and no cycles. Seven archives and three clean installed
consumers passed; all 145 archived library files match the gated source.
These results include the clause-audit repairs, metadata, QoS2 order/quota,
exact AMQP message corpus and recovery cases. Final source-fixed sustained
traffic passed **900,182 ms / 35,976 exact round trips**, final drain and
complete cleanup. The local selected-profile G0–G7 exits are complete.
Hosted execution was NOT RUN at that local checkpoint. The subsequent
[release CI](https://github.com/gsmlg-dev/graviton_mq/actions/runs/40995883322)
passed all four external paths, recovery, a 300,073 ms / 11,996-round-trip
soak, final drain/cleanup and installed consumers. Public Hex installation
and publication checks also passed in the release qualification above.

## Foundation and active increments

| Capability | Implementation / regression location | Status and evidence |
| --- | --- | --- |
| Exact AMQP semantic identity and opaque content | `apps/graviton_mq_amqp10/lib/graviton_mq/amqp10/value.ex`; core message and outcome contracts | PASS: existing AMQP/core baseline tests |
| Generic AMQP null map key | `apps/graviton_mq_amqp10/lib/graviton_mq/amqp10/codec/value.ex`; `test/codec/value_compound_test.exs` and `value_null_key_schema_test.exs` | PASS: null key vectors/duplicates and Open/Begin/Error symbol-keyed schema regressions; 182 AMQP tests |
| Compound encoder allocation bound | Same codec; `test/codec/value_budget_test.exs` | PASS: preflight list/map/array/described budgets, exact size boundaries and a 24 MB process-memory regression; no eager map flatten/key index before admission |
| AMQP zero-width decode budget (2026-11-08) | `codec/limits.ex` `max_zero_width_elements` (default 65,536), `Codec.Value.decode_bounded/3`; `test/codec/value_zero_width_budget_test.exs` | Implemented; passed in the 2026-11-08 Linux run of the full required sequence for `696dca0`: `0x41`–`0x45` array elements are charged cumulatively per top-level decode (one performative) and shared across all sections of one message, one annotation check and one raw composite-field walk; excess fails with `:zero_width_element_limit` (annotation checks report `:annotation_limit`) before allocation |
| AMQP required scalar wire increment | Same codec; `test/codec/value_scalar_extension_test.exs` | PASS: 15 tests, 44 independent vectors; exact binary/ubyte/byte/short/int/long/timestamp/UUID types and compact signed constructors |
| AMQP frame encoder | `codec/frame.ex`; `test/codec/frame_encode_test.exs` | PASS: 13 tests, strict size/offset/alignment/channel/limit validation before allocation; opaque header/body; SASL frames only on explicit request, ≤512 octets (S2) |
| AMQP pure Flow schema | `performative/flow.ex`, `codec/performative.ex`; `test/codec/flow_performative_test.exs` | PASS: 16 tests, 11 fields, numeric/symbolic descriptors, tagged defaults and positional holes; no credit/session transitions |
| AMQP Attach and termini | `codec/attach.ex`, `codec/terminus.ex`, typed Attach/Source/Target | PASS: 31 focused tests; sender initial count, dynamic address/role rules, fields/filter/extension data, custom distribution modes and nonempty supported modes; no live Links |
| AMQP Transfer/Disposition and delivery states | `codec/delivery_performative.ex`, `codec/delivery_state.ex`, `codec/raw_field.ex` | PASS: 35 focused tests; exact tags, defaults/holes, continuation settled omission, wraparound data, nested Error/annotation provenance, existing core outcome mapping |
| AMQP format-0 message sections | `codec/message.ex`, `message.ex`; `test/codec/message_test.exs` | PASS: 17 tests; nine section schemas/order, original bytes authoritative, scalar/null application properties, forbidden content encoding and aggregate pre-allocation budget |
| Pure AMQP endpoint/session behavior | `endpoint.ex`, `session_engine.ex`, `serial.ex`; dedicated tests and `test/codec/stream_test.exs` | PASS: bounded incremental input, independent directional IDs/indexes, lazy fragments, windows/credit, finite ledgers/timers, four terminal outcomes, unknown/known-outcome loss; all AMQP modules forbid process/clock/transport dependencies. 2026-11-08: Begin accepts any uint window (`:ambiguous_session_window` removed), Flow ack checked by in-flight offset, in-flight Flow/Transfer tolerated after a clean local Detach (`endpoint_test.exs`, `session_engine_test.exs`); peer requalification NOT RUN |
| AMQP complete scalar/array wire subset | `value.ex`, `codec/value.ex`; `test/codec/value_wire_completion_test.exs` | PASS: exact-bit float/double/decimal, Unicode scalar char, homogeneous scalar/compound/described/nested arrays; twelve focused tests and73 independent Proton producer/consumer fixtures; historical symbol arrays preserved |
| Independent client dependency boundary | ADR 0007; architecture rules and package staging | PASS: seven archives; combined, broker-only embedding and client-only unpacked consumers; real client-only Mosquitto and Artemis exchanges with no broker runtime/storage/composition installed |
| MQTT CONNECT/CONNACK and opaque envelope | `apps/graviton_mq_mqtt/lib/graviton_mq/mqtt/codec`; `test/codec` | PASS: initial working-tree baseline, 80 MQTT tests; codec only |
| MQTT3.1.1 historical codec | CONNECT/CONNACK only; `test/codec/legacy_connect_regression_test.exs` and version boundary regressions | PASS: historical codec restored under latest owner instruction; MQTT3.1.1 runtime remains unimplemented and NOT RUN |

Initial audit ran `mix test` under Elixir 1.18.4 / OTP 28.5.0.1 in
`/tmp/graviton-goal-20261029-v4ozpgqs/baseline-build`: 294 tests, 0 failures
(core 9, AMQP 172, MQTT 80, storage 3, runtime 2, composition 28).
This is before G0 changes and before any network role.

G0/G1 integrated qualification on 2026-10-29 passed all eight root gates:
384 tests, zero failures (core 9, AMQP 182, MQTT 135, storage 3, client 22,
runtime 2, composition 31). The client count includes all 11 explicitly
enabled Mosquitto tests. Compilation had zero warnings; architecture analysis
covered 2,376 source references across seven applications; xref found no
cycles. Seven archives and three clean consumers passed, including real
network exchange from the client-only dependency closure. See the
[qualification record](qualification/2026-10-29-g0-g1.md) for reproducible
commands, clause/evidence mapping, peer configuration and remaining limits.

The 2026-10-30 integrated gates passed **529 tests, zero failures** (core 9,
AMQP 226, MQTT 191, storage 3, client 22, runtime 21, composition 57).
All 25 explicitly enabled external-peer tests ran: client→Mosquitto 11,
Mosquitto/Paho→broker 14. All eight root commands passed with zero compilation
warnings. Architecture analysis covered 3,265 source references across seven
applications; xref found no cycles. See [G2 qualification](qualification/2026-10-30-g2.md)
for installation evidence, the runtime privacy/TLS repairs and the distinction
between memory cleanup and durable recovery; see
[G3 codec evidence](qualification/2026-10-30-g3-codec.md) for AMQP increments.

After the transport/message schema increment and independent review repairs,
all eight root gates passed **612 tests, zero failures** (AMQP 309; other
application counts unchanged). All 25 MQTT external-peer tests remained enabled.
Compilation had zero warnings; architecture analysis covered 3,986 source
references across seven applications and xref found no cycles. This updates
pure-codec evidence, not either AMQP network-role exit.

The G3 client exit passed **698 tests, zero failures** with all eight root gates:
core 9, AMQP 368, MQTT 191, storage 3, client 38, runtime 21, composition 68.
All **30 external peer tests** ran, adding five real Artemis tests to the 25
MQTT paths. Compilation had zero warnings, architecture covered 4,735 source
references across seven applications, and xref found no cycles. Seven new
archives and all three clean consumers passed, including an independently
installed AMQP client exchanging with Artemis without broker packages. See
[G3 client qualification](qualification/2026-10-30-g3-client.md) for precise
scope, review repairs, peer versions, logs and recovery limitations.

## Mandatory semantics and profile limits

The clause inventories record accepted mandatory/conditional semantics,
explicit refusals and inactive predicates with source/test/interop/recovery
locators. The rows here summarize those detailed ledgers and their profile
boundaries; they are not a universal conformance declaration.

| Behavior | Required boundary |
| --- | --- |
| MQTT QoS | Initial G2 advertised Maximum QoS=1; G5 adds QoS2 and omits Maximum QoS for its normative default of 2; no business exactly-once claim |
| MQTT optional features | Explicit capability negotiation, supported behavior or specified rejection; never silently ignore accepted mandatory semantics |
| Sessions and reconnect | Clean Start/Session Expiry/Session Present with actual local state; stale connection events fenced; bounded retries |
| Host/network pressure | Finite packets, parser, pending/inflight/deliveries; explicit demand/ACK; host death and saturation tested |
| Operation completion | Local admission, peer handshake, explicit failure and unknown outcome are separate |
| Memory vs durability | Memory ACK is responsibility in memory; disk ACK waits for selected durable-through in G6 |
| AMQP responsibilities | Independent local/remote handles/channels; credit/sequence/settlement; release/redelivery and disconnect owner retained |
| Persistent recovery | Actual WAL/sync/streaming recovery; partial writes, crash/restart and failed/uncertain sync evidence required; 2026-11-08 compaction commits at one checkpoint rename ([ADR 0008](adr/0008-local-durability-profiles.md)), Linux tests passed locally for `696dca0` |
| Deferred | Clustering/Raft, management UI, cross-protocol bridge, AMQP transactions, QUIC, MQTT3.1 runtime |

## Stage exits and remaining execution

G0/G1 and the bounded G2 QoS0/1 memory path retain their original qualification.
G3 independently qualifies the AMQP client against Artemis; G4 adds the
Queue.Machine/memory broker and independent Proton. The G5 increment passed
884 tests and its original seven-archive/three-consumer exit. G6 adds actual
Linux local durability, streaming replay and installed crash/recovery checks.
Their dated counts identify earlier source; the final 1,117-test integrated
exit above includes all subsequent repairs.

The [MQTT inventory](qualification/2026-10-30-mqtt5-requirement-inventory.md)
records 252 literal requirement IDs and 74 unnumbered requirements; the
[AMQP inventory](qualification/2026-10-30-amqp10-requirement-inventory.md)
records 220 modal sentences and 302 grammar entries. Clause audits retain
source, unit, independent-peer and recovery locators for accepted semantics,
explicit refusals and inactive conditions. No confirmed source defect remains
pending in those reviews; individual execution limits remain explicit.

G7 has hash-pinned peers, four paths in CI, deterministic model/fuzz/resource
checks, final root gates and clean installation. The final-source 15-minute
soak passed all four paths with bounded resources, exact bytes/order, drained
responsibility and confirmed cleanup. Local selected-profile G0–G7 acceptance
is complete. At that local qualification checkpoint, hosted execution was
NOT RUN; commit, push, publication and deployment were outside the Goal.
The owner's subsequent [release authorization](ACTIVE_SCOPE.md#release-authorization--2026-10-30)
permits the `0.2.0` commit and publication. Dated local evidence remains
unchanged; hosted and public installation results accompany the
[GitHub release](https://github.com/gsmlg-dev/graviton_mq/releases/tag/v0.2.0).
These are bounded selected-profile results, not a universal AMQP1/MQTT5
conformance certificate or production throughput/security/power-loss claim.
