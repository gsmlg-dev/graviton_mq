# Active implementation scope

## Single-node releases — 2026-12-27

Each completed stage is committed and released on GitHub. [0.5.0](releases/0.5.0.md)
covers Phase 4 client recovery and admission control. [0.5.1](releases/0.5.1.md) covers
Phase 5 local durability, upgrades and sustained load. [0.6.0](releases/0.6.0.md)
covers Phase 6 MQTT acknowledgement recovery and batching, AMQP receiver
Session replacement, publication pressure and local health probes.
Clustering, Raft and Concord are
outside these stages. This supersedes earlier commit and release holds.
Hex publication and deployment remain separate decisions.

## GitHub source release — 2026-12-26

The owner authorized the [0.4.0 GitHub release](releases/0.4.0.md) after
the third stage. This supersedes the earlier release hold for this version.
Hex publication and production deployment remain separate decisions.

## P0–P3 implementation authorization — 2026-11-12

The owner authorized sub-projects S0–S7 of the
[P0–P3 design](superpowers/specs/2026-11-12-http-fetch-transport-and-p0-p3-design.md):
hygiene, owned transport on `hell`/`ex_ssl` (TLS 1.3-only broker), AMQP SASL
and client reconnect, MQTT topic aliases/subscription identifiers/shared
subscriptions, performance/telemetry/TTL, MQTT over WebSocket via
`http_web_socket` and `gaoxy_http`, and MQTT 3.1.1 runtime. UDP/QUIC,
clustering/Raft, management UI, bridges, transactions and AMQP 0-9-1 remain
excluded. Commit, push, version bump, release and publication are not
authorized. No sub-project is complete until its recorded exit evidence exists.

Status through the 2026-12-26 working tree before the 0.4.0 release.

| Sub-project | Status | Evidence |
| --- | --- | --- |
| S0 hygiene | Complete | `5cb8c19` (load-tolerant runtime tests, compaction tests), `a9fd9cd` (current-status summary, stale statements). No GitHub issues were filed for the 2026-11-08 Low review findings. |
| S1a owned transport (broker plain TCP on `hell`, client TLS on `ex_ssl`) | Complete | `c2accb9`..`8a368af`; hosted CI run 43150172756 for `8a368af` ([ADR 0009](adr/0009-owned-network-stack.md)) |
| S1b broker TLS on `ex_ssl` | Complete | [S1b plan](superpowers/plans/2026-11-13-s1b-broker-tls-ex-ssl.md); `72924ad`..`a124d3f` (#161 fixed in rc.14; #168 and #169 fixed in rc.17); hosted CI run 43223448120 (`interoperability` and `checks`) and Tests run 43223447801 for `375f677`: Paho and Mosquitto → MQTT broker and Proton → AMQP broker over TLS 1.3, Paho TLS 1.2-only refused, installed consumers serve TLS 1.3 without OTP `:ssl` ([ADR 0009](adr/0009-owned-network-stack.md)) |
| S2 AMQP SASL ANONYMOUS/PLAIN | Complete | [S2 plan](superpowers/plans/2026-11-12-s2-amqp-sasl.md); hosted CI run 43177284736 for `4967d89`: Proton 0.40.0 → broker P1–P7, client → Artemis 2.41.0 (`security-enabled=true`) A1–A3 including wrong-password refusal |
| S3 AMQP client reconnect, Manager block | Complete | [S3 plan](superpowers/plans/2026-11-13-s3-amqp-reconnect-manager.md); local broker fault injection B1–B8 (plan execution log); hosted CI run 43223448120 (`interoperability` and `checks`) and Tests run 43223447801 for `375f677`: client → Artemis 2.41.0 reconnect R1–R6 and F1–F3 with Proton 0.40.0 (the earlier run 43214315813 at `83567a7` failed only R2, an Artemis MULTICAST auto-create, fixed in `375f677`) |
| S4 MQTT Topic Alias, Subscription Identifiers, shared subscriptions | Complete | [S4 plan](superpowers/plans/2026-11-12-s4-mqtt-alias-subid-shared.md); same run: Paho 2.1.0 and mosquitto_pub/sub → broker, client → Mosquitto 2.1.2, T0 capability probes |
| S5 performance, telemetry, TTL | Implemented locally, native durability qualification outstanding | [Regression and interop evidence](qualification/2026-12-26-stabilization.md), [scheduling measurements](qualification/2026-12-26-consumer-fairness.md) |
| S6 MQTT over WebSocket | Optional client driver and broker Plug | [Local Paho and Mosquitto checks](qualification/2026-12-26-stabilization.md) |
| S7 MQTT 3.1.1 runtime | Opt-in in both roles | [Local two-version checks](qualification/2026-12-26-stabilization.md) |

**Release block (owner decision 2026-11-13).** S1b removes the OTP `:ssl`
broker TLS path. From the first S1b commit on `main` until
broker TLS on ex_ssl is qualified in hosted CI (#169 is fixed in rc.17),
no version may be released or published from `main`. That lifting condition
("broker TLS on ex_ssl qualified in hosted CI") was met at CI run 43223448120
on `375f677`. See the [0.4.0 TLS upgrade note](releases/UNRELEASED-s1b.md).

Run 43177284736 (CI) and 43177284490 (Tests) passed 1,536 tests with 0
failures, the 300 s four-role soak and seven archives with three installed
consumers. See the [capability matrix](CAPABILITIES.md) for per-role evidence.

## Release authorization — 2026-11-09

The owner requested publication of the next version containing the
post-0.2.1 review fixes below. The target is `0.3.0` (minor: new public
limits/APIs, forward-only compacted WAL format and the MQTT expiry-0 takeover
change), with seven synchronized packages, released from `main` through the
Release workflow. The owner kept the new takeover behaviour. This supersedes
the "no version bump, release or publication" statement of the maintenance
entry below. See the [release notes](releases/0.3.0.md) and
[qualification record](qualification/2026-11-09-v0.3.0-release.md).

## Maintenance authorization — 2026-11-08 (post-0.2.1 review)

The owner requested fixes for the High and Medium findings of the 2026-11-08
repository review. They were committed as `696dca0` and pushed to
`origin/main` on 2026-11-08; a follow-up commit stops fencing a queue on an
unknown enqueue outcome. No version bump, release or publication is
authorized. Fixed areas: a cumulative AMQP decoder
budget for zero-width array elements; full uint Begin windows and in-flight
Flow/Transfer tolerance after a clean local Detach; per-queue fencing instead
of Manager exit on unanswered lease/status queue calls, non-fatal busy-Connection capacity
retries and event-driven AMQP socket input; WAL compaction with generation
files and amended tail/header recovery (MQTT and AMQP owners); MQTT broker
holding of packets pipelined after CONNECT and expiry-0 takeover ending the old
session; and MQTT client checkpoint rewrites only on content change plus
socket/timer release after a final transport loss.

Evidence: the complete required sequence passed for `696dca0` on 2026-11-08 on a local
NixOS Linux x86_64 host (Elixir 1.18.5/OTP 28, not the pinned `.tool-versions`):
core 38, amqp10 467, mqtt 275, storage 82, client 103 (43 excluded), runtime
92 and graviton_mq 158 (68 excluded) tests, 0 failures, including the
Linux-only WAL/compaction/crash/durable tests. The excluded independent-peer
(Mosquitto/Paho/Proton) tests did not run there. Hosted CI run 42500780476
passed `checks` and the Tests workflow; its `interoperability` job passed the
core/mqtt/amqp10/storage/client/runtime suites, but `graviton_mq` had 1 of 158
failing: the Proton test "failed synchronization closes publication without
Proton Accepted" expected `storage: :failed` and saw the queue reported
`:unavailable`; the later sustained-traffic and archive/consumer steps were
skipped. The follow-up addresses that case; independent-peer
requalification is pending its CI interoperability run.

## Maintenance release authorization — 2026-11-08

The owner requested repairs for the current AMQP/MQTT review findings and
publication of the next version. The maintenance target is `0.2.1`, with
seven synchronized packages, on the existing `main` branch. The work covers
AMQP transient-capacity/fragment handling, local rejection of shared
subscriptions by persistent MQTT clients, regression coverage, release
qualification, commit/push and public publication. The existing selected
profiles and deferred features remain unchanged. See the
[release notes](releases/0.2.1.md) and
[qualification record](qualification/2026-11-08-v0.2.1-release.md).

## G0–G7 implementation authorization and history

Owner authorization: 2026-10-29, four independently verifiable network roles.
The 2026-10-28 review baseline was
`66b4a6c161f521cb6b6379ad4f952dcdc7f3447a`; the checkout was rechecked at that
same HEAD on 2026-10-29, with existing MQTT and documentation edits. Evidence
below applies to the working tree, not an assumed unchanged or published HEAD.
The HEAD and current changes were rechecked again on 2026-10-30 at the same
commit; the G0–G7 implementation is uncommitted.
The initial G3 client profile passed its Artemis and clean archive-consumer
exit in [the qualification record](qualification/2026-10-30-g3-client.md).
The bounded G4 Queue.Machine/memory broker exit passed its gates, independent
Proton path and rebuilt clean consumers; see [G4 evidence](qualification/2026-10-30-g4-broker.md).
G5 selected-profile clause review and its reported repairs now have final
integrated gate and installed-consumer evidence. The bounded
[G6 local durability exit](qualification/2026-10-30-g6-local-durability.md)
passed all eight gates (1,073 tests), seven archives and three installed
consumers under [ADR 0008](adr/0008-local-durability-profiles.md).
[G7 local qualification](qualification/2026-10-30-g7-local-qualification.md)
adds pinned peers, model/fuzz tests and a runnable CI path. Its final eight
gates passed 1,117 tests with zero failures/warnings; seven archives and three
installed consumers passed. The final 15-minute four-role memory/TCP run passed
35,976 exact round trips, final drain and complete cleanup. This closes the
local G0–G7 exits for the selected profiles. Hosted CI remains NOT RUN.
The clause audits retain exact profile and execution limits; no confirmed
source defect remains pending in their review.

## Scope and historical records

This authorization advances beyond completed AMQP codec milestones and MQTT
M0. Their exclusions describe those historical slices; they do not prohibit
the G0–G7 implementation below. Preserve their tests and acceptance records.
The [MQTT embedding design](superpowers/specs/2026-10-26-mqtt-broker-embedding-design.md)
continues to define broker/session, host API, backpressure, Will, expiry, and
TCP/TLS behavior. [ADR 0007](adr/0007-independent-network-client-application.md)
supersedes its proposed placement of client runtime in the broker package.

AMQP 1.0 and MQTT 5.0 are the operational targets. Preserve the existing MQTT
3.1.1 CONNECT/CONNACK codec and regression fixtures; that is a codec-only
compatibility surface. Legacy runtime requires its own later qualification.
MQTT 3.1, AMQP 0-9-1, clustering/Raft, management UI, cross-protocol bridges,
AMQP transactions, and the recorded QUIC TODO remain outside this Goal.

## Authorized stages and observable exits

| Stage | Implementation | Exit evidence |
| --- | --- | --- |
| G0 | Generic AMQP null map keys; pre-allocation compound byte budgets; capability matrix; client ADR | Independent vectors, allocation-bound regressions, historical schema regressions, complete repository gates |
| G1 | Independently installable MQTT5 client, pure client transitions, QoS0/1, negotiation, keep alive, errors, controlled reconnect | Fixed-version Mosquitto send/receive and failure tests; TCP/TLS; client-only package consumer with no broker runtime/storage |
| G2 | Single-node memory MQTT broker, topics, sessions, retained, Will/expiry, bounded host API, authn/authz, TCP/TLS | Paho/Mosquitto client, host/network paths, real two-instance isolation and cleanup |
| G3 | Necessary AMQP wire types, frame encoder, Attach/Flow/Transfer/Disposition, message sections/outcomes, pure endpoints, independent client | Graviton AMQP client against fixed-version Artemis |
| G4 | Deterministic Queue.Machine, runtime effects, memory AMQP broker | Qpid Proton credit, transfer, settlement, release/redelivery, disconnect responsibility |
| G5 | MQTT QoS2 and applicable MQTT5 semantics; AMQP flow/settlement/sequence/disconnect boundaries | Independent peers exercise duplicate, reconnect, wraparound and failure boundaries; legacy MQTT runtime separately qualified |
| G6 | Real WAL/sync/streaming recovery; MQTT session/retained/inflight persistence | Crash/restart, partial writes, explicit failed/unknown sync; durable ACK only after selected durable-through boundary |
| G7 | Four external interoperability paths in CI; resources, fuzz/model, soak, installation qualification | Clause-to-code/test/interop/recovery evidence for the selected profile, accurate published support matrix |

MQTT forms the first usable network path. AMQP work can proceed independently
with disjoint file/build ownership. Each change is reviewable; a stage stays
open until its actual exit evidence exists. A codec or empty supervisor does
not qualify a network role. The single-node memory profile is intermediate.

## Invariants and delivery

Protocol codecs and role transitions remain pure and return state/effects.
Running owners interpret sockets, clocks/timers, storage, and auth callbacks.
Keep AMQP semantic types, authoritative encoded messages, independently
allocated local/remote channels and handles, Session-owned Link state, stable
broker identities, and separate append/durable-through boundaries.

Client dependencies exclude broker runtime, storage, and product composition.
Client installation/startup must be tested from unpacked packages separately
from broker and combined consumers. Only the broker product owns the default
Application callback; each client is explicitly supervised by its host.

Initial MQTT broker negotiation advertises Maximum QoS=1. Unsupported optional
capabilities are negotiated off or rejected; mandatory semantics cannot be
silently ignored. QoS2 is no business exactly-once guarantee. Operation results
separate local admission, peer handshake completion, explicit failure, and
unknown outcome. Memory ACK is not disk durability.

Use `.tool-versions` and all eight commands in `AGENTS.md`. Report PASS, FAIL,
BLOCKED, NOT RUN, and UNSUPPORTED separately in the
[capability matrix](CAPABILITIES.md). Peer versions/configuration and exercised
paths accompany network evidence. The original Goal did not authorize a
branch/worktree, commit, push, release, publication, or deployment. Preserve
unrelated working changes.

## Release authorization — 2026-10-30

After the local G0–G7 exit, the owner explicitly requested commit and release,
including the existing Hex.pm publication workflow. This authorizes committing
and pushing the implementation on the current `main` branch and publishing
the seven synchronized packages as `0.2.0`, with a `v0.2.0` GitHub release.
It supersedes the original Goal's commit/publication restriction. New branches,
worktrees and deployment remain outside this authorization.

The local qualification records above retain their pre-publication status.
The [release notes](releases/0.2.0.md) describe the shipped profiles; the
[GitHub release](https://github.com/gsmlg-dev/graviton_mq/releases/tag/v0.2.0)
records hosted workflow and public package verification evidence after delivery.

Publication completed on 2026-10-30: all seven `0.2.0` Hex packages and the
annotated `v0.2.0` tag/GitHub release refer to code commit
`0b23da0fcbae9b91dacfdd2bd4384a4449a17694`. Hosted CI and three fresh public
Hex consumers passed all four network paths and installed recovery checks.
The [release qualification](qualification/2026-10-30-v0.2.0-release.md)
records exact workflow links, archive checksums and profile limits. This
post-publication documentation update changes no shipped library source.

Agent Note project: `graviton_mq` (see AGENTS.md).
