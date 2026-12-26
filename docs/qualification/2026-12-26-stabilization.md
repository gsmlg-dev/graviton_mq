# Broker and client stabilization, 2026-12-26

Base revision [6e935b85](https://github.com/gsmlg-dev/graviton_mq/commit/6e935b85dd1e33169d911ea4586a6f395565c9f1).
This record covers the unreleased working tree. No remote CI, publication or version change is implied.

This record covers the first phase. See [recovery and group commit](2026-12-26-recovery.md)
for subsequent behavior, measurements and remaining release checks.

## Behavior and design

| Risk | Implementation | Regression evidence |
| --- | --- | --- |
| Inbound MQTT QoS 2 reconnect performed a second exchange | Preserve the PUBREC phase across loss. Let the peer resume with DUP PUBLISH or PUBREL. Resume outbound QoS 2 at its stored phase only on a retained Session. | `composed_recovery_test.exs` crosses the two peer states with in-memory reconnect and checkpoint restoration. Mosquitto tests include SIGKILL followed by a fresh BEAM. |
| An accepted projection might overflow on restart | Reserve MQTT recovery space before acknowledgement. Atomically install a new generation when consecutive snapshots cannot coexist. AMQP can retain a smaller replayable history and budgets for lost leases before acceptance. | Repeated opens with a 70,000-byte MQTT log, a 4,096-byte AMQP log, near-capacity lease cleanup, incomplete writes and failed sync. See [ADR 0008](../adr/0008-local-durability-profiles.md). |
| A busy ingress path could starve consumers | Bound MQTT ACK pipelining and anonymous dispatch. Rotate AMQP claims by queue and defer new producer credit for a bounded time while a consumer is progressing. | Three eligible consumers share nine sparse arrivals equally. Tests also cover a receiver that stops requesting work. See [measurements](2026-12-26-consumer-fairness.md). |
| Acknowledgements might precede a shared durability barrier | At a WAL owner, cap a group at 64 requests, 1,024 records and 64 MiB. Return per-request positions after sync. MQTT can combine 16 adjacent decisions into one projection. | Hold directory sync, verify that both callers are waiting, then inject failed or unknown outcomes. See [Telemetry](../TELEMETRY.md). |
| AMQP message lifetime reset on redelivery | Use the earlier of relative and absolute deadlines. Retain deadlines across restart, sweep expired ready entries and check the writer boundary. | Proton checks TTL reduction, absolute expiry and discard. Queue tests cover replay and expiry after downtime. |
| Lost AMQP Link handles | Reauthorize and reattach a quiescent Link on its live Session. The peer can supply the missing terminus by name and direction. | SessionEngine, TCP and client tests cover both roles, conflict and refusal. Reconnect creates fresh endpoints and never blindly retries uncertain sends. |
| Alternate MQTT framing and transport | Opt into protocol level 4 at each endpoint. Keep MQTT 5 as the default. WS/WSS clients use an optional driver. Broker upgrades use a host-mounted Plug. | Paho and Mosquitto send actual packets. See [peer checks](../../scripts/interop/README.md), [client](../MQTT_CLIENT.md) and [broker](../MQTT_BROKER.md). |

## Test environment and limitations

Elixir 1.18.4, Erlang/OTP 28.5.0.1, Linux and four BEAM schedulers.
The Hex registry key request failed with an unknown CA. The local build used
the existing locked archives with their checksums verified. The registry
dependency-fetch step and installation into independent consumers remain
unqualified here. Seven local Hex package builds were checked without publishing.

- Format, warning-free compilation, umbrella architecture and xref cycle checks passed.
- A focused selection on the delivered source passed 1,063 tests. It covers
  core, both pure protocol suites, and selected broker, client, recovery,
  transport, scheduler, benchmark and event tests.
- This sandbox rejects opening a local Unix stream socket with `EPERM`. Both
  production directory locks use that facility. A full run before the final
  two scheduling refinements had 164 failures out of 1,702 cases. Of these,
  162 reported `eperm` directly, one waited for the client lock and one waited
  for the independent durable broker to start. No product lock was changed.
- To exercise persistent behavior, a separate source copy replaced just lock
  acquisition and release for the broker and MQTT client with nonblocking
  directory `flock` held by a helper port. The actual WAL, checkpoint, sync,
  fault injection, restart logic and assertions were retained. The helper is
  absent from the delivered source. Rerun the unmodified suite on a Linux
  host that permits the native lock before release.
- The final isolated run passed 1,703 tests, seed 187897. The seven
  applications reported 40, 385, 86, 539, 185, 182 and 286 cases with
  no failures or exclusions. The wrapper ran Mosquitto 2.1.2, Paho 2.1.0,
  Artemis 2.41.0 with authentication enabled, and Qpid Proton 0.40.0.
  It verified AMQP TLS and confirmed peer shutdown and instance removal.
- The 300-second four-role memory soak ran on the delivered lock path with
  2,048-byte payloads. It finished 11,975 iterations across the four roles in
  300,088 ms. The broker had no connections, links, queued messages, sessions
  or pending deliveries at the end. Workers, peers and broker stopped cleanly.
  The subsequent scheduling changes affect durable profiles only.
- Separate optional-driver runs passed 10 client cases and two Paho broker
  cases. These overlap some TCP coverage. The client exercised WS and WSS
  against Mosquitto with `http_web_socket` 1.0.0-rc.17. The broker exercised
  plain WS through Gaoxy HTTP 0.16.10. Missing cgroup controller data required
  a physical-memory probe in the isolated Gaoxy test host. Native cgroup
  sampling and TLS termination in that host remain unverified.
- All ten smoke scenarios and both durable 64-publisher scenarios passed
  on ext4 using the isolated lock adapter. See the [rate, latency and
  drain table](2026-12-26-consumer-fairness.md#durable-fan-in) for the
  earlier MQTT unknown outcome, run-to-run variance and AMQP backlog.

## Deployment boundaries

Back up the whole stopped store before an upgrade. A build predating
`messages_expired/v1` cannot replay a log containing that event. Existing
already-full logs may need extra capacity for cleanup. Leave disk space for
a replacement generation. File sync tests and process kills do not establish
power-loss behavior on a particular device.

The local durability profile has a single owner. Per-queue AMQP serialization
limits concurrent sync sharing. Consumer scheduling gives a bounded preference
without guaranteeing a latency target. Link recovery currently requires the same Session
and no unsettled or partial delivery. Cross-Session unsettled reconciliation,
durable AMQP client process state and application-level exactly-once delivery
remain outside the implemented profile.
