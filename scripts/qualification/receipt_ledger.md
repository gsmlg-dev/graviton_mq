# Pre-drain recovery reconciliation

[receipt_ledger.py](receipt_ledger.py) reads two sealed JSONL files on the
observer host. It checks whether every confirmed publication was delivered
intact at least once after recovery. It never connects to a broker, controls
power, or modifies an input. The [four-role soak](durable_soak.md) consumes
throughout the run, so its logs cannot serve as these ledgers.

## Local broker crash drill

With the pinned [independent peers](../interop/README.md) prepared, run
from the Linux checkout. Supply a **new** output directory on a scratch
volume with an existing parent. Use the deployment lock mode.

```bash
mix compile --warnings-as-errors
/tmp/graviton-peers/python/bin/python -B scripts/qualification/receipt_crash.py /mnt/test/receipt-crash
```

[The driver](receipt_crash.py) starts a [dedicated broker VM](receipt_crash.exs)
on loopback ports. Proton sends eight unsettled messages to a durable
AMQP Target, records Accepted and settles them. Paho publishes eight
messages to an offline MQTT 5 session, four each at QoS 1 and QoS 2.
The sender checks PUBACK or both PUBREC and PUBCOMP. The observer syncs
each ledger entry and seals both receipt files before SIGKILL of its own
child. A fresh VM reopens both stores. Each backlog must contain eight
messages before and after the crash. New receivers log the actual bytes'
digests before settlement. The broker must show both backlogs and
outstanding deliveries at zero before the delivery files are sealed.

Require exit zero, a verified SIGKILL and two `matched` summaries. In
this controlled drill no delivery was attempted before the crash, so the
driver also requires zero duplicates. Preserve the output locally,
including the plan and four JSONL ledgers. These observers share the
broker's host and filesystem. This exercises process death with the OS
running. The following separate capture contract applies to off-host
qualification.

## Capture contract

1. Use an isolated test store, a fresh run ID, one protocol, one broker
   version and one stream. Store the plan, broker build, device, mount,
   lock mode and fault evidence separately. The stream label must identify
   the store and destination unambiguously. Keep the publisher and recovery
   observer on independent storage outside the broker's failure domain.
2. Arrange durable routing with **no delivery before recovery**. Disable
   expiry and unrelated traffic. Stay below queue, packet and session limits.
   For [AMQP 1.0](../../docs/AMQP10_BROKER.md#recovering-a-publication)
   use a persistent queue, a durable Target and unsettled publications.
   Record remote Accepted. For [MQTT 5](../../docs/MQTT_BROKER.md) prepare
   an offline persistent session with a matching non-shared subscription
   at QoS 1 or 2, a sufficient Session Expiry Interval and no retained
   traffic. Count a successful PUBACK for QoS 1 or successful PUBREC for
   QoS 2. This broker commits routing before PUBREC. Also track PUBREL
   and PUBCOMP separately for protocol completion.
3. Journal each application ID and payload digest before sending. Send
   once per unique ID. Persist positive receipts off-host and retain
   independent attempt and confirmation totals. A local socket write
   never counts. Classify a send interrupted without a known outcome as
   `uncertain`. A rejection, routing failure, missing observation or failed
   journal write invalidates the trial. Never relabel these as uncertain.
   Seal and sync the publisher evidence before inspecting recovery data.
4. Reopen the original broker store without publisher retries or replay.
   Drain through one independent receiver, resuming the original MQTT
   session with Session Present. Log every delivery including repeats
   before settling it. Compute SHA-256 over the original application
   payload bytes on each side, independently. Include the ID in those
   bytes. Never copy expected digests into observed rows. Check that
   outstanding deliveries and backlog reach zero, record that evidence
   separately and only then seal the delivery file with `drained: true`.
   A quiet connection or timeout alone cannot establish drain.

## File format and invocation

Use one UTF-8 JSON object per line with a final LF on **every** line.
The header binds the complete file to its role and run. Application IDs,
run and stream labels use 1–128 ASCII characters matching
`[A-Za-z0-9][A-Za-z0-9_./:-]{0,127}`. Version is numeric `X.Y.Z` and
protocol is `amqp10` or `mqtt5`. Digests are 64 lowercase hex digits.
In each footer, `rows` counts observations only. Its SHA-256 covers the
exact header and observation bytes including their newlines, excluding
the footer. Any change to whitespace requires a new digest at capture.

The following synthetic pair uses payloads `r42.1` and `r42.2` without
trailing newlines. The second send had an uncertain outcome.

`receipts.jsonl`

```jsonl
{"run":"r42","stream":"orders-42","version":"0.12.0","protocol":"amqp10","kind":"receipts"}
{"id":"r42.1","sha256":"9550c2e41e12a563033b8c754df6d418b81a4200130a3969a3b293cc5792c47d","outcome":"confirmed"}
{"id":"r42.2","sha256":"7f8a9fd1530b13373112d142773aa508f995e5fdadac56e8973bb7c1bf4a2a5b","outcome":"uncertain"}
{"rows":2,"sha256":"924df4e634a7b10af6f577d7750fabfdb8f4e4a6588cc423eb99e6a409d5ffe7"}
```

`deliveries.jsonl`

```jsonl
{"run":"r42","stream":"orders-42","version":"0.12.0","protocol":"amqp10","kind":"deliveries"}
{"id":"r42.1","sha256":"9550c2e41e12a563033b8c754df6d418b81a4200130a3969a3b293cc5792c47d"}
{"rows":1,"sha256":"bbd4f9dfe879b0dd4fff1b031b5bcb8d24f9cb266fe282f2eb5927b877d98977","drained":true}
```

Supply expected counts from the independent capture record. Deriving
them from a possibly damaged ledger defeats the completeness check.

```bash
python3 -B scripts/qualification/receipt_ledger.py receipts.jsonl deliveries.jsonl \
  --run r42 --version 0.12.0 --stream orders-42 --protocol amqp10 --attempts 2 --confirmed 1
python3 -B scripts/qualification/receipt_ledger_test.py
```

| Exit | Result | Interpretation |
| --- | --- | --- |
| 0 | `matched` | Every confirmed ID appeared with matching bytes. The example reports one absent uncertain ID. |
| 1 | `failed` | A confirmed ID is missing, a digest differs, or an unattempted ID appeared. One good copy cannot excuse a corrupt one. |
| 2 | `inconclusive` | Incomplete or invalid evidence, inconsistent identity or totals, no confirmations, unreadable input or invalid invocation. |

Matching redeliveries count as duplicates. Uncertain IDs are counted
separately as recovered or absent. Neither affects the at-least-once
check. The checker permits up to one million attempts, two million
delivery observations and 1,024 bytes per line. Memory scales with
unique IDs. Missing output or any abnormal termination is inconclusive.

The checksums detect accidental changes. They cannot authenticate the
recorder or prove that an interruption occurred, the observer was
independent, or the drain was complete. Review that evidence separately.
A match alone establishes neither exactly-once delivery nor production
power-loss qualification.
