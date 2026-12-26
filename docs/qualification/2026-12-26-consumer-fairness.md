# Consumer scheduling under fan-in

## Scope

These short TCP measurements compare `6e935b85` with the scheduling changes
in this working tree. The load generator and broker ran in separate BEAM
VMs on one shared AMD EPYC host, each with four schedulers, Elixir 1.18.4
and OTP 28.5.0.1. The anonymous memory profile used one consumer, N
publishers, 256-byte payloads, a 1 s warmup and a 3 s sample. The two
protocols ran separately. The S5a driver from the baseline was restricted
to these scenarios and extended to N=64 for smoke runs. Its original
timing and delivery checks were retained on both sides.

The table shows **before → after**. Ingress counts publications started
during the sample that succeeded. Consumption counts arrivals during the
sample, including publications from warmup. End-to-end latency measures
first delivery of each publication started during the sample, including
deliveries during drain. All runs passed the delivery checks with zero
observed duplicates.

| Protocol | N | Ingress msg/s | Consumed msg/s | End-to-end p50 ms | End-to-end p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| MQTT 5 QoS 1 | 1 | 3763 → 2394 | 3763 → 2394 | 0.329 → 0.445 | 1.105 → 2.385 |
| MQTT 5 QoS 1 | 8 | 782.3 → 3840.7 | 199.7 → 3840.7 | 4379 → 1.949 | 4620 → 15.672 |
| MQTT 5 QoS 1 | 64 | 706.3 → 1850 | 22 → 1850.3 | 6124 → 31.870 | 6289 → 79.741 |
| AMQP 1.0 | 1 | 22.3 → 835.3 | 22.3 → 835.3 | 2.033 → 2.514 | 11.407 → 5.391 |
| AMQP 1.0 | 8 | 179 → 616 | 182 → 616 | 8.526 → 18.055 | 67.121 → 94.597 |
| AMQP 1.0 | 64 | 401.3 → 227.7 | 3.7 → 230 | 23701 → 345.267 | 26301 → 1110.850 |

AMQP single-publisher **acceptance** p50 fell from 43.998 to 1.088 ms.
At 64 publishers its admission rate also fell as credit issuance began to
track consumer progress. The AMQP p99 above one second at N=64, the higher
N=8 latency and lower N=1 MQTT throughput warrant further measurement.
These short samples are sensitive to other work on the host. Release
qualification still requires repeated longer runs, including durable
storage and slow policy callbacks.

## Scheduling and limits

- The TCP carrier for plain and TLS listeners uses `TCP_NODELAY`.
- MQTT readers pipeline up to 63 small PUBACK, PUBREC or PUBCOMP
  packets, each at most 256 bytes. The next command crosses a synchronous
  FIFO barrier. The broker validates each packet and its generation in
  order. Durable publication and delivery effects still wait for sync.
  Anonymous memory dispatch can complete a local authorization inline. Further nested dispatch and
  application policy callbacks use supervised tasks.
- AMQP groups eligible receivers across a pump wave. Claims start after
  the last successful registration generation for that queue and wrap.
  A claim rechecks writer and Link capacity before sending. Pump actions
  and shared status continuations each respect `max_pump_actions`.
- While the queue has at least two ready messages per registered consumer
  and an acceptance or rejection in the past 100 ms, the broker delays
  additional publication credit. For durable queues, a credited receiver
  goes first even if it is the sole consumer. Submitting a claim starts
  a 500 ms window to allow for earlier synchronized enqueues. A retirement
  resets that window to 100 ms. Existing grants remain valid. The shared
  50 ms retry timer serves an idle queue. After one second of deferral a
  publisher is eligible again subject to queue capacity.
- A single-credit claim stops at the first eligible message and preserves
  the unexamined suffix. The queue can still scan an entire ineligible
  prefix when byte limits or receiver exclusions prevent a claim.

The sparse-arrival regression test sends nine publications to three
credited receivers and waits for settlement after each delivery. Each
receiver received three messages with pump budgets of both 1 and 16.
The regression tests also exercise an idle receiver, a burst of 70 MQTT
deliveries followed by PINGREQ, the ACK barrier and FIFO after skipped
messages.

## Durable fan-in

The table below is the first-phase baseline. The [second-phase results](2026-12-26-recovery.md)
add a durable credit window and shared enqueue synchronization.

Run `mix run --no-start scripts/bench/run.exs --profile fanin --data-dir /path/on/disk --out /tmp/graviton-fanin`
from the umbrella root. This profile runs one subscriber and 64 publishers
with a window of one per publisher, a 1 s warmup and a 15 s sample per
protocol. Each payload has 256 bytes. This run used ext4 on a shared VM
and the isolated lock adapter in the [qualification record](2026-12-26-stabilization.md).
It uses [version 2 accounting](../TELEMETRY.md). Final counts include
warmup. The outstanding count includes sends awaiting their first arrival
at the end of the sample, even if they have yet to be acknowledged.

| Protocol | Accepted/s | Arrivals/s | Outstanding | Published / delivered | Duplicates | Drain ms | End-to-end p50 / p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| MQTT 5 QoS 1 | 128.3 | 128.3 | 64 | 2,181 / 2,181 | 0 | 787 | 494 / 947 |
| AMQP 1.0 | 76.8 | 75.1 | 116 | 1,280 / 1,280 | 0 | 1,107 | 1,244 / 1,645 |

Earlier exploratory 3 s ext4 runs exposed a single MQTT `:unknown_outcome`
and AMQP 113 accepted/s versus 24.7 arrivals/s, with 4.77 s to drain.
A repeat of MQTT passed even before the change, so the exact cause of
the unknown outcome is unconfirmed. We eliminated the extra sync for
a pending MQTT authorization ID and gave a credited durable AMQP consumer
an earlier scheduling opportunity. All three subsequent 3 s runs of both
protocols reconciled every publication. MQTT drained in 0.60–0.97 s and
AMQP in 0.89–3.98 s. The slowest AMQP run still had 191 outstanding at
the window boundary. The corresponding longer individual probes also
passed, with MQTT 200.5 accepted/s and 200.5 arrivals/s, AMQP 67.5 and 64.1.
These numbers are sensitive to disk contention. A separate tmpfs probe of
MQTT reached 379.3/s and is excluded from the ext4 comparison. Longer
runs with representative storage latency and multiple competing subscribers
remain necessary to establish a sustainable operating point.
