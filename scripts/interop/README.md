# Independent peer qualification

These peers are test tools. They are never production dependencies or substitutes
for a GravitonMQ client or broker. Use the Elixir/OTP pair in `.tool-versions`,
Python 3.12+, Java 21, CMake, a C/C++ compiler, pkg-config, OpenSSL, libffi and
cJSON development headers. The local durability profile requires Linux.

`prepare.py` downloads checksum-pinned Mosquitto 2.1.2 and Artemis 2.41.0,
builds Mosquitto with TLS and its built-in WebSocket implementation,
and installs hash-pinned Paho 2.1.0 and Qpid Proton
0.40.0 in a separate virtual environment. Proton must have TLS support.
Artemis comes from Maven Central with the Apache archive as a fallback
if the initial connection fails. Both sources use the same pinned SHA-512.
A checksum mismatch fails the run before extraction. Cached files are
verified again on every use.
Proton's CFFI build prerequisites are installed before its source build.

```bash
python scripts/interop/prepare.py --directory /tmp/graviton-peers
python scripts/interop/run.py --directory /tmp/graviton-peers \
  --logs /tmp/graviton-tests -- mix test
elixir scripts/stage_hex.exs /tmp/graviton-hex
python scripts/interop/run.py --directory /tmp/graviton-peers \
  --logs /tmp/graviton-packages -- elixir scripts/build_hex.exs /tmp/graviton-hex
python scripts/interop/run.py --directory /tmp/graviton-peers \
  --logs /tmp/graviton-soak-peers -- mix run --no-start scripts/interop/soak.exs \
  --duration 300 --rate 10 --payload-bytes 2048 --logs /tmp/graviton-soak
```

Use a fresh staging directory. The package check builds seven archives and
three consumers from their unpacked contents. It covers default standalone
startup, host-supervised embedding, and client-only installation without
broker/runtime/storage packages. Additional installed checks verify MQTT
durable-through and retained recovery, AMQP durable Proton enqueue/replay/
retirement, and client-owned QoS2 delivery recovery through Mosquitto.

The bounded soak runs all four paths concurrently, one outstanding round trip
per role, alternating MQTT QoS1/2 and explicitly settling AMQP deliveries.
It checks exact payload order/bytes, counted progress, VM/peer resources and
drained queues/connections before cleanup. Duration is 5–86400 seconds,
rate 1–50 per role per second and payload 16–16384 bytes. Memory/TCP is the
default. The optional Linux `--durable` profile enables both local broker
WALs, a persistent Paho session and durable Proton messages. It requires
successful WAL activity on both paths, zero observed WAL errors and a clean
reopen with one retained MQTT session and an empty AMQP queue. It does not
test power loss, TLS or remote broker persistence.

```bash
python scripts/interop/run.py --directory /tmp/graviton-peers \
  --logs /tmp/durable-peers -- mix run --no-start scripts/interop/soak.exs \
  --duration 1200 --rate 4 --payload-bytes 2048 --durable --logs /tmp/durable-run
```

Choose a fresh evidence directory on the disk under test. WAL and checkpoint
files remain in `stores/` for inspection. Publish only `samples.jsonl`,
`summary.json` and the wrapper's `evidence.json`. The summary counts
successful append calls, appended records, sync operations and compactions
through drain. Failed or indeterminate WAL operations count as errors.
The wrapper records early broker exits separately from cleanup. A missing
summary, nonzero exit or failed cleanup invalidates a run.

CI runs the five-minute memory profile and a separate durable job. The
durable interval is one hour on source release commits, 20 minutes for
other main pushes and 60 seconds for tags and pull requests. The local
health probe must report both protocols ready at drain and after durable
reopen. To qualify a target disk, use separate, empty directories on that
disk with `--duration 3600` and `--duration 86400`. Keep a sample per second,
record the filesystem and mount options, and retain both wrapper exit codes.
Run destructive power-loss tests only on a disposable, isolated fixture.

Omitting the command from `run.py` performs the startup probe. It validates
the real AMQP header over TCP and verified TLS, restricts peer listeners to loopback, chooses temporary
ports and records configuration, versions, command exit and cleanup in
`evidence.json`. Both temporary brokers are stopped and the generated Artemis
instance is removed on command success or failure. The explicit peer cache
and evidence directory remain available for inspection.

Artemis uses a temporary PKCS12 server key and a one-day test CA. The wrapper
exports `ARTEMIS_TLS_PORT`, `ARTEMIS_TLS_CA`, and `ARTEMIS_TLS_UNTRUSTED_CA` for
the client TLS tests. Those tests exchange real traffic in both directions
with independent Proton peers and reject an unrelated CA and wrong hostname.
Only public certificates are retained as evidence; private keys are deleted
with the temporary instance.

Artemis runs with `security-enabled=true`. `--allow-anonymous` maps peers
without SASL or with SASL ANONYMOUS to the generated guest role; SASL PLAIN is
checked against the temporary `graviton-test` user, so wrong passwords are
refused (`amqp10_artemis_sasl_test.exs` A3): the wrapper sets
`credentialsInvalidate=true` on the generated `GuestLoginModule`, without which
invalid credentials fall back to the guest role. The startup probe sends the SASL
header `AMQP 3 1 0 0`, which Artemis answers in either security mode.

`prepare.py --provided` validates explicitly supplied `GRAVITON_MOSQUITTO_BIN`,
`GRAVITON_PAHO_PYTHON`, `GRAVITON_PROTON_PYTHON`, `GRAVITON_ARTEMIS_HOME` and
`JAVA_HOME` paths. It still checks versions and Proton TLS support. Nix hosts
may need their compiler/pkg-config/library paths configured; the Ubuntu CI job
installs the corresponding development packages.

The workflow definition is a runnable qualification path. Local success does
not establish a hosted Actions result or publication. See
[the support matrix](../../docs/CAPABILITIES.md) for the checks actually run.

## MQTT client transports

The pinned Mosquitto job includes an MQTT 3.1.1 TCP test. For explicit WS
and WSS coverage, use an independent Mix host with
`{:http_web_socket, "== 1.0.0-rc.17"}` compiled in its dev profile. Set
`WS_HOST` to its absolute directory. With the Mosquitto environment from
`prepare.py` (including `GRAVITON_MOSQUITTO_BIN` and `LD_LIBRARY_PATH`),
run from the umbrella root.

```bash
MIX_ENV=test mix compile
GRAVITON_REQUIRE_MQTT_WS_INTEROP=1 \
elixir -pa "$WS_HOST/_build/dev/lib/*/ebin" -pa '_build/test/lib/*/ebin' -e '
  Mix.start()
  {:ok, _} = Application.ensure_all_started(:http_web_socket)
  root = "apps/graviton_mq_client/test"
  Code.require_file("test_helper.exs", root)
  Code.require_file("mqtt_websocket_test.exs", root)
  Code.require_file("mqtt_transport_mosquitto_test.exs", root)
'
```

The command requires the optional driver and a WS-enabled broker. It runs
five transport tests against Mosquitto and five local configuration and wire
tests. The external tests verify the client protocol level in Mosquitto's
log and exchange QoS 2 traffic in both directions with independent
`mosquitto_pub` and `mosquitto_sub` processes. The CLI peers use MQTT 5.
The client uses MQTT 3.1.1 over TCP and both MQTT 3.1.1 and 5.0 over WS
and verified WSS. The separate HTTP host leaves the umbrella dependencies
unchanged.

## MQTT broker WebSocket checks

For the broker test, compile an independent host with `gaoxy_http 0.16.10`
and its Plug dependencies. Set `GAOXY_HOST` to its absolute directory and
`GRAVITON_PAHO_PYTHON` to Python with Paho 2.1.0. Run on a host where Gaoxy
can obtain system memory and controller data. The tests start a loopback
listener, require the mqtt subprotocol and exchange QoS 0, 1 and 2 with both
versions. No third-party HTTP server starts as part of the broker application.

```bash
MIX_ENV=test mix compile
GRAVITON_REQUIRE_MQTT_WS_BROKER=1 \
elixir -pa "$GAOXY_HOST/_build/dev/lib/*/ebin" -pa '_build/test/lib/*/ebin' -e '
  Mix.start()
  root = "apps/graviton_mq/test"
  Code.require_file("test_helper.exs", root)
  Code.require_file("graviton_mq/mqtt_versions_paho_test.exs", root)
'
```
