# ADR 0009: Owned network stack (`hell` and `ex_ssl`)

- Status: Accepted by the owner, 2026-11-12
- Date: 2026-11-12
- Implementation/acceptance: S1a committed on `main` (`c2accb9`..`3407f3b`,
  pins updated to rc.14 in `ccac792`, CI test fixes in `8a368af`);
  independent-peer requalification PASS in hosted CI run 43150172756 for `8a368af` (Mosquitto 2.1.2, Paho 2.1.0, Artemis 2.41.0, Proton 0.40.0; 1,253 tests, 0 failures; 300 s four-role soak PASS; seven archives and three installed consumers PASS);
  local packaging (seven archives, three installed consumers) PASS on a rerun; the first local run failed once in the embedding consumer's durable recovery script ("installed recovered MQTT subscription did not complete", 5 s timeout) while synchronous disk writes took 57-86 ms; the committed baseline passed once. Design and spike record:
  [P0–P3 / S1 design](../superpowers/specs/2026-11-12-http-fetch-transport-and-p0-p3-design.md);
  plan: [S1a owned transport](../superpowers/plans/2026-11-12-s1a-owned-transport.md).
  S1b committed on `main` (`72924ad`..`a124d3f`, interleaved with S3 commits);
  qualified in hosted CI run 43223448120 (`interoperability` and `checks`
  PASS) and Tests run 43223447801 (PASS) for `375f677`; design:
  [S1b spec](../superpowers/specs/2026-11-13-s1b-broker-tls-ex-ssl-design.md);
  plan: [S1b broker TLS](../superpowers/plans/2026-11-13-s1b-broker-tls-ex-ssl.md)

## Context

Until 0.3.0 the umbrella had no third-party dependency. Broker listeners owned a
`:gen_tcp`/`:ssl` listen socket and polled `transport_accept`; the client
wrapped `:gen_tcp`/`:ssl`. The owner chose the network packages of
`gsmlg-dev/http_fetch` as the project's network stack: `hell` (TCP/TLS server,
a Thousand Island fork) and `ex_ssl` (TLS). AGENTS.md previously treated only
standard Elixir/OTP networking and TLS as infrastructure and excluded
speculative runtime dependencies.

A throwaway spike (`hell`/`ex_ssl` `1.0.0-rc.13`, telemetry 1.4.2, Elixir
1.18.5/OTP 28, TLS 1.3 mTLS on loopback; design §3.5.1) found:

- a single non-owner Writer can send on an accepted ex_ssl server socket while
  the handler receives; concurrent senders get `{:error, :busy}`;
- `Hell.Socket.peercert/1` returns the client leaf under `verify_peer`;
- a TLS 1.2-only client is refused by the TLS 1.3-only ex_ssl server;
- Hell re-arms `active: :once` after every `handle_data/3`, so pausing input
  from a Hell handler needs a "drain-pause" workaround
  ([gsmlg-dev/http_fetch#162](https://github.com/gsmlg-dev/http_fetch/issues/162),
  needed);
- **blocker:** an ex_ssl server whose write is blocked by a non-reading peer
  stops receive processing and socket calls; OTP `:ssl` keeps reading
  ([gsmlg-dev/http_fetch#161](https://github.com/gsmlg-dev/http_fetch/issues/161)).
  Mutual-write MQTT/AMQP traffic would deadlock into a `send_timeout` close.

## Decision

`hell` and `ex_ssl` are owner-authorized infrastructure, like OTP networking.
They are the first third-party dependencies and are pinned exactly:
`graviton_mq_runtime` declares `{:hell, "== 1.0.0-rc.17"}` (bringing `ex_ssl`
and telemetry 1.4.2 transitively); `graviton_mq_client` declares
`{:ex_ssl, "== 1.0.0-rc.17"}`. The umbrella now has a `mix.lock`. The
Ranch/Bandit/Phoenix/Ra/Khepri exclusion is unchanged for everything else.
Dependency policy tests pin this external set.

The 2026-12-26 working tree adds `:telemetry` as a direct dependency of the
runtime and client, using the existing locked version. Optional WebSocket
hosts provide their own `:http_web_socket` or `:gaoxy_http` installation.
The default network stack and pure applications need neither driver.

S1 is split:

- **S1a (this decision's implementation).** Broker plain-TCP listeners (MQTT
  and AMQP 1.0) accept through a Hell server using `Hell.Transports.TCP`. Hell
  owns accept only. `GravitonMQ.Runtime.HellHandoff`, the Hell handler, starts
  the protocol Connection under the existing `:connections`
  DynamicSupervisor, transfers socket ownership, sends `{:accepted, raw}` and
  monitors the Connection, living exactly as long as it. Connection, Writer,
  `active: :once` arming and backpressure are unchanged. Because input is never
  read in a Hell handler, the drain-pause workaround for #162 is not needed for
  this layout; it replaces the earlier "byte pump" layout of the design.
  Client TLS uses ex_ssl `SSL`; client plain TCP stays on `:gen_tcp`; the
  client no longer uses OTP `:ssl`.
- **S1b (implemented and CI-qualified, 2026-11-13).** Broker TLS listeners
  (MQTT 5.0 and AMQP 1.0) accept through a Hell server using
  `Hell.Transports.SSL` (ex_ssl) on the same accept-only `HellHandoff` path as
  TCP. Hell runs the TLS 1.3 handshake in the handler, bounded by the
  protocol's `connect_timeout`; only after a successful handshake does the
  handler start the Connection and hand it the `%SSL.Socket{}`. Broker TLS is
  TLS 1.3 only. The OTP `:ssl` accept loop is deleted, the runtime no longer
  references OTP `:ssl` and declares `extra_applications: [:crypto]`, and the
  architecture check forbids OTP `:ssl` in the runtime as well as the client.
  TLS listener options are validated against one allowlist for both
  protocols (`{:unsupported_tls_option, key}` / `{:invalid_tls_option, key}`).
  In-memory private keys (`key`) are accepted, because #168 is fixed in rc.17;
  every `password` still reaches Hell only as a 0-arity closure (defence in
  depth). The runtime always sets `active_chunk_size: 16_384` on TLS listeners
  (#169), so every active-once delivery is at most 16 KiB and the MQTT and
  AMQP input limits keep their plain-TCP semantics; `active_chunk_size` is
  runtime-owned and rejected in user `tls_options`. Hosted CI run
  43223448120 for `375f677` (`interoperability` and `checks` PASS; Tests run
  43223447801 PASS) recorded: `Paho TLS round trip PASS
  cipher=('TLS_AES_128_GCM_SHA256', 'TLSv1.3', 128) openssl=OpenSSL 3.0.13`;
  `TLS1.2-only refused: TLSV1_ALERT_PROTOCOL_VERSION`; `Mosquitto TLS: broker
  protocol=tlsv1.3; peer OpenSSL 3.0.13`; `Proton TLS: broker
  protocol=tlsv1.3; host OpenSSL 3.0.13 ...; peer OpenSSL 3.0.13`; and
  `Broker TLS 1.3 listener round trip PASS; OTP :ssl not started` for both
  the main and the embedding installed consumer, with all installed-package
  checks PASS.

  History: #161 was fixed in `ex_ssl` 1.0.0-rc.14 (server
  writes go through a writer process); after updating the pins to rc.14 the
  original reproduction (Writer blocked by a non-reading peer while the
  client sends) delivered the client bytes and answered `setopts` promptly in
  3/3 runs, where rc.13 delivered nothing within 5 s. #162 was fixed in
  `hell` 1.0.0-rc.14 (`{:pause, state}`, `pause_input/1`, `resume_input/1`);
  the accept-only layout does not use it.
  Pins moved to rc.17 on 2026-11-13 for two S1b prerequisites, both verified
  by a throwaway behavioural test before the update:
  gsmlg-dev/http_fetch#168 (Hell redacts `password`, `key`, `sni_fun` and
  nested `certs_keys`/`sni_hosts` secrets from listener telemetry; a known key
  password was absent from `[:hell, :listener, :start]` metadata) and
  gsmlg-dev/http_fetch#169 (ex_ssl server option `active_chunk_size` bounds
  each active-once delivery; with 16 KiB every delivery was ≤ 16,384 bytes and
  the byte stream was exact, while without it one delivery was 470,016 bytes).
  The TLS 1.3-only broker (ex_ssl has no TLS 1.2 server) is a documented
  breaking change ([upgrade note](../releases/UNRELEASED-s1b.md)).

The client offers `versions: [:"tlsv1.3", :"tlsv1.2"]` by default, preserving
the pre-ex_ssl compatibility; a caller-supplied `versions` wins.

## Consequences

Listener failure semantics change for plain-TCP listeners: Hell closes its
handlers' sockets when the server exits and a stopping handler stops its
Connection, so a TCP listener failure closes that listener's live
connections. The protocol owner (MQTT Broker, AMQP Manager), queues and
retained messages survive. Since S1b, TLS listeners have exactly the same
failure semantics: a TLS listener failure closes that listener's live
connections (previously they survived on OTP `:ssl`), and the owner, queues,
sessions and retained messages survive. Listeners are isolated from one another under a generic
one_for_one `GravitonMQ.Runtime.ListenerSupervisor` (child `:listeners`,
started only when listeners are configured, last child of each protocol's
rest_for_one supervisor). More than 3 listener crashes within 5 s escalate to
a restart of that protocol's listeners only; the owner is untouched.

Client TLS options that ex_ssl does not support fail at connect with an
explicit error, for example
`{:error, {:option, :server_only, :honor_cipher_order}}`; they are never
silently dropped.

`mix graviton_mq.check_architecture` (xref/AST based) allows `Hell`/`Hell.*`
only in `graviton_mq_runtime` and ex_ssl `SSL`/`SSL.*` only in runtime and
client. Protocol applications reject both as transport modules; core, storage
and the public composition cannot reference them; neither
`graviton_mq_runtime` nor `graviton_mq_client` may reference OTP `:ssl`
(owner decision 2026-11-13, S1b). Tests may still start OTP `:ssl` as an
independent peer.

Hex staging now passes external version requirements through unchanged and
rejects other non-umbrella dependency forms; archives and installed consumers resolve `hell`/`ex_ssl`
from Hex. Packaging evidence: local packaging (seven archives, three installed consumers) PASS on a rerun; the first local run failed once in the embedding consumer's durable recovery script ("installed recovered MQTT subscription did not complete", 5 s timeout) while synchronous disk writes took 57-86 ms; the committed baseline passed once.

Operational budgets and limits (detailed in the `HellHandoff` source comment):

- Rebinding a fixed port retries `:eaddrinuse` every 20 ms for at most 1 s,
  covering a restart that races the previous Hell tree's socket close. The
  retry runs in listener init and blocks the `ListenerSupervisor` (and
  `GravitonMQ.status/1`) meanwhile; a genuine conflict fails start explicitly.
- Shutdown: Connection release 5 s plus 0.5 s kill wait; handler drain 6 s;
  residual `Hell.stop` 7 s; listener child shutdown 14 s. N listeners (TCP or
  TLS) stop sequentially, so worst-case wall time is N × 14 s.
- TLS handshakes: Hell's `handshake_timeout` is the protocol's
  `connect_timeout` (MQTT default 3,000 ms; AMQP default 2,000 ms, 1..3,000),
  which also bounds the server flight and `sni_fun`. The protocol's own
  CONNECT/header timer starts after the handshake, so a TLS client gets at
  most 2 × `connect_timeout` for TLS plus CONNECT/header. Hell applies
  `num_connections` per acceptor, so each of the 4 acceptors of a TLS
  listener gets `ceil(max_connections / 4)`: concurrent TLS connections,
  handshakes included, are bounded at `max_connections + 3` (exact when
  divisible by 4). Established Connections stay capped at `max_connections`.
  TCP listeners keep the S1a value.
- No TLS session resumption (every connection performs a full handshake) and
  no client-certificate revocation checking.
- Listener wiring does not block: it uses `send_request` to the protocol
  supervisor. The connection spec is published in a listener-owned
  `:protected` ETS table with allowlisted keys only; handlers accepted before
  wiring wait for it.
- `nodelay: true` on accepted connections prevents short protocol responses
  (for example AMQP dispositions) waiting for a delayed TCP acknowledgement.
- Known limits: ordering of the handler's `{:accepted, raw}` before the port's
  first `{:tcp, …}` is not formally guaranteed by Erlang (two senders),
  although locally it is practically safe; a `:kill`ed handler skips its
  terminate and leaves its Connection outside Hell's accounting.

Evidence (2026-11-12, local, uncommitted): full umbrella `mix test` with 0
failures; client TLS 1.3/1.2 tests against an OTP `:ssl` peer pass. Independent
peers (Mosquitto, Paho, Artemis, Proton) are NOT RUN; they require CI.
