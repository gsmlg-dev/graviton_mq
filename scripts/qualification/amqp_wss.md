# AMQP 1.0 over WS and WSS

Use the versions in `.tool-versions`, OpenSSL and a Linux host where Gaoxy
can read memory and cgroup information. The test script builds a [locked external HTTP host](wss_host/mix.exs)
in a temporary directory. No HTTP package is added to the umbrella.
From the repository root, set `GRAVITON_PROTON_PYTHON` to the interpreter
with Qpid Proton 0.40.0 from [peer preparation](../interop/README.md).

```bash
mix deps.get
GRAVITON_PROTON_PYTHON=/tmp/graviton-peers/python/bin/python \
  bash scripts/qualification/amqp_wss.sh
```

The script requires a visible Linux memory controller and a successful
Gaoxy safety sample, then exercises the unmodified default sampler. An
unreadable mount or missing controller fails this check before ExUnit starts.
The standard interoperability job runs it on a Linux runner.

Expect nine tests with no failures or exclusions. Without
`GRAVITON_PROTON_PYTHON` ExUnit excludes the independent peer check.

* The Elixir client rejects a wrong CA before SASL, then authenticates via
  ANONYMOUS with a trusted localhost certificate on the same listener.
  WS and WSS each carry 4,000 bytes of application data with a 512-byte
  frame limit. The receiver settles the delivery and the queue drains.
* The Python peer verifies the server certificate, TLS 1.3 and HTTP/1.1 ALPN.
  It checks rejection of the `mqtt` subprotocol, negotiates `amqp` and
  exchanges binary messages. Proton encodes and decodes AMQP values.
  On a new Session within the same WSS connection the sender resumes a
  volatile Target at byte seven. It receives one Accepted, verifies the tag
  is gone and leaves one ready message.

The host owns TLS. These checks cover server authentication and anonymous
SASL. They do not exercise mTLS, proxies or a broker restart.
