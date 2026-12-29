# AMQP 1.0 over WS and WSS

Use the versions in `.tool-versions`, OpenSSL and a Linux host where Gaoxy
can read memory and cgroup information. The external Mix project below
keeps HTTP dependencies outside the umbrella. From the repository root,
set `GRAVITON_PROTON_PYTHON` to the Python interpreter with Qpid Proton
0.40.0 from [peer preparation](../interop/README.md).

```bash
export GRAVITON_PROTON_PYTHON=/tmp/graviton-peers/python/bin/python
export GAOXY_HOST="$(mktemp -d)"
cat > "$GAOXY_HOST/mix.exs" <<'MIX'
defmodule WssHost.MixProject do
  use Mix.Project

  def project do
    [
      app: :wss_host,
      version: "0.0.1",
      deps: [
        {:gaoxy_http, "== 0.16.10"},
        {:gaoxy, "== 0.16.10"},
        {:websock_adapter, "== 0.16.10", hex: :gaoxy_websock_adapter},
        {:http_web_socket, "== 1.0.0-rc.17"},
        {:abyss, "== 1.0.0-rc.17"},
        {:hell, "== 1.0.0-rc.17"},
        {:plug, "== 1.21.0"},
        {:plug_crypto, "== 2.2.1"},
        {:mime, "== 2.0.7"},
        {:telemetry, "== 1.4.2"},
        {:telemetry_metrics, "== 1.2.0"},
        {:websock, "== 0.5.4"}
      ]
    ]
  end
end
MIX
(cd "$GAOXY_HOST" && MIX_ENV=prod mix deps.get && MIX_ENV=prod mix compile)
mix deps.get
MIX_ENV=test mix compile --warnings-as-errors
GRAVITON_REQUIRE_AMQP_WS=1 \
elixir -pa "$GAOXY_HOST/_build/prod/lib/*/ebin" -pa '_build/test/lib/*/ebin' -e '
  Mix.start()
  Mix.env(:test)
  for app <- [:graviton_mq_runtime, :graviton_mq_client, :gaoxy_http, :http_web_socket] do
    {:ok, _} = Application.ensure_all_started(app)
  end
  root = "apps/graviton_mq/test"
  Code.require_file("test_helper.exs", root)
  Code.require_file("graviton_mq/amqp10_web_socket_test.exs", root)
  Code.require_file("apps/graviton_mq_client/test/amqp10_websocket_test.exs")
'
```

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
