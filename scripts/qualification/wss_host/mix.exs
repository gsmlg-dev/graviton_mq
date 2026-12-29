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
