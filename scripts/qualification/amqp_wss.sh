#!/usr/bin/env bash
# Run the external HTTP host with its real Linux memory and cgroup sampler.
set -euo pipefail
: "${GRAVITON_PROTON_PYTHON:?set the interpreter installed by scripts/interop/prepare.py}"
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."
host=$(mktemp -d "${TMPDIR:-/tmp}/graviton-wss.XXXXXXXX")
trap 'rm -rf -- "$host"' EXIT
cp scripts/qualification/wss_host/mix.{exs,lock} "$host/"
(
  cd "$host"
  export MIX_ENV=prod
  mix deps.get --check-locked
  mix compile
)
MIX_ENV=test mix compile --warnings-as-errors
GRAVITON_REQUIRE_AMQP_WS=1 elixir -pa "$host/_build/prod/lib/*/ebin" \
  -pa '_build/test/lib/*/ebin' -e '
  Mix.start()
  Mix.env(:test)
  for app <- [:graviton_mq_runtime, :graviton_mq_client, :gaoxy_http, :http_web_socket] do
    {:ok, _} = Application.ensure_all_started(app)
  end
  memory = Gaoxy.ResourceBudget.SystemMemory.detect()
  if memory.fallback?, do: raise("memory detection failed #{inspect(memory.reasons)}")
  {:ok, _} = Gaoxy.ResourceBudget.Safety.detect(memory)
  controllers = Map.fetch!(memory.metadata, :controller_locations)
  if controllers == [], do: raise("expected a visible Linux memory controller")
  IO.puts("Gaoxy default memory probe OK, controllers=#{length(controllers)}")
  root = "apps/graviton_mq/test"
  Code.require_file("test_helper.exs", root)
  Code.require_file("graviton_mq/amqp10_web_socket_test.exs", root)
  Code.require_file("apps/graviton_mq_client/test/amqp10_websocket_test.exs")
'
