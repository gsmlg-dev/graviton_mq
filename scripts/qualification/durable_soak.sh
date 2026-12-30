#!/usr/bin/env bash
# See durable_soak.md. All generated evidence, including the WALs, stays local.
set -euo pipefail
umask 077

if (( $# < 2 || $# > 3 )) || [[ -z $1 || -z $2 ]]; then
  echo "Usage: $0 PEER_CACHE NEW_DIRECTORY [SECONDS]" >&2
  exit 2
fi
seconds=${3-86400}
if [[ ! $seconds =~ ^[1-9][0-9]{0,4}$ ]] || (( seconds < 5 || seconds > 86400 )); then
  echo "Expected a duration in 5..86400 seconds" >&2
  exit 2
fi

peers=$(cd -- "$1" && pwd -P)
[[ -f "$peers/environment.json" ]] || { echo "Prepare the peer cache first" >&2; exit 2; }
# Require an existing parent on the target filesystem. Never reuse a run.
mkdir -- "$2"
logs=$(cd -- "$2" && pwd -P)
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.."

{
  date -u +%FT%TZ
  printf 'version=%s seconds=%s lock=%s\n' "$(cat VERSION)" "$seconds" "${GRAVITON_MQ_LINUX_LOCK:-dual}"
  printf 'WAL and evidence volume\n'
  findmnt --target "$logs" --noheadings --output FSTYPE,VFS-OPTIONS
  printf 'Temporary peer instance volume\n'
  peer_tmp=$(python3 -c 'import tempfile; print(tempfile.gettempdir())')
  findmnt --target "$peer_tmp" --noheadings --output FSTYPE,VFS-OPTIONS
  elixir --version
} > "$logs/environment.txt"

trap 'echo "$?" > "$logs/exit-code"' EXIT
python3 scripts/interop/run.py --directory "$peers" --logs "$logs/peers" -- \
  mix run --no-start scripts/interop/soak.exs --duration "$seconds" --rate 4 \
    --payload-bytes 2048 --durable --logs "$logs/soak" || {
  rc=$?
  echo "$rc" > "$logs/peer-exit-code"
  exit "$rc"
}
echo 0 > "$logs/peer-exit-code"

python3 -B scripts/interop/check_timeline.py "$logs/soak/summary.json" "$logs/peers/evidence.json"

python3 - "$logs" "$seconds" <<'PY'
import json
import sys
from pathlib import Path

root = Path(sys.argv[1])
duration = int(sys.argv[2])
peers = json.loads((root / "peers/evidence.json").read_text())
result = json.loads((root / "soak/summary.json").read_text())


def check(condition, message):
    if not condition:
        raise SystemExit(f"FAIL {message}")


check(peers["command_exit_code"] == 0 and peers["peers_stopped"] and peers["instance_removed"],
      "peer cleanup")
for name in ("artemis", "mosquitto"):
    check(peers[name + "_exit_before_cleanup"] is None, f"early {name} exit")
for volume in ("peer_instance", "peer_logs"):
    check(peers["volumes"][volume]["samples"] >= 2, f"missing {volume} measurements")
check(peers["artemis_pressure"] is not None, "missing Artemis pressure evidence")
check(result["status"] == "PASS" and result["duration_ms"] >= duration * 1000, "summary or duration")
for key in ("workers_stopped", "broker_stopped", "python_peers_stopped"):
    check(result["cleanup"][key] is True, key)

total = 0
for protocol in ("mqtt", "amqp"):
    wal = result["wal"][protocol]
    check(wal["errors"] == 0 and wal["sync"] > 0 and wal["records"] > 0, f"{protocol} WAL")
    for side in ("client", "broker"):
        role = f"{protocol}_{side}"
        row = result["roles"][role]
        count = row["iterations"]
        # Match the driver's progress floor of a quarter of its 4/s target.
        check(count >= duration and row["duration_ms"] >= duration * 1000, f"{role} progress")
        check(row["sent_bytes"] == row["received_bytes"] == count * 2048, f"{role} bytes")
        if protocol == "mqtt":
            check(row["qos1"] == (count + 1) // 2 and row["qos2"] == count // 2, f"{role} QoS")
        total += count

for snapshot in ("final_broker", "reopened"):
    state = result[snapshot]
    mqtt, amqp = state["mqtt"], state["amqp"]
    check(mqtt["sessions"] == 1 and mqtt["connections"] == mqtt["pending_deliveries"] ==
          mqtt["prepared"] == mqtt["retained"] == 0, f"{snapshot} MQTT")
    check(amqp["connections"] == amqp["links"] == amqp["operations"] == 0, f"{snapshot} AMQP")
    check(all(amqp["queue"][key] == 0 for key in ("messages", "ready", "inflight", "bytes")),
          f"{snapshot} queue")

print(f"PASS durable traffic {duration}s, {total} round trips, both stores reopened")
PY
