#!/usr/bin/env bash
# Run from the target checkout. Both versions must be compiled in dev.
set -euo pipefail

root=$(pwd -P)
baseline=$(cd "${1:?provide a compiled 0.9.0 checkout}" && pwd -P)
out=${2:?provide a fresh absolute results directory}
[[ "$out" == /* && "$out" != / && "$baseline" != "$root" ]]
[[ $(cat "$baseline/VERSION") == 0.9.0 && $(cat VERSION) == 0.10.0 ]]
mkdir "$out"
data=$(mktemp -d "${TMPDIR:-/tmp}/graviton-credit.XXXXXXXX")
trap 'rm -rf -- "$data"' EXIT
findmnt --target "$data" --noheadings --output FSTYPE,VFS-OPTIONS
elixir --version

measure() {
  local tree=$1 n=$2 k=$3 version directory
  version=$(cat "$tree/VERSION")
  directory="$out/v$version-p$n-w$k"
  echo "Measuring $version with $n publishers and window $k"
  (
    cd "$tree"
    mix run --no-compile --no-start "$root/scripts/bench/run.exs" --profile fairness \
      --durable-target --publishers "$n" --publish-window "$k" --publish-timeout 180 \
      --duration 120 --consumers 4 --credit 1 --slow-ms 200 --data-dir "$data" --out "$directory"
  )
  python3 - "$directory/results.json" "$version" "$n" "$k" <<'PY'
import json
import sys

path, version, n, k = sys.argv[1:]
with open(path, encoding="utf-8") as stream:
    row, = json.load(stream)["results"]
broker = row["broker"]
assert row["runtime_version"] == version
assert (row["n"], row["publish_window"]) == (int(n), int(k))
assert row["status"] == "passed" and row["duplicates"] == 0
assert row["published"] == row["delivered"] > 0
assert all(v["in_window"] > 0 for v in row["receivers"])
assert all(row["drained_queue"][key] == 0 for key in ("ready", "messages", "inflight", "pending_publications"))
assert broker["publication_settle_us"]["count"] == broker["publication_retire_us"]["count"] == row["published"]
if version == "0.10.0":
    assert "publisher_grant_size" in broker
    assert row["pre_transfer_us"]["count"] == row["post_transfer_us"]["count"] == sum(v["offered"] for v in row["publishers"])
    assert row["idle_publishers"] == 0
summary = {key: row[key] for key in (
    "runtime_version", "n", "publish_window", "published", "throughput", "consume_rate",
    "publisher_min_rate", "publisher_jain", "idle_publishers", "fast_jain",
    "publisher_max_gap_us", "drain_us", "mean_inflight", "drain"
)}
for key in ("pre_transfer_us", "post_transfer_us", "accept_latency_us", "e2e_latency_us"):
    if row.get(key):
        summary[key] = row[key]["p99"]
for key in ("publisher_grant_us", "publication_retire_us", "wal_sync_us"):
    if broker.get(key):
        summary[key] = broker[key]["p99"]
if "publisher_grant_size" in broker:
    summary["median_grant"] = broker["publisher_grant_size"]["p50"]
summary["syncs"] = broker["sync_requests"]["count"]
print("CREDIT_RESULT", json.dumps(summary, separators=(",", ":")))
PY
}

# Reverse the pair order at every cell to distribute startup and storage drift.
first=$root
second=$baseline
for n in 8 1 64; do
  for k in 16 1 4; do
    measure "$first" "$n" "$k"
    measure "$second" "$n" "$k"
    swap=$first
    first=$second
    second=$swap
  done
done
