"""Run the same durable AMQP benchmark in three precompiled checkouts."""

import argparse
import json
import subprocess
from itertools import product
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[2]
VERSIONS = ("0.9.0", "0.10.0", "0.11.0")
PUBLISHERS = (64, 8, 1)
WINDOWS = (16, 1, 4)
LATENCIES = ("accept_latency_us", "e2e_latency_us")
TRANSFER = ("pre_transfer_us", "post_transfer_us")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def schedule(counts):
    # Each version runs first, second and last once per cell.
    for repeat in range(3):
        for index, (n, k) in enumerate(product(counts, WINDOWS)):
            offset = (index + repeat) % 3
            for version in VERSIONS[offset:] + VERSIONS[:offset]:
                yield n, k, version, repeat + 1


def sample(document, n, k, version, repeat, seconds):
    env = document["environment"]
    require(document["profile"] == "fairness" and document["accounting_version"] == 2,
            "unexpected benchmark profile or accounting")
    require(env["measure_ms"] == seconds * 1000 and env["warmup_ms"] == 1000,
            "wrong measurement window")
    row, = document["results"]
    expected = dict(runtime_version=version, n=n, publish_window=k, credit=1, payload_bytes=256,
                    durable_target=True, publish_timeout_ms=180000, status="passed", duplicates=0)
    for key, value in expected.items():
        require(row[key] == value, f"expected {key}={value}, got {row[key]}")

    senders = row["publishers"]
    receivers = sorted(row["receivers"], key=lambda r: r["index"])
    require(sorted(s["index"] for s in senders) == list(range(n)), "wrong publishers")
    require([r["slow_ms"] for r in receivers] == [200, 0, 0, 0], "wrong receiver delays")
    require(all(r["in_window"] > 0 for r in receivers), "idle receiver")
    total = row["published"]
    require(total == row["delivered"] == sum(s["total"] for s in senders)
            == sum(r["total"] for r in receivers) > 0, "incomplete deliveries")

    queue = row["drained_queue"]
    require(queue["storage"] == "ready" and queue["publishers"] == n, "lost publisher leases")
    for field in ("ready", "messages", "inflight", "pending_publications"):
        require(queue[field] == 0, f"undrained {field}")
    broker = row["broker"]
    for field in ("publication_settle_us", "publication_retire_us"):
        require(broker[field]["count"] == total, f"incomplete {field}")

    starts = sum(s["offered"] for s in senders)
    counts = [s["in_window"] for s in senders]
    completed = sum(counts)
    require(starts > 0 and completed > 0, "no measured starts or completions")
    idle = counts.count(0)
    require(idle == row["idle_publishers"], "incorrect idle count")
    require(version != VERSIONS[-1] or idle == 0, f"{idle} idle publishers in v{version}")
    jain = completed ** 2 / (n * sum(x ** 2 for x in counts))
    require(abs(jain - row["publisher_jain"]) <= 0.00000051, "incorrect publisher Jain index")
    require(abs(completed / seconds - row["throughput"]) <= 0.050001, "incorrect throughput")

    result = {key: row[key] for key in (
        "runtime_version", "n", "publish_window", "published", "throughput", "consume_rate",
        "publisher_min_rate", "publisher_jain", "idle_publishers", "fast_jain",
        "publisher_max_gap_us", "drain_us", "mean_inflight"
    )}
    result.update(repeat=repeat, seconds=seconds, starts=starts, completions=completed)
    result.update(row["drain"])
    fields = LATENCIES
    if version != VERSIONS[0]:
        fields += TRANSFER
        result["median_grant"] = broker["publisher_grant_size"]["p50"]
    for field in fields:
        require(row[field]["count"] == starts, f"incomplete {field}")
        result[field] = row[field]["p99"]
    for field in ("publisher_grant_us", "publication_retire_us", "queue_us", "wal_wait_us",
                  "wal_sync_us", "mixed_group_commit_us"):
        if field in broker:
            result[field] = broker[field]["p99"]
    for field in ("group_size", "mixed_group_size", "publication_group_size"):
        if field in broker:
            result[field] = broker[field]["p50"]
    for op in ("pump", "pump_status", "queue_status"):
        field = op + "_us"
        if field in broker:
            result[field] = broker[field]["p99"]
            result[op + "_count"] = broker[field]["count"]
    if "queue_status_waiters" in broker:
        result["median_waiters"] = broker["queue_status_waiters"]["p50"]
    result["max_pending"] = broker["pending_publications"]["max"]
    result["max_ready"] = broker["ready_count"]["max"]
    result["syncs"] = broker["sync_requests"]["count"]
    return result


def aggregate(rows):
    require(sorted(r["repeat"] for r in rows) == [1, 2, 3], "incomplete repeats")
    identity = ("runtime_version", "n", "publish_window", "seconds")
    require(all(len({r[key] for r in rows}) == 1 for key in identity), "mixed benchmark cells")
    result = {key: rows[0][key] for key in identity}
    for key in rows[0]:
        if key not in identity and key != "repeat" and all(key in r for r in rows):
            result[key] = median(r[key] for r in rows)
    result["max_idle_publishers"] = max(r["idle_publishers"] for r in rows)
    result["min_publisher_jain"] = min(r["publisher_jain"] for r in rows)
    return result


def comparison(medians):
    old, previous, current = medians
    result = {key: current[key] for key in ("n", "publish_window", "seconds")}
    for base in (old, previous):
        # Equal durations allow exact comparison before rounding rates to 0.1/s.
        ratios = {"throughput": round(current["completions"] / base["completions"], 6)}
        for field in LATENCIES + ("drain_us",) + TRANSFER:
            if field in base:
                ratios[field] = round(current[field] / base[field], 6) if base[field] else None
        result["vs_" + base["runtime_version"]] = ratios
    if current["n"] == 64:
        # Observations only. The structural checks in sample() are release gates.
        result["targets"] = {
            "jain_ge_0_99": current["min_publisher_jain"] >= 0.99,
            "throughput_ge_95pct_v09": 100 * current["completions"] >= 95 * old["completions"],
            "p99s_below_v010": all(current[f] < previous[f] for f in LATENCIES),
        }
    return result


def emit(kind, record):
    print("CREDIT_" + kind, json.dumps(record, separators=(",", ":"), allow_nan=False), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("data", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("v09", type=Path)
    parser.add_argument("v010", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("seconds", type=int, nargs="?", default=120)
    parser.add_argument("publishers", type=int, nargs="?", choices=PUBLISHERS)
    args = parser.parse_args()
    require(args.out.is_absolute(), "provide a fresh absolute results directory")
    require(1 <= args.seconds <= 86400, "duration must be in 1..86400 seconds")
    trees = dict(zip(VERSIONS, (args.v09, args.v010, ROOT)))
    for version, tree in trees.items():
        require((tree / "VERSION").read_text().strip() == version, f"expected v{version} at {tree}")
    args.out.mkdir()
    counts = [args.publishers] if args.publishers else PUBLISHERS
    samples, medians, comparisons = [], [], []
    for n, k, version, repeat in schedule(counts):
        directory = args.out / f"v{version}-p{n}-w{k}-r{repeat}"
        print("Measuring", directory.name, flush=True)
        subprocess.run([
            "mix", "run", "--no-compile", "--no-start", ROOT / "scripts/bench/run.exs",
            "--profile", "fairness", "--durable-target", "--publishers", str(n),
            "--publish-window", str(k), "--publish-timeout", "180", "--duration", str(args.seconds),
            "--consumers", "4", "--credit", "1", "--slow-ms", "200",
            "--data-dir", args.data.resolve(), "--out", directory,
        ], cwd=trees[version], check=True)
        document = json.loads((directory / "results.json").read_text())
        samples.append(sample(document, n, k, version, repeat, args.seconds))
        emit("RESULT", samples[-1])

    for n, k in product(counts, WINDOWS):
        cell = [s for s in samples if s["n"] == n and s["publish_window"] == k]
        groups = [aggregate([s for s in cell if s["runtime_version"] == v]) for v in VERSIONS]
        for group in groups:
            emit("MEDIAN", group)
        medians.extend(groups)
        comparisons.append(comparison(groups))
        emit("COMPARISON", comparisons[-1])

    summary = dict(samples=samples, medians=medians, comparisons=comparisons)
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
