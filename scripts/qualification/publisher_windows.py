"""Compare two compiled releases on one volume, with and without WAL sync delay."""

import argparse
import json
import subprocess
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[2]
VERSIONS = ("0.11.0", "0.12.0")
PUBLISHERS = (64, 1)
WINDOWS = (16, 1, 4)
CELL = ("n", "publish_window", "sync_delay_ms", "seconds")
LATENCIES = ("accept_latency_us", "e2e_latency_us")
TRANSFER = ("pre_transfer_us", "post_transfer_us")
SYNC = ("wal_sync_us", "wal_file_sync_us", "checkpoint_sync_us", "directory_sync_us")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def matrix(counts, sync_delay_ms, window=None):
    require(0 <= sync_delay_ms <= 1000, "sync delay must be in 0..1000 ms")
    delays = (0, sync_delay_ms) if sync_delay_ms else (0,)
    windows = (window,) if window else WINDOWS
    return [(n, k, delay) for delay in delays for n in counts for k in windows
            if window or (n, k) != (1, 1)]


def schedule(cells):
    # Alternate the leading version across adjacent pairs and across rounds.
    for repeat in range(3):
        for index, (n, k, delay) in enumerate(cells):
            versions = VERSIONS if (index + repeat) % 2 == 0 else VERSIONS[::-1]
            for version in versions:
                yield n, k, delay, version, repeat + 1


def storage_metrics(broker, total, version, delay):
    syncs = broker["sync_requests"]["count"]
    require(syncs > 0 and all(broker[key]["count"] == syncs for key in SYNC),
            "incomplete WAL sync stages")
    result = {key: broker[key]["p99"] for key in SYNC}
    result.update(syncs=syncs, syncs_per_publish=round(syncs / total, 6))

    injected = broker.get("injected_sync_us")
    if delay:
        # Allow one timer tick. Every injected sleep is timed inside wal_file_sync.
        require(injected and injected["count"] == syncs and
                max(1, (delay - 1) * 1000) <= injected["p50"] <= injected["p99"]
                <= result["wal_file_sync_us"],
                "missing or incomplete injected sync delays")
        result.update(injected_sync_count=injected["count"],
                      injected_sync_p50_us=injected["p50"], injected_sync_us=injected["p99"])
    else:
        require(injected is None, "unexpected sync delay on native storage")

    appends = broker["append_records"]
    records = appends["total"]
    require(appends["count"] == broker["wal_append_us"]["count"] > 0 and
            records >= appends["count"], "incomplete WAL appends")
    result.update(appends=appends["count"], append_records=records,
                  wal_append_us=broker["wal_append_us"]["p99"],
                  records_per_append=round(records / appends["count"], 6))
    # 0.11.0 does not report calls. Leave unobserved values absent.
    if version == VERSIONS[-1]:
        writes = broker["append_write_calls"]
        require(writes["count"] == appends["count"] and
                appends["count"] <= writes["total"] <= records,
                "invalid WAL write counts")
        require(not delay or writes["total"] == records,
                "expected per-record writes with fault injection")
        if not delay and records > appends["count"]:
            require(writes["total"] < records, "no coalesced writes for small WAL batches")
        result.update(write_calls=writes["total"],
                      writes_per_record=round(writes["total"] / records, 6))
    return result


def sample(document, n, k, delay, version, repeat, seconds):
    env = document["environment"]
    require(document["profile"] == "fairness" and document["accounting_version"] == 2,
            "unexpected benchmark profile or accounting")
    require(env["measure_ms"] == seconds * 1000 and env["warmup_ms"] == 1000,
            "wrong measurement window")
    row, = document["results"]
    expected = dict(runtime_version=version, n=n, publish_window=k, sync_delay_ms=delay,
                    credit=1, payload_bytes=256,
                    durable_target=True, publish_timeout_ms=180000, status="passed", duplicates=0)
    for key, value in expected.items():
        require(row[key] == value, f"expected {key}={value}, got {row[key]}")

    senders = row["publishers"]
    receivers = sorted(row["receivers"], key=lambda r: r["index"])
    require(sorted(s["index"] for s in senders) == list(range(n)), "wrong publishers")
    require([r["index"] for r in receivers] == list(range(4)), "wrong receivers")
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
    require(idle == 0, f"{idle} idle publishers in v{version}")
    jain = completed ** 2 / (n * sum(x ** 2 for x in counts))
    require(abs(jain - row["publisher_jain"]) <= 0.00000051, "incorrect publisher Jain index")
    require(abs(completed / seconds - row["throughput"]) <= 0.050001, "incorrect throughput")

    result = {key: row[key] for key in (
        "runtime_version", "n", "publish_window", "sync_delay_ms", "published", "throughput",
        "consume_rate", "publisher_min_rate", "publisher_jain", "idle_publishers", "fast_jain",
        "publisher_max_gap_us", "drain_us", "mean_inflight"
    )}
    result.update(repeat=repeat, seconds=seconds, starts=starts, completions=completed)
    result.update(row["drain"])
    result.update(storage_metrics(broker, total, version, delay))
    result["median_grant"] = broker["publisher_grant_size"]["p50"]
    for field in LATENCIES + TRANSFER:
        require(row[field]["count"] == starts, f"incomplete {field}")
        result[field] = row[field]["p99"]
    for field in ("publisher_grant_us", "publication_retire_us", "queue_us", "wal_wait_us",
                  "mixed_group_commit_us"):
        if field in broker:
            result[field] = broker[field]["p99"]
    for field in ("group_size", "mixed_group_size", "publication_group_size", "adaptive_group_size"):
        if field in broker:
            result[field] = broker[field]["p50"]
    for op in ("pump", "pump_status", "queue_status", "adaptive_group"):
        field = op + "_us"
        if field in broker:
            result[field] = broker[field]["p99"]
            result[op + "_count"] = broker[field]["count"]
    if "queue_status_waiters" in broker:
        result["median_waiters"] = broker["queue_status_waiters"]["p50"]
    result["max_pending"] = broker["pending_publications"]["max"]
    result["max_ready"] = broker["ready_count"]["max"]
    return result


def aggregate(rows):
    require(sorted(r["repeat"] for r in rows) == [1, 2, 3], "incomplete repeats")
    identity = ("runtime_version",) + CELL
    require(all(len({r[key] for r in rows}) == 1 for key in identity), "mixed benchmark cells")
    result = {key: rows[0][key] for key in identity}
    for key in rows[0]:
        if key not in identity and key != "repeat" and all(key in r for r in rows):
            result[key] = median(r[key] for r in rows)
    result["max_idle_publishers"] = max(r["idle_publishers"] for r in rows)
    result["min_publisher_jain"] = min(r["publisher_jain"] for r in rows)
    return result


def comparison(medians):
    previous, current = medians
    require(tuple(r["runtime_version"] for r in medians) == VERSIONS and
            all(current[key] == previous[key] for key in CELL), "mismatched comparisons")
    result = {key: current[key] for key in CELL}
    # Equal durations allow exact comparison before rounding rates to 0.1/s.
    ratios = {"throughput": round(current["completions"] / previous["completions"], 6)}
    for key in LATENCIES + TRANSFER + ("drain_us", "syncs_per_publish", "records_per_append"):
        ratios[key] = round(current[key] / previous[key], 6) if previous[key] else None
    result["vs_" + previous["runtime_version"]] = ratios
    # Observations only. The structural checks in sample() are release gates.
    result["targets"] = {
        "jain_ge_0_99": current["min_publisher_jain"] >= 0.99,
        "throughput_ge_95pct_v011": 100 * current["completions"] >= 95 * previous["completions"],
        "p99s_below_v011": all(current[f] < previous[f] for f in LATENCIES),
    }
    return result


def emit(kind, record):
    print("CREDIT_" + kind, json.dumps(record, separators=(",", ":"), allow_nan=False), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("data", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("v011", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("seconds", type=int, nargs="?", default=120)
    parser.add_argument("publishers", type=int, nargs="?", choices=[1, 8, 64])
    parser.add_argument("--window", type=int, choices=WINDOWS)
    parser.add_argument("--sync-delay-ms", type=int, default=5)
    args = parser.parse_args()
    require(args.out.is_absolute(), "provide a fresh absolute results directory")
    require(1 <= args.seconds <= 86400, "duration must be in 1..86400 seconds")
    trees = dict(zip(VERSIONS, (args.v011, ROOT)))
    for version, tree in trees.items():
        require((tree / "VERSION").read_text().strip() == version, f"expected v{version} at {tree}")
    counts = [args.publishers] if args.publishers else PUBLISHERS
    cells = matrix(counts, args.sync_delay_ms, args.window)
    args.out.mkdir()
    samples, medians, comparisons = [], [], []
    for n, k, delay, version, repeat in schedule(cells):
        directory = args.out / f"v{version}-p{n}-w{k}-d{delay}-r{repeat}"
        print("Measuring", directory.name, flush=True)
        subprocess.run([
            "mix", "run", "--no-compile", "--no-start", ROOT / "scripts/bench/run.exs",
            "--profile", "fairness", "--durable-target", "--publishers", str(n),
            "--publish-window", str(k), "--publish-timeout", "180", "--duration", str(args.seconds),
            "--consumers", "4", "--credit", "1", "--slow-ms", "200",
            "--sync-delay-ms", str(delay),
            "--data-dir", args.data.resolve(), "--out", directory,
        ], cwd=trees[version], check=True)
        document = json.loads((directory / "results.json").read_text())
        samples.append(sample(document, n, k, delay, version, repeat, args.seconds))
        emit("RESULT", samples[-1])

    for n, k, delay in cells:
        cell = [s for s in samples if (s["n"], s["publish_window"], s["sync_delay_ms"]) ==
                (n, k, delay)]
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
