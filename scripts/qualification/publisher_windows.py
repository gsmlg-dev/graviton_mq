"""Compare separately compiled releases or one ablated control on the same volume."""

import argparse
import csv
import json
import os
import subprocess
from io import StringIO
from pathlib import Path
from statistics import median

import ablation

ROOT = Path(__file__).resolve().parents[2]
VERSIONS = ("0.16.0", "0.17.0")
REPEATS = 5
CONTROLS = ("release", *ablation.EDITS)
CONTROL_CELLS = ((1, 4, 0), (1, 16, 0), (64, 4, 0), (64, 16, 5))
ADAPTIVE_CELLS = ((1, 4, 0), (1, 16, 0), (64, 1, 0), (64, 4, 0), (64, 16, 0), (64, 16, 5))
PUBLISHERS = (64, 1)
WINDOWS = (16, 1, 4)
CELL = ("n", "publish_window", "sync_delay_ms", "seconds")
LATENCIES = ("accept_latency_us", "e2e_latency_us")
TRANSFER = ("pre_transfer_us", "post_transfer_us")
ADMISSION = ("admission_wait_us", "admitted_to_transfer_us")
COUNTERS = ("submission_attempts", "backpressure_count", "deferred_submissions",
            "admission_timeouts", "max_client_inflight")
CLIENT_STAGES = ("total_us", "admission_us", "queue_us", "credit_us", "fifo_us",
                 "session_us", "writer_us", "settlement_us")
CLIENT_TIMES = tuple("client_" + stage for stage in CLIENT_STAGES)
DRAIN = ("last_accept_us", "last_arrival_us", "arrival_after_accept_us", "settle_and_poll_us",
         "slow_inflight_at_cutoff", "slow_arrivals_after_cutoff")
SYNC = ("wal_sync_us", "wal_file_sync_us", "checkpoint_sync_us", "directory_sync_us")
REQUIRED_STAGES = ("publisher_flow", "group_wait", "group_sync", "capacity_rpc")
STAGES = REQUIRED_STAGES + ("publisher_schedule", "pump_ack", "enqueue")
STAGE_TIMES = tuple(stage + "_us" for stage in STAGES)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def variants(control):
    # Ratios are always treatment / baseline. Only this treatment opts in.
    if control == "adaptive":
        return VERSIONS[-1], control
    return VERSIONS if control == "release" else (control, VERSIONS[-1])


def runtime(variant):
    return VERSIONS[-1] if variant in ablation.EDITS else variant


def matrix(counts, sync_delay_ms, window=None, control="release"):
    if control != "release":
        require(control in ablation.EDITS, "unknown control")
        require(sync_delay_ms in (0, 5), "fixed ablation delays")
        workloads = ADAPTIVE_CELLS if control == "adaptive" else CONTROL_CELLS
        selected = [(n, k, d) for n, k, d in workloads
                    if n in counts and (window is None or k == window) and d <= sync_delay_ms]
        require(selected, "unsupported ablation workload")
        return selected
    require(0 <= sync_delay_ms <= 1000, "sync delay must be in 0..1000 ms")
    delays = (0, sync_delay_ms) if sync_delay_ms else (0,)
    windows = (window,) if window else WINDOWS
    return [(n, k, delay) for delay in delays for n in counts for k in windows
            if window or (n, k) != (1, 1)]


def schedule(cells, control="release", repeats=REPEATS):
    # Alternate the leading version across adjacent pairs and across rounds.
    pair = variants(control)
    for repeat in range(repeats):
        for index, (n, k, delay) in enumerate(cells):
            versions = pair if (index + repeat) % 2 == 0 else pair[::-1]
            for version in versions:
                yield n, k, delay, version, repeat + 1


STATUS = ("status_ready", "status_unresponsive", "status_unavailable", "status_timeout",
          "status_error", "status_storage_error")
PHASES = ("status_manager_max_us", "status_submission_max_us", "status_collection_max_us",
          "status_queue_wait_max_us", "status_barrier_max_us")


def poll_interval(variant):
    return 0 if variant == "no_poll" else 1000


def status_metrics(timeline):
    fields = STATUS + PHASES + ("status_count", "status_max_us", "status_over_750ms",
                                "status_periodic_count", "status_query_count")
    require(all(key in timeline for key in fields), "missing status metrics")
    counts = {key: timeline[key] for key in fields}
    require(all(type(v) is int and v >= 0 for v in counts.values()), "invalid timeline")
    require(counts["status_count"] == sum(counts[key] for key in STATUS)
            and counts["status_ready"] > 0, "incomplete status timeline")
    require(counts["status_over_750ms"] <= counts["status_count"], "invalid status overruns")
    # Either build may fail before Manager discovery and report no query for that call.
    optional = counts["status_timeout"] + counts["status_error"]
    require(counts["status_count"] - optional <= counts["status_query_count"]
            <= counts["status_count"], "incomplete status query phases")
    # A slow status can still be ready. Count it separately from failed probes.
    counts["status_misses"] = counts["status_count"] - counts["status_ready"]
    return counts


def timeline_metrics(timeline, variant, seconds):
    counts = status_metrics(timeline)
    counts["status_interval_ms"] = timeline["status_interval_ms"]
    for source, prefix in ((timeline, "broker_"), (timeline["driver"], "driver_")):
        for key in ("heartbeat_count", "heartbeat_max_lag_us"):
            counts[prefix + key] = source[key]
        require(source["heartbeat_count"] > 0, "missing heartbeat")
    require(all(type(v) is int and v >= 0 for v in counts.values()), "invalid timeline")
    require(counts["status_interval_ms"] == poll_interval(variant), "wrong status interval")
    periodic = counts["status_periodic_count"]
    require(periodic < counts["status_count"], "missing foreground status")
    if variant == "no_poll":
        require(periodic == 0, "unexpected periodic status")
    elif seconds >= 3:
        require(periodic > 0, "missing periodic status")
    return counts


def storage_metrics(broker, total, delay):
    syncs = broker["sync_requests"]["count"]
    require(syncs > 0 and all(broker[key]["count"] == syncs for key in SYNC),
            "incomplete WAL sync stages")
    result = {}
    for key in SYNC + ("wal_append_us", "wal_wait_us", "injected_sync_us"):
        if key == "injected_sync_us" and not delay:
            continue
        require(key in broker, f"missing {key}")
        histogram = broker[key]
        quantiles = ("p50", "p95", "p99", "p999", "max")
        values = [histogram[q] for q in quantiles]
        require(values == sorted(values) and values[0] >= 0, f"invalid {key} distribution")
        for q, value in zip(quantiles, values):
            # Preserve existing unqualified keys for p99.
            result[key if q == "p99" else key[:-3] + "_" + q + "_us"] = value
    result.update(syncs=syncs, syncs_per_publish=round(syncs / total, 6))

    injected = broker.get("injected_sync_us")
    if delay:
        # Allow one timer tick. Every injected sleep is timed inside wal_file_sync.
        require(injected and injected["count"] == syncs and
                max(1, (delay - 1) * 1000) <= injected["p50"] <= injected["p99"]
                <= result["wal_file_sync_us"],
                "missing or incomplete injected sync delays")
        result.update(injected_sync_count=injected["count"])
    else:
        require(injected is None, "unexpected sync delay on native storage")

    appends = broker["append_records"]
    records = appends["total"]
    require(appends["count"] == broker["wal_append_us"]["count"] > 0 and
            records >= appends["count"], "incomplete WAL appends")
    # Wait samples belong to grouped sync requests. An explicit sync may
    # have no queue duration and multiple appends may share one sync.
    require(0 < broker["wal_wait_us"]["count"] <= syncs, "invalid WAL wait count")
    result.update(appends=appends["count"], append_records=records,
                  wal_wait_count=broker["wal_wait_us"]["count"],
                  records_per_append=round(records / appends["count"], 6))
    writes = broker["append_write_calls"]
    require(writes["count"] == appends["count"] and
            appends["count"] <= writes["total"] <= records,
            "invalid WAL write counts")
    if delay:
        require(writes["total"] == records, "expected per-record writes")
    elif records > appends["count"]:
        require(writes["total"] < records, "no coalesced writes for small WAL batches")
    result.update(write_calls=writes["total"],
                  writes_per_record=round(writes["total"] / records, 6))
    return result


def registration_metrics(groups, publishers, commits):
    # One registration and one deadline per durable Target. Group sizes
    # are exact record counts, bounded by 16 pairs per commit.
    require(isinstance(groups, dict), "missing registration groups")
    count, largest = groups.get("count"), groups.get("max")
    require(type(count) is int and type(largest) is int and count == commits
            and 1 <= count <= publishers and groups.get("total") == 2 * publishers
            and 2 <= largest <= 32 and largest % 2 == 0
            and largest + 2 * (count - 1) <= groups["total"] <= largest * count,
            "incomplete registration groups")
    return dict(registration_groups=count, registration_records=groups["total"])


def validate_stage(name, histogram):
    require(isinstance(histogram, dict) and type(histogram.get("count")) is int
            and histogram["count"] > 0 and type(histogram.get("p99")) is int
            and histogram["p99"] >= 0, f"invalid {name} stage histogram")


def stage_metrics(broker):
    result = {}
    for stage in STAGES:
        field = stage + "_us"
        if field not in broker:
            require(stage not in REQUIRED_STAGES, f"missing {field}")
            continue
        histogram = broker[field]
        validate_stage(field, histogram)
        result[field] = histogram["p99"]
        result[stage + "_count"] = histogram["count"]
    return result


def admission_metrics(row, variant, starts, total):
    adaptive = variant == "adaptive"
    require(row.get("adaptive") is adaptive, "wrong admission policy")
    require(all(type(row.get(k)) is int and row[k] >= 0 for k in COUNTERS),
            "invalid admission counters")
    rejected, deferred = row["backpressure_count"], row["deferred_submissions"]
    require(row["submission_attempts"] == total + rejected
            and deferred <= min(total, rejected) and bool(deferred) == bool(rejected)
            and (adaptive or rejected == 0), "inconsistent admission retries")
    require(row["admission_timeouts"] == 0, "admission timeout")
    for key in COUNTERS:
        values = [sender.get(key) for sender in row["publishers"]]
        reduce = max if key == "max_client_inflight" else sum
        require(all(type(v) is int and v >= 0 for v in values) and reduce(values) == row[key],
                f"inconsistent publisher {key}")
    depth, occupied = row.get("mean_client_inflight"), row.get("mean_inflight")
    peak, k, n = row["max_client_inflight"], row["publish_window"], row["n"]
    require(type(depth) in (float, int) and type(occupied) in (float, int)
            and 1 <= peak <= k and 0 <= depth <= n * peak and depth <= occupied <= n * k,
            "invalid publisher depth")
    result = {key: row[key] for key in COUNTERS}
    result.update(mean_client_inflight=depth)
    # The driver times the original start through any retry and drain. Client
    # events instead cover all accepted submissions, including the warm-up.
    for field in LATENCIES + TRANSFER + ADMISSION:
        validate_stage(field, row.get(field))
        require(row[field]["count"] == starts, f"incomplete {field}")
        result[field] = row[field]["p99"]
    require(all(result[key] <= result["pre_transfer_us"] for key in ADMISSION)
            and all(result[key] <= result["accept_latency_us"] for key in TRANSFER),
            "inconsistent submission latency")
    if runtime(variant) == VERSIONS[-1]:
        client = row.get("client_publication")
        require(isinstance(client, dict), "missing client publication metrics")
        for key in CLIENT_STAGES:
            validate_stage("client_" + key, client.get(key))
            require(client[key]["count"] == total, f"incomplete client_{key}")
            result["client_" + key] = client[key]["p99"]
        require(all(result[key] <= result["client_total_us"] for key in CLIENT_TIMES)
                and all(result["client_" + key] <= result["client_queue_us"] for key in
                        ("credit_us", "fifo_us", "session_us", "writer_us")),
                "inconsistent client publication latency")
    return result


def drain_metrics(row, slow_total):
    drain = row.get("drain")
    require(isinstance(drain, dict) and all(type(drain.get(k)) is int and drain[k] >= 0 for k in DRAIN),
            "invalid drain measurements")
    pending = drain["slow_inflight_at_cutoff"]
    require(pending <= row["credit"] and pending + drain["slow_arrivals_after_cutoff"] <= slow_total,
            "invalid slow receiver counts")
    accept, arrival = drain["last_accept_us"], drain["last_arrival_us"]
    require(drain["arrival_after_accept_us"] == max(0, arrival - accept)
            and drain["settle_and_poll_us"] == max(0, row["drain_us"] - max(accept, arrival)),
            "inconsistent drain measurements")
    return {key: drain[key] for key in DRAIN}


def sample(document, n, k, delay, variant, repeat, seconds, control="release"):
    require(variant in variants(control), "wrong control")
    version = runtime(variant)
    env = document["environment"]
    require(document["profile"] == "fairness" and document["accounting_version"] == 2,
            "unexpected benchmark profile or accounting")
    require(env["measure_ms"] == seconds * 1000 and env["warmup_ms"] == 1000,
            "wrong measurement window")
    row, = document["results"]
    expected = dict(runtime_version=version, client_version=version, n=n, publish_window=k,
                    sync_delay_ms=delay, credit=1, payload_bytes=256,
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
        "runtime_version", "client_version", "adaptive", "n", "publish_window", "sync_delay_ms",
        "published", "delivered", "duplicates", "throughput",
        "consume_rate", "publisher_min_rate", "publisher_jain", "idle_publishers", "fast_jain",
        "publisher_max_gap_us", "drain_us", "mean_inflight"
    )}
    result.update(repeat=repeat, seconds=seconds, starts=starts, completions=completed,
                  control=control, variant=variant)
    require("timeline" in broker, "missing timeline")
    result.update(timeline_metrics(broker["timeline"], variant, seconds))
    result.update(drain_metrics(row, receivers[0]["total"]))
    result.update(admission_metrics(row, variant, starts, total))
    result.update(storage_metrics(broker, total, delay))
    result.update(stage_metrics(broker))
    result["median_grant"] = broker["publisher_grant_size"]["p50"]
    for field in ("publisher_grant_us", "publication_retire_us", "queue_us",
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
    for op in ("claim_in_group", "claim_deferred"):
        result[op + "_count"] = broker.get(op + "_us", {"count": 0})["count"]
    if variant == "no_followup":
        require(result["claim_in_group_count"] == result["claim_deferred_count"] == 0,
                "unexpected follow-up claim")
    result.update(registration_metrics(broker.get("registration_group_size"), n,
                                       broker.get("registration_group_commit_us", {}).get("count")))
    result["max_pending"] = broker["pending_publications"]["max"]
    result["max_ready"] = broker["ready_count"]["max"]
    return result


# Lower values are worse for rates and fairness. A worst observation
# belongs to its own repeat, not to a synthetic run combining all extremes.
LOW = ("throughput", "completions", "consume_rate", "publisher_min_rate", "publisher_jain",
       "fast_jain")
HIGH = LATENCIES + TRANSFER + ADMISSION + CLIENT_TIMES + STAGE_TIMES + (
    "backpressure_count", "deferred_submissions", "admission_timeouts",
    "publisher_max_gap_us", "drain_us", "syncs_per_publish", "writes_per_record",
    "status_misses", "status_over_750ms", "status_max_us", *PHASES,
    "broker_heartbeat_max_lag_us", "driver_heartbeat_max_lag_us", "wal_sync_us",
    "wal_sync_max_us", "wal_file_sync_us", "checkpoint_sync_us", "directory_sync_us",
)


def worst(rows):
    result = {}
    for key in LOW + HIGH:
        available = [r for r in rows if r.get(key) is not None]
        if available:
            row = (min if key in LOW else max)(available, key=lambda r: r[key])
            result[key] = dict(repeat=row["repeat"], value=row[key])
    return result


def aggregate(rows, repeats=REPEATS):
    require(sorted(r["repeat"] for r in rows) == list(range(1, repeats + 1)), "incomplete repeats")
    identity = ("runtime_version", "client_version", "adaptive", "control", "variant") + CELL
    require(all(len({r[key] for r in rows}) == 1 for key in identity), "mixed benchmark cells")
    result = {key: rows[0][key] for key in identity}
    for key in rows[0]:
        if key not in identity and key != "repeat" and all(key in r for r in rows):
            result[key] = median(r[key] for r in rows)
    result["max_idle_publishers"] = max(r["idle_publishers"] for r in rows)
    result["min_publisher_jain"] = min(r["publisher_jain"] for r in rows)
    result["worst"] = worst(rows)
    return result


def ratios(previous, current):
    # Compare counts over equal durations to avoid rounded rates.
    result = {"throughput": round(current["completions"] / previous["completions"], 6)}
    shared_stages = tuple(key for key in STAGE_TIMES + CLIENT_TIMES
                          if key in previous and key in current)
    for key in LATENCIES + TRANSFER + ADMISSION + shared_stages + (
            "mean_inflight", "mean_client_inflight", "max_client_inflight",
            "drain_us", "syncs_per_publish", "records_per_append", "writes_per_record", "wal_sync_us"):
        result[key] = round(current[key] / previous[key], 6) if previous[key] else None
    return result


def comparison(medians, pairs):
    previous, current = medians
    control = current["control"]
    require(tuple(r["variant"] for r in medians) == variants(control)
            and all(r["runtime_version"] == runtime(r["variant"]) for r in medians)
            and all(current[key] == previous[key] for key in CELL + ("control",)),
            "mismatched comparisons")
    result = {key: current[key] for key in CELL + ("control",)}
    result["vs_" + previous["variant"]] = ratios(previous, current)
    result["paired"] = [dict(repeat=a["repeat"], **ratios(a, b)) for a, b in pairs]
    result["worst_pair"] = worst(result["paired"])
    # Performance targets are observations. Missing or invalid runs fail the job.
    result["targets"] = {
        "jain_ge_0_99": current["min_publisher_jain"] >= 0.99,
        "throughput_ge_95pct_control": 100 * current["completions"] >= 95 * previous["completions"],
        "p99s_below_control": all(current[f] < previous[f] for f in LATENCIES),
        "pre_transfer_below_control": current["pre_transfer_us"] < previous["pre_transfer_us"],
    }
    return result


def emit(kind, record):
    print("CREDIT_" + kind, json.dumps(record, separators=(",", ":"), allow_nan=False), flush=True)


# Keep this compact tail readable when the CI log viewer truncates earlier
# measurements. Filtering "CREDIT_CSV " and removing the prefix yields CSV.
def emit_csv(summary):
    columns = (
        "control", "variant", "n", "publish_window", "sync_delay_ms", "repeat", "status",
        "runtime_version", "client_version", "adaptive", "seconds", "published", "delivered",
        "duplicates", "starts", "completions",
        "throughput", "consume_rate", *LATENCIES, *TRANSFER, *ADMISSION,
        *COUNTERS, "mean_inflight", "mean_client_inflight", *CLIENT_TIMES, *DRAIN,
        "publisher_jain", "publisher_max_gap_us", "drain_us", "syncs_per_publish",
        "writes_per_record", "wal_sync_p50_us", "wal_sync_us", "injected_sync_us",
        "status_count", "status_max_us", "status_over_750ms", "status_interval_ms",
        "status_periodic_count", "status_query_count", *PHASES,
        "status_misses", "broker_heartbeat_max_lag_us", "driver_heartbeat_max_lag_us",
        "claim_in_group_count", "claim_deferred_count", "registration_groups", "registration_records",
        *STAGE_TIMES, *(stage + "_count" for stage in STAGES),
    )
    output = StringIO()
    writer = csv.DictWriter(output, fieldnames=columns, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    for row in summary["samples"]:
        writer.writerow(dict(row, status="passed"))
    for row in summary["failures"]:
        # Failure diagnostics contain whole histograms, not validated p99s.
        writer.writerow({**{k: row[k] for k in columns[:6]}, "status": "failed"})
    for row in summary["medians"]:
        writer.writerow(dict(row, repeat="median", status="passed"))
    for line in output.getvalue().splitlines():
        print("CREDIT_CSV", line)


def drain_groups(group):
    # A remaining 200 ms consumer sleep can dominate drain. Retain both
    # strata and their repeat IDs without dropping either from comparisons.
    identity = {key: group[0][key] for key in CELL + ("control", "variant")}
    for pending in (0, 1):
        matching = [s for s in group if s["slow_inflight_at_cutoff"] == pending]
        if matching:
            medians = {key: median(s[key] for s in matching)
                       for key in ("drain_us", *DRAIN) if key != "slow_inflight_at_cutoff"}
            yield dict(identity, slow_inflight_at_cutoff=pending,
                       repeats=[s["repeat"] for s in matching], medians=medians)


def report(samples, failures, cells, control, repeats):
    medians, comparisons, incomplete, drains = [], [], [], []
    for n, k, delay in cells:
        cell = [s for s in samples if (s["n"], s["publish_window"], s["sync_delay_ms"]) ==
                (n, k, delay)]
        groups = [sorted((s for s in cell if s["variant"] == variant), key=lambda s: s["repeat"])
                  for variant in variants(control)]
        if any(len(group) != repeats for group in groups):
            missing = dict(control=control, n=n, publish_window=k, sync_delay_ms=delay,
                           valid=len(cell), expected=2 * repeats, worst_valid={
                               v: worst(group) for v, group in zip(variants(control), groups)})
            incomplete.append(missing)
            emit("INCOMPLETE", missing)
            continue
        summaries = [aggregate(group, repeats) for group in groups]
        for group in summaries:
            emit("MEDIAN", group)
        medians.extend(summaries)
        for group in groups:
            for record in drain_groups(group):
                drains.append(record)
                emit("DRAIN", record)
        comparisons.append(comparison(summaries, zip(*groups)))
        emit("COMPARISON", comparisons[-1])

    return dict(control=control, repeats=repeats, samples=samples, failures=failures,
                medians=medians, comparisons=comparisons, incomplete=incomplete, drains=drains)


def failure_details(document):
    # Keep events and full broker snapshots in results.json. Include the status
    # and heartbeat counters in CI even when a partial timeline cannot validate.
    def mapping(value):
        return value if isinstance(value, dict) else {}

    results = document.get("results") if isinstance(document, dict) else None
    if not isinstance(results, list) or not results or not isinstance(results[0], dict):
        return {}
    row = results[0]
    details = mapping(row.get("failure"))
    metrics = mapping(details.get("metrics")) or mapping(row.get("broker"))
    timeline = mapping(metrics.get("timeline"))
    driver = mapping(timeline.get("driver")) or mapping(details.get("driver"))
    summary = {key: details[key] for key in ("category", "elapsed_us", "at_unix_us") if key in details}
    for key in COUNTERS + ("adaptive", "mean_client_inflight", "mean_inflight", "drain"):
        if key in row:
            summary[key] = row[key]
    summary.update({k: v for k, v in timeline.items() if k.startswith("status_")})
    summary.update({"broker_" + k: v for k, v in timeline.items() if k.startswith("heartbeat_")})
    summary.update({"driver_" + k: v for k, v in driver.items() if k.startswith("heartbeat_")})
    for key in SYNC + STAGE_TIMES + ("injected_sync_us", "queue_deadline_us", "publication_recalled_us",
                                     "publication_abandoned_us"):
        if key in metrics:
            summary[key] = metrics[key]
    if row.get("reason"):
        summary["reason"] = str(row["reason"])[:500]
    return summary


def emit_status_events(document, result):
    # Keep individual phase timings for non-ready and slow observations.
    # The bounded event list may cover fewer queries than the full counters.
    timeline = document["results"][0]["broker"]["timeline"]
    for event in timeline["events"]:
        if event["kind"] == "amqp_status" and (
                event["status"] != "ready" or event["duration_us"] > 750_000):
            identity = {key: result[key] for key in CELL + ("control", "variant", "repeat")}
            emit("STATUS_EVENT", dict(identity, event=event))


def measure(args, trees, cells):
    samples, failures = [], []
    for n, k, delay, variant, repeat in schedule(cells, args.control, args.repeats):
        prefix = variant if variant in ablation.EDITS else "v" + variant
        directory = args.out / f"{prefix}-p{n}-w{k}-d{delay}-r{repeat}"
        print("Measuring", directory.name, flush=True)
        document = None
        code = None
        try:
            command = [
                "mix", "run", "--no-compile", "--no-start", ROOT / "scripts/bench/run.exs",
                "--profile", "fairness", "--durable-target", "--publishers", str(n),
                "--publish-window", str(k), "--publish-timeout", "180", "--duration", str(args.seconds),
                "--consumers", "4", "--credit", "1", "--slow-ms", "200",
                "--sync-delay-ms", str(delay),
                *(["--adaptive"] if variant == "adaptive" else []),
                "--data-dir", args.data.resolve(), "--out", directory,
            ]
            directory.mkdir()
            env = dict(os.environ, GRAVITON_BENCH_STATUS_MS=str(poll_interval(variant)))
            with (directory / "benchmark.log").open("w") as log:
                code = subprocess.run(command, cwd=trees[variant], env=env, stdout=log,
                                      stderr=subprocess.STDOUT).returncode
            document = json.loads((directory / "results.json").read_text())
            require(code == 0, f"benchmark exited with {code}")
            result = sample(document, n, k, delay, variant, repeat, args.seconds, args.control)
            emit_status_events(document, result)
            emit("RESULT", result)
            samples.append(result)
        except (OSError, ValueError, TypeError, KeyError, AttributeError, ArithmeticError) as error:
            failure = dict(control=args.control, variant=variant, n=n, publish_window=k,
                           sync_delay_ms=delay, seconds=args.seconds, repeat=repeat,
                           exit_code=code, error=str(error)[:500], directory=directory.name)
            failure.update(failure_details(document))
            emit("FAILURE", failure)
            failures.append(failure)
    return report(samples, failures, cells, args.control, args.repeats)


def check_builds(trees):
    # MIX_BUILD_PATH and symlinks can point distinct source trees at the same
    # compiled module. Resolve it with exactly the Mix options used for a run.
    modules = ("GravitonMQ.Runtime.AMQP10.Queue", "GravitonMQ.Client.AMQP10")
    command = ["mix", "run", "--no-compile", "--no-start", "-e",
               f'for mod <- [{", ".join(modules)}], '
               'do: IO.puts("BENCH_BEAM=" <> List.to_string(:code.which(mod)))']
    beams = []
    for tree in trees.values():
        lines = subprocess.check_output(command, cwd=tree, text=True).splitlines()
        paths = [Path(line.removeprefix("BENCH_BEAM=")) for line in lines
                 if line.startswith("BENCH_BEAM=")]
        require(len(paths) == len(modules), "missing benchmark modules")
        beams.append(paths)
    require(all(not a.samefile(b) for a, b in zip(*beams)), "use separately compiled benchmark builds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("seconds", type=int, nargs="?", default=120)
    parser.add_argument("publishers", type=int, nargs="?", choices=[1, 8, 64])
    parser.add_argument("--window", type=int, choices=WINDOWS)
    parser.add_argument("--sync-delay-ms", type=int, default=5)
    parser.add_argument("--control", choices=CONTROLS, default="release")
    parser.add_argument("--repeats", type=int, default=REPEATS)
    args = parser.parse_args()
    require(args.out.is_absolute(), "provide a fresh absolute results directory")
    require(1 <= args.seconds <= 86400, "duration must be in 1..86400 seconds")
    require(args.repeats > 0, "repeats must be positive")
    trees = dict(zip(variants(args.control), (args.baseline, ROOT)))
    for variant, tree in trees.items():
        version = runtime(variant)
        require((tree / "VERSION").read_text().strip() == version, f"expected v{version} at {tree}")
    if args.control != "release":
        ablation.check(args.control, args.baseline)
    counts = [args.publishers] if args.publishers else PUBLISHERS
    cells = matrix(counts, args.sync_delay_ms, args.window, args.control)
    check_builds(trees)
    args.out.mkdir()
    summary = measure(args, trees, cells)
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n")
    emit_csv(summary)
    if summary["failures"] or summary["incomplete"]:
        raise SystemExit("publisher comparison failed; see summary.json")


if __name__ == "__main__":
    main()
