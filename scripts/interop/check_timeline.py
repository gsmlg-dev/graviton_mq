"""Verify the paired diagnostic evidence of a successful four-role soak."""
import argparse
import json
from pathlib import Path

PHASES = ("manager", "submission", "collection", "queue_wait", "barrier")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check(summary, peers, durable):
    require(summary["status"] == "PASS" and peers["command_exit_code"] == 0,
            "soak did not pass")
    t, clock = summary["timeline"], peers["peer_clock"]
    duration = summary["duration_ms"] * 1000
    require(duration > 0 and t["elapsed_us"] >= duration and
            t["heartbeat_count"] > 0, "missing VM heartbeat")
    require(clock["interval_us"] == 100_000 and clock["samples"] > 0 and
            clock["observed_us"] + clock["interval_us"] >= duration and
            clock["slowest"]["lag_us"] >= 0, "missing external heartbeat")
    require(len(clock["recent"]) == min(16, clock["delays"]) and
            0 <= clock["delays"] <= clock["samples"], "incomplete wakeup evidence")
    require(t["status_count"] == t["status_ready"] > 0 and
            0 <= t["status_over_750ms"] <= t["status_count"] and
            all(t[key] == 0 for key in ("status_unresponsive", "status_unavailable",
                                        "status_timeout", "status_storage_error", "status_error")),
            "missing or failed AMQP status")
    events = t["events"]
    times = [e["at_unix_us"] for e in events]
    require(times and times == sorted(times) and times[0] >= t["start_unix_us"],
            "missing or unordered VM timeline")
    require(any(e["kind"] == "amqp_status" and e["status"] == "ready" and
                e["duration_us"] == t["status_max_us"] for e in events),
            "missing AMQP status timing")
    require(t.get("status_query_count") == t["status_count"] and
            t.get("status_periodic_count") == 0, "incomplete status query coverage")
    for sample in (e for e in events if e["kind"] == "amqp_status"):
        require(sample["status"] == "ready" and sample.get("source") == "foreground" and
                all(type(sample.get(key)) is int and sample[key] == 1
                    for key in ("queries", "started", "completed")) and
                sample.get("unresponsive") == 0, "incomplete status reply")
        require(all(type(sample.get(key)) is int and sample[key] >= 0
                    for key in ("wal_syncs", "query_us", "unresponsive")),
                "missing status query or WAL timing")
        for phase in PHASES:
            value = sample.get(f"{phase}_us")
            maximum = t.get(f"status_{phase}_max_us")
            require(type(value) is int and type(maximum) is int and 0 <= value <= maximum,
                    f"incomplete status phase {phase}")
    require(any(e["kind"] == "heartbeat_lag" for e in events), "missing VM wakeup timing")
    if durable:
        for mode in ("opaque", "events"):
            require(any(e["kind"] == "wal_sync" and e["mode"] == mode and e["status"] == "ok"
                        and all(type(e.get(k)) is int and e[k] >= 0
                                for k in ("file_us", "checkpoint_us", "directory_us"))
                        for e in events), "missing WAL sync stages")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("summary", type=Path)
    parser.add_argument("peers", type=Path)
    parser.add_argument("--memory", action="store_true")
    args = parser.parse_args()
    summary = json.loads(args.summary.read_text())
    peers = json.loads(args.peers.read_text())
    check(summary, peers, not args.memory)
    print("PASS AMQP status and paired VM/wrapper wakeup observations")


if __name__ == "__main__":
    main()
