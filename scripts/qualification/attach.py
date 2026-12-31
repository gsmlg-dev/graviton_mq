"""Pair fresh durable Target registration with a separate post-attach delivery check."""

import argparse
import json
import subprocess
import tempfile
from pathlib import Path

from publisher_windows import (
    ROOT, VERSIONS, check_builds, registration_metrics, require, schedule, status_metrics,
    validate_stage,
)

N = 64


def validate(row, version, delay):
    require(row["runtime"] == row["client"] == version, "wrong runtime or client version")
    require(row["publishers"] == N and row["sync_delay_ms"] == delay, "wrong workload")
    cold, steady = row["cold"], row["steady"]
    require(cold["attached"] == N and cold["failed"] == 0
            and cold["gate_to_attach_us"]["count"] == N, "incomplete Attach")
    require(cold["records"] == 2 * N, "incomplete registration WAL")
    registration_metrics(cold.get("registration_group_size"), N, cold["syncs"])
    require(all(steady[key] == N for key in ("accepted", "delivered", "settled", "retired")),
            "incomplete post-attach traffic")
    for phase in (cold, steady):
        counts = status_metrics(phase)
        require(0 < counts["status_periodic_count"] < counts["status_count"],
                "missing background or foreground reads")
        require(phase["misses"] == counts["status_misses"], "inconsistent miss count")
        if version == VERSIONS[-1]:
            require(phase["misses"] == 0, "candidate status missed")
        # Registration and first delivery exercise different operations.
        # Keep each phase's own observations in ATTACH_RUN and summary.json.
        stages = phase.get("stage_us", {})
        require(isinstance(stages, dict), "invalid stage_us")
        for name, histogram in stages.items():
            validate_stage(name, histogram)


def compare(trees, data, out):
    results = []
    for n, _, delay, version, repeat in schedule([(N, 1, 0), (N, 1, 5)]):
        log = out / f"v{version}-d{delay}-r{repeat}.log"
        command = [
            "mix", "run", "--no-compile", "--no-start", ROOT / "scripts/bench/attach.exs",
            "--data-dir", data, "--publishers", str(n), "--sync-delay-ms", str(delay),
        ]
        if version == VERSIONS[-1]:
            command.append("--require-ready")
        entry = dict(version=version, repeat=repeat, sync_delay_ms=delay, log=log.name)
        try:
            with log.open("x") as stream:
                entry["exit_code"] = subprocess.run(
                    command, cwd=trees[version], stdout=stream, stderr=subprocess.STDOUT
                ).returncode
            line, = [line for line in log.read_text().splitlines() if line.startswith("ATTACH_RESULT ")]
            entry["result"] = json.loads(line.removeprefix("ATTACH_RESULT "))
            require(entry["exit_code"] == 0, "probe failed, see log")
            validate(entry["result"], version, delay)
        except (OSError, KeyError, TypeError, ValueError) as error:
            entry["error"] = str(error)[:500]
        results.append(entry)
        print("ATTACH_RUN", json.dumps(entry, separators=(",", ":")), flush=True)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    require(args.out.is_absolute(), "provide a fresh absolute results directory")
    trees = dict(zip(VERSIONS, (args.baseline, ROOT)))
    for version, tree in trees.items():
        require((tree / "VERSION").read_text().strip() == version, f"expected v{version} at {tree}")
    check_builds(trees)
    args.out.mkdir()
    with tempfile.TemporaryDirectory(prefix="graviton-attach-") as data:
        rows = compare(trees, data, args.out)
    (args.out / "summary.json").write_text(json.dumps(rows, indent=2) + "\n")
    if any("error" in row for row in rows):
        raise SystemExit("durable Target comparison failed, see summary.json")


if __name__ == "__main__":
    main()
