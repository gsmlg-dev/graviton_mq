import csv
import json
import tempfile
import unittest
from collections import defaultdict
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import ablation
from publisher_windows import (
    LATENCIES, PUBLISHERS, SYNC, TRANSFER, VERSIONS, aggregate, comparison, emit_csv, matrix, measure,
    report, sample, schedule, variants,
)


def timeline():
    return dict(status_count=20, status_ready=19, status_unresponsive=1, status_max_us=799000,
                status_timeout=0, status_storage_error=0, status_error=0, status_unavailable=0,
                status_over_750ms=2, status_interval_ms=1000,
                heartbeat_count=100, heartbeat_max_lag_us=3000,
                driver=dict(heartbeat_count=101, heartbeat_max_lag_us=4567), events=[])


def histogram(count, p50, p99):
    return dict(count=count, p50=p50, p95=p99, p99=p99, p999=p99, max=p99)


def document(version, delay=0):
    # Starts cover both in-window outcomes and operations that finish during drain.
    row = dict(runtime_version=version, n=8, publish_window=16, sync_delay_ms=delay, durable_target=True,
               publish_timeout_ms=180000, credit=1, payload_bytes=256, status="passed",
               duplicates=0, published=96, delivered=96, throughput=2, consume_rate=2,
               publisher_min_rate=0.3, publisher_jain=1, idle_publishers=0, fast_jain=1,
               publisher_max_gap_us=10, mean_inflight=8, drain_us=120, drain={})
    row["publishers"] = [dict(index=i, total=12, offered=11, in_window=10) for i in range(8)]
    row["receivers"] = [dict(index=i, total=24, slow_ms=200 if i == 0 else 0, in_window=20)
                        for i in range(4)]
    row["drained_queue"] = dict(storage="ready", publishers=8, ready=0, messages=0,
                                inflight=0, pending_publications=0)
    row["broker"] = dict(publication_settle_us=dict(count=96, p99=12),
                         publication_retire_us=dict(count=96, p99=24),
                         pending_publications=dict(max=8), ready_count=dict(max=10),
                         sync_requests=dict(count=42), append_records=dict(count=41, total=400),
                         wal_append_us=histogram(41, 6, 10), wal_wait_us=histogram(41, 1, 3),
                         publisher_grant_size=dict(p50=1),
                         append_write_calls=dict(count=41, total=400 if delay else 41))
    for field in LATENCIES + TRANSFER:
        row[field] = dict(count=88, p99=100)
    for field in SYNC:
        row["broker"][field] = histogram(42, 6000, 8000)
    if delay:
        row["broker"]["injected_sync_us"] = histogram(42, 5100, 5900)
    if version == VERSIONS[-1]:
        row["broker"]["timeline"] = timeline()
    return dict(profile="fairness", accounting_version=2, results=[row],
                environment=dict(measure_ms=40000, warmup_ms=1000))


class MatrixTest(unittest.TestCase):
    def test_alternating_order_with_five_repeats_per_cell_and_delay(self):
        runs = list(schedule(matrix(PUBLISHERS, 5)))
        self.assertEqual(len(runs), 100)
        cells = defaultdict(list)
        for n, k, delay, v, repeat in runs:
            cells[n, k, delay, repeat].append(v)
        for n, k in [(1, 4), (1, 16), (64, 1), (64, 4), (64, 16)]:
            for delay in (0, 5):
                pairs = [cells[n, k, delay, r] for r in range(1, 6)]
                self.assertCountEqual(pairs[0], VERSIONS)
                for a, b in zip(pairs, pairs[1:]):
                    self.assertEqual(a, b[::-1])
        self.assertEqual(matrix([64], 0, window=16), [(64, 16, 0)])
        self.assertEqual(matrix([1], 12, window=1), [(1, 1, 0), (1, 1, 12)])
        with self.assertRaisesRegex(ValueError, "sync delay"):
            matrix([64], -1)

    def test_idle_publisher_fails_either_version(self):
        for v in VERSIONS:
            doc = document(v)
            row = doc["results"][0]
            row["publishers"][0].update(in_window=0)
            row.update(idle_publishers=1, publisher_jain=0.875, throughput=1.8)
            with self.assertRaisesRegex(ValueError, "idle publishers"):
                sample(doc, 8, 16, 0, v, 1, 40)

    def test_wal_measurements_cover_both_versions(self):
        for version in VERSIONS:
            for delay in (0, 5):
                result = sample(document(version, delay), 8, 16, delay, version, 1, 40)
                self.assertEqual(result["syncs"], 42)
                self.assertEqual(result["syncs_per_publish"], 42 / 96)
                self.assertEqual(result["append_records"], 400)
                self.assertEqual(result["post_transfer_us"], 100)
                self.assertEqual(result.get("injected_sync_count"), 42 if delay else None)
                self.assertEqual(result["writes_per_record"], 1 if delay else 41 / 400)
                self.assertEqual(result["wal_sync_p50_us"], 6000)
                self.assertEqual(result["wal_sync_max_us"], 8000)
                self.assertEqual(result.get("injected_sync_p95_us"), 5900 if delay else None)

    def test_incomplete_or_ineffective_delay_injection_fails(self):
        for version in VERSIONS:
            for mutate in (
                lambda b: b.pop("injected_sync_us"),
                lambda b: b["injected_sync_us"].update(count=41),
                lambda b: b["injected_sync_us"].update(p50=100),
                lambda b: b["injected_sync_us"].update(p99=8100),
                lambda b: b["wal_file_sync_us"].update(count=41),
                lambda b: b["directory_sync_us"].update(count=41),
            ):
                doc = document(version, 5)
                mutate(doc["results"][0]["broker"])
                with self.assertRaises(ValueError):
                    sample(doc, 8, 16, 5, version, 1, 40)
        doc = document(VERSIONS[-1], 5)
        doc["results"][0]["broker"]["append_write_calls"].update(total=399)
        with self.assertRaisesRegex(ValueError, "per-record writes"):
            sample(doc, 8, 16, 5, VERSIONS[-1], 1, 40)

    def test_incomplete_or_mismatched_samples_fail(self):
        v = VERSIONS[-1]
        for mutate in (
            lambda r: r.update(duplicates=1),
            lambda r: r.update(runtime_version=VERSIONS[0]),
            lambda r: r.update(publish_window=1),
            lambda r: r.update(sync_delay_ms=5),
            lambda r: r["broker"].update(injected_sync_us=dict(count=42)),
            lambda r: r["broker"]["append_write_calls"].update(count=40),
            lambda r: r["broker"]["append_write_calls"].update(total=400),
            lambda r: r["broker"]["append_write_calls"].update(total=401),
            lambda r: r["broker"]["append_records"].update(count=0),
            lambda r: r["receivers"][2].update(in_window=0),
            lambda r: r["drained_queue"].update(pending_publications=1),
            lambda r: r["broker"]["publication_retire_us"].update(count=95),
            lambda r: r["post_transfer_us"].update(count=80),
            lambda r: r["e2e_latency_us"].update(count=80),
            lambda r: r.update(throughput=2.3),
        ):
            doc = document(v)
            mutate(doc["results"][0])
            with self.assertRaises(ValueError):
                sample(doc, 8, 16, 0, v, 1, 40)

    def test_control_cells_and_identity(self):
        for control, expected in [
            ("no_wait", [(64, 16, 5), (1, 16, 5)]),
            ("no_credit_limit", [(1, 16, 5)]),
            ("no_coalescing", [(64, 16, 0), (1, 16, 0)]),
        ]:
            cells = matrix(PUBLISHERS, 5, control=control)
            self.assertEqual(cells, expected)
            runs = list(schedule(cells, control))
            self.assertEqual(len(runs), 10 * len(expected))
            self.assertEqual([r[3] for r in runs[:2]], [control, VERSIONS[-1]])
            for index in range(0, len(runs), 2):
                _, _, _, variant, repeat = runs[index]
                self.assertNotEqual(variant, runs[index + 1][3])
                if repeat > 1:
                    self.assertNotEqual(variant, runs[index - 2 * len(cells)][3])
        with self.assertRaisesRegex(ValueError, "publisher count"):
            matrix([64], 5, control="no_credit_limit")
        with self.assertRaisesRegex(ValueError, "fixed ablation"):
            matrix([1], 10, control="no_wait")

    def test_ablation_changes_exactly_one_compiled_source_and_cannot_stack(self):
        for control, (path, before, after) in ablation.EDITS.items():
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp) / "candidate"
                tree = Path(tmp) / "control"
                for directory in (root, tree):
                    for name in ablation.EDITS.values():
                        target = directory / name[0]
                        target.parent.mkdir(exist_ok=True, parents=True)
                        target.write_bytes((ablation.ROOT / name[0]).read_bytes())
                ablation.check(control, tree, prepare=True, root=root)
                self.assertEqual((tree / path).read_bytes(),
                                 (root / path).read_bytes().replace(before, after))
                ablation.check(control, tree, root=root)
                with self.assertRaisesRegex(ValueError, "separate"):
                    ablation.check(control, root, prepare=True, root=root)
                for other in ablation.EDITS:
                    with self.assertRaisesRegex(ValueError, "unexpected control"):
                        ablation.check(other, tree, prepare=True, root=root)
                (tree / path).write_bytes((root / path).read_bytes() + before)
                (root / path).write_bytes((tree / path).read_bytes())
                with self.assertRaisesRegex(ValueError, "exactly one"):
                    ablation.check(control, tree, prepare=True, root=root)

    def test_no_coalescing_requires_one_write_per_record_only_in_control(self):
        version = VERSIONS[-1]
        doc = document(version)
        with self.assertRaisesRegex(ValueError, "per-record"):
            sample(doc, 8, 16, 0, "no_coalescing", 1, 40, "no_coalescing")
        doc["results"][0]["broker"]["append_write_calls"].update(total=400)
        result = sample(doc, 8, 16, 0, "no_coalescing", 1, 40, "no_coalescing")
        self.assertEqual(result["runtime_version"], version)
        self.assertEqual(result["variant"], "no_coalescing")
        with self.assertRaisesRegex(ValueError, "no coalesced"):
            sample(doc, 8, 16, 0, version, 1, 40, "no_coalescing")

    def test_timeline_independent_overruns_and_heartbeats(self):
        version = VERSIONS[-1]
        result = sample(document(version), 8, 16, 0, version, 1, 40)
        self.assertEqual(result["status_over_750ms"], 2)
        self.assertEqual(result["status_misses"], 1)
        self.assertEqual(result["driver_heartbeat_max_lag_us"], 4567)
        self.assertEqual(result["broker_heartbeat_max_lag_us"], 3000)
        for mutate in (
            lambda b: b.pop("timeline"),
            lambda b: b["timeline"].update(status_count=21),
            lambda b: b["timeline"].update(heartbeat_count=0),
            lambda b: b["timeline"]["driver"].update(heartbeat_count=0),
            lambda b: b["wal_sync_us"].update(p95=9999),
        ):
            doc = document(version)
            mutate(doc["results"][0]["broker"])
            for variant in (version, "no_wait"):
                with self.assertRaises(ValueError):
                    sample(doc, 8, 16, 0, variant, 1, 40, "no_wait")
        doc = document(VERSIONS[0])
        self.assertNotIn("status_count", sample(doc, 8, 16, 0, VERSIONS[0], 1, 40))
        doc["results"][0]["broker"]["timeline"] = timeline()
        self.assertEqual(sample(doc, 8, 16, 0, VERSIONS[0], 1, 40)["status_count"], 20)

    def test_medians_ratios_worst_replicates_and_nonblocking_targets(self):
        previous, current = VERSIONS
        groups = []
        for version, completions, tail in ((previous, [1000, 5000, 900, 900, 1100], 200),
                                           (current, [500, 950, 980, 940, 960], 120)):
            groups.append([
                dict(sample(document(version), 8, 16, 0, version, i, 40),
                     pre_transfer_us=0, post_transfer_us=tail, publisher_jain=0.98 if i == 1 else 1,
                     completions=c, accept_latency_us=tail, e2e_latency_us=tail)
                for i, c in enumerate(completions, 1)
            ])
        medians = [aggregate(group) for group in groups]
        ratios = comparison(medians, zip(*groups))
        self.assertEqual(ratios["vs_0.12.0"]["throughput"], 0.95)
        self.assertEqual(ratios["vs_0.12.0"]["accept_latency_us"], 0.6)
        self.assertIsNone(ratios["vs_0.12.0"]["pre_transfer_us"])
        self.assertEqual(ratios["vs_0.12.0"]["e2e_latency_us"], 0.6)
        self.assertEqual(ratios["targets"], dict(jain_ge_0_99=False,
                                                 throughput_ge_95pct_control=True,
                                                 p99s_below_control=True,
                                                 pre_transfer_below_control=False))
        self.assertEqual(ratios["worst_pair"]["throughput"], dict(repeat=2, value=0.19))
        self.assertEqual(medians[1]["worst"]["completions"], dict(repeat=1, value=500))
        with self.assertRaisesRegex(ValueError, "incomplete repeats"):
            aggregate([dict(repeat=i) for i in (1, 1, 3, 4, 5)])
        with self.assertRaisesRegex(ValueError, "mixed benchmark cells"):
            aggregate([dict(row, sync_delay_ms=i) for i, row in enumerate(groups[0])])
        with self.assertRaisesRegex(ValueError, "mismatched comparisons"):
            comparison([dict(medians[0], sync_delay_ms=5), medians[1]], [])

    @patch("publisher_windows.emit")
    def test_complete_controls_are_not_grouped_by_shared_runtime_version(self, emit):
        for control in ablation.EDITS:
            delay = 0 if control == "no_coalescing" else 5
            samples = []
            for variant in variants(control):
                doc = document(VERSIONS[-1], delay)
                if variant == "no_coalescing":
                    doc["results"][0]["broker"]["append_write_calls"]["total"] = 400
                samples.append(sample(doc, 8, 16, delay, variant, 1, 40, control))
            summary = report(samples, [], [(8, 16, delay)], control, 1)
            self.assertEqual([s["variant"] for s in summary["medians"]], [control, VERSIONS[-1]])
            self.assertEqual(summary["comparisons"][0]["vs_" + control]["throughput"], 1)

    @patch("sys.stdout", new_callable=StringIO)
    def test_compact_csv_reports_absent_and_present_claims_and_failed_runs(self, out):
        doc = document(VERSIONS[-1])
        doc["results"][0]["broker"].update(claim_in_group_us={"count": 45},
                                            claim_deferred_us={"count": 9})
        baseline = sample(document(VERSIONS[0]), 8, 16, 0, VERSIONS[0], 1, 40)
        current = sample(doc, 8, 16, 0, VERSIONS[-1], 1, 40)
        failure = dict(current, repeat=2, wal_sync_us=histogram(123, 400, 500))
        emit_csv(dict(samples=[baseline, current], failures=[failure], medians=[aggregate([current], 1)]))
        rows = list(csv.DictReader(line.removeprefix("CREDIT_CSV ") for line in
                                   out.getvalue().splitlines()))
        self.assertEqual([r["claim_in_group_count"] for r in rows], ["0", "45", "", "45"])
        self.assertEqual([r["claim_deferred_count"] for r in rows], ["0", "9", "", "9"])
        self.assertEqual(rows[2]["status"], "failed")
        self.assertEqual(rows[2]["wal_sync_us"], "")
        self.assertEqual(rows[3]["repeat"], "median")

    @patch("sys.stdout", new_callable=StringIO)
    @patch("publisher_windows.subprocess.run")
    def test_failed_or_missing_runs_are_preserved_and_not_averaged(self, run, out):
        def fake_run(command, cwd, stdout, stderr):
            run_no = run.call_count
            directory = command[-1]
            print("output from benchmark", file=stdout)
            if run_no == 1:
                details = dict(category="released", metrics=dict(timeline=timeline()))
                doc = dict(results=[dict(reason="failure", failure=details)])
            elif run_no == 2:
                return SimpleNamespace(returncode=-9)
            else:
                doc = document(cwd)
            (directory / "results.json").write_text(json.dumps(doc))
            return SimpleNamespace(returncode=1 if run_no == 1 else 0)

        run.side_effect = fake_run
        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(control="release", seconds=40, data=Path(tmp), out=Path(tmp),
                                   repeats=2)
            summary = measure(args, {v: v for v in VERSIONS}, [(8, 16, 0)])
            logs = list(Path(tmp).glob("*/benchmark.log"))
            self.assertEqual(len(logs), 4)
            self.assertTrue(all("output from benchmark" in log.read_text() for log in logs))
        self.assertEqual(run.call_count, 4)
        self.assertEqual(len(summary["samples"]), 2)
        self.assertEqual(len(summary["failures"]), 2)
        self.assertEqual(summary["failures"][0]["status_over_750ms"], 2)
        self.assertEqual(summary["failures"][1]["exit_code"], -9)
        self.assertEqual(len(summary["incomplete"]), 1)
        self.assertEqual(summary["medians"], [])
        self.assertEqual(summary["comparisons"], [])
        lines = [line.split(" ", 1) for line in out.getvalue().splitlines()
                 if line.startswith("CREDIT_")]
        self.assertEqual([kind for kind, _ in lines], ["CREDIT_FAILURE", "CREDIT_FAILURE",
                                                      "CREDIT_RESULT", "CREDIT_RESULT",
                                                      "CREDIT_INCOMPLETE"])
        for _, payload in lines:
            json.loads(payload)


if __name__ == "__main__":
    unittest.main()
