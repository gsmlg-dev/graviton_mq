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
import attach
from publisher_windows import (
    ADMISSION, CLIENT_STAGES, LATENCIES, PHASES, PUBLISHERS, SYNC, TRANSFER, VERSIONS,
    aggregate, comparison, emit_csv,
    check_builds, emit_status_events, failure_details, matrix, measure, report, sample, schedule, variants,
)


def timeline():
    counts = dict(status_count=20, status_ready=19, status_unresponsive=1, status_max_us=799000,
                  status_timeout=0, status_storage_error=0, status_error=0, status_unavailable=0,
                  status_over_750ms=2, status_interval_ms=1000, status_periodic_count=16,
                  status_query_count=20, heartbeat_count=100, heartbeat_max_lag_us=3000,
                  driver=dict(heartbeat_count=101, heartbeat_max_lag_us=4567), events=[])
    counts.update({key: 600 for key in PHASES})
    return counts


def histogram(count, p50, p99):
    return dict(count=count, p50=p50, p95=p99, p99=p99, p999=p99, max=p99)


def document(version, delay=0, adaptive=False):
    # Starts cover both in-window outcomes and operations that finish during drain.
    row = dict(runtime_version=version, client_version=version, n=8, publish_window=16,
               sync_delay_ms=delay, durable_target=True, adaptive=adaptive,
               submission_attempts=112 if adaptive else 96, backpressure_count=16 if adaptive else 0,
               deferred_submissions=8 if adaptive else 0, admission_timeouts=0,
               max_client_inflight=4, mean_client_inflight=6 if adaptive else 8,
               publish_timeout_ms=180000, credit=1, payload_bytes=256, status="passed",
               duplicates=0, published=96, delivered=96, throughput=2, consume_rate=2,
               publisher_min_rate=0.3, publisher_jain=1, idle_publishers=0, fast_jain=1,
               publisher_max_gap_us=10, mean_inflight=8, drain_us=120,
               drain=dict(last_accept_us=90, last_arrival_us=100, arrival_after_accept_us=10,
                          settle_and_poll_us=20, slow_inflight_at_cutoff=1, slow_arrivals_after_cutoff=2))
    row["publishers"] = [dict(index=i, total=12, offered=11, in_window=10,
                              submission_attempts=14 if adaptive else 12,
                              backpressure_count=2 if adaptive else 0,
                              deferred_submissions=1 if adaptive else 0,
                              admission_timeouts=0, max_client_inflight=4)
                         for i in range(8)]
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
    for field in LATENCIES + TRANSFER + ADMISSION:
        row[field] = dict(count=88, p99=100)
    for field in SYNC:
        row["broker"][field] = histogram(42, 6000, 8000)
    if delay:
        row["broker"]["injected_sync_us"] = histogram(42, 5100, 5900)
    row["broker"].update(registration_group_size=dict(count=2, total=16, max=8),
                         registration_group_commit_us=histogram(2, 6000, 8000),
                         enqueue_us=histogram(96, 8, 11))
    row["broker"].update(group_wait_us=histogram(42, 5, 9),
                         group_sync_us=histogram(42, 6100, 8050),
                         capacity_rpc_us=histogram(3, 1, 2),
                         publisher_flow_us=histogram(102, 2, 5))
    if version == VERSIONS[-1]:
        row["client_publication"] = {key: histogram(96, 10, 30) for key in CLIENT_STAGES}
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

    @patch("sys.stdout", new_callable=StringIO)
    @patch("attach.subprocess.run")
    def test_registration_pairs_gate_candidate_reads_and_preserve_failures(self, run, out):
        def fake_run(command, cwd, stdout, stderr):
            delay = int(command[command.index("--sync-delay-ms") + 1])
            self.assertEqual("--require-ready" in command, cwd == VERSIONS[-1])
            status = dict(timeline(), misses=1)
            if cwd == VERSIONS[-1] and run.call_count != 2:
                status.update(status_ready=20, status_unresponsive=0, misses=0)
            cold = dict(status, attached=64, failed=0, records=128, syncs=4,
                        registration_group_size=dict(count=4, total=128, max=32),
                        gate_to_attach_us=dict(count=64))
            steady = dict(status, accepted=64, delivered=64, settled=64, retired=64)
            if cwd == VERSIONS[-1]:
                cold.update(stage_us=dict(group_wait=dict(count=4, p99=0)))
                steady.update(stage_us=dict(enqueue=dict(count=64, p99=25)))
            row = dict(runtime=cwd, client=cwd, publishers=64, sync_delay_ms=delay,
                       cold=cold, steady=steady)
            if run.call_count == 3:
                cold["registration_group_size"]["total"] = 64
            if run.call_count == 4:
                steady["retired"] = 63
            if run.call_count == 5:
                row["client"] = VERSIONS[0]
            if run.call_count == 8:
                cold["stage_us"] = dict(group_wait=dict(count=0, p99=0))
            if run.call_count == 9:
                steady["stage_us"] = dict(enqueue=dict(count=64, p99=-1))
            if run.call_count != 6:
                print("ATTACH_RESULT", json.dumps(row), file=stdout)
            return SimpleNamespace(returncode=int(run.call_count == 7))

        run.side_effect = fake_run
        with tempfile.TemporaryDirectory() as tmp:
            rows = attach.compare({v: v for v in VERSIONS}, tmp, Path(tmp))
            self.assertEqual(len(list(Path(tmp).glob("*.log"))), 20)
        self.assertEqual(len(rows), 20)
        self.assertEqual([i for i, r in enumerate(rows, 1) if "error" in r], [2, 3, 4, 5, 6, 7, 8, 9])
        self.assertIn("status missed", rows[1]["error"])
        self.assertIn("registration groups", rows[2]["error"])
        self.assertIn("post-attach", rows[3]["error"])
        self.assertIn("version", rows[4]["error"])
        self.assertEqual(rows[6]["exit_code"], 1)
        self.assertIn("invalid group_wait", rows[7]["error"])
        self.assertIn("invalid enqueue", rows[8]["error"])
        self.assertEqual(rows[1]["result"]["cold"]["stage_us"], dict(group_wait=dict(count=4, p99=0)))
        for row in rows:
            if "error" not in row and row["version"] == VERSIONS[-1]:
                self.assertEqual(row["result"]["steady"]["stage_us"], dict(enqueue=dict(count=64, p99=25)))
        for delay in (0, 5):
            for i in range(5):
                pair = [r["version"] for r in rows
                        if r["repeat"] == i + 1 and r["sync_delay_ms"] == delay]
                self.assertEqual(tuple(pair), VERSIONS if (i + delay) % 2 == 0 else VERSIONS[::-1])

    def test_both_versions_require_registration_pairs_and_bounded_commits(self):
        for version in VERSIONS:
            for bad in (None, dict(count=4, total=128, max=31), dict(count=4, total=128, max=30),
                        dict(count=4, total=128, max=34), dict(count=5, total=128, max=32)):
                cold = dict(attached=64, failed=0, records=128, syncs=4, gate_to_attach_us=dict(count=64),
                            registration_group_size=bad)
                row = dict(runtime=version, client=version, publishers=64, sync_delay_ms=0,
                           cold=cold, steady={})
                with self.assertRaisesRegex(ValueError, "registration groups"):
                    attach.validate(row, version, 0)
            for key in ("registration_group_size", "registration_group_commit_us"):
                doc = document(version)
                del doc["results"][0]["broker"][key]
                with self.assertRaisesRegex(ValueError, "registration groups"):
                    sample(doc, 8, 16, 0, version, 1, 40)

    def test_attach_requires_ready_during_delivery_too(self):
        version = VERSIONS[-1]
        cold = dict(timeline(), status_ready=20, status_unresponsive=0, misses=0,
                    attached=64, failed=0, records=128, syncs=4, gate_to_attach_us=dict(count=64),
                    registration_group_size=dict(count=4, total=128, max=32))
        steady = dict(timeline(), misses=1, accepted=64, delivered=64, settled=64, retired=64)
        row = dict(runtime=version, client=version, publishers=64, sync_delay_ms=0,
                   cold=cold, steady=steady)
        with self.assertRaisesRegex(ValueError, "candidate status missed"):
            attach.validate(row, version, 0)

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

    def test_stage_samples_required_for_both_releases_and_controls(self):
        previous, current = VERSIONS
        required = ("publisher_flow", "group_wait", "group_sync", "capacity_rpc")
        baseline = sample(document(previous), 8, 16, 0, previous, 1, 40)
        self.assertEqual(baseline["enqueue_count"], 96)
        self.assertEqual(baseline["enqueue_us"], 11)
        for name in required:
            key = name + "_us"
            self.assertIn(key, baseline)
            self.assertIn(name + "_count", baseline)
            for variant in (previous, current, "strict_ack"):
                doc = document(variant if variant in VERSIONS else current)
                del doc["results"][0]["broker"][key]
                with self.assertRaisesRegex(ValueError, "missing " + key):
                    sample(doc, 8, 16, 0, variant, 1, 40, "strict_ack" if variant == "strict_ack" else "release")
        for malformed in (None, {}, dict(count=0, p99=1), dict(count=1, p99=-1),
                          dict(count=1, p99=None), dict(count=True, p99=9)):
            doc = document(current)
            doc["results"][0]["broker"]["publisher_flow_us"] = malformed
            with self.assertRaisesRegex(ValueError, "invalid publisher_flow_us"):
                sample(doc, 8, 16, 0, current, 1, 40)

    def test_stage_comparisons_only_when_observed_on_both_sides(self):
        previous, current = VERSIONS
        baseline = sample(document(previous), 8, 16, 0, previous, 1, 40)
        doc = document(current)
        doc["results"][0]["broker"].update(publisher_schedule_us=histogram(11, 20, 75),
                                            pump_ack_us=histogram(10, 0, 0))
        candidate = sample(doc, 8, 16, 0, current, 1, 40)
        self.assertEqual(candidate["publisher_schedule_count"], 11)
        self.assertEqual(candidate["publisher_schedule_us"], 75)
        self.assertEqual(candidate["pump_ack_count"], 10)
        self.assertEqual(candidate["pump_ack_us"], 0)
        pair = (baseline, candidate)
        ratios = comparison([aggregate([r], 1) for r in pair], [pair])
        self.assertEqual(ratios["vs_" + previous]["enqueue_us"], 1)
        self.assertNotIn("publisher_schedule_us", ratios["paired"][0])
        control = sample(doc, 8, 16, 0, "strict_ack", 1, 40, "strict_ack")
        pair = (control, dict(candidate, control="strict_ack", group_wait_us=18))
        ratios = comparison([aggregate([r], 1) for r in pair], [pair])
        self.assertIsNone(ratios["vs_strict_ack"]["pump_ack_us"])
        self.assertEqual(ratios["worst_pair"]["group_wait_us"], dict(repeat=1, value=2))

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
            lambda r: r["broker"].pop("registration_group_size"),
            lambda r: r["broker"]["registration_group_size"].update(total=8),
            lambda r: r["broker"]["registration_group_commit_us"].update(count=1),
            lambda r: r["post_transfer_us"].update(count=80),
            lambda r: r["e2e_latency_us"].update(count=80),
            lambda r: r.update(throughput=2.3),
        ):
            doc = document(v)
            mutate(doc["results"][0])
            with self.assertRaises(ValueError):
                sample(doc, 8, 16, 0, v, 1, 40)

    def test_control_cells_and_identity(self):
        self.assertEqual(set(ablation.EDITS), {"strict_status", "strict_ack", "strict_barriers",
                                               "no_followup", "no_poll", "adaptive"})
        for control in ablation.EDITS:
            expected = [(1, 4, 0), (1, 16, 0), (64, 4, 0), (64, 16, 5)]
            if control == "adaptive":
                expected = [(1, 4, 0), (1, 16, 0), (64, 1, 0), (64, 4, 0), (64, 16, 0), (64, 16, 5)]
            cells = matrix(PUBLISHERS, 5, control=control)
            self.assertEqual(cells, expected)
            self.assertEqual(matrix(PUBLISHERS, 0, control=control), expected[:-1])
            self.assertEqual(matrix([1], 0, 4, control), [(1, 4, 0)])
            runs = list(schedule(cells, control))
            self.assertEqual(len(runs), 60 if control == "adaptive" else 40)
            pair = [VERSIONS[-1], control] if control == "adaptive" else [control, VERSIONS[-1]]
            self.assertEqual([r[3] for r in runs[:2]], pair)
            for index in range(0, len(runs), 2):
                _, _, _, variant, repeat = runs[index]
                self.assertNotEqual(variant, runs[index + 1][3])
                if repeat > 1:
                    self.assertNotEqual(variant, runs[index - 2 * len(cells)][3])
        with self.assertRaisesRegex(ValueError, "unsupported ablation"):
            matrix([64], 0, 16, "no_poll")
        with self.assertRaisesRegex(ValueError, "fixed ablation"):
            matrix([1], 10, control="strict_barriers")

    def test_admission_and_drain_evidence_is_required(self):
        version = VERSIONS[-1]
        for mutate in (
            lambda r: r.update(client_version=VERSIONS[0]),
            lambda r: r.update(adaptive=False),
            lambda r: r.update(submission_attempts=96),
            lambda r: r.update(deferred_submissions=17),
            lambda r: r.update(deferred_submissions=0),
            lambda r: r.update(admission_timeouts=1),
            lambda r: r["publishers"][0].update(backpressure_count=1),
            lambda r: r.update(max_client_inflight=17),
            lambda r: r.update(mean_client_inflight=9),
            lambda r: r.update(mean_inflight=129),
            lambda r: r.update(mean_client_inflight=float("nan")),
            lambda r: r["admission_wait_us"].update(count=87),
            lambda r: r["admitted_to_transfer_us"].update(p99=101),
            lambda r: r["accept_latency_us"].update(p99=99),
            lambda r: r.pop("client_publication"),
            lambda r: r["client_publication"]["queue_us"].update(count=88),
            lambda r: r["client_publication"]["session_us"].update(p99=31),
            lambda r: r["client_publication"]["total_us"].update(p99=29),
            lambda r: r["drain"].update(slow_inflight_at_cutoff=2),
            lambda r: r["drain"].update(slow_arrivals_after_cutoff=24),
            lambda r: r["drain"].pop("slow_arrivals_after_cutoff"),
            lambda r: r["drain"].update(settle_and_poll_us=5),
        ):
            doc = document(version, adaptive=True)
            mutate(doc["results"][0])
            with self.assertRaises(ValueError):
                sample(doc, 8, 16, 0, "adaptive", 1, 40, "adaptive")
        for version in VERSIONS:
            doc = document(version, adaptive=True)
            with self.assertRaisesRegex(ValueError, "admission policy"):
                sample(doc, 8, 16, 0, version, 1, 40)
            doc["results"][0]["adaptive"] = False
            with self.assertRaisesRegex(ValueError, "admission retries"):
                sample(doc, 8, 16, 0, version, 1, 40)

    def test_admission_failure_keeps_reason_and_elapsed_time(self):
        for category in ("admission_timeout", "unexpected_backpressure"):
            failure = dict(category=category, elapsed_us=181000000)
            doc = dict(results=[dict(adaptive=True, failure=failure, reason="failed offer")])
            self.assertEqual(failure_details(doc), dict(failure, adaptive=True, reason="failed offer"))

    @patch("sys.stdout", new_callable=StringIO)
    @patch("publisher_windows.subprocess.run")
    def test_adaptive_opt_in_direction_and_drain_groups(self, run, out):
        version, control = variants("adaptive")

        def fake_run(command, cwd, env, stdout, stderr):
            self.assertEqual("--adaptive" in command, cwd == control)
            self.assertEqual(env["GRAVITON_BENCH_STATUS_MS"], "1000")
            doc = document(version, adaptive=cwd == control)
            row = doc["results"][0]
            if cwd == control:
                row["accept_latency_us"]["p99"] = 150
            if command[-1].name.endswith("r2"):
                row["drain"].update(slow_inflight_at_cutoff=0, settle_and_poll_us=0)
                row["drain_us"] = 100
            (command[-1] / "results.json").write_text(json.dumps(doc))
            return SimpleNamespace(returncode=0)

        run.side_effect = fake_run
        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(control=control, seconds=40, data=Path(tmp), out=Path(tmp),
                                   repeats=2)
            summary = measure(args, {control: control, version: version}, [(8, 16, 0)])
        self.assertEqual(summary["failures"], [])
        self.assertEqual([call.kwargs["cwd"] for call in run.call_args_list],
                         [version, control, control, version])
        ratios = summary["comparisons"][0]["vs_" + version]
        self.assertEqual(ratios["accept_latency_us"], 1.5)
        self.assertEqual(ratios["mean_client_inflight"], .75)
        self.assertEqual([m["backpressure_count"] for m in summary["medians"]], [0, 16])
        self.assertEqual([m["drain_us"] for m in summary["medians"]], [110, 110])
        self.assertEqual([(d["variant"], d["slow_inflight_at_cutoff"], d["repeats"],
                           d["medians"]["drain_us"]) for d in summary["drains"]],
                         [(version, 0, [2], 100), (version, 1, [1], 120),
                          (control, 0, [2], 100), (control, 1, [1], 120)])

    def test_independent_barriers_preserve_operational_status_and_other_pump_path(self):
        source = (ablation.ROOT / ablation.QUEUE).read_bytes()
        for control, grouped_read, grouped_ack in (("strict_status", False, True),
                                                   ("strict_ack", True, False),
                                                   ("strict_barriers", False, False)):
            changed = source
            for before, after in ablation.EDITS[control]:
                changed = changed.replace(before, after)
            self.assertEqual(b"when kind in [:health, :observe, :pump_status]" in changed, grouped_read)
            self.assertEqual(b":ets.insert_new(table, {:ack, {watcher, waiter}})" in changed, grouped_ack)
            self.assertIn(b"when kind in [:health, :observe", changed)
            self.assertIn(b"dispatch_now({:watch_ack, watcher}, waiter, data)", changed)
            self.assertIn(b"defp call(:pump_status,", changed)

    def test_only_prescribed_edits_allowed_and_control_must_be_independent(self):
        path = ablation.QUEUE
        source = (ablation.ROOT / path).read_bytes()
        for control, edits in ablation.EDITS.items():
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp) / "candidate"
                tree = Path(tmp) / "control"
                for directory in (root, tree):
                    target = directory / path
                    target.parent.mkdir(parents=True)
                    target.write_bytes(source)
                ablation.check(control, tree, prepare=True, root=root)
                expected = source
                for before, after in edits:
                    expected = expected.replace(before, after)
                self.assertEqual((tree / path).read_bytes(), expected)
                self.assertEqual(expected == source, control in ("no_poll", "adaptive"))
                ablation.check(control, tree, root=root)
                with self.assertRaisesRegex(ValueError, "separate"):
                    ablation.check(control, root, prepare=True, root=root)
                if edits:
                    for other in ablation.EDITS:
                        with self.assertRaisesRegex(ValueError, "unexpected control"):
                            ablation.check(other, tree, prepare=True, root=root)
                (tree / path).write_bytes(source + b"# extra change")
                with self.assertRaisesRegex(ValueError, "unexpected control"):
                    ablation.check(control, tree, root=root)
                for before, _ in edits:
                    (tree / path).write_bytes(source + before)
                    (root / path).write_bytes(source + before)
                    with self.assertRaisesRegex(ValueError, "exactly one"):
                        ablation.check(control, tree, prepare=True, root=root)

    @patch("publisher_windows.subprocess.check_output")
    def test_distinct_sources_cannot_share_compiled_beams(self, lookup):
        with tempfile.TemporaryDirectory() as tmp:
            a, b = Path(tmp) / "a.beam", Path(tmp) / "b.beam"
            a.touch()
            b.symlink_to(a)
            def beams(queue, client):
                return f"BENCH_BEAM={queue}\nBENCH_BEAM={client}"

            lookup.side_effect = [beams(a, a), beams(b, b), beams(a, a), beams(b, a),
                                  beams(a, a), beams(b, b)]
            trees = dict(zip(VERSIONS, ("a", "b")))
            with self.assertRaisesRegex(ValueError, "separately compiled"):
                check_builds(trees)
            b.unlink()
            b.touch()
            with self.assertRaisesRegex(ValueError, "separately compiled"):
                check_builds(trees)
            check_builds(trees)

    def test_no_followup_requires_zero_claim_attempts_and_keeps_write_coalescing(self):
        for op in ("claim_in_group_us", "claim_deferred_us"):
            doc = document(VERSIONS[-1])
            doc["results"][0]["broker"][op] = dict(count=1)
            with self.assertRaisesRegex(ValueError, "unexpected follow-up"):
                sample(doc, 8, 16, 0, "no_followup", 1, 40, "no_followup")
        doc = document(VERSIONS[-1])
        doc["results"][0]["broker"]["append_write_calls"].update(total=400)
        with self.assertRaisesRegex(ValueError, "no coalesced"):
            sample(doc, 8, 16, 0, "no_followup", 1, 40, "no_followup")

    def test_poll_interval_and_actual_probe_counts_match_variant(self):
        version = VERSIONS[-1]
        for variant, interval, periodic in (("no_poll", 1000, 0), ("no_poll", 0, 1),
                                             (version, 1000, 0), (version, 0, 0),
                                             (version, 1000, 20)):
            doc = document(version)
            doc["results"][0]["broker"]["timeline"].update(
                status_interval_ms=interval, status_periodic_count=periodic)
            with self.assertRaisesRegex(ValueError, "status"):
                sample(doc, 8, 16, 0, variant, 1, 40, "no_poll")

    @patch.dict("os.environ", GRAVITON_BENCH_STATUS_MS="333")
    @patch("sys.stdout", new_callable=StringIO)
    @patch("publisher_windows.subprocess.run")
    def test_poll_override_applies_only_to_its_control_in_both_orders(self, run, out):
        control, version = variants("no_poll")

        def fake_run(command, cwd, env, stdout, stderr):
            doc = document(version)
            if cwd == control:
                doc["results"][0]["broker"]["timeline"].update(
                    status_interval_ms=0, status_periodic_count=0)
            (command[-1] / "results.json").write_text(json.dumps(doc))
            return SimpleNamespace(returncode=0)

        run.side_effect = fake_run
        with tempfile.TemporaryDirectory() as tmp:
            args = SimpleNamespace(control=control, seconds=40, data=Path(tmp), out=Path(tmp),
                                   repeats=2)
            summary = measure(args, {control: control, version: version}, [(8, 16, 0)])
        self.assertEqual(summary["failures"], [])
        launches = [(call.kwargs["cwd"], call.kwargs["env"]["GRAVITON_BENCH_STATUS_MS"])
                    for call in run.call_args_list]
        self.assertEqual(launches, [(control, "0"), (version, "1000"),
                                   (version, "1000"), (control, "0")])

    @patch("sys.stdout", new_callable=StringIO)
    def test_only_nonready_or_slow_status_events_keep_raw_stage_timings(self, out):
        version = VERSIONS[-1]
        doc = document(version)
        events = [dict(kind="heartbeat_lag", duration_us=800000),
                  dict(kind="amqp_status", status="ready", duration_us=750000),
                  dict(kind="amqp_status", status="ready", duration_us=750001, wal_syncs=2),
                  dict(kind="amqp_status", status="unresponsive", duration_us=749999)]
        doc["results"][0]["broker"]["timeline"]["events"] = events
        emit_status_events(doc, sample(doc, 8, 16, 0, version, 1, 40))
        rows = [json.loads(line.removeprefix("CREDIT_STATUS_EVENT "))
                for line in out.getvalue().splitlines()]
        self.assertEqual([row["event"] for row in rows], events[2:])
        self.assertEqual([row["variant"] for row in rows], [version, version])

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
            lambda b: b["timeline"].update(status_over_750ms=21),
            lambda b: b["timeline"].update(status_query_count=19),
            lambda b: b["timeline"].update(status_barrier_max_us=-1),
            lambda b: b["timeline"]["driver"].update(heartbeat_count=0),
            lambda b: b["wal_sync_us"].update(p95=9999),
        ):
            doc = document(version)
            mutate(doc["results"][0]["broker"])
            for variant in (version, "strict_barriers"):
                with self.assertRaises(ValueError):
                    sample(doc, 8, 16, 0, variant, 1, 40, "strict_barriers")
        doc = document(VERSIONS[0])
        baseline = sample(doc, 8, 16, 0, VERSIONS[0], 1, 40)
        self.assertEqual(baseline["status_count"], 20)
        self.assertEqual(baseline["status_query_count"], 20)
        self.assertEqual(baseline["status_barrier_max_us"], 600)
        doc["results"][0]["broker"].pop("timeline")
        with self.assertRaisesRegex(ValueError, "missing timeline"):
            sample(doc, 8, 16, 0, VERSIONS[0], 1, 40)
        doc = document(version)
        doc["results"][0]["broker"]["timeline"].update(
            status_unresponsive=0, status_timeout=1, status_query_count=19)
        self.assertEqual(sample(doc, 8, 16, 0, version, 1, 40)["status_misses"], 1)

    def test_phase_counters_required_for_both_releases(self):
        for version in VERSIONS:
            for key in (*PHASES, "status_query_count"):
                doc = document(version)
                doc["results"][0]["broker"]["timeline"].pop(key)
                with self.assertRaisesRegex(ValueError, "missing status"):
                    sample(doc, 8, 16, 0, version, 1, 40)
            doc = document(version)
            doc["results"][0]["broker"]["timeline"]["status_query_count"] = 0
            with self.assertRaisesRegex(ValueError, "incomplete status"):
                sample(doc, 8, 16, 0, version, 1, 40)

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
        self.assertEqual(ratios["vs_" + previous]["throughput"], 0.95)
        self.assertEqual(ratios["vs_" + previous]["accept_latency_us"], 0.6)
        self.assertIsNone(ratios["vs_" + previous]["pre_transfer_us"])
        self.assertEqual(ratios["vs_" + previous]["e2e_latency_us"], 0.6)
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
            delay = 5
            samples = []
            for variant in variants(control):
                doc = document(VERSIONS[-1], delay, adaptive=variant == "adaptive")
                if variant == "no_poll":
                    doc["results"][0]["broker"]["timeline"].update(
                        status_interval_ms=0, status_periodic_count=0)
                samples.append(sample(doc, 8, 16, delay, variant, 1, 40, control))
            summary = report(samples, [], [(8, 16, delay)], control, 1)
            self.assertEqual([s["variant"] for s in summary["medians"]], list(variants(control)))
            self.assertEqual(summary["comparisons"][0]["vs_" + variants(control)[0]]["throughput"], 1)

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
        self.assertEqual([r["status_query_count"] for r in rows], ["20", "20", "", "20"])
        for key in PHASES:
            self.assertEqual([r[key] for r in rows], ["600", "600", "", "600"])
        self.assertEqual([r["registration_groups"] for r in rows], ["2", "2", "", "2"])
        self.assertEqual([r["registration_records"] for r in rows], ["16", "16", "", "16"])
        self.assertEqual([r["capacity_rpc_us"] for r in rows], ["2", "2", "", "2"])
        self.assertEqual([r["capacity_rpc_count"] for r in rows], ["3", "3", "", "3"])
        self.assertEqual([r["client_credit_us"] for r in rows], ["", "30", "", "30"])
        self.assertEqual([r["backpressure_count"] for r in rows], ["0", "0", "", "0"])
        self.assertEqual([r["slow_inflight_at_cutoff"] for r in rows], ["1", "1", "", "1"])
        self.assertEqual([r["enqueue_us"] for r in rows], ["11", "11", "", "11"])
        self.assertEqual(rows[2]["status"], "failed")
        self.assertEqual(rows[2]["wal_sync_us"], "")
        self.assertEqual(rows[3]["repeat"], "median")

    @patch("sys.stdout", new_callable=StringIO)
    @patch("publisher_windows.subprocess.run")
    def test_failed_or_missing_runs_are_preserved_and_not_averaged(self, run, out):
        def fake_run(command, cwd, env, stdout, stderr):
            self.assertEqual(env["GRAVITON_BENCH_STATUS_MS"], "1000")
            run_no = run.call_count
            directory = command[-1]
            print("output from benchmark", file=stdout)
            if run_no == 1:
                details = dict(category="released", metrics=dict(timeline=timeline(),
                                                                  group_wait_us=histogram(7, 10, 20)))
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
        self.assertEqual(summary["failures"][0]["group_wait_us"], histogram(7, 10, 20))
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
