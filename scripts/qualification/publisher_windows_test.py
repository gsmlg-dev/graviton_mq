import unittest
from collections import defaultdict

from publisher_windows import (
    LATENCIES, PUBLISHERS, SYNC, TRANSFER, VERSIONS, aggregate, comparison, matrix, sample, schedule,
)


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
                         wal_append_us=dict(count=41, p99=10), publisher_grant_size=dict(p50=1))
    for field in LATENCIES + TRANSFER:
        row[field] = dict(count=88, p99=100)
    for field in SYNC:
        row["broker"][field] = dict(count=42, p99=8000)
    if delay:
        row["broker"]["injected_sync_us"] = dict(count=42, p50=5100, p99=5900)
    if version == VERSIONS[-1]:
        row["broker"]["append_write_calls"] = dict(count=41, total=400 if delay else 41)
    return dict(profile="fairness", accounting_version=2, results=[row],
                environment=dict(measure_ms=40000, warmup_ms=1000))


class MatrixTest(unittest.TestCase):
    def test_alternating_order_with_three_repeats_per_cell_and_delay(self):
        runs = list(schedule(matrix(PUBLISHERS, 5)))
        self.assertEqual(len(runs), 60)
        cells = defaultdict(list)
        for n, k, delay, v, repeat in runs:
            cells[n, k, delay, repeat].append(v)
        for n, k in [(1, 4), (1, 16), (64, 1), (64, 4), (64, 16)]:
            for delay in (0, 5):
                first, second, third = [cells[n, k, delay, r] for r in (1, 2, 3)]
                self.assertCountEqual(first, VERSIONS)
                self.assertEqual(first, second[::-1])
                self.assertEqual(first, third)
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

    def test_storage_metrics_do_not_impute_missing_baseline_write_calls(self):
        for version in VERSIONS:
            for delay in (0, 5):
                result = sample(document(version, delay), 8, 16, delay, version, 1, 40)
                self.assertEqual(result["syncs"], 42)
                self.assertEqual(result["syncs_per_publish"], 42 / 96)
                self.assertEqual(result["append_records"], 400)
                self.assertEqual(result["post_transfer_us"], 100)
                self.assertEqual(result.get("injected_sync_count"), 42 if delay else None)
                if version == VERSIONS[-1]:
                    self.assertEqual(result["writes_per_record"], 1 if delay else 41 / 400)
                else:
                    self.assertNotIn("writes_per_record", result)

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

    def test_medians_ratios_and_nonblocking_targets(self):
        def group(version, completions, tail, fairness):
            return aggregate([
                dict(runtime_version=version, n=64, publish_window=4, sync_delay_ms=5,
                     repeat=i, seconds=40, syncs_per_publish=1.5, records_per_append=3,
                     pre_transfer_us=0, post_transfer_us=tail,
                     idle_publishers=0, publisher_jain=fairness if i == 1 else 1, drain_us=40,
                     completions=c, accept_latency_us=tail, e2e_latency_us=tail)
                for i, c in enumerate(completions, 1)
            ])

        previous = group(VERSIONS[0], [1000, 5000, 900], 200, 0.99)
        current = group(VERSIONS[1], [500, 950, 980], 120, 0.98)
        ratios = comparison([previous, current])
        self.assertEqual(ratios["vs_0.11.0"]["throughput"], 0.95)
        self.assertEqual(ratios["vs_0.11.0"]["accept_latency_us"], 0.6)
        self.assertIsNone(ratios["vs_0.11.0"]["pre_transfer_us"])
        self.assertEqual(ratios["vs_0.11.0"]["e2e_latency_us"], 0.6)
        self.assertEqual(ratios["targets"], dict(jain_ge_0_99=False,
                                                 throughput_ge_95pct_v011=True,
                                                 p99s_below_v011=True))
        with self.assertRaisesRegex(ValueError, "incomplete repeats"):
            aggregate([dict(repeat=i) for i in (1, 1, 3)])
        with self.assertRaisesRegex(ValueError, "mixed benchmark cells"):
            aggregate([dict(current, repeat=i, sync_delay_ms=j)
                       for i, j in enumerate((0, 5, 5), 1)])
        with self.assertRaisesRegex(ValueError, "mismatched comparisons"):
            comparison([dict(previous, sync_delay_ms=0), current])


if __name__ == "__main__":
    unittest.main()
