import unittest
from collections import defaultdict
from itertools import product

from publisher_windows import (
    LATENCIES, PUBLISHERS, TRANSFER, VERSIONS, WINDOWS, aggregate, comparison, sample, schedule,
)


def document(version):
    # Starts cover both in-window outcomes and operations that finish during drain.
    row = dict(runtime_version=version, n=8, publish_window=16, durable_target=True,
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
                         sync_requests=dict(count=42))
    for field in LATENCIES:
        row[field] = dict(count=88, p99=100)
    if version != VERSIONS[0]:
        row["broker"]["publisher_grant_size"] = dict(p50=1)
        for field in TRANSFER:
            row[field] = dict(count=88, p99=50)
    return dict(profile="fairness", accounting_version=2, results=[row],
                environment=dict(measure_ms=40000, warmup_ms=1000))


class MatrixTest(unittest.TestCase):
    def test_each_version_takes_each_position_once_per_cell(self):
        cells = defaultdict(list)
        for n, k, v, repeat in schedule(PUBLISHERS):
            cells[n, k, repeat].append(v)
        self.assertEqual(set(cells), set(product(PUBLISHERS, WINDOWS, (1, 2, 3))))
        for n, k in product(PUBLISHERS, WINDOWS):
            for pos in range(3):
                self.assertCountEqual([cells[n, k, r][pos] for r in (1, 2, 3)], VERSIONS)

    def test_idle_baselines_visible_and_current_fails(self):
        for v in VERSIONS:
            doc = document(v)
            row = doc["results"][0]
            row["publishers"][0].update(in_window=0)
            row.update(idle_publishers=1, publisher_jain=0.875, throughput=1.8)
            if v == VERSIONS[-1]:
                with self.assertRaisesRegex(ValueError, "idle publishers"):
                    sample(doc, 8, 16, v, 1, 40)
            else:
                result = sample(doc, 8, 16, v, 1, 40)
                self.assertEqual(result["idle_publishers"], 1)
                self.assertEqual("pre_transfer_us" in result, v != VERSIONS[0])

    def test_incomplete_or_mismatched_samples_fail(self):
        v = VERSIONS[-1]
        for mutate in (
            lambda r: r.update(duplicates=1),
            lambda r: r.update(runtime_version=VERSIONS[0]),
            lambda r: r.update(publish_window=1),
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
                sample(doc, 8, 16, v, 1, 40)

    def test_medians_ratios_and_nonblocking_targets(self):
        def group(version, completions, tail, fairness):
            return aggregate([
                dict(runtime_version=version, n=64, publish_window=4, repeat=i, seconds=40,
                     idle_publishers=0, publisher_jain=fairness if i == 1 else 1, drain_us=40,
                     completions=c, accept_latency_us=tail, e2e_latency_us=tail)
                for i, c in enumerate(completions, 1)
            ])

        old = group(VERSIONS[0], [1000, 5000, 900], 200, 0.5)
        previous = group(VERSIONS[1], [850, 750, 800], 150, 0.99)
        current = group(VERSIONS[2], [500, 950, 980], 120, 0.98)
        ratios = comparison([old, previous, current])
        self.assertEqual(ratios["vs_0.9.0"]["throughput"], 0.95)
        self.assertEqual(ratios["vs_0.10.0"]["accept_latency_us"], 0.8)
        self.assertEqual(ratios["vs_0.9.0"]["e2e_latency_us"], 0.6)
        self.assertEqual(ratios["targets"], dict(jain_ge_0_99=False,
                                                 throughput_ge_95pct_v09=True,
                                                 p99s_below_v010=True))
        with self.assertRaisesRegex(ValueError, "incomplete repeats"):
            aggregate([dict(repeat=i) for i in (1, 1, 3)])


if __name__ == "__main__":
    unittest.main()
