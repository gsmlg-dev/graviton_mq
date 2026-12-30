"""python3 scripts/interop/run_test.py"""
import hashlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import prepare
import run
import check_timeline


class PeerArchiveTest(unittest.TestCase):
    def test_artemis_fallback_keeps_the_same_pin_and_cache(self):
        peer = json.loads((prepare.HERE / "peers.json").read_text())["artemis"]
        body = b"test fixture"
        peer["sha512"] = hashlib.sha512(body).hexdigest()
        with tempfile.TemporaryDirectory() as directory, patch.object(
                prepare.urllib.request, "urlopen", side_effect=[
                    prepare.urllib.error.URLError("unreachable"), io.BytesIO(body)]) as fetch:
            path = prepare.download(peer, Path(directory))
            self.assertEqual([peer["url"], peer["fallback_url"]],
                             [call.args[0] for call in fetch.call_args_list])
            self.assertEqual(path.read_bytes(), body)
            self.assertEqual(prepare.download(peer, Path(directory)), path)
            path.write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "checksum"):
                prepare.download(peer, Path(directory))
            self.assertEqual(fetch.call_count, 2)

    def test_wrong_bytes_never_enter_the_cache_or_trigger_another_source(self):
        peer = json.loads((prepare.HERE / "peers.json").read_text())["artemis"]
        with tempfile.TemporaryDirectory() as directory, patch.object(
                prepare.urllib.request, "urlopen", return_value=io.BytesIO(b"wrong")) as fetch:
            with self.assertRaisesRegex(ValueError, "checksum"):
                prepare.download(peer, Path(directory))
            self.assertEqual(fetch.call_count, 1)
            self.assertEqual(list(Path(directory).iterdir()), [])


class DiagnosticsTest(unittest.TestCase):
    def evidence(self):
        clock = run.PeerClock()
        clock.tick(clock.started_us + 5_000_000)
        peers = {"command_exit_code": 0, "peer_clock": clock.summary()}
        events = [{"at_unix_us": clock.wall_us + 50, "kind": "heartbeat_lag"},
                  {"at_unix_us": clock.wall_us + 500, "kind": "amqp_status",
                   "status": "ready", "duration_us": 300, "query_us": 290, "wal_syncs": 0,
                   "queries": 1, "started": 1, "completed": 1, "unresponsive": 0,
                   "source": "foreground", "manager_us": 50, "submission_us": 20,
                   "collection_us": 220, "queue_wait_us": 80, "barrier_us": 120}]
        for mode in ("events", "opaque"):
            events.append({"at_unix_us": clock.wall_us + 2000, "kind": "wal_sync",
                           "mode": mode, "status": "ok", "file_us": 300,
                           "checkpoint_us": 900, "directory_us": 40})
        summary = {"status": "PASS", "duration_ms": 5000,
                   "timeline": {"elapsed_us": 5_000_000, "start_unix_us": clock.wall_us,
                                "heartbeat_count": 30, "status_count": 5, "status_ready": 5,
                                "status_query_count": 5, "status_periodic_count": 0,
                                "status_manager_max_us": 50, "status_submission_max_us": 20,
                                "status_collection_max_us": 220, "status_queue_wait_max_us": 80,
                                "status_barrier_max_us": 120,
                                "status_over_750ms": 0, "status_unresponsive": 0,
                                "status_unavailable": 0, "status_timeout": 0, "status_error": 0,
                                "status_storage_error": 0, "status_max_us": 300, "events": events}}
        return summary, peers

    def test_timeline_rejects_missing_observations_and_failed_soaks(self):
        summary, peers = self.evidence()
        check_timeline.check(summary, peers, True)
        for key in ("heartbeat_count", "status_ready", "status_count", "status_max_us"):
            with patch.dict(summary["timeline"], {key: 0}), self.assertRaises(ValueError):
                check_timeline.check(summary, peers, True)
        with patch.dict(peers["peer_clock"], {"samples": 0}), self.assertRaises(ValueError):
            check_timeline.check(summary, peers, True)
        with patch.dict(summary, {"status": "FAIL"}), self.assertRaises(ValueError):
            check_timeline.check(summary, peers, True)

    def test_durable_timeline_requires_both_complete_sync_paths(self):
        summary, peers = self.evidence()
        for sync in summary["timeline"]["events"][-2:]:
            with patch.dict(sync, {"file_us": None}), self.assertRaises(ValueError):
                check_timeline.check(summary, peers, True)
        del summary["timeline"]["events"][-2:]
        check_timeline.check(summary, peers, False)
        with self.assertRaises(ValueError):
            check_timeline.check(summary, peers, True)

    def test_status_timeline_requires_complete_phases_and_one_ready_queue(self):
        summary, peers = self.evidence()
        timeline = summary["timeline"]
        sample = timeline["events"][1]
        for key in ("status_query_count", "status_manager_max_us", "status_barrier_max_us"):
            with patch.dict(timeline, {key: 0}), self.assertRaises(ValueError):
                check_timeline.check(summary, peers, True)
        for key in ("queries", "started", "completed", "unresponsive", "wal_syncs", "query_us",
                    "manager_us", "submission_us", "collection_us", "queue_wait_us", "barrier_us"):
            with patch.dict(sample, {key: False}), self.assertRaises(ValueError):
                check_timeline.check(summary, peers, True)

    def test_separate_volume_low_points_and_missing_data(self):
        volumes = {}
        with tempfile.TemporaryDirectory() as directory:
            usage = run.shutil.disk_usage(directory)
            with patch.object(run.shutil, "disk_usage", side_effect=[
                    usage._replace(free=12), usage._replace(free=25),
                    usage._replace(free=10), OSError("private path"),
                    usage._replace(free=20), usage._replace(free=14)]):
                for _ in range(3):
                    run.sample_volumes(volumes, directory, directory)
        peer, logs = volumes["peer_instance"], volumes["peer_logs"]
        self.assertEqual((12, 10, 20, 3), (peer["initial_free_bytes"], peer["min_free_bytes"],
                                        peer["last_free_bytes"], peer["samples"]))
        self.assertEqual((14, 1, 2), (logs["min_free_bytes"], logs["errors"], logs["samples"]))
        self.assertNotIn("private", repr(volumes))

    def test_artemis_pressure_only_reports_known_codes_in_bounded_tail(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "artemis.log"
            self.assertIsNone(run.artemis_pressure(path))
            logger = b"WARN  [org.apache.activemq.artemis.core.server] "
            path.write_bytes(logger + b"AMQ222212: old event\n" + b"x" * (1024 * 1024) +
                             b"\n" + logger + b"AMQ222210: max disk usage\n" +
                             logger + b"AMQ222212: private address\n" +
                             logger + b"AMQ222212: private address\n" +
                             b"AMQ222210: unrelated\n")
            self.assertEqual(run.artemis_pressure(path),
                             {"truncated": True, "AMQ222210": 1, "AMQ222212": 2})

    def test_sampler_preserves_failure_exit_status(self):
        samples = []
        evidence = {}
        with patch.object(run.subprocess, "Popen") as popen:
            child = popen.return_value.__enter__.return_value
            child.wait.side_effect = [subprocess.TimeoutExpired("cmd", 5), 7]
            self.assertEqual(7, run.run_command(["cmd"], {}, lambda: samples.append(True), evidence))
            child.kill.assert_not_called()
        self.assertEqual([True], samples)
        self.assertIn("peer_clock", evidence)

    def test_clock_intervals_and_wall_anchor_are_bounded(self):
        clock = run.PeerClock()
        clock.tick(clock.started_us + 100_005)
        self.assertEqual([], clock.summary()["recent"])
        clock.tick(clock.started_us + 1_100_005)
        for _ in range(32):
            clock.tick(clock.previous_us + 150_000)
        report = clock.summary()
        self.assertEqual((34, 33), (report["samples"], report["delays"]))
        self.assertEqual({"at_unix_us": clock.wall_us + 1_100_005, "lag_us": 900_000},
                         report["slowest"])
        self.assertEqual(16, len(report["recent"]))
        self.assertEqual({"at_unix_us": clock.wall_us + 5_900_005, "lag_us": 50_000},
                         report["recent"][-1])

    def test_interruption_keeps_clock_evidence_and_kills_child(self):
        evidence = {}
        with patch.object(run.subprocess, "Popen") as popen:
            child = popen.return_value.__enter__.return_value
            child.wait.side_effect = KeyboardInterrupt()
            with self.assertRaises(KeyboardInterrupt):
                run.run_command(["private-command"], {}, lambda: None, evidence)
            child.kill.assert_called_once()
        self.assertIn("peer_clock", evidence)
        self.assertNotIn("private", repr(evidence))

    def test_clock_records_a_stall_at_shutdown_without_another_timer_tick(self):
        clock = run.PeerClock()
        stopped = run.threading.Event()
        stopped.set()
        with patch.object(run.time, "monotonic_ns", return_value=(clock.started_us + 850_000) * 1000):
            clock.collect(stopped)
        self.assertEqual(750_000, clock.summary()["slowest"]["lag_us"])


if __name__ == "__main__":
    unittest.main()
