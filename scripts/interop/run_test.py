"""python3 scripts/interop/run_test.py"""
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import run


class DiagnosticsTest(unittest.TestCase):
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
        with patch.object(run.subprocess, "Popen") as popen:
            child = popen.return_value.__enter__.return_value
            child.wait.side_effect = [subprocess.TimeoutExpired("cmd", 5), 7]
            self.assertEqual(7, run.run_command(["cmd"], {}, lambda: samples.append(True)))
            child.kill.assert_not_called()
        self.assertEqual([True], samples)


if __name__ == "__main__":
    unittest.main()
