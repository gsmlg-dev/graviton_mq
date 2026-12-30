import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from receipt_ledger import reconcile


def line(row):
    return json.dumps(row).encode() + b"\n"


def item(key):
    return dict(id=key, sha256=hashlib.sha256(key.encode()).hexdigest())


class ReceiptLedgerTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.receipts, self.deliveries = (Path(temp.name) / k for k in ("receipts", "deliveries"))
        self.identity = dict(run="r1", version="0.12.0", protocol="amqp10", stream="test/one")
        self.attempts = [dict(item(k), outcome="confirmed" if k in "ab" else "uncertain")
                         for k in "abcd"]
        self.write(self.receipts, self.attempts)
        self.write(self.deliveries, [item(k) for k in "baca"])

    def write(self, path, rows, **footer):
        body = line(dict(self.identity, kind=path.name)) + b"".join(map(line, rows))
        end = dict(rows=len(rows), sha256=hashlib.sha256(body).hexdigest())
        if path == self.deliveries:
            end["drained"] = True
        path.write_bytes(body + line(dict(end, **footer)))

    def check(self, attempts=4, confirmed=2, **changes):
        return reconcile(self.receipts, self.deliveries, dict(self.identity, **changes),
                         attempts, confirmed)

    def test_reordered_redelivery_and_both_uncertain_outcomes(self):
        self.assertEqual(self.check(), dict(self.identity, status="matched", attempts=4,
            confirmed=2, missing_confirmed=0, uncertain_recovered=1, uncertain_absent=1,
            deliveries=4, duplicates=1, unexpected=0, digest_mismatches=0))

    def test_missing_cannot_be_hidden_by_a_duplicate_or_unconfirmed_id(self):
        self.write(self.deliveries, [item(k) for k in "aacd"])
        self.assertEqual(self.check()["missing_confirmed"], 1)
        self.assertEqual(self.check()["status"], "failed")
        self.write(self.deliveries, [])
        self.assertEqual(self.check()["missing_confirmed"], 2)

    def test_unexpected_or_mismatched_delivery_fails_even_after_good_copy(self):
        for bad, field in [(item("other"), "unexpected"), (dict(item("a"), id="b"), "digest_mismatches"),
                           (dict(item("a"), id="c"), "digest_mismatches")]:
            self.write(self.deliveries, [item("a"), item("b"), bad])
            self.assertEqual(self.check()[field], 1)
            self.assertEqual(self.check()["status"], "failed")

    def test_identity_and_independent_totals_required(self):
        for field, value in dict(run="alt", version="0.11.0", protocol="mqtt5", stream="other",
                                 confirmed=1, attempts=5).items():
            with self.assertRaises(ValueError):
                self.check(**{field: value})
        self.write(self.receipts, [dict(row, outcome="uncertain") for row in self.attempts])
        with self.assertRaises(ValueError):
            self.check(confirmed=0)

    def test_ambiguous_receipts_are_inconclusive(self):
        for change in (dict(id="b"), dict(outcome="sent"), dict(id="x"*129),
                       dict(sha256="x"*64), dict(id=1), dict(extra="field")):
            self.write(self.receipts, [dict(self.attempts[0], **change)] + self.attempts[1:])
            with self.assertRaises(ValueError):
                self.check()

    def test_unsealed_or_bad_inputs_are_inconclusive(self):
        for path in (self.receipts, self.deliveries):
            raw = path.read_bytes()
            for broken in (b"", raw[:-1], b"".join(raw.splitlines(True)[:-1]), raw+b"\n",
                           raw.replace(b'"a"', b'"z"'), raw.replace(b'"id":', b'"id":"a","id":'),
                           b" "*1025 + raw, b"\xff"+raw):
                path.write_bytes(broken)
                with self.assertRaises(ValueError):
                    self.check()
            path.write_bytes(raw)
        for flag in (False, 1):
            self.write(self.deliveries, [item("a"), item("b")], drained=flag)
            with self.assertRaises(ValueError):
                self.check()

    def test_cli_exit_codes_and_mqtt_identity(self):
        self.identity["protocol"] = "mqtt5"
        self.write(self.receipts, self.attempts)
        for rows, status, code in [("ab", "matched", 0), ("a", "failed", 1), (None, "inconclusive", 2)]:
            if rows:
                self.write(self.deliveries, [item(k) for k in rows])
            else:
                self.deliveries.unlink()
            args = [sys.executable, "-B", Path(__file__).with_name("receipt_ledger.py"),
                    self.receipts, self.deliveries, "--attempts", "4", "--confirmed", "2"]
            for k, v in self.identity.items():
                args.extend(["--"+k, v])
            result = subprocess.run(args, capture_output=True, text=True)
            self.assertEqual(result.returncode, code, result.stderr)
            self.assertEqual(json.loads(result.stdout)["status"], status)


if __name__ == "__main__":
    unittest.main()
