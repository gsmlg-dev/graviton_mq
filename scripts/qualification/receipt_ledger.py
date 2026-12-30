"""Read-only comparison of off-host publish and recovery ledgers. See receipt_ledger.md."""
import argparse
import hashlib
import json
import re
from pathlib import Path

TOKEN = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_./:-]{0,127}")
VERSION = re.compile(r"[0-9]{1,8}\.[0-9]{1,8}\.[0-9]{1,8}")
DIGEST = re.compile(r"[0-9a-f]{64}")
MAX_ATTEMPTS = 1_000_000


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate field")
    return result


def observations(path, identity, kind, limit):
    expected = dict(identity, kind=kind)
    fields = {"id", "sha256", "outcome"} if kind == "receipts" else {"id", "sha256"}
    digest = hashlib.sha256()

    with path.open("rb") as source:
        for number in range(limit + 2):
            line = source.readline(1025)
            where = f"{kind} line {number + 1}"
            require(len(line) <= 1024 and line.endswith(b"\n"), f"{where}: missing or torn")
            try:
                row = json.loads(line.decode("utf-8"), object_pairs_hook=unique)
            except (ValueError, RecursionError):
                raise ValueError(f"{where}: invalid JSON") from None
            require(type(row) is dict, f"{where}: expected object")
            if number == 0:
                require(row == expected, f"{kind}: header mismatch")
            elif "rows" in row:
                footer = {"rows": number - 1, "sha256": digest.hexdigest()}
                if kind == "deliveries":
                    require(row.get("drained") is True, "drain unverified")
                    footer["drained"] = True
                require(type(row["rows"]) is int and row == footer, f"{kind}: invalid footer")
                require(not source.read(1), f"{kind}: trailing data")
                return
            else:
                require(set(row) == fields and all(type(v) is str for v in row.values())
                        and TOKEN.fullmatch(row["id"]) and DIGEST.fullmatch(row["sha256"]),
                        f"{where}: invalid observation")
                yield row
            digest.update(line)
    raise ValueError(f"{kind}: too many rows")


def reconcile(receipts, deliveries, identity, attempts, confirmed):
    require(TOKEN.fullmatch(identity["run"]) and TOKEN.fullmatch(identity["stream"])
            and VERSION.fullmatch(identity["version"]) and identity["protocol"] in ("amqp10", "mqtt5"),
            "invalid run, stream, version or protocol")
    require(1 <= confirmed <= attempts <= MAX_ATTEMPTS, "invalid expected totals")
    expected = {}
    accepted = set()
    for row in observations(receipts, identity, "receipts", attempts):
        key = row["id"]
        require(key not in expected, "duplicate attempted ID")
        require(row["outcome"] in ("confirmed", "uncertain"), "invalid outcome")
        expected[key] = row["sha256"]
        if row["outcome"] == "confirmed":
            accepted.add(key)
    require(len(expected) == attempts and len(accepted) == confirmed, "publisher totals mismatch")

    recovered = set()
    duplicates = unexpected = mismatches = total = 0
    for row in observations(deliveries, identity, "deliveries", 2 * MAX_ATTEMPTS):
        total += 1
        key = row["id"]
        if key not in expected:
            unexpected += 1
        elif row["sha256"] != expected[key]:
            mismatches += 1
        elif key in recovered:
            duplicates += 1
        else:
            recovered.add(key)

    missing = len(accepted - recovered)
    uncertain_recovered = len(recovered - accepted)
    return dict(identity, status="failed" if missing or mismatches or unexpected else "matched",
                attempts=attempts, confirmed=confirmed, missing_confirmed=missing,
                uncertain_recovered=uncertain_recovered,
                uncertain_absent=attempts - confirmed - uncertain_recovered,
                deliveries=total, duplicates=duplicates, unexpected=unexpected,
                digest_mismatches=mismatches)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receipts", type=Path)
    parser.add_argument("deliveries", type=Path)
    for name in ("run", "stream", "version", "protocol"):
        parser.add_argument("--" + name, required=True)
    for name in ("attempts", "confirmed"):
        parser.add_argument("--" + name, type=int, required=True)
    args = parser.parse_args()
    identity = dict(run=args.run, stream=args.stream, version=args.version, protocol=args.protocol)
    try:
        result = reconcile(args.receipts, args.deliveries, identity, args.attempts, args.confirmed)
    except (OSError, ValueError) as exc:
        reason = "unreadable file" if isinstance(exc, OSError) else str(exc)
        print(json.dumps(dict(status="inconclusive", reason=reason)))
        return 2
    print(json.dumps(result, sort_keys=True))
    return 0 if result["status"] == "matched" else 1


if __name__ == "__main__":
    raise SystemExit(main())
