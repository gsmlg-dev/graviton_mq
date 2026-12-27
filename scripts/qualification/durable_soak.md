# Single-node durable soak on a target volume

Use an isolated Linux host and a scratch directory on the filesystem being
qualified. Check the mount before starting. Use the same Linux ownership
mode as the intended deployment. Install the [peer prerequisites](../interop/README.md)
and the toolchain from `.tool-versions`, including `findmnt` from util-linux.
Build once, then leave the build and peer cache unchanged during each run.

```bash
mix deps.get
mix compile --warnings-as-errors
python3 scripts/interop/prepare.py --directory /tmp/graviton-peers
bash scripts/qualification/durable_soak.sh /tmp/graviton-peers /mnt/test/smoke 30
bash scripts/qualification/durable_soak.sh /tmp/graviton-peers /mnt/test/hour 3600
bash scripts/qualification/durable_soak.sh /tmp/graviton-peers /mnt/test/day
```

An existing output directory fails the run. The parent must already exist.
The optional duration is 5–86,400 seconds and defaults to 86,400. Allow
additional startup, drain and cleanup time. Each of the four roles targets
four 2,048-byte round trips per second. One request is outstanding per
role. MQTT alternates QoS 1 and 2. AMQP uses explicit settlement.
The harness checks payloads, sequence, resource bounds and health. Each
role must complete at least one round trip per second on average. The
wrapper also checks elapsed time, byte counts, cleanup and both WALs.
One MQTT session must survive the reopen. The AMQP queue must be empty.

Require both `peer-exit-code` and `exit-code` to contain zero. An interrupted
run or missing evidence is inconclusive. Keep `environment.txt`, the commit ID,
the disk model and relevant filesystem options with the run. Inspect
`soak/samples.jsonl`, `soak/summary.json` and `peers/evidence.json` for
progress and results. Keep `soak/stores` and raw logs local.
The stop and reopen are orderly. Power interruption, remote peer persistence
and performance under saturation need separate tests.
