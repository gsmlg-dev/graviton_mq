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
and performance under saturation need separate tests. Use the
[receipt ledger](receipt_ledger.md) for a separate pre-drain fault trial.
It requires independent publisher and recovery evidence.

## Interpreting failures

Check both volumes before a run. The wrapper records mount information
for the evidence directory and the temporary peer instance. The local
WALs live under the evidence directory. Set `TMPDIR` to an executable
scratch volume with adequate free space if the temporary Artemis instance
needs a separate filesystem. This leaves the WAL location unchanged.

- `soak/samples.jsonl` records each successful observation, including
  `broker.status_us` for the two public status calls, BEAM run queue,
  one-minute system load, available memory and Linux I/O pressure
  (`some avg10`). Missing optional host measurements are null.
- A failed `soak/summary.json` reports `phase`, `error.source` and
  `error.reason`, plus the last completed sample (null before the first),
  WAL counters, host snapshot and broker supervisor liveness at failure.
  A live supervisor alone says nothing about its individual children.
  A supervisor exit observed during setup or traffic produces
  `broker/not_running`. The first failure survives a later cleanup failure.
- For `mqtt_status` and `amqp_status`, `timeout` identifies a broker or
  listener call timeout. A stopped or unavailable owner can return
  `not_running`. For `amqp_queue`, `unresponsive` means the queue did
  not supply a usable reply within the shared 750 ms budget.
  `unavailable` means the manager fenced the queue. Both fail the run
  immediately. The manager counters report pending requests and the
  cumulative fence count. The elapsed time covers the full public API call.
- `peers/evidence.json` contains `volumes.peer_instance` and
  `volumes.peer_logs`. Each records initial, minimum sampled and last
  free bytes, total bytes and sample/error counts. The wrapper samples
  before and after the command and every five seconds while it runs.
  Both volumes need at least two successful observations. For a direct
  `run.py` invocation, the peer logs can be on a different volume from
  the WALs.
- `artemis_pressure` counts Artemis disk threshold warnings (`AMQ222210`)
  and blocked production events (`AMQ222212`) from the last MiB of the
  log. `truncated` indicates omitted earlier output. A missing log fails
  the wrapper. A zero count cannot rule out a transient incident.
  Correlate these observations with client timeouts before attributing
  a failure to storage or scheduling. They never excuse a failed run.

The JSON artifacts omit raw errors, command arguments, queue addresses,
process IDs and raw peer logs. The local evidence directory still
contains potentially sensitive data. Run the diagnostic regressions
independently with `elixir scripts/interop/soak_diagnostics_test.exs`
and `python3 scripts/interop/run_test.py`.

## Correlating a missed deadline

The wrapper verifies timeline coverage after a successful soak. To check
the two JSON files from a direct invocation, pass their actual locations.
For a memory-only run append `--memory` to omit WAL checks.

```bash
python3 -B scripts/interop/check_timeline.py /tmp/durable-run/summary.json /tmp/durable-peers/evidence.json
```

Use `at_unix_us` to compare samples, `summary.json` timeline events and
the Python wrapper's `evidence.json` wakeups on the same host. Each
process samples the wall clock once and measures intervals using its
own monotonic clock. Large wall clock adjustments between process starts
can skew alignment. Events mark completion. Subtract `duration_us` to
estimate the start of an operation.

1. In `summary.timeline`, compare `status_count` and `status_max_us` with
   `status_unresponsive`, `status_unavailable` and `status_timeout`.
   `status_over_750ms` counts slow public AMQP calls, including a possible
   valid response observed after a scheduling pause. The broker verdict
   still decides the probe result. An unusable queue reply fails immediately
   even if the measured public call took less than 750 ms.
   The 0.14.0 checker requires a matching runtime query for each successful
   probe. Look at `manager_us`, `submission_us` and `collection_us` on the
   same `amqp_status` event. Compare `queue_wait_us` and `barrier_us` with
   `started` and `completed` to distinguish missing queue observations
   from slow replies. The [phase guide](../bench/diagnostics.md)
   explains the overlapping intervals and `wal_syncs` completion count.
2. Check `timeline.events` near `failed_at_unix_us`. A `queue_deadline`
   is a Manager request that reached classification. An unexecuted publish
   can be withdrawn at its own deadline (`publication_recalled`) or during
   fencing (`publication_abandoned`). A queue status miss alone establishes
   neither a five-second request timeout nor a lost confirmation.
3. Inspect `wal_sync` for AMQP (`mode=events`) and MQTT (`mode=opaque`).
   Compare `file_us`, `checkpoint_us`, `directory_us` and the separate
   pre-commit wait `wait_us` where present. The component times can omit
   other work such as checkpoint creation and rename. The timeline stays
   attached past `cleanup_started_at_unix_us` to catch late completions.
   A blocked operation may still be absent. The WAL counters used to
   qualify a successful run retain their original through-drain scope.
4. Compare BEAM `heartbeat_lag` with `peer_clock` in `peers/evidence.json`.
   Both sample every 100 ms. BEAM reports excess delay in `duration_us`,
   Python in `lag_us`. Add 100,000 µs to recover the wakeup interval.
   The Python timer runs in the wrapper process, independently of the VM
   and volume checks. Concurrent delays suggest investigating host or
   process scheduling. They cannot establish the cause of a slow write.

The VM keeps per-second peaks for the last 24 seconds, full-run maxima
and up to eight recent events per exception category. The wrapper retains
the slowest wakeup and the last 16 delays of at least 50 ms. Use the
counters for totals. The event list is a bounded sample. No observer
retries a failed operation or changes a deadline.
