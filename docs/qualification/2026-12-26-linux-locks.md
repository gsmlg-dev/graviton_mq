# Native Linux directory locks

This extends [ADR 0008](../adr/0008-local-durability-profiles.md) for
the local WAL and MQTT client checkpoint store. It changes neither file
format nor the synchronization boundary.

## Build and migrate

Linux durable builds need a C11 compiler (`CC`, default `cc`) and the
matching OTP headers (`ERTS_INCLUDE_DIR`, default `$ERL_ROOT/usr/include`).
The core Hex package ships the C source and Mix compiler. The shared
object is built under the application's `priv` directory and included in
Mix releases. In-memory operation can be built without these tools. An
absent or unloadable library fails durable opens with
`:native_lock_unavailable`. Rebuild core and restart the VM after installing
the build tools.

| `GRAVITON_MQ_LINUX_LOCK` | Required locks |
| --- | --- |
| Unset or `dual` | Exclusive nonblocking directory flock, then the existing device/inode abstract Unix socket |
| `flock` | The same directory flock alone |

Unknown modes, missing locks and permission errors stop the open. There is
no automatic fallback. New owners in either mode contend on the same
inode, including across path aliases and roles. During a rolling upgrade
keep `dual` and the same Linux network namespace as the old owners. Only
enable `flock` when all socket-only writers have been retired, including
standby and rollback instances. Before reverting to a socket-only release,
stop all flock-only owners. Never replace or rename a live directory or
its files. The advisory lock assumes cooperating writers on a local
filesystem with working directory sync.

The native calls use dirty I/O schedulers. The descriptor is opened with
`O_DIRECTORY | O_CLOEXEC`. An owner monitor releases it on process death
even when a copy of its handle survives. Only the owner can explicitly
close it. Linux releases the descriptor on VM death. No lock file or
external lock service is required.

## Reproduce

Run on a local Linux volume with util-linux `flock` installed for the
independent check. Choose an existing writable directory on that volume.

```sh
export TMPDIR=/path/on/volume
mix run --no-start scripts/qualification/native_locks.exs
GRAVITON_MQ_LINUX_LOCK=flock mix run --no-start scripts/qualification/native_locks.exs
```

On local ext4 with Elixir 1.18.4 and OTP 28.5.0.1 the explicit `flock`
probe passed. Independent BEAMs and util-linux verified cross-role
contention, alias paths and recovery of confirmed data after SIGKILL.
The probe also passed in a consumer built from unpacked core, client,
protocol and storage archives with local third-party dependencies.
A production Mix release loaded the library. The focused tests passed
across core locks (4), storage (86), MQTT Store and faults (21) and
release metadata (2).

The [0.5.0 Phase 4 probe](2026-12-26-phase4.md) adds a third owner
using the AMQP client checkpoint codec. Another VM contends on the original
and alias paths, terminates the writing VM after commit and reopens the
directory. An accepted operation remains accepted and the pending operation
is reported as unknown. The local ext4 flock run passed.

The local sandbox denied AF_UNIX with `EPERM`. Both default opens failed
without publishing data or retaining a flock. The subsequent [GitHub Linux checks](https://github.com/gsmlg-dev/graviton_mq/actions/runs/51946134320/job/160607424378)
on `78eb808` passed both the default dual mode and explicit flock, including
legacy socket contention, independent VM termination and confirmed WAL and
MQTT checkpoint readback. The installed consumer also passed the default
probe. The [tag run](https://github.com/gsmlg-dev/graviton_mq/actions/runs/51946853774)
passed as well. These tests cover process and VM failures. They do not
establish host power-loss or network filesystem guarantees.
