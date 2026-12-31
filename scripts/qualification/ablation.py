"""Prepare one disposable control checkout before compiling it in isolation."""

import argparse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
QUEUE = Path("apps/graviton_mq_runtime/lib/graviton_mq/runtime/amqp10/queue.ex")
# Each edit removes one grouped Manager path. The existing fallback flushes
# before processing that request. Leave operational status observations alone.
STRICT_ACK = (b"""  defp join_group({:pump_ack, watcher}, waiter, table),
    do: :ets.insert_new(table, {:ack, {watcher, waiter}})

""", b"")
STRICT_STATUS = (b"when kind in [:health, :observe, :pump_status]", b"when kind in [:health, :observe]")
EDITS = {
    "strict_status": (STRICT_STATUS,),
    "strict_ack": (STRICT_ACK,),
    "strict_barriers": (STRICT_STATUS, STRICT_ACK),
    # Only the consumer's optional claim reads the adaptive scheduling hint.
    # The queue still uses the same adaptive WAL policy and credit budgets.
    "no_followup": ((b"|> Map.put(:adaptive, adaptive?(state))", b"|> Map.put(:adaptive, false)"),),
    # Identical, independently compiled sources. Only the selected benchmark
    # option differs (admission policy or periodic status polling).
    "adaptive": (),
    "no_poll": (),
}


def sources(tree):
    patterns = ("VERSION", "mix.exs", "mix.lock", "build/**/*.exs", "config/**/*.exs",
                "apps/*/mix.exs", "apps/*/lib/**/*.ex", "apps/*/lib/**/*.exs")
    return {file.relative_to(tree) for pattern in patterns for file in tree.glob(pattern)}


def check(control, tree, *, prepare=False, root=ROOT):
    target = tree / QUEUE
    if tree.resolve() == root.resolve() or target.resolve() != tree.resolve() / QUEUE:
        raise ValueError("use a separate, non-symlinked control checkout")
    if target.samefile(root / QUEUE) or target.stat().st_nlink != 1:
        raise ValueError("control source must have its own copy")
    files = sources(root)
    if QUEUE not in files or sources(tree) != files:
        raise ValueError("mismatched control source file list")
    changed = (root / QUEUE).read_bytes()
    for before, after in EDITS[control]:
        if changed.count(before) != 1:
            raise ValueError(f"expected exactly one occurrence of each {control} edit in {QUEUE}")
        changed = changed.replace(before, after)
    for file in sorted(files):
        expected = changed if file == QUEUE and not prepare else (root / file).read_bytes()
        if (tree / file).read_bytes() != expected:
            raise ValueError(f"unexpected control source for {control}: {file}")
    if prepare and EDITS[control]:
        target.write_bytes(changed)
        check(control, tree, root=root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("control", choices=EDITS)
    parser.add_argument("checkout", type=Path)
    args = parser.parse_args()
    check(args.control, args.checkout, prepare=True)
    print(f"Prepared {args.control} in {args.checkout}")
