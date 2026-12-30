"""Prepare one disposable control checkout before compiling it in isolation."""

import argparse
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RUNTIME = "apps/graviton_mq_runtime/lib/graviton_mq/runtime/amqp10/"
# Keep the adaptive eligibility check, the queue pressure budget and the
# compaction path intact. Only the variant named on the command line changes.
EDITS = {
    "no_wait": (
        RUNTIME + "queue.ex",
        b"Process.send_after(self(), {:flush_group, state.group_marker}, 1)",
        b"send(self(), {:flush_group, state.group_marker})",
    ),
    "no_credit_limit": (
        RUNTIME + "publication_credit.ex",
        b"max(4, @ready_per_consumer * consumers - status.ready)",
        b"ceiling",
    ),
    "no_coalescing": (
        "apps/graviton_mq_storage/lib/graviton_mq/storage/wal.ex",
        b"(stage == :append_write and count == 1 and not is_nil(state.fault))",
        b"(stage == :append_write and count == 1)",
    ),
}


def sources(tree):
    patterns = ("VERSION", "mix.exs", "mix.lock", "build/**/*.exs", "config/**/*.exs",
                "apps/*/mix.exs", "apps/*/lib/**/*.ex", "apps/*/lib/**/*.exs")
    return {file.relative_to(tree) for pattern in patterns for file in tree.glob(pattern)}


def check(control, tree, *, prepare=False, root=ROOT):
    path, before, after = EDITS[control]
    target = tree / path
    if tree.resolve() == root.resolve() or target.resolve() != tree.resolve() / path:
        raise ValueError("use a separate, non-symlinked control checkout")
    if target.samefile(root / path) or target.stat().st_nlink != 1:
        raise ValueError("control source must have its own copy")
    files = sources(root)
    if Path(path) not in files or sources(tree) != files:
        raise ValueError("mismatched control source file list")
    original = (root / path).read_bytes()
    if original.count(before) != 1:
        raise ValueError(f"expected exactly one {control} edit in {path}")
    changed = original.replace(before, after)
    for file in sorted(files):
        expected = changed if file == Path(path) and not prepare else (root / file).read_bytes()
        if (tree / file).read_bytes() != expected:
            raise ValueError(f"unexpected control source for {control}: {file}")
    if prepare:
        target.write_bytes(changed)
        check(control, tree, root=root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("control", choices=EDITS)
    parser.add_argument("checkout", type=Path)
    args = parser.parse_args()
    check(args.control, args.checkout, prepare=True)
    print(f"Prepared {args.control} in {args.checkout / EDITS[args.control][0]}")
