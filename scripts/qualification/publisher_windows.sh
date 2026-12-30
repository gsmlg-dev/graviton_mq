#!/usr/bin/env bash
# Linux, two separately compiled release or ablation checkouts. See scripts/bench/README.md.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
data=$(mktemp -d "${TMPDIR:-/tmp}/graviton-credit.XXXXXXXX")
trap 'rm -rf -- "$data"' EXIT
findmnt --target "$data" --noheadings --output FSTYPE,VFS-OPTIONS
elixir --version
python3 -B "$root/scripts/qualification/publisher_windows.py" "$data" "$@"
