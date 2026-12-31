#!/usr/bin/env bash
# Linux. From the target checkout, use separate default _build directories
# and the same MIX_ENV (dev by default) for both versions. For example:
#   git worktree add --detach ../v0.4.0 v0.4.0
#   (cd ../v0.4.0 && mix deps.get && mix compile --force)
#   mix deps.get && mix compile --force
#   bash scripts/qualification/upgrade.sh ../v0.4.0
# Stores are temporary. Each stage boots a new BEAM with just one build.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)
source_root=$(cd "${1:?pass a compiled v0.4.0, v0.5.0, v0.5.1, v0.6.0, v0.7.0, v0.8.0, v0.9.0, v0.10.0, v0.11.0, v0.12.0, v0.13.0, v0.14.0, v0.15.0 or v0.16.0 checkout}" && pwd -P)
target=$(cat "$root/VERSION")
baseline=$(cat "$source_root/VERSION")
if [[ ! "$baseline" =~ ^0\.(4\.0|5\.[01]|6\.0|7\.0|8\.0|9\.0|10\.0|11\.0|12\.0|13\.0|14\.0|15\.0|16\.0)$ || "$target" == "$baseline" ]]; then
  echo "Expected v0.4.0, v0.5.0, v0.5.1, v0.6.0, v0.7.0, v0.8.0, v0.9.0, v0.10.0, v0.11.0, v0.12.0, v0.13.0, v0.14.0, v0.15.0 or v0.16.0 and a different target version" >&2
  exit 1
fi

store=$(mktemp -d "${TMPDIR:-/tmp}/graviton-upgrade.XXXXXXXX")
trap 'rm -rf -- "$store"' EXIT

stage() {
  local tree=$1 version=$2 action=$3
  local beams="$tree/_build/${MIX_ENV:-dev}/lib"
  [[ -d "$beams/graviton_mq/ebin" ]] || { echo "Compile $tree first" >&2; exit 1; }
  echo "Upgrade $action with v$version"
  timeout --kill-after=10s 90s elixir -pa "$beams/*/ebin" \
    "$root/scripts/qualification/upgrade.exs" "$action" "$store" "$version"
}

stage "$source_root" "$baseline" write
stage "$root" "$target" recover
stage "$root" "$target" verify
echo "v$baseline -> v$target upgrade and restart verified"
