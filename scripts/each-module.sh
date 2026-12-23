#!/usr/bin/env bash
# Runs a command in every Go module of the repo: the core module, then each satellite.
#
#   scripts/each-module.sh go test ./...
#
# A satellite module is any top-level folder with a go.mod. The run stops at the first failure.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
mods=(.)
for f in */go.mod; do
  [ -e "$f" ] && mods+=("$(dirname "$f")")
done
for m in "${mods[@]}"; do
  echo "== $m: $*"
  (cd "$m" && "$@")
done
