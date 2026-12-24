#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
for phase in previous candidate rollback; do
  MIX_ENV=prod mix run scripts/check_guides.exs "$phase" "$work"
done
