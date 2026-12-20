#!/bin/bash
# Export committed files only. Never copy credentials, data or Git history.
set -euo pipefail
cd "$(dirname "$0")/.."
name=${1:-}
if [[ ! $name =~ ^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$ ]]; then
  echo 'Usage: make new NAME=my-project' >&2
  exit 2
fi
target="../$name"
mkdir -- "$target"
git archive HEAD | tar -x -C "$target"
git -C "$target" init -q -b main
git -C "$target" add .
printf 'Ready in %s. Run make setup there, then make run.\n' "$target"
