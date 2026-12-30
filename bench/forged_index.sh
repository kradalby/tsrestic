#!/usr/bin/env bash
# Can a client that may only add files make a prune delete good packs?
# usage: forged_index.sh <restic checkout> <runs>
set -euo pipefail
src=$(realpath "$1") runs=$2
here=$(dirname "$(realpath "$0")")
bin=$(mktemp -d)
trap 'rm -rf "$src/internal/repository/zz_forge_test.go" "$bin"' EXIT
cp "$here/forged_index_test.go" "$src/internal/repository/zz_forge_test.go"
(cd "$src" && go test -c -tags forge -o "$bin/forge" ./internal/repository)
cd "$here/.."
FORGE_BIN=$bin/forge go test -v -count "$runs" -timeout 1h -run '^TestForged(Index|ID)$' ./serve
