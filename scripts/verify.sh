#!/usr/bin/env bash
# Runs locally what CI runs (.github/workflows/ci.yml), plus the docs check
# (internal/docscheck runs in the normal test suite). -race only when cgo works.
# Usage: scripts/verify.sh [log-dir]   (verbose test logs go to <log-dir>, default .lapis)
set -euo pipefail
cd "$(dirname "$0")/.."
logs="${1:-.lapis}"
mkdir -p "$logs"

echo "== gofmt (cmd pkg internal)"
out="$(gofmt -l cmd pkg internal)"
if [ -n "$out" ]; then echo "$out"; echo "gofmt: files need formatting" >&2; exit 1; fi

echo "== go mod tidy -diff"
go mod tidy -diff

echo "== go vet (tiers x linux/windows)"
for tags in "" "mesh,proxy" "mesh,proxy,webrtc"; do
  GOOS=linux go vet -tags "$tags" ./...
  GOOS=windows go vet -tags "$tags" ./...
done

echo "== go test (no tags)"
go test -count=1 -v ./... > "$logs/test.log" 2>&1 || { grep -E -- '^(--- FAIL|FAIL|panic)' "$logs/test.log" | head -50; echo "tests failed, see $logs/test.log" >&2; exit 1; }
echo "== go test (mesh,proxy)"
go test -count=1 -v -tags mesh,proxy ./... > "$logs/test-mesh.log" 2>&1 || { grep -E -- '^(--- FAIL|FAIL|panic)' "$logs/test-mesh.log" | head -50; echo "tests failed, see $logs/test-mesh.log" >&2; exit 1; }

if [ "$(go env CGO_ENABLED)" = "1" ] && command -v "$(go env CC)" >/dev/null 2>&1; then
  echo "== go test -race (mesh,proxy)"
  go test -count=1 -race -tags mesh,proxy ./...
else
  echo "== go test -race skipped (no C compiler; CI runs it on Linux)"
fi

echo "== new tests appear in go test -v output"
scripts/check-test-names.sh "$logs/test.log" "$logs/test-mesh.log"
echo "verify: OK"
