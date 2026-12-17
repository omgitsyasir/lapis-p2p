#!/usr/bin/env bash
# Runs locally what CI runs (.github/workflows/ci.yml), plus the docs check
# (internal/docscheck runs in the normal test suite). -race only when cgo works.
# Quiet: one line per stage; full output in <log-dir>/verify-full.log, failures print the relevant tail.
# Usage: scripts/verify.sh [log-dir]   (verbose test logs go to <log-dir>, default .lapis)
set -uo pipefail
cd "$(dirname "$0")/.."
logs="${1:-.lapis}"
mkdir -p "$logs"
full="$logs/verify-full.log"
: > "$full"

fail() { # stage logfile
  echo "$1: FAILED (full log: $2)" >&2
  grep -E -- '--- FAIL|^FAIL|panic:' "$2" | head -50 >&2
  tail -n 30 "$2" >&2
  exit 1
}
# stage <name> <cmd...>: run quietly, append to full log
stage() {
  local name="$1"; shift
  local tmp="$logs/.stage.log"
  if "$@" > "$tmp" 2>&1; then cat "$tmp" >> "$full"; echo "$name: ok"
  else cat "$tmp" >> "$full"; fail "$name" "$tmp"; fi
}

gofmt_check() { local out; out="$(gofmt -l cmd pkg internal)"; if [ -n "$out" ]; then echo "$out"; echo "files need formatting"; return 1; fi; }
vet_all() {
  for tags in "" "mesh,proxy" "mesh,proxy,webrtc"; do
    GOOS=linux go vet -tags "$tags" ./... || return 1
    GOOS=windows go vet -tags "$tags" ./... || return 1
  done
}

stage gofmt gofmt_check
stage tidy go mod tidy -diff
stage vet vet_all
go test -count=1 -v ./... > "$logs/test.log" 2>&1 && { echo "test: ok"; cat "$logs/test.log" >> "$full"; } || { cat "$logs/test.log" >> "$full"; fail test "$logs/test.log"; }
go test -count=1 -v -tags mesh,proxy ./... > "$logs/test-mesh.log" 2>&1 && { echo "test (mesh,proxy): ok"; cat "$logs/test-mesh.log" >> "$full"; } || { cat "$logs/test-mesh.log" >> "$full"; fail "test (mesh,proxy)" "$logs/test-mesh.log"; }

# The declared minimum Go (go.mod), as CI's 1.26.x jobs. GOTOOLCHAIN downloads
# it on first use, so check that first to fail with a clear message.
min_toolchain() {
  GOTOOLCHAIN=go1.26.0 go version || {
    echo "the go1.26.0 toolchain is not available: run 'GOTOOLCHAIN=go1.26.0 go version' once with network access"
    return 1
  }
}
stage "go1.26.0 toolchain" min_toolchain
stage "test (go1.26.0)" env GOTOOLCHAIN=go1.26.0 go test -count=1 ./...
stage "test (go1.26.0, mesh,proxy)" env GOTOOLCHAIN=go1.26.0 go test -count=1 -tags mesh,proxy ./...

if [ "$(go env CGO_ENABLED)" = "1" ] && command -v "$(go env CC)" >/dev/null 2>&1; then
  stage race go test -count=1 -race -tags mesh,proxy ./...
else
  echo "race: skipped (no C compiler; CI runs it on Linux)"
fi

if scripts/check-test-names.sh "$logs/test.log" "$logs/test-mesh.log" > "$logs/.names.log" 2>&1; then
  cat "$logs/.names.log" >> "$full"; tail -n 3 "$logs/.names.log"
else
  cat "$logs/.names.log" >> "$full"; cat "$logs/.names.log" >&2; exit 1
fi
stage build scripts/build.sh

rm -f "$logs/.stage.log" "$logs/.names.log"
echo "verify: OK"
