#!/usr/bin/env bash
# Copyright (C) 2026 The lapis-p2p Authors.
# SPDX-License-Identifier: MPL-2.0
#
# Build release binaries for every tier and target, plus SHA256SUMS.
#
#   scripts/build.sh                 # all tiers, all targets
#   scripts/build.sh core            # one tier
#   TARGETS="linux/amd64" scripts/build.sh core standard
#
# Tiers: core (no tags), standard (mesh,proxy), full (mesh,proxy,webrtc).
set -euo pipefail

cd "$(dirname "$0")/.."

VERSION=${VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo dev)}
COMMIT=${COMMIT:-$(git rev-parse HEAD 2>/dev/null || echo "")}
BUILD_DATE=${BUILD_DATE:-$(date -u +%Y-%m-%dT%H:%M:%SZ)}
OUT=${OUT:-dist}
TARGETS=${TARGETS:-"linux/amd64 linux/arm64 windows/amd64"}

declare -A TIER_NAME=([core]=lapis-p2p-core [standard]=lapis-p2p [full]=lapis-p2p-full)
declare -A TIER_TAGS=([core]="" [standard]="mesh,proxy" [full]="mesh,proxy,webrtc")

tiers=("$@")
[[ ${#tiers[@]} -eq 0 ]] && tiers=(core standard full)

pkg=github.com/omgitsyasir/lapis-p2p/pkg/version
ldflags="-s -w -X ${pkg}.Version=${VERSION} -X ${pkg}.Commit=${COMMIT} -X ${pkg}.BuildDate=${BUILD_DATE}"

mkdir -p "$OUT"
built=()
for tier in "${tiers[@]}"; do
  [[ -n ${TIER_NAME[$tier]+x} ]] || { echo "unknown tier: $tier" >&2; exit 2; }
  for target in $TARGETS; do
    os=${target%/*} arch=${target#*/}
    ext=""; [[ $os == windows ]] && ext=.exe
    out="$OUT/${TIER_NAME[$tier]}_${VERSION}_${os}_${arch}${ext}"
    echo "building $out (tags: ${TIER_TAGS[$tier]:-none})"
    CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -trimpath \
      -tags "${TIER_TAGS[$tier]}" -ldflags "$ldflags" -o "$out" ./cmd/lapis-p2p
    built+=("$(basename "$out")")
  done
done

# Checksums of exactly this run's binaries (dist/ may hold older builds).
sum=(sha256sum)
command -v sha256sum >/dev/null || sum=(shasum -a 256)
(cd "$OUT" && "${sum[@]}" "${built[@]}" > SHA256SUMS)
echo "done: $OUT/SHA256SUMS (${#built[@]} binaries)"
