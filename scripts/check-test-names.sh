#!/usr/bin/env bash
# Every Test function added relative to the base ref (default origin/dev, or
# BASE env) must appear as "--- PASS: <name>" in at least one given go test -v
# log. Catches tests skipped by build tags or never run.
set -euo pipefail
cd "$(dirname "$0")/.."
base="${BASE:-origin/dev}"
names="$( { git diff "$base" -U0 -- '*_test.go'; git ls-files --others --exclude-standard -- '*_test.go' | xargs -r cat | sed 's/^/+/'; } \
  | grep -E '^\+func Test[A-Za-z0-9_]+\(t \*testing\.T\)' | sed -E 's/^\+func (Test[A-Za-z0-9_]+).*/\1/' | sort -u || true)"
[ -z "$names" ] && { echo "no new tests"; exit 0; }
missing=0
for n in $names; do
  if ! cat "$@" | grep -qE -- "--- PASS: $n( |$)"; then echo "new test did not PASS in any log: $n" >&2; missing=1; fi
done
[ $missing -eq 0 ] && echo "$(echo "$names" | wc -l) new test(s) passed by name"
exit $missing
