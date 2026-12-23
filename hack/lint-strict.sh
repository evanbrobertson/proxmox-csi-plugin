#!/usr/bin/env bash
# Runs the strict golangci-lint config and Tiger (NASA Power of Ten and TigerStyle rules).
#
#   hack/lint-strict.sh [packages]    exit 1 on a golangci-lint finding or a gated Tiger rule
#
# Tiger has no baseline and no way to turn one rule off. Its rules about comments, names and
# error text disagree with this code base, so only the rules in TIGER_GATE decide the result.
# The others are counted. TIGER_GATE=all gates on everything.
set -euo pipefail
cd "$(dirname "$0")/.."

TIGER=github.com/kapetan-io/tiger/cmd/tiger@v0.0.0-20261222092721-28dab8a16974
# E02 discarded error, S02 unbounded loop, S08 switch without default, C02 unowned goroutine, T02 map order
TIGER_GATE=${TIGER_GATE:-E02 S02 S08 C02 T02}
[ $# -gt 0 ] || set -- ./pkg/... ./cmd/...

rc=0
golangci-lint run -c .golangci.strict.yml --max-same-issues 0 --max-issues-per-linter 0 "$@" || rc=1

echo "== tiger"
# go run exits 1 for findings and for a crash alike, so the summary line tells them apart.
tiger_rc=0
out=$(go run "$TIGER" check "$@" 2>&1) || tiger_rc=$?
if [ "$tiger_rc" -gt 1 ] || { [ "$tiger_rc" -eq 1 ] && ! grep -q '^tiger: ' <<<"$out"; }; then
	echo "$out" >&2
	echo "tiger did not finish" >&2
	exit 2
fi

findings=$(grep -E '^[^ ]+:([0-9]+:[0-9]+:)? TS-' <<<"$out" || true)
if [ "$TIGER_GATE" = all ]; then pattern='TS-'; else pattern="TS-(${TIGER_GATE// /|}):"; fi
if grep -E " $pattern" <<<"$findings"; then rc=1; fi
echo "== tiger findings per rule"
sed -nE 's/^[^ ]+ (TS-[A-Z][0-9]+):.*/\1/p' <<<"$findings" | sort | uniq -c | sort -rn
exit $rc
