#!/usr/bin/env bash
# The CodeQL gate: fail on any finding the triage record does not account for.
#
#   scripts/codeql-gate.sh <sarif-file>...
#
# Used by `make codeql` (scripts/security-scan.sh) and by the CodeQL workflow, so both judge a
# result the same way. The triage record is scripts/codeql-triage.tsv.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
triage="$here/codeql-triage.tsv"
[ $# -ge 1 ] || { echo "usage: codeql-gate.sh <sarif-file>..." >&2; exit 2; }

found=$(jq -r -s '
    [.[].runs[].results[]
     | [.ruleId, .locations[0].physicalLocation.artifactLocation.uri]]
    | group_by(.) | .[] | [.[0][0], .[0][1], length] | @tsv' "$@")
allowed=$(grep -v '^[[:space:]]*#' "$triage" | grep -v '^[[:space:]]*$' || true)

fail=0
while IFS=$'\t' read -r rule path count; do
    [ -n "$rule" ] || continue
    limit=$(awk -F'\t' -v r="$rule" -v p="$path" '$1 == r && $2 == p { print $3 }' <<<"$allowed")
    if [ -z "$limit" ]; then
        echo "codeql-gate: $rule  $path  ($count finding(s), not in the triage record)" >&2
        fail=1
    elif [ "$count" -gt "$limit" ]; then
        echo "codeql-gate: $rule  $path  ($count finding(s), the triage record allows $limit)" >&2
        fail=1
    fi
done <<<"$found"

while IFS=$'\t' read -r rule path limit; do
    [ -n "$rule" ] || continue
    if ! awk -F'\t' -v r="$rule" -v p="$path" '$1 == r && $2 == p { hit = 1 } END { exit !hit }' <<<"$found"; then
        echo "codeql-gate: the triage line for $rule in $path matches no finding; remove it" >&2
        fail=1
    fi
done <<<"$allowed"

if [ "$fail" -ne 0 ]; then
    echo "codeql-gate: FAILED" >&2
    exit 1
fi
triaged=$(grep -c . <<<"$allowed" || true)
echo "codeql-gate: clean ($triaged triaged line(s) in scripts/codeql-triage.tsv)"
