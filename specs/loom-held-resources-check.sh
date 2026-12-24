#!/bin/sh
# Run named Go tests for the Harn template. A + prefix requires both stores.
# Usage: sh specs/loom-held-resources-check.sh 'TestOne +TestTwo' ./pkg ...
set -eu
required=$1
shift
pattern=''
for name in $required; do
    case "$name" in
        +*) : "${LOOM_TEST_PG:?provide an isolated PostgreSQL test database}" ;;
    esac
    pattern="${pattern:+$pattern|}${name#+}"
done
: "${pattern:?missing test names}"
report=$(mktemp)
trap 'rm -f "$report"' EXIT
if ! go test -json -race -count="${RESOURCE_TEST_COUNT:-1}" -timeout=12m -run "^($pattern)\$" "$@" > "$report"; then
    tail -n 80 "$report" >&2
    exit 1
fi
jq -es --arg names "$required" --argjson count "${RESOURCE_TEST_COUNT:-1}" '
    [.[] | select(.Test != null)] as $events |
    [$events[] | select(.Action == "skip") | .Test] as $skips |
    [$events[] | select(.Action == "pass") | .Test] as $passed |
    [$names | split(" ")[] | if startswith("+") then
        .[1:] as $t | $t, ($t + "/postgres"), ($t + "/sqlite") else . end |
        . as $test | select(([$passed[] | select(. == $test)] | length) < $count)] as $missing |
    if ($missing + $skips | length) > 0 then
        error("missing or incomplete: \($missing); skipped: \($skips)")
    else "Verified \($names) (count=\($count))" end
' "$report"
