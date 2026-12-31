#!/bin/sh
# Do two runs of suite.sh, one of them with WITHOUT_SQLITE=1, together pass every
# test and subtest that a full run on PostgreSQL passes? It compares their names,
# and fails if one is missing.
# Usage: sh compare.sh FULL WITHOUT_SQLITE SQLITE [RENAMED]
# Each is an OUTDIR of suite.sh. RENAMED is a file for sed -E with what tests of an
# older full run are called now.
set -eu
[ $# -ge 3 ] || { echo "usage: compare.sh FULL WITHOUT_SQLITE SQLITE [RENAMED]" >&2; exit 2; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
passed() { jq -r 'select(.Test != null and .Action == "pass") | .Package + " " + .Test' "$@" | LC_ALL=C sort -u; }
passed "$1"/json/* > "$work/full"
passed "$2"/json/* > "$work/without"
passed "$3"/json/* > "$work/sqlite"
[ -s "$work/full" ] && [ -s "$work/without" ] && [ -s "$work/sqlite" ] || { echo "a run has no result" >&2; exit 2; }
echo "full:           $(wc -l < "$work/full") passed, $(cat "$1/commit")"
echo "WITHOUT_SQLITE: $(wc -l < "$work/without") passed, $(cat "$2/commit")"
echo "sqlite:         $(wc -l < "$work/sqlite") passed, $(cat "$3/commit")"
if [ $# -gt 3 ]; then sed -E -f "$4" "$work/full" | LC_ALL=C sort -u > "$work/now" && mv "$work/now" "$work/full"; fi
LC_ALL=C sort -u "$work/without" "$work/sqlite" > "$work/both"
LC_ALL=C comm -23 "$work/full" "$work/both" > "$work/missing"
LC_ALL=C comm -13 "$work/full" "$work/both" > "$work/more"
echo "passed by the two together: $(wc -l < "$work/both")"
echo "passed by both of the two:  $(LC_ALL=C comm -12 "$work/without" "$work/sqlite" | wc -l)"
echo "only by the two: $(wc -l < "$work/more")"
sed 's/^/  /' "$work/more"
echo "missing from the two: $(wc -l < "$work/missing")"
sed 's/^/  /' "$work/missing"
[ ! -s "$work/missing" ]
