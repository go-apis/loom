#!/bin/sh
# Run BenchmarkWorkflowVersionUndeclared in v0.223.0 and in this checkout, in
# rounds that take turns, so that what else the machine does falls on both.
# Usage, from the repository root: sh docs/measurements/workflow-versions/bench.sh OUTDIR ROUNDS
# It needs the tag v0.223.0, and LOOM_TEST_PG. A round takes some 35 seconds.
set -eu
: "${LOOM_TEST_PG:?provide a disposable PostgreSQL test database}"
rounds=$2
mkdir -p "$1"
out=$(cd "$1" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/src"
git archive v0.223.0 | tar -x -C "$tmp/src"
cp workflow_version_bench_test.go "$tmp/src/"
(cd "$tmp/src" && go test -c -o "$tmp/old.test" .)
go test -c -o "$tmp/new.test" .
cd "$tmp"
round=0
while [ "$round" -lt "$rounds" ]; do
	if [ $((round % 2)) = 0 ]; then order="old new"; else order="new old"; fi
	for build in $order; do
		"./$build.test" -test.run '^$' -test.bench '^BenchmarkWorkflowVersionUndeclared$' -test.benchtime 200x >> "$out/$build.txt"
	done
	round=$((round + 1))
	echo "round $round, load $(cut -d' ' -f1 /proc/loadavg)" | tee -a "$out/load.txt"
done
