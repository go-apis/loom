#!/bin/sh
# Run the dispatch, snapshot and timer benchmarks of two builds in rounds that
# take turns, so that what else the machine does falls on both.
# Usage: sh bench.sh OLD NEW OUTDIR ROUNDS
# OLD and NEW are directories with the test binaries of each source tree,
# root.test (go test -c .) and e2e.test (go test -c ./internal/e2e).
set -eu
old=$1 new=$2 out=$3 rounds=$4
mkdir -p "$out"
bench() { # build, its directory
	"$2/root.test" -test.run '^$' -test.benchtime 300x -test.bench '^BenchmarkCommandPathDispatch$/^(SQLite|PostgreSQL)$/^(Baseline|PII)$/^writers=(1|4)$'
	"$2/root.test" -test.run '^$' -test.benchtime 300x -test.bench '^BenchmarkSnapshotDispatch$'
	"$2/e2e.test" -test.run '^$' -test.benchtime 300x -test.bench '^BenchmarkPerfDispatch(One|ToALongStream)$'
	"$2/root.test" -test.run '^$' -test.benchtime 1x -test.bench '^BenchmarkTimers$'
}
round=0
while [ "$round" -lt "$rounds" ]; do
	if [ $((round % 2)) = 0 ]; then order="old new"; else order="new old"; fi
	for build in $order; do
		if [ "$build" = old ]; then bench old "$old"; else bench new "$new"; fi >> "$out/$build.txt"
	done
	round=$((round + 1))
	echo "round $round, load $(cut -d' ' -f1 /proc/loadavg)" | tee -a "$out/load.txt"
done
