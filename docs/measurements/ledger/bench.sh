#!/bin/sh
# Measure transfers against an aggregate of the same shape, and a service without a ledger before and after there were ledgers.
# Everything goes to standard output, with the load of the machine before and after each round. LOOM_TEST_PG names the PostgreSQL to use.
# Usage, from the repository root:
#   sh docs/measurements/ledger/bench.sh ledger ROUNDS [FILTER]
#   sh docs/measurements/ledger/bench.sh without ROUNDS [COMMIT]     COMMIT is the one before ledgers, cf79ada if it is not given
set -eu
what=$1 rounds=$2
load() { echo "# $1, $(date -u +%H:%M:%S) UTC, load $(cut -d' ' -f1-3 /proc/loadavg) on $(nproc) processors"; }
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
mkdir "$tmp/new"
go test -c -o "$tmp/new/root.test" .
case $what in
ledger)
	round=1
	while [ "$round" -le "$rounds" ]; do
		load "round $round begins"
		# The ledger and the aggregate take turns: they are the last part of each name.
		"$tmp/new/root.test" -test.run '^$' -test.benchtime 1000x -test.bench "${3:-^BenchmarkLedger}" | grep -E '^Benchmark|FAIL|_test.go'
		load "round $round ends"
		round=$((round + 1))
	done
	;;
without)
	go test -c -o "$tmp/new/e2e.test" ./internal/e2e
	mkdir "$tmp/tree" "$tmp/old"
	git archive "${3:-cf79ada}" | tar -x -C "$tmp/tree"
	(cd "$tmp/tree" && go test -c -o "$tmp/old/root.test" . && go test -c -o "$tmp/old/e2e.test" ./internal/e2e)
	bench() { # its name, its directory
		{
			"$2/root.test" -test.run '^$' -test.benchtime 3000x -test.bench '^BenchmarkCommandPathDispatch$/^(SQLite|PostgreSQL)$/^Baseline$/^writers=(1|4)$'
			"$2/e2e.test" -test.run '^$' -test.benchtime 3000x -test.bench '^BenchmarkPerfDispatchOne$'
		} | grep -E '^Benchmark|FAIL|_test.go' | sed "s/^/$1 /"
	}
	round=1
	while [ "$round" -le "$rounds" ]; do
		load "round $round begins"
		if [ $((round % 2)) = 1 ]; then bench old "$tmp/old"; bench new "$tmp/new"; else bench new "$tmp/new"; bench old "$tmp/old"; fi
		round=$((round + 1))
	done
	load "the end"
	;;
esac
