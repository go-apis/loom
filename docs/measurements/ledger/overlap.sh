#!/bin/sh
# Add ledgers to a service of v0.223.0 while that is at work, go back to it, and go back to a release that has the ledger. It fails at the first step
# that does not go as docs/measurements/ledger.md says.
# Usage: sh docs/measurements/ledger/overlap.sh OLD NEW DIR [sqlite] [postgres]
# OLD and NEW are the two builds of testdata/overlap, and DIR is an empty directory. With postgres, PG is the DSN of a disposable server without
# dbname. The database loom_overlap_* is left there.
set -eu
old=$1 new=$2 dir=$3
shift 3
payment=0b6f7c52-7e0e-4c4e-8a5b-1f1de1a55e01

for part in "$@"; do
	echo "== $part"
	case "$part" in
	sqlite) set -- -sqlite "$dir/loom.db" ;;
	postgres)
		db=loom_overlap_$$
		"$new" -mode createdb -pg "$PG dbname=postgres" "$db"
		set -- -pg "$PG dbname=$db"
		;;
	esac
	"$old" -mode migrate -release 7 "$@"
	if [ "$part" = postgres ]; then
		"$old" -mode serve -for 15s -release 7 "$@" & at_work=$!
		sleep 1
		"$new" -mode migrate -times 20 -release 8 "$@"
		"$new" -mode serve -for 3s -release 8 "$@"
		kill -0 "$at_work" || { echo "FAIL v0.223.0 was over before the others" >&2; exit 1; }
		wait "$at_work"
	else # it is for one process at a time
		"$old" -mode serve -for 2s -release 7 "$@"
		"$new" -mode migrate -times 20 -release 8 "$@"
		"$new" -mode serve -for 2s -release 8 "$@"
	fi
	echo "ok   now back, before the first transfer"
	"$old" -mode migrate -release 7 "$@"
	"$old" -mode start -release 7 "$@"
	"$old" -mode serve -for 2s -release 7 "$@"
	"$new" -mode pay -id "$payment" -release 8 "$@"
	code=0
	said=$("$old" -mode start -release 7 "$@") || code=$?
	echo "$said"
	[ "$code" = 3 ] || { echo "FAIL v0.223.0 started after the first transfer ($code)" >&2; exit 1; }
	case "$said" in *PayoutsPending*"Start release 8 or newer"*) ;; *) echo "FAIL the error does not name the event and the release" >&2; exit 1 ;; esac
	"$new" -mode migrate -release 9 "$@"
	"$new" -mode start -release 9 "$@"
	"$new" -mode settle -id "$payment" -release 9 "$@"
	echo "ok   now back to a release that has the ledger"
	"$new" -mode start -release 8 "$@"
	"$new" -mode serve -for 1s -release 8 "$@"
	"$new" -mode verify -id "$payment" -release 8 "$@"
done
