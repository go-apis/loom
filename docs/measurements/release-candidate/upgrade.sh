#!/bin/sh
# Take databases made by v0.223.0 to the release candidate, and run both builds
# on one PostgreSQL database at the same time. It fails at the first check that
# does not hold. testdata/compat has the service and the checks.
# Usage, from the repository root:
#   sh docs/measurements/release-candidate/upgrade.sh OLD NEW DIR [sqlite] [postgres] [together]
# OLD and NEW are the two builds of testdata/compat (see README.md), and DIR an
# empty directory. PGHOST, PGPORT and PGUSER say where a disposable PostgreSQL is.
set -eu
old=$1 new=$2 dir=$3
shift 3

upgrade() { # name, then the store's flags
	at=$dir/$1
	shift
	mkdir "$at"
	code=0
	"$old" -mode seed -dir "$at" "$@" 2> "$at/seed.err" || code=$?
	[ "$code" = 137 ] || { echo "FAIL seeding ended with $code" >&2; exit 1; }
	echo "ok   v0.223.0 seeded the store and was killed (exit $code) while it fired a timer"
	"$old" -mode dump -dir "$at" "$@" > "$at/before"
	"$new" -mode migrate -dir "$at" "$@"
	"$new" -mode dump -dir "$at" "$@" "$at/before" > "$at/after"
	cmp "$at/before" "$at/after"
	jq -r '"ok   Migrate changed no value in \(length) tables of \(map(.Rows) | add) rows: \(map(select(.Rows > 0) | "\(.Name) \(.Rows)") | join(", "))"' "$at/before"
	"$new" -mode upgrade -dir "$at" "$@"
}

for part in "$@"; do
	db=loom_rc_${part}_$$
	pg="host=$PGHOST port=$PGPORT user=$PGUSER dbname=$db sslmode=disable"
	echo "== $part"
	case "$part" in
	sqlite) upgrade sqlite -sqlite "$dir/loom.db" ;;
	postgres)
		"$new" -mode createdb -pg "host=$PGHOST port=$PGPORT user=$PGUSER dbname=postgres sslmode=disable" "$db"
		upgrade postgres -pg "$pg"
		;;
	together)
		"$new" -mode createdb -pg "host=$PGHOST port=$PGPORT user=$PGUSER dbname=postgres sslmode=disable" "$db"
		at=$dir/together
		mkdir "$at"
		"$old" -mode migrate -dir "$at" -pg "$pg"
		"$old" -mode serve -gen 1 -for 75s -dir "$at" -pg "$pg" & first=$!
		sleep 5
		"$new" -mode migrate -times 1 -dir "$at" -pg "$pg"
		echo "ok   under a running v0.223.0; now each build's Migrate 20 times, to compare"
		"$old" -mode migrate -times 20 -dir "$at" -pg "$pg"
		"$new" -mode migrate -times 20 -dir "$at" -pg "$pg"
		"$new" -mode serve -gen 2 -for 18s -dir "$at" -pg "$pg" & second=$!
		wait "$second"
		echo "ok   the candidate served beside it and left, as in a rollback"
		wait "$first"
		echo "ok   v0.223.0 went on alone and stopped"
		"$old" -mode check -dir "$at" -pg "$pg"
		"$new" -mode check -dir "$at" -pg "$pg"
		;;
	esac
done
