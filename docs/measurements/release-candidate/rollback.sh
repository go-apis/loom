#!/bin/sh
# What becomes of a delivery that was settled before the checkpoint passed its event:
# in the next version of this Loom, and after a rollback to v0.223.0 and back. It fails
# at the first check that does not hold. testdata/settled has the service.
# Usage, from anywhere:
#   sh docs/measurements/release-candidate/rollback.sh OLD NEW DIR
# OLD and NEW are the two builds of testdata/settled (see README.md), and DIR an empty
# directory. PGHOST, PGPORT and PGUSER say where a disposable PostgreSQL is, on which
# this leaves the databases loom_rc_settled_*. CREATEDB is a command that takes a name.
set -eu
old=$1 new=$2 dir=$3
for part in upgrade rollback; do
	echo "== $part"
	db=loom_rc_settled_${part}_$$
	$CREATEDB "$db"
	pg="host=$PGHOST port=$PGPORT user=$PGUSER dbname=$db sslmode=disable"
	at=$dir/$part
	code=0
	"$new" settle "$at" "$pg" 2> "$at.err" || code=$?
	[ "$code" = 137 ] || { cat "$at.err"; echo "FAIL it ended with $code" >&2; exit 1; }
	echo "ok   this Loom was killed (exit $code) between the dead letter and the checkpoint"
	"$new" redrive "$at" "$pg"
	if [ $part = upgrade ]; then
		VERSION=2 "$new" serve "$at" "$pg" third
		"$new" check "$at" "$pg" 1
	else
		"$old" serve "$at" "$pg" third
		VERSION=2 "$new" serve "$at" "$pg" fourth
		"$new" check "$at" "$pg" 2
	fi
done
