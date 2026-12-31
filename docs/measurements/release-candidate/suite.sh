#!/bin/sh
# Run every test of ./... once, as `go test ./... -count=1` does, but with the
# two long packages in shards that run at the same time. It fails if a test
# fails, if a top-level test of those two packages gave no result, or if a
# top-level test takes more than twice as long as it may: 5 seconds, or its limit
# in slow-tests.txt. One that took more than that beside the others runs again on its own,
# and that time counts. Up to twice the limit is only a warning. With -race the times are not judged.
# Usage, from the repository root:
#   [LOOM_TEST_STORE=sqlite | WITHOUT_SQLITE=1] sh docs/measurements/release-candidate/suite.sh OUTDIR [-race]
#   sh docs/measurements/release-candidate/suite.sh --code-tree
# JOBS can name some of the shards, to spread them over calls with the same
# OUTDIR where -race on all at once is too much for the machine. The last call's
# counts are of all of them.
# WITHOUT_SQLITE=1 leaves out the subtests called sqlite, for a run on PostgreSQL
# beside one with LOOM_TEST_STORE=sqlite, which has them all. Alone it is no full
# run: docs/notes/test-suites.md.
# It stops before the first test if PostgreSQL has too few connections to spare
# for the shards. The run with LOOM_TEST_STORE=sqlite needs some too. A run holds
# what it needs until it ends, so a second one on the same server counts it.
# The job `again`, on its own, runs the listed tests that have not passed or been
# skipped, because a shard was cut off or they failed. It keeps the names of
# those that had failed in OUTDIR/failed-first. It has no more than three
# processes at once: first with those of the root package, then with one e2e test each.
set -eu
out=$1
race=${2:-}
# -race also has the compiler check unsafe pointers. The SQLite library, C
# translated to Go, spends most of the time in that. Races are found without it.
[ -z "$race" ] || race='-race -gcflags=all=-d=checkptr=0'
# The code that is tested: HEAD, and the tree of all files but prose and results,
# so that a run before the commit can be compared with the commit.
code_tree() {
	index=$(mktemp -u)
	GIT_INDEX_FILE=$index git read-tree HEAD
	GIT_INDEX_FILE=$index git add -A
	GIT_INDEX_FILE=$index git rm -rq --cached -- '*.md' 'docs/measurements/*/results/*'
	GIT_INDEX_FILE=$index git write-tree
	rm -f "$index"
}
if [ "$out" = --code-tree ]; then code_tree; exit; fi
: "${LOOM_TEST_PG:?provide an isolated PostgreSQL test database}"
jobs=${JOBS:-root-0 root-1 root-2 root-3 root-4 e2e-0 e2e-1 e2e-2 rest e2e-3 e2e-4}
skip=''
case "${WITHOUT_SQLITE:-}" in
'') ;;
1)
	[ "${LOOM_TEST_STORE:-}" != sqlite ] || { echo "WITHOUT_SQLITE=1 with LOOM_TEST_STORE=sqlite leaves nothing to test" >&2; exit 1; }
	skip='-skip=/^(?i:sqlite)$'
	;;
*) echo "WITHOUT_SQLITE is 1 or not set" >&2; exit 1 ;;
esac
module=$(go list -m)
limits=${0%/*}/slow-tests.txt
. "${0%/*}/times.sh"
unfinished() { # name of the list, import path
	jq -r --arg p "$2" 'select(.Package == $p and .Test != null and (.Test | contains("/") | not) and (.Action | IN("pass", "skip"))) | .Test' \
		"$out"/json/* | sort > "$out/done"
	sort "$out/$1.list" | comm -23 - "$out/done" > "$out/$1.again"
}
lanes() { # name of the list: how many of the three processes have a test
	awk 'END { print NR < 3 ? NR : 3 }' "$out/$1.again"
}
# The connections that the shards may open (docs/notes/test-suites.md). Which shard has
# the widest tests changes with the tests, so the numbers are in order: the first shard
# in JOBS, whichever it is, is allowed what the widest is, the next what the second is.
# Both stores together come to less than the 600 of the server that they run on. With
# -parallel it is the same on every machine. The processes of `again` have any of the
# tests, so each of them is allowed as many as the widest.
# e2e-3 and e2e-4 begin when the root shards are over, and have the connections of those.
if [ -z "${LOOM_SUITE_HOLDS:-}" ]; then
	if [ "${LOOM_TEST_STORE:-}" = sqlite ]; then
		root='47 25 25 25 25' e2e='38 25 25' late='53 20' rest=12
	else
		root='70 43 23 17 13' e2e='65 49 42' late='54 45' rest=20
	fi
	need=0 roots=0 later=0
	for job in $jobs; do
		case "$job" in
		root-*) roots=$((roots + ${root%% *})) && root=${root#* } ;;
		e2e-[34]) later=$((later + ${late%% *})) && late=${late#* } ;;
		e2e-*) need=$((need + ${e2e%% *})) && e2e=${e2e#* } ;;
		rest) need=$((need + rest)) ;;
		again)
			unfinished root "$module"
			unfinished e2e "$module/internal/e2e"
			first=$(($(lanes root) * ${root%% *})) then=$(($(lanes e2e) * ${e2e%% *}))
			need=$((need + (first > then ? first : then)))
			;;
		esac
	done
	need=$((need + (roots > later ? roots : later)))
	export LOOM_SUITE_HOLDS=$need
	exec go run ./internal/e2e/pgroom "$need" sh "$0" "$@"
fi
mkdir -p "$out/json"
for job in $jobs; do rm -f "$out/json/$job" "$out/times/$job"; done
code="$(git rev-parse HEAD), code tree $(code_tree)"
[ "$(ls "$out/json" | wc -l)" = 0 ] || [ "$(cat "$out/commit")" = "$code" ] || { echo "the code differs from that of the other shards" >&2; exit 1; }
echo "$code" | tee "$out/commit"
go build $race -o /dev/null ./...

# The slowest tests of the root package are dealt out first, back and forth, so that
# no shard gets several of them by chance. All others follow in turn.
slow='TestALetterKeepsTheVersionOfItsDelivery TestWorkflowVersionsCountsOldLetters TestTimersAndStepsShareThePool
	TestDismissRacesARedrive TestWorkflowVersionLegacyDelivery TestResourceDueQueryPlan TestWorkflowVersionDeliveryKeepsItsVersion
	TestResourceLaunchClaims TestTimerPollsReadNoBacklogAgain TestTwoLettersOfADeliveryMakeOneCall TestLedgerCrash'
# The same for e2e.
slow_e2e='TestLedgerVerify TestAHeldResourceWithoutALoopIsReported TestAHeldResourceWithALoopRaisesNoAlarm TestLedgerPost TestLedgerTotals
	TestDeleteStreamBeforeTheResourceMigration TestLedgerSteps TestACrashDuringStartWaitsForItsClaim TestARenamedDriverIsNotSilent TestLedgerGateway'
deal() { # list, number of shards, shard
	awk -v n="$2" -v i="$3" -v slow="$(case "$1" in */e2e.list) echo $slow_e2e ;; *) echo $slow ;; esac)" '
		BEGIN { for (k = split(slow, names, " "); k > 0; k--) { at = (k - 1) % n; shard[names[k]] = int((k - 1) / n) % 2 ? n - 1 - at : at } }
		($1 in shard ? shard[$1] : ++others % n) == i' "$1"
}
pids='' failed=0
finish() { # what runs now
	for pid in $pids; do wait "$pid" || failed=1; done
	pids=''
}
gotest() { # name, then the arguments of go test
	name=$1
	shift
	go test -json $race -count=1 -timeout=9m -parallel=8 $skip "$@" > "$out/json/$name" 2> "$out/$name.err"
}
run() { # the same, beside the others
	gotest "$@" &
	pids="$pids $!"
}
shard() { # name, package, number of shards
	i=${1##*-}
	list=$out/${1%-*}.list
	go test $race -list . "$2" | grep -E '^(Test|Fuzz|Example)' > "$list"
	run "$1" -run "^($(deal "$list" "$3" "$i" | paste -sd '|' -))\$" "$2"
}
forget() { # the results of the tests in the list
	jq -r --arg p "$2" 'select(.Package == $p and .Test != null and .Action == "fail") | .Test' "$out"/json/* >> "$out/failed-first"
	for file in "$out"/json/*; do
		jq -c --arg p "$2" --rawfile a "$out/$1.again" '($a | split("\n")) as $again |
			select(.Package != $p or (.Test != null and ((.Test | split("/")[0]) as $t | $again | index($t) | not)))' "$file" > "$out/kept"
		mv "$out/kept" "$file"
	done
}
one_by_one() {
	bad=0
	for test in "$@"; do gotest "again-$test" -parallel=6 -run "^$test\$" ./internal/e2e || bad=1; done
	return $bad
}
again() {
	forget root "$module"
	forget e2e "$module/internal/e2e"
	for i in 0 1 2; do
		tests=$(awk -v i="$i" 'NR % 3 == i' "$out/root.again" | paste -sd '|' -)
		[ -z "$tests" ] || run "again-root-$i" -run "^($tests)\$" .
	done
	finish
	for i in 0 1 2; do
		tests=$(awk -v i="$i" 'NR % 3 == i' "$out/e2e.again")
		[ -z "$tests" ] || { one_by_one $tests & pids="$pids $!"; }
	done
}
later='' roots=''
for job in $jobs; do
	case "$job" in
	again) again ;;
	root-[0-4]) shard "$job" . 5 && roots="$roots $!" ;;
	e2e-[0-2]) shard "$job" ./internal/e2e 5 ;;
	e2e-[34]) later="$later $job" ;;
	rest) run rest $(go list ./... | grep -vxF -e "$module" -e "$module/internal/e2e") ;;
	*) echo "no job $job" >&2; exit 1 ;;
	esac
done
others=$pids pids=$roots
for pid in $roots; do others=$(echo " $others " | sed "s/ $pid / /"); done
[ -z "$later" ] || finish
pids="$pids $others"
for job in $later; do shard "$job" ./internal/e2e 5; done
finish

cat "$out"/json/* > "$out/all.json"
cat "$out"/*.list | sort > "$out/listed"
jq -r --arg m "$module" 'select((.Package == $m or .Package == $m + "/internal/e2e") and .Test != null and (.Test | contains("/") | not)
	and (.Action | IN("pass", "fail", "skip"))) | .Test' "$out/all.json" | sort > "$out/ran"
diff "$out/listed" "$out/ran" || { echo "not every listed test gave one result" >&2; failed=1; }
jq -rs 'def n(f): map(select(f)) | length;
	map(select(.Action | IN("pass", "fail", "skip"))) |
	(map(select(.Test == null)) | group_by(.Package) | map({fail: any(.Action == "fail"), none: all(.Action == "skip")})) as $p |
	map(select(.Test != null)) as $t | ($t | map(select(.Test | contains("/") | not))) as $top |
	"packages with tests \($p | map(select(.none | not)) | length), failed \($p | map(select(.fail)) | length)",
	"tests: \($top | length) run, \($top | n(.Action == "pass")) passed, \($top | n(.Action == "fail")) failed, \($top | n(.Action == "skip")) skipped",
	"with subtests: \($t | length) run, \($t | n(.Action == "pass")) passed, \($t | n(.Action == "fail")) failed, \($t | n(.Action == "skip")) skipped",
	($t | map(select(.Action != "pass") | "\(.Action) \(.Package) \(.Test)") | sort[])' "$out/all.json"
if [ -z "$race" ]; then
	for job in $jobs; do
		case "$job" in
		again)
			set -- "$out"/json/again-*
			[ ! -e "$1" ] || judge again "$@"
			;;
		*) judge "$job" "$out/json/$job" ;;
		esac
	done
	verdicts || failed=1
fi
exit $failed
