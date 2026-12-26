#!/bin/sh
# Run every test of ./... once, as `go test ./... -count=1` does, but with the
# two long packages in shards that run at the same time. It fails if a test
# fails, or if a top-level test of those two packages gave no result.
# Usage, from the repository root:
#   [LOOM_TEST_STORE=sqlite] sh docs/measurements/release-candidate/suite.sh OUTDIR [-race]
#   sh docs/measurements/release-candidate/suite.sh --code-tree
# JOBS can name some of the shards, to spread them over calls with the same
# OUTDIR where -race on all at once is too much for the machine. The last call's
# counts are of all of them. A shard may open some 20 connections.
# The job `again`, on its own, runs the listed tests that have not passed or been
# skipped, because a shard was cut off or they failed. It keeps the names of
# those that had failed in OUTDIR/failed-first.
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
jobs=${JOBS:-root-0 root-1 root-2 root-3 root-4 e2e-0 e2e-1 e2e-2 rest}
mkdir -p "$out/json"
for job in $jobs; do rm -f "$out/json/$job"; done
code="$(git rev-parse HEAD), code tree $(code_tree)"
[ "$(ls "$out/json" | wc -l)" = 0 ] || [ "$(cat "$out/commit")" = "$code" ] || { echo "the code differs from that of the other shards" >&2; exit 1; }
echo "$code" | tee "$out/commit"
go build $race -o /dev/null ./...
module=$(go list -m)

pids=''
run() { # name, then the arguments of go test
	name=$1
	shift
	go test -json $race -count=1 -timeout=9m "$@" > "$out/json/$name" 2> "$out/$name.err" &
	pids="$pids $!"
}
shard() { # name, package, number of shards
	i=${1##*-}
	list=$out/${1%-*}.list
	go test $race -list . "$2" | grep -E '^(Test|Fuzz|Example)' > "$list"
	run "$1" -run "^($(awk -v n="$3" -v i="$i" 'NR % n == i' "$list" | paste -sd '|' -))\$" "$2"
}
unfinished() { # name of the list, import path
	jq -r --arg p "$2" 'select(.Package == $p and .Test != null and (.Test | contains("/") | not) and (.Action | IN("pass", "skip"))) | .Test' \
		"$out"/json/* | sort > "$out/done"
	sort "$out/$1.list" | comm -23 - "$out/done" > "$out/$1.again"
	jq -r --arg p "$2" 'select(.Package == $p and .Test != null and .Action == "fail") | .Test' "$out"/json/* >> "$out/failed-first"
	for file in "$out"/json/*; do
		jq -c --arg p "$2" --rawfile a "$out/$1.again" '($a | split("\n")) as $again |
			select(.Package != $p or (.Test != null and ((.Test | split("/")[0]) as $t | $again | index($t) | not)))' "$file" > "$out/kept"
		mv "$out/kept" "$file"
	done
}
again() {
	unfinished root "$module"
	unfinished e2e "$module/internal/e2e"
	for i in 0 1 2; do
		tests=$(awk -v i="$i" 'NR % 3 == i' "$out/root.again" | paste -sd '|' -)
		[ -z "$tests" ] || run "again-root-$i" -run "^($tests)\$" .
	done
	for test in $(cat "$out/e2e.again"); do run "again-$test" -parallel=6 -run "^$test\$" ./internal/e2e; done
}
for job in $jobs; do
	case "$job" in
	again) again ;;
	root-[0-4]) shard "$job" . 5 ;;
	e2e-[0-2]) shard "$job" ./internal/e2e 3 ;;
	rest) run rest $(go list ./... | grep -vxF -e "$module" -e "$module/internal/e2e") ;;
	*) echo "no job $job" >&2; exit 1 ;;
	esac
done
failed=0
for pid in $pids; do wait "$pid" || failed=1; done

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
exit $failed
