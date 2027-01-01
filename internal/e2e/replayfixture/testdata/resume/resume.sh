#!/bin/sh
# Resume the store that v0.223.0 left three times: in v0.223.0 itself, and in this
# checkout with the old handler and with a build that declares versions. It
# fails if what they leave differs. Needs the tag v0.223.0, and SQLite only.
# Usage: sh resume.sh [OUTDIR]
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
out=${1:-$tmp/out}
mkdir -p "$tmp/src" "$out/v0.223.0" "$out/old-handler" "$out/new-build"
out=$(cd "$out" && pwd)
export LOOM_FIXTURE="$here/../release.v0.223.0.sqlite.gz"

git -C "$root" archive v0.223.0 | tar -x -C "$tmp/src"
mkdir -p "$tmp/src/internal/e2e/replayfixture"
cp "$here/../../scenario.go" "$tmp/src/internal/e2e/replayfixture/"
cp "$here/../make/export_test.go" "$tmp/src/resume_export_test.go"
cp "$here/resume_test.go" "$here/versions_old_test.go" "$tmp/src/"
# The checkout is not written to: the compiler is told that the files are there.
printf '{"Replace":{"%s":"%s","%s":"%s","%s":"%s"}}' \
	"$root/resume_export_test.go" "$here/../make/export_test.go" \
	"$root/resume_test.go" "$here/resume_test.go" \
	"$root/resume_versions_test.go" "$here/versions_new_test.go" > "$tmp/overlay.json"
(cd "$tmp/src" && go test -c -o "$tmp/old.test" .) &
old=$!
(cd "$root" && go test -c -overlay "$tmp/overlay.json" -o "$tmp/new.test" .)
wait "$old"

cd "$tmp"
pids=''
for from in 2026-03-02T09:05:00Z 2026-03-02T14:58:00Z 2026-03-03T20:58:00Z 2026-03-04T08:58:00Z 2026-03-04T20:58:00Z 2026-03-05T08:58:00Z 2026-03-06T08:58:00Z; do
	export LOOM_RESUME_FROM="$from"
	for build in v0.223.0 old-handler new-build; do
		test=./new.test versions=
		[ "$build" != v0.223.0 ] || test=./old.test
		[ "$build" != old-handler ] || versions=none
		LOOM_RESUME_VERSIONS=$versions LOOM_RESUME_OUT="$out/$build/$from" \
			"$test" -test.run '^TestResumeFixture$' -test.count=1 -test.timeout=2m > "$tmp/$build-$from.log" 2>&1 &
		pids="$pids $!"
	done
done
failed=0
for pid in $pids; do wait "$pid" || failed=1; done
[ "$failed" = 0 ] || { grep -v '^PASS$' "$tmp"/*.log >&2; exit 1; }
diff -r "$out/v0.223.0" "$out/old-handler"
diff -r "$out/v0.223.0" "$out/new-build"
echo "equal: $(ls "$out/v0.223.0" | wc -l) times, $(cat "$out"/v0.223.0/* | wc -l) lines in each build"
