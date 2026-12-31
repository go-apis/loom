#!/bin/sh
# Make the replay fixtures again: run the scenario in v0.223.0, keep the store
# it leaves, and capture the release from that store with this checkout.
# Needs the tag v0.223.0. Changes nothing in the repository but testdata.
# With the argument "postgres" it makes only the PostgreSQL store, and needs a
# server at LOOM_TEST_PG.
# LOOM_FIXTURE_OF names the tag of a later release. Of that it makes the stores alone, since no test replays them.
set -eu
of=${LOOM_FIXTURE_OF:-v0.223.0}
here=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)
old=$(mktemp -d)
trap 'rm -rf "$old"' EXIT
mkdir "$old/src"
git -C "$root" archive "$of" | tar -x -C "$old/src"
mkdir -p "$old/src/internal/e2e/replayfixture"
cp "$here/../../scenario.go" "$old/src/internal/e2e/replayfixture/"
cp "$here/export_test.go" "$old/src/replay_fixture_export_test.go"
cp "$here/make_test.go" "$old/src/replay_fixture_make_test.go"
if [ "${1:-}" = postgres ]; then
	: "${LOOM_TEST_PG:?name a PostgreSQL server}"
	cp "$here/postgres_test.go" "$old/src/replay_store_postgres_test.go"
	(cd "$old/src" && LOOM_FIXTURE_OUT="$old/release.sql" go test . -run '^TestMakeReplayStorePostgres$' -count=1 -v)
	gzip -9 -n -c "$old/release.sql" > "$old/release.sql.gz"
	mv "$old/release.sql.gz" "$here/../release.$of.postgres.sql.gz"
	exit
fi
if [ "$of" != v0.223.0 ]; then
	rm "$old/src/replay_fixture_export_test.go" "$old/src/replay_fixture_make_test.go"
	cp "$here/later_test.go" "$old/src/replay_store_later_test.go"
	(cd "$old/src" && LOOM_FIXTURE_OUT="$old/release.sqlite" go test . -run '^TestMakeLaterStore$' -count=1 -timeout 100s -v)
	gzip -9 -n -c "$old/release.sqlite" > "$here/../release.$of.sqlite.gz"
	exit
fi
(cd "$old/src" && LOOM_FIXTURE_OUT="$old/release.sqlite" go test . -run '^TestMakeReplayFixture$' -count=1 -v)
gzip -9 -n -c "$old/release.sqlite" > "$here/../release.$of.sqlite.gz"
cd "$root"
LOOM_REPLAY_CAPTURE=write go test ./internal/e2e -run '^TestReplayFixtureMadeByV0223$' -count=1
