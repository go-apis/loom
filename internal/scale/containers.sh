#!/usr/bin/env bash
# Local-only. No existing application database, network or mounted data.
set -euo pipefail
umask 077
cd "$(dirname "$0")/../.."
events=${1:-4096}
clients=${2:-16}
if (( $# > 2 )) || ! [[ $events =~ ^[1-9][0-9]{0,6}$ && $clients =~ ^[1-9][0-9]{0,3}$ ]] ||
   (( clients < 4 || clients > 1024 || events < 3*clients || events > 1000000 )); then
  echo 'usage: bash internal/scale/containers.sh [events (3 per client..1000000)] [clients (4..1024)]' >&2
  exit 2
fi
# Pin every operation, including cleanup, to the same local Unix socket.
endpoint=$(docker context inspect --format '{{.Endpoints.docker.Host}}')
if [[ $endpoint != unix:///* || ! -S ${endpoint#unix://} || ( -n ${DOCKER_HOST:-} && $DOCKER_HOST != "$endpoint" ) ]]; then
  echo 'select a local Docker Unix socket' >&2
  exit 2
fi
unset DOCKER_CONTEXT DOCKER_HOST
docker() { command docker --host "$endpoint" "$@"; }
[[ $(docker info --format '{{.OSType}}') == linux ]]
image=$(docker image inspect postgres:17 --format '{{.Id}}')
run=$(openssl rand -hex 16)
LOOM_SCALE_PASSWORD=$(openssl rand -hex 24)
export LOOM_SCALE_PASSWORD
export LOOM_SCALE_RUN=$run
export POSTGRES_PASSWORD=$LOOM_SCALE_PASSWORD
work=$(mktemp -d)
net=
ids=()
cleanup() {
  if (( ${#ids[@]} )); then docker rm -fv "${ids[@]}" >/dev/null || echo 'check test containers' >&2; fi
  if [[ -n $net ]]; then docker network rm "$net" >/dev/null || echo 'check test network' >&2; fi
  rm -f "$work/loom.test"
  rmdir "$work"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
GOOS=linux CGO_ENABLED=0 go test -c -o "$work/loom.test" .
chmod 755 "$work/loom.test"
net=$(docker network create --internal "loom-scale-$run")
server=$(docker run --pull=never -d --network "$net" --network-alias store -e POSTGRES_PASSWORD "$image")
ids+=("$server")
ready() {
  for i in {1..60}; do
    if docker exec "$1" pg_isready -h 127.0.0.1 -q -U postgres; then return 0; fi
    sleep 1
  done
  echo 'disposable database did not start' >&2
  return 1
}
ready "$server"
db=scale_$run
docker exec "$server" createdb -U postgres "$db"
docker exec "$server" psql -U postgres -d "$db" -v ON_ERROR_STOP=1 -c "CREATE TABLE scale_marker AS SELECT '$run'::text AS run"
settings=$(docker exec "$server" psql -U postgres -Atc 'SHOW fsync;SHOW synchronous_commit;SHOW full_page_writes')
[[ $settings == $'on\non\non' ]]
echo "Durable PostgreSQL, $events events, $clients clients, four replicas"
for i in {0..3}; do
  id=$(docker run --pull=never -d --network "$net" --user postgres --entrypoint sleep "$image" 2h)
  ids+=("$id")
  docker cp "$work/loom.test" "$id:/tmp/loom.test"
done
invoke() {
  local output
  if ! output=$(docker exec -e LOOM_SCALE_ROLE="$2" -e LOOM_SCALE_RUN -e LOOM_SCALE_PASSWORD "$1" \
    /tmp/loom.test -test.run '^TestContainerScale$' -test.v -test.timeout=1h \
    -scale.events="$events" -scale.clients="$clients"); then
    printf '%s\n' "$output" >&2
    return 1
  fi
  printf '%s\n' "$output"
  grep -q '^--- PASS: TestContainerScale ' <<<"$output"
}
invoke "${ids[1]}" prepare
pids=()
start=$(date +%s%N)
for i in {0..3}; do
  invoke "${ids[i+1]}" "$i" &
  pids+=("$!")
done
for pid in "${pids[@]}"; do wait "$pid"; done
elapsed=$(($(date +%s%N)-start))
awk -v n="$events" -v ns="$elapsed" 'BEGIN {printf "writer wall %.3fs, %.1f events/s\n", ns/1e9,n*1e9/ns}'
invoke "${ids[1]}" archive
invoke "${ids[2]}" verify
