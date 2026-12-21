# Container replica drill

Run from the repository root on a **local Linux Docker engine** with the
`postgres:17` image already available. Use a disposable development environment,
Go with local build dependencies, Bash, OpenSSL, GNU date and awk. Do not use a
remote or production Docker context.

```sh
bash internal/scale/containers.sh 4097 17
# Explicit large run: one million events, 128 concurrent stream writers
bash internal/scale/containers.sh 1000000 128
```

The arguments are event count and client count. Defaults: 4,096 events and 16
clients. A client owns one stream. Use 4–1,024 clients and between three events
per client and one million total. Four independently running writer containers
share only an isolated PostgreSQL server. The harness builds a Linux Go test
binary locally and copies it into fresh containers on a new internal network.
It uses a random database name, a matching marker and an ephemeral password,
with no host port, bind mount, existing application DSN or external bucket.
The script removes only its own containers, anonymous volumes, network and
binary on exit. Abrupt host shutdown may require manual cleanup.

It checks `fsync`, `synchronous_commit` and `full_page_writes` before writing.
Each replica opens its own two-connection writer pool for each phase. A durable
barrier records the four arrivals before the phase begins. The test uses the
[scale fixture](scale-harness.md) with the same 32-event transaction limit,
three schema phases, version boundaries and deterministic data. The processes
start with v1 registries, upgrade two to v2, then the remaining two. This is a
registry rollout within the same executable, not deployment of old releases.

The reported writer wall time includes launching the four worker processes in
already-running containers, barriers and connection changes. It excludes image
setup, migration, moving the first event of each stream to the local SQL archive
and verification. A fresh process reads all payloads, checking stream ownership,
versions, schema versions and increasing global sequences. It must also resume
after closing the reader, find the expected archived rows and reconstruct every
stream via the v2 upcaster. Check for the final `verified` line and a successful
exit. Page throughput has the [same exclusions](scale-harness.md#measurements)
as the in-process test.

This measures the append path, not full command handlers, traffic through an
API server, or independent physical hosts. Writers share the host CPU, disks and
Docker bridge. The ordinary Go integration test `TestRoadmapDistributed` uses
an odd-sized fixture on disposable PostgreSQL without Docker orchestration.

## Optional PostgreSQL interruption and logical recovery

On the same **disposable local Docker engine**, with `sha256sum` available:

```sh
bash internal/scale/containers.sh 4097 17 --recovery
```

This explicitly opts into **killing the newly created test PostgreSQL server**
with SIGKILL. No server or database name can be supplied. Allow space for two
databases. After normal verification, a client stages the next event on stream
zero. It checks that only its transaction sees the pending payload, then sleeps
inside the transaction. The controller requires a matching active PostgreSQL
backend with an assigned transaction ID, the full container ID returned by
Docker, and the random label for this run before sending the signal. The
client must lose its connection; a normal rollback is not a passing result.

The drill restarts the same server. It checks for automatic crash recovery in
the PostgreSQL 17 log, verifies the original events again, then streams a
whole database `pg_dump -Fc` into `pg_restore` on a second, fresh server.
Event rows with their original sequences and attached SQL archives must have
the same fingerprint before the crash, after WAL recovery and after restore.
The restored client replays every stream, appends the previously uncommitted
version with its correct payload, resumes from the committed cursor and checks
the fold. Sequences must increase but may have gaps. A final comparison checks
that the source events were not changed by the restore continuation.

The database dump is streamed, not retained. This exercises a single database,
not PostgreSQL cluster roles, physical backups, PITR, host power failure,
network partitions, cloud object stores or key recovery. The normal integration
test `TestRoadmapRestart` verifies transaction isolation, rollback and
continuation but does not itself kill a server or restore a backup.
