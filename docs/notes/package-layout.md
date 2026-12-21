# Loom package layout

The [AI import migration guide](cli-import-migration.md) maps the old
operator packages to the new ones. This is a breaking import change, not a
new CLI dispatcher or a database migration.

```text
cmd/loom/          main: standalone toolchain and operator commands
cmd/explainlist/   main: standalone query measurement tool
cli/               directory only, not a package to import
  diagnostics/     project inspection or client diagnostics
  migrate/         standalone inspection or bound deployment commands
  recovery/        isolated restore check using Config and a manifest
  replay/          application replay verification
  shadow/          application projection comparison
  timetravel/      application historical reads
providers/         optional cloud adapters: gcs, gkms, pubsub, s3
internal/          private implementation and integration fixtures
```

## Executables vs application commands

`cmd/loom/main.go` owns routing, usage and exits. `generate.go`, `project.go`,
`schema.go`, `init.go`, `rewrap.go`, `adopt.go` and `skill.go` keep standalone
implementations in the same package. `cli/` libraries can also be imported by
other applications. Moving them into `cmd/loom` would make them part of a
program; putting them under `internal/` would exclude downstream services.

The standalone binary passes a nil client to diagnostics and migration
inspection. Applying migrations needs a bound deployment client. Replay,
shadow comparisons and historical reads need application code. Recovery
needs a separate `loom.Config`, manifest input and process exit code. Register
commands explicitly; don't expose them automatically in a service process.

Test reusable runners alongside their implementations. Keep executable routing
and wrapper tests in `cmd/loom`. Check both a real binary and a downstream
module when changing import paths. Examples in `skill/files/SKILL.md` ship
with the executable.

## Runtime and tooling boundaries

Keep methods on `*Client` with the runtime, not in a package that imports it.
Group database and runner responsibilities by file without exposing internal
state. Keep code generation and GraphQL within their existing packages;
`gen` emits references to the root package and `graphql` embeds web assets.

Keep `providers/gcs`, `providers/s3`, `providers/gkms` and `providers/pubsub`
separate: they implement different capabilities. See the [provider migration
guide](../migrations/provider-imports.md). Likewise `compat` checks offline
schemas using `depgraph` while `contract` exercises gateway access rules
through `graphql`.
