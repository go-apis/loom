# Agent and operator diagnostics

Use a trusted, already installed Loom CLI to inspect a checkout. From the root of this repository, this example reads the orders fixture and prints one JSON document.

```sh
loom diagnostics --dir ./internal/e2e/orders
```

The offline result for a valid project is:

```json
{
  "source": "project",
  "version": 1,
  "readiness": "unknown",
  "schema": "valid",
  "migration": "unknown",
  "lag": null,
  "performance": null,
  "caches": null,
  "archives": {"present": null, "last_page": null},
  "next_steps": [
    "Check the deployment catalog with read-only migration status.",
    "Inspect runner checkpoints and bus consumer lag.",
    "Review archive inventory and service-wide verification coverage."
  ]
}
```

From a service directory, `loom diagnostics` reads `./loom.yml`. To compare the declared schema with a **known existing** SQLite database, pass its path explicitly. Add `--sqlite-list-indexes` when the deployment enables that option.

```sh
loom diagnostics --dir ./internal/e2e/orders --sqlite ./orders.db
```

The standalone command checks a single YAML document with known configuration keys, reads its selected file, directory or glob of `.loom` sources, validates their combined SDL and checks generated storage declarations for the configured target. It ignores Go handlers, registry overrides and generated output. Selected files must resolve within the project root. The limits are 1 MiB of configuration and 4,096 schema files totaling 16 MiB. A successful check covers the selected inputs. Generated file freshness, Go bindings and deployment-specific overrides need separate evidence.

## Read the running instance

`client.Diagnostics(ctx)` uses the client's existing PostgreSQL pool or SQLite database, registered schema, process counters and archive verification history. The existing operator HTTP handler serves the same report at `GET /diagnostics` with `Cache-Control: no-store`. Keep the handler behind the application's operator access controls. HTTP 200 means a report was produced. Check its readiness field.

A service with an in-process operator command can bind the same CLI to its existing client. For example, the following function handles the arguments following `diagnostics`:

```go
import (
    "context"
    "io"

    "github.com/go-apis/loom"
    "github.com/go-apis/loom/cli/diagnostics"
)

func runDiagnostics(ctx context.Context, client *loom.Client, args []string, out io.Writer) error {
    return diagnostics.Run(ctx, client, args, out)
}
```

Pass `--require-ready` to return an error after printing a report whose readiness is `unknown` or `attention`. A bound command accepts its client's configuration and rejects project or database selectors. A new client in a separate command has its own counters and verification history. Sample the serving client to diagnose its workload. PostgreSQL inspection uses the bound pool; the standalone command never discovers a PostgreSQL DSN or contacts an HTTP endpoint.

## Version 1 contract

A report contains every top-level key shown above. Consumers should check `version`, ignore additional fields and treat unrecognized states as unknown. JSON null means the measurement is unavailable. An observed zero is a measurement. `next_steps` contains human-readable suggestions in check order. Do not parse the prose as an enum or execute it.

| Field | Evidence and limits |
| --- | --- |
| `source` | `project` for portable declarations, `client` for the bound registry. Identifiers and paths are omitted. |
| `schema` | `valid` when declarations pass the applicable checks. `invalid` when input is missing, malformed or outside the supported declaration vocabulary. Only project mode parses SDL. |
| `migration` | `current`, `pending` or `review` from the catalog planner, otherwise `unknown`. PostgreSQL uses a read-only catalog transaction. SQLite uses a separate read-only connection to an existing file. An in-memory database cannot supply that snapshot. Catalog coverage and TimescaleDB limitations are described in the [migration guide](migrations.md). |
| `lag` | Counts registered runners, runners with `unknown` lag and `failing` runners with retries or a stalled checkpoint. `max_positions` is the largest measurable SQL sequence gap. Bus consumers and checkpoints ahead of the observed head have unknown lag. A successful empty inventory has zero runners and a null maximum. |
| `performance` | One entry per registered aggregate, in registry order, for this client's last 15 minutes. Each contains `replays`, nullable `suggested_snapshot_every` and a fixed explanatory `reason`. An empty array means no registered aggregates. Zero replays give no basis for a performance conclusion. |
| `caches` | Client-local counters for `entities`, `aggregates`, `archives` and `disk`. Each reports hits, misses, downloads, evictions, bytes and limit. Counters reset with the client. Offline and unavailable counters are null at the section level. |
| `archives.present` | Whether SQL contains any archived events for this service across its namespaces. This check reads no payloads or objects. |
| `archives.last_page` | Most recent completed service-wide `VerifyArchives` call on this client, with UTC completion time `at`, exclusive `after`, `last_sequence`, `checked` and `verified`. A difference between the counts indicates integrity or availability failures on that page. Errors that interrupt a call, scoped verification and restore rehearsals do not replace the observation. A subsequent empty page can replace it. A clean page, including an empty final page, cannot establish coverage of all current archives. |
| `readiness` | `attention` for invalid declarations, pending/review migration, positive lag, failing runners or an observed archive page failure with present/unknown inventory. Otherwise missing required evidence yields `unknown`. `ready` requires valid declarations, a current catalog, all registered runners measurable and caught up, and observed absence of archived rows. Performance and cache measurements are advisory. |

Readiness describes a series of observations. Concurrent writes may change the result between queries. It covers the documented checks only. It does not establish backup restorability, permissions for future writes, business correctness or the health of external services. Storage growth and effect-journal health remain available from the existing health report.

Normal inspection exits successfully for observed findings, including pending migrations. Malformed arguments fail before a report is emitted. Invalid project inputs and unavailable explicitly requested SQLite inspection produce a redacted report and exit nonzero. `--require-ready` always fails for standalone inspection because a project cannot supply live runner or archive evidence.

Use explicit read-only inspection to investigate findings. Diagnostics never applies DDL, starts a runner, replays events, downloads an archive, clears a cache, executes project code or calls a model. Reports omit raw errors, DDL, DSNs, service and runner names, namespaces, stream IDs and event data. Use an operator-controlled binary outside an untrusted checkout; running a project's toolchain or build scripts is outside this inspection.
