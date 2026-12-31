# Compare two schema versions offline

Run `loom compat --old PATH --new PATH` before changing a service contract.
Each path supplies one service as a single SDL file, a directory of SDL files,
or a project directory with a `loom.yml` schema setting. Project inputs support
the same file, directory and glob settings as `loom graph`. Repeat each flag
to include more services. Services match by SDL name, independent of path and
argument order. Include unchanged consumers on both sides to see their impact.

Try the two sales versions and their shipping consumer from this repository:

```sh
loom compat \
  --old compat/testdata/before/sales --old compat/testdata/shipping \
  --new compat/testdata/after/sales  --new compat/testdata/shipping
```

This exits 1. One finding in the human report shows who uses the event whose
order number changed:

```text
breaking event sales.Placed.number type_changed from "integer" to "string"
  downstream: aggregate sales.Order, entity shipping.Shipment, projection shipping.shipments, service shipping
```

## Use in CI

Use a pinned Loom binary and supply local schema inputs from the base and
candidate revisions. Run this as a CI step whose exit status propagates to
the job:

```sh
loom compat --format json --old "$BASE_SCHEMA" --new "$CANDIDATE_SCHEMA"
```

| Exit | Meaning |
| --- | --- |
| 0 | Comparison succeeded with zero breaking findings. |
| 1 | Comparison succeeded with at least one breaking finding. Review the report. |
| 2 | Comparison failed. Check stderr for argument, input, graph or output errors. |

The command reads local schema data and writes the report to stdout. It
requires no database, credentials, generated files, builds or service startup.
To save a CI artifact, explicitly redirect stdout. JSON contains a `breaking`
boolean and a sorted `changes` array. Each entry includes the qualified
declaration, severity, rule and sorted downstream IDs. Field findings have a
`path`; array element paths use `[]`. Rules comparing types or individual set
members include the applicable `before` and `after` values. An identical
contract produces `{"breaking":false,"changes":[]}` (whitespace aside).

An ambiguous event owner on either side is an input error (exit 2). For
example, a consumer with both `consume a.Created { count: int }` and
`consume b.Created { count: int }` cannot be compared. Its subscriptions
use the short name `Created` for lookup, even when qualified in SDL. The
diagnostic identifies the conflicting input and source location on stderr,
and stdout contains no comparison report. Separate services may use the
same short name independently.

## Compatibility rules

The check compares owner-declared event payloads, aggregate and record command
inputs and emissions, named types, enums, and aggregate, record, entity and
series state shapes. It checks whether the new schema can accept data shaped
by the old one, and flags removal of names that existing callers may use.

| Change | Classification |
| --- | --- |
| Remove a declaration, field, enum value or command emission | Breaking |
| Add a required field to an existing shape, require a previously optional field, or disallow null | Breaking |
| Change a field's type, named reference, scalar format or array element type | Breaking |
| Retire or stop publishing an event | Breaking |
| Add a declaration, optional field, enum value or command emission | Additive |
| Make a field optional, allow null, publish or reactivate an event | Additive |
| Edit a retained SDL doc comment on a compared declaration or field | Documentation |

A ledger's commands and events are compared like any others. Of the ledger itself:

| Change | Rule | Classification |
| --- | --- | --- |
| Change the unit or the scale: amounts would mean something else | `unit_changed`, `scale_changed` | Breaking |
| Remove an account, or give it an id or take it away | `account_removed`, `account_id_changed` | Breaking |
| Change the accounts of a transfer | `transfer_accounts_changed` | Breaking |
| Add or raise a minimum | `minimum_raised` | Breaking |
| Lower or remove a minimum | `minimum_lowered` | Additive |
| Add an account | `account_added` | Additive |
| Remove a yearly total | `total_removed` | Breaking |
| Change the account, step, zone or transfers of a total: `Migrate` and `Start` refuse it. Declare another total | `total_changed` | Breaking |
| Add a total. If transfers are posted already, it cannot be read until `loom ledger rebuild` has filled it | `total_added` | Additive |

A `@loop` aggregate or a process with `@v` on either side is also compared version
by version ([ADR 0022](../adr/0022-a-workflow-version-is-pinned-and-its-handlers-are-kept.md)).
One that declares no version is at version 1, and is not reported while neither
side declares one.

| Change | Rule | Classification |
| --- | --- | --- |
| Drop a version that the baseline has | `workflow_version_removed` | Breaking |
| Begin at a first `@v` above 1. Declare `@v(1)` one deploy earlier, so that no unfinished work is without a version | `first_version_above_one` | Breaking, or additive for a new loop or process |
| Change or remove a deadline, agent, resource, subscription, dispatch, effect or `@retry` that a carried version uses, or add a deadline or `@retry` to one | `carried_version_changed` | Breaking |
| Add an agent, resource, subscription, dispatch or effect to a carried version | `carried_version_changed` | Additive |

The path of such a finding names the version, for example `@v(1) deadline stale`.
A change to the version that is current in the candidate is not reported: to keep a
version is to say that the change is compatible. So is a changed function body,
which no schema shows.

Presence (`!`) and nullability (`?`) are independent. A new command can
require fields from day one. A missing payload block and an empty block have
the same field set. Declaration order, source paths, ordinary comments and
enum value order do not affect the result. Renames appear as removal plus
addition. Each changed named type or enum gets its own finding.

Impact follows named references to their users, then outgoing edges in the
service graph, including emissions, imports, folds, reactions and projection
updates. The checker walks each snapshot separately and reports the union,
including dependencies that disappear in the candidate. Only supplied schemas
contribute edges. Missing external services can leave the graph incomplete.
[Service graph semantics](event-dependency-graph.md).

## Limits

The result concerns declared shapes. An additive enum value or newly nullable
field may still require changes to an older reader consuming *new* data.
Consumer-side `consume` blocks contribute graph edges. Their local payload
copies are outside the owner comparison. Graph wiring alone, the schema versions
of events and commands, aliases, upcasts, authorization, storage directives, indexes,
schedules, settings, generated APIs and handler behavior are outside the rule
set. A declared upcast does not waive a breaking finding. Review migrations,
hand-written decoders and application rollout order separately.

## Go API

With validated snapshots from the `sdl` package, call
`github.com/go-apis/loom/compat.Compare`. For example, given two slices
of type `[]*schema.Schema` and an `io.Writer`:

```go
report, err := compat.Compare(baseline, candidate)
if err != nil {
    return err
}
if err := report.Write(out, "json"); err != nil {
    return err
}
if report.Breaking {
    return errors.New("breaking schema changes")
}
return nil
```
