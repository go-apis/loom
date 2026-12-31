# Event dependency graph

Use `loom graph` to inspect the event contracts in one or more services offline.
From the Loom repository, these commands use the example orders and billing
services:

```sh
loom graph internal/e2e/orders internal/e2e/billing
loom graph --format json --impact orders.OrderPlaced internal/e2e/orders internal/e2e/billing
loom graph --format mermaid internal/e2e/orders internal/e2e/billing > dependencies.mmd
```

The second command shows that placing an order can trigger
`billing.raiseOnOrder`, dispatch `billing.Invoice.RaiseInvoice`, emit
`billing.InvoiceRaised`, and update `billing.InvoiceSummary`. Paying an
invoice requires a separate command and falls outside this impact query.

Each positional argument supplies one service. A project directory uses its
`loom.yml` schema setting (file, directory, or glob). You can also pass one
`.loom` file or a directory of schema files that together define one service.
With no paths, the command reads the current directory. Pass flags before the
paths. Duplicate service inputs and unknown or unqualified impact events are
errors.

The default human report, JSON, and Mermaid all describe the same directed
graph. Follow arrows from commands to the events they may emit, then to
aggregate folds, policies, processes, and projections. Record commands can
also emit events. A ledger's events fold into a ledger node, and the command of each
transfer has an edge to the account that it `takes from`, the one that it `pays into` and
each yearly total that it `counts in`. A reaction node identifies one specific `on` clause so
dispatches from another clause do not appear in its impact. Projections point
to the entities they update. Service nodes receive an import edge for every
foreign event contract, including imports without handlers. Compare the event
and consumer service names to distinguish local and foreign subscriptions.

A published event carries the owner's `@publish` flag. An unresolved import
identifies an absent service, absent event, retired event, or event whose owner
did not declare it published. Incomplete inputs are useful for inspecting one
side of a contract, so these findings still produce a successful report.
`--impact service.Event` follows outgoing edges transitively, including
unresolved declared dependencies.

JSON contains sorted `nodes`, `edges`, `cycles`, and `service_cycles` arrays.
Each node has an ID, kind, and service. Edges reference the full IDs. Cycle
groups list mutually reachable members in lexical order. A service cycle
means the services depend on each other's contracts, possibly through other
services. A dependency cycle means a chain of declared event reactions can
feed back into itself. The Mermaid labels identify members of each cycle by
group number.

## Scope

Results describe what the supplied schemas allow. They cannot determine
whether a handler dispatches at runtime, whether an external subscriber
exists, or whether a deployment has delivered an event. The graph reads no
database or generated code. It excludes payloads, field compatibility,
historical aliases, schedules, gateway joins, and hand-written dependencies.
Names follow Loom's compiled SDL model, which represents each event by one
short name within a consuming schema. Across input services, event identities
always include the owner's service name.

Go callers can pass validated schemas from `sdl.ParseDir` or `sdl.ParsePaths`
to `depgraph.Build(schemas...)`, call `g.Impact("orders.OrderPlaced")`, and
render either graph with `g.Write(w, "json")` (or `"human"`, `"mermaid"`).

For example, given these imports in one consumer, `loom graph` reports the
file and line of the second import and writes no graph, even if every
projection qualifies its subscription as `on b.Created`:

```loom
consume a.Created { count: int }
consume b.Created { count: int }
```

With only the second import, `on Created` and `on b.Created` both subscribe
to the event from service `b`. The rule spans all files in the consumer and
also applies to local event declarations, qualified subscriptions and qualified
upcasts. Separate services can each declare their own `Created`.
