---
title: "ADR 0006 — A reactor named after an aggregate gets its kind on its Impl field, and reactors are named for what they do"
status: accepted
date: 2026-10-18
summary: When a process, policy or @fold projection exports to the same name as an aggregate or record, its Impl field (and only that) takes its kind as a suffix — FleetStallProcess — so the schema compiles; the convention is that a reactor is named for what it does, never for the aggregate it serves.
---

# ADR 0006 — A reactor named after an aggregate gets its kind on its Impl field, and reactors are named for what they do

## Context

The generated `Impl` struct has one field per aggregate and record (named
after it) and one per policy, process and `@fold` projection (named after
its exported name). A schema that declares `aggregate FleetStall` and
`process fleetStall` gets two fields called `FleetStall`, and loomgen does
not compile. No release has handled it.

runsheet met this three times (`fleetStall`, `orgMembership`,
`outcomeSnapshot`, 2026-10-02 onwards) and hand-edited
`registry_gen.go` to rename the process fields `…Process`. Every
`loom generate` after that wrote the colliding names back. On 2026-10-18 a
rebase session regenerated, and runsheet's main stopped compiling and
deploying for two and a half hours.

## Decision

- **The Impl field takes the reactor's kind when an aggregate or record
  holds its name.** A process becomes `<Name>Process`, a policy
  `<Name>Policy`, a `@fold` projection `<Name>Projection`. The
  `On<Event>` calls through the field and the `registry.go` stub's wiring
  follow. Nothing else moves: the `<Name>Reactions` or `<Name>Folds`
  interface, the stub type (an individual file in the consumer's repository),
  and the runner's name keep the declared name. A running
  reactor is never renamed, so its checkpoint and its effect journal stay
  where they are.
- **The convention: a reactor is named for what it does.** A process or
  policy is a verb phrase or the plural of what it reacts across —
  `shipOnPayment`, `scheduleAutoCancel`, `productManifests`,
  `threadReply` — never the name of the aggregate it serves. The suffix is
  the safety net for schemas that already broke the convention, not a
  naming scheme to lean on.

## Consequences

- runsheet's three hand edits become what the generator writes, so
  `loom generate --check` (ADR 0005) passes there, and a regeneration
  cannot break its build this way again.
- A new reactor that collides compiles. Following the convention it
  should not collide, and a consumer that wants the convention enforced
  checks its own schema, as runsheet does.
- A reactor that stops colliding (its aggregate renamed or retired) loses
  the suffix at the next generate. That is a field rename in loomgen and
  in the consumer's `registry.go` stub, which the compiler names.

## Amendment 2026-11-19 — registry_gen.go no longer written, suffix handling is automated

The Context section describes hand-edits to `registry_gen.go` to fix collisions.
As of v0.95.0 (ADR 0008 amendment, 2026-11-19), `registry_gen.go` is no longer
written, and the suffix logic is built into the generator itself. No hand-edits
are needed.

## Amendment 2026-12-28 — each declaration has a binding method of its own

The rule covered an aggregate or a record that holds the name, and nothing
else that can. `Impl` has the field `Look` when the schema has a `@loop`, and
`Upcasts` and `CommandUpcasts` when it has upcasts, and Go allows no method
beside a field of the same name. Two reactors can export to one name
(`process x` and `projection x`), and the name with its kind can be taken as well
(`process look` and `aggregate LookProcess` beside a `@loop`).

- One function (`names`, gen/names.go) chooses the name of each binding method
  with all others in view. The kind is appended when a field, an owner or a
  reactor declared before it holds the name, and then a number if that is taken
  too: `LookProcess2`. An owner with the name of a field gets its kind likewise
  (`UpcastsAggregate`).
- The interface keeps the declared name: a policy and a process make
  `<Name>Reactions`, a projection makes `<Name>Folds`. Two that would make the
  same one are [refused](#pairs-that-are-refused).
- The stub's type takes the new name only if its package has the old one. With
  `layout: folders` each kind is a package, so `processes.Item` and
  `projections.Item` stay. In the flat layout all stubs are one package. There it
  takes the new name beside another reactor, a field or an owner with commands
  (`FleetStallProcess`).
- Each stub has a file of its own. It is the declared name in lower case, as
  always, unless a file before it has that name: that of another stub in the
  package, or in the flat layout `registry.go` or the file of a field of `Impl`.
  Then it is the name of the type (`fleetstallprocess.go`), or the declared name
  and a number (`shiporder_2.go`). A wire file is named after it. `loom generate`
  leaves the files that a service has, and writes a stub only if nothing declares
  its type.
- The runner keeps the declared name. A schema that compiled before keeps every
  name.

### Pairs that are refused

`loom generate` never deletes the code of a declaration that is removed from the schema. If another
declaration then takes the name that the removed one had, that code is bound to it. It
compiles if both react to the same events, and the wrong business action runs, with no error. So
`loom generate` refuses two reactors of which one would take a name of the other
once that is gone:

- two processes, two policies, or a process and a policy with one exported name: `shipOrder` and
  `ship_order`, or `policy x` and `process x`. Likewise two `@fold` projections;
- two of which one has the name that the other gets with its kind: `process lookProcess` beside
  `process look` and a `@loop`, `process itemProcess` beside `process item` and `aggregate Item`;
- in the flat layout, a process and a policy of one name beside a record or an aggregate without
  commands that has the name too: `policy bare`, `process bare` and `record Bare`. One type implements the
  record and the policy there, and the process would take it over.

A process and a policy of one name are fine beside an aggregate with commands or a field of `Impl` of that name
(`policy item` and `process item` beside `aggregate Item`): each has a name of its own, which stays when the other goes.

The error names both. Rename one. `v0.223.0` generated two methods or two interfaces of one name for each of these, in every
layout, so no service that compiled has such a pair. A projection's folds have another form than
reactions, so `process x` and `projection x` are not mistaken for each other. Nor are names
that differ in case only, as `shipOrder` and `shiporder`: they are two names in Go too.

### Names and types that Go refuses

The check proves a schema, not that Go accepts every name and type in it. Where the
schema language allows something that Go does not, `loom generate` writes Go that
`go build` refuses: two names that become one, a file name that Go ignores, a field
whose name begins with a digit once its underscore is gone, or a type that holds
itself without a list or an optional. That shows when the service is built, not
while it runs, with the one exception below. It is the same in v0.223.0. Change the
name or the type in the schema.

The items below are examples. Any other case of this kind belongs to the same limit.
What this release fixed does not: the names that the rules above separate, a process
that has only carried reactions, and the other forms that a version makes possible.

- Two names of a schema that become the same Go name, whether of a type, a field, a
  method, a function, a constant or a file, or a name that becomes one that Loom
  generates itself:
  - two events such as `Item_Opened` and `ItemOpened`, or two such commands, that
    both have an upcast: each upcast gets the method `ItemOpenedFromV1`;
  - two processes, two policies or two `@fold` projections of one name. They would
    be one to the runner, with one checkpoint, so they get no names that make them
    two;
  - two declarations that make one type, as an aggregate and an entity `Item`, or
    one with the name of a type that Loom generates, as `Impl` or `ItemHandlers`;
  - two fields such as `a_b` and `aB`, two such values of an enum, or a field with
    the name of a generated method, as `fold` in a state;
  - a process, a policy or a `@fold` projection `newRegistry` in the flat layout.
    Its stub and the function `NewRegistry` have one name, and only one of the two
    is written. If that is the stub, the package may compile, but has no
    `NewRegistry`.
- A name that Go does not take or does not export: a field `_2fa`, which becomes
  `2fa`; an aggregate, a record or a command in lower case, and an event in lower
  case that a reactor names.
- A name whose file Go ignores: one that ends in `_test`, or in an operating system
  or a processor that the build is not for (`_windows`, `_arm64`).
- A type that holds itself, directly or through another type: `type Node { next: Node }`,
  also with `Node!`. `Node?` and `[Node]` compile.

**The exception: a declaration whose name starts with an underscore can be missing
from a service that builds.** Go ignores each file that is named after an aggregate, a
record, a policy, a process, a projection or a schedule such as `_notify`. With a wire
folder, or if `registry.go` was there before the declaration, nothing else names it.
Then the service builds and starts without it, and Loom reports no error: the process
never runs. Do not start these names with an underscore.
