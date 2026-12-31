# Following a list

`Client.Follow` reads the rows of an entity, a `@table` aggregate or a record together with every change committed to them. The gateway's `{x}sDelta` subscriptions are built on it. A list read alone answers rows as they are, so of two commits between two reads the first is never seen.

```go
f, err := client.Follow(ctx, "invoiceSummary", loom.Query{Namespace: "west"})
if err != nil {
    return err
}
defer f.Close(context.WithoutCancel(ctx))
err = f.Read(ctx, func(step loom.FollowStep) error {
    if step.List {
        // a page of the whole list; after step.Last, a row on none of them is out
        return applyPage(step.Changes, step.Last)
    }
    return apply(step.Changes) // commits to the list's rows, oldest first
})
```

The first `Read` gives the whole list as it was when `Follow` answered. Each later one gives what was committed since. Call it again when `Client.Watch` wakes.

A reader that keeps something beside each row that the journal does not have, as the gateway does with joined fields, calls `f.Again()` before `Read`. That `Read` then begins with the whole list, as the last one left it, and goes on with what was committed since.

A predicate given to `Follow` after the query is tested for every row, and `RowChange.Matches` has the answers. The gateway uses it for fields that a rule shows on some rows only.

## What one change is

One change is what one transaction leaves of one row. Commits to a row are given one by one, in the order they were committed. States inside a transaction are not changes, because no reader can see them:

- A `Dispatch` of several commands to one aggregate writes its row once.
- A projection that folds several events in one batch writes the entity once.
- The switch of `RebuildOnline` replaces rows in one transaction, so no row is reported gone. `Rebuild` empties the view first, and is reported as rows that go and come back.

On SQLite, a transaction is one of Loom's own, or a single statement that Loom runs. SQLite does not tell triggers where a transaction ends, so what another handle on the file writes is given one write of a row at a time. No commit is lost, but a transaction of several writes made that way is given write by write, as if each had been committed. Write through Loom to have it as one.

`RowChange.Row` is nil when the row is not, or no longer, one that the query answers.

## Related rows

A condition can depend on a row of another type (`Condition.Related`), so a commit to that row can let rows into the list or leave them out without writing to them. `Follow` follows the related types too, however deeply they are nested. For each commit to one of them, `Read` gives the whole list as that commit left it, in steps with `List` set. A grant that is revoked and restored between two reads is therefore read as two changes. A commit to the list's own rows is tested against the related rows as they were at that commit.

Each commit to a related type costs one read of the list, whichever of its rows it wrote, so such a list should be of a size to read. A list without a related condition is read whole once, when it is opened.

Transactions that ran side by side are given in the order they were committed, which is the order in which readers could see them, whichever wrote first. A row deleted before a grant to it was committed is never let in, and an update committed before the grant was revoked is a change.

## The journal

`Follow` installs triggers on the table, and on those of related types, when they are missing. On PostgreSQL that waits for the table's writers and needs its owner. When the service's own role may not create triggers, run this at deployment as the owner, and grant the service's role `SELECT, INSERT, UPDATE, DELETE` on `loom_followers`, `loom_follow_log` and `loom_follow_commits`:

```go
err := client.EnableFollowing(ctx, "invoiceSummary")
```

Run it for the related types of the list's rules as well. Without it a subscription to the list fails with an error that names `EnableFollowing`. The first follower of a table also takes `LOCK TABLE … IN SHARE MODE` for a moment, so that no write under way is missed. It waits for the writers there are.

The triggers write to the journal only while somebody follows the table. Each write to it then also stores the row as it was before and as it is after. On PostgreSQL, transactions that wrote to a followed table also commit one at a time: a deferred trigger numbers each under an advisory lock held until its commit is visible. They still run side by side up to there. Do not run `SET CONSTRAINTS ALL IMMEDIATE` in such a transaction, which would then hold that lock from there on. Entries that every follower has read are deleted, every 30 seconds and when a follower closes. If a process dies, what it had not read stays until the table is next followed. Encrypted fields are in the journal as they are in the row, sealed, so `Shred` covers them. `Reset` keeps the journal, and followers are told of the rows it removes.

## Leases

A follower has a lease on each table it follows. One that is not read for two minutes loses them, and `Read` then answers `loom.ErrFollowLapsed`. So does a `TRUNCATE` of the table, and on SQLite a change of its columns once the list is followed again. Follow the list again and read it from the start. A subscription ends with that error and without `complete`.
