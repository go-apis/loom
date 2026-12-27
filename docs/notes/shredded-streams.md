# A shredded stream that gets new personal data

`Shred` deletes a stream's data key, and what was sealed with it reads as the zero value. The stream itself goes on. The next `@pii` value that is written for it makes a new key: what is newer than the key opens, and what is older stays erased. This holds for every read of the stream: loads, commands, projections, records, rebuilds, snapshot backfills, replay verification, comparisons, the recovery check, and commands that were stored to run later.

A sealed value does not say which key it was sealed with. One of the erased key fails to open just as a damaged one does. Loom gives the zero value only if the value is known to be older than the key. Anything else that does not open is an error, also in a shredded stream, and so is a key that cannot be read or unwrapped. An error changes nothing.

## How Loom knows

| Value | It is older than the key if |
| --- | --- |
| An event | It was in the log when the key was made. The key's row holds the last position at that time, in `loom_keys.minted_after`. No clock is involved |
| An event, under a key that v0.223.0 or older made | Its time is before the key's `created_at`. If they are less than 5 seconds apart that is not enough: on PostgreSQL another transaction must have written it, and on SQLite the stream must have a later event that is older than the key too |
| A snapshot | The event of its version is |
| A read model, record, timer, plan, batch or dead letter | The time of its row is before the key's. Both are the database's, on PostgreSQL the start of the transaction |

`Migrate` adds the column `minted_after`. It holds a position in the log and nothing personal. v0.223.0 can run on the same PostgreSQL database: it leaves the column empty for the keys that it makes, and Loom then goes by the time.

A fork [shares the key of its source](../adr/0018-a-run-is-forked-and-re-run-from-a-step.md). A copy can be later in the log than the key and still hold an erased value, so what counts is the position of the event that it was copied from. If that event is deleted, the time decides, which a copy keeps from its original. After `Shred` of a fork alone the fork gets a key of its own, and the source keeps its data.

A dead letter says when its values were sealed (`sealed_at`) if they had rested elsewhere before, as a timer's command does. Letters of a timer or a retry that v0.223.0 parked do not. If such a letter does not open, a redrive fails. It can be dismissed if the stream's key is known to have replaced one: the record keeps the ciphertext, and the error is withheld.

## A shred while data is in use

An instance can have the erased key cached until it is told of the shred, and a shred can come while a command or a projection works with values that it has just opened. Those values are not mixed with newer ones, and are never sealed under the new key, so an erased value does not come back in a snapshot, record, read model or dead letter. Loom does the work again from its reads: a load, a command with its handler, a plan, a projection's batch, or a stored command, up to five times. This takes no statement unless a key was replaced. A dead letter of an event that was opened before the shred is sealed with the erased key, and so reads as the zero value.

Until it is told, such an instance can still return an erased value that it opens with the cached key, as before. What a handler or a process puts into a new command or event is new data, also if it has it from an old value.

## When it is too close to tell

These values **fail to open**, although they were sealed with the erased key:

- An event of a dispatch that was under way during the `Shred`, if it commits after the new key was made. The same goes for a dispatch on an instance that has not yet been told of the shred. A client that was never started is not told at all: it keeps the key that it has read for as long as it lives.
- A row whose transaction began after the new key's did, but was sealed with the old one. A projection's row is right again after a rebuild.
- Under a key of v0.223.0: an event of an application whose clock is ahead of the database's by more than the time between the event and the key. On SQLite, also one that is the stream's last event before the key and less than 5 seconds older.

**An event that does not open stops every projection and process of the service**, for all streams, because they read one log. The `log reader failed` error names the event and its stream, and `Client.Status` shows the lag.

**Shred the stream again** to make it readable. This also erases what came after the first shred. The next key is then made after all of it, with its position.

These values **read as the zero value**, although they are damaged and were sealed with the present key:

- A row whose transaction began before the key's.
- Under a key of v0.223.0: an event written while the application's clock was more than 5 seconds behind the database's, or a later event of the first moments while it was behind by less. A timer that v0.223.0 armed again under the same key, since it keeps the time of the first one.
