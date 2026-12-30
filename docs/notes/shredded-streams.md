# A shredded stream that gets new personal data

`Shred` deletes a stream's data key, and what was sealed with it reads as the zero value. The stream itself goes on. The next `@pii` value that is written for it makes a new key: what is newer than the key opens, and what is older stays erased. This holds for every read of the stream: loads, commands, projections, records, rebuilds, snapshot backfills, replay verification, comparisons, the recovery check, and commands that were stored to run later.

A sealed value does not say which key it was sealed with. One of the erased key fails to open just as a damaged one does. Loom gives the zero value only if the value is known to be older than the key. Anything else that does not open is an error, also in a shredded stream, and so is a key that cannot be read or unwrapped. [One kind of snapshot](snapshot-shape.md#snapshots-from-before-this-change) can hide such an error from a load. An error changes nothing.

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

## Going back to v0.223.0

v0.223.0 does not read `minted_after`. It loads a stream that was shredded and then got new `@pii` data only from a snapshot that is newer than the erased values, and is sealed with the new key or has no sealed field. Without one, loads and commands of the stream fail there with `message authentication failed`. So does a read of its read models and records that were sealed before the shred. A projection or a process that has yet to pass an erased event stops there. So does a rebuild, once it has emptied the read model: do not start one there.

Once the last instance of the service's newer build has stopped, this lists its streams that can be affected, here for the service `orders`. It also lists many that are not, since a key that v0.223.0 made, also beside the newer build, does not say what is older. A record that has stored no event is not in it:

```sql
SELECT DISTINCT aggregate_type, namespace, aggregate_id FROM loom_events
WHERE service = 'orders' AND aggregate_id IN (
  SELECT k.stream_id FROM loom_keys k JOIN loom_events e ON e.service = k.service AND e.aggregate_id = k.stream_id
  WHERE k.service = 'orders' AND (k.minted_after IS NULL OR e.global_seq <= k.minted_after));
```

Read each with the service's build on v0.223.0: an aggregate with `Client.Load`, a record with `Client.Record`. If one fails with `message authentication failed`:

1. If its aggregate has `@snapshot`, run `backfill-snapshots --aggregate NAME --rebuild --apply` of the service's newer build, on SQLite while the service is stopped, and read it again.
2. If it still fails, leave it until you upgrade again, or `Shred` it again. **That also erases the new data**, and it may help only until the stream gets `@pii` data once more.

## A shred while data is in use

An instance can have the erased key cached until it is told of the shred, and a shred can come while a command or a projection works with values that it has just opened. Those values are not mixed with newer ones, and are never sealed under the new key, so an erased value does not come back in a snapshot, record, read model or dead letter. Loom does the work again from its reads: a load, a command with its handler, a plan, a projection's batch, or a stored command, up to five times. This takes no statement unless a key was replaced. A dead letter of an event that was opened before the shred is sealed with the erased key, and so reads as the zero value.

Until it is told, such an instance can still return an erased value that it opens with the cached key, as before. What a handler or a process puts into a new command or event is new data, also if it has it from an old value.

## What is stored after a shred

It depends on whether a value is stored as data or in a text.

**In a text, Loom replaces the values that it recognises. A text can still hold a value, also after a `Shred`.** The texts are the reason of a retry, the error of a dead letter, a dismissal, a failed batch item or a halted projection, and the `Class`, `Code`, `Owner` and `Remedy` of a `WorkflowFailure`. No shred can reach a text, so Loom looks for the values before it stores one, in [the usual forms](#which-forms-loom-looks-for). A search cannot recognise every form. In `v0.223.0`, which does not search, every text can hold a value. **So a service must not write personal data into a reason or an error.**

**As data, what Loom stores itself after `Shred` has answered holds no erased value that can be read.** Data are the `@pii` fields of events, commands, snapshots, read models and records, and of the envelopes of dead letters, retries and dismissals. They are sealed, and no search is needed for them. The exceptions are [listed below](#what-a-shred-does-not-reach).

In detail:

- The envelope of a dead letter, a retry or a dismissal is sealed with the key that the event was opened with. If that is erased, nothing opens it. A letter whose values rest unsealed is dismissed without them, or sealed with the key from before the shred. No key is made for it.
- In a text, each `@pii` value of the event or the command that is recognised is replaced by `[protected]`. This is done when the text is stored, whether there is a shred or not. A class of Loom's own stays. Values in lists and the keys of maps are looked for too. Names of fields that the type of the event declares stay. In a field of free JSON every name counts as a value. If code of the service panics while Loom looks up the type or the values of an event or a command, the whole text is withheld, and the failure is recorded.
- If a method of your error panics (`Error`, `Is`, `As` or `Unwrap`), at whichever call, the failure of a command, of a policy, of a reaction, of a stored event, of a fold, of a look or of a migration is recorded all the same, with the text if there is one. So it is if the error panics with itself, which `fmt` does not catch. Loom takes the text once, where the error comes in, and calls a method of it only where a panic is caught. If an error type of your own is in it, what a call returns holds that text, and `errors.Is` and `errors.As` still find your error; `errors.Unwrap` does not. If a method panics already when the error comes in, they do not find it either. (What you give to an effect, as `Once` or `Do`, is part of your reaction: such an error that it returns is a panic of the reaction.)
- If your code panics while Loom records a failure or a dismissal, that is recorded all the same: in a decoder, an encoder or a `New`, in `Error`, `Is`, `As` or `Unwrap` of an error, and in a `KeyWrapper` or an `ArchiveStore` that Loom reads or seals with. A text that cannot be looked through is withheld. **A dismissal goes on after such a panic**: its texts are withheld, and a value that rests unsealed in the letter is left out of the record. (A `KeyWrapper` that answers an error still refuses the dismissal, which can be tried again.) The log has the text of the panic and the stack.
- **What is not caught: a panic of your code outside of these, and of the work of a timer or a `@retry`, a schedule, a hook, a look and a migration, goes through Loom and ends the process if nothing of yours catches it, as in `v0.223.0`.**
- If Loom cannot decode an event that has `@pii` fields, the error names the type of the event, the field, and the Go type of the decoder's error: `event at version 3: decode Told: its field "tin" is refused (*time.ParseError)`. The text of that error can quote the value, and what fails can be a command that has no such value itself. A caller gets the cause with `errors.As`.
- If the work of a timer or of a `@retry` panics, in a service that declares any `@pii` field, the dead letter or the retry has the Go type of the panic and not its text: `loom: the command of a timer panicked: a string, which the log has`. A panic can quote whatever the work has read. In a service without such fields the text is stored.
- What a letter could not hold is named in its `unkept` with the Go type of the data. The text of the encoder's error, or of the database's, is not stored there.
- A text of your code that is in the store already is looked through again when it goes into another record: when a letter is dismissed, when `SkipStalled` parks the event of a halted projection, and when a retry is written again because its delivery was moved to another version while it ran. If one of the values of the event or the command cannot be read any more, as after a shred, all of these texts are withheld: the error, `Class`, `Code`, `Owner` and `Remedy`, whatever they say. A class of Loom's own stays. Nothing in a record says for sure that its texts were looked through before, since `v0.223.0` beside this release can replace them.

### Which forms Loom looks for

These are the usual ones, and Loom looks for no others. **It is a help and no guarantee: a search cannot recognise every form that a value can take in a text.** Case does not matter, as `strings.ToUpper`, `ToLower` or `ToTitle` change it, letter by letter:

- As it stands in the event's JSON: a text, a number, a time as in RFC 3339, a `[]byte` in base64.
- As `fmt` prints the Go value by default: a number as a `float64` or a `float32` too (`1.234567e+06`), a `time.Time` as its `String` method does, a `[]byte` as its text and as a list of numbers (`[111 112]`).
- Each of these as it is between the quotes of `%q`, and of `json.Marshal`.
- If a value is a boolean, the words `true` and `false`, both: the one that was left would tell the other.

A form of fewer than four characters, and `true` and `false`, are looked for only as a word of their own, with no letter or digit beside them. White space alone is looked for only as it is between quotes (`\n`).

## What a shred does not reach

- **A value in a text that Loom did not recognise**, in a reason, an error or the texts of a `WorkflowFailure`. Loom replaces the values that it recognises, and looks for [the usual forms](#which-forms-loom-looks-for). A search cannot recognise every form, so a text can still hold a value, also after a `Shred`, as every text in `v0.223.0` can. A service must not write personal data into a reason or an error. What is sealed as data is not affected.
- **What a decoder says of a state or in an upcast, and what an encoder says.** If a snapshot, a record or a read model cannot be decoded, or an upcast returns an error, a stored error has that text. So it is if JSON cannot be made of a state, a record or a read model, or of an event or a command that your code has made. The decoder or encoder can quote a value there. Loom replaces those of the event or the command that it worked on, and knows no others. `v0.223.0` stores the text too.
- **A value that your code has changed or has from elsewhere**, in such a text: put into another form, changed by an upcast of a stored command, cut, said in other words (`not eligible` for a boolean), or read from a state, another stream or another service. So is a value of fewer than four characters inside a word.
- **What your code stores**: the result and the error of an effect, which a fork copies, the last error of a loop's look, commands and events that it makes, and the reason of a dismissal.
- **The log, traces, and the errors that a call returns.** They are not filtered.
- **Texts from before**: errors that `v0.223.0` stored, with the value, stay until their row goes. A dismissal looks through them again, and so does `SkipStalled`. `Client.Retries` withholds such a reason, unless this build knows that the event has no `@pii` fields, and the next attempt replaces it.
- **A letter or a retry that rests unsealed.** Loom stores one like that if its key could not be had at that moment, since it does not drop work: `v0.223.0` for any event, this release only for an event whose values are not sealed in the log either. It can be read after a shred until it is redriven with success or dismissed, and a redrive or a retry that fails again stores the values once more, sealed with the key that the stream has by then, or with a new one. `v0.223.0` does the same. After a shred, dismiss such letters of the stream.
- **An event from before its field was `@pii`.** It rests in the log as it was written.
- **What `v0.223.0` stores beside this release** during a deploy. It seals an erased value with the stream's next key, and leaves values in errors.
- **Copies outside the database**: backups with their keys, and [fixtures](instance-replay.md).

## When it is too close to tell

These values **fail to open**, although they were sealed with the erased key:

- An event of a dispatch that was under way during the `Shred`, if it commits after the new key was made. The same goes for a dispatch on an instance that has not yet been told of the shred. A client that was never started is not told at all: it keeps the key that it has read for as long as it lives.
- A row whose transaction began after the new key's did, but was sealed with the old one. A projection's row is right again after a rebuild.
- Under a key of v0.223.0: an event of an application whose clock is ahead of the database's by more than the time between the event and the key. On SQLite, also one that is the stream's last event before the key and less than 5 seconds older.

**An event that does not open stops every projection and process of the service**, for all streams, because they read one log. The `log reader failed` error names the event and its stream, and `Client.Status` shows the lag.

**A load does not fail if v0.223.0 saved a snapshot after such an event, and that snapshot and every event after it open.** It takes these, as v0.223.0 does ([the exception](snapshot-shape.md#snapshots-from-before-this-change)). A projection, a process, a rebuild and a backfill read the event itself, and still fail.

**Shred the stream again** to make it readable. This also erases what came after the first shred. The next key is then made after all of it, with its position.

These values **read as the zero value**, although they are damaged and were sealed with the present key:

- A row whose transaction began before the key's.
- Under a key of v0.223.0: an event written while the application's clock was more than 5 seconds behind the database's, or a later event of the first moments while it was behind by less. A timer that v0.223.0 armed again under the same key, since it keeps the time of the first one.
