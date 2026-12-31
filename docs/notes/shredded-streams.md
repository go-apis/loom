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

### A field that is `@pii` only in the newer build

The newer build seals such a field when it stores it, also in the dead letter of a timer or a retry that v0.223.0 had stored in plain text. A build on v0.223.0 opens a field only if it declares it `@pii` itself. **So keep the `@pii` declarations that you have added since, in the schema of the build on v0.223.0 too**, with the same `Config.Keys`. Then it reads the right value from a letter and from a retry.

Without the declaration it takes the sealed text (`pii:v1:…`) for the value. If the field is a string, a redrive or a retry gives that text to your code. If your code accepts it, the letter or the retry is removed, and the value with it.

If you cannot keep a declaration, redrive or dismiss the letters that have the field, and let the retries end, while the newer build still runs. That is enough only if they are all that has it sealed. The newer build also seals the field in timers and batches, which have to end first too. **Before removing a `@pii` declaration, also let every affected command plan in `loom_plans` expire or run it under the newer build**: a build without the declaration runs the plan with the sealed text, and the plan is used up. And the newer build seals the field in events of the log, snapshots, records and read models, where it stays sealed.

## A shred while data is in use

An instance can have the erased key cached until it is told of the shred, and a shred can come while a command or a projection works with values that it has just opened. Those values are not mixed with newer ones, and are never sealed under the new key, so an erased value does not come back in a snapshot, record, read model or dead letter. Loom does the work again from its reads: a load, a command with its handler, a plan, a projection's batch, or a stored command, up to five times. This takes no statement unless a key was replaced. A dead letter of an event that was opened before the shred is sealed with the erased key, and so reads as the zero value.

Until it is told, such an instance can still return an erased value that it opens with the cached key, as before. What a handler or a process puts into a new command or event is new data, also if it has it from an old value.

## What is stored after a shred

It depends on whether a value is stored as data or in a text.

**In a text, Loom replaces the values that it recognises. A text can still hold a value, also after a `Shred`.** The texts are the reason of a retry, the error of a dead letter, a dismissal, a failed batch item or a halted projection, and the `Class`, `Code`, `Owner` and `Remedy` of the `WorkflowFailure` of a reaction. [Those of a look](#what-a-shred-does-not-reach) are stored as they are. No shred can reach a text, so Loom looks for the values before it stores one, in [the usual forms](#which-forms-loom-looks-for). A search cannot recognise every form. In `v0.223.0`, which does not search, every text can hold a value. **So a service must not write personal data into a reason or an error.**

**As data, what Loom stores itself after `Shred` has answered holds no erased value that can be read.** Data are the `@pii` fields of events, commands, snapshots, read models and records, and of the envelopes of dead letters, retries and dismissals. They are sealed, and no search is needed for them. The exceptions are [listed below](#what-a-shred-does-not-reach).

In detail:

- The envelope of a dead letter, a retry or a dismissal is sealed with the key that the event was opened with. If that is erased, nothing opens it. A letter whose values rest unsealed is dismissed without them, or sealed with the key from before the shred. No key is made for it.
- In a text, each `@pii` value of the event or the command that is recognised is replaced by `[protected]`. This is done when the text is stored, whether there is a shred or not. A class of Loom's own stays. Values in lists and the keys of maps are looked for too. Names of fields that the type of the event declares stay. In a field of free JSON every name counts as a value. If code of the service panics while Loom looks up the type or the values of an event or a command, the whole text is withheld, and the failure is recorded.
- An error of your code goes back to a caller as it is, wrapped with `%w`, as in `v0.223.0`. Only where Loom records a failure does it ask the error for its text and what it is, and there it catches a panic of its methods: the failure is recorded all the same, with the text if there is one. A zero byte or invalid UTF-8 in the text, which PostgreSQL does not take, is left out or replaced. On the way to a caller Loom asks an error no more often than `v0.223.0`, which matters for one that answers only once. So it is with the error of a function that you give to `Once` or `OnceReconciled`, which is recorded before your reaction gets it. `DismissDeadLetter`, which `v0.223.0` does not have, asks the error of a `KeyWrapper` too.
- A failure is also recorded if a decoder, an encoder, a `New`, a `KeyWrapper` or an `ArchiveStore` panics there, but that [nothing rests unsealed for want of a key](#in-a-dead-letter). A text that cannot be looked through is withheld. **A dismissal goes on after such a panic**: its texts are withheld, and a value that rests unsealed in the letter is left out of the record. (A `KeyWrapper` that answers an error still refuses the dismissal, which can be tried again.)
- **What is not caught: any other panic of your code, also in a method of an error on its way to a caller, goes through Loom and ends the process if nothing of yours catches it, as in `v0.223.0`.** The work of a timer, a `@retry`, a batch's command, a schedule, a hook, a look and a migration is caught as a whole, and fails with the panic.
- If Loom cannot decode an event that has `@pii` fields, a caller gets the decoder's error, as in `v0.223.0`. That can quote the value, and what fails can be a command that has no such value itself. So where Loom recognises that text in what it stores, it puts one of its own in its place, with the type of the event and the Go type of the decoder's error: `decode Told: its data is refused (*time.ParseError)`. It does not say which event or which field it was. If the error has several such errors in it, or a reaction met several before its effect failed, and these texts of Loom's are not all the same, `its data is refused` is stored in the place of each. Loom looks for what the decoder said as it stands, and as `%q`, `%+q` and `encoding/json` write it ([the limits](#what-the-decoder-says-of-an-event)). Of an event without `@pii` fields the decoder's text is stored, as in `v0.223.0`, with [one exception](#what-the-decoder-says-of-an-event).
- If the work of a timer, of a `@retry` or of a batch's command panics, in a service that declares any `@pii` field, the dead letter, the retry or the batch item has the Go type of the panic and not its text: `loom: the command of a timer panicked: a string, which the log has`. A panic can quote whatever the work has read. In a service without such fields the text is stored. That of a look or of a workflow's migration is stored in every service.
- What a letter could not hold is named in its `unkept` with the Go type of the data. The encoder of data with `@pii` fields is asked once: if it fails, panics or answers no JSON object, the letter leaves the data out, as nothing could seal it. The text of the encoder's error, or of the database's, is not stored there.
- A text of your code that is in the store already is looked through again when it goes into another record: when a letter is dismissed, when `SkipStalled` parks the event of a halted projection, and when a retry is written again because its delivery was moved to another version while it ran. If one of the values of the event or the command cannot be read any more, as after a shred, all of these texts are withheld: the error, `Class`, `Code`, `Owner` and `Remedy`, whatever they say. A class of Loom's own stays. Nothing in a record says for sure that its texts were looked through before, since `v0.223.0` beside this release can replace them.

### In a dead letter

Each `@pii` field of a dead letter that this release writes, and of a retry when an event first gets one, is sealed by its name, once, as in `v0.223.0`. So `v0.223.0` runs such a retry and redrives such a letter, if [it declares the field `@pii` too](#a-field-that-is-pii-only-in-the-newer-build). In detail:

- **If the key cannot be had, nothing is written**, whether the `KeyWrapper` answers an error or panics. The event stays where it was and comes again, so its reaction runs again too. So does a timer's command. This is only for what has to be sealed at that moment: an event whose values no key has opened, or what the next point says. `v0.223.0` stores the values in plain text, or ends with the panic.
- **What rests unsealed in the store already is sealed in the letter**: a timer's command from before its field was `@pii`, and a retry that `v0.223.0` has stored unsealed and that has made its last attempt, cannot run, or whose process no longer takes the event. This build has to know the type of the event for that. Three things go into the letter as they are: a value that itself begins with `pii:v1:`, which is taken for a sealed one, data that is no JSON object, which has no field to seal, and on SQLite [a field that a timer or a retry of `v0.223.0` has twice](#what-a-shred-does-not-reach), last as `null`.
- **What an encoder of yours writes under another name than the field's, or beside it, is not sealed** ([more](#what-a-shred-does-not-reach)).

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
- **What the decoder says of an event, in some errors and panics**: [these](#what-the-decoder-says-of-an-event).
- **What your code stores**: the result and the error of an effect, which a fork copies, the last error of a loop's look and the texts of its `WorkflowFailure`, commands and events that it makes, and the reason of a dismissal. In the error of an effect Loom replaces only what it said itself of an event that did not decode, if the call that read the event had the context of the reaction. If the reaction met several such events, [less can be said](#what-is-stored-after-a-shred).
- **The log, traces, and the errors that a call returns.** They are not filtered.
- **Texts from before**: errors that `v0.223.0` stored, with the value, stay until their row goes. A dismissal looks through them again, and so does `SkipStalled`. `Client.Retries` withholds such a reason, unless this build knows that the event has no `@pii` fields, and the next attempt replaces it.
- **A letter or a retry that rests unsealed, which `v0.223.0` or older has stored.** It did so if the key could not be had at that moment. A letter can be read after a shred until it is redriven with success or dismissed: a redrive that fails leaves it as it is. After a shred, dismiss such letters of the stream. **A retry that is stored in plain text stays so when a further attempt fails and arms it again**, also if the key can be had by then. Only the letter that it becomes in the end is sealed, with the key that the stream has by then, or with a new one.
- **A value of a `@pii` field that rests unsealed and itself begins with `pii:v1:`**, in a letter or a retry of `v0.223.0`, or in a command that was stored to run later, by `v0.223.0` or before its field was `@pii`. Loom takes it for a sealed one, as `v0.223.0` does. So it stays in plain text, also in a letter that this release makes of it. As long as the stream has a key, such a command or retry fails and such a letter can be neither redriven nor dismissed.
- **On SQLite, a timer written by `v0.223.0` with a repeated `@pii` field ending in `null` can retain the earlier plaintext in both its new dead letter and its dismissal record.** **A process letter or retry written by `v0.223.0` with a repeated `@pii` field ending in `null` can also retain the earlier plaintext after parking, shredding and dismissal**: the letter as it is, and the retry if its event cannot be decoded. Only an encoder of yours writes a field twice. Loom looks at the last one, which has nothing to seal.
- **What was stored before its field was `@pii`**: an event in the log, a letter or a retry. It rests as it was written.
- **What an encoder of yours (`MarshalJSON`) writes of a `@pii` value under another name than the field's, also one that differs only in case, or in another field, rests in plain text in the log, in timers, batches, dead letters and retries, as in `v0.223.0`**: Loom seals a field by its name.
- **What `v0.223.0` stores beside this release** during a deploy. It seals an erased value with the stream's next key, and leaves values in errors.
- **Copies outside the database**: backups with their keys, and [fixtures](instance-replay.md).

### What the decoder says of an event

If an event with `@pii` fields cannot be decoded, [Loom replaces what the decoder said](#what-is-stored-after-a-shred) in the texts that it stores. The following ones are stored as they came, but for [the values of the event or the command at hand](#which-forms-loom-looks-for) that Loom recognises, and can quote another value. `v0.223.0` stores them too, but for some panics, as the last point says. What an upcast says is [another limit](#what-a-shred-does-not-reach).

- **A text that your code has cut, changed or encoded**, also if it passes on the error with it.
- **The decoder's own error, if your code takes it out of the one that a call returned** (`errors.Unwrap`, `errors.As`) and passes on that alone, or its text. Loom looks for the whole text, which begins with `decode Told: `.
- **The text of one event, in an error that does not have that failure itself.** A letter, a retry, a checkpoint and a batch item know only the error that came back. If a reaction failed on several events, and returns the failure of one with the text of another in it, the text of the other is stored there, unless both say the same. So it is if the error has no such failure at all, but only the text. The record of an effect knows all the failures that the reaction has met by then in calls with its context, whatever the error has of them, and the text of each is replaced there.
- **The text in an error of yours that does not lead Loom to the failure in it**, everywhere but in the record of an effect. Loom goes through an error by its `Unwrap`. If the type of your error has none, or one that panics or gives the cause only once, the text can be stored. Before Loom makes the text of a letter or a retry it has asked the error what it is, as `v0.223.0` does, and a cause that is given only once is gone by then.
- **The text in the failure of an event without `@pii` fields, if its decoder itself loads an event with them and returns that failure.** The record of an effect replaces it if that load had the context of the reaction.
- **In the record of an effect, the text of an event that was read without the context of the reaction**, also if the effect returns that failure itself.
- **In a letter or a retry, the error of a `Reconcile` hook, or of the lookup of `OnceReconciled`**, if the effect stays in doubt and that error is such a failure. The error that says the effect is in doubt holds only the text of the other.
- **The `Class`, `Code`, `Owner` and `Remedy` of the `WorkflowFailure` of a look.** In those that a letter or a retry has of a reaction, the text is replaced if the error has the failure itself in it, as its `Cause` for one.
- **The text of a panic, where Loom stores it.** That of a look or of a workflow's migration is stored in every service. That of a timer, a `@retry` or a batch's command is stored in a service that declares no `@pii` field, which can still have read such an event through the client of another service. In a service that declares one, only its Go type is. `v0.223.0` stores the text of a look's panic. It has no such migrations, and its process ends with a panic of the others.

**What is replaced of an event without `@pii` fields.** Its text is stored as in `v0.223.0`, but for the values at hand, as above. The exception is a failure beside that of an event with `@pii` fields, in one error or in the reaction whose effect is recorded. If the text of the one with `@pii` fields is the same as that of the other, or a part of it, it is replaced in both: a text does not tell which event it is of. Both failures count when Loom looks if [its own texts are all the same](#what-is-stored-after-a-shred).

**What Loom asks the decoder's error.** For its text once, as it wraps it, and what is stored is made of that. The type of the error is taken then too. The record of an effect asks it nothing more, but that `OnceReconciled` asks whether the error is an `EffectNotExecuted`. When Loom records a failure elsewhere, it asks the whole error what it is, with `errors.Is` and `errors.As`. These call the methods `Is`, `As` and `Unwrap` of the decoder's error, if it has them, and more than once. `v0.223.0` does so too for a letter and a retry. So these methods have to be safe to call while other code of yours works on the error.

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
