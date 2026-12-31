# Move to another key-encryption key without downtime

This is the runbook for whoever moves a service from one key-encryption key to another: from `loom.LocalKeys` to Cloud KMS, to a KMS
key in another region, or to a new local master key. The sealed data stays as it is. Only the wrapping of the data keys in `loom_keys` changes.

**A rewrap alone is not safe while services run.** `loom rewrap` changes the rows, and not the services. An instance that
has only the old key cannot open a data key that was moved, unless it has it cached. So every instance has to open both keys before
the first data key is under the new one.

If nothing that uses the database runs, there is no need for the steps between: stop everything, rewrap, check with `--dry-run`, and start with the new key.

## The sequence

No instance may meet a data key that it cannot open. That holds if you take the steps in this order, and wait where it says so.

| Step | What to do | New data keys are under | An instance opens |
| --- | --- | --- | --- |
| 1 | Make the new key, and give the service the right to encrypt **and** decrypt with it | old | old |
| 2 | Deploy with the old key first and the new one second | old | both |
| 3 | When no instance of before step 2 is left: deploy with the new key first and the old one second | new | both |
| 4 | When no instance of before step 3 is left: `loom rewrap`, with `--dry-run` before and after | new | both |
| 5 | When the last `--dry-run` finds none under the old key: deploy with the new key alone. Disable the old key later, and do not destroy it yet | new | new |

- **"No instance is left" means all that opens the database with `Config.Keys`**: every replica, and also workers, jobs and scripts. An
  old one that only waits for its last request counts too.
- **A rewrap moves the data keys of all services in the database.** If several share one, each of them has to be past step 3 before step 4. A service with a
  database of its own has a sequence of its own, with its own rewrap.
- **After step 3 the deploy to roll back to is that of step 2**, and not one from before it. See to it that an automatic rollback does not go further.

### Step 1: the new key

The service needs both rights, for Cloud KMS `roles/cloudkms.cryptoKeyEncrypterDecrypter` on the key. So does whoever runs `loom rewrap`, who also needs to
decrypt with the old key. Without the right to decrypt, the service could not read what it writes in step 3.

### Step 2: open both, wrap with the old one

```go
keys := loom.MultiKeys(oldKeys, newKeys)          // of any kind
keys, err := gkms.NewMulti(ctx, oldName, newName) // Cloud KMS keys, by name
```

**Do not leave this step out.** If the new key went first at once, an instance that still has the old key alone could not open what its
neighbour has just written. It cannot read those streams, and its log reader does not get past their events, so its projections and processes stop. If you
then roll back, no instance can read those streams.

### Step 3: wrap with the new one

```go
keys := loom.MultiKeys(newKeys, oldKeys)
```

From here on there are data keys that only the new key opens.

### Step 4: move the others

```sh
loom rewrap --db "$DSN" --from-kms "$OLD" --to-kms "$NEW" --dry-run  # how many there are
loom rewrap --db "$DSN" --from-kms "$OLD" --to-kms "$NEW"
loom rewrap --db "$DSN" --from-kms "$OLD" --to-kms "$NEW" --dry-run  # must say: under the old key 0
```

`--from-local` and `--to-local` take a local master key in hex, and `--sqlite FILE` a SQLite file. The services go on meanwhile: they read, and make new streams.
If the last dry run finds data keys under the old key, an instance of before step 3 has made them. Find it, stop it, and do step 4 again. A second run changes only what
came since the first. A run goes over the data keys once: one that is made or replaced meanwhile, by a shred and new data, may be left for the next run. [What a rewrap does](../../README.md#what-a-rewrap-does) has the rest, also when one fails.

### Step 5: the new key alone

Deploy with `newKeys`, or `gkms.New(ctx, newName)`. If several services share the database, each of them has to. After some time, when you are sure not to go back and nothing else uses the old key,
such as a service with another database, disable it. **Do not destroy it while you keep a backup from
before step 4**: the data keys in that backup are under the old one, and nothing else opens them.

## How to go back

Each step can be taken back by the deploy of the step before it. **Go back one step at a time**, and wait at each until no instance of the later one is left.

| From step | Go back like this |
| --- | --- |
| 1 | Nothing uses the new key yet. Leave it, or take the right away |
| 2 | Deploy with the old key alone. This is safe only if no instance of step 3 has run, or after a rewrap back, see below |
| 3 | Deploy with the old key first and the new one second. **Not with the old key alone**: some data keys are under the new one |
| 4 | There is nothing to undo, and a rewrap can be stopped at any time: the instances open both. To go on to the deploy of step 2, go back from step 3. After that do steps 3 **and** 4 again, since new data keys were made under the old key |
| 5 | Enable the old key if it is disabled. Deploy with both keys again, the new one first. **Not the old one first**: the instances with the new key alone could not open what is made then |

To be back **at the old key alone** after step 3 or later. The rewrap moves the data keys of all services in the database, so if several share it, each of them takes every step:

1. Go back step by step to the deploy of step 2, with the old key first.
2. When no instance of any of them is left that wraps with the new key, or that has the new key alone, rewrap the other way. The last dry run must find 0 "under the old key", which here
   is the one after `--from`, the new one:

   ```sh
   loom rewrap --db "$DSN" --from-kms "$NEW" --to-kms "$OLD"
   loom rewrap --db "$DSN" --from-kms "$NEW" --to-kms "$OLD" --dry-run  # must say: under the old key 0
   ```

3. Deploy with the old key alone.

## What the calls to KMS cost

An instance on PostgreSQL asks once for each stream that it reads, and keeps the data key. It empties that cache when it holds more than 16,384. So each restart, and so
each deploy of this sequence, asks again for the streams in use. **On SQLite nothing is cached**: each read or write that needs a data key asks.

| What an instance does | Encrypt | Decrypt |
| --- | --- | --- |
| Opens a data key of its first key | | 1 |
| Opens a data key of its second key, after the first has refused | | 2 |
| Makes a stream with sealed data | 1, with its first key | 1, and one more if it seals a snapshot too |

So the time between steps 3 and 4 costs most: each data key that is not moved yet takes 2 calls, one after the other. Do not leave
long between them. If the old key is in a far region, the call there takes the longest, until step 4 is done.

| Step 4, for each data key | Under the old key | On the new key already |
| --- | --- | --- |
| `--dry-run` | 1: Decrypt (old) | 2: Decrypt (old, refused), Decrypt (new) |
| `loom rewrap` | 2: Decrypt (old), Encrypt (new) | 2: Decrypt (old, refused), Decrypt (new) |

A `loom rewrap` that wraps at least one data key adds 1 Decrypt with the new key, to check that it opens what it has wrapped. A dry run, or a run that finds all on the new key already, does not. Hence **a whole step 4 with N data keys, all under the old key, takes 5N + 1 calls**: N for the
first dry run, 2N + 1 for the rewrap, and 2N for the last dry run. **Each data key that is on the new key before step 4 takes 6 calls**, 2 in each of the three, as do those
that the services made since step 3. A rewrap makes one call after the other, so it takes about 2N times
as long as one call.

For money, Cloud KMS asked $0.03 for 10,000 operations with a symmetric key on 30 December 2026 ([prices](https://cloud.google.com/kms/pricing)). With 100,000 data
keys, step 4 is 500,001 calls, or about $1.50. That page does not say whether a refused call is billed, so it is counted here. A key version that is disabled still
costs its monthly price, until it is destroyed. The calls also count towards the quota of KMS. If that is used up, a read fails with `loom.ErrKeysUnavailable`, and
a rewrap stops, keeps what is done, and can run again.

## What proves it

`TestKeyMove` in [`key_move_test.go`](../../internal/e2e/key_move_test.go) does this on PostgreSQL and SQLite, with local keys: each step and each way back
with an instance of either side at the same time, a rewrap while instances read and write, what happens without step 2 and with a rewrap alone, and the
numbers of calls above. `TestKeyMoveCommands` in [`rewrap_test.go`](../../cmd/loom/rewrap_test.go) runs each `loom rewrap` that is printed here. No test calls a real KMS.
