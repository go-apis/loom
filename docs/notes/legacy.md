# Legacy event migration (`legacy` package)

`github.com/go-apis/loom/legacy` moves a **frozen, exported history** of
events written by the old eventsourcing library (its JSON wire shape) onto
Loom's bus. It is a one-time migration tool, not an indefinite dynamic
bridge: it only ever decodes messages that are in a verified manifest. New
legacy events require a new export, an append-only manifest extension and
a fresh parity run. Keep the legacy library bugfix-only.

## Flow

1. **Export and sanitize.** Export legacy messages in their stable source
   order (the store's own position, never timestamps), strip or redact PII,
   and number them `1..N` as `[]legacy.Entry{Ordinal, Message}`.
2. **Build the manifest.** `legacy.NewManifest(entries)` rejects:
   ordinals that are not exactly `1..N` in the given order (`ErrOrder`);
   two entries with the same identity `(service, namespace, aggregate type,
   aggregate ID, version)` (`ErrDuplicate`); per-stream versions that do not
   run `1, 2, 3, …` in manifest order (`ErrGap`); unknown JSON fields or
   missing identity fields (`ErrInvalid`). Store it with `json.Marshal`;
   `ParseManifest` re-verifies it and rejects any edited content
   (`ErrChanged`) via per-entry SHA-256 and a hash chain head.
3. **Map explicitly.** `legacy.Mapping{Types, Meta}` names the Loom event
   and schema version for every legacy type (unmapped types fail) and maps
   the legacy `by` actor and `metadata` map. `legacy.DefaultMeta` maps `by`
   to `Actor = "<type>:<id>"` plus `correlation_id`/`causation_id`, and
   fails on any other metadata key so nothing is silently dropped.
4. **Parity gate.** `legacy.Verify(ctx, manifest, mapping, replay,
   expected)` folds the mapped envelopes in order with your replay function
   and compares the result with the expected state (canonical JSON
   equality). Only a pass returns a `*legacy.Codec`; there is no other
   constructor, so nothing can be decoded or published before parity holds.
5. **Cut over.** Use the codec as `pubsub.Config{Codec: codec}` and/or
   `codec.Publish(ctx, bus, fromOrdinal)` to replay the history in order.

## Identity and dedup

Each entry keeps its original `Service` and gets `GlobalSeq = -ordinal`.
Loom's log only assigns positive sequences, so the runner's dedup key
(`service:global_seq`) can never collide with a native event, and because
ordinals are unique across the whole manifest, distinct services and
streams never collide either. Retries, redeliveries and re-running
`Publish` reuse the same negative sequence and are deduplicated by
consumers (tested against SQLite). Use **one manifest** per migration of a
given set of services: two independently numbered manifests would reuse the
same negative sequences.

## Codec behaviour

- `Unmarshal` accepts only messages in the manifest whose canonical content
  (sorted keys, compact JSON, UTC timestamp, numbers verbatim) matches;
  unknown identities return `ErrUnknown`, edited ones `ErrChanged`. The
  consumer then parks or redelivers rather than acting on unverified input.
- `Marshal` writes a manifest envelope back as its canonical legacy
  message and refuses native (positive sequence) or altered envelopes. It
  does not translate new Loom events into the legacy shape.

## Extending the manifest

The history should be frozen. If a late append is unavoidable, record
`Len()` and `Head()` of the verified manifest, build the extended manifest,
and require `ext.HasPrefix(len, head)` (or `ext.Extends(old)`) before
running `Verify` again on the **whole** extended manifest. Any insertion,
reordering or edit within the verified prefix fails with `ErrPrefix`. Only
deliver ordinals after the old length (`Publish(ctx, bus, len+1)`); earlier
ones are deduplicated anyway.

## Limitations

- **PII:** the manifest holds full payloads and metadata. Sanitize before
  building it; it is not encrypted, and Loom's `@pii` sealing does not
  apply to these envelopes in transit. Treat manifests and expected-state
  fixtures as sensitive if any real data remains.
- The manifest is held in memory; very large histories should be split by
  migration window, still as one ordinal space.
- Streams must start at version 1 in the manifest; partial histories are
  rejected rather than guessed.
- The parity gate is only as strong as the replay function and expected
  state you provide; derive the expected state from the legacy system, not
  from the replay itself.
