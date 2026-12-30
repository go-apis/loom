package loom

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// @pii fields are encrypted at rest under a per-stream data key
// (AES-256-GCM), so the immutable log stops being a liability: deleting the
// key — Shred — makes every copy of that stream's PII (events, snapshots,
// read models, records, parked envelopes) permanently unreadable, which is
// how you erase a person from an append-only store. Data keys are wrapped
// by a KeyWrapper (a local master key today, a KMS tomorrow) and stored in
// loom_keys.
//
// What decrypts and what doesn't: folds, typed reads (Load, Entity, Record,
// and their GET endpoints) see plaintext; raw list queries and the log
// browser return ciphertext as stored (filters can't match PII fields).
// After a shred, decrypting yields the field's zero value — replays and
// rebuilds keep working, redacted. New @pii data for the stream makes a new
// key: what was sealed before that key reads as the zero value, and what was
// sealed after it opens (pii_replaced.go).

const piiPrefix = "pii:v1:"

// KeyWrapper protects per-stream data keys at rest. Implementations wrap
// with a KMS or a local master key.
type KeyWrapper interface {
	Wrap(ctx context.Context, dek []byte) ([]byte, error)
	Unwrap(ctx context.Context, wrapped []byte) ([]byte, error)
}

// LocalKeys wraps data keys with a local AES-256-GCM master key (32 bytes).
// Ship the master key from your secret manager; rotate by re-wrapping
// loom_keys rows.
func LocalKeys(masterKey []byte) (KeyWrapper, error) {
	if len(masterKey) != 32 {
		return nil, fmt.Errorf("loom: LocalKeys wants a 32-byte master key, got %d", len(masterKey))
	}
	return &localKeys{key: masterKey}, nil
}

type localKeys struct{ key []byte }

func (l *localKeys) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	return seal(l.key, dek)
}

func (l *localKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	return open(l.key, wrapped)
}

func seal(key, plaintext []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return gcm.Seal(nonce, nonce, plaintext, nil), nil
}

func open(key, sealed []byte) ([]byte, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	if len(sealed) < gcm.NonceSize() {
		return nil, fmt.Errorf("ciphertext too short")
	}
	return gcm.Open(nil, sealed[:gcm.NonceSize()], sealed[gcm.NonceSize():], nil)
}

// SQLite has no xmin. Conservatively treat all key reads as uncommitted
// there, so a rolled-back key or alias can never escape into the cache.
func (c *Client) keyUncommittedSQL() string {
	if c.pool == nil {
		return "TRUE"
	}
	return `(xmin::text::bigint = txid_current_if_assigned() % 4294967296) IS TRUE`
}

// dataKey is a stream's data key, unwrapped, with what its row tells of when it
// was made.
type dataKey struct {
	dek       []byte
	namespace string // it is stored under, see keyHome
	created   time.Time
	// mintedAfter is the last event of the service that was committed when the
	// key was made, 0 if there was none. It is -1 for a key that a release
	// without that column made.
	mintedAfter int64
}

// dek returns the stream's data key, minting one when create is set. A nil
// key with no error means the stream was shredded (or never had PII).
//
// q is the connection or transaction the caller already holds; the key is
// read (and minted) on it, never on a second pooled connection. A caller
// holding one connection while dek waited for another is a hold-and-wait:
// with every pooled connection held by such a caller, the pool deadlocks
// (readLog decrypting with its rows open was the case that hung).
//
// Minting or reading a key wrapped by a real KMS calls out over the
// network (KeyWrapper.Wrap/Unwrap), which can block for as long as the
// KMS lets it. appendEvents resolves every event's key through this
// before it takes the service's log lock, never while holding it, and
// handleCommand does the same for a due snapshot's StatePII via
// sealSnapshot before calling appendEvents: a slow KMS call under that
// lock would hang every other dispatch to the service behind it.
//
// Inside a transaction a minted key commits or rolls back with the writes
// it seals, so it is cached only once it is known to be committed: a key
// this transaction inserted (xmin is its own xid) is used but not cached,
// and the next read after the commit caches it. A key that was just minted is
// not cached either way.
//
// A fork's stream has no key of its own: it reads and writes under the
// key of the stream it was forked from (keyHome), so the key is cached,
// minted and shredded at that home.
//
// In a unit of work it is the same key each time, or errKeyReplaced
// (pii_unit.go). None is minted then: the unit has values of the erased one.
func (c *Client) dek(ctx context.Context, q querier, namespace string, id uuid.UUID, create bool) (*dataKey, error) {
	use := keyUseOf(ctx)
	was := use.key(namespace, id)
	key, err := c.currentDEK(ctx, q, namespace, id, create && was == nil)
	if err != nil {
		return nil, err
	}
	if was != nil && !use.use(namespace, id, key) {
		// Either of the two can be the one that was cached for too long.
		c.dropStream(ctx, q, namespace, id)
		return nil, errKeyReplaced
	}
	return key, nil
}

// dropStream forgets what is cached of a stream's key.
func (c *Client) dropStream(ctx context.Context, q querier, namespace string, id uuid.UUID) {
	if home, err := c.keyHome(ctx, q, namespace, id); err == nil {
		c.dropDEK(home, id.String())
	}
	c.dropDEK(namespace, id.String())
}

func (c *Client) currentDEK(ctx context.Context, q querier, namespace string, id uuid.UUID, create bool) (*dataKey, error) {
	namespace, err := c.keyHome(ctx, q, namespace, id)
	if err != nil {
		return nil, err
	}
	cacheKey := namespace + "/" + id.String()
	c.dekMu.Lock()
	epoch := c.dekEpoch
	if k, ok := c.deks[cacheKey]; ok {
		c.dekMu.Unlock()
		return k, nil
	}
	c.dekMu.Unlock()

	key := &dataKey{namespace: namespace}
	var wrapped []byte
	var uncommitted bool // inserted by q's own still-open transaction
	read := func() error {
		return q.QueryRow(ctx, `
			SELECT wrapped_dek, created_at, COALESCE(minted_after, -1), `+c.keyUncommittedSQL()+`
			FROM loom_keys WHERE service=$1 AND namespace=$2 AND stream_id=$3`,
			c.reg.Service, namespace, id).Scan(&wrapped, &key.created, &key.mintedAfter, &uncommitted)
	}
	err = read()
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if !create {
			return nil, nil
		}
		fresh := make([]byte, 32)
		if _, err := rand.Read(fresh); err != nil {
			return nil, err
		}
		w, err := shielded(ctx, c.log, "the KeyWrapper", func() ([]byte, error) { return c.keys.Wrap(ctx, fresh) })
		if err != nil {
			return nil, err
		}
		// Appends commit in the order of global_seq (lockLog), so whatever has
		// at most minted_after was sealed before this key was there to seal it.
		// A losing racer reads the winner's key back.
		err = q.QueryRow(ctx, `
			INSERT INTO loom_keys (service, namespace, stream_id, wrapped_dek, minted_after)
			VALUES ($1,$2,$3,$4,(SELECT COALESCE(max(global_seq), 0) FROM loom_events WHERE service=$1)) ON CONFLICT DO NOTHING
			RETURNING wrapped_dek, minted_after`,
			c.reg.Service, namespace, id, w).Scan(&wrapped, &key.mintedAfter)
		switch {
		case err == nil:
			uncommitted = true // or as good as: created is not read
		case errors.Is(err, pgx.ErrNoRows):
			if err := read(); err != nil {
				return nil, err
			}
		default:
			return nil, err
		}
	case err != nil:
		return nil, err
	}

	if refused, _ := ctx.Value(keyRefused{}).(*unwrapError); refused != nil {
		return nil, refused
	}
	key.dek, err = shielded(ctx, c.log, "the KeyWrapper", func() ([]byte, error) { return c.keys.Unwrap(ctx, wrapped) })
	if err != nil {
		return nil, &unwrapError{wrapf("loom: unwrap data key for %s/%s: %w", namespace, id, err)}
	}
	if uncommitted {
		return key, nil
	}
	c.dekMu.Lock()
	if len(c.deks) > 16384 { // crude cap; keys re-fetch cheaply
		c.deks = map[string]*dataKey{}
	}
	if epoch == c.dekEpoch {
		c.deks[cacheKey] = key
	}
	c.dekMu.Unlock()
	return key, nil
}

func (c *Client) dropDEK(namespace, id string) {
	c.dekMu.Lock()
	c.dekEpoch++
	delete(c.deks, namespace+"/"+id)
	delete(c.keyHomes, namespace+"/"+id)
	c.dekMu.Unlock()
}

// keyHome is the namespace whose data key a stream's @pii fields are
// sealed under: its own, or for a fork (ForkStream) the namespace of the
// stream it was forked from, read from loom_key_aliases. A fork shares
// its source's key rather than holding a copy, so shredding the source
// shreds the fork's copies of the person's data too: there is one key
// to delete, wherever the data was copied. Shredding a fork deletes its
// alias alone, so the fork reads redacted and the source is untouched.
//
// An alias never changes once written, so it is cached; one this
// transaction inserted is used but not cached until committed, as dek
// does with keys. ForkStream's notify evicts a stale "no alias" on
// every instance.
func (c *Client) keyHome(ctx context.Context, q querier, namespace string, id uuid.UUID) (string, error) {
	cacheKey := namespace + "/" + id.String()
	c.dekMu.Lock()
	epoch := c.dekEpoch
	home, ok := c.keyHomes[cacheKey]
	c.dekMu.Unlock()
	if ok {
		return home, nil
	}
	home = namespace
	var uncommitted bool
	err := q.QueryRow(ctx, `
		SELECT of_namespace, `+c.keyUncommittedSQL()+`
		FROM loom_key_aliases WHERE service=$1 AND namespace=$2 AND stream_id=$3`,
		c.reg.Service, namespace, id).Scan(&home, &uncommitted)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	if uncommitted {
		return home, nil
	}
	c.dekMu.Lock()
	if len(c.keyHomes) > 16384 {
		c.keyHomes = map[string]string{}
	}
	if epoch == c.dekEpoch {
		c.keyHomes[cacheKey] = home
	}
	c.dekMu.Unlock()
	return home, nil
}

// encryptFields seals the named top-level fields of a JSON document under
// the stream's data key, but for null. What looks sealed is sealed too: it is a value of the service that begins like that. Who has a document
// with fields that Loom has sealed names the others (unsealed).
//
// Sealing a field may mint or unwrap the stream's key (dek), a KeyWrapper
// call that can reach a KMS over the network. Callers that also hold a
// lock meant to be held only briefly (appendEvents and the service's log
// lock, including a snapshot's StatePII via sealSnapshot) must call this
// before taking it, not after.
func (c *Client) encryptFields(ctx context.Context, q querier, namespace string, id uuid.UUID, data []byte, fields []string) ([]byte, error) {
	if len(fields) == 0 {
		return data, nil
	}
	if c.keys == nil {
		return nil, fmt.Errorf("loom: schema declares @pii but Config.Keys is not set")
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	var key *dataKey
	redacted := rebuildRedacted(ctx, namespace, id)
	if redacted {
		// The rebuild found the stream without a key, and must not make one.
		// If a dispatch has made one since, there are newer values to keep.
		var err error
		if key, err = c.dek(ctx, q, namespace, id, false); err != nil {
			return nil, err
		}
	}
	for _, f := range fields {
		raw, ok := doc[f]
		if redacted && key == nil {
			delete(doc, f)
			continue
		}
		if !ok || string(raw) == "null" {
			continue
		}
		if key == nil {
			var err error
			if key, err = c.dek(ctx, q, namespace, id, true); err != nil {
				return nil, err
			}
		}
		if !keyUseOf(ctx).use(namespace, id, key) {
			return nil, errKeyReplaced
		}
		var err error
		if doc[f], err = key.sealField(raw); err != nil {
			return nil, err
		}
	}
	// Never data as it came: it can have a field twice, and only the last one is in doc.
	return json.Marshal(doc)
}

// decryptFields opens the named fields. A shredded stream (no key) redacts:
// the fields are dropped, decoding to zero values, so folds and rebuilds
// keep working without the PII. So does a field that was sealed before the
// stream's present key was made, as when tells it.
func (c *Client) decryptFields(ctx context.Context, q querier, namespace string, id uuid.UUID, data []byte, fields []string, when sealedWhen) ([]byte, error) {
	if len(fields) == 0 {
		return data, nil
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	sealed := false
	for _, f := range fields {
		if raw, ok := doc[f]; ok && isSealed(raw) {
			sealed = true
			break
		}
	}
	if !sealed {
		return data, nil
	}
	var opened map[string]json.RawMessage
	err := c.withOneKey(ctx, func(ctx context.Context) error {
		opened = maps.Clone(doc)
		key, err := c.dek(ctx, q, namespace, id, false)
		if err != nil {
			return err
		}
		_, err = c.openPIIFields(ctx, q, namespace, id, opened, fields, key, when)
		return err
	})
	if err != nil {
		return nil, err
	}
	return json.Marshal(opened)
}

// writesItself is whether a type has an encoder of its own. That can write the value of a @pii field anywhere, and not only under the name
// of the field, so a dead letter has what it wrote sealed as a whole. It is so too if the type is not known, since the service's code panicked.
func writesItself(t reflect.Type, unknown error) bool {
	encoder := reflect.TypeFor[json.Marshaler]()
	return unknown != nil || t != nil && (t.Implements(encoder) || reflect.PointerTo(t).Implements(encoder))
}

// sealWhole seals a document under the stream's key, and not only fields of it.
func (c *Client) sealWhole(ctx context.Context, q querier, namespace string, id uuid.UUID, doc []byte) (json.RawMessage, error) {
	var sealed struct {
		Doc json.RawMessage `json:"doc"`
	}
	raw, err := c.encryptFields(ctx, q, namespace, id, slices.Concat([]byte(`{"doc":`), doc, []byte(`}`)), []string{"doc"})
	if err == nil {
		err = json.Unmarshal(raw, &sealed)
	}
	return sealed.Doc, err
}

// sealStored is a document from the store as a dead letter has it: with those of fields sealed that are not yet, and then as a whole if that is asked.
func (c *Client) sealStored(ctx context.Context, q querier, namespace string, id uuid.UUID, raw json.RawMessage, fields []string, whole bool) (json.RawMessage, error) {
	if isSealed(raw) {
		return raw, nil // as a whole
	}
	var doc map[string]json.RawMessage
	_ = json.Unmarshal(raw, &doc)
	plain := slices.DeleteFunc(unsealed(raw, fields), func(name string) bool { return len(doc[name]) == 0 || string(doc[name]) == "null" })
	if len(plain) > 0 {
		var err error
		if raw, err = c.encryptFields(ctx, q, namespace, id, raw, plain); err != nil {
			return nil, err
		}
	}
	if !whole || len(raw) == 0 || string(raw) == "null" {
		return raw, nil
	}
	return c.sealWhole(ctx, q, namespace, id, raw)
}

// errWholeErased is that the key of what sealWhole has sealed was shredded.
var errWholeErased = errors.New("loom: this dead letter or retry cannot run again, since what it holds was erased with its stream's key")

// openWhole opens what sealWhole has sealed. For any other document, whole is false.
func (c *Client) openWhole(ctx context.Context, q querier, namespace string, id uuid.UUID, raw json.RawMessage, when sealedWhen) (doc json.RawMessage, whole bool, err error) {
	if !isSealed(raw) {
		return raw, false, nil
	}
	fields := map[string]json.RawMessage{"doc": raw}
	opened, err := json.Marshal(fields)
	if err == nil {
		opened, err = c.decryptFields(ctx, q, namespace, id, opened, []string{"doc"}, when)
	}
	if err != nil {
		return nil, true, err
	}
	clear(fields)
	if err := json.Unmarshal(opened, &fields); err != nil {
		return nil, true, err
	}
	if fields["doc"] == nil {
		return nil, true, errWholeErased
	}
	return fields["doc"], true, nil
}

func isSealed(raw json.RawMessage) bool {
	var s string
	return json.Unmarshal(raw, &s) == nil && strings.HasPrefix(s, piiPrefix)
}

// unsealed are those of fields that data, a document from the store, does not have sealed.
func unsealed(data []byte, fields []string) []string {
	var doc map[string]json.RawMessage
	_ = json.Unmarshal(data, &doc)
	return slices.DeleteFunc(slices.Clone(fields), func(name string) bool { return isSealed(doc[name]) })
}

// decryptEventData opens an event payload's @pii fields before decoding.
func (c *Client) decryptEventData(ctx context.Context, q querier, namespace string, id uuid.UUID, eventType string, data []byte, when sealedWhen) ([]byte, error) {
	def := c.reg.eventDef(eventType)
	if def == nil || len(def.PII) == 0 {
		return data, nil
	}
	return c.decryptFields(ctx, q, namespace, id, data, def.PII, when)
}

// Shred deletes a stream's data key: every @pii field ever written for it —
// events, snapshots, read models, records, parked envelopes — becomes
// permanently unreadable and reads as the zero value from here on. Uploaded
// files live outside the key's reach, so they are deleted outright (the
// stream prefix scopes them). This is the erasure lever for an append-only
// store; there is no unshred.
//
// It does not reach a text, such as the error of a dead letter or the reason of a retry.
// Loom replaces the values that it recognises there before it stores one, but a search cannot
// recognise every form: do not write personal data into a reason or an error.
//
// The stream goes on: new @pii data makes a new key and is readable, and what
// was sealed before stays erased. A dispatch that is under way during the shred
// may still commit an event under the erased key. While the stream has no key
// that event is redacted like the others; pii_replaced.go has what happens once
// there is a new one.
func (c *Client) Shred(ctx context.Context, namespace string, id uuid.UUID) error {
	ctx, leave, err := c.enter(ctx, "shred")
	if err != nil {
		return err
	}
	defer leave()
	if c.blobs != nil {
		if err := c.blobs.DeletePrefix(ctx, c.shredPrefix(namespace, id)); err != nil {
			return fmt.Errorf("loom: shred %s/%s files: %w", namespace, id, err)
		}
	}
	// Serialize erasure against each online rebuild batch. A durable epoch
	// covers remote clients even if notifications are delayed or lost.
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `INSERT INTO loom_shred_epochs(service,epoch) VALUES ($1,1)
 ON CONFLICT(service) DO UPDATE SET epoch=loom_shred_epochs.epoch+1`, c.reg.Service); err != nil {
		return err
	}
	for _, stmt := range []string{
		`DELETE FROM loom_key_aliases WHERE service=$1 AND namespace=$2 AND stream_id=$3`,
		`DELETE FROM loom_keys WHERE service=$1 AND namespace=$2 AND stream_id=$3`,
	} {
		if _, err := tx.Exec(ctx, stmt, c.reg.Service, namespace, id); err != nil {
			return err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.dropDEK(namespace, id.String())
	// buffered events were decrypted pre-shred; drop them so folds and
	// rebuilds re-read (and re-decrypt to redacted) from the log
	c.fan.flush()
	if c.pool == nil {
		return nil
	}
	// other instances drop their cached key via LISTEN/NOTIFY
	_, _ = c.db.Exec(ctx, `SELECT pg_notify($1, $2)`, "loom_"+c.reg.Service, "shred:"+namespace+":"+id.String())
	return nil
}

// piiForCommand names a command's sealed payload fields.
func (r *Registry) piiForCommand(name string) []string {
	if _, def := r.aggregateForCommand(name); def != nil {
		return def.PII
	}
	if _, def := r.recordForCommand(name); def != nil {
		return def.PII
	}
	return nil
}

// sealCommand encrypts a command's @pii fields under its target stream's
// key — commands rest in timers and batch items.
func (c *Client) sealCommand(ctx context.Context, q querier, cmd Command, raw []byte) ([]byte, error) {
	fields := c.reg.piiForCommand(cmd.LoomCommand())
	if len(fields) == 0 {
		return raw, nil
	}
	ns, id := cmd.CommandTarget()
	return c.encryptFields(ctx, q, ns, id, raw, fields)
}

// openCommand decrypts a stored command's @pii fields; the target rides
// plaintext inside the JSON.
func (c *Client) openCommand(ctx context.Context, q querier, cmdType string, raw []byte, when sealedWhen) ([]byte, error) {
	fields := c.reg.piiForCommand(cmdType)
	if len(fields) == 0 {
		return raw, nil
	}
	var target struct {
		Namespace   string    `json:"namespace"`
		AggregateID uuid.UUID `json:"aggregate_id"`
	}
	if err := json.Unmarshal(raw, &target); err != nil {
		return nil, err
	}
	return c.decryptFields(ctx, q, target.Namespace, target.AggregateID, raw, fields, when)
}

func (r *Registry) hasPII() bool {
	for _, e := range r.Events {
		if len(e.PII) > 0 {
			return true
		}
	}
	for _, a := range r.Aggregates {
		for _, def := range a.Commands {
			if len(def.PII) > 0 {
				return true
			}
		}
	}
	for _, rec := range r.Records {
		for _, def := range rec.Commands {
			if len(def.PII) > 0 {
				return true
			}
		}
	}
	for _, a := range r.Aggregates {
		if len(a.StatePII) > 0 {
			return true
		}
	}
	for _, rec := range r.Records {
		if len(rec.StatePII) > 0 {
			return true
		}
	}
	for _, p := range r.Projections {
		if len(p.PII) > 0 {
			return true
		}
	}
	return false
}

// RedactSecrets replaces @secret fields of a state document with a stable
// fingerprint ("secret:sha256:xxxxxxxx") before it leaves the process. The
// fingerprint is derived from the plaintext, so clients can tell "configured"
// from "absent" and detect rotation without ever seeing the value.
// In-process reads (Load, Record in handlers and processes) are untouched;
// the HTTP API and the GraphQL gateway apply this on every read they serve.
// Exported for custom resolvers that load aggregates and hand state to
// callers outside the process.
func RedactSecrets(state any, fields []string) any {
	if len(fields) == 0 || state == nil {
		return state
	}
	raw, err := json.Marshal(state)
	if err != nil {
		return state
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(raw, &doc); err != nil {
		return state
	}
	for _, f := range fields {
		v, ok := doc[f]
		if !ok || string(v) == "null" {
			continue
		}
		sum := sha256.Sum256(v)
		fp, err := json.Marshal("secret:sha256:" + hex.EncodeToString(sum[:4]))
		if err != nil {
			continue
		}
		doc[f] = fp
	}
	return doc
}

// rewrapLooks bounds how often Rewrap goes over the keys. Each look after the second
// finds only what others have written since the one before.
const rewrapLooks = 30

// Rewrap re-wraps every stored data key under a new KeyWrapper — master-key
// rotation, or moving LocalKeys → KMS. Only the wrapping changes: streams
// keep their DEKs and sealed fields are untouched. Services can go on
// meanwhile if their wrapper opens keys of both masters: one that has only the
// old one fails at each key that is done and that it has not cached. It can run
// again after one that stopped halfway, or beside another: they take turns. One that has waited for a
// minute and does not have its turn ends with an error: another Rewrap runs, keys may still need the old
// master, and it has to run again. So does one that a wrapper starts inside a Rewrap, whose turn cannot end before it, and one
// that has waited as long for a connection of db to begin with. That one it takes out of the pool until it ends, so there is
// one connection more meanwhile, and a wrapper can use db.
//
// It goes over the keys until it finds only such as it has wrapped itself, so also after
// a stream got another key while it ran. That is what an answer without an error says, as of its
// last look: each key was wrapped by to. It takes nothing else for proof, also not that from does not
// open a key. It cannot know of a key that an instance
// makes with the old master after that: retire that master only if Rewrap has answered
// without an error after the last such instance had stopped. If keys are made or replaced
// all the time, whatever master they are under, it gives up after 30 looks with an error that says so.
//
// Returns the number of streams whose key was re-wrapped.
func Rewrap(ctx context.Context, db *pgxpool.Pool, from, to KeyWrapper) (int, error) {
	return rewrapWithin(ctx, db, from, to, time.Minute)
}

// rewrapWithin is Rewrap that waits for wait at most for a connection, and then for its turn.
//
// While it calls a wrapper it holds no connection of db, which the wrapper may need. So the one that has the turn is taken out
// of the pool, which can open another in its place.
func rewrapWithin(ctx context.Context, db *pgxpool.Pool, from, to KeyWrapper, wait time.Duration) (int, error) {
	r := &rewrap{from: from, to: to, done: map[rewrapStream][]byte{}}
	waiting, cancel := context.WithTimeout(ctx, wait)
	pooled, err := db.Acquire(waiting)
	cancel()
	if err != nil {
		if ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
			err = fmt.Errorf("loom: rewrap: no connection was free for %v: keys may still need the old master, so run it again", wait)
		}
		return 0, err
	}
	turn := pooled.Hijack()
	defer func() { // which ends the turn too
		closing, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = turn.Close(closing)
	}()
	// First what from opens, beside whoever else does the same: only one of them gets to
	// change a key. What it does not open is left for the turn, or two would wrap each other's keys again and again.
	if err := r.look(ctx, db, false); err != nil {
		return len(r.done), err
	}
	if err := rewrapTurn(ctx, turn, wait); err != nil {
		return len(r.done), err
	}
	for range rewrapLooks - 1 {
		r.others = 0
		if err := r.look(ctx, db, true); err != nil {
			return len(r.done), err
		}
		if r.others == 0 {
			return len(r.done), nil
		}
	}
	return len(r.done), fmt.Errorf("loom: rewrap: keys were still made or replaced after %d looks, so some may need the old keys: stop the instances that wrap with those, and run it again", rewrapLooks)
}

type rewrapStream struct {
	service, namespace string
	id                 uuid.UUID
}

// rewrap is a run of Rewrap. Each call of a wrapper gets a copy, and what it answers is copied, since it may
// change what it is given and use its answer again.
type rewrap struct {
	from, to KeyWrapper
	done     map[rewrapStream][]byte // the keys as this run has wrapped them
	others   int                     // how many other keys the look has found
}

// look wraps each key that this run has not wrapped. Without the turn it leaves those that from does not open.
func (r *rewrap) look(ctx context.Context, db *pgxpool.Pool, turn bool) error {
	type key struct {
		rewrapStream
		wrapped []byte
	}
	rows, err := db.Query(ctx, `SELECT service, namespace, stream_id, wrapped_dek FROM loom_keys`)
	if err != nil {
		return err
	}
	keys, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (k key, err error) {
		return k, r.Scan(&k.service, &k.namespace, &k.id, &k.wrapped)
	})
	if err != nil {
		return err
	}
	for _, k := range keys {
		if was, ok := r.done[k.rewrapStream]; ok && bytes.Equal(was, k.wrapped) {
			continue
		}
		r.others++
		dek, err := r.from.Unwrap(ctx, bytes.Clone(k.wrapped))
		if err != nil {
			if !turn {
				continue
			}
			// Another Rewrap was here, or an instance that has the new master. Or from cannot be
			// asked, and to opens keys of both. Wrapped once more it is right in each case.
			known, again := r.to.Unwrap(ctx, bytes.Clone(k.wrapped))
			if again != nil {
				return fmt.Errorf("loom: rewrap %s/%s/%s: unwrap with old keys: %w", k.service, k.namespace, k.id, err)
			}
			dek = known
		}
		w, err := r.to.Wrap(ctx, dek)
		if err != nil {
			return fmt.Errorf("loom: rewrap %s/%s/%s: wrap with new keys: %w", k.service, k.namespace, k.id, err)
		}
		w = bytes.Clone(w)
		// Only over the key that was read: a Shred may have erased it since, and
		// newer data may have made another one, which this would destroy. The
		// next look finds that one.
		tag, err := db.Exec(ctx, `
			UPDATE loom_keys SET wrapped_dek=$4
			WHERE service=$1 AND namespace=$2 AND stream_id=$3 AND wrapped_dek=$5`,
			k.service, k.namespace, k.id, w, k.wrapped)
		if err != nil {
			return err
		}
		if tag.RowsAffected() > 0 {
			r.done[k.rewrapStream] = w
		}
	}
	return nil
}

// rewrapTurn waits until no other Rewrap has the turn, and gives up after wait. conn has the turn until it is closed. It asks
// again and again, as migrateLock does and for the same reason.
func rewrapTurn(ctx context.Context, conn *pgx.Conn, wait time.Duration) error {
	over := time.After(wait)
	for {
		var got bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext('loom_rewrap'))`).Scan(&got); err != nil {
			return fmt.Errorf("loom: rewrap: %w", err)
		}
		if got {
			return nil
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-over:
			return fmt.Errorf("loom: rewrap: another Rewrap runs, and this one had no turn for %v: keys may still need the old master, so run it again", wait)
		case <-ctx.Done():
			return fmt.Errorf("loom: rewrap: another Rewrap runs: %w", ctx.Err())
		}
	}
}
