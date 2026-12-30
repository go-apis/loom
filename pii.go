package loom

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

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
// rebuilds keep working, redacted.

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
func (c *Client) keyUncommittedSQL(table string) string {
	if c.pool == nil {
		return "TRUE"
	}
	return `(` + table + `.xmin::text::bigint = txid_current_if_assigned() % 4294967296) IS TRUE`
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
// and the next read after the commit caches it.
//
// A fork's stream has no key of its own: it reads and writes under the
// key of the stream it was forked from (keyHome), so the key is cached,
// minted and shredded at that home.
func (c *Client) dek(ctx context.Context, q querier, namespace string, id uuid.UUID, create bool) ([]byte, error) {
	// read with the keys of other streams (pii_batch.go)
	if ring, ok := ctx.Value(keyRing{}).(map[streamRef][]byte); ok {
		if k, ok := ring[streamRef{namespace, id}]; ok && (k != nil || !create) {
			return k, nil
		}
	}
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

	var wrapped []byte
	var uncommitted bool // inserted by q's own still-open transaction
	err = q.QueryRow(ctx, `
		SELECT wrapped_dek, `+c.keyUncommittedSQL("loom_keys")+`
		FROM loom_keys WHERE service=$1 AND namespace=$2 AND stream_id=$3`,
		c.reg.Service, namespace, id).Scan(&wrapped, &uncommitted)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		if !create {
			return nil, nil
		}
		dek := make([]byte, 32)
		if _, err := rand.Read(dek); err != nil {
			return nil, err
		}
		w, err := c.keys.Wrap(ctx, dek)
		if err != nil {
			return nil, err
		}
		// a losing racer reads the winner's key back
		err = q.QueryRow(ctx, `
			INSERT INTO loom_keys (service, namespace, stream_id, wrapped_dek)
			VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING
			RETURNING wrapped_dek`,
			c.reg.Service, namespace, id, w).Scan(&wrapped)
		switch {
		case err == nil:
			_, uncommitted = q.(Tx)
		case errors.Is(err, pgx.ErrNoRows):
			if err := q.QueryRow(ctx, `
				SELECT wrapped_dek FROM loom_keys WHERE service=$1 AND namespace=$2 AND stream_id=$3`,
				c.reg.Service, namespace, id).Scan(&wrapped); err != nil {
				return nil, err
			}
		default:
			return nil, err
		}
	case err != nil:
		return nil, err
	}

	dek, err := c.keys.Unwrap(ctx, wrapped)
	if err != nil {
		return nil, fmt.Errorf("loom: unwrap data key for %s/%s: %w", namespace, id, err)
	}
	if !uncommitted && !inTransaction(ctx) {
		c.cacheDEK(cacheKey, dek, epoch)
	}
	return dek, nil
}

// cacheDEK keeps a committed key, unless one was dropped since epoch.
func (c *Client) cacheDEK(cacheKey string, dek []byte, epoch uint64) {
	c.dekMu.Lock()
	if len(c.deks) > 16384 { // crude cap; keys re-fetch cheaply
		c.deks = map[string][]byte{}
	}
	if epoch == c.dekEpoch {
		c.deks[cacheKey] = dek
	}
	c.dekMu.Unlock()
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
		SELECT of_namespace, `+c.keyUncommittedSQL("loom_key_aliases")+`
		FROM loom_key_aliases WHERE service=$1 AND namespace=$2 AND stream_id=$3`,
		c.reg.Service, namespace, id).Scan(&home, &uncommitted)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	if !uncommitted && !inTransaction(ctx) {
		c.cacheKeyHome(cacheKey, home, epoch)
	}
	return home, nil
}

// cacheKeyHome keeps a committed home, unless a key was dropped since epoch.
func (c *Client) cacheKeyHome(cacheKey, home string, epoch uint64) {
	c.dekMu.Lock()
	if len(c.keyHomes) > 16384 {
		c.keyHomes = map[string]string{}
	}
	if epoch == c.dekEpoch {
		c.keyHomes[cacheKey] = home
	}
	c.dekMu.Unlock()
}

// encryptFields seals the named top-level fields of a JSON document under
// the stream's data key. Already-sealed and null fields pass through.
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
	var dek []byte
	touched := false
	redacted := rebuildRedacted(ctx, namespace, id)
	for _, f := range fields {
		raw, ok := doc[f]
		if redacted {
			delete(doc, f)
			touched = true
			continue
		}
		if !ok || string(raw) == "null" || isSealed(raw) {
			continue
		}
		if dek == nil {
			var err error
			if dek, err = c.dek(ctx, q, namespace, id, true); err != nil {
				return nil, err
			}
		}
		ct, err := seal(dek, raw)
		if err != nil {
			return nil, err
		}
		enc, err := json.Marshal(piiPrefix + base64.StdEncoding.EncodeToString(ct))
		if err != nil {
			return nil, err
		}
		doc[f] = enc
		touched = true
	}
	if !touched {
		return data, nil
	}
	return json.Marshal(doc)
}

// decryptFields opens the named fields. A shredded stream (no key) redacts:
// the fields are dropped, decoding to zero values, so folds and rebuilds
// keep working without the PII.
func (c *Client) decryptFields(ctx context.Context, q querier, namespace string, id uuid.UUID, data []byte, fields []string) ([]byte, error) {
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
	dek, err := c.dek(ctx, q, namespace, id, false)
	if err != nil {
		return nil, err
	}
	return openPIIFields(ctx, namespace, id, doc, fields, dek)
}

func openPIIFields(ctx context.Context, namespace string, id uuid.UUID, doc map[string]json.RawMessage, fields []string, dek []byte) ([]byte, error) {
	for _, f := range fields {
		raw, ok := doc[f]
		if !ok || !isSealed(raw) {
			continue
		}
		if dek == nil { // shredded: redact
			if m, ok := ctx.Value(rebuildRedactions{}).(map[string]bool); ok {
				m[namespace+"/"+id.String()] = true
			}
			delete(doc, f)
			continue
		}
		var s string
		_ = json.Unmarshal(raw, &s)
		ct, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, piiPrefix))
		if err != nil {
			return nil, fmt.Errorf("loom: field %s: bad pii ciphertext: %w", f, err)
		}
		plain, err := open(dek, ct)
		if err != nil {
			return nil, fmt.Errorf("loom: field %s: %w", f, err)
		}
		doc[f] = plain
	}
	return json.Marshal(doc)
}

func isSealed(raw json.RawMessage) bool {
	var s string
	return json.Unmarshal(raw, &s) == nil && strings.HasPrefix(s, piiPrefix)
}

// decryptEventData opens an event payload's @pii fields before decoding.
func (c *Client) decryptEventData(ctx context.Context, q querier, namespace string, id uuid.UUID, eventType string, data []byte) ([]byte, error) {
	def := c.reg.eventDef(eventType)
	if def == nil || len(def.PII) == 0 {
		return data, nil
	}
	return c.decryptFields(ctx, q, namespace, id, data, def.PII)
}

// Shred deletes a stream's data key: every @pii field ever written for it —
// events, snapshots, read models, records, parked envelopes — becomes
// permanently unreadable and reads as the zero value from here on. Uploaded
// files live outside the key's reach, so they are deleted outright (the
// stream prefix scopes them). This is the erasure lever for an append-only
// store; there is no unshred.
func (c *Client) Shred(ctx context.Context, namespace string, id uuid.UUID) error {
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
func (c *Client) openCommand(ctx context.Context, q querier, cmdType string, raw []byte) ([]byte, error) {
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
	return c.decryptFields(ctx, q, target.Namespace, target.AggregateID, raw, fields)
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
		if len(a.StatePII) > 0 || a.FormerRecord != nil && len(a.FormerRecord.StatePII) > 0 {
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

// Rewrap re-wraps every stored data key under a new KeyWrapper — master-key
// rotation, or moving LocalKeys → KMS. Only the wrapping changes: streams
// keep their DEKs and sealed fields are untouched, so it's safe while
// services are running (readers unwrap with whichever wrapper they hold;
// switch Config.Keys at the next deploy). Returns the number of keys
// re-wrapped.
func Rewrap(ctx context.Context, db *pgxpool.Pool, from, to KeyWrapper) (int, error) {
	rows, err := db.Query(ctx, `SELECT service, namespace, stream_id, wrapped_dek FROM loom_keys`)
	if err != nil {
		return 0, err
	}
	type keyRow struct {
		service, namespace string
		id                 uuid.UUID
		wrapped            []byte
	}
	var all []keyRow
	for rows.Next() {
		var kr keyRow
		if err := rows.Scan(&kr.service, &kr.namespace, &kr.id, &kr.wrapped); err != nil {
			rows.Close()
			return 0, err
		}
		all = append(all, kr)
	}
	rows.Close()
	if rows.Err() != nil {
		return 0, rows.Err()
	}
	n := 0
	for _, kr := range all {
		dek, err := from.Unwrap(ctx, kr.wrapped)
		if err != nil {
			return n, fmt.Errorf("loom: rewrap %s/%s/%s: unwrap with old keys: %w", kr.service, kr.namespace, kr.id, err)
		}
		w, err := to.Wrap(ctx, dek)
		if err != nil {
			return n, fmt.Errorf("loom: rewrap %s/%s/%s: wrap with new keys: %w", kr.service, kr.namespace, kr.id, err)
		}
		if _, err := db.Exec(ctx, `
			UPDATE loom_keys SET wrapped_dek=$4 WHERE service=$1 AND namespace=$2 AND stream_id=$3`,
			kr.service, kr.namespace, kr.id, w); err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}
