package loom

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/google/uuid"
)

// The data keys of many streams, read and minted together. dek asks for one
// at a time, which takes several statements a stream.

// keyRing is the context key of the data keys keysFor found, by stream. A
// nil key is a stream that has none.
type keyRing struct{}

// piiDoc is a document whose fields are to be sealed or opened.
type piiDoc struct {
	ref    streamRef
	data   []byte
	fields []string
}

// needsKey reports whether encryptFields (seal) or decryptFields would ask
// for the stream's key. A document neither can read is theirs to report.
func (d piiDoc) needsKey(seal bool) bool {
	if len(d.fields) == 0 {
		return false
	}
	var doc map[string]json.RawMessage
	if json.Unmarshal(d.data, &doc) != nil {
		return false
	}
	return slices.ContainsFunc(d.fields, func(f string) bool {
		raw, ok := doc[f]
		return ok && string(raw) != "null" && isSealed(raw) != seal
	})
}

// keysFor returns ctx with the data keys that docs need, for encryptFields
// or decryptFields to use at once. To seal, it mints those that are missing.
// The keys are for that one step: a later one asks again.
//
// The rules are dek's: q is what the caller already holds, a key may be a
// KeyWrapper round trip, so to seal this comes before the log lock, and only
// a committed key or home is cached.
func (c *Client) keysFor(ctx context.Context, q querier, docs []piiDoc, seal bool) (context.Context, error) {
	if c.keys == nil {
		return ctx, nil // encryptFields says so
	}
	var refs []streamRef
	seen := map[streamRef]bool{}
	for _, d := range docs {
		if !seen[d.ref] && d.needsKey(seal) {
			seen[d.ref] = true
			refs = append(refs, d.ref)
		}
	}
	if len(refs) == 0 {
		return ctx, nil
	}
	ring := make(map[streamRef][]byte, len(refs))
	for batch := range slices.Chunk(refs, streamBatch) {
		homes, err := c.keyHomesOf(ctx, q, batch)
		if err != nil {
			return nil, err
		}
		keys, err := c.deksOf(ctx, q, homes, seal)
		if err != nil {
			return nil, err
		}
		for i, ref := range batch {
			ring[ref] = keys[homes[i]]
		}
	}
	return context.WithValue(ctx, keyRing{}, ring), nil
}

// keyHomesOf is keyHome for each of refs, in their order.
func (c *Client) keyHomesOf(ctx context.Context, q querier, refs []streamRef) ([]streamRef, error) {
	homes := slices.Clone(refs)
	var ask []streamRef
	c.dekMu.Lock()
	epoch := c.dekEpoch
	for i, ref := range refs {
		if home, ok := c.keyHomes[ref.cacheKey()]; ok {
			homes[i].namespace = home
		} else {
			ask = append(ask, ref)
		}
	}
	c.dekMu.Unlock()
	if len(ask) == 0 {
		return homes, nil
	}
	want, args, err := c.wantSQL([]any{c.reg.Service}, ask, nil)
	if err != nil {
		return nil, err
	}
	aliases, uncommitted := map[streamRef]string{}, map[streamRef]bool{}
	rows, err := q.Query(ctx, `
		SELECT namespace, stream_id, of_namespace, `+c.keyUncommittedSQL("loom_key_aliases")+`
		FROM `+want+` CROSS JOIN loom_key_aliases
		WHERE service=$1 AND namespace=w_ns AND stream_id=w_id`, args...)
	if err := eachRow(rows, err, func(row ScanRow) error {
		var ref streamRef
		var home string
		var own bool
		if err := row.Scan(&ref.namespace, &ref.id, &home, &own); err != nil {
			return err
		}
		aliases[ref], uncommitted[ref] = home, own
		return nil
	}); err != nil {
		return nil, err
	}
	for i, ref := range refs {
		if home, ok := aliases[ref]; ok {
			homes[i].namespace = home
		}
	}
	if !inTransaction(ctx) {
		for _, ref := range ask {
			home, ok := aliases[ref]
			if !ok {
				home = ref.namespace
			}
			if !uncommitted[ref] {
				c.cacheKeyHome(ref.cacheKey(), home, epoch)
			}
		}
	}
	return homes, nil
}

// deksOf is the data key at each of homes, which may repeat. One that has
// none is absent, unless create mints it.
func (c *Client) deksOf(ctx context.Context, q querier, homes []streamRef, create bool) (map[streamRef][]byte, error) {
	keys := make(map[streamRef][]byte, len(homes))
	var ask []streamRef
	c.dekMu.Lock()
	epoch := c.dekEpoch
	for _, home := range homes {
		if k, ok := c.deks[home.cacheKey()]; ok {
			keys[home] = k
		} else if !slices.Contains(ask, home) {
			ask = append(ask, home)
		}
	}
	c.dekMu.Unlock()
	if err := c.readDEKs(ctx, q, ask, keys, epoch); err != nil || !create {
		return keys, err
	}

	minted := map[streamRef][]byte{}
	var fresh [][]any
	for _, home := range ask {
		if keys[home] != nil {
			continue
		}
		dek := make([]byte, 32)
		if _, err := rand.Read(dek); err != nil {
			return nil, err
		}
		w, err := c.keys.Wrap(ctx, dek)
		if err != nil {
			return nil, err
		}
		minted[home] = dek
		fresh = append(fresh, []any{c.reg.Service, home.namespace, home.id, w})
	}
	// not cached: they commit with what they seal
	if err := insertKeys.query(ctx, q, fresh, func(row ScanRow) error {
		var home streamRef
		if err := row.Scan(&home.namespace, &home.id); err != nil {
			return err
		}
		keys[home] = minted[home]
		return nil
	}); err != nil {
		return nil, err
	}
	// a losing racer reads the winner's key back
	lost := slices.DeleteFunc(ask, func(home streamRef) bool { return keys[home] != nil })
	return keys, c.readDEKs(ctx, q, lost, keys, epoch)
}

var insertKeys = rowInsert{
	into: `INSERT INTO loom_keys (service, namespace, stream_id, wrapped_dek)`,
	row:  `(?, ?, ?, ?)`,
	tail: `ON CONFLICT DO NOTHING RETURNING namespace, stream_id`,
}

// readDEKs adds the stored keys of homes to keys.
func (c *Client) readDEKs(ctx context.Context, q querier, homes []streamRef, keys map[streamRef][]byte, epoch uint64) error {
	if len(homes) == 0 {
		return nil
	}
	want, args, err := c.wantSQL([]any{c.reg.Service}, homes, nil)
	if err != nil {
		return err
	}
	type stored struct {
		home        streamRef
		wrapped     []byte
		uncommitted bool
	}
	var found []stored
	rows, err := q.Query(ctx, `
		SELECT namespace, stream_id, wrapped_dek, `+c.keyUncommittedSQL("loom_keys")+`
		FROM `+want+` CROSS JOIN loom_keys
		WHERE service=$1 AND namespace=w_ns AND stream_id=w_id`, args...)
	if err := eachRow(rows, err, func(row ScanRow) error {
		var s stored
		if err := row.Scan(&s.home.namespace, &s.home.id, &s.wrapped, &s.uncommitted); err != nil {
			return err
		}
		found = append(found, s)
		return nil
	}); err != nil {
		return err
	}
	for _, s := range found {
		dek, err := c.keys.Unwrap(ctx, s.wrapped)
		if err != nil {
			return fmt.Errorf("loom: unwrap data key for %s/%s: %w", s.home.namespace, s.home.id, err)
		}
		keys[s.home] = dek
		if !s.uncommitted && !inTransaction(ctx) {
			c.cacheDEK(s.home.cacheKey(), dek, epoch)
		}
	}
	return nil
}

// cacheKey is a stream's key in Client.deks and Client.keyHomes.
func (r streamRef) cacheKey() string { return r.namespace + "/" + r.id.String() }

func refsOf(namespace string, ids []uuid.UUID) []streamRef {
	refs := make([]streamRef, 0, len(ids))
	seen := make(map[uuid.UUID]bool, len(ids))
	for _, id := range ids {
		if !seen[id] {
			seen[id] = true
			refs = append(refs, streamRef{namespace, id})
		}
	}
	return refs
}
