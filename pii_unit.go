package loom

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sync"

	"github.com/google/uuid"
)

// One stream, one key in a unit of work. An instance can still hold a key that
// another one has shredded, and a shred can come between a read and the write
// that is made from it. What was opened with the erased key must then not be
// mixed with what the next key opens, and above all not be sealed under it:
// that would bring the erased value back for good.
//
// So whatever opens several values of a stream, or seals what it has made of
// them, remembers the key that it did so with. If the stream has another
// one by then, or none, the unit fails with errKeyReplaced, and is done again
// from its reads. A value that leaves its unit takes its key along: a buffered
// event does (Event.key), and a stored command by the context it is dispatched
// with (trackKeys). What the application makes of a value is new data.

var errKeyReplaced = errors.New("loom: the stream was shredded while its data was in use; try again")

// keyAttempts bounds how often a unit is done again. Each time takes another
// shred.
const keyAttempts = 5

type keyUseKey struct{}

// keyUse is the keys that a unit of work has used, by namespace and stream.
type keyUse struct {
	mu       sync.Mutex
	used     map[string]*dataKey
	replaced bool // one of them was found to be replaced
}

func keyUseOf(ctx context.Context) *keyUse {
	use, _ := ctx.Value(keyUseKey{}).(*keyUse)
	return use
}

// trackKeys begins a unit of work, with the keys of the one that ctx is in.
func (c *Client) trackKeys(ctx context.Context) (context.Context, *keyUse) {
	use := new(keyUse)
	if c.keys == nil {
		return ctx, use
	}
	if outer := keyUseOf(ctx); outer != nil {
		outer.mu.Lock()
		use.used = maps.Clone(outer.used)
		outer.mu.Unlock()
	}
	return context.WithValue(ctx, keyUseKey{}, use), use
}

// withOneKey does work as a unit, and again if a key was replaced. In a unit
// already, it leaves that to it.
func (c *Client) withOneKey(ctx context.Context, work func(context.Context) error) error {
	if c.keys == nil || keyUseOf(ctx) != nil {
		return work(ctx)
	}
	for attempt := 1; ; attempt++ {
		unit, use := c.trackKeys(ctx)
		err := work(unit)
		if err == nil || !use.lost() || attempt == keyAttempts {
			return err
		}
	}
}

func (u *keyUse) lost() bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.replaced
}

func (u *keyUse) key(namespace string, id uuid.UUID) *dataKey {
	if u == nil {
		return nil
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.used[namespace+"/"+id.String()]
}

// use notes that something of the stream was opened or sealed with key. It is
// not ok if that was so with another one, or if key is nil: there is none left.
func (u *keyUse) use(namespace string, id uuid.UUID, key *dataKey) (ok bool) {
	if u == nil {
		return true
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	at := namespace + "/" + id.String()
	if was := u.used[at]; was != nil {
		if !was.same(key) {
			u.replaced = true
			return false
		}
		return true
	}
	if key != nil {
		if u.used == nil {
			u.used = map[string]*dataKey{}
		}
		u.used[at] = key
	}
	return true
}

func (k *dataKey) same(other *dataKey) bool {
	return k != nil && other != nil && bytes.Equal(k.dek, other.dek)
}

// sealField seals one field of a document.
func (k *dataKey) sealField(raw json.RawMessage) (json.RawMessage, error) {
	ct, err := seal(k.dek, raw)
	if err != nil {
		return nil, err
	}
	return json.Marshal(piiPrefix + base64.StdEncoding.EncodeToString(ct))
}

// sealFields seals fields of a document with this key, whether the stream still
// has it or not, as encryptFields does.
func (k *dataKey) sealFields(data []byte, fields []string) ([]byte, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	for i, f := range fields {
		raw, ok := doc[f]
		if !ok || string(raw) == "null" || slices.Contains(fields[:i], f) {
			continue
		}
		var err error
		if doc[f], err = k.sealField(raw); err != nil {
			return nil, err
		}
	}
	return json.Marshal(doc)
}
