// Package legacy migrates a frozen history of events written by the old
// eventsourcing library (its JSON wire shape: service, namespace,
// aggregate_id, aggregate_type, version, type, by, timestamp, data,
// metadata) onto Loom's bus.
//
// It is a migration tool for a closed, exported history, not an
// indefinitely running bridge. The flow is:
//
//  1. Export the legacy events in their stable source order, sanitize
//     them, and number them 1..N (NewManifest). The manifest records a
//     content hash per entry and a hash chain over the whole list.
//  2. Verify it (NewManifest and ParseManifest both do): contiguous
//     ordinals, one entry per (service, namespace, aggregate type,
//     aggregate ID, version), versions contiguous from 1 within each
//     stream, and recorded hashes that match the content.
//  3. Run the parity gate (Verify): replay the mapped envelopes and
//     compare the resulting state with the expected state. Only a passing
//     gate yields a Codec; there is no other way to construct one.
//  4. Use the Codec as a pubsub.Codec, or Publish the manifest in order.
//
// Each entry gets GlobalSeq = -ordinal. Loom's own log only assigns
// positive sequences, so legacy and native events never share a dedup key
// (service:global_seq), and since ordinals are unique across the whole
// manifest, distinct legacy services and streams never collide either.
// A redelivered legacy message decodes to the same negative sequence, so
// consumers deduplicate it like any native event.
package legacy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Format identifies the manifest encoding written by Manifest.MarshalJSON.
const Format = "loom.legacy.manifest/v1"

// Actor is the legacy event's "by" field.
type Actor struct {
	ID   uuid.UUID `json:"id"`
	Type string    `json:"type"`
}

// Message is one event in the legacy JSON wire shape. Unknown fields are
// rejected when decoding.
type Message struct {
	Service       string                     `json:"service"`
	Namespace     string                     `json:"namespace"`
	AggregateID   uuid.UUID                  `json:"aggregate_id"`
	AggregateType string                     `json:"aggregate_type"`
	Version       int                        `json:"version"`
	Type          string                     `json:"type"`
	By            *Actor                     `json:"by"`
	Timestamp     time.Time                  `json:"timestamp"`
	Data          json.RawMessage            `json:"data"`
	Metadata      map[string]json.RawMessage `json:"metadata"`
}

// Identity is a legacy event's versioned identity. Two messages with the
// same Identity are the same event.
type Identity struct {
	Service       string
	Namespace     string
	AggregateType string
	AggregateID   uuid.UUID
	Version       int
}

func (id Identity) String() string {
	return fmt.Sprintf("%s/%s/%s/%s@%d", id.Service, id.Namespace, id.AggregateType, id.AggregateID, id.Version)
}

func (m *Message) Identity() Identity {
	return Identity{m.Service, m.Namespace, m.AggregateType, m.AggregateID, m.Version}
}

func (m *Message) stream() Identity { id := m.Identity(); id.Version = 0; return id }

// Entry is one input to NewManifest: a legacy message and its explicit
// position in the stable source order (1-based).
type Entry struct {
	Ordinal int64           `json:"ordinal"`
	Message json.RawMessage `json:"message"`
}

// Manifest is a verified, immutable, ordered list of legacy messages.
type Manifest struct {
	entries []entry
	byID    map[Identity]int
}

type entry struct {
	ordinal int64
	msg     Message
	raw     json.RawMessage // canonical message bytes
	hash    string          // sha256 of raw
	chain   string          // sha256(prev chain || hash)
}

var (
	ErrOrder     = errors.New("legacy: manifest order")
	ErrDuplicate = errors.New("legacy: duplicate legacy identity")
	ErrGap       = errors.New("legacy: stream version gap")
	ErrChanged   = errors.New("legacy: message content changed")
	ErrInvalid   = errors.New("legacy: invalid legacy message")
	ErrUnknown   = errors.New("legacy: message not in verified manifest")
	ErrPrefix    = errors.New("legacy: manifest does not extend the verified prefix")
	ErrParity    = errors.New("legacy: replay parity mismatch")
)

// decodeMessage parses strictly and returns the message with its
// canonical bytes (sorted keys, compact, UTC timestamp, numbers verbatim),
// so whitespace or key-order changes in transit do not alter the hash.
func decodeMessage(raw []byte) (Message, []byte, error) {
	var m Message
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return m, nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if dec.More() {
		return m, nil, fmt.Errorf("%w: trailing data", ErrInvalid)
	}
	switch {
	case m.Service == "", m.AggregateType == "", m.Type == "":
		return m, nil, fmt.Errorf("%w: service, aggregate_type and type are required", ErrInvalid)
	case m.AggregateID == uuid.Nil:
		return m, nil, fmt.Errorf("%w: aggregate_id is required", ErrInvalid)
	case m.Version < 1:
		return m, nil, fmt.Errorf("%w: version %d < 1", ErrInvalid, m.Version)
	case m.Timestamp.IsZero():
		return m, nil, fmt.Errorf("%w: timestamp is required", ErrInvalid)
	}
	m.Timestamp = m.Timestamp.UTC()
	data, err := canonical(m.Data)
	if err != nil {
		return m, nil, fmt.Errorf("%w: data: %v", ErrInvalid, err)
	}
	m.Data = data
	for k, v := range m.Metadata {
		if m.Metadata[k], err = canonical(v); err != nil {
			return m, nil, fmt.Errorf("%w: metadata %q: %v", ErrInvalid, k, err)
		}
	}
	out, err := json.Marshal(&m) // struct field order is fixed, map keys sorted
	if err != nil {
		return m, nil, err
	}
	return m, out, nil
}

func canonical(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return json.RawMessage("null"), nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return json.Marshal(v)
}

func sum(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

// NewManifest verifies entries given in their stable source order and
// builds a manifest. Ordinals must be exactly 1..N in the given order;
// nothing is sorted.
func NewManifest(entries []Entry) (*Manifest, error) {
	m := &Manifest{byID: make(map[Identity]int, len(entries))}
	next := map[Identity]int{} // stream -> next expected version
	prev := ""
	for i, e := range entries {
		if e.Ordinal != int64(i)+1 {
			return nil, fmt.Errorf("%w: entry %d has ordinal %d, want %d", ErrOrder, i, e.Ordinal, i+1)
		}
		msg, raw, err := decodeMessage(e.Message)
		if err != nil {
			return nil, fmt.Errorf("ordinal %d: %w", e.Ordinal, err)
		}
		id := msg.Identity()
		if j, ok := m.byID[id]; ok {
			return nil, fmt.Errorf("%w: %s at ordinals %d and %d", ErrDuplicate, id, m.entries[j].ordinal, e.Ordinal)
		}
		want := next[msg.stream()]
		if want == 0 {
			want = 1
		}
		if msg.Version != want {
			return nil, fmt.Errorf("%w: %s at ordinal %d, want version %d", ErrGap, id, e.Ordinal, want)
		}
		next[msg.stream()] = want + 1
		h := sum(string(raw))
		prev = sum(prev, h)
		m.byID[id] = len(m.entries)
		m.entries = append(m.entries, entry{ordinal: e.Ordinal, msg: msg, raw: raw, hash: h, chain: prev})
	}
	return m, nil
}

// Len is the number of entries.
func (m *Manifest) Len() int { return len(m.entries) }

// Head is the hash chain value after the last entry ("" when empty). It
// commits to every entry's content and position.
func (m *Manifest) Head() string { return m.HeadAt(len(m.entries)) }

// HeadAt is the hash chain value after the first n entries.
func (m *Manifest) HeadAt(n int) string {
	if n <= 0 || n > len(m.entries) {
		return ""
	}
	return m.entries[n-1].chain
}

// HasPrefix reports whether the first n entries of m are exactly the ones
// a previously verified manifest of length n and head committed to: the
// check for an append-only extension. Anything inserted, removed,
// reordered or edited before position n fails it.
func (m *Manifest) HasPrefix(n int, head string) error {
	if n < 0 || n > len(m.entries) {
		return fmt.Errorf("%w: prefix of %d entries, manifest has %d", ErrPrefix, n, len(m.entries))
	}
	if m.HeadAt(n) != head {
		return fmt.Errorf("%w: head at %d differs", ErrPrefix, n)
	}
	return nil
}

// Extends is HasPrefix against a whole earlier manifest.
func (m *Manifest) Extends(prev *Manifest) error { return m.HasPrefix(prev.Len(), prev.Head()) }

type fileEntry struct {
	Ordinal int64           `json:"ordinal"`
	SHA256  string          `json:"sha256"`
	Message json.RawMessage `json:"message"`
}

type file struct {
	Format  string      `json:"format"`
	Head    string      `json:"head"`
	Entries []fileEntry `json:"entries"`
}

// MarshalJSON writes the manifest with each entry's hash and the head.
func (m *Manifest) MarshalJSON() ([]byte, error) {
	f := file{Format: Format, Head: m.Head(), Entries: make([]fileEntry, len(m.entries))}
	for i, e := range m.entries {
		f.Entries[i] = fileEntry{e.ordinal, e.hash, e.raw}
	}
	return json.Marshal(f)
}

// ParseManifest reads a manifest written by MarshalJSON and re-verifies
// it, including that every recorded hash and the head match the content.
func ParseManifest(data []byte) (*Manifest, error) {
	var f file
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("legacy: manifest: %w", err)
	}
	if f.Format != Format {
		return nil, fmt.Errorf("legacy: manifest format %q, want %q", f.Format, Format)
	}
	in := make([]Entry, len(f.Entries))
	for i, e := range f.Entries {
		in[i] = Entry{e.Ordinal, e.Message}
	}
	m, err := NewManifest(in)
	if err != nil {
		return nil, err
	}
	for i, e := range f.Entries {
		if e.SHA256 != m.entries[i].hash {
			return nil, fmt.Errorf("%w: ordinal %d hash mismatch", ErrChanged, e.Ordinal)
		}
	}
	if f.Head != m.Head() {
		return nil, fmt.Errorf("%w: head mismatch", ErrChanged)
	}
	return m, nil
}

// lookup finds the manifest entry for a delivered legacy message and
// checks that its content is unchanged.
func (m *Manifest) lookup(raw []byte) (*entry, error) {
	msg, canon, err := decodeMessage(raw)
	if err != nil {
		return nil, err
	}
	i, ok := m.byID[msg.Identity()]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknown, msg.Identity())
	}
	e := &m.entries[i]
	if !bytes.Equal(canon, e.raw) {
		return nil, fmt.Errorf("%w: %s (ordinal %d)", ErrChanged, msg.Identity(), e.ordinal)
	}
	return e, nil
}
