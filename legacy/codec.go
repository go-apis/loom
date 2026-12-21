package legacy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/go-apis/loom"
)

// EventType maps one legacy event type to a Loom event name and schema
// version. Legacy types without an entry are rejected.
type EventType struct {
	Name          string
	SchemaVersion int
}

// Mapping is the explicit translation from legacy messages to envelopes.
// Every field is required: there is no implicit actor or metadata
// convention.
type Mapping struct {
	Types map[string]EventType
	// Meta maps the legacy actor ("by") and metadata map to Loom's
	// metadata. DefaultMeta is one choice; it must be chosen explicitly.
	Meta func(m *Message) (loom.Metadata, error)
}

// DefaultMeta maps by to Actor "type:id" and the metadata keys
// correlation_id and causation_id (strings) to Loom's fields. Any other
// metadata key is an error, so unmapped legacy metadata is never silently
// dropped.
func DefaultMeta(m *Message) (loom.Metadata, error) {
	var md loom.Metadata
	if m.By != nil {
		md.Actor = m.By.Type + ":" + m.By.ID.String()
	}
	for k, v := range m.Metadata {
		var s string
		if err := json.Unmarshal(v, &s); err != nil {
			return md, fmt.Errorf("metadata %q is not a string", k)
		}
		switch k {
		case "correlation_id":
			md.CorrelationID = s
		case "causation_id":
			md.CausationID = s
		default:
			return md, fmt.Errorf("unmapped metadata key %q", k)
		}
	}
	return md, nil
}

func (mp *Mapping) envelope(e *entry) (*loom.Envelope, error) {
	t, ok := mp.Types[e.msg.Type]
	if !ok || t.Name == "" || t.SchemaVersion < 1 {
		return nil, fmt.Errorf("%w: ordinal %d: unmapped legacy type %q", ErrUnknown, e.ordinal, e.msg.Type)
	}
	meta, err := mp.Meta(&e.msg)
	if err != nil {
		return nil, fmt.Errorf("legacy: ordinal %d: %w", e.ordinal, err)
	}
	return &loom.Envelope{
		Service:       e.msg.Service,
		Namespace:     e.msg.Namespace,
		AggregateType: e.msg.AggregateType,
		AggregateID:   e.msg.AggregateID.String(),
		Version:       e.msg.Version,
		GlobalSeq:     -e.ordinal,
		Type:          t.Name,
		SchemaVersion: t.SchemaVersion,
		At:            e.msg.Timestamp.Format(time.RFC3339Nano),
		Meta:          meta,
		Data:          append(json.RawMessage(nil), e.msg.Data...),
	}, nil
}

// Replay folds the manifest's envelopes, in order, into a state.
type Replay func(ctx context.Context, envs []*loom.Envelope) (state any, err error)

// Codec is a pubsub.Codec for verified legacy history. It exists only after
// Verify's parity gate passed.
type Codec struct {
	m    *Manifest
	envs []*loom.Envelope
	seq  map[int64]int // -GlobalSeq -> index
}

// Verify is the parity gate. It maps every manifest entry, replays them in
// order and compares the replayed state with expected (as canonical JSON:
// both are marshalled and decoded generically before comparing). Only on
// a match does it return a Codec.
func Verify(ctx context.Context, m *Manifest, mp Mapping, replay Replay, expected any) (*Codec, error) {
	if m == nil || mp.Meta == nil || mp.Types == nil || replay == nil {
		return nil, errors.New("legacy: Verify needs a manifest, Mapping.Types, Mapping.Meta and a replay")
	}
	c := &Codec{m: m, envs: make([]*loom.Envelope, len(m.entries)), seq: make(map[int64]int, len(m.entries))}
	for i := range m.entries {
		env, err := mp.envelope(&m.entries[i])
		if err != nil {
			return nil, err
		}
		c.envs[i] = env
		c.seq[m.entries[i].ordinal] = i
	}
	got, err := replay(ctx, clones(c.envs))
	if err != nil {
		return nil, fmt.Errorf("legacy: replay: %w", err)
	}
	if err := same(got, expected); err != nil {
		return nil, err
	}
	return c, nil
}

func clones(envs []*loom.Envelope) []*loom.Envelope {
	out := make([]*loom.Envelope, len(envs))
	for i, e := range envs {
		out[i] = clone(e)
	}
	return out
}

func clone(e *loom.Envelope) *loom.Envelope {
	c := *e
	c.Data = append(json.RawMessage(nil), e.Data...)
	return &c
}

func same(got, want any) error {
	g, err := generic(got)
	if err != nil {
		return fmt.Errorf("legacy: replayed state: %w", err)
	}
	w, err := generic(want)
	if err != nil {
		return fmt.Errorf("legacy: expected state: %w", err)
	}
	if !reflect.DeepEqual(g, w) {
		gb, _ := json.Marshal(g)
		wb, _ := json.Marshal(w)
		return fmt.Errorf("%w:\n got  %s\n want %s", ErrParity, gb, wb)
	}
	return nil
}

func generic(v any) (any, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var out any
	err = dec.Decode(&out)
	return out, err
}

// Manifest returns the verified manifest behind the codec.
func (c *Codec) Manifest() *Manifest { return c.m }

// Unmarshal decodes a legacy wire message. It must be in the verified
// manifest with unchanged content; anything else is an error, so the
// consumer parks or redelivers it rather than acting on unverified input.
func (c *Codec) Unmarshal(data []byte) (*loom.Envelope, error) {
	e, err := c.m.lookup(data)
	if err != nil {
		return nil, err
	}
	return clone(c.envs[c.seq[e.ordinal]]), nil
}

// Marshal writes a verified legacy envelope back as its legacy message,
// byte for byte the manifest's canonical form. Envelopes not in the
// manifest (including every native, positive-sequence one) are refused:
// this codec does not translate new events into the legacy shape.
func (c *Codec) Marshal(env *loom.Envelope) ([]byte, error) {
	if env == nil || env.GlobalSeq >= 0 {
		return nil, fmt.Errorf("%w: native or empty envelope", ErrUnknown)
	}
	i, ok := c.seq[-env.GlobalSeq]
	if !ok {
		return nil, fmt.Errorf("%w: global_seq %d", ErrUnknown, env.GlobalSeq)
	}
	want := c.envs[i]
	if env.Service != want.Service || env.Namespace != want.Namespace || env.AggregateType != want.AggregateType ||
		env.AggregateID != want.AggregateID || env.Version != want.Version || env.Type != want.Type ||
		env.SchemaVersion != want.SchemaVersion || env.Meta != want.Meta || env.At != want.At {
		return nil, fmt.Errorf("%w: global_seq %d does not match its manifest entry", ErrChanged, env.GlobalSeq)
	}
	if d, err := canonical(env.Data); err != nil || !bytes.Equal(d, want.Data) {
		return nil, fmt.Errorf("%w: global_seq %d data differs from its manifest entry", ErrChanged, env.GlobalSeq)
	}
	return append([]byte(nil), c.m.entries[i].raw...), nil
}

// Publish publishes manifest entries from ordinal `from` (1-based) to the
// end, in order, stopping at the first error. Re-publishing an already
// delivered range is safe: each entry keeps its GlobalSeq, so consumers
// deduplicate it.
func (c *Codec) Publish(ctx context.Context, bus loom.Bus, from int64) error {
	if from < 1 {
		from = 1
	}
	for i := from - 1; i < int64(len(c.envs)); i++ {
		if err := bus.Publish(ctx, clone(c.envs[i])); err != nil {
			return fmt.Errorf("legacy: publish ordinal %d: %w", i+1, err)
		}
	}
	return nil
}
