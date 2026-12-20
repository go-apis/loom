package legacy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/go-apis/loom"
)

func loadExport(t *testing.T) []Entry {
	t.Helper()
	b, err := os.ReadFile("testdata/sanitized_export.json")
	if err != nil {
		t.Fatal(err)
	}
	var es []Entry
	if err := json.Unmarshal(b, &es); err != nil {
		t.Fatal(err)
	}
	return es
}

func loadExpected(t *testing.T) any {
	t.Helper()
	b, err := os.ReadFile("testdata/expected_state.json")
	if err != nil {
		t.Fatal(err)
	}
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

var mapping = Mapping{
	Types: map[string]EventType{
		"OrderPlaced":    {"OrderPlaced", 1},
		"OrderShipped":   {"OrderShipped", 1},
		"OrderCancelled": {"OrderCancelled", 1},
		"InvoiceOpened":  {"InvoiceOpened", 1},
		"InvoicePaid":    {"InvoicePaid", 1},
	},
	Meta: DefaultMeta,
}

type aggState struct {
	Status    string `json:"status"`
	Version   int    `json:"version"`
	LastActor string `json:"last_actor"`
}

// fold is the replay under test: it enforces order and derives state.
func fold(_ context.Context, envs []*loom.Envelope) (any, error) {
	st := map[string]*aggState{}
	for _, e := range envs {
		k := e.Service + "/" + e.Namespace + "/" + e.AggregateType + "/" + e.AggregateID
		s := st[k]
		if s == nil {
			s = &aggState{}
			st[k] = s
		}
		if e.Version != s.Version+1 {
			return nil, fmt.Errorf("%s out of order", k)
		}
		s.Version = e.Version
		s.LastActor = e.Meta.Actor
		switch e.Type {
		case "OrderPlaced", "InvoiceOpened":
			s.Status = "open"
		case "OrderShipped":
			s.Status = "shipped"
		case "OrderCancelled":
			s.Status = "cancelled"
		case "InvoicePaid":
			s.Status = "paid"
		}
	}
	return st, nil
}

func verified(t *testing.T) (*Codec, []Entry) {
	t.Helper()
	es := loadExport(t)
	m, err := NewManifest(es)
	if err != nil {
		t.Fatal(err)
	}
	c, err := Verify(context.Background(), m, mapping, fold, loadExpected(t))
	if err != nil {
		t.Fatal(err)
	}
	return c, es
}

func TestSanitizedReplayParityYieldsCodec(t *testing.T) {
	c, es := verified(t)
	seen := map[string]bool{}
	for _, e := range es {
		env, err := c.Unmarshal(e.Message)
		if err != nil {
			t.Fatalf("ordinal %d: %v", e.Ordinal, err)
		}
		if env.GlobalSeq != -e.Ordinal {
			t.Fatalf("ordinal %d got global_seq %d", e.Ordinal, env.GlobalSeq)
		}
		key := fmt.Sprintf("%s:%d", env.Service, env.GlobalSeq) // the runner's dedup key
		if seen[key] {
			t.Fatalf("dedup key %s collides", key)
		}
		seen[key] = true
		out, err := c.Marshal(env)
		if err != nil {
			t.Fatal(err)
		}
		back, err := c.Unmarshal(out)
		if err != nil || back.GlobalSeq != env.GlobalSeq {
			t.Fatalf("round trip: %v %v", back, err)
		}
	}
	env, _ := c.Unmarshal(es[0].Message)
	if env.Meta.Actor != "user:00000000-0000-4000-8000-0000000000a1" || env.Meta.CorrelationID != "c-1" || env.Service != "orders" {
		t.Fatalf("mapping: %+v", env)
	}
	env, _ = c.Unmarshal(es[2].Message)
	if env.At != "2024-03-01T10:00:00Z" {
		t.Fatalf("timestamp not normalized to UTC: %s", env.At)
	}
}

func TestParityMismatchYieldsNoCodec(t *testing.T) {
	m, err := NewManifest(loadExport(t))
	if err != nil {
		t.Fatal(err)
	}
	want := loadExpected(t).(map[string]any)
	want["orders/acme/order/00000000-0000-4000-8000-000000000001"].(map[string]any)["status"] = "delivered"
	c, err := Verify(context.Background(), m, mapping, fold, want)
	if !errors.Is(err, ErrParity) || c != nil {
		t.Fatalf("got %v %v, want parity error and no codec", c, err)
	}
	bad := mapping
	bad.Types = map[string]EventType{"OrderPlaced": {"OrderPlaced", 1}}
	if _, err := Verify(context.Background(), m, bad, fold, loadExpected(t)); !errors.Is(err, ErrUnknown) {
		t.Fatalf("unmapped type: %v", err)
	}
}

func edit(t *testing.T, es []Entry, i int, f func(map[string]any)) []Entry {
	t.Helper()
	out := append([]Entry(nil), es...)
	var m map[string]any
	if err := json.Unmarshal(out[i].Message, &m); err != nil {
		t.Fatal(err)
	}
	f(m)
	b, _ := json.Marshal(m)
	out[i].Message = b
	return out
}

func TestManifestRejectsBadHistory(t *testing.T) {
	es := loadExport(t)
	cases := map[string]struct {
		in   []Entry
		want error
	}{
		"swapped order":   {[]Entry{es[1], es[0]}, ErrOrder},
		"ordinal gap":     {[]Entry{es[0], {Ordinal: 3, Message: es[1].Message}}, ErrOrder},
		"duplicate":       {[]Entry{es[0], {Ordinal: 2, Message: es[0].Message}}, ErrDuplicate},
		"version gap":     {[]Entry{{Ordinal: 1, Message: es[2].Message}}, ErrGap},
		"version reorder": {[]Entry{es[0], {Ordinal: 2, Message: es[3].Message}, {Ordinal: 3, Message: es[5].Message}, {Ordinal: 4, Message: es[2].Message}}, nil},
		"unknown field":   {edit(t, es, 0, func(m map[string]any) { m["global_seq"] = 7 }), ErrInvalid},
		"no version":      {edit(t, es, 0, func(m map[string]any) { m["version"] = 0 }), ErrInvalid},
		"no service":      {edit(t, es, 0, func(m map[string]any) { m["service"] = "" }), ErrInvalid},
	}
	for name, tc := range cases {
		_, err := NewManifest(tc.in)
		if tc.want == nil {
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", name, err, tc.want)
		}
	}
}

func TestParsedManifestDetectsChangedData(t *testing.T) {
	m, err := NewManifest(loadExport(t))
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	back, err := ParseManifest(b)
	if err != nil || back.Head() != m.Head() {
		t.Fatalf("round trip: %v", err)
	}
	tampered := bytes.Replace(b, []byte(`"qty":2`), []byte(`"qty":3`), 1)
	if bytes.Equal(tampered, b) {
		t.Fatal("fixture did not contain qty 2")
	}
	if _, err := ParseManifest(tampered); !errors.Is(err, ErrChanged) {
		t.Fatalf("tampered manifest: %v", err)
	}
}

func TestCodecRejectsUnverifiedInput(t *testing.T) {
	c, es := verified(t)
	changed := edit(t, es, 0, func(m map[string]any) { m["data"].(map[string]any)["qty"] = 9 })
	if _, err := c.Unmarshal(changed[0].Message); !errors.Is(err, ErrChanged) {
		t.Fatalf("changed data: %v", err)
	}
	unknown := edit(t, es, 5, func(m map[string]any) { m["version"] = 3 })
	if _, err := c.Unmarshal(unknown[5].Message); !errors.Is(err, ErrUnknown) {
		t.Fatalf("unknown message: %v", err)
	}
	if _, err := c.Unmarshal([]byte(`{"service":"orders"`)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("garbage: %v", err)
	}
	// whitespace and key order do not matter: same canonical content
	var v map[string]any
	_ = json.Unmarshal(es[1].Message, &v)
	pretty, _ := json.MarshalIndent(v, "", "   ")
	if env, err := c.Unmarshal(pretty); err != nil || env.GlobalSeq != -2 {
		t.Fatalf("re-encoded message: %v %v", env, err)
	}
	if _, err := c.Marshal(&loom.Envelope{Service: "orders", GlobalSeq: 1, Type: "OrderPlaced"}); !errors.Is(err, ErrUnknown) {
		t.Fatalf("native envelope marshalled: %v", err)
	}
	env, _ := c.Unmarshal(es[0].Message)
	env.Data = json.RawMessage(`{"qty":5}`)
	if _, err := c.Marshal(env); !errors.Is(err, ErrChanged) {
		t.Fatalf("edited envelope marshalled: %v", err)
	}
}

func TestUnmappedMetadataIsRejected(t *testing.T) {
	es := edit(t, loadExport(t), 0, func(m map[string]any) {
		m["metadata"] = map[string]any{"correlation_id": "c-1", "ip": "REDACTED"}
	})
	m, err := NewManifest(es)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(context.Background(), m, mapping, fold, loadExpected(t)); err == nil || !strings.Contains(err.Error(), "unmapped metadata key") {
		t.Fatalf("got %v", err)
	}
}

func TestAppendOnlyExtensionPrefixCheck(t *testing.T) {
	es := loadExport(t)
	old, err := NewManifest(es[:4])
	if err != nil {
		t.Fatal(err)
	}
	ext, err := NewManifest(es)
	if err != nil {
		t.Fatal(err)
	}
	if err := ext.Extends(old); err != nil {
		t.Fatalf("append-only extension refused: %v", err)
	}
	if err := ext.HasPrefix(old.Len(), old.Head()); err != nil {
		t.Fatal(err)
	}
	if err := old.Extends(ext); !errors.Is(err, ErrPrefix) {
		t.Fatalf("shorter manifest extends longer: %v", err)
	}
	// an edit inside the verified prefix
	edited, err := NewManifest(edit(t, es, 1, func(m map[string]any) { m["data"] = map[string]any{"amount": 1} }))
	if err != nil {
		t.Fatal(err)
	}
	if err := edited.Extends(old); !errors.Is(err, ErrPrefix) {
		t.Fatalf("edited prefix accepted: %v", err)
	}
	// a different (independently valid) order of the same streams
	swapped := []Entry{es[1], es[0], es[2], es[3], es[4], es[5]}
	swapped[0].Ordinal, swapped[1].Ordinal = 1, 2
	reordered, err := NewManifest(swapped)
	if err != nil {
		t.Fatal(err)
	}
	if err := reordered.Extends(old); !errors.Is(err, ErrPrefix) {
		t.Fatalf("reordered prefix accepted: %v", err)
	}
}
