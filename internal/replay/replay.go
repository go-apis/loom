// Package replay holds the comparable record of a replayed instance, and lets
// loomtest open a replay with loom's internals without a reverse import.
package replay

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"
)

// Record is what a build did on a fixture, in an order that does not depend
// on the run: the same build on the same fixture for the same time gives an
// equal record.
type Record struct {
	// Commands are in the order they were dispatched.
	Commands []Command `json:"commands"`
	// Deadlines are all that stood at some time, by when they were first seen.
	Deadlines []Deadline `json:"deadlines"`
	// Effects are the journal at the end, and the calls refused, by scope and key.
	Effects []Effect `json:"effects"`
	// Repairs are by instance and input digest.
	Repairs []Repair `json:"repairs"`
	// Refused are the live calls refused, by kind, name and key.
	Refused []Call `json:"refused"`
	// Failures are the errors of looks and runners, in the order they came.
	Failures []Failure `json:"failures"`
}

// Command is one command of a unit of work, also of one that failed.
type Command struct {
	At        time.Time `json:"at"`
	Cause     string    `json:"cause"` // what caused it: "loop:...", "evt:...", "timer:..."
	How       string    `json:"how"`   // CommandRun, CommandSchedule, CommandCancel or CommandBatch
	Command   string    `json:"command"`
	Namespace string    `json:"namespace"`
	Target    string    `json:"target"`
	// Key and FireAt are those of the timer written or canceled.
	Key    string          `json:"key,omitempty"`
	FireAt *time.Time      `json:"fire_at,omitempty"`
	Data   json.RawMessage `json:"data"`
	// Error is why the unit of work it was in did not commit.
	Error string `json:"error,omitempty"`
}

// How a command was given to Loom.
const (
	CommandRun      = "run"
	CommandSchedule = "schedule"
	CommandCancel   = "cancel"
	CommandBatch    = "batch"
)

// Instance names a workflow instance.
type Instance struct {
	Aggregate string `json:"aggregate"`
	Namespace string `json:"namespace"`
	ID        string `json:"id"`
}

func (in Instance) compare(b Instance) int {
	return cmp.Or(cmp.Compare(in.Aggregate, b.Aggregate), cmp.Compare(in.Namespace, b.Namespace), cmp.Compare(in.ID, b.ID))
}

// Deadline is a time that the store waits for.
type Deadline struct {
	Instance
	Kind   string    `json:"kind"` // look, wait, approval, agent, timer, operation, ending
	Name   string    `json:"name"`
	Status string    `json:"status,omitempty"`
	At     time.Time `json:"at"`
	// Seen is when the replay first found it.
	Seen time.Time `json:"seen"`
}

// Effect is one external call of a process, by its journal key.
type Effect struct {
	Scope       string          `json:"scope"`
	Key         string          `json:"key"`
	ProviderKey string          `json:"provider_key,omitempty"`
	Status      string          `json:"status"` // the journal's, or EffectNew
	Result      json.RawMessage `json:"result,omitempty"`
	// Refused: the build asked for a live call, which was not made.
	Refused bool `json:"refused,omitempty"`
	// Replayed: the build was given the recorded result.
	Replayed bool `json:"replayed,omitempty"`
}

// EffectNew is the status of an effect that the journal does not have.
const EffectNew = "new"

// Repair is the repair recorded for a rejected input of an instance.
type Repair struct {
	Instance
	OperationID       string   `json:"operation_id"`
	InputDigest       string   `json:"input_digest"`
	Findings          []string `json:"findings"`
	ReplacementID     string   `json:"replacement_id,omitempty"`
	ReplacementDigest string   `json:"replacement_digest,omitempty"`
}

// Call is a live call refused, and how often it was attempted.
type Call struct {
	Kind  string `json:"kind"`
	Name  string `json:"name"`
	Key   string `json:"key"`
	Count int    `json:"count"`
}

// Failure is an error that a look or a runner reported.
type Failure struct {
	At     time.Time `json:"at"`
	Runner string    `json:"runner"`
	Error  string    `json:"error"`
}

// Sort puts what a store or a map gave in any order into the record's order.
func (r *Record) Sort() {
	slices.SortStableFunc(r.Deadlines, func(a, b Deadline) int {
		return cmp.Or(a.Seen.Compare(b.Seen), a.At.Compare(b.At), a.compare(b.Instance),
			cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name), cmp.Compare(a.Status, b.Status))
	})
	slices.SortFunc(r.Effects, func(a, b Effect) int {
		return cmp.Or(cmp.Compare(a.Scope, b.Scope), cmp.Compare(a.Key, b.Key))
	})
	slices.SortFunc(r.Repairs, func(a, b Repair) int {
		return cmp.Or(a.compare(b.Instance), cmp.Compare(a.InputDigest, b.InputDigest))
	})
	slices.SortFunc(r.Refused, func(a, b Call) int {
		return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Name, b.Name), cmp.Compare(a.Key, b.Key))
	})
}

// Difference is one place where two records differ. A or B is empty where
// that record has nothing.
type Difference struct {
	Path string
	A, B string
}

func (d Difference) String() string {
	show := func(s string) string { return cmp.Or(s, "nothing") }
	return fmt.Sprintf("%s: %s, then %s", d.Path, show(d.A), show(d.B))
}

// Compare lists the differences from r to other, in the record's order. It is
// empty if they are equal. A path in ignore, written without indexes as in
// "commands.data.run_id", is not compared, nor is anything below it.
func (r *Record) Compare(other *Record, ignore ...string) ([]Difference, error) {
	a, err := tree(r)
	if err != nil {
		return nil, err
	}
	b, err := tree(other)
	if err != nil {
		return nil, err
	}
	c := comparison{ignore: ignore}
	c.walk("", "", a, b)
	return c.found, nil
}

func tree(r *Record) (any, error) {
	if r == nil {
		return nil, errors.New("replay: no record to compare")
	}
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	var v any
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.UseNumber()
	err = d.Decode(&v)
	return v, err
}

type comparison struct {
	ignore []string
	found  []Difference
}

type absent struct{}

func (c *comparison) walk(path, name string, a, b any) {
	if slices.Contains(c.ignore, name) || reflect.DeepEqual(a, b) {
		return
	}
	join := func(prefix, field string) string {
		if prefix == "" {
			return field
		}
		return prefix + "." + field
	}
	if x, ok := a.(map[string]any); ok {
		if y, ok := b.(map[string]any); ok {
			keys := maps.Clone(x)
			maps.Copy(keys, y)
			for _, k := range slices.Sorted(maps.Keys(keys)) {
				c.walk(join(path, k), join(name, k), field(x, k), field(y, k))
			}
			return
		}
	}
	x, xs := a.([]any)
	y, ys := b.([]any)
	if (xs || a == nil) && (ys || b == nil) {
		for i := range max(len(x), len(y)) {
			c.walk(fmt.Sprintf("%s[%d]", path, i), name, item(x, i), item(y, i))
		}
		return
	}
	c.found = append(c.found, Difference{Path: path, A: text(a), B: text(b)})
}

func field(m map[string]any, k string) any {
	if v, ok := m[k]; ok {
		return v
	}
	return absent{}
}

func item(s []any, i int) any {
	if i < len(s) {
		return s[i]
	}
	return absent{}
}

func text(v any) string {
	if _, ok := v.(absent); ok {
		return ""
	}
	raw, _ := json.Marshal(v)
	return string(raw)
}

// Driver runs a replay.
type Driver struct {
	Run    func(ctx context.Context, span time.Duration) error
	Record func(ctx context.Context) (*Record, error)
	Now    func() time.Time
}

// Opener is registered by loom at initialization. The type parameters let
// loomtest use Loom's concrete types.
type Opener[Config, Fixture, Client any] func(context.Context, Config, *Fixture) (*Client, *Driver, error)

var opener any

func RegisterOpener[Config, Fixture, Client any](open Opener[Config, Fixture, Client]) { opener = open }

func Open[Config, Fixture, Client any](ctx context.Context, cfg Config, f *Fixture) (*Client, *Driver, error) {
	return opener.(Opener[Config, Fixture, Client])(ctx, cfg, f)
}
