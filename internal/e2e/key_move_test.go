package e2e_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom"
	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/e2e/billing"
	billinggen "github.com/go-apis/loom/internal/e2e/billing/loomgen"
)

// TestKeyMove proves the sequence of docs/notes/key-move.md: a service goes from one master key to another while its
// instances run, and why it takes these steps.
func TestKeyMove(t *testing.T) {
	cases := map[string]func(*keyMove){
		"each step, and back":           moveStepByStep,
		"all the way back":              moveAllTheWayBack,
		"a rewrap while clients work":   moveWhileClientsWork,
		"without step 2":                moveWithoutStep2,
		"a rewrap alone":                moveByRewrapAlone,
		"what it asks of a key service": moveCosts,
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for _, name := range slices.Sorted(maps.Keys(cases)) {
			t.Run(name, func(t *testing.T) { t.Parallel(); cases[name](newKeyMove(t, store.Own(t))) })
		}
	})
}

// keyMove is a store of a service that goes from the key old to the key new.
type keyMove struct {
	*testing.T
	store    e2e.ResourceStore
	old, new *askedKeys
	step     string                   // for what fails
	emails   map[uuid.UUID]string     // what each stream has to read as
	under    map[uuid.UUID]*askedKeys // the key that its data key was wrapped with
}

// askedKeys counts what a key service is asked.
type askedKeys struct {
	loom.KeyWrapper
	wraps, unwraps, refusals atomic.Int64
}

func (k *askedKeys) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	k.wraps.Add(1)
	return k.KeyWrapper.Wrap(ctx, dek)
}

func (k *askedKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	k.unwraps.Add(1)
	dek, err := k.KeyWrapper.Unwrap(ctx, wrapped)
	if err != nil {
		k.refusals.Add(1)
	}
	return dek, err
}

// asked is what was asked since the last time: to wrap, to unwrap, and how many of the latter were refused.
func (k *askedKeys) asked() [3]int64 {
	return [3]int64{k.wraps.Swap(0), k.unwraps.Swap(0), k.refusals.Swap(0)}
}

func newKeyMove(t *testing.T, store e2e.ResourceStore) *keyMove {
	t.Helper()
	m := &keyMove{T: t, store: store, emails: map[uuid.UUID]string{}, under: map[uuid.UUID]*askedKeys{}}
	for of, key := range map[string]**askedKeys{"o": &m.old, "n": &m.new} {
		local, err := loom.LocalKeys(bytes.Repeat([]byte(of), 32))
		if err != nil {
			t.Fatal(err)
		}
		*key = &askedKeys{KeyWrapper: local}
	}
	if err := m.deploy(m.old).Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	return m
}

func (m *keyMove) fatalf(format string, args ...any) {
	m.Helper()
	m.Fatalf("%s: %s", m.step, fmt.Sprintf(format, args...))
}

// instance is a client with the keys of one deploy, the first of which wraps.
type instance struct {
	*loom.Client
	m      *keyMove
	first  *askedKeys
	opened atomic.Int64 // how many data keys it has asked for
}

// instanceKeys counts what an instance has opened.
type instanceKeys struct {
	loom.KeyWrapper
	of *instance
}

func (k instanceKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	k.of.opened.Add(1)
	return k.KeyWrapper.Unwrap(ctx, wrapped)
}

// deploy makes an instance that has cached nothing.
func (m *keyMove) deploy(first *askedKeys, second ...loom.KeyWrapper) *instance {
	m.Helper()
	return m.deployLogging(nil, first, second...)
}

func (m *keyMove) deployLogging(log *slog.Logger, first *askedKeys, second ...loom.KeyWrapper) *instance {
	m.Helper()
	i := &instance{m: m, first: first}
	keys := loom.KeyWrapper(first)
	if len(second) > 0 {
		keys = loom.MultiKeys(first, second...)
	}
	var err error
	i.Client, err = loom.New(loom.Config{DB: m.store.DB, SQLitePath: m.store.SQLitePath, Registry: billing.NewRegistry(), Logger: log, Keys: instanceKeys{keys, i}})
	if err != nil {
		m.fatalf("%v", err)
	}
	m.Cleanup(func() {
		if err := i.Close(context.Background()); err != nil {
			m.Error(err)
		}
	})
	return i
}

// The four deploys of the sequence.
func (m *keyMove) oldAlone() *instance { m.Helper(); return m.deploy(m.old) }
func (m *keyMove) oldFirst() *instance { m.Helper(); return m.deploy(m.old, m.new) }
func (m *keyMove) newFirst() *instance { m.Helper(); return m.deploy(m.new, m.old) }
func (m *keyMove) newAlone() *instance { m.Helper(); return m.deploy(m.new) }

// makes writes sealed data to a new stream, whose data key the instance makes.
func (i *instance) makes() uuid.UUID {
	i.m.Helper()
	id := uuid.New()
	i.writes(id)
	i.m.under[id] = i.first
	return id
}

func (i *instance) writes(id uuid.UUID) {
	i.m.Helper()
	email := uuid.NewString() + "@example.com"
	if err := i.Dispatch(i.m.Context(), &billinggen.RecordContact{CommandBase: loom.CommandBase{AggregateID: id, Namespace: "default"}, Email: email}); err != nil {
		i.m.fatalf("write to %s: %v", id, err)
	}
	i.m.emails[id] = email
}

func (i *instance) load(id uuid.UUID) (string, error) {
	state, _, err := i.Load(i.m.Context(), "Contact", "default", id)
	if err != nil {
		return "", err
	}
	return state.(*billinggen.Contact).Email, nil
}

// reads opens a stream that the instance has not cached.
func (i *instance) reads(id uuid.UUID) {
	i.m.Helper()
	before := i.opened.Load()
	got, err := i.load(id)
	if err != nil || got != i.m.emails[id] {
		i.m.fatalf("read %s: %q (%v), want %q", id, got, err, i.m.emails[id])
	}
	if i.opened.Load() == before {
		i.m.fatalf("the data key of %s was cached, so this read proves nothing", id)
	}
}

func (i *instance) readsAll() {
	i.m.Helper()
	for id := range i.m.emails {
		i.reads(id)
	}
}

// overlap is a rolling deploy: an instance of the step before and one of this step work at the same time. Neither has cached anything.
func (m *keyMove) overlap(step string, before, now func() *instance) {
	m.Helper()
	m.step = step
	was, is := before(), now()
	for _, pair := range [][2]*instance{{was, is}, {is, was}} {
		writer, reader := pair[0], pair[1]
		id := writer.makes()
		reader.reads(id)
		id = writer.makes()
		reader.writes(id) // the stream of the other goes on, too
		writer.reads(id)
	}
	// Instances that have cached nothing read what all steps have made.
	before().readsAll()
	now().readsAll()
}

// rewraps is step 4: it counts, moves and counts again.
func (m *keyMove) rewraps(from, to *askedKeys) {
	m.Helper()
	left := 0
	for id, key := range m.under {
		if key == from {
			left++
		}
		m.under[id] = to
	}
	if left == 0 {
		m.fatalf("there is nothing to rewrap, so it proves nothing")
	}
	all := len(m.under)
	m.rewrap(from, to, true, loom.RewrapReport{UnderOld: left, OnTarget: all - left})
	m.rewrap(from, to, false, loom.RewrapReport{Rewrapped: left, OnTarget: all - left})
	m.rewrap(from, to, true, loom.RewrapReport{OnTarget: all})
}

func (m *keyMove) rewrap(from, to loom.KeyWrapper, dry bool, want loom.RewrapReport) {
	m.Helper()
	got, err := loom.RewrapKeys(m.Context(), loom.RewrapConfig{DB: m.store.DB, SQLitePath: m.store.SQLitePath, From: from, To: to, DryRun: dry})
	if err != nil || got != want {
		m.fatalf("rewrap, dry run %t: %+v (%v), want %+v", dry, got, err, want)
	}
}

func moveStepByStep(m *keyMove) {
	m.overlap("step 1", m.oldAlone, m.oldAlone)
	m.overlap("step 2", m.oldAlone, m.oldFirst)
	m.overlap("step 2 taken back", m.oldFirst, m.oldAlone)
	m.overlap("step 2 again", m.oldAlone, m.oldFirst)
	m.overlap("step 3", m.oldFirst, m.newFirst)
	m.overlap("step 3 taken back", m.newFirst, m.oldFirst)
	m.overlap("step 3 again", m.oldFirst, m.newFirst)
	m.step = "step 4"
	m.rewraps(m.old, m.new)
	m.overlap("step 4", m.newFirst, m.newFirst)
	m.overlap("step 4 taken back", m.newFirst, m.oldFirst)
	m.overlap("step 3 after that", m.oldFirst, m.newFirst)
	m.step = "step 4 after that"
	m.rewraps(m.old, m.new)
	m.overlap("step 5", m.newFirst, m.newAlone)
	m.overlap("step 5 taken back", m.newAlone, m.newFirst)
	m.overlap("step 5 again", m.newFirst, m.newAlone)
}

// moveAllTheWayBack is the sequence the other way round: the old key alone is safe again only after a rewrap to it.
func moveAllTheWayBack(m *keyMove) {
	m.step = "after step 5"
	m.newAlone().makes()
	m.overlap("back to the deploy of step 3", m.newAlone, m.newFirst)
	m.overlap("back to the deploy of step 2", m.newFirst, m.oldFirst)
	alone := m.oldAlone()
	for id, key := range m.under {
		if _, err := alone.load(id); (err == nil) != (key == m.old) {
			m.fatalf("the old key alone, before the rewrap to it: %v", err)
		}
	}
	m.rewraps(m.new, m.old)
	m.overlap("back to the old key alone", m.oldFirst, m.oldAlone)
}

// duringRewrap is the old key of a rewrap. It runs then each time that the run opens a data key, so between two of its writes.
type duringRewrap struct {
	loom.KeyWrapper
	then func()
}

func (d duringRewrap) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	d.then()
	return d.KeyWrapper.Unwrap(ctx, wrapped)
}

func moveWhileClientsWork(m *keyMove) {
	m.step = "before the rewrap"
	const n = 8
	seed := m.oldFirst()
	var ids []uuid.UUID // in the order in which the run goes over them
	for range n {
		ids = append(ids, seed.makes())
	}
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })

	// One of step 3, and one of step 2 that has not stopped yet, so that data keys are still made under the old key.
	is, late := m.newFirst(), m.oldFirst()
	at, moved, waiting := 0, 0, 0
	raw := openRaw(m.T, m.store)
	stored := `SELECT encode(wrapped_dek, 'hex') FROM loom_keys WHERE stream_id=$1`
	if !m.store.Postgres() {
		stored = `SELECT hex(wrapped_dek) FROM loom_keys WHERE stream_id=$1`
	}
	opens := func(id uuid.UUID, key loom.KeyWrapper) bool { // the data key as it is stored now
		wrapped, err := hex.DecodeString(strings.Join(raw.strings(m.T, stored, id.String()), ""))
		if err != nil || len(wrapped) == 0 {
			m.fatalf("the data key of %s is %x, %v", id, wrapped, err)
		}
		_, err = key.Unwrap(m.Context(), wrapped)
		return err == nil
	}
	during := func() {
		m.step = fmt.Sprintf("during the rewrap, at key %d", at+1)
		// is follows the run: the key before this one has just been moved. late comes from the other end, to those that wait.
		if at > 0 {
			if opens(ids[at-1], m.new.KeyWrapper) {
				moved++
			}
			is.reads(ids[at-1])
		}
		if opens(ids[n-1-at], m.old.KeyWrapper) {
			waiting++
		}
		late.reads(ids[n-1-at])
		late.reads(is.makes())
		is.reads(late.makes())
		at++
	}
	m.rewrap(duringRewrap{m.old, during}, m.new, false, loom.RewrapReport{Rewrapped: n})
	if at != n || moved != n-1 || waiting != n/2 {
		m.fatalf("clients read at %d keys, %d just moved and %d still waiting, want %d, %d and %d", at, moved, waiting, n, n-1, n/2)
	}
	for _, i := range []*instance{m.newFirst(), m.oldFirst()} {
		i.readsAll()
	}

	// Each has made n meanwhile. Only those of late are under the old key.
	m.step = "the second run"
	m.rewrap(m.old, m.new, true, loom.RewrapReport{UnderOld: n, OnTarget: 2 * n})
	m.rewrap(m.old, m.new, false, loom.RewrapReport{Rewrapped: n, OnTarget: 2 * n})
	m.rewrap(m.old, m.new, true, loom.RewrapReport{OnTarget: 3 * n})
	m.newAlone().readsAll()
}

// cannotRead: an instance refuses a stream, and doesn't read it as if it was shredded.
func (m *keyMove) cannotRead(i *instance, id uuid.UUID) {
	m.Helper()
	if got, err := i.load(id); err == nil || !strings.Contains(err.Error(), "unwrap data key for default/"+id.String()) {
		m.fatalf("read %q (%v), want an error that says the data key does not open", got, err)
	}
}

// logLines has the lines of a log, as far as there is room.
type logLines chan string

func (l logLines) Write(line []byte) (int, error) {
	select {
	case l <- string(line):
	default:
	}
	return len(line), nil
}

func moveWithoutStep2(m *keyMove) {
	m.step = "step 3 at once"
	log := make(logLines, 100)
	was, is := m.deployLogging(slog.New(slog.NewTextHandler(log, nil)), m.old), m.newFirst()
	if err := was.Start(m.Context(), 10*time.Millisecond); err != nil {
		m.fatalf("%v", err)
	}
	is.reads(was.makes()) // this way round it works, which hides it
	id := is.makes()
	m.cannotRead(was, id)
	m.cannotRead(m.oldAlone(), id) // nor after a rollback, when the neighbour is gone
	m.oldFirst().reads(id)         // step 2 is what was missing

	// Its log reader does not get past the event either, and all its projections and processes wait for that.
	const limit = 10 * time.Second
	for late := time.After(limit); ; {
		select {
		case line := <-log:
			if strings.Contains(line, "log reader failed") && strings.Contains(line, id.String()) {
				return
			}
		case <-late:
			m.fatalf("no log reader that failed at %s after %v", id, limit)
		}
	}
}

func moveByRewrapAlone(m *keyMove) {
	m.step = "a rewrap alone"
	running := m.oldAlone()
	id := running.makes()
	m.rewraps(m.old, m.new)
	m.cannotRead(running, id)
	m.newAlone().reads(id)
	m.newAlone().writes(id)
}

// moveCosts has the numbers of docs/notes/key-move.md.
func moveCosts(m *keyMove) {
	type calls = [3]int64 // to wrap, to unwrap, and of these refused
	asks := func(step string, old, new calls, does func()) {
		m.Helper()
		m.step = step
		m.old.asked()
		m.new.asked()
		does()
		if o, n := m.old.asked(), m.new.asked(); o != old || n != new {
			m.fatalf("it asks the old key %v and the new one %v, want %v and %v", o, n, old, new)
		}
	}
	const n = 5
	m.step = "before"
	var ids []uuid.UUID
	for range n {
		ids = append(ids, m.oldAlone().makes())
	}
	read := func(of func() *instance) func() { return func() { of().reads(ids[0]) } }

	asks("a stream of the old key, the old one first", calls{0, 1, 0}, calls{}, read(m.oldFirst))
	asks("a stream of the old key, the new one first", calls{0, 1, 0}, calls{0, 1, 1}, read(m.newFirst))
	asks("the first dry run", calls{0, n, 0}, calls{}, func() { m.rewrap(m.old, m.new, true, loom.RewrapReport{UnderOld: n}) })
	asks("the rewrap", calls{0, n, 0}, calls{n, 1, 0}, func() { m.rewrap(m.old, m.new, false, loom.RewrapReport{Rewrapped: n}) })
	asks("the last dry run", calls{0, n, n}, calls{0, n, 0}, func() { m.rewrap(m.old, m.new, true, loom.RewrapReport{OnTarget: n}) })
	asks("a rewrap of what is done", calls{0, n, n}, calls{0, n, 0}, func() { m.rewrap(m.old, m.new, false, loom.RewrapReport{OnTarget: n}) })
	// The whole of step 4: 5 for each that it moves, 6 for each that was done, and 1.
	m.oldAlone().makes()
	m.oldAlone().makes()
	asks("step 4 with 2 to move and n done", calls{0, 3 * (n + 2), 3*n + 2}, calls{2, 3*n + 3, 0}, func() {
		m.rewrap(m.old, m.new, true, loom.RewrapReport{UnderOld: 2, OnTarget: n})
		m.rewrap(m.old, m.new, false, loom.RewrapReport{Rewrapped: 2, OnTarget: n})
		m.rewrap(m.old, m.new, true, loom.RewrapReport{OnTarget: n + 2})
	})
	asks("a stream of the new key, the old one first", calls{0, 1, 1}, calls{0, 1, 0}, read(m.oldFirst))
	asks("a stream of the new key, the new one first", calls{}, calls{0, 1, 0}, read(m.newFirst))
	asks("a stream of the new key, and that alone", calls{}, calls{0, 1, 0}, read(m.newAlone))

	// Opened once for the event and once for the snapshot, since a key that is not committed yet is not cached.
	asks("a new stream, the old one first", calls{1, 2, 0}, calls{}, func() { m.oldFirst().makes() })

	// PostgreSQL has the cache. An instance on SQLite asks each time.
	again := calls{0, 1, 0}
	if m.store.Postgres() {
		again = calls{}
	}
	is := m.newAlone()
	is.reads(ids[0])
	asks("the same stream again", calls{}, again, func() {
		if got, err := is.load(ids[0]); err != nil || got != m.emails[ids[0]] {
			m.fatalf("%q, %v", got, err)
		}
	})
}
