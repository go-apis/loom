package loom

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

// parkFaults is a worker's store. The worker dies at the kill-th point, and
// nothing it does from there on has any effect. Each write of what a delivery
// is tracked by has two points, one before it takes effect and one after.
type parkFaults struct {
	Storage
	kill   int64 // 0: never
	points atomic.Int64
	dead   atomic.Bool
}

var parkWrite = regexp.MustCompile(`(INSERT INTO|UPDATE|DELETE FROM)\s+loom_(dead_letters|checkpoints|timers|dedup)\b`)

func (s *parkFaults) point() bool {
	if s.points.Add(1) == s.kill {
		s.dead.Store(true)
	}
	return s.dead.Load()
}

func (s *parkFaults) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	write := parkWrite.MatchString(sql)
	if s.dead.Load() || write && s.point() {
		return nil, errKilled
	}
	tag, err := s.Storage.Exec(ctx, sql, args...)
	if write && s.point() {
		return nil, errKilled
	}
	return tag, err
}

func (s *parkFaults) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if s.dead.Load() {
		return nil, errKilled
	}
	return s.Storage.Query(ctx, sql, args...)
}

func (s *parkFaults) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if s.dead.Load() {
		return faultRow{}
	}
	return s.Storage.QueryRow(ctx, sql, args...)
}

func (s *parkFaults) Begin(ctx context.Context) (Tx, error) {
	if s.dead.Load() {
		return nil, errKilled
	}
	tx, err := s.Storage.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &parkFaultsTx{Tx: tx, s: s}, nil
}

type parkFaultsTx struct {
	Tx
	s     *parkFaults
	wrote bool
}

func (tx *parkFaultsTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if tx.s.dead.Load() {
		return nil, errKilled
	}
	tx.wrote = tx.wrote || parkWrite.MatchString(sql)
	return tx.Tx.Exec(ctx, sql, args...)
}

func (tx *parkFaultsTx) Commit(ctx context.Context) error {
	if tx.s.dead.Load() || tx.wrote && tx.s.point() {
		return errors.Join(errKilled, tx.Tx.Rollback(context.WithoutCancel(ctx)))
	}
	err := tx.Tx.Commit(ctx)
	if tx.wrote && tx.s.point() {
		return errKilled
	}
	return err
}

// parkRig is a store and the ways in which the process submitWork is handed an
// event that it always fails on.
type parkRig struct {
	*Client    // looks at the store, and never dies
	p          *ReactorDef
	concurrent bool
	foreign    bool
	data       string // of a foreign event
}

func newParkRig(t *testing.T, store string, react func(context.Context, *Event) ([]Command, error)) *parkRig {
	t.Helper()
	c := workflowClient(t, store)
	c.reg = retentionTestRegistry(c.reg.Service)
	return &parkRig{Client: c, p: w05Reaction(c, react), data: `{}`}
}

// parkWorker is one life of a worker.
type parkWorker struct {
	*Client
	rig    *parkRig
	faults *parkFaults
	step   func(context.Context) (int, error)
	bus    *g18Bus
}

func (r *parkRig) worker(t *testing.T, kill int64) *parkWorker {
	t.Helper()
	w := &parkWorker{Client: w05Open(t, r.Client, false), rig: r, faults: &parkFaults{Storage: r.db, kill: kill}, bus: &g18Bus{}}
	w.db, w.Client.bus = w.faults, w.bus
	w.leader.Store(true)
	if r.concurrent {
		slots, err := newProcessSlots(r.reg, map[string]int{r.p.Name: 2})
		must(t, err)
		w.processSlots = slots
	}
	runner := "process:" + r.p.Name
	w.step = w.processStep(r.p, r.p.Events, newRunnerPos(runner, w.fan.register(runner, r.p.Events)))
	must(t, w.subscribeForeign(t.Context(), r.p, r.p.Events))
	return w
}

// round has the worker do once all that it would do: fire the event's durable
// retry, as if it were due, and take the event from the log or the bus.
func (w *parkWorker) round(t *testing.T, seq int64) {
	t.Helper()
	r := w.rig
	w05Exec(t, r.Client, `UPDATE loom_timers SET fire_at=now() - interval '1 second' WHERE key=$1`, r.key(seq))
	_, err := w.fireDueTimers(t.Context(), 10)
	if r.foreign {
		err = errors.Join(err, w.bus.handle(t.Context(), r.envelope(seq)))
	} else {
		head, headErr := r.maxLogSeq(t.Context())
		must(t, headErr)
		w.fan.setHead(head)
		_, stepErr := w.step(t.Context())
		err = errors.Join(err, stepErr)
		flightWait(t, "the reactions to end", func() bool { return w.procSteps.Load() == 0 })
	}
	if err != nil && !w.faults.dead.Load() {
		t.Fatal(err)
	}
}

// envelope is a foreign event as the bus delivers it.
func (r *parkRig) envelope(seq int64) *Envelope {
	return &Envelope{Service: "elsewhere", GlobalSeq: seq, Type: "Started", SchemaVersion: 1, Data: json.RawMessage(r.data)}
}

func (r *parkRig) source() string {
	if r.foreign {
		return "elsewhere"
	}
	return r.reg.Service
}

func (r *parkRig) key(seq int64) string {
	return retryKey(r.p.Name, &Event{Service: r.source(), GlobalSeq: seq})
}

// letters counts the dead letters of an event.
func (r *parkRig) letters(t *testing.T, seq int64) (n int) {
	t.Helper()
	all, err := r.DeadLetters(t.Context(), 1000)
	must(t, err)
	for _, d := range all {
		var evt Event
		must(t, json.Unmarshal(d.Envelope, &evt))
		if evt.Service == r.source() && evt.GlobalSeq == seq {
			n++
		}
	}
	return n
}

func (r *parkRig) retrying(t *testing.T, seq int64) bool {
	t.Helper()
	var n int
	must(t, r.db.QueryRow(t.Context(), `SELECT count(*) FROM loom_timers WHERE key=$1`, r.key(seq)).Scan(&n))
	return n > 0
}

// passed reports whether the stored progress of the process is past an event
// of an instance.
func (r *parkRig) passed(t *testing.T, id uuid.UUID, seq int64) bool {
	t.Helper()
	if r.foreign {
		done, err := r.alreadyProcessed(t.Context(), r.p.Name, fmt.Sprintf("elsewhere:%d", seq))
		must(t, err)
		return done
	}
	var at int64
	var raw string
	err := r.db.QueryRow(t.Context(), `SELECT global_seq, ahead FROM loom_checkpoints WHERE runner=$1`, "process:"+r.p.Name).Scan(&at, &raw)
	if errors.Is(err, ErrNoRows) {
		return false
	}
	must(t, err)
	if at >= seq || raw == "" {
		return at >= seq
	}
	var past flightAhead
	must(t, json.Unmarshal([]byte(raw), &past))
	for _, o := range past.Open {
		if o.ID == id && o.Seq <= seq {
			return false
		}
	}
	return past.From == at && past.Upto >= seq
}

// A delivery that fails for good leaves its dead letter and the progress that
// says it is over in one transaction, wherever the worker stops.
func TestProductGapG61(t *testing.T) {
	never := Persistent(errors.New("no such account"))
	refuse := func(context.Context, *Event) ([]Command, error) { return nil, never }
	w05Stores(t, func(t *testing.T, store string) {
		for _, tc := range []struct {
			name                                string
			concurrent, foreign, retry, blocked bool
			data                                string
		}{
			{name: "in log order"},
			{name: "in log order, after a durable retry", retry: true},
			{name: "concurrent", concurrent: true},
			{name: "concurrent, after a durable retry", concurrent: true, retry: true},
			{name: "concurrent, beside a blocked instance", concurrent: true, blocked: true},
			{name: "foreign", foreign: true},
			{name: "foreign, after a durable retry", foreign: true, retry: true},
			{name: "foreign, undecodable", foreign: true, data: `[]`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := newParkRig(t, store, func(_ context.Context, evt *Event) ([]Command, error) {
					if tc.retry || evt.Namespace == "blocked" {
						return nil, NotYet("the account is not open")
					}
					return nil, never
				})
				r.concurrent, r.foreign = tc.concurrent, tc.foreign
				if tc.data != "" {
					r.data = tc.data
				}
				if tc.retry {
					r.p.Retry = &RetryPolicy{Max: 1, Min: time.Millisecond, MaxBackoff: time.Millisecond}
				}
				if tc.blocked {
					r.p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
					startWorkflow(t, t.Context(), r.Client, "blocked", nowUTC())
				}
				// one event for each point, until a worker gets through them all
				for kill := int64(1); ; kill++ {
					id, seq := uuid.Nil, kill
					if !tc.foreign {
						id, seq = startWorkflow(t, t.Context(), r.Client, "tenant-a", nowUTC())
					}
					w := r.worker(t, kill)
					settle := func() {
						t.Helper()
						for range 100 {
							w.round(t, seq)
							if w.faults.dead.Load() || r.letters(t, seq) > 0 {
								return
							}
							time.Sleep(10 * time.Millisecond)
						}
						t.Fatalf("point %d: the event is not parked", kill)
					}
					settle()
					letters, passed := r.letters(t, seq), r.passed(t, id, seq)
					// a process that reacts in log order moves on after it has armed
					// a retry, which owns the event if it stops in between
					waits := tc.retry && !tc.concurrent && !tc.foreign && r.retrying(t, seq)
					if letters > 1 || letters == 1 && !passed || passed && letters == 0 && !waits {
						t.Fatalf("stopped at point %d: %d dead letters, passed %t, retrying %t", kill, letters, passed, r.retrying(t, seq))
					}
					killed := w.faults.dead.Load()

					w = r.worker(t, 0)
					settle()
					for range 2 { // and delivered again
						w = r.worker(t, 0)
						w.round(t, seq)
					}
					if n := r.letters(t, seq); n != 1 || !r.passed(t, id, seq) || r.retrying(t, seq) {
						t.Fatalf("restarted after point %d: %d dead letters, passed %t, retrying %t", kill, n, r.passed(t, id, seq), r.retrying(t, seq))
					}
					if !killed {
						if kill < 3 {
							t.Fatalf("a worker has only %d points", kill-1)
						}
						return
					}
				}
			})
		}

		for _, concurrent := range []bool{false, true} {
			t.Run(fmt.Sprintf("a checkpoint moved meanwhile, concurrent=%t", concurrent), func(t *testing.T) {
				r := newParkRig(t, store, nil)
				r.concurrent = concurrent
				_, first := startWorkflow(t, t.Context(), r.Client, "tenant-a", nowUTC())
				_, seq := startWorkflow(t, t.Context(), r.Client, "tenant-a", nowUTC())
				w05Exec(t, r.Client, `INSERT INTO loom_checkpoints (service, runner, global_seq) VALUES ($1,$2,$3)`, r.reg.Service, "process:"+r.p.Name, first)
				moved := false
				r.p.React = func(context.Context, *Event) ([]Command, error) {
					if !moved {
						moved = true
						w05Exec(t, r.Client, `UPDATE loom_checkpoints SET global_seq=$1`, first-1)
					}
					return nil, never
				}
				w := r.worker(t, 0)
				w.round(t, seq)
				if n := r.letters(t, seq); n != 0 {
					t.Fatalf("%d dead letters without the checkpoint", n)
				}
				for range 3 {
					w.round(t, seq)
				}
				if a, b := r.letters(t, first), r.letters(t, seq); a != 1 || b != 1 || !r.passed(t, uuid.Nil, seq) {
					t.Fatalf("%d and %d dead letters, want one each", a, b)
				}
			})
		}

		t.Run("Config.ProcessConcurrency turned off", func(t *testing.T) {
			for kill, killed := int64(1), true; killed; kill++ {
				r := newParkRig(t, store, func(_ context.Context, evt *Event) ([]Command, error) {
					if evt.Namespace == "blocked" {
						return nil, NotYet("the account is not open")
					}
					return nil, never
				})
				r.p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
				r.concurrent = true
				id, blocked := startWorkflow(t, t.Context(), r.Client, "blocked", nowUTC())
				seqs := []int64{blocked}
				for i := range 4 {
					_, seq := startWorkflow(t, t.Context(), r.Client, "tenant-a", nowUTC())
					if i == 1 { // the process passes this one over
						w05Exec(t, r.Client, `UPDATE loom_events SET type='Other' WHERE global_seq=$1`, seq)
						continue
					}
					seqs = append(seqs, seq)
				}
				last := seqs[len(seqs)-1]
				w := r.worker(t, 0)
				for i := 0; r.letters(t, seqs[1])+r.letters(t, seqs[2])+r.letters(t, last) < 3; i++ {
					if i == 100 {
						t.Fatal("the other instances are not parked")
					}
					w.round(t, last)
				}
				if !r.retrying(t, blocked) || r.passed(t, id, blocked) || !r.passed(t, uuid.Nil, last) {
					t.Fatal("the blocked instance does not hold the checkpoint")
				}

				r.concurrent = false
				w = r.worker(t, kill)
				for range 3 {
					w.round(t, blocked)
				}
				killed = w.faults.dead.Load()
				if !killed && (r.letters(t, blocked) != 1 || kill < 8) {
					t.Fatalf("%d dead letters of the blocked event, %d points", r.letters(t, blocked), kill-1)
				}
				for _, r.concurrent = range []bool{kill%2 == 0, kill%2 != 0} { // and back
					w = r.worker(t, 0)
					for range 3 {
						w.round(t, blocked)
					}
				}
				for _, seq := range seqs {
					if n := r.letters(t, seq); n != 1 || !r.passed(t, uuid.Nil, seq) {
						t.Fatalf("stopped at point %d: event %d of %v has %d dead letters", kill, seq, seqs, n)
					}
				}
			}
		})

		t.Run("a flush does not void what a concurrent leader keeps", func(t *testing.T) {
			r := newParkRig(t, store, nil)
			w := r.worker(t, 0)
			w05Exec(t, r.Client, `INSERT INTO loom_checkpoints (service, runner, global_seq, ahead) VALUES ($1,$2,1,'kept')`, r.reg.Service, "process:"+r.p.Name)
			pos := w.track(newRunnerPos("process:"+r.p.Name, nil))
			pos.adopt(1, true)
			pos.seq = 2
			must(t, w.flushCheckpoints(t.Context()))
			var seq int64
			var ahead string
			must(t, r.db.QueryRow(t.Context(), `SELECT global_seq, ahead FROM loom_checkpoints`).Scan(&seq, &ahead))
			if seq != 1 || ahead != "kept" {
				t.Fatalf("the row is at %d with %q", seq, ahead)
			}
		})

		t.Run("an undecodable foreign event without a sequence", func(t *testing.T) {
			r := newParkRig(t, store, refuse)
			r.foreign = true
			at := func(id string) *Envelope {
				return &Envelope{Service: "elsewhere", AggregateID: id, Type: "Started", SchemaVersion: 1, Data: json.RawMessage(`[`)}
			}
			for kill := int64(1); ; kill++ {
				id := uuid.NewString()
				before := r.letters(t, 0)
				w := r.worker(t, kill)
				_ = w.bus.handle(t.Context(), at(id))
				for range 2 {
					must(t, r.worker(t, 0).bus.handle(t.Context(), at(id)))
				}
				if n := r.letters(t, 0) - before; n != 1 {
					t.Fatalf("stopped at point %d: %d dead letters, want 1", kill, n)
				}
				if !w.faults.dead.Load() {
					break
				}
			}
		})

		t.Run("one claim of a retry parks once", func(t *testing.T) {
			r := newParkRig(t, store, func(context.Context, *Event) ([]Command, error) { return nil, NotYet("later") })
			r.p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
			_, seq := startWorkflow(t, t.Context(), r.Client, "tenant-a", nowUTC())
			w := r.worker(t, 0)
			w.round(t, seq)
			for _, unreadable := range []bool{false, true} {
				if unreadable {
					w05Exec(t, r.Client, `INSERT INTO loom_timers (service, namespace, key, command_type, command, meta, fire_at)
						VALUES ($1,'',$2,$3,$4,'{}',now())`, r.reg.Service, r.key(seq), retryTimerType, []byte(`{"process":"gone","event":{}}`))
				}
				w05Exec(t, r.Client, `UPDATE loom_timers SET fire_at=now() - interval '1 second'`)
				due, err := w.claimDueTimers(t.Context(), 1)
				if err != nil || len(due) != 1 {
					t.Fatalf("claimed %d %v", len(due), err)
				}
				before, err := r.DeadLetters(t.Context(), 0)
				must(t, err)
				for range 2 { // the second is of a worker that lost its lease
					must(t, w.fireRetryInSlot(t.Context(), due[0]))
				}
				after, err := r.DeadLetters(t.Context(), 0)
				if err != nil || len(after) != len(before)+1 {
					t.Fatalf("unreadable=%t: %d dead letters after %d: %v", unreadable, len(after), len(before), err)
				}
			}
		})

		t.Run("one foreign event delivered twice at once", func(t *testing.T) {
			var both sync.WaitGroup
			both.Add(2)
			r := newParkRig(t, store, func(context.Context, *Event) ([]Command, error) {
				both.Done()
				both.Wait()
				return nil, never
			})
			r.foreign = true
			a, b := r.worker(t, 0), r.worker(t, 0)
			errs := make(chan error, 2)
			for _, w := range []*parkWorker{a, b} {
				go func() {
					errs <- w.bus.handle(t.Context(), &Envelope{Service: "elsewhere", GlobalSeq: 7, Type: "Started", SchemaVersion: 1, Data: json.RawMessage(`{}`)})
				}()
			}
			must(t, errors.Join(<-errs, <-errs))
			if n := r.letters(t, 7); n != 1 {
				t.Fatalf("%d dead letters, want 1", n)
			}
		})

		for _, tc := range []struct {
			name  string
			seq   int64
			retry bool // the build that could not decode it had a durable retry
			keys  bool
		}{
			{name: "from the bus", seq: 1},
			{name: "from the bus, with Config.Keys", seq: 1, keys: true},
			{name: "from the bus, without a sequence"},
			{name: "from a durable retry", seq: 1, retry: true},
		} {
			t.Run("a foreign event that only a later build can decode, "+tc.name, func(t *testing.T) {
				var reacted []int
				answer := NotYet("later")
				r := newParkRig(t, store, func(_ context.Context, evt *Event) ([]Command, error) {
					reacted = append(reacted, evt.Data.(*parkPayload).Secret)
					return nil, answer
				})
				r.foreign, r.data = true, `{"secret":70707}`
				r.p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
				if tc.seq == 0 {
					r.p.Effects = nil
				}
				worker := func(decodes bool) *parkWorker {
					t.Helper()
					r.reg.Events[0].New = func() any { return new(int) }
					if decodes {
						r.reg.Events[0].New = func() any { return &parkPayload{} }
					}
					w := r.worker(t, 0)
					if tc.keys {
						keys, err := LocalKeys(make([]byte, 32)) // disposable test database only
						must(t, err)
						w.keys = keys
					}
					return w
				}
				only := func(cause string) int64 {
					t.Helper()
					all, err := r.DeadLetters(t.Context(), 0)
					if err != nil || len(all) != 1 || all[0].Runner != "process:"+r.p.Name || !strings.Contains(all[0].Error, cause) {
						t.Fatalf("dead letters = %+v %v, want one with %q", all, err, cause)
					}
					raw := string(all[0].Envelope)
					if tc.keys && (strings.Contains(raw, "70707") || strings.Contains(raw, base64.StdEncoding.EncodeToString([]byte(r.data)))) {
						t.Fatalf("the payload is in the open: %s", raw)
					}
					return all[0].ID
				}

				if tc.retry {
					worker(true).round(t, tc.seq)
				}
				worker(false).round(t, tc.seq)
				worker(false).round(t, tc.seq)
				id := only("unmarshal")

				reacted, answer = nil, never
				w := worker(true)
				w.round(t, tc.seq)
				if again := only("unmarshal"); again != id || len(reacted) != 0 {
					t.Fatalf("letter %d after %d, reactions %v", again, id, reacted)
				}
				if err := worker(false).RedriveDeadLetter(t.Context(), id); err == nil {
					t.Fatal("redriven without decoding it")
				}
				w = worker(true)
				if err := w.RedriveDeadLetter(t.Context(), id); !errors.Is(err, never) {
					t.Fatalf("redrive: %v", err)
				}
				if again := only("no such account"); again != id {
					t.Fatalf("letter %d after %d", again, id)
				}
				worker(false).round(t, tc.seq)
				worker(true).round(t, tc.seq)
				only("no such account")

				answer = nil
				w = worker(true)
				must(t, w.RedriveDeadLetter(t.Context(), id))
				w.round(t, tc.seq)
				worker(false).round(t, tc.seq)
				if n := r.letters(t, tc.seq); n != 0 || fmt.Sprint(reacted) != "[70707 70707]" {
					t.Fatalf("%d dead letters, reactions %v", n, reacted)
				}
			})
		}

		for _, seq := range []int64{0, 1} {
			t.Run(fmt.Sprintf("a durable retry owns a foreign event that is then undecodable, sequence %d", seq), func(t *testing.T) {
				r := newParkRig(t, store, func(context.Context, *Event) ([]Command, error) { return nil, NotYet("later") })
				r.foreign = true
				r.p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
				w := r.worker(t, 0)
				w.round(t, seq)
				decodes := r.reg.Events[0].New
				r.reg.Events[0].New = func() any { return new(int) }
				must(t, r.worker(t, 0).bus.handle(t.Context(), r.envelope(seq)))
				if n := r.letters(t, seq); n != 0 || !r.retrying(t, seq) {
					t.Fatalf("%d dead letters beside the retry", n)
				}
				r.reg.Events[0].New = decodes
				r.p.React = func(context.Context, *Event) ([]Command, error) { return nil, nil }
				w = r.worker(t, 0)
				w.round(t, seq)
				if n := r.letters(t, seq); n != 0 || r.retrying(t, seq) || !r.passed(t, uuid.Nil, seq) {
					t.Fatalf("%d dead letters once the retry succeeded", n)
				}
			})
		}

		for _, tc := range []struct {
			name                          string
			concurrent, foreign, succeeds bool
		}{
			{name: "in log order"},
			{name: "in log order, and the reaction succeeds", succeeds: true},
			{name: "concurrent", concurrent: true},
			{name: "foreign", foreign: true},
		} {
			t.Run("a durable retry outlives the policy that armed it, "+tc.name, func(t *testing.T) {
				for kill, killed := int64(1), true; killed; kill++ {
					r := newParkRig(t, store, func(context.Context, *Event) ([]Command, error) { return nil, NotYet("later") })
					r.p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
					r.concurrent, r.foreign = !tc.foreign, tc.foreign
					seq := int64(1)
					if !tc.foreign {
						_, seq = startWorkflow(t, t.Context(), r.Client, "tenant-a", nowUTC())
						// the checkpoint is a row before the event
						w05Exec(t, r.Client, `INSERT INTO loom_checkpoints (service, runner, global_seq) VALUES ($1,$2,$3)`, r.reg.Service, "process:"+r.p.Name, seq-1)
					}
					w := r.worker(t, 0)
					for i := 0; !r.retrying(t, seq); i++ {
						if i == 100 {
							t.Fatal("no durable retry")
						}
						w.round(t, seq)
					}

					// a build with neither @retry nor effects
					r.p.Retry, r.p.Effects, r.concurrent = nil, nil, tc.concurrent
					reacted := 0
					r.p.React = func(context.Context, *Event) ([]Command, error) {
						reacted++
						if tc.succeeds && reacted == 1 {
							return nil, nil
						}
						return nil, never
					}
					w = r.worker(t, kill)
					for range 3 {
						w.round(t, seq)
					}
					killed = w.faults.dead.Load()
					if !killed && !tc.succeeds && reacted != 1 {
						t.Fatalf("%d reactions, want the retry's", reacted)
					}
					if tc.succeeds { // a stop may repeat a reaction, but not after it was settled
						if killed {
							reacted = 0
						}
					}
					for range 3 {
						w = r.worker(t, 0)
						w.round(t, seq)
						time.Sleep(time.Millisecond)
					}
					want := 1
					if tc.succeeds {
						want = 0
					}
					if n := r.letters(t, seq); n != want || r.retrying(t, seq) || !r.passed(t, uuid.Nil, seq) {
						t.Fatalf("stopped at point %d: %d dead letters, want %d; retrying %t", kill, n, want, r.retrying(t, seq))
					}
				}
			})
		}

		t.Run("a stop before the process's first checkpoint", func(t *testing.T) {
			for kill, killed := int64(1), true; killed; kill++ {
				r := newParkRig(t, store, func(context.Context, *Event) ([]Command, error) { return nil, NotYet("later") })
				r.p.Retry = &RetryPolicy{Max: 1, Min: time.Millisecond, MaxBackoff: time.Millisecond}
				_, seq := startWorkflow(t, t.Context(), r.Client, "tenant-a", nowUTC())
				w := r.worker(t, kill)
				w.round(t, seq)
				killed = w.faults.dead.Load()
				for range 4 {
					w = r.worker(t, 0)
					w.round(t, seq)
				}
				if n := r.letters(t, seq); n != 1 || !r.passed(t, uuid.Nil, seq) || r.retrying(t, seq) {
					t.Fatalf("stopped at point %d: %d dead letters, passed %t, retrying %t", kill, n, r.passed(t, uuid.Nil, seq), r.retrying(t, seq))
				}
			}
		})

		t.Run("a durable retry of a foreign event that was parked meanwhile", func(t *testing.T) {
			r := newParkRig(t, store, func(context.Context, *Event) ([]Command, error) { return nil, NotYet("later") })
			r.foreign, r.p.Effects = true, nil
			r.p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
			r.worker(t, 0).round(t, 1)
			// by an instance that found no retry before this one was armed
			must(t, r.settleReceipt(r.p.Name, "elsewhere:1")(t.Context(), func(tx Tx) error {
				return r.parkOn(t.Context(), tx, "process:"+r.p.Name, &Event{Service: "elsewhere", GlobalSeq: 1, Type: "Started"}, never, 1)
			}))
			reacted := 0
			r.p.React = func(context.Context, *Event) ([]Command, error) { reacted++; return nil, nil }
			r.worker(t, 0).round(t, 1)
			if n := r.letters(t, 1); n != 1 || reacted != 0 || r.retrying(t, 1) {
				t.Fatalf("%d dead letters, %d reactions, retrying %t", n, reacted, r.retrying(t, 1))
			}
		})

		t.Run("a parked foreign event is redriven", func(t *testing.T) {
			r := newParkRig(t, store, refuse)
			r.foreign = true
			w := r.worker(t, 0)
			w.round(t, 1)
			reacted := 0
			r.p.React = func(context.Context, *Event) ([]Command, error) { reacted++; return nil, nil }
			letters, err := r.DeadLetters(t.Context(), 0)
			if err != nil || len(letters) != 1 {
				t.Fatalf("dead letters = %+v %v", letters, err)
			}
			must(t, w.RedriveDeadLetter(t.Context(), letters[0].ID))
			w.round(t, 1)
			if n := r.letters(t, 1); n != 0 || reacted != 1 {
				t.Fatalf("%d dead letters, %d reactions, want none and 1", n, reacted)
			}
		})
	})
}

type parkPayload struct {
	Secret int `json:"secret"`
}
