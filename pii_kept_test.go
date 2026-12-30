package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
)

// callsOutside calls tap before every call to the store that is not in a
// transaction, and before one begins. SQLite has one writer, so nothing else can
// be done within.
type callsOutside struct{ tappedStorage }

func (s *callsOutside) Begin(ctx context.Context) (Tx, error) {
	if err := s.tap(); err != nil {
		return nil, err
	}
	return s.Storage.Begin(ctx)
}

// readable is what the store keeps of the letters and retries, with every field opened that a key of
// the store opens.
func (s replacedStore) readable() string {
	s.t.Helper()
	ctx := s.t.Context()
	var out strings.Builder
	rows, err := s.db.Query(ctx, `SELECT wrapped_dek FROM loom_keys`)
	s.ok(err)
	keys, err := collectRows(rows, func(r ScanRow) (wrapped []byte, err error) { return wrapped, r.Scan(&wrapped) })
	s.ok(err)
	var open func(value any)
	open = func(value any) {
		switch v := value.(type) {
		case map[string]any:
			for name, each := range v {
				out.WriteString(name + " ")
				open(each)
			}
		case []any:
			for _, each := range v {
				open(each)
			}
		case string:
			out.WriteString(v + "\n")
			raw, _ := json.Marshal(v)
			for _, wrapped := range keys {
				dek, err := s.keys.Unwrap(ctx, wrapped)
				s.ok(err)
				if plain, err := openField(dek, raw); isSealed(raw) && err == nil {
					out.WriteString("opened: " + string(plain) + "\n")
				}
			}
		}
	}
	for _, sql := range []string{
		`SELECT envelope, error, coalesce(workflow_failure, '{}') FROM loom_dead_letters`,
		`SELECT envelope, error, coalesce(workflow_failure, '{}') FROM loom_dismissed_letters`,
		`SELECT command, '', '{}' FROM loom_timers`,
	} {
		rows, err := s.db.Query(ctx, sql)
		s.ok(err)
		_, err = collectRows(rows, func(r ScanRow) (_ struct{}, err error) {
			var doc, failure []byte
			var text string
			err = r.Scan(&doc, &text, &failure)
			for _, raw := range [][]byte{doc, failure} {
				var value any
				_ = json.Unmarshal(raw, &value)
				open(value)
			}
			out.WriteString(text + "\n")
			return struct{}{}, err
		})
		s.ok(err)
	}
	return out.String()
}

// The event that tell brings about, as a process is given it.
func (s replacedStore) told(id uuid.UUID, tin string) *Event {
	s.t.Helper()
	at := s.headOrZero(s.t.Context())
	s.tell(id, tin)
	events, err := s.readLog(s.t.Context(), s.db, at, 1)
	s.ok(err)
	event, err := s.decodeEvent(s.t.Context(), events[0])
	s.ok(err)
	return event
}

// TestDismissalAfterShredKeepsNothing: a letter was parked with its values as they are, since
// its key could not be had. Whenever another instance shreds the stream while the letter
// is dismissed, the record keeps nothing that a key opens, and no key is made for it.
func TestDismissalAfterShredKeepsNothing(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		a, b := replacedClient(t, store, 100), replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		const tin = "123-45-6789"
		storage := b.db
		letters := map[string]func(id uuid.UUID) (runner string, envelope any){
			"an event": func(id uuid.UUID) (string, any) { return "process:react", b.told(id, tin) },
			"a timer": func(id uuid.UUID) (string, any) {
				b.tell(id, "z")
				return "timer", map[string]any{"timer_key": "k", "command_type": "Tell", "command_version": 1,
					"command": tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, "Ada"}}
			},
		}
		for name, letter := range letters {
			for _, renewed := range []bool{false, true} { // whether the stream has a new key then
				t.Run(fmt.Sprintf("%s, renewed=%t", name, renewed), func(t *testing.T) {
					a, b := a, b
					a.t, b.t = t, t
					for at, reached := 1, true; reached; at++ {
						id := uuid.New()
						runner, envelope := letter(id)
						raw, err := json.Marshal(envelope)
						b.ok(err)
						pagingExec(t, b.db, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('replaced',$1,$2,$3,1)`,
							runner, raw, "refused "+tin)
						calls := 0
						b.db = &callsOutside{tappedStorage{storage, func() error {
							if calls++; calls == at {
								a.ok(a.Shred(ctx, "default", id))
								if renewed {
									a.tell(id, "new")
								}
								b.clearKeyCache() // it has heard of it
							}
							return nil
						}}}
						b.Client.db = b.db
						_, err = b.DismissDeadLetter(ctx, openLetters(t, a.Client)[0], "x")
						b.db = storage
						b.Client.db = storage
						if reached = calls >= at; err != nil {
							t.Fatalf("shredded before call %d: %v", at, err)
						}
						if at == 1 && calls < 3 {
							t.Fatalf("the dismissal made %d calls", calls)
						}
						if kept := a.readable(); reached && strings.Contains(kept, tin) {
							t.Errorf("shredded before call %d of %d, the store keeps %s", at, calls, kept)
						}
						if n := a.count(`SELECT count(*) FROM loom_keys WHERE stream_id=$1`, id); reached && (n == 1) != renewed {
							t.Errorf("shredded before call %d, the stream has %d keys", at, n)
						}
						pagingExec(t, a.db, `DELETE FROM loom_dismissed_letters`)
					}
				})
			}
		}

		// v0.223.0 runs beside this release, and parks what a reaction under way during the shred was
		// given, when the stream has its new key. The event is older, if the letter is not.
		t.Run("parked after the new key", func(t *testing.T) {
			id := uuid.New()
			raw, err := json.Marshal(b.told(id, tin))
			b.ok(err)
			a.ok(a.Shred(ctx, "default", id))
			a.tell(id, "new")
			b.fresh()
			pagingExec(t, a.db, `INSERT INTO loom_dead_letters (service, runner, envelope, error, attempts) VALUES ('replaced','process:react',$1,'x',1)`, raw)
			_, err = b.DismissDeadLetter(ctx, openLetters(t, b.Client)[0], "x")
			b.ok(err)
			if kept := a.readable(); strings.Contains(kept, tin) {
				t.Errorf("the store keeps %s", kept)
			}
		})
	})
}

// TestWhatIsStoredAfterAShredIsNotReadable: the stream of an event, or of a command, is shredded while it is worked
// on, and what fails then quotes the value. What Loom stores of that keeps the value from
// everybody.
func TestWhatIsStoredAfterAShredIsNotReadable(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		const tin = "123-45-6789"
		s := replacedClient(t, store, 100)
		other := replacedClient(t, store, 100)
		ctx := t.Context()
		p := s.reg.Processes[0]
		var id uuid.UUID
		var cause error
		p.React = func(_ context.Context, e *Event) ([]Command, error) {
			if tin := e.Data.(*tinTold).Tin; tin != "" {
				other.ok(other.Shred(ctx, "default", id))
				return nil, fmt.Errorf("%w for %s", cause, tin)
			}
			return nil, errors.New("nothing to work with")
		}
		keeps := func(t *testing.T, what, instead string, rows int) {
			t.Helper()
			kept := other.fresh().readable()
			if strings.Contains(kept, tin) || !strings.Contains(kept, instead) {
				t.Errorf("%s keeps %s", what, kept)
			}
			if n := s.count(`SELECT (SELECT count(*) FROM loom_dead_letters) + (SELECT count(*) FROM loom_timers)`); n != rows {
				t.Errorf("%s: %d rows, want %d", what, n, rows)
			}
			for _, table := range []string{"loom_dead_letters", "loom_timers"} {
				pagingExec(t, s.db, `DELETE FROM `+table)
			}
		}
		clean := func(t *testing.T, what string, rows int) { t.Helper(); keeps(t, what, protectedValue, rows) }
		deliver := func(t *testing.T) {
			t.Helper()
			id = uuid.New()
			evt := s.told(id, tin)
			n, err := s.reactWithRetry(ctx, p, evt, 1)
			if err == nil {
				t.Fatal("it did not fail")
			}
			s.ok(s.exhausted(ctx, "process:react", p, evt, err, n))
		}

		for name, failure := range map[string]error{"an error": errors.New("bad"), "NotYet": NotYet("waiting"), "a classified failure": &WorkflowFailure{
			Class: WorkflowFailureClass("of " + tin), Code: "refused " + tin, Owner: tin, Remedy: "correct " + tin, RetryAt: nowUTC().Add(time.Hour), Cause: errors.New("bad " + tin)}} {
			t.Run(name, func(t *testing.T) {
				s, other := s, other
				s.t, other.t = t, t
				cause = failure
				p.Retry = nil
				deliver(t)
				clean(t, "the letter", 1)
				p.Retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Hour}
				deliver(t)
				clean(t, "the retry", 1)
			})
		}

		t.Run("the ladder", func(t *testing.T) {
			cause = errors.New("bad")
			id = uuid.New()
			s.ladder = []time.Duration{time.Nanosecond, time.Hour}
			defer func() { s.ladder = nil }()
			s.ok(s.park(ctx, "process:react", s.told(id, tin), errors.New("x")))
			pagingExec(t, s.db, `UPDATE loom_dead_letters SET redrive_at=$1`, nowUTC().Add(-time.Second))
			s.ok(s.redriveDue(ctx))
			if n := s.count(`SELECT redrives FROM loom_dead_letters`); n != 1 {
				t.Errorf("%d redrives", n)
			}
			clean(t, "the letter", 1)
		})

		t.Run("a skipped event", func(t *testing.T) {
			projection := s.reg.Projections[0]
			id = uuid.New()
			evt := s.told(id, tin)
			err := s.haltProjection(ctx, projection, evt.GlobalSeq-1, 0, nil, evt, errors.New("no place for "+tin))
			if stalled := (*stallError)(nil); !errors.As(err, &stalled) {
				t.Fatal(err)
			}
			other.ok(other.Shred(ctx, "default", id))
			s.fresh()
			_, err = s.SkipStalled(ctx, "people")
			s.ok(err)
			keeps(t, "the letter", withheldError, 1)
		})

		t.Run("a stored command", func(t *testing.T) {
			def := s.reg.Aggregates[0].Commands[0]
			handle := def.Handle
			defer func() { def.Handle = handle }()
			id = uuid.New()
			s.tell(id, "z")
			def.Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				return nil, fmt.Errorf("no such number: %s", cmd.(*tinCmd).Tin)
			}
			cmd := &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, ""}
			s.ok(s.Schedule(ctx, After(cmd, time.Hour)))
			batch, err := s.EnqueueBatch(ctx, "default", []Command{cmd})
			s.ok(err)
			pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Second))
			if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			if n, err := s.batchStep(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			failed, err := s.BatchFailures(ctx, batch)
			if err != nil || len(failed) != 1 || !strings.Contains(failed[0].Error, "no such number: "+protectedValue) {
				t.Errorf("the batch failed with %+v, %v", failed, err)
			}
			other.ok(other.Shred(ctx, "default", id))
			clean(t, "the letter", 1)
		})
	})
}

// TestStoredTextsAreLookedThroughAgain: a text of the application that is in the store goes into another record. Nothing
// says for sure that it was looked through before: v0.223.0 beside this release replaces the texts of a
// letter and leaves sealed_at as it is. So it is looked through with the values, or withheld with all the others if they cannot be read.
func TestStoredTextsAreLookedThroughAgain(t *testing.T) {
	const tin = "123-45-6789"
	raw := []byte(`{"class":"of ` + tin + `","code":"refused ` + tin + `","owner":"` + tin + `","remedy":"call ` + tin + `"}`)
	found := WorkflowFailure{Class: "of " + protectedValue, Code: "refused " + protectedValue, Owner: protectedValue, Remedy: "call " + protectedValue}
	withheld := WorkflowFailure{Class: withheldError, Code: withheldError, Owner: withheldError, Remedy: withheldError}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		// What is done to the stream before the text is copied, and whether its values can be read then.
		for _, shred := range []struct {
			name     string
			do       func(s replacedStore, id uuid.UUID)
			readable bool
		}{
			{"not shredded", func(replacedStore, uuid.UUID) {}, true},
			{"shredded", func(s replacedStore, id uuid.UUID) { s.ok(s.Shred(ctx, "default", id)); s.fresh() }, false},
			{"shredded, with a new key", func(s replacedStore, id uuid.UUID) { s.ok(s.Shred(ctx, "default", id)); s.fresh().tell(id, "new") }, false},
		} {
			wantError, wantFailure := "bad "+protectedValue, found
			if !shred.readable {
				wantError, wantFailure = withheldError, withheld
			}
			start := func(t *testing.T) replacedStore {
				s := s
				s.t = t
				for _, table := range []string{"loom_dead_letters", "loom_dismissed_letters", "loom_timers", "loom_checkpoints"} {
					pagingExec(t, s.db, `DELETE FROM `+table)
				}
				return s
			}
			dismissed := func(t *testing.T, s replacedStore) *Dismissal {
				t.Helper()
				out, err := s.DismissDeadLetter(ctx, openLetters(t, s.Client)[0], "x")
				s.ok(err)
				if kept := s.fresh().readable(); strings.Contains(strings.ReplaceAll(kept, "opened: \""+tin, ""), tin) {
					t.Errorf("the store keeps %s", kept)
				}
				return out
			}
			for _, marked := range []bool{true, false} { // as this release parks it, or v0.223.0
				t.Run(fmt.Sprintf("a dismissal, %s, sealed_at=%t", shred.name, marked), func(t *testing.T) {
					s := start(t)
					id := uuid.New()
					s.ok(s.park(ctx, "process:react", s.told(id, tin), errors.New("x")))
					if !marked {
						envelope := []byte{}
						s.ok(s.db.QueryRow(ctx, `SELECT envelope FROM loom_dead_letters`).Scan(&envelope))
						var doc map[string]any
						s.ok(json.Unmarshal(envelope, &doc))
						delete(doc, "sealed_at")
						delete(doc, "sealed_seq")
						envelope, err := json.Marshal(doc)
						s.ok(err)
						pagingExec(t, s.db, `UPDATE loom_dead_letters SET envelope=$1`, envelope)
					}
					// as a step of v0.223.0's ladder does
					pagingExec(t, s.db, `UPDATE loom_dead_letters SET error=$1, workflow_failure=$2`, "bad "+tin, raw)
					shred.do(s, id)
					if out := dismissed(t, s); out.Error != wantError || *out.Failure != wantFailure {
						t.Errorf("kept %q, %+v", out.Error, out.Failure)
					}
				})
			}

			t.Run("a class of Loom's own, "+shred.name, func(t *testing.T) {
				s := start(t)
				id := uuid.New()
				s.ok(s.park(ctx, "process:react", s.told(id, tin), &WorkflowFailure{Class: FailureWork, Code: "refused"}))
				shred.do(s, id)
				want := WorkflowFailure{Class: FailureWork, Code: "refused"}
				if !shred.readable {
					want.Code = withheldError
				}
				if out := dismissed(t, s); *out.Failure != want {
					t.Errorf("kept %+v, want %+v", out.Failure, want)
				}
			})

			// The error that v0.223.0 left with a halted projection.
			for _, skips := range []string{"this release", "v0.223.0"} {
				t.Run("a skipped event, "+shred.name+", skipped by "+skips, func(t *testing.T) {
					s := start(t)
					id := uuid.New()
					evt := s.told(id, tin)
					pagingExec(t, s.db, `INSERT INTO loom_checkpoints (service, runner, global_seq, failing_seq, attempts, last_error) VALUES ('replaced','projection:people',$1,$2,1,$3)`,
						evt.GlobalSeq-1, evt.GlobalSeq, "bad "+tin)
					shred.do(s, id)
					_, err := s.SkipStalled(ctx, "people")
					s.ok(err)
					letters, err := s.DeadLetters(ctx, 0)
					s.ok(err)
					if letters[0].Error != wantError {
						t.Errorf("the letter keeps %q", letters[0].Error)
					}
					if skips == "v0.223.0" { // it copies the text, beside a value that reads as zero after the shred
						pagingExec(t, s.db, `UPDATE loom_dead_letters SET error=$1`, "bad "+tin)
					}
					if out := dismissed(t, s); out.Error != wantError {
						t.Errorf("the dismissal keeps %q", out.Error)
					}
				})
			}

			t.Run("a retry that is moved while it runs, "+shred.name, func(t *testing.T) {
				s := start(t)
				id := uuid.New()
				evt := s.told(id, tin)
				p := s.reg.Processes[0]
				react := p.React
				defer func() { p.React, p.Retry = react, nil }()
				p.Retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Hour}
				s.ok(s.exhausted(ctx, "process:react", p, evt, errors.New("x"), 1))
				var command []byte
				s.ok(s.db.QueryRow(ctx, `SELECT command FROM loom_timers`).Scan(&command))
				var rec map[string]any
				s.ok(json.Unmarshal(command, &rec))
				delete(rec, "not_yet") // as v0.223.0 has it
				rec["last_error"], rec["failure"] = "bad "+tin, json.RawMessage(raw)
				command, err := json.Marshal(rec)
				s.ok(err)
				pagingExec(t, s.db, `UPDATE loom_timers SET command=$1, fire_at=$2`, command, nowUTC().Add(-time.Second))
				shred.do(s, id)
				p.React = func(context.Context, *Event) ([]Command, error) {
					return nil, &lostDelivery{delivery: delivery{process: "react", service: "replaced", seq: evt.GlobalSeq}, ran: 1, now: 2}
				}
				if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				s.ok(s.db.QueryRow(ctx, `SELECT command FROM loom_timers`).Scan(&command))
				var kept retryRecord
				s.ok(json.Unmarshal(command, &kept))
				if kept.Version != 2 || kept.LastError != wantError || *kept.Failure != wantFailure {
					t.Errorf("version %d keeps %q, %+v", kept.Version, kept.LastError, kept.Failure)
				}
			})
		}
	})
}

// TestAReactionThatChangesItsEvent: a reaction takes the value out of the event that it was given, and then says it. It is
// looked for as the event had it before.
func TestAReactionThatChangesItsEvent(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		const tin = "123-45-6789"
		s := replacedClient(t, store, 100)
		ctx, p, projection := t.Context(), s.reg.Processes[0], s.reg.Projections[0]
		said := func(data any) error {
			told := data.(*tinTold)
			tin := told.Tin
			told.Tin = ""
			return &WorkflowFailure{Class: FailureWork, Code: "of " + tin, RetryAt: nowUTC(), Cause: NotYet("waiting for " + tin)}
		}
		p.React = func(_ context.Context, e *Event) ([]Command, error) { return nil, said(e.Data) }
		p.Retry = &RetryPolicy{Max: 1, Min: time.Minute, MaxBackoff: time.Hour}
		clean := func(what, sql string) {
			t.Helper()
			var text string
			s.ok(s.db.QueryRow(ctx, sql).Scan(&text))
			if strings.Contains(text, tin) || !strings.Contains(text, protectedValue) {
				t.Errorf("%s keeps %s", what, text)
			}
		}
		const letter = `SELECT error || ' ' || CAST(workflow_failure AS text) FROM loom_dead_letters`

		evt := s.told(uuid.New(), tin)
		n, err := s.reactWithRetry(ctx, p, evt, 1)
		s.ok(s.exhausted(ctx, "process:react", p, evt, err, n))
		clean("the retry", `SELECT CAST(command AS text) FROM loom_timers`)
		pagingExec(t, s.db, `DELETE FROM loom_timers`)

		// The retry of an event that is as it was.
		s.ok(s.exhausted(ctx, "process:react", p, s.told(uuid.New(), tin), errors.New("x"), 1))
		pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Second))
		if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		clean("the letter of a retry", letter)
		pagingExec(t, s.db, `DELETE FROM loom_dead_letters`)

		s.ladder = []time.Duration{time.Nanosecond, time.Hour}
		s.ok(s.park(ctx, "process:react", s.told(uuid.New(), tin), errors.New("x")))
		pagingExec(t, s.db, `UPDATE loom_dead_letters SET redrive_at=$1`, nowUTC().Add(-time.Second))
		s.ok(s.redriveDue(ctx))
		clean("the letter of a redrive", letter)

		evt = s.told(uuid.New(), tin)
		err = said(evt.Data)
		if stalled := (*stallError)(nil); !errors.As(s.haltProjection(ctx, projection, evt.GlobalSeq-1, 0, nil, evt, err), &stalled) {
			t.Fatal("the projection is not halted")
		}
		clean("the halted projection", `SELECT last_error FROM loom_checkpoints WHERE runner='projection:people'`)
	})
}

// numberTold reads a tin of any form and cannot write each: encoding/json refuses a json.Number that is none, and quotes it.
type numberTold struct {
	Tin json.Number `json:"tin"`
}

func (*numberTold) LoomEvent() string { return "Told" }

func (e *numberTold) UnmarshalJSON(raw []byte) error {
	var old tinTold
	err := json.Unmarshal(raw, &old)
	e.Tin = json.Number(old.Tin)
	return err
}

// loudTold panics with its value when it is written, and mumbledTold when it is read.
type (
	loudTold    struct{ tinTold }
	mumbledTold struct{ tinTold }
)

func (e *loudTold) MarshalJSON() ([]byte, error) { panic("cannot write " + e.Tin) }

func (e *mumbledTold) UnmarshalJSON(raw []byte) error {
	_ = json.Unmarshal(raw, &e.tinTold)
	panic("cannot read " + e.Tin)
}

// loudState panics with the value that it folds.
type loudState struct{ tinState }

func (*loudState) Fold(_ string, data any) error { panic("cannot fold " + data.(*tinTold).Tin) }

// datedTold takes a tin for a time, and what refuses it quotes it.
type datedTold struct {
	Tin  time.Time `json:"tin"`
	Name string    `json:"name"`
}

func (*datedTold) LoomEvent() string { return "Told" }

// TestNothingErasedIsKeptAsUnkept: an event cannot be written or read, and the error of its encoder or decoder quotes the value. Its letter says what
// is missing and of which type it was. Neither that nor a dismissal has the value. Nor has the failure of a command that has no value itself, and
// only comes after an event that cannot be read.
func TestNothingErasedIsKeptAsUnkept(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		const tin = "123-45-6789"
		s := replacedClient(t, store, 100)
		ctx := t.Context()
		def, p := s.reg.Events[0], s.reg.Processes[0]
		fits := def.New
		check := func(t *testing.T, id uuid.UUID, unkept string) {
			t.Helper()
			s.ok(s.Shred(ctx, "default", id)) // from here on nothing opens what is sealed
			defer pagingExec(t, s.db, `DELETE FROM loom_dismissed_letters`)
			letters, err := s.DeadLetters(ctx, 0)
			if err != nil || len(letters) != 1 {
				t.Fatalf("%+v, %v", letters, err)
			}
			var envelope struct{ Unkept string }
			if err := json.Unmarshal(letters[0].Envelope, &envelope); err != nil || !strings.Contains(envelope.Unkept, unkept) || (envelope.Unkept == "") != (unkept == "") {
				t.Errorf("unkept is %q, want %q (%v)", envelope.Unkept, unkept, err)
			}
			for _, stage := range []string{"the letter", "the dismissal"} {
				if stage == "the dismissal" {
					if _, err := s.DismissDeadLetter(operator(ctx, "ada"), letters[0].ID, "obsolete"); err != nil {
						t.Fatal(err)
					}
				}
				if kept := s.readable(); strings.Contains(kept, tin) || kept == "" {
					t.Errorf("%s keeps %s", stage, kept)
				}
			}
		}
		for name, is := range map[string]struct {
			new    func() any
			unkept string
		}{
			"an error":    {func() any { return &numberTold{} }, "its data, a *loom.numberTold"},
			"its encoder": {func() any { return &loudTold{} }, "its data, a *loom.loudTold"},
		} {
			t.Run(name, func(t *testing.T) {
				defer func() { def.New = fits }()
				id := uuid.New()
				s.tell(id, tin)
				def.New = is.new
				events, err := s.readLog(ctx, s.db, s.headOrZero(ctx)-1, 1)
				s.ok(err)
				evt, err := s.decodeEvent(ctx, events[0])
				s.ok(err)
				p.React = func(ctx context.Context, e *Event) ([]Command, error) {
					s.ok(s.Shred(ctx, e.Namespace, id))
					return nil, Persistent(errors.New("cannot work with " + tin))
				}
				n, cause := s.reactWithRetry(ctx, p, evt, 1)
				s.ok(s.exhausted(ctx, "process:react", p, evt, cause, n))
				check(t, id, is.unkept)
			})
		}
		t.Run("a time", func(t *testing.T) {
			id := uuid.New()
			evt := s.told(id, tin)
			evt.At = time.Date(12345, 1, 1, 0, 0, 0, 0, time.UTC)
			s.ok(s.park(ctx, "process:react", evt, errors.New("x")))
			check(t, id, "its time")
		})
		t.Run("data that the store refuses", func(t *testing.T) {
			id := uuid.New()
			env := &Envelope{Service: "other", Type: "Told", Namespace: "default", AggregateID: id.String(), GlobalSeq: 5, SchemaVersion: 1,
				Data: json.RawMessage(`{"tin":"` + tin + `","name":"\u0000"}`)}
			s.ok(s.parkUndecoded(ctx, "process:react", env, errors.New("no upcast of "+tin), 0))
			unkept := ""
			if store.Postgres() {
				unkept = "its data, which PostgreSQL refuses (SQLSTATE 22"
			}
			check(t, id, unkept)
		})
		t.Run("the receipt of an effect", func(t *testing.T) {
			p.Effects = []string{"submit"}
			p.React = func(ctx context.Context, e *Event) ([]Command, error) {
				_, err := OnceReconciled(ctx, "submit", json.RawMessage(`{}`), func(context.Context, EffectIntent) (json.Number, error) { return tin, nil },
					func(context.Context, EffectIntent) (json.Number, EffectAcceptance, error) {
						return "", EffectUnknown, nil
					})
				return nil, err
			}
			if _, err := s.reactWithRetry(ctx, p, s.told(uuid.New(), tin), 1); err == nil {
				t.Fatal("the receipt was taken")
			}
			var kept string
			s.ok(s.db.QueryRow(ctx, `SELECT error FROM loom_effects`).Scan(&kept))
			if strings.Contains(kept, tin) || !strings.Contains(kept, "receipt does not serialize") || !strings.Contains(kept, "a json.Number") {
				t.Errorf("the effect keeps %q", kept)
			}
		})
		t.Run("an event of the past", func(t *testing.T) {
			tell := s.reg.Aggregates[0].Commands[0]
			fields := tell.PII
			defer func() { def.New, tell.PII = fits, fields }()
			id := uuid.New()
			s.tell(id, tin)
			def.New, tell.PII = func() any { return &datedTold{} }, nil // nothing tells Loom to look for a value
			cmd := &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "", "Ada"}
			err := s.fresh().Dispatch(ctx, cmd)
			if at := (*time.ParseError)(nil); !errors.As(err, &at) || at.Value != tin {
				t.Errorf("the caller cannot see the cause of %v", err)
			}
			batch, err := s.EnqueueBatch(ctx, "default", []Command{cmd})
			s.ok(err)
			if n, err := s.batchStep(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			failed, err := s.BatchFailures(ctx, batch)
			if err != nil || len(failed) != 1 {
				t.Fatalf("%+v, %v", failed, err)
			}
			s.ok(s.Schedule(ctx, At(cmd, nowUTC().Add(-time.Hour))))
			if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			letters, err := s.DeadLetters(ctx, 0)
			if err != nil || len(letters) != 1 {
				t.Fatalf("%+v, %v", letters, err)
			}
			for what, text := range map[string]string{"the batch": failed[0].Error, "the letter": letters[0].Error} {
				if strings.Contains(text, tin) || !strings.Contains(text, `event at version 1: decode Told: its field "tin" is refused (*time.ParseError)`) {
					t.Errorf("%s says %q", what, text)
				}
			}
			check(t, id, "")
		})
		// The command that fails has no value itself, so nothing tells Loom what to look for in the text of a panic.
		tell, state := s.reg.Aggregates[0].Commands[0], s.reg.Aggregates[0].NewState
		for name, breaks := range map[string]func(){
			"the decoder of an event of the past panics": func() { def.New = func() any { return &mumbledTold{} } },
			"the fold of an event of the past panics":    func() { s.reg.Aggregates[0].NewState = func() AggregateState { return &loudState{} } },
			"a handler panics": func() {
				tell.Handle = func(_ context.Context, state AggregateState, _ Command) ([]any, error) {
					panic("cannot work with " + state.(*tinState).Tins)
				}
			},
		} {
			t.Run(name, func(t *testing.T) {
				fields, handle := tell.PII, tell.Handle
				defer func() { def.New, tell.PII, tell.Handle, s.reg.Aggregates[0].NewState = fits, fields, handle, state }()
				id := uuid.New()
				s.tell(id, tin)
				tell.PII = nil
				breaks()
				s.ok(s.fresh().Schedule(ctx, At(&tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "", "Ada"}, nowUTC().Add(-time.Hour))))
				if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				letters, err := s.DeadLetters(ctx, 0)
				if err != nil || len(letters) != 1 || letters[0].Error != "loom: the command of a timer panicked: a string, which the log has" {
					t.Fatalf("%+v, %v", letters, err)
				}
				check(t, id, "")
			})
		}
		t.Run("a retry whose event cannot be read", func(t *testing.T) {
			defer func() { def.New, p.Retry = fits, nil }()
			p.Retry = &RetryPolicy{Max: 3, Min: time.Minute, MaxBackoff: time.Minute}
			id := uuid.New()
			evt := s.told(id, tin)
			s.ok(s.exhausted(ctx, "process:react", p, evt, errors.New("not yet"), 1))
			def.New = func() any { return &mumbledTold{} }
			pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Second))
			if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			check(t, id, "")
		})
	})
}

// strictCmd is a command whose decoder panics without an ID, as `{}` has none.
type strictCmd struct{ tinCmd }

func (c *strictCmd) UnmarshalJSON(raw []byte) error {
	if err := json.Unmarshal(raw, &c.tinCmd); err != nil {
		return err
	}
	if c.AggregateID == uuid.Nil {
		panic("a command without an ID")
	}
	return nil
}

// touchyError panics when it is asked what it is, and closedError also when it is asked what it holds or says.
type (
	touchyError struct{ error }
	closedError struct{ touchyError }
)

func (touchyError) Is(error) bool { panic("do not ask") }

func (closedError) As(any) bool { panic("do not ask") }

func (closedError) Unwrap() error { panic("do not look") }

func (closedError) Error() string { panic("do not read") }

// touchyTold is refused by its decoder with a closedError.
type touchyTold struct{ tinTold }

func (*touchyTold) UnmarshalJSON([]byte) error { return closedError{touchyError{errors.New("no")}} }

// TestHidingAFailureDecodesNothing: a stored command was decoded and has failed. To hide its values Loom needs its Go type, and asks no decoder of the
// service for it. For an event it does decode once more, since an upcast can have changed the values. If any code of the service
// panics there the text is withheld, and the failure is recorded. So it is if the service's error panics when it is asked what it is. If it panics
// already on its way up through Loom, the panic of the whole work is what is recorded.
func TestHidingAFailureDecodesNothing(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		const tin = "123-45-6789"
		s := replacedClient(t, store, 100)
		ctx := t.Context()
		s.ladder = []time.Duration{time.Hour} // which asks the error too
		def := s.reg.Aggregates[0].Commands[0]
		decodable := func() Command { return &strictCmd{} }
		def.New = decodable
		ran := 0
		var after func() // the handler
		refused := errors.New("not allowed for " + tin)
		cause := refused
		def.Handle = func(context.Context, AggregateState, Command) ([]any, error) {
			ran++
			after()
			return nil, cause
		}
		dismissed := func(t *testing.T, c *Client, want string) {
			t.Helper()
			letters, err := c.DeadLetters(ctx, 0)
			if err != nil || len(letters) != 1 {
				t.Fatalf("%+v, %v", letters, err)
			}
			out, err := c.DismissDeadLetter(operator(ctx, "ada"), letters[0].ID, "obsolete")
			if err != nil {
				t.Fatal(err)
			}
			for stage, text := range map[string]string{"the letter": letters[0].Error, "the dismissal": out.Error} {
				if !strings.Contains(text, want) || strings.Contains(text, tin) {
					t.Errorf("%s says %q, want %q", stage, text, want)
				}
			}
		}
		for name, is := range map[string]struct {
			after func()
			want  string
		}{
			"the type is known":  {func() {}, "not allowed for " + protectedValue},
			"New panics by then": {func() { def.New = func() Command { panic("no more commands") } }, withheldError},
			"its error panics":   {func() { cause = touchyError{refused} }, "not allowed for " + protectedValue},
			"it panics later":    {func() { cause = errors.Join(refused, &moodyError{panics: unguarded}) }, "panicked: a *loom.moodyError"}, // on its way up
		} {
			t.Run(name, func(t *testing.T) {
				defer func() { def.New, cause = decodable, refused }()
				cmd := &strictCmd{tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, tin, ""}}
				id, err := s.EnqueueBatch(ctx, "default", []Command{cmd})
				s.ok(err)
				ran, after = 0, is.after
				if n, err := s.batchStep(ctx); err != nil || n != 1 || ran != 1 {
					t.Fatalf("%d items, the handler ran %d times, %v", n, ran, err)
				}
				failed, err := s.BatchFailures(ctx, id)
				if err != nil || len(failed) != 1 || !strings.Contains(failed[0].Error, is.want) || strings.Contains(failed[0].Error, tin) {
					t.Errorf("the batch failed with %+v, %v, want %q", failed, err, is.want)
				}

				def.New = decodable
				s.ok(s.Schedule(ctx, At(cmd, nowUTC().Add(-time.Hour))))
				if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				dismissed(t, s.Client, is.want)
			})
		}

		t.Run("a classified failure that holds an error that panics", func(t *testing.T) {
			event := s.reg.Events[0]
			fields := event.PII
			defer func() { event.PII = fields }()
			event.PII = nil // so Loom looks through the whole error for one that hides something
			for _, panics := range []error{closedError{touchyError{errors.New("no")}}, &moodyError{panics: unguarded}} {
				evt := &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: 9, Type: "Told", SchemaVersion: 1, Data: &tinTold{}}
				s.ok(s.park(ctx, "process:react", evt, errors.Join(&EffectInDoubtError{}, panics)))
				letters, err := s.DeadLetters(ctx, 0)
				if err != nil || len(letters) != 1 || letters[0].Failure == nil || letters[0].Failure.Class != FailureDependency {
					t.Errorf("%T: %+v, %v", panics, letters, err)
				}
				dismissed(t, s.Client, "")
			}
		})

		t.Run("a projection whose fold's error panics", func(t *testing.T) {
			projection := s.reg.Projections[0]
			handle := def.Handle
			defer func() { projection.Fold, def.Handle, def.New = nil, handle, decodable }()
			def.New = func() Command { return &tinCmd{} }
			def.Handle = func(context.Context, AggregateState, Command) ([]any, error) { return []any{&tinTold{Tin: tin}}, nil }
			for _, refusal := range []error{touchyError{refused}, errors.Join(refused, &moodyError{panics: unguarded})} {
				projection.Fold = func(EntityState, *Event) error { return refusal }
				at := s.headOrZero(ctx)
				s.tell(uuid.New(), tin)
				events, err := s.readLog(ctx, s.db, at, 1)
				s.ok(err)
				s.fan.setHead(at)
				s.fan.ingest(events)
				s.ok(saveCheckpoint(ctx, s.db, "replaced", "projection:people", at))
				step := s.projectionStep(projection, &runnerPos{runner: "projection:people"})
				for i := 0; i < 4 && err == nil; i++ {
					_, err = step(ctx)
				}
				if stalled := (*stallError)(nil); !errors.As(err, &stalled) {
					t.Fatalf("the projection is not halted: %v", err)
				}
				var kept string
				s.ok(s.db.QueryRow(ctx, `SELECT last_error FROM loom_checkpoints WHERE runner='projection:people'`).Scan(&kept))
				if !strings.Contains(kept, "not allowed for "+protectedValue) {
					t.Errorf("the checkpoint keeps %q", kept)
				}
			}
		})

		t.Run("a timer that cannot be read", func(t *testing.T) {
			cfg := closeConfig(store)
			cfg.Registry.Aggregates[0].Commands = append(cfg.Registry.Aggregates[0].Commands, &CommandDef{Name: "Unreadable", New: func() Command { return &unreadable{} }})
			c := openCloseTest(t, cfg)
			if err := c.Schedule(ctx, At(&unreadable{CommandBase{Namespace: "ns", AggregateID: uuid.New()}}, nowUTC().Add(-time.Hour))); err != nil {
				t.Fatal(err)
			}
			if n, err := (&replayRun{c: c}).fireTimer(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			dismissed(t, c, "no way to read it")
		})

		t.Run("an event", func(t *testing.T) {
			def := s.reg.Events[0]
			fits := def.New
			defer func() { def.New = fits }()
			for name, is := range map[string]struct {
				broken func() any
				want   string
			}{
				"its decoder":              {func() any { return &mumbledTold{} }, withheldError},
				"its encoder":              {func() any { return &loudTold{} }, withheldError},
				"New":                      {func() any { panic("no more events") }, withheldError},
				"the error of its decoder": {func() any { return &touchyTold{} }, "not allowed for " + protectedValue},
			} {
				def.New = fits
				s.reg.Aggregates[0].Commands[0].New = func() Command { return &tinCmd{} }
				s.reg.Aggregates[0].Commands[0].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
					return []any{&tinTold{Tin: cmd.(*tinCmd).Tin}}, nil
				}
				evt := s.told(uuid.New(), tin)
				def.New = is.broken
				s.ok(s.park(ctx, "process:react", evt, errors.New("not allowed for "+tin)))
				t.Log(name)
				dismissed(t, s.Client, is.want)
			}
		})
	})
}
