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
	event, err := s.decodeEvent(events[0])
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
