package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// panickingBlocks is an archive that panics at one of its calls.
type panickingBlocks struct {
	ArchiveStore
	in   string
	with any
}

func (a panickingBlocks) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if a.in == "Open" {
		panic(a.with)
	}
	block, err := a.ArchiveStore.Open(ctx, key)
	return panickingBlock{block, a}, err
}

type panickingBlock struct {
	io.ReadCloser
	a panickingBlocks
}

func (b panickingBlock) Read(p []byte) (int, error) {
	if b.a.in == "Read" {
		panic(b.a.with)
	}
	return b.ReadCloser.Read(p)
}

func (b panickingBlock) Close() error {
	if b.a.in == "Close" {
		panic(b.a.with)
	}
	return b.ReadCloser.Close()
}

// trap has one kind of the service's code panic while it is armed.
type trap struct {
	kind   string
	armed  bool
	sprung int
}

const trapped = "123-45-6789" // the @pii value

func (tr *trap) at(kind string) {
	if tr.armed && tr.kind == kind {
		tr.sprung++
		panic(kind + " panics for " + trapped)
	}
}

// The code of the service, each kind with the trap.
type (
	trapCmd struct {
		tinCmd
		tr *trap
	}
	trapTold struct {
		tinTold
		tr *trap
	}
	trapKeys struct {
		KeyWrapper
		tr *trap
	}
)

func (c *trapCmd) UnmarshalJSON(raw []byte) error {
	c.tr.at("a decoder")
	return json.Unmarshal(raw, &c.tinCmd)
}

func (c *trapCmd) MarshalJSON() ([]byte, error) {
	c.tr.at("an encoder")
	return json.Marshal(c.tinCmd)
}

func (e *trapTold) UnmarshalJSON(raw []byte) error {
	e.tr.at("a decoder")
	return json.Unmarshal(raw, &e.tinTold)
}

func (e *trapTold) MarshalJSON() ([]byte, error) {
	e.tr.at("an encoder")
	return json.Marshal(e.tinTold)
}

func (k trapKeys) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	k.tr.at("KeyWrapper.Wrap")
	return k.KeyWrapper.Wrap(ctx, dek)
}

func (k trapKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	k.tr.at("KeyWrapper.Unwrap")
	return k.KeyWrapper.Unwrap(ctx, wrapped)
}

// TestWhateverPanicsAFailureIsRecorded is every kind of the service's code that Loom calls while it records a failure or a dismissal, against
// each way in. The work fails first, and from then on that code panics. The failure is recorded and the letter dismissed all the same, and no
// text has the value. calls says which ways come to the kind: the others record without it.
func TestWhateverPanicsAFailureIsRecorded(t *testing.T) {
	every := []string{"batch", "timer", "retry", "letter", "dismissal"}
	calls := map[string][]string{
		"a decoder":         {"batch", "timer", "retry", "letter"}, // a dismissal decodes nothing
		"an encoder":        {"retry", "letter"},                   // a command and a dismissed letter are stored as they were
		"a constructor":     every,
		"Error":             every,
		"Is":                every,
		"As":                every,
		"Unwrap":            every,
		"KeyWrapper.Wrap":   {"retry", "letter"}, // only an event from the bus can have a stream without a key
		"KeyWrapper.Unwrap": every,
	}
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for kind, want := range calls {
			t.Run(kind, func(t *testing.T) {
				t.Parallel()
				s := replacedClient(t, store.Own(t), 100)
				ctx := operator(t.Context(), "ada")
				s.ladder = []time.Duration{time.Hour} // which asks the error too
				tr := &trap{kind: kind}
				s.keys.KeyWrapper = trapKeys{s.keys.KeyWrapper, tr}
				var refusal error = errors.New("refused for " + trapped)
				moody := &moodyError{panics: kind}
				method := slices.Contains([]string{"Error", "Is", "As", "Unwrap"}, kind)
				if method {
					refusal = moody
				}
				arm := func() { tr.armed = true; s.fresh() }
				person, react := s.reg.Aggregates[0], s.reg.Processes[0]
				person.NewState = func() AggregateState { return &unfoldedState{} } // which folds any event
				person.Commands[0].New = func() Command { tr.at("a constructor"); return &trapCmd{tr: tr} }
				keyWrapper := strings.HasPrefix(kind, "KeyWrapper")
				if keyWrapper { // a letter needs a key for a command with an encoder of its own (TestWhatAnEncoderWritesIsSealed)
					person.Commands[0].New = func() Command { return new(tinCmd) }
				}
				s.reg.Events[0].New = func() any { tr.at("a constructor"); return &trapTold{tr: tr} }
				fails := func(context.Context, AggregateState, Command) ([]any, error) { arm(); return nil, refusal }
				works := func(context.Context, AggregateState, Command) ([]any, error) {
					return []any{&tinTold{Tin: trapped}}, nil
				}
				person.Commands[0].Handle = works
				react.Retry = &RetryPolicy{Min: time.Hour, MaxBackoff: time.Hour, Max: 2}
				react.React = func(context.Context, *Event) ([]Command, error) { arm(); return nil, refusal }

				var called []string
				// way ends one: the trap was sprung in it, or not.
				way := func(name string) {
					if tr.sprung+moody.calls > 0 {
						called = append(called, name)
					}
					tr.armed, tr.sprung, moody.calls = false, 0, 0
				}
				recorded := func(what, text string) {
					t.Helper()
					if text == "" || strings.Contains(text, trapped) ||
						kind != "Error" && !strings.Contains(text, "refused") && !strings.Contains(text, "panicked") && text != withheldError &&
							!(kind == "an encoder" && strings.Contains(text, "could not hold its data")) {
						t.Errorf("%s says %q", what, text)
					}
				}
				letters := func(n int) []DeadLetter {
					t.Helper()
					all, err := s.DeadLetters(ctx, 0)
					if err != nil || len(all) != n {
						t.Fatalf("%d letters, want %d: %+v, %v", len(all), n, all, err)
					}
					return all
				}
				// told is an event from the bus, which has no key. Its stream has one, but if that is to be made.
				told := func(seq int64) *Event {
					id := uuid.New()
					if kind != "KeyWrapper.Wrap" {
						s.tell(id, "past")
					}
					return &Event{Service: "other", Namespace: "default", AggregateID: id, GlobalSeq: seq, At: nowUTC(), Type: "Told", SchemaVersion: 1,
						Data: &trapTold{tinTold{Tin: trapped, Name: "Ada"}, tr}}
				}
				// records is work that seals an event without a key. As long as the KeyWrapper panics it writes nothing, rather than a value that nothing seals.
				records := func(work func() error) {
					t.Helper()
					if keyWrapper {
						before := s.everything()
						if err := work(); err == nil || !strings.Contains(err.Error(), "the KeyWrapper panicked") || s.everything() != before {
							t.Errorf("without a key: %v, and the store has %s", err, s.everything())
						}
						tr.armed = false
					}
					s.ok(work())
				}
				fires := func() {
					t.Helper()
					pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Hour))
					if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
						t.Fatal(n, err)
					}
				}

				cmd := &tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, trapped, "Ada"}
				person.Commands[0].Handle = fails
				// A key that cannot be opened is what the work fails with itself.
				for _, early := range []bool{false, true} {
					id, err := s.EnqueueBatch(ctx, "default", []Command{cmd})
					s.ok(err)
					if early {
						arm()
					}
					if n, err := s.batchStep(ctx); err != nil || n != 1 {
						t.Fatal(n, err)
					}
					failed, err := s.BatchFailures(ctx, id)
					if err != nil || len(failed) != 1 {
						t.Fatalf("%+v, %v", failed, err)
					}
					recorded("the batch", failed[0].Error)
					tr.armed = false
				}
				way("batch")

				for i, early := range []bool{false, true} {
					s.ok(s.Schedule(ctx, At(cmd, nowUTC().Add(-time.Hour))))
					if early {
						arm()
					}
					fires()
					recorded("the letter of the timer", letters(i + 1)[i].Error)
					tr.armed = false
				}
				way("timer")
				person.Commands[0].Handle = works

				evt, p := told(9), s.process("react")
				attempts, cause := s.reactWithRetry(ctx, p, evt, 1)
				records(func() error { return s.exhausted(ctx, "process:react", p, evt, cause, attempts) })
				for _, what := range []string{"the retry", "the retry after it"} {
					if s.count(`SELECT count(*) FROM loom_timers`) == 0 && kind == "an encoder" {
						break // the retry could not hold the event, so nothing runs it again
					}
					var raw []byte
					var rec retryRecord
					s.ok(s.db.QueryRow(ctx, `SELECT command FROM loom_timers`).Scan(&raw))
					s.ok(json.Unmarshal(raw, &rec))
					recorded(what, rec.LastError)
					tr.armed = false
					fires()
				}
				recorded("the letter of the retry", letters(3)[2].Error)
				way("retry")

				for i, evt := range []*Event{told(10), s.told(uuid.New(), trapped)} { // from the bus, and from the log
					arm()
					if work := func() error { return s.park(ctx, "process:react", evt, refusal) }; evt.key == nil {
						records(work)
					} else {
						s.ok(work())
					}
					recorded("the letter", letters(4 + i)[3+i].Error)
					tr.armed = false
				}
				way("letter")

				// Two that were parked without a panic, and whose texts can be looked through.
				cause = errors.New("refused for " + trapped)
				s.ok(s.park(ctx, "process:react", told(11), cause))
				s.ok(s.park(ctx, "process:react", s.told(uuid.New(), trapped), cause))
				for _, letter := range letters(7) {
					arm()
					if method { // the KMS answers an error, which refuses the dismissal
						before := s.everything()
						s.keys.down = moody
						if _, err := s.DismissDeadLetter(ctx, letter.ID, "x"); err == nil || !strings.Contains(err.Error(), "unwrap data key") || s.everything() != before {
							t.Errorf("letter %d was dismissed without the KMS: %v", letter.ID, err)
						}
						s.keys.down = nil
					}
					sprung := tr.sprung
					out, err := s.DismissDeadLetter(ctx, letter.ID, "x")
					if err != nil {
						t.Errorf("letter %d is not dismissed: %v", letter.ID, err)
						continue
					}
					recorded("the dismissal", out.Error)
					if tr.sprung > sprung && out.Error != withheldError || strings.Contains(string(out.Envelope), trapped) {
						t.Errorf("the dismissal has %q, %s", out.Error, out.Envelope)
					}
				}
				letters(0)
				way("dismissal")
				if !slices.Equal(called, want) {
					t.Errorf("called while it recorded: %q, want %q", called, want)
				}
			})
		}
	})
}

// TestADismissalGoesOnWhateverPanics has something panic while the letter is read that no guard of its own catches.
func TestADismissalGoesOnWhateverPanics(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		whole := s.db
		// In the log there can be more sealed fields than this build declares: until they are known, nothing that is unsealed is kept.
		for service, table := range map[string]string{"replaced": "loom_events", "other": "loom_keys"} {
			t.Run(table, func(t *testing.T) {
				evt := s.told(uuid.New(), trapped)
				s.ok(s.park(ctx, "process:react", evt, &WorkflowFailure{Class: FailureWork, Code: "refused", Remedy: "look at " + trapped}))
				pagingExec(t, whole, `UPDATE loom_dead_letters SET error=$1, envelope=$2`, "refused for "+trapped, fmt.Sprintf(
					`{"service":%q,"namespace":"default","aggregate_id":%q,"global_seq":%d,"type":"Told","schema_version":1,"data":{"tin":%q,"name":"Ada"}}`,
					service, evt.AggregateID, evt.GlobalSeq, trapped))
				s.fresh()
				s.db = &beforeSQL{Storage: whole, run: func() { panic("no way to read " + trapped) },
					match: func(sql string) bool { return strings.Contains(sql, "FROM "+table) }}
				defer func() { s.db = whole }()
				out, err := s.DismissDeadLetter(ctx, openLetters(t, s.Client)[0], "x")
				if err != nil || out.Error != withheldError || out.Failure == nil || out.Failure.Class != FailureWork || out.Failure.Code != withheldError ||
					out.Failure.Remedy != withheldError || strings.Contains(string(out.Envelope), trapped) {
					t.Fatalf("%+v, %v", out, err)
				}
				if strings.Contains(string(out.Envelope), "Ada") != (service == "other") {
					t.Errorf("the envelope is %s", out.Envelope)
				}
				openLetters(t, s.Client)
			})
		}
	})
}

// TestADismissalGoesOnWithoutAnArchive: to dismiss the letter of an event Loom reads the event in the log, whose block can be in the ArchiveStore. It is read
// in a goroutine of its own, so what panics there would end the process whoever recovers.
func TestADismissalGoesOnWithoutAnArchive(t *testing.T) {
	withs := map[string]any{"a text": "no block for " + trapped, "an error that panics too": &moodyError{panics: "Error", itself: true}}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		person := s.reg.Aggregates[0]
		person.ArchiveDays = 1
		for name, with := range withs {
			for _, in := range []string{"Open", "Read", "Close"} {
				t.Run(in+"/"+name, func(t *testing.T) {
					blocks := new(testBlocks)
					s.archiveStore, s.archiveOffload = blocks, true
					event := s.told(uuid.New(), trapped)
					s.ok(s.park(ctx, "process:react", event, errors.New("bad "+trapped)))
					// It rests unsealed, and an older build declared one more field: only the log could tell.
					pagingExec(t, s.db, `UPDATE loom_dead_letters SET envelope=$1`, fmt.Sprintf(
						`{"service":"replaced","namespace":"default","aggregate_id":%q,"global_seq":%d,"type":"Told","schema_version":1,"data":{"tin":%q,"was_pii":%[3]q}}`,
						event.AggregateID, event.GlobalSeq, trapped))
					pagingExec(t, s.db, `UPDATE loom_events SET at=$1 WHERE global_seq=$2`, nowUTC().Add(-48*time.Hour), event.GlobalSeq)
					if n, err := s.ArchiveEvents(ctx, "Person"); err != nil || n != 1 || len(blocks.objects) != 1 {
						t.Fatalf("archived %d in %d blocks: %v", n, len(blocks.objects), err)
					}
					s.ClearArchiveCache()
					s.archiveStore = panickingBlocks{blocks, in, with}
					if _, err := s.readBlock(ctx, sha256.Sum256(nil)); in == "Open" && (err == nil || !strings.Contains(err.Error(), fmt.Sprintf("panicked: a %T", with))) {
						t.Errorf("read: %v", err)
					}
					out, err := s.DismissDeadLetter(ctx, openLetters(t, s.Client)[0], "x")
					if err != nil || out.Error != withheldError || strings.Contains(string(out.Envelope), trapped) {
						t.Errorf("%+v, %v", out, err)
					}
				})
			}
		}
	})
}

// fickleTold has an encoder that says something else once, when it is asked for the at-th time.
type fickleTold struct {
	tinTold
	calls *int
	at    int
	once  func() ([]byte, error)
}

func (e *fickleTold) MarshalJSON() ([]byte, error) {
	if *e.calls++; *e.calls == e.at {
		return e.once()
	}
	return json.Marshal(e.tinTold)
}

// TestALetterHasNoValueThatNothingSealed: whatever the encoder of an event with @pii fields does when a letter or a retry is written, it is not asked again for a
// document that nothing seals. The record leaves the data out, says so, and holds nothing after a shred.
func TestALetterHasNoValueThatNothingSealed(t *testing.T) {
	answers := map[string]func() ([]byte, error){
		"panics":          func() ([]byte, error) { panic("not now") },
		"fails":           func() ([]byte, error) { return nil, errors.New("not now") },
		"says a text":     func() ([]byte, error) { return json.Marshal(trapped) },
		"says a list":     func() ([]byte, error) { return json.Marshal([]string{trapped}) },
		"says it all now": nil,
	}
	// JSON can have a field twice, and the last one counts. The ones before it are nobody's to read, and sealed they are not.
	twice := func() ([]byte, error) { return []byte(`{"tin":"` + trapped + `","tin":null,"name":"Ada"}`), nil }
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		for what, once := range answers {
			for _, from := range []string{"the log", "the bus"} {
				t.Run(what+"/"+from, func(t *testing.T) {
					evt := s.told(uuid.New(), trapped)
					if from == "the bus" {
						evt.Service, evt.key, evt.raw = "other", nil, nil
					}
					event := func(at int) *Event {
						evt, calls := *evt, 0
						evt.Data = &fickleTold{tinTold{Tin: trapped, Name: "Ada"}, &calls, at, once}
						if once == nil {
							evt.Data = &tinTold{Tin: trapped, Name: "Ada"}
						}
						return &evt
					}
					check := func(record string, envelope []byte) {
						t.Helper()
						if strings.Contains(string(envelope), trapped) || strings.Contains(string(envelope), "unkept") != (once != nil) || strings.Contains(string(envelope), "Ada") != (once == nil) {
							t.Errorf("%s holds %s", record, envelope)
						}
					}
					s.ok(s.park(ctx, "process:react", event(1), Persistent(errors.New("refused"))))
					letters, err := s.DeadLetters(ctx, 0)
					if err != nil || len(letters) != 1 {
						t.Fatal(letters, err)
					}
					check("the letter", letters[0].Envelope)
					if err := s.RedriveDeadLetter(ctx, letters[0].ID); (err != nil) != (once != nil) || err != nil && !strings.Contains(err.Error(), "could not hold its data") {
						t.Errorf("redriven: %v", err)
					}
					if once != nil {
						out, err := s.DismissDeadLetter(ctx, letters[0].ID, "x")
						s.ok(err)
						check("the dismissal", out.Envelope)
					}

					p := *s.process("react")
					p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
					// The first time it is asked which values to hide in the text of the error.
					s.ok(s.exhausted(ctx, "process:react", &p, event(2), errors.New("refused"), 3))
					var raw []byte
					var rec retryRecord
					s.ok(s.db.QueryRow(ctx, `SELECT command FROM loom_timers`).Scan(&raw))
					s.ok(json.Unmarshal(raw, &rec))
					check("the retry", rec.Event)
					pagingExec(t, s.db, `DELETE FROM loom_timers`)
				})
			}
		}
		for _, down := range []error{nil, errors.New("the KMS is down")} {
			for _, from := range []string{"the log", "the bus"} {
				evt, calls := *s.told(uuid.New(), trapped), 0
				if from == "the bus" {
					evt.Service, evt.key, evt.raw = "other", nil, nil
				}
				evt.Data = &fickleTold{tinTold{Name: "Ada"}, &calls, 1, twice}
				s.keys.down = down
				s.fresh()
				err := s.park(ctx, "process:react", &evt, errors.New("refused"))
				s.keys.down = nil
				if down != nil && evt.key == nil { // what an encoder of the service writes is sealed as a whole, or not stored
					if !errors.Is(err, down) || s.envelopes() != "" {
						t.Errorf("without the KMS: %v, and the letter is %s", err, s.envelopes())
					}
					continue
				}
				s.ok(err)
				text := s.envelopes()
				opened, err := s.openEnvelope(ctx, s.db, []byte(text), envelopeSealed([]byte(text), sealedWhen{}))
				if err != nil || strings.Contains(text, trapped) || opened.Data.(*tinTold).Name != "Ada" || opened.Data.(*tinTold).Tin != "" {
					t.Errorf("a field that is there twice, from %s, %v: %s, %v", from, down, text, err)
				}
				pagingExec(t, s.db, `DELETE FROM loom_dead_letters`)
			}
		}
		// Nor does the envelope of a timer have it, also not under the seal: what is there is as the command was stored.
		stored := &twiceTell{tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, trapped, "Ada"}}
		s.reg.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, errors.New("refused") }
		s.ok(s.Schedule(ctx, At(stored, nowUTC().Add(-time.Hour))))
		if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		var letter struct{ Command json.RawMessage }
		s.ok(json.Unmarshal([]byte(s.envelopes()), &letter))
		command, whole, err := s.openWhole(ctx, s.db, "default", stored.AggregateID, letter.Command, sealedWhen{at: nowUTC()})
		if text := s.envelopes() + string(command); err != nil || !whole || strings.Contains(text, trapped) || !strings.Contains(string(command), "Ada") {
			t.Errorf("the letter of a timer: %s, %v", text, err)
		}
	})
}

// TestAValueThatLooksSealedIsSealed: a value of the service can begin as a sealed one does, and Loom seals it all the same, wherever it rests.
func TestAValueThatLooksSealedIsSealed(t *testing.T) {
	const tin = piiPrefix + trapped
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 1)
		ctx, id, fits := operator(t.Context(), "ada"), uuid.New(), s.reg.Events[0].New
		s.tell(id, tin)
		s.card(id, tin)
		s.project(0)
		s.fresh().loads("default", id, tin, 1)
		s.view(id, tin, 1)
		logged := s.told(uuid.New(), tin)
		refuses := func(refusal error) {
			s.reg.Aggregates[0].Commands[0].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
				*s.seen = cmd.(*tinCmd).Tin
				return nil, refusal
			}
		}
		refuses(errors.New("refused"))
		cmd := &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, "Ada"}
		_, err := s.EnqueueBatch(ctx, "default", []Command{cmd})
		s.ok(err)
		s.ok(s.Schedule(ctx, At(cmd, nowUTC().Add(-time.Hour))))
		if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
			t.Fatal(n, err)
		}
		bus := *logged
		bus.Service, bus.key, bus.raw, bus.GlobalSeq = "other", nil, nil, 9
		s.ok(s.park(ctx, "process:react", logged, errors.New("refused")))
		s.ok(s.park(ctx, "process:react", &bus, errors.New("refused")))
		env := &Envelope{Service: "other", Type: "Told", Namespace: "default", AggregateID: uuid.NewString(), GlobalSeq: 10, SchemaVersion: 1, Data: json.RawMessage(`{"tin":"` + tin + `"}`)}
		s.ok(s.parkUndecoded(ctx, "process:react", env, errors.New("refused"), 0)) // which no decoder has read
		events, err := s.readLog(ctx, s.db, 0, 1)
		s.ok(err)
		s.reg.Events[0].New = func() any { return &unreadTold{err: errors.New("refused")} }
		s.ok(s.park(ctx, "process:react", &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: 11, Type: "Told", SchemaVersion: 1,
			Data: json.RawMessage(events[0].raw)}, errors.New("refused"))) // as SkipStalled parks an undecodable one
		s.reg.Events[0].New = fits
		p := *s.process("react")
		p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
		s.ok(s.exhausted(ctx, "process:react", &p, logged, errors.New("refused"), 3))

		for _, at := range []string{"data FROM loom_events", "state FROM loom_snapshots", "data FROM loom_entities", "data FROM loom_records",
			"envelope FROM loom_dead_letters", "command FROM loom_timers", "command FROM loom_batch_items"} {
			rows, err := s.db.Query(ctx, "SELECT "+at)
			s.ok(err)
			all, err := collectRows(rows, func(r ScanRow) (raw []byte, err error) { return raw, r.Scan(&raw) })
			s.ok(err)
			if text := string(bytes.Join(all, nil)); strings.Contains(text, trapped) || !strings.Contains(text, piiPrefix) {
				t.Errorf("%s: %s", at, text)
			}
		}
		refuses(nil)
		letters := openLetters(t, s.Client)
		if len(letters) != 5 {
			t.Fatal(letters)
		}
		for _, letter := range letters {
			*s.seen = ""
			if err := s.fresh().RedriveDeadLetter(ctx, letter); err != nil || !strings.HasSuffix(*s.seen, tin) {
				t.Errorf("letter %d: %v, the service has seen %q", letter, err, *s.seen)
			}
		}
	})
}

// twiceTell has an encoder that writes its field twice.
type twiceTell struct{ tinCmd }

func (c *twiceTell) MarshalJSON() ([]byte, error) {
	return fmt.Appendf(nil, `{"aggregate_id":%q,"namespace":"default","tin":%q,"tin":null,"name":"Ada"}`, c.AggregateID, c.Tin), nil
}

// envelopes are those of the dead letters, as they rest.
func (s replacedStore) envelopes() string {
	s.t.Helper()
	rows, err := s.db.Query(s.t.Context(), `SELECT envelope FROM loom_dead_letters`)
	s.ok(err)
	all, err := collectRows(rows, func(r ScanRow) (raw []byte, err error) { return raw, r.Scan(&raw) })
	s.ok(err)
	return string(bytes.Join(all, nil))
}

// A type can have an encoder that writes the @pii value under other names, also those of other fields, and a decoder that reads that.
type (
	elseTold struct{ tinTold }
	elseCmd  struct{ tinCmd }
)

func (e *elseTold) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"TIN": e.Tin, "name": e.Name + " " + e.Tin})
}

func (e *elseTold) UnmarshalJSON(raw []byte) error {
	var doc map[string]string
	err := json.Unmarshal(raw, &doc)
	e.Tin, e.Name = doc["TIN"], strings.TrimSuffix(doc["name"], " "+doc["TIN"])
	return err
}

func (c *elseCmd) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]any{"aggregate_id": c.AggregateID, "namespace": c.Namespace, "tin": c.Tin, "name": c.Name + " " + c.Tin})
}

// TestWhatAnEncoderWritesIsSealed: in a dead letter or a retry nothing that an encoder of the service has written can be read, under whatever name. The
// letter can be redriven all the same, and after a shred it keeps nothing.
func TestWhatAnEncoderWritesIsSealed(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		person, react := s.reg.Aggregates[0], s.reg.Processes[0]
		person.Commands[0].New = func() Command { return new(elseCmd) }
		person.NewState = func() AggregateState { return &unfoldedState{} }
		var refusal error
		person.Commands[0].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
			*s.seen = cmd.(*elseCmd).Tin + ", " + cmd.(*elseCmd).Name
			return []any{&elseTold{tinTold{Name: "told"}}}, refusal
		}
		s.reg.Events[0].New = func() any { return new(elseTold) }
		react.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
		react.React = func(_ context.Context, e *Event) ([]Command, error) {
			*s.seen = e.Data.(*elseTold).Tin + ", " + e.Data.(*elseTold).Name
			return nil, refusal
		}
		fires := func() (int, error) {
			pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Hour))
			return (&replayRun{c: s.Client}).fireTimer(ctx)
		}
		// letter is the only one. Its texts have no value either.
		letter := func() int64 {
			t.Helper()
			all, err := s.DeadLetters(ctx, 0)
			if err != nil || len(all) != 1 {
				t.Fatalf("%+v, %v", all, err)
			}
			if text := string(all[0].Envelope); strings.Contains(text, trapped) || strings.Contains(text, "Ada") || !strings.Contains(text, piiPrefix) || strings.Contains(all[0].Error, trapped) {
				t.Errorf("the letter has %q, %s", all[0].Error, text)
			}
			return all[0].ID
		}
		seq := int64(8)
		told := func(id uuid.UUID) *Event {
			seq++
			return &Event{Service: "other", Namespace: "default", AggregateID: id, GlobalSeq: seq, At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: &elseTold{tinTold{trapped, "Ada"}}}
		}
		ways := map[string]func(id uuid.UUID){
			"a timer": func(id uuid.UUID) {
				s.ok(s.Schedule(ctx, After(&elseCmd{tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, trapped, "Ada"}}, time.Hour)))
				if n, err := fires(); err != nil || n != 1 {
					t.Fatal(n, err)
				}
			},
			"a retry": func(id uuid.UUID) {
				evt := told(id)
				s.ok(s.exhausted(ctx, "process:react", react, evt, refusal, 3))
				var raw []byte
				s.ok(s.db.QueryRow(ctx, `SELECT command FROM loom_timers`).Scan(&raw))
				if text := string(raw); strings.Contains(text, trapped) || strings.Contains(text, "Ada") || !strings.Contains(text, piiPrefix) {
					t.Errorf("the retry has %s", text)
				}
				if n, err := fires(); err != nil || n != 1 {
					t.Fatal(n, err)
				}
			},
		}
		for _, from := range []string{"the log", "the bus", "the log, not decoded"} {
			ways[from] = func(id uuid.UUID) {
				evt := told(id)
				if from != "the bus" {
					evt.Service, evt.key = s.reg.Service, s.keyOf(id)
				}
				if from == "the log, not decoded" {
					raw, err := json.Marshal(evt.Data)
					s.ok(err)
					evt.raw, evt.Data = raw, json.RawMessage(raw)
				}
				s.ok(s.park(ctx, "process:react", evt, refusal))
			}
		}
		for way, parks := range ways {
			t.Run(way, func(t *testing.T) {
				defer func(was *testing.T) { s.t = was }(s.t)
				s.t = t
				refusal = Persistent(errors.New("refused for " + trapped))
				if way == "a retry" {
					refusal = errors.New("refused for " + trapped)
				}
				parks(uuid.New())
				id := letter()
				if err := s.fresh().RedriveDeadLetter(ctx, id); err == nil || !strings.Contains(err.Error(), "refused for") {
					t.Errorf("redriven, it failed with %v", err)
				}
				letter()
				refusal, *s.seen = nil, ""
				if err := s.fresh().RedriveDeadLetter(ctx, id); err != nil || !strings.HasPrefix(*s.seen, trapped+", Ada") {
					t.Errorf("redriven: %v, and the service has seen %q", err, *s.seen)
				}

				refusal = errors.New("refused for " + trapped)
				for _, shred := range []bool{false, true} {
					stream := uuid.New()
					parks(stream)
					id := letter()
					if shred {
						s.ok(s.Shred(ctx, "default", stream))
						*s.seen = ""
						if err := s.RedriveDeadLetter(ctx, id); !errors.Is(err, errWholeErased) || *s.seen != "" {
							t.Errorf("redriven after a shred: %v, and the service has seen %q", err, *s.seen)
						}
					} else {
						s.keys.down = errors.New("the KMS is down")
						if _, err := s.fresh().DismissDeadLetter(ctx, id, "x"); err == nil || !strings.Contains(err.Error(), "the KMS is down") {
							t.Errorf("dismissed without the KMS: %v", err)
						}
						s.keys.down = nil
					}
					out, err := s.DismissDeadLetter(ctx, id, "x")
					s.ok(err)
					if text := string(out.Envelope); strings.Contains(text+out.Error, trapped) || strings.Contains(text, "Ada") || shred != (out.Error == withheldError) {
						t.Errorf("dismissed (shredded %t), it has %q, %s", shred, out.Error, text)
					}
				}
			})
		}

		t.Run("a fixture has the letter of its stream", func(t *testing.T) {
			id := uuid.New()
			refusal = nil
			s.ok(s.Dispatch(ctx, &elseCmd{tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, trapped, "Ada"}}))
			refusal = errors.New("refused")
			ways["a timer"](id)
			refusal = nil
			other := uuid.New()
			s.ok(s.Dispatch(ctx, &elseCmd{tinCmd{CommandBase{AggregateID: other, Namespace: "default"}, trapped, "Ada"}}))
			for of, want := range map[uuid.UUID]int{id: 1, other: 0} {
				f, err := s.CaptureFixture(ctx, CaptureOptions{Aggregate: "Person", Namespace: "default", ID: of, At: nowUTC()})
				s.ok(err)
				if n := len(f.Tables["loom_dead_letters"]); n != want {
					t.Errorf("it has %d letters, want %d", n, want)
				}
			}
		})
	})
}

// TestATimerKnowsWhoWroteItsCommand: the command that a service arms a timer with can be of another type than the one that the registry makes, and only
// that type has an encoder of its own. Its letter is sealed as a whole all the same. The next command under that key is taken for what it is.
func TestATimerKnowsWhoWroteItsCommand(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		tell := s.reg.Aggregates[0].Commands[0] // whose New makes a tinCmd
		handle := tell.Handle
		plain := func(id uuid.UUID) *tinCmd {
			return &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, trapped, "Ada"}
		}
		later := func(cmd Command) Command { return WithKey(After(cmd, time.Hour), "k") }
		parks := func() (id int64, text string) {
			t.Helper()
			tell.Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, errors.New("refused") }
			pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Hour))
			if n, err := (&replayRun{c: s.Client}).fireTimer(ctx); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			tell.Handle = handle
			return openLetters(t, s.Client)[0], s.envelopes()
		}
		for way, arms := range map[string]func(id uuid.UUID){
			"Schedule": func(id uuid.UUID) { s.ok(s.Schedule(ctx, later(&elseCmd{*plain(id)}))) },
			"a policy": func(id uuid.UUID) {
				s.reg.Policies = []*ReactorDef{{Name: "later", Events: []string{"Told"}, React: func(context.Context, *Event) ([]Command, error) {
					return []Command{later(&elseCmd{*plain(id)})}, nil
				}}}
				s.tell(id, "z")
				s.reg.Policies = nil
			},
		} {
			id := uuid.New()
			arms(id)
			letter, text := parks()
			if strings.Contains(text, trapped) || strings.Contains(text, "Ada") || !strings.Contains(text, piiPrefix) {
				t.Errorf("%s: the letter has %s", way, text)
			}
			s.ok(s.fresh().RedriveDeadLetter(ctx, letter))
			if state, _, err := s.Load(ctx, "Person", "default", id); err != nil || !strings.HasSuffix(state.(*tinState).Tins, trapped) {
				t.Errorf("%s: redriven, the stream has %+v, %v", way, state, err)
			}

			arms(id)
			s.ok(s.Schedule(ctx, later(plain(id))))
			letter, text = parks()
			if strings.Contains(text, trapped) || !strings.Contains(text, "Ada") || !strings.Contains(text, piiPrefix) {
				t.Errorf("%s, and then a command without an encoder: the letter has %s", way, text)
			}
			s.ok(s.RedriveDeadLetter(ctx, letter))
		}
	})
}

// TestAHeldRetryIsSealed: v0.223.0 can have stored a retry with its values unsealed. If its process no longer takes the event, it becomes a letter as it is,
// and that has them sealed. Without the KMS the retry stays.
func TestAHeldRetryIsSealed(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		react, told := s.reg.Processes[0], s.reg.Events[0]
		react.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
		s.reg.Events = append(s.reg.Events, &EventDef{Name: "Else", SchemaVersion: 1, New: func() any { return new(struct{}) }})
		fires := func() error {
			pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Hour))
			_, err := (&replayRun{c: s.Client}).fireTimer(ctx)
			return err
		}
		for i, data := range []any{&tinTold{trapped, "Ada"}, &elseTold{tinTold{trapped, "Ada"}}} {
			own := i == 1 // it has an encoder of its own
			if own {
				told.New = func() any { return new(elseTold) }
				react.React = func(_ context.Context, e *Event) ([]Command, error) {
					*s.seen = "reacted to " + e.Data.(*elseTold).Tin
					return nil, nil
				}
			}
			evt := &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: int64(9 + i), At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: data}
			react.Events = []string{"Told"}
			s.ok(s.exhausted(ctx, "process:react", react, evt, errors.New("refused"), 3))
			var raw []byte
			s.ok(s.db.QueryRow(ctx, `SELECT command FROM loom_timers`).Scan(&raw))
			var rec map[string]json.RawMessage
			s.ok(json.Unmarshal(raw, &rec))
			var err error
			rec["event"], err = json.Marshal(evt) // as v0.223.0 does without the key
			s.ok(err)
			raw, err = json.Marshal(rec)
			s.ok(err)
			pagingExec(t, s.db, `UPDATE loom_timers SET command=$1`, raw)

			react.Events = []string{"Else"}
			s.keys.down = errors.New("the KMS is down")
			s.fresh()
			if err := fires(); !errors.Is(err, s.keys.down) || s.envelopes() != "" || s.count(`SELECT count(*) FROM loom_timers`) != 1 {
				t.Errorf("own encoder %t, without the KMS: %v, %s", own, err, s.envelopes())
			}
			s.keys.down = nil
			s.ok(fires())
			if text := s.envelopes(); strings.Contains(text, trapped) || !strings.Contains(text, piiPrefix) || own == strings.Contains(text, "Ada") || s.count(`SELECT count(*) FROM loom_timers`) != 0 {
				t.Errorf("own encoder %t: the letter has %s", own, text)
			}
			react.Events = []string{"Told"}
			s.ok(s.RedriveDeadLetter(ctx, openLetters(t, s.Client)[0]))
			if *s.seen != "reacted to "+trapped {
				t.Errorf("own encoder %t: redriven, the process has %q", own, *s.seen)
			}
		}
	})
}

// keyOf is the key of a stream, which is made if there is none.
func (s replacedStore) keyOf(id uuid.UUID) *dataKey {
	s.t.Helper()
	key, err := s.dek(s.t.Context(), s.db, "default", id, true)
	s.ok(err)
	return key
}

// TestNothingRestsUnsealedForWantOfAKey: an event can have a value that no key has opened. Without the KMS neither a letter nor a retry has it, and the event
// comes again. So does a timer whose command has to be sealed.
func TestNothingRestsUnsealedForWantOfAKey(t *testing.T) {
	kmsDown := errors.New("the KMS is down")
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		id := uuid.New()
		s.tell(id, "z") // so the stream has a key
		evt := &Event{Service: "other", Namespace: "default", AggregateID: id, GlobalSeq: 9, At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: &tinTold{trapped, "Ada"}}
		p := *s.process("react")
		p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
		refusal := errors.New("refused for " + trapped)
		person := s.reg.Aggregates[0]
		person.Commands[0].New = func() Command { return new(elseCmd) }
		person.Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) { return nil, refusal }
		s.ok(s.Schedule(ctx, At(&elseCmd{tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, trapped, "Ada"}}, nowUTC().Add(-time.Hour))))
		for name, work := range map[string]func() error{
			"a letter": func() error { return s.park(ctx, "process:react", evt, refusal) },
			"a retry":  func() error { return s.exhausted(ctx, "process:react", &p, evt, refusal, 3) },
			"a timer": func() error {
				pagingExec(t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Hour))
				_, err := (&replayRun{c: s.Client}).fireTimer(ctx)
				return err
			},
			"a retry of v0.223.0 that cannot run": func() error {
				raw, err := json.Marshal(evt)
				s.ok(err)
				return s.parkRetryRaw(ctx, dueTimer{key: "gone", storedAt: nowUTC()}, raw, "refused")
			},
			"a command from before its field was @pii": func() error {
				person := *person
				command := *person.Commands[0]
				command.New = func() Command { return new(tinCmd) }
				person.Commands = []*CommandDef{&command}
				defer func(was *AggregateDef) { s.reg.Aggregates[0] = was }(s.reg.Aggregates[0])
				s.reg.Aggregates[0] = &person
				return s.parkTimer(ctx, s.db, "k", "Tell", 1, fmt.Appendf(nil, `{"aggregate_id":%q,"namespace":"default","tin":%q,"name":"Ada"}`, id, trapped), nil, nowUTC(), errors.New("refused"))
			},
		} {
			timers := s.count(`SELECT count(*) FROM loom_timers`)
			for _, down := range []error{kmsDown, &moodyError{panics: "Error", itself: true}} {
				s.keys.down = down
				s.fresh()
				if err := work(); err == nil || down == kmsDown && !errors.Is(err, kmsDown) {
					t.Errorf("%s without the KMS: %v", name, err)
				}
			}
			s.keys.down = nil
			if n := s.count(`SELECT count(*) FROM loom_timers`); n != timers || s.envelopes() != "" {
				t.Errorf("%s without the KMS: %d timers of %d, and %s", name, n, timers, s.envelopes())
			}
			s.ok(work())
			switch text := s.envelopes(); {
			case name == "a retry":
				if n := s.count(`SELECT count(*) FROM loom_timers`); n != timers+1 {
					t.Errorf("%d timers after the retry, there were %d", n, timers)
				}
				pagingExec(t, s.db, `DELETE FROM loom_timers WHERE command_type=$1`, retryTimerType)
			case strings.Contains(text, trapped) || !strings.Contains(text, piiPrefix):
				t.Errorf("%s has %s", name, text)
			}
			pagingExec(t, s.db, `DELETE FROM loom_dead_letters`)
		}
	})
}
