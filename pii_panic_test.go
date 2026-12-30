package loom

import (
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
		"a decoder":         {"timer", "retry", "letter"}, // a dismissal decodes nothing, and a batch only before the work
		"an encoder":        {"retry", "letter"},          // a command and a dismissed letter are stored as they were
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
					if early && !strings.HasPrefix(kind, "KeyWrapper") {
						continue // a batch that cannot read its command ends the process, as in v0.223.0
					}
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
				s.ok(s.exhausted(ctx, "process:react", p, evt, cause, attempts))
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
					s.ok(s.park(ctx, "process:react", evt, refusal))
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
