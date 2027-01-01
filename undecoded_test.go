package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// checkedTold has a decoder of the service, which checks the event as a whole.
type checkedTold struct {
	tinTold
	check func(e tinTold) error
}

func (e *checkedTold) UnmarshalJSON(raw []byte) error {
	if err := json.Unmarshal(raw, &e.tinTold); err != nil {
		return err
	}
	return e.check(e.tinTold)
}

func checked(check func(e tinTold) error) func() any {
	return func() any { return &checkedTold{check: check} }
}

type refusedAs struct{ text string }

func (e *refusedAs) Error() string { return e.text }

// countedType is the type in a json.UnmarshalTypeError, which asks it for its name each time it is asked for its text.
type countedType struct {
	reflect.Type
	asked int
}

func (c *countedType) String() string { c.asked++; return c.Type.String() }

// tells stores an event of a stream, which can be given another decoder later.
func (s replacedStore) tells(id uuid.UUID, tin, name string) {
	s.t.Helper()
	s.ok(s.Dispatch(s.t.Context(), &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, name}))
}

// decodesWith has the client decode its events with another decoder.
func (s replacedStore) decodesWith(decoder func() any) {
	s.reg.Events[0].New = decoder
	s.reg.Aggregates[0].NewState = func() AggregateState { return &unfoldedState{} }
}

// fails loads a stream that does not decode.
func (s replacedStore) fails(ctx context.Context, id uuid.UUID) error {
	s.t.Helper()
	_, _, err := s.Load(ctx, "Person", "default", id)
	if err == nil {
		s.t.Error("the stream loads")
		return errors.New("the stream loads")
	}
	return err
}

func otherTold() *Event {
	return &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: 100, At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: &tinTold{}}
}

// effectOf has a reaction make an effect that fails as f does, and is what is recorded of it.
func (s replacedStore) effectOf(f func(ctx context.Context) error) (recorded string) {
	s.t.Helper()
	p := s.reg.Processes[0]
	p.Effects = []string{"save"}
	p.React = func(ctx context.Context, _ *Event) ([]Command, error) {
		if err := Do(ctx, "save", f); err == nil {
			s.t.Error("the effect did not fail")
		}
		return nil, nil
	}
	s.ok(s.react(s.t.Context(), p, otherTold()))
	s.ok(s.db.QueryRow(s.t.Context(), `SELECT error FROM loom_effects`).Scan(&recorded))
	pagingExec(s.t, s.db, `DELETE FROM loom_effects`)
	return recorded
}

// letterAndRetryOf are what a dead letter and a retry have of the error of a reaction.
func (s replacedStore) letterAndRetryOf(err error) (letter, retry string) {
	s.t.Helper()
	ctx := s.t.Context()
	p := s.reg.Processes[0]
	p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
	evt := otherTold()
	s.ok(s.park(ctx, "process:react", evt, err))
	s.ok(s.exhausted(ctx, "process:react", p, evt, err, 1))
	s.ok(s.db.QueryRow(ctx, `SELECT error FROM loom_dead_letters WHERE service=$1`, s.reg.Service).Scan(&letter))
	var raw []byte
	s.ok(s.db.QueryRow(ctx, `SELECT command FROM loom_timers WHERE service=$1`, s.reg.Service).Scan(&raw))
	var rec retryRecord
	s.ok(json.Unmarshal(raw, &rec))
	return letter, rec.LastError
}

// TestTwoStreamsThatFailAlike: a reaction can meet several events that do not decode, of several streams and clients, and their errors can say the same, or one
// what is a part of the other. A text does not tell which one it is of. So what is stored has nothing of what they say, and only what is true of all of
// them.
func TestTwoStreamsThatFailAlike(t *testing.T) {
	const parsed, plain = "decode Told: its data is refused (*time.ParseError)", "decode Told: its data is refused (*errors.errorString)"
	const uncertain = "its data is refused"
	says := func(text string) error { return errors.New(text) }
	saysAs := func(text string) error { return &refusedAs{text} }
	quoted := func(first, _ error) error { return fmt.Errorf("because %q", first.Error()) }
	inJSON := func(first, _ error) error {
		said, _ := json.Marshal(first.Error())
		return errors.New("because " + string(said))
	}
	inASCII := func(first, _ error) error { return fmt.Errorf("because %+q", first.Error()) }
	inPlainJSON := func(first, _ error) error {
		var said strings.Builder
		enc := json.NewEncoder(&said)
		enc.SetEscapeHTML(false)
		_ = enc.Encode(first.Error())
		return errors.New("because " + strings.TrimSpace(said.String()))
	}
	first := func(first, _ error) error { return first }
	second := func(_, second error) error { return second }
	joined := func(first, second error) error { return errors.Join(first, second) }
	apart := func(first, second error) error { return fmt.Errorf("first %w, then %w", first, second) }
	around := func(before, after string) func(first, _ error) error {
		return func(first, _ error) error { return fmt.Errorf("%s%w%s", before, first, after) }
	}
	parse := func(string) error { _, err := time.Parse(time.RFC3339, "123-45-6789"); return err }

	tests := map[string]struct {
		first, second     string // the texts of their errors
		makes, makesOther func(text string) error
		of                func(first, second error) error // the error of the effect
		want              string
	}{
		"the first of two":                      {"no tin", "no tin", says, says, first, plain},
		"the second of two":                     {"no tin", "no tin", says, says, second, plain},
		"both":                                  {"no tin", "no tin", says, says, joined, plain + "\n" + plain},
		"errors of the standard library":        {"", "", parse, parse, first, parsed},
		"two types of error, the first":         {"no tin", "no tin", says, saysAs, first, uncertain},
		"two types of error, the second":        {"no tin", "no tin", says, saysAs, second, uncertain},
		"apart":                                 {"no tin", "bad", says, saysAs, apart, "first " + uncertain + ", then " + uncertain},
		"apart, of one type":                    {"no tin", "bad", says, says, apart, "first " + plain + ", then " + plain},
		"only the first, which says another":    {"no tin", "bad", says, saysAs, first, uncertain},
		"as %+q writes it":                      {"nö\ttin", "bad", says, says, inASCII, `because "` + plain + `"`},
		"in JSON, with < as it is":              {"nö <tin>\x01", "bad", says, says, inPlainJSON, `because "` + plain + `"`},
		"quoted as the other stands":            {"no\ntin", `no\ntin`, says, saysAs, quoted, `because "` + uncertain + `"`},
		"quoted as the other, of one type":      {"no\ntin", `no\ntin`, says, says, quoted, `because "` + plain + `"`},
		"in JSON as the other stands":           {"no <tin>", `no \u003ctin\u003e`, says, saysAs, inJSON, `because "` + uncertain + `"`},
		"with more, as the other":               {"no", "no tin", says, saysAs, around("", " tin"), uncertain},
		"with more, as the other, of one type":  {"no", "no tin", says, says, around("", " tin"), plain},
		"with more before, as the other":        {"no", "decode Told: no", says, saysAs, around("decode Told: ", ""), uncertain},
		"overlapping":                           {"b tin", "a decode Told: b", says, saysAs, around("decode Told: a ", ""), uncertain},
		"overlapping, of one type":              {"b tin", "a decode Told: b", says, says, around("decode Told: a ", ""), plain},
		"cut to the other":                      {"no tin", "no", says, saysAs, func(first, _ error) error { return errors.New(strings.TrimSuffix(first.Error(), " tin")) }, uncertain},
		"beside words that begin like an error": {"no", "bad", says, says, around("decode it: ", ", decode"), "decode it: " + plain + ", decode"},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		replacedClient(t, store, 100)
		clients := 0
		client := func(t *testing.T) replacedStore {
			clients++
			return replacedService(t, store, 100, fmt.Sprint("client", clients))
		}
		for name, test := range tests {
			// The second event is at version 2, and of the same client or of another one.
			for _, two := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, two clients %v", name, two), func(t *testing.T) {
					s := client(t)
					other := s
					if two {
						other = client(t)
					}
					a, b := uuid.New(), uuid.New()
					s.tells(a, "first", "")
					other.tells(b, "good", "")
					other.tells(b, "second", "")
					decoder := checked(func(e tinTold) error {
						switch e.Tin {
						case "first":
							return test.makes(test.first)
						case "second":
							return test.makesOther(test.second)
						}
						return nil
					})
					s.decodesWith(decoder)
					other.decodesWith(decoder)
					got := s.effectOf(func(ctx context.Context) error {
						var first, second error
						for range 3 { // a reaction can try again
							first, second = s.fails(ctx, a), other.fails(ctx, b)
						}
						return test.of(first, second)
					})
					if got != test.want {
						t.Errorf("the effect says %q, want %q", got, test.want)
					}
				})
			}
		}

		// The error of a reaction can have both in it.
		t.Run("a letter and a retry", func(t *testing.T) {
			for what, test := range map[string]struct {
				other func(string) error
				want  string
			}{"of one type": {says, "because " + plain + "\n" + plain}, "of two types": {saysAs, "because " + uncertain + "\n" + uncertain}} {
				s, other := client(t), client(t)
				a, b := uuid.New(), uuid.New()
				s.tells(a, "123-45-6789", "")
				other.tells(b, "123-45-6789", "")
				s.decodesWith(checked(func(e tinTold) error { return says("no " + e.Tin) }))
				other.decodesWith(checked(func(e tinTold) error { return test.other("no " + e.Tin) }))
				letter, retry := s.letterAndRetryOf(fmt.Errorf("because %w", errors.Join(s.fails(t.Context(), a), other.fails(t.Context(), b))))
				if letter != test.want || retry != test.want {
					t.Errorf("%s: the letter says %q and the retry %q, want %q", what, letter, retry, test.want)
				}
			}
		})

		// Without @pii fields the text is stored, but not that of another client's event which has some.
		t.Run("a client without @pii fields", func(t *testing.T) {
			s, other := client(t), client(t)
			a, b := uuid.New(), uuid.New()
			s.tells(a, "x", "")
			other.tells(b, "x", "")
			s.decodesWith(checked(func(tinTold) error { return says("no 123-45-6789") }))
			other.decodesWith(checked(func(tinTold) error { return saysAs("no 123-45-6789") }))
			other.reg.Events[0].PII = nil
			if got := s.effectOf(func(ctx context.Context) error { return other.fails(ctx, b) }); got != "decode Told: no 123-45-6789" {
				t.Errorf("alone it is stored as %q", got)
			}
			for what, of := range map[string]func(first, second error) error{"first": first, "second": second} {
				if got := s.effectOf(func(ctx context.Context) error { return of(s.fails(ctx, a), other.fails(ctx, b)) }); got != uncertain {
					t.Errorf("the %s of both is stored as %q", what, got)
				}
			}
		})

		// The service has the error of the first load for itself, and returns that of the second.
		t.Run("an error that the service changes", func(t *testing.T) {
			s := client(t)
			a, b := uuid.New(), uuid.New()
			s.tells(a, "123-45-6789", "")
			s.tells(b, "123-45-6789", "")
			s.decodesWith(func() any { return new(datedTold) })
			done := make(chan struct{})
			got := s.effectOf(func(ctx context.Context) error {
				first, second := s.fails(ctx, a), s.fails(ctx, b)
				at := (*time.ParseError)(nil)
				if !errors.As(first, &at) || first.Error() != second.Error() {
					t.Errorf("the streams fail with %v and %v", first, second)
					close(done)
					return second
				}
				go func() { defer close(done); at.Value = "[removed]" }()
				return second
			})
			<-done
			if got != parsed {
				t.Errorf("the effect says %q", got)
			}
		})
		t.Run("an error that counts", func(t *testing.T) {
			s := client(t)
			a, b := uuid.New(), uuid.New()
			s.tells(a, "first", "")
			s.tells(b, "second", "")
			counted := &countedType{Type: reflect.TypeFor[int]()}
			s.decodesWith(checked(func(e tinTold) error {
				err := &json.UnmarshalTypeError{Struct: "Told", Field: "tin", Value: "string", Type: reflect.TypeFor[int]()}
				if e.Tin == "first" {
					err.Type = counted
				}
				return err
			}))
			got := s.effectOf(func(ctx context.Context) error { _ = s.fails(ctx, a); return s.fails(ctx, b) })
			if counted.asked != 1 || got != "decode Told: its data is refused (*json.UnmarshalTypeError)" {
				t.Errorf("the first error was asked for its text %d times, and the effect says %q", counted.asked, got)
			}
		})
	})
}

// TestNoFieldIsNamedByAGuess: what is stored of an event that does not decode, wherever that is, names no field and no version and has no value, whoever refused
// it. The caller gets the decoder's own error.
func TestNoFieldIsNamedByAGuess(t *testing.T) {
	const tin = "123-45-6789"
	tests := map[string]struct {
		tin, name string
		decoder   func() any
		kind      string
	}{
		"a check of one field against another": {tin, "Ada", checked(func(e tinTold) error {
			switch {
			case e.Name != "" && e.Tin == "":
				return errors.New("missing tax number")
			case e.Name != "" && len(e.Tin) != 9:
				return fmt.Errorf("tax number %q has the wrong length", e.Tin)
			}
			return nil
		}), "*errors.errorString"},
		"a check that trims a field": {"  ", "", checked(func(e tinTold) error {
			_, err := time.Parse(time.DateOnly, strings.TrimSpace(e.Tin))
			return err
		}), "*time.ParseError"},
		"a time": {tin, "Ada", func() any { return new(datedTold) }, "*time.ParseError"},
		"a number": {tin, "Ada", func() any {
			return new(struct {
				Tin int `json:"tin"`
			})
		}, "*json.UnmarshalTypeError"},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		replacedClient(t, store, 100)
		for name, test := range tests {
			t.Run(name, func(t *testing.T) {
				s := replacedService(t, store, 100, name)
				ctx := t.Context()
				id := uuid.New()
				s.tells(id, test.tin, test.name)
				s.decodesWith(test.decoder)
				kept := "decode Told: its data is refused (" + test.kind + ")"
				is := func(what, got, want string) {
					t.Helper()
					if got != want {
						t.Errorf("%s says %q, want %q", what, got, want)
					}
				}

				failed := s.fails(ctx, id)
				if cause := errors.Unwrap(failed); cause == nil || fmt.Sprintf("%T", cause) != test.kind || failed.Error() != "decode Told: "+cause.Error() {
					t.Errorf("the caller gets %v, of %T", failed, cause)
				}
				is("the effect", s.effectOf(func(ctx context.Context) error { return s.fails(ctx, id) }), kept)
				letter, retry := s.letterAndRetryOf(failed)
				is("the letter", letter, kept)
				is("the retry", retry, kept)

				batch, err := s.EnqueueBatch(ctx, "default", []Command{&tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, "", "Ada"}})
				s.ok(err)
				if n, err := s.batchStep(ctx); err != nil || n != 1 {
					t.Fatal(n, err)
				}
				items, err := s.BatchFailures(ctx, batch)
				if err != nil || len(items) != 1 {
					t.Fatalf("%+v, %v", items, err)
				}
				is("the batch", items[0].Error, kept)

				events, err := s.readLog(ctx, s.db, 0, 1)
				s.ok(err)
				s.fan.setHead(0)
				s.fan.ingest(events)
				s.ok(saveCheckpoint(ctx, s.db, s.reg.Service, "projection:people", 0))
				step := s.projectionStep(s.reg.Projections[0], newRunnerPos("projection:people", nil))
				for i := 0; i < 4 && err == nil; i++ {
					_, err = step(ctx)
				}
				if stalled := (*stallError)(nil); !errors.As(err, &stalled) {
					t.Fatalf("the projection answers %v", err)
				}
				var checkpoint string
				s.ok(s.db.QueryRow(ctx, `SELECT last_error FROM loom_checkpoints WHERE service=$1 AND runner='projection:people'`, s.reg.Service).Scan(&checkpoint))
				// The runner says itself which event of the log it stands at.
				is("the checkpoint", checkpoint, fmt.Sprintf("projection people at seq %d (Told): %s", events[0].GlobalSeq, kept))
			})
		}
	})
}
