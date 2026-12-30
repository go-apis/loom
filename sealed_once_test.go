package loom

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/go-apis/loom/internal/e2e"
)

// Types with an encoder of their own, which keeps the names of the fields.
type (
	ownTold struct{ tinTold }
	ownCmd  struct{ tinCmd }
)

func (e *ownTold) MarshalJSON() ([]byte, error) { return json.Marshal(e.tinTold) }
func (c *ownCmd) MarshalJSON() ([]byte, error)  { return json.Marshal(c.tinCmd) }

// asTold and asCmd are what a reaction and a handler are given, whichever of the types it is.
func asTold(data any) tinTold {
	if own, ok := data.(*ownTold); ok {
		return own.tinTold
	}
	return *data.(*tinTold)
}

func asCmd(cmd Command) tinCmd {
	if own, ok := cmd.(*ownCmd); ok {
		return own.tinCmd
	}
	return *cmd.(*tinCmd)
}

// sealedStore is a replacedStore whose process and command note the tin and the name that they get, and then fail with refusal.
type sealedStore struct {
	replacedStore
	refusal error
	own     bool
	seq     int64
}

func newSealedStore(t *testing.T, store e2e.ResourceStore, own bool) *sealedStore {
	t.Helper()
	s := &sealedStore{replacedStore: replacedClient(t, store, 100), own: own, seq: 1000}
	person, react := s.reg.Aggregates[0], s.reg.Processes[0]
	person.NewState = func() AggregateState { return &unfoldedState{} }
	person.Commands[0].Handle = func(_ context.Context, _ AggregateState, cmd Command) ([]any, error) {
		got := asCmd(cmd)
		*s.seen = got.Tin + ", " + got.Name
		return nil, s.refusal
	}
	react.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
	react.React = func(_ context.Context, e *Event) ([]Command, error) {
		got := asTold(e.Data)
		*s.seen = got.Tin + ", " + got.Name
		return nil, s.refusal
	}
	s.declares(own)
	return s
}

// declares has the registry make the types with an encoder of their own, or those without.
func (s *sealedStore) declares(own bool) {
	s.reg.Events[0].New = func() any { return new(tinTold) }
	s.reg.Aggregates[0].Commands[0].New = func() Command { return new(tinCmd) }
	if own {
		s.reg.Events[0].New = func() any { return new(ownTold) }
		s.reg.Aggregates[0].Commands[0].New = func() Command { return new(ownCmd) }
	}
}

func (s *sealedStore) command(id uuid.UUID, tin, name string) Command {
	cmd := tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, name}
	if s.own {
		return &ownCmd{cmd}
	}
	return &cmd
}

// event is one as a reaction gets it: from the log its values were opened with a key, and from the bus they were not.
func (s *sealedStore) event(from string, id uuid.UUID, tin, name string) *Event {
	s.t.Helper()
	s.seq++
	evt := &Event{Service: "other", Namespace: "default", AggregateID: id, GlobalSeq: s.seq, At: nowUTC(), Type: "Told", SchemaVersion: 1}
	if evt.Data = any(&tinTold{tin, name}); s.own {
		evt.Data = &ownTold{tinTold{tin, name}}
	}
	if from == "the log" {
		evt.Service, evt.key = s.reg.Service, s.keyOf(id)
		var err error
		evt.raw, err = json.Marshal(tinTold{tin, name})
		s.ok(err)
	}
	return evt
}

func (s *sealedStore) fires() {
	s.t.Helper()
	pagingExec(s.t, s.db, `UPDATE loom_timers SET fire_at=$1`, nowUTC().Add(-time.Hour))
	if n, err := (&replayRun{c: s.fresh().Client}).fireTimer(s.t.Context()); err != nil || n != 1 {
		s.t.Fatalf("fired %d, %v", n, err)
	}
}

// letter is the only dead letter.
func (s *sealedStore) letter() DeadLetter {
	s.t.Helper()
	all, err := s.DeadLetters(s.t.Context(), 0)
	if err != nil || len(all) != 1 {
		s.t.Fatalf("%+v, %v", all, err)
	}
	return all[0]
}

// timer is the command of the only timer, and retry the event in it.
func (s *sealedStore) timer() []byte {
	s.t.Helper()
	var raw []byte
	s.ok(s.db.QueryRow(s.t.Context(), `SELECT command FROM loom_timers`).Scan(&raw))
	return raw
}

func (s *sealedStore) retry() json.RawMessage {
	s.t.Helper()
	var rec retryRecord
	s.ok(json.Unmarshal(s.timer(), &rec))
	return rec.Event
}

// sealedOnce checks a stored document of the stream: the tin is sealed, what is under the seal is the value, and nothing else is sealed.
func (s *sealedStore) sealedOnce(what string, id uuid.UUID, stored json.RawMessage, tin, name string) {
	s.t.Helper()
	var doc map[string]json.RawMessage
	var sealed, plain, has string
	if err := json.Unmarshal(stored, &doc); err != nil {
		s.t.Errorf("%s is no object: %s", what, stored)
		return
	}
	_, _ = json.Unmarshal(doc["tin"], &sealed), json.Unmarshal(doc["name"], &has)
	ct, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(sealed, piiPrefix))
	if err == nil {
		ct, err = open(s.keyOf(id).dek, ct)
	}
	if _ = json.Unmarshal(ct, &plain); err != nil || plain != tin || has != name {
		s.t.Errorf("%s has %s, and %q (%v) under the seal of its tin", what, stored, ct, err)
	}
}

func (s *sealedStore) saw(what, tin, name string) {
	s.t.Helper()
	if *s.seen != tin+", "+name {
		s.t.Errorf("%s was given %q, want %q", what, *s.seen, tin+", "+name)
	}
	*s.seen = ""
}

// redrives redrives the only letter with success.
func (s *sealedStore) redrives(what, tin, name string) {
	s.t.Helper()
	was := s.refusal
	s.refusal, *s.seen = nil, ""
	s.ok(s.fresh().RedriveDeadLetter(s.t.Context(), s.letter().ID))
	s.saw(what, tin, name)
	if left := openLetters(s.t, s.Client); len(left) != 0 {
		s.t.Errorf("%s: letters %v are left", what, left)
	}
	s.refusal = was
}

func dataOf(envelope []byte) json.RawMessage {
	var doc struct{ Data, Command json.RawMessage }
	_ = json.Unmarshal(envelope, &doc)
	if doc.Command != nil {
		return doc.Command
	}
	return doc.Data
}

// eachSealed runs a test for a type without an encoder of its own and for one with it, and for a declaration that names each @pii field twice, as one that
// is written by hand can.
func eachSealed(t *testing.T, test func(t *testing.T, s *sealedStore)) {
	e2e.ParallelResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for name, is := range map[string]struct{ own, twice bool }{"plain": {}, "own encoder": {own: true}, "named twice": {twice: true}} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				s := newSealedStore(t, store.Own(t), is.own)
				if is.twice {
					s.namesTwice()
				}
				s.refusal = errors.New("refused")
				test(t, s)
			})
		}
	})
}

// namesTwice has the registry name each @pii field twice.
func (s replacedStore) namesTwice() {
	tin, tins := []string{"tin", "tin"}, []string{"tins", "tins"}
	person, card := s.reg.Aggregates[0], s.reg.Records[0]
	s.reg.Events[0].PII, person.Commands[0].PII, card.Commands[0].PII = tin, tin, tin
	person.StatePII, card.StatePII, s.reg.Projections[0].PII = tins, tins, tins
}

// TestAFieldThatIsNamedTwiceIsSealedOnce: all that rests in the store opens for a build that names the field once, and for this one, also if the value itself
// begins as a sealed one does.
func TestAFieldThatIsNamedTwiceIsSealedOnce(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 1)
		s.namesTwice()
		ctx := t.Context()
		for _, tin := range []string{trapped, piiPrefix + "pending"} {
			id, card := uuid.New(), uuid.New()
			before := s.headOrZero(ctx)
			s.tell(id, tin)
			s.project(before)
			s.card(card, tin)
			cmd := &tinCmd{CommandBase{AggregateID: id, Namespace: "default"}, tin, "Ada"}
			_, err := s.EnqueueBatch(ctx, "default", []Command{cmd})
			s.ok(err)
			s.ok(s.Schedule(ctx, After(cmd, time.Hour)))
			for query, is := range map[string]struct {
				field string
				of    uuid.UUID
			}{
				`SELECT data FROM loom_events WHERE aggregate_id=$1`:     {"tin", id},
				`SELECT state FROM loom_snapshots WHERE aggregate_id=$1`: {"tins", id},
				`SELECT data FROM loom_entities WHERE id=$1`:             {"tins", id},
				`SELECT data FROM loom_records WHERE id=$1`:              {"tins", card},
				`SELECT command FROM loom_batch_items WHERE $1=$1`:       {"tin", id},
				`SELECT command FROM loom_timers WHERE $1=$1`:            {"tin", id},
			} {
				args := []any{is.of}
				if strings.Contains(query, "$1=$1") { // the only row
					query, args = strings.TrimSuffix(query, " WHERE $1=$1"), nil
				}
				var raw []byte
				s.ok(s.db.QueryRow(ctx, query, args...).Scan(&raw))
				var doc map[string]json.RawMessage
				s.ok(json.Unmarshal(raw, &doc))
				if !isSealed(doc[is.field]) {
					t.Errorf("%s: %s is not sealed", query, raw)
					continue
				}
				plain, err := openField(s.keyOf(is.of).dek, doc[is.field])
				var got string
				if _ = json.Unmarshal(plain, &got); err != nil || got != tin {
					t.Errorf("%s: under the seal is %s (%v), want %q", query, plain, err, tin)
				}
			}
			s.fresh()
			s.loads("default", id, tin, 1)
			s.view(id, tin, 1)
			state, err := s.Record(ctx, "Card", "default", card)
			if err != nil || state.(*tinState).Tins != tin {
				t.Errorf("the record reads as %+v, %v", state, err)
			}
			pagingExec(t, s.db, `DELETE FROM loom_batch_items`)
			pagingExec(t, s.db, `DELETE FROM loom_timers`)
		}
	})
}

// TestALetterThatHasOnlyItsType: v0.223.0 leaves such a letter if an event could not be encoded. A redrive says of it what it says there, and only an upcast
// that would get no data is not asked.
func TestALetterThatHasOnlyItsType(t *testing.T) {
	const ended = "unexpected end of JSON input"
	upcasts := map[int]UpcastFunc{1: func(data []byte) ([]byte, error) { return []byte(`{}`), nil }}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		for what, is := range map[string]struct {
			def  EventDef
			want string
		}{
			"neither upcasts nor @pii":    {EventDef{Name: "Told", SchemaVersion: 1}, "decode Told: " + ended},
			"renamed":                     {EventDef{Name: "Renamed", Aliases: []string{"Told"}, SchemaVersion: 1}, "decode Told: " + ended},
			"@pii":                        {EventDef{Name: "Told", SchemaVersion: 1, PII: []string{"tin"}}, ended},
			"upcasts, and none is needed": {EventDef{Name: "Told", SchemaVersion: 1, Upcasts: upcasts}, "decode Told: " + ended},
			"an upcast is missing":        {EventDef{Name: "Told", SchemaVersion: 3, Upcasts: map[int]UpcastFunc{2: upcasts[1]}}, (&UpcastError{Type: "Told", At: 1, To: 3}).Error()},
			"an upcast is needed":         {EventDef{Name: "Told", SchemaVersion: 2, Upcasts: upcasts}, "decode Told: the event has no data"},
		} {
			is.def.New = func() any { return new(tinTold) }
			s.reg.Events[0] = &is.def
			s.ok(s.park(t.Context(), "process:react", &Event{Service: "other", GlobalSeq: 1000, Type: "Told"}, errors.New("x")))
			pagingExec(t, s.db, `UPDATE loom_dead_letters SET envelope=$1`, []byte(`{"type":"Told"}`))
			err := s.RedriveDeadLetter(t.Context(), openLetters(t, s.Client)[0])
			if syntax := (*json.SyntaxError)(nil); err == nil || err.Error() != is.want || strings.Contains(is.want, ended) != errors.As(err, &syntax) {
				t.Errorf("%s: the redrive answers %v, want %q", what, err, is.want)
			}
			pagingExec(t, s.db, `DELETE FROM loom_dead_letters`)
		}
	})
}

// TestNothingIsSealedTwice: a letter, a retry and a timer have each declared field sealed once, whatever becomes of the type meanwhile. So a reaction, a
// redrive and a timer get the values as they were.
func TestNothingIsSealedTwice(t *testing.T) {
	eachSealed(t, func(t *testing.T, s *sealedStore) {
		ctx := t.Context()
		react := s.reg.Processes[0]
		told, tell := s.reg.Events[0], s.reg.Aggregates[0].Commands[0]
		panics := func() {
			told.New = func() any { panic("no constructor now") }
			tell.New = func() Command { panic("no constructor now") }
		}
		s.reg.Events = append(s.reg.Events, &EventDef{Name: "Else", SchemaVersion: 1, New: func() any { return new(struct{}) }})
		for _, from := range []string{"the log", "the bus"} {
			for _, broken := range []bool{false, true} {
				what := fmt.Sprintf("an event from %s, the constructor panics %t", from, broken)
				work := func(run func()) {
					if broken {
						panics()
					}
					run()
					s.declares(s.own)
				}
				id := uuid.New()
				work(func() { s.ok(s.park(ctx, "process:react", s.event(from, id, trapped, "Ada"), s.refusal)) })
				s.sealedOnce("the letter of "+what, id, dataOf(s.letter().Envelope), trapped, "Ada")
				s.redrives("the redrive of "+what, trapped, "Ada")

				work(func() {
					s.ok(s.exhausted(ctx, "process:react", react, s.event(from, id, trapped, "Ada"), s.refusal, 3))
				})
				s.sealedOnce("the retry of "+what, id, dataOf(s.retry()), trapped, "Ada")
				s.fires()
				s.saw("the retry of "+what, trapped, "Ada")
				s.sealedOnce("the letter after the retry of "+what, id, dataOf(s.letter().Envelope), trapped, "Ada")
				s.redrives("the redrive after the retry of "+what, trapped, "Ada")

				// The process no longer takes the event as the retry fires, and by then the type has an encoder of its own, or has it no more.
				s.ok(s.exhausted(ctx, "process:react", react, s.event(from, id, trapped, "Ada"), s.refusal, 3))
				react.Events = []string{"Else"}
				s.declares(!s.own)
				s.fires()
				s.sealedOnce("the held retry of "+what, id, dataOf(s.letter().Envelope), trapped, "Ada")
				react.Events = []string{"Told"}
				s.redrives("the redrive of the held retry of "+what, trapped, "Ada")
				s.declares(s.own)
			}
		}

		for _, broken := range []bool{false, true} {
			what := fmt.Sprintf("a timer, the constructor panics %t", broken)
			id := uuid.New()
			s.ok(s.Schedule(ctx, After(s.command(id, trapped, "Ada"), time.Hour)))
			s.sealedOnce(what, id, s.timer(), trapped, "Ada")
			handle := tell.Handle
			tell.Handle = func(ctx context.Context, state AggregateState, cmd Command) ([]any, error) {
				if broken {
					defer panics() // while the letter is written
				}
				return handle(ctx, state, cmd)
			}
			s.fires()
			tell.Handle = handle
			s.declares(s.own)
			s.saw(what, trapped, "Ada")
			s.sealedOnce("the letter of "+what, id, dataOf(s.letter().Envelope), trapped, "Ada")
			s.redrives("the redrive of "+what, trapped, "Ada")
		}
	})
}

// textTold is an event whose JSON is a text.
type textTold string

func (*textTold) LoomEvent() string { return "Text" }

// TestATextThatLooksSealedIsDelivered: only the declaration of a field says that its value is sealed. A text of the service that begins like a sealed
// one is delivered as it is, and its letter can be dismissed.
func TestATextThatLooksSealedIsDelivered(t *testing.T) {
	const looks = piiPrefix + "pending"
	eachSealed(t, func(t *testing.T, s *sealedStore) {
		ctx := operator(t.Context(), "ada")
		react := s.reg.Processes[0]
		for _, tin := range []string{trapped, looks} { // of the @pii field, beside the name, which is none
			for _, from := range []string{"the log", "the bus"} {
				id := uuid.New()
				s.ok(s.exhausted(ctx, "process:react", react, s.event(from, id, tin, looks), s.refusal, 3))
				s.fires()
				s.saw("a retry from "+from, tin, looks)
				s.sealedOnce("its letter", id, dataOf(s.letter().Envelope), tin, looks)
				s.redrives("its redrive", tin, looks)

				s.ok(s.park(ctx, "process:react", s.event(from, id, tin, looks), s.refusal))
				out, err := s.fresh().DismissDeadLetter(ctx, s.letter().ID, "not needed")
				if err != nil {
					t.Fatalf("the letter of an event from %s is not dismissed: %v", from, err)
				}
				s.sealedOnce("the record of a dismissal", id, dataOf(out.Envelope), tin, looks)
			}
			id := uuid.New()
			s.ok(s.Schedule(ctx, After(s.command(id, tin, looks), time.Hour)))
			s.fires()
			s.saw("a timer", tin, looks)
			s.sealedOnce("its letter", id, dataOf(s.letter().Envelope), tin, looks)
			s.redrives("its redrive", tin, looks)
			s.ok(s.Schedule(ctx, After(s.command(id, tin, looks), time.Hour)))
			s.fires()
			if _, err := s.fresh().DismissDeadLetter(ctx, s.letter().ID, "not needed"); err != nil {
				t.Fatalf("the letter of a timer is not dismissed: %v", err)
			}
		}

		// A type without @pii, whose JSON is no object.
		s.reg.Events = append(s.reg.Events, &EventDef{Name: "Text", Service: "other", SchemaVersion: 1, New: func() any { return new(textTold) }})
		react.Events = append(react.Events, "Text")
		react.React = func(_ context.Context, e *Event) ([]Command, error) {
			*s.seen = string(*e.Data.(*textTold)) + ", "
			return nil, s.refusal
		}
		text := textTold(looks)
		id := uuid.New()
		for _, key := range []bool{false, true} { // of the stream
			if key {
				s.keyOf(id)
			}
			evt := &Event{Service: "other", Namespace: "default", AggregateID: id, GlobalSeq: 7, At: nowUTC(), Type: "Text", SchemaVersion: 1, Data: &text}
			s.ok(s.exhausted(ctx, "process:react", react, evt, s.refusal, 3))
			s.fires()
			s.saw("the retry of a text", looks, "")
			if data := string(dataOf(s.letter().Envelope)); data != `"`+looks+`"` {
				t.Errorf("the letter of a text has %s", data)
			}
			s.redrives("the redrive of a text", looks, "")
		}
	})
}

// openAsV0223 is what v0.223.0 does with the @pii fields of a document before it decodes that: decryptFields and openPIIFields there.
func (s *sealedStore) openAsV0223(id uuid.UUID, data []byte, fields []string) ([]byte, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	for _, f := range fields {
		raw, ok := doc[f]
		if !ok || !isSealed(raw) {
			continue
		}
		var text string
		_ = json.Unmarshal(raw, &text)
		ct, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(text, piiPrefix))
		if err != nil {
			return nil, fmt.Errorf("loom: field %s: bad pii ciphertext: %w", f, err)
		}
		plain, err := open(s.keyOf(id).dek, ct)
		if err != nil {
			return nil, fmt.Errorf("loom: field %s: %w", f, err)
		}
		doc[f] = plain
	}
	return json.Marshal(doc)
}

// reactAsV0223 opens an envelope as v0.223.0 does (openEnvelope and decode there), and has the process react to it.
func (s *sealedStore) reactAsV0223(what string, envelope []byte) {
	s.t.Helper()
	var parked struct {
		Event
		Data json.RawMessage `json:"data"`
	}
	s.ok(json.Unmarshal(envelope, &parked))
	data, err := s.openAsV0223(parked.AggregateID, parked.Data, []string{"tin"})
	if err != nil {
		s.t.Errorf("v0.223.0 cannot open %s, and parks it for good: %v", what, err)
		return
	}
	evt := parked.Event
	evt.Data = s.reg.Events[0].New()
	s.ok(json.Unmarshal(data, evt.Data))
	_, err = s.reg.Processes[0].React(s.t.Context(), &evt)
	if !errors.Is(err, s.refusal) {
		s.t.Errorf("%s: %v", what, err)
	}
	s.saw("v0.223.0, "+what, trapped, "Ada")
}

// TestAnOldWorkerRunsARetryOfThisRelease: v0.223.0 runs beside this release during a deploy, and after a rollback. It opens what this one has stored.
func TestAnOldWorkerRunsARetryOfThisRelease(t *testing.T) {
	eachSealed(t, func(t *testing.T, s *sealedStore) {
		ctx := t.Context()
		react := s.reg.Processes[0]
		for _, from := range []string{"the log", "the bus"} {
			id := uuid.New()
			s.ok(s.exhausted(ctx, "process:react", react, s.event(from, id, trapped, "Ada"), s.refusal, 3))
			// Its record of a retry has these members, and the rest is unknown to it.
			var rec struct {
				Process       string          `json:"process"`
				Attempts      int             `json:"attempts"`
				TotalAttempts *int            `json:"total_attempts"`
				LastError     string          `json:"last_error"`
				Event         json.RawMessage `json:"event"`
			}
			s.ok(json.Unmarshal(s.timer(), &rec))
			if rec.Process != "react" || rec.Attempts != 0 || rec.TotalAttempts == nil || *rec.TotalAttempts != 3 || rec.LastError != "refused" {
				t.Errorf("v0.223.0 reads the retry as %+v", rec)
			}
			s.reactAsV0223("the retry of an event from "+from, rec.Event)
			s.fires()
			*s.seen = ""
			s.reactAsV0223("the letter after the retry of an event from "+from, s.letter().Envelope)
			pagingExec(t, s.db, `DELETE FROM loom_dead_letters`)
			s.ok(s.park(ctx, "process:react", s.event(from, id, trapped, "Ada"), s.refusal))
			s.reactAsV0223("the letter of an event from "+from, s.letter().Envelope)
			pagingExec(t, s.db, `DELETE FROM loom_dead_letters`)
		}

		// The command of a timer: openCommand and decodeCommand there.
		id := uuid.New()
		s.ok(s.Schedule(ctx, After(s.command(id, trapped, "Ada"), time.Hour)))
		s.fires()
		var parked struct {
			CommandType string          `json:"command_type"`
			Command     json.RawMessage `json:"command"`
		}
		s.ok(json.Unmarshal(s.letter().Envelope, &parked))
		var target CommandBase
		if err := json.Unmarshal(parked.Command, &target); err != nil || target.AggregateID != id || target.Namespace != "default" || parked.CommandType != "Tell" {
			t.Fatalf("v0.223.0 reads no target in the letter of a timer: %v, %s", err, parked.Command)
		}
		raw, err := s.openAsV0223(id, parked.Command, []string{"tin"})
		s.ok(err)
		cmd := s.reg.Aggregates[0].Commands[0].New()
		s.ok(json.Unmarshal(raw, cmd))
		if got := asCmd(cmd); got.Tin != trapped || got.Name != "Ada" {
			t.Errorf("v0.223.0 redrives %+v", got)
		}
	})
}

// unprintable is an error that says what it is, and panics with itself only if fmt prints it.
type unprintable struct{ cause error }

func (e *unprintable) Error() string          { return "the kiln is still hot" }
func (e *unprintable) Unwrap() error          { return e.cause }
func (e *unprintable) Format(fmt.State, rune) { panic(e) }

// takenKey is a store in which the key of a retry is always taken as the retry is written, and free again when Loom looks.
type (
	takenKey   struct{ Storage }
	takenKeyTx struct{ Tx }
)

func (s takenKey) Begin(ctx context.Context) (Tx, error) {
	tx, err := s.Storage.Begin(ctx)
	return takenKeyTx{tx}, err
}

func (tx takenKeyTx) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if strings.Contains(sql, `INSERT INTO loom_timers`) {
		return tx.Tx.Exec(ctx, `UPDATE loom_timers SET fire_at=fire_at WHERE false`)
	}
	return tx.Tx.Exec(ctx, sql, args...)
}

// TestARetryKeyThatIsTakenStopsNoWorker: the retry of a reaction cannot be armed since its key is taken, and the error of the reaction panics when it is
// printed. The worker goes on, and the letter is written.
func TestARetryKeyThatIsTakenStopsNoWorker(t *testing.T) {
	refusals := map[string]struct {
		err  func() error
		says string
	}{
		"its Error panics":      {func() error { return &selfishError{} }, panickedError},
		"its Format panics":     {func() error { return &unprintable{errors.New("hot")} }, "the kiln is still hot"},
		"NotYet, Format panics": {func() error { return &unprintable{NotYet("hot")} }, "the kiln is still hot"},
	}
	taken := map[string]struct {
		by   func(r *deliveryRig, service string, seq int64)
		says string
	}{
		"a timer": {func(r *deliveryRig, service string, seq int64) { r.holdsRetryKey(service, seq) }, "since a timer of RecordClose has its key"},
		"the retry of another event": {func(r *deliveryRig, service string, seq int64) {
			other := &Event{Service: service, Namespace: "ns", AggregateID: uuid.New(), GlobalSeq: seq, Type: "Voided", SchemaVersion: 1, At: r.clock.Now(), Data: &struct{}{}}
			r.ok(r.exhausted(r.t.Context(), "process:notify", r.reg.Processes[0], other, errors.New("another"), 3))
		}, "since that of another event or another process has its key"},
		"timers that come and go": {func(r *deliveryRig, _ string, _ int64) { r.through(takenKey{r.db}) }, "come and go"},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		for with, refusal := range refusals {
			for by, is := range taken {
				for _, event := range []string{"Paid", "Billed"} {
					t.Run(with+"/"+by+"/"+event, func(t *testing.T) {
						t.Parallel()
						r := newDeliveryRig(t, store)
						r.retry = busPolicy
						r.deploy(r.process(r.reaction(0, event)))
						service, seq := "billing", int64(7)
						if event == "Paid" {
							service, seq = "shop", r.pay()
						}
						// It is taken while the reaction runs, after the look for a retry.
						var once bool
						r.say = func(context.Context, int, *Event) error {
							if !once {
								once = true
								is.by(r, service, seq)
							}
							return refusal.err()
						}
						func() {
							defer func() {
								if with := recover(); with != nil {
									t.Errorf("the worker ends with a panic of %T", with)
								}
							}()
							if event == "Paid" {
								_, err := r.take(t.Context())
								r.ok(err)
								r.passed(seq)
							} else {
								r.ok(r.deliver(seq, event))
							}
						}()
						l := r.letters(1)[0]
						if l.Runner != "process:notify" || !strings.Contains(l.Error, is.says) || !strings.Contains(l.Error, refusal.says) {
							t.Errorf("the letter of %s says %q, want %q and %q", l.Runner, l.Error, is.says, refusal.says)
						}
						if by == "a timer" && r.count(`loom_timers`, `AND command_type='RecordClose'`) != 1 {
							t.Error("the timer that has the key is gone")
						}
					})
				}
			}
		}
	})
}

// TestTheErrorNamesTheStoredEvent: an event that cannot be decoded is named as it is stored, and not as the registry calls it by now, as in v0.223.0.
func TestTheErrorNamesTheStoredEvent(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := t.Context()
		id := uuid.New()
		s.tell(id, trapped)
		def, cause := s.reg.Events[0], errors.New("unsupported format")
		def.Name, def.Aliases, def.New = "Renamed", []string{"Told"}, func() any { return &unreadTold{err: cause} }
		for _, pii := range [][]string{{"tin"}, nil} {
			def.PII = pii
			_, _, err := s.fresh().Load(ctx, "Person", "default", id)
			if !errors.Is(err, cause) || err.Error() != "decode Told: unsupported format" {
				t.Errorf("@pii %v: Load answers %v", pii, err)
			}
			if text := keptText(err); !strings.Contains(text, "decode Told: ") || strings.Contains(text, "Renamed") {
				t.Errorf("@pii %v: stored it is %q", pii, text)
			}
		}
	})
}

// TestAStoredTextIsReadOnce counts the bytes that the search for the end of a text looks at. They grow with its length, whatever is escaped in it.
func TestAStoredTextIsReadOnce(t *testing.T) {
	for _, part := range []string{`aa`, `\n`, `\"`, `\\`, `a\"`, "\\u0041", `aaaaaaa\n`, `\\\"`} {
		text := `"` + strings.Repeat(part, 256<<10/len(part)) + `"`
		looked := 0
		end := textEndBy([]byte(text+`,"next":"\n"}`), func(raw []byte, b byte) int {
			n := bytes.IndexByte(raw, b)
			if n < 0 {
				looked += len(raw)
			}
			looked += n + 1
			return n
		})
		if end != len(text) || looked > 3*len(text) {
			t.Errorf("%q again and again: the end of %d bytes is at %d, and %d bytes were looked at", part, len(text), end, looked)
		}
	}
	for text, want := range map[string]int{`"`: 0, `"a`: 0, `"\`: 0, `"\"`: 0, `"\\"`: 4, `"\""`: 4, `""`: 2, `"a" "b"`: 3, `"\\\""x"`: 6} {
		if got := textEnd([]byte(text)); got != want {
			t.Errorf("the end of %s is at %d, want %d", text, got, want)
		}
	}
}

// passingError is an error of the service that gives its cause only once, as a stream that is read does.
type passingError struct {
	error
	asked int
}

func (e *passingError) Unwrap() error {
	if e.asked++; e.asked > 1 {
		return nil
	}
	return e.error
}

// TestTheErrorOfAnEffectReachesItsReaction: the error of an effect's function goes to the reaction as the function gave it, also if it gives its cause only
// once and says that an event did not decode. OnceReconciled asks whether it is an EffectNotExecuted, as in v0.223.0, and nothing else. The record of the
// effect has no value of that event.
func TestTheErrorOfAnEffectReachesItsReaction(t *testing.T) {
	effects := map[string]func(ctx context.Context, call func(context.Context) error) error{
		"Once": func(ctx context.Context, call func(context.Context) error) error { return Do(ctx, "call", call) },
		"OnceReconciled": func(ctx context.Context, call func(context.Context) error) error {
			_, err := OnceReconciled(ctx, "call", json.RawMessage(`{}`), func(ctx context.Context, _ EffectIntent) (int, error) { return 0, call(ctx) },
				func(context.Context, EffectIntent) (int, EffectAcceptance, error) { return 0, EffectUnknown, nil })
			return err
		},
		"OnceReconciled, not executed": func(ctx context.Context, call func(context.Context) error) error {
			_, err := OnceReconciled(ctx, "call", json.RawMessage(`{}`), func(ctx context.Context, _ EffectIntent) (int, error) { return 0, EffectNotExecuted(call(ctx)) },
				func(context.Context, EffectIntent) (int, EffectAcceptance, error) { return 0, EffectUnknown, nil })
			return err
		},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := t.Context()
		id := uuid.New()
		s.tell(id, trapped)
		cause := errors.New("no <tin> " + trapped)
		s.reg.Processes[0].Effects = []string{"call"}
		seq := int64(1000)
		for name, effect := range effects {
			for from, load := range map[string]func(ctx context.Context) error{
				"the function":                    nil,
				"the reaction, before the effect": func(ctx context.Context) error { _, _, err := s.Load(ctx, "Person", "default", id); return err },
			} {
				seq++
				evt := &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: seq, At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: &tinTold{Name: "Ada"}}
				s.ok(s.park(ctx, "process:react", evt, errors.New("x")))
				reacted := false
				s.reg.Processes[0].React = func(ctx context.Context, _ *Event) ([]Command, error) {
					reacted = true
					newTold := s.reg.Events[0].New
					s.reg.Events[0].New = func() any { return &unreadTold{err: cause} }
					defer func() { s.reg.Events[0].New = newTold }()
					var before error
					if load != nil {
						before = load(ctx)
					}
					var gave *passingError
					err := effect(ctx, func(ctx context.Context) error {
						if before == nil {
							_, _, before = s.Load(ctx, "Person", "default", id)
						}
						gave = &passingError{error: fmt.Errorf("because %q: %w", before.Error(), before)}
						return gave
					})
					asked := 0
					if name == "OnceReconciled" {
						asked = 1
					}
					if gave.asked != asked {
						t.Errorf("%s, loaded by %s: the error was asked for its cause %d times, want %d", name, from, gave.asked, asked)
					}
					gave.asked = 0
					if !strings.Contains(err.Error(), gave.Error()) || !errors.Is(err, cause) {
						t.Errorf("%s, loaded by %s: the reaction gets %v, which does not lead to its cause", name, from, err)
					}
					return nil, nil
				}
				s.ok(s.RedriveDeadLetter(ctx, openLetters(t, s.Client)[0]))
				var stored string
				s.ok(s.db.QueryRow(ctx, `SELECT error FROM loom_effects`).Scan(&stored))
				if !reacted || strings.Count(stored, "event at version 1: decode Told: its ") != 2 || strings.Contains(stored, trapped) {
					t.Errorf("%s, loaded by %s: the record says %q", name, from, stored)
				}
				pagingExec(t, s.db, `DELETE FROM loom_effects`)
			}
		}
	})
}

// TestEveryReactionGetsTheErrorOfALoad: whichever way a reaction is run, if it loads an event that does not decode it gets the error with the text and the
// chain of v0.223.0, and is the first to ask it for its cause.
func TestEveryReactionGetsTheErrorOfALoad(t *testing.T) {
	tell := func() Command {
		return &tinCmd{CommandBase{AggregateID: uuid.New(), Namespace: "default"}, "z", "Ada"}
	}
	told := func() *Event {
		return &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: 1000, At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: &tinTold{Name: "Ada"}}
	}
	type react = func(context.Context, *Event) ([]Command, error)
	// Each has a reaction run load.
	ways := map[string]func(s replacedStore, load react){
		"process": func(s replacedStore, load react) {
			s.reg.Processes[0].React = load
			_, err := w05Step(s.Client, s.reg.Processes[0])(s.t.Context())
			s.ok(err)
		},
		"retry": func(s replacedStore, load react) {
			p := s.reg.Processes[0]
			p.React, p.Retry = load, &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
			s.ok(s.exhausted(s.t.Context(), "process:react", p, told(), errors.New("x"), 3))
			pagingExec(s.t, s.db, `UPDATE loom_timers SET fire_at=$1 WHERE service=$2`, nowUTC().Add(-time.Hour), s.reg.Service)
			if n, err := (&replayRun{c: s.Client}).fireTimer(s.t.Context()); err != nil || n != 1 {
				s.t.Fatal(n, err)
			}
		},
		"redrive": func(s replacedStore, load react) {
			s.ok(s.park(s.t.Context(), "process:react", told(), errors.New("x")))
			s.reg.Processes[0].React = load
			s.ok(s.RedriveDeadLetter(s.t.Context(), openLetters(s.t, s.Client)[0]))
		},
		"plan": func(s replacedStore, load react) {
			s.reg.Processes[0].React = load
			_, err := s.Plan(s.t.Context(), tell(), 0)
			s.ok(err)
		},
		"plan inside a reaction": func(s replacedStore, load react) {
			p := s.reg.Processes[0]
			s.ok(s.park(s.t.Context(), "process:react", told(), errors.New("x")))
			p.React = func(ctx context.Context, _ *Event) ([]Command, error) {
				p.React = load
				_, err := s.Plan(ctx, tell(), 0)
				return nil, err
			}
			s.ok(s.RedriveDeadLetter(s.t.Context(), openLetters(s.t, s.Client)[0]))
		},
		"replay": func(s replacedStore, load react) {
			s.reg.Processes[0].React = load
			_, err := s.ReplayProcess(s.t.Context(), "react", ReplayOptions{})
			s.ok(err)
		},
		"batch": func(s replacedStore, load react) {
			s.reg.Policies = []*ReactorDef{{Name: "load", Events: []string{"Told"}, React: load}}
			_, err := s.EnqueueBatch(s.t.Context(), "default", []Command{tell()})
			s.ok(err)
			if n, err := s.batchStep(s.t.Context()); err != nil || n != 1 {
				s.t.Fatal(n, err)
			}
		},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		replacedClient(t, store, 100)
		for way, run := range ways {
			t.Run(way, func(t *testing.T) {
				s := replacedService(t, store, 100, way)
				id := uuid.New()
				s.tell(id, trapped)
				reacted := 0
				run(s, func(ctx context.Context, _ *Event) ([]Command, error) {
					reacted++
					cause := &onceError{cause: errors.New("the cause")}
					newTold := s.reg.Events[0].New
					s.reg.Events[0].New = func() any { return &unreadTold{err: cause} }
					defer func() { s.reg.Events[0].New = newTold }()
					_, _, err := s.Load(ctx, "Person", "default", id)
					if err == nil || err.Error() != "decode Told: refused" || !errors.Is(err, cause.cause) || cause.asked != 1 {
						t.Errorf("the reaction gets %v, and its cause was asked %d times", err, cause.asked)
					}
					return nil, nil
				})
				if reacted != 1 {
					t.Errorf("reacted %d times", reacted)
				}
			})
		}
	})
}

// TestADecoderErrorIsAskedOnce: Loom asks the error of an event's decoder for its text once, as it wraps it, and works from that text wherever it stores the
// failure. So it is in v0.223.0, but for an effect that has the bare cause for its error: its record and its span ask that one too.
func TestADecoderErrorIsAskedOnce(t *testing.T) {
	told := func() *Event {
		return &Event{Service: "other", Namespace: "default", AggregateID: uuid.New(), GlobalSeq: 1000, At: nowUTC(), Type: "Told", SchemaVersion: 1, Data: &tinTold{trapped, "Ada"}}
	}
	// effect has a reaction load the event in an effect, whose error is what of makes of that of the load.
	effect := func(of func(error) error) func(s replacedStore, id uuid.UUID, undecodable func()) error {
		return func(s replacedStore, id uuid.UUID, undecodable func()) (back error) {
			p := s.reg.Processes[0]
			p.Effects = []string{"call"}
			s.ok(s.park(s.t.Context(), "process:react", told(), errors.New("x")))
			p.React = func(ctx context.Context, _ *Event) ([]Command, error) {
				undecodable()
				back = Do(ctx, "call", func(ctx context.Context) error {
					_, _, err := s.Load(ctx, "Person", "default", id)
					return of(err)
				})
				return nil, nil
			}
			s.ok(s.RedriveDeadLetter(s.t.Context(), openLetters(s.t, s.Client)[0]))
			return back
		}
	}
	const wrapped, kept = "decode Told: asked 1 times", "decode Told: its data is refused (*loom.countingError)"
	recorded := func(s replacedStore, query string) string {
		var text string
		s.ok(s.db.QueryRow(s.t.Context(), query, s.reg.Service).Scan(&text))
		return text
	}
	const ofEffect, ofLetter = `SELECT error FROM loom_effects WHERE scope <> $1`, `SELECT error FROM loom_dead_letters WHERE service=$1`
	ways := map[string]struct {
		asked  int // by v0.223.0
		back   string
		stored string // where the text is recorded, and it
		text   string
		run    func(s replacedStore, id uuid.UUID, undecodable func()) error
	}{
		"load": {1, wrapped, "", "", func(s replacedStore, id uuid.UUID, undecodable func()) error {
			undecodable()
			_, _, err := s.Load(s.t.Context(), "Person", "default", id)
			return err
		}},
		"effect":                     {1, wrapped, ofEffect, "event at version 1: " + kept, effect(func(err error) error { return err })},
		"effect with the bare cause": {3, "", ofEffect, "asked 2 times", effect(errors.Unwrap)},
		"retry": {1, "", ofLetter, kept, func(s replacedStore, _ uuid.UUID, undecodable func()) error {
			p := s.reg.Processes[0]
			p.Retry = &RetryPolicy{Max: 1, Min: time.Hour, MaxBackoff: time.Hour}
			s.ok(s.exhausted(s.t.Context(), "process:react", p, told(), errors.New("x"), 3))
			pagingExec(s.t, s.db, `UPDATE loom_timers SET fire_at=$1 WHERE service=$2`, nowUTC().Add(-time.Hour), s.reg.Service)
			undecodable()
			if n, err := (&replayRun{c: s.Client}).fireTimer(s.t.Context()); err != nil || n != 1 {
				s.t.Fatal(n, err)
			}
			return nil
		}},
		"redrive of a letter": {1, wrapped, ofLetter, "x", func(s replacedStore, _ uuid.UUID, undecodable func()) error {
			s.ok(s.park(s.t.Context(), "process:react", told(), errors.New("x")))
			undecodable()
			return s.RedriveDeadLetter(s.t.Context(), openLetters(s.t, s.Client)[0])
		}},
		"letter of an event from the bus": {1, "", ofLetter, kept, func(s replacedStore, id uuid.UUID, undecodable func()) error {
			undecodable()
			env := &Envelope{Service: "other", Namespace: "default", AggregateID: id.String(), GlobalSeq: 1000, Type: "Told", SchemaVersion: 1, Data: json.RawMessage(`{"tin":"x","name":"y"}`)}
			_, err := s.eventFromEnvelope(s.t.Context(), env)
			s.ok(s.parkUndecoded(s.t.Context(), "process:react", env, err, 0))
			return nil
		}},
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		replacedClient(t, store, 100)
		for way, want := range ways {
			t.Run(way, func(t *testing.T) {
				s := replacedService(t, store, 100, way)
				s.tel.tracer = noop.NewTracerProvider().Tracer("") // one that records asks once more
				id := uuid.New()
				s.tell(id, trapped)
				err := new(countingError)
				back := want.run(s, id, func() { s.reg.Events[0].New = func() any { return &unreadTold{err: err} } })
				if err.asked != want.asked {
					t.Errorf("Loom asked it %d times, want %d", err.asked, want.asked)
				}
				if want.back != "" && back.Error() != want.back {
					t.Errorf("the caller gets %q, want %q", back, want.back)
				}
				if back != nil && !errors.Is(back, err) {
					t.Errorf("%v does not lead to its cause", back)
				}
				if want.stored != "" {
					if text := recorded(s, want.stored); text != want.text {
						t.Errorf("%q is stored, want %q", text, want.text)
					}
				}
				pagingExec(t, s.db, `DELETE FROM loom_effects`)
			})
		}
	})
}
