package loom

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/replay"
)

// scriptedKeys answers as it is told, notes what it was given, and spoils the slices it got.
type scriptedKeys struct {
	KeyWrapper
	err    error  // what it answers, if it is set
	before func() // runs in each call
	wraps  int
	given  [][]byte
}

func (k *scriptedKeys) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	k.wraps++
	defer clear(dek)
	return k.KeyWrapper.Wrap(ctx, dek)
}

func (k *scriptedKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	k.given = append(k.given, bytes.Clone(wrapped))
	defer clear(wrapped)
	if k.before != nil {
		k.before()
	}
	if k.err != nil {
		return nil, k.err
	}
	return k.KeyWrapper.Unwrap(ctx, wrapped)
}

func scripted(t *testing.T, master string) *scriptedKeys {
	t.Helper()
	keys, err := LocalKeys(bytes.Repeat([]byte(master), 32))
	if err != nil {
		t.Fatal(err)
	}
	return &scriptedKeys{KeyWrapper: keys}
}

func TestMultiKeys(t *testing.T) {
	dek := bytes.Repeat([]byte("d"), 32)
	// newKeys has a primary and two older ones, and a data key that the last has wrapped.
	newKeys := func(t *testing.T) (all [3]*scriptedKeys, multi KeyWrapper, stored []byte) {
		all = [3]*scriptedKeys{scripted(t, "a"), scripted(t, "b"), scripted(t, "c")}
		stored, err := all[2].KeyWrapper.Wrap(t.Context(), dek)
		if err != nil {
			t.Fatal(err)
		}
		return all, MultiKeys(all[0], all[1], all[2]), stored
	}
	asked := func(all [3]*scriptedKeys) (n [3]int) {
		for i, k := range all {
			n[i] = len(k.given)
		}
		return n
	}

	t.Run("wraps with the primary only", func(t *testing.T) {
		all, multi, _ := newKeys(t)
		plain := bytes.Clone(dek)
		wrapped, err := multi.Wrap(t.Context(), plain)
		if err != nil || all[0].wraps != 1 || all[1].wraps+all[2].wraps != 0 {
			t.Fatalf("Wrap = %v, with %d, %d and %d calls", err, all[0].wraps, all[1].wraps, all[2].wraps)
		}
		if !bytes.Equal(plain, dek) {
			t.Error("Wrap changed the caller's data key")
		}
		if got, err := all[0].KeyWrapper.Unwrap(t.Context(), wrapped); err != nil || !bytes.Equal(got, dek) {
			t.Errorf("the primary opens %x, %v", got, err)
		}
	})

	t.Run("answers the first success, in order", func(t *testing.T) {
		for i, want := range [3][3]int{{1, 0, 0}, {1, 1, 0}, {1, 1, 1}} {
			all, multi, _ := newKeys(t)
			stored, err := all[i].KeyWrapper.Wrap(t.Context(), dek)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := multi.Unwrap(t.Context(), stored); err != nil || !bytes.Equal(got, dek) || asked(all) != want {
				t.Errorf("key %d: got %x, %v with calls %v, want %v", i, got, err, asked(all), want)
			}
		}
	})

	t.Run("each is given the bytes as stored", func(t *testing.T) {
		all, multi, stored := newKeys(t)
		mine := bytes.Clone(stored)
		if got, err := multi.Unwrap(t.Context(), mine); err != nil || !bytes.Equal(got, dek) {
			t.Fatalf("got %x, %v", got, err)
		}
		if !bytes.Equal(mine, stored) {
			t.Error("Unwrap changed the caller's bytes")
		}
		for i, k := range all {
			if len(k.given) != 1 || !bytes.Equal(k.given[0], stored) {
				t.Errorf("key %d was given %x, want %x", i, k.given, stored)
			}
		}
	})

	t.Run("the caller's list is its own", func(t *testing.T) {
		all, _, stored := newKeys(t)
		list := []KeyWrapper{all[1], all[2], all[0]}
		multi := MultiKeys(all[0], list[:2]...)
		if list[0] != all[1] || list[1] != all[2] || list[2] != all[0] {
			t.Error("MultiKeys changed the list")
		}
		list[0], list[1] = nil, nil
		if _, err := multi.Unwrap(t.Context(), stored); err != nil {
			t.Errorf("a change of the list reached the wrapper: %v", err)
		}
	})

	t.Run("if none opens it the error has what each said", func(t *testing.T) {
		all, multi, stored := newKeys(t)
		said := [3]error{errors.New("not mine"), errors.New("disabled"), errors.New("damaged")}
		for i, k := range all {
			k.err = said[i]
		}
		_, err := multi.Unwrap(t.Context(), stored)
		for i := range said {
			if !errors.Is(err, said[i]) || !strings.Contains(fmt.Sprint(err), said[i].Error()) {
				t.Errorf("%v does not have %q", err, said[i])
			}
		}
		if errors.Is(err, ErrKeysUnavailable) {
			t.Errorf("refusals read as an outage: %v", err)
		}
	})

	t.Run("a failure that passes is returned as it is", func(t *testing.T) {
		for _, passing := range []error{
			fmt.Errorf("mykms: %w: quota", ErrKeysUnavailable),
			fmt.Errorf("mykms: %w", context.DeadlineExceeded),
			fmt.Errorf("mykms: %w", context.Canceled),
		} {
			for i, want := range [3][3]int{{1, 0, 0}, {1, 1, 0}, {1, 1, 1}} {
				all, multi, stored := newKeys(t)
				all[i].err = passing
				if got, err := multi.Unwrap(t.Context(), stored); err != passing || got != nil || asked(all) != want {
					t.Errorf("%q of key %d: got %x, %v with calls %v, want %v", passing, i, got, err, asked(all), want)
				}
				all[i].err = nil // it is over
				if got, err := multi.Unwrap(t.Context(), stored); err != nil || !bytes.Equal(got, dek) {
					t.Errorf("after %q of key %d: got %x, %v", passing, i, got, err)
				}
			}
		}
	})

	t.Run("a context that ends asks no other", func(t *testing.T) {
		all, multi, stored := newKeys(t)
		ctx, cancel := context.WithCancel(t.Context())
		all[0].before, all[0].err = cancel, errors.New("aborted") // it does not say why
		_, err := multi.Unwrap(ctx, stored)
		if !errors.Is(err, context.Canceled) || !errors.Is(err, all[0].err) || asked(all) != [3]int{1, 0, 0} {
			t.Errorf("got %v with calls %v", err, asked(all))
		}
	})

	t.Run("a wrapper that does not tell", func(t *testing.T) {
		all, multi, stored := newKeys(t)
		all[0].err = errors.New("connection refused")
		if got, err := multi.Unwrap(t.Context(), stored); err != nil || !bytes.Equal(got, dek) {
			t.Errorf("a key of another: got %x, %v", got, err)
		}
		own, err := all[0].KeyWrapper.Wrap(t.Context(), dek)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := multi.Unwrap(t.Context(), own); !errors.Is(err, all[0].err) {
			t.Errorf("a key of its own: %v", err)
		}
	})

	t.Run("within another", func(t *testing.T) {
		all, _, stored := newKeys(t)
		multi := MultiKeys(all[0], MultiKeys(all[1], all[2]))
		if got, err := multi.Unwrap(t.Context(), stored); err != nil || !bytes.Equal(got, dek) {
			t.Errorf("got %x, %v", got, err)
		}
		all[1].err = fmt.Errorf("mykms: %w", ErrKeysUnavailable)
		if _, err := multi.Unwrap(t.Context(), stored); err != all[1].err {
			t.Errorf("got %v, want %v", err, all[1].err)
		}
	})

	t.Run("nil is refused at once", func(t *testing.T) {
		k := scripted(t, "a")
		for want, make := range map[string]func(){
			"the primary key": func() { MultiKeys(nil, k) },
			"older key 2":     func() { MultiKeys(k, k, nil) },
		} {
			func() {
				defer func() {
					if got := fmt.Sprint(recover()); !strings.Contains(got, want) {
						t.Errorf("panic %q, want one that names %s", got, want)
					}
				}()
				make()
			}()
		}
	})

	t.Run("a replay asks its LocalKeys only", func(t *testing.T) {
		i := &isolation{refused: map[replay.Call]int{}}
		live := scripted(t, "a")
		local := scripted(t, "b").KeyWrapper
		stored, err := local.Wrap(t.Context(), dek)
		if err != nil {
			t.Fatal(err)
		}
		keys := isolatedKeys(MultiKeys(live, local), i)
		if got, err := keys.Unwrap(t.Context(), stored); err != nil || !bytes.Equal(got, dek) {
			t.Errorf("got %x, %v", got, err)
		}
		if _, err := keys.Wrap(t.Context(), dek); !errors.Is(err, ErrLiveCallRefused) {
			t.Errorf("Wrap = %v", err)
		}
		if len(live.given)+live.wraps != 0 || len(i.refused) != 2 {
			t.Errorf("the live wrapper had %d calls, refused %v", len(live.given)+live.wraps, i.refused)
		}
	})

	// A client goes from one master to another without a rewrap.
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx, before, after := t.Context(), uuid.New(), uuid.New()
		s.tell(before, "a")

		old := &scriptedKeys{KeyWrapper: s.keys.KeyWrapper}
		next := scripted(t, "n")
		s.keys.KeyWrapper = MultiKeys(next, old)
		s.fresh().loads("default", before, "a", 1)
		s.tell(before, "b")
		s.tell(after, "c")
		s.fresh().loads("default", before, "ab", 2)
		s.fresh().loads("default", after, "c", 1)
		if _, err := next.KeyWrapper.Unwrap(ctx, []byte(s.keyRow(after))); err != nil {
			t.Errorf("a new data key is not under the primary: %v", err)
		}
		if _, err := next.KeyWrapper.Unwrap(ctx, []byte(s.keyRow(before))); err == nil {
			t.Error("the data key of before was wrapped again")
		}
		if i := slices.IndexFunc(old.given, func(b []byte) bool { return string(b) != s.keyRow(before) }); i >= 0 {
			t.Errorf("the old key was given %x, which is not as stored", old.given[i])
		}

		for name, k := range map[string]*scriptedKeys{"the primary": next, "the old key": old} {
			k.err = fmt.Errorf("mykms: %w", ErrKeysUnavailable)
			if _, _, err := s.fresh().Load(ctx, "Person", "default", before); !errors.Is(err, ErrKeysUnavailable) || strings.Contains(err.Error(), "message authentication failed") {
				t.Errorf("%s is down: %v", name, err)
			}
			k.err = nil
			s.fresh().loads("default", before, "ab", 2)
		}

		s.keys.KeyWrapper = MultiKeys(next, scripted(t, "x"))
		_, _, err := s.fresh().Load(ctx, "Person", "default", before)
		if err == nil || errors.Is(err, ErrKeysUnavailable) || strings.Count(err.Error(), "message authentication failed") != 2 {
			t.Errorf("without the old key: %v", err)
		}
	})
}

// TestMultiKeysPanicKeepsTheLetter: an error of a wrapper that panics when it is asked what it is says nothing of the data key. The other wrappers are
// asked. If none opens it, a dead letter is left as it is, with a private value that rests unsealed in it, until its key can be had.
func TestMultiKeysPanicKeepsTheLetter(t *testing.T) {
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		s := replacedClient(t, store, 100)
		ctx := operator(t.Context(), "ada")
		owner := s.keys.KeyWrapper
		refuses := scripted(t, "x")
		const plain = "Ada of " + trapped
		// parked is a letter with two private values, one sealed and one that rests as it is.
		parked := func(t *testing.T) (stream uuid.UUID, letter int64) {
			evt := s.told(uuid.New(), trapped)
			s.ok(s.park(ctx, "process:react", evt, errors.New("refused for "+trapped)))
			pagingExec(t, s.db, `UPDATE loom_dead_letters SET envelope=$1`, fmt.Sprintf(
				`{"service":"other","namespace":"default","aggregate_id":%q,"global_seq":%d,"type":"Told","schema_version":1,"data":{"tin":%q,"name":"Ada"}}`,
				evt.AggregateID, evt.GlobalSeq, plain))
			return evt.AggregateID, openLetters(t, s.Client)[0]
		}
		dismissed := func(t *testing.T, stream uuid.UUID, letter int64) {
			t.Helper()
			out, err := s.DismissDeadLetter(ctx, letter, "x")
			if err != nil || out.Error != "refused for "+trapped && out.Error != "refused for [protected]" {
				t.Fatalf("%+v, %v", out, err)
			}
			opened, err := s.openEnvelope(ctx, s.db, out.Envelope, envelopeSealed(out.Envelope, sealedWhen{}))
			if err != nil || opened.Data.(*tinTold).Tin != plain || strings.Contains(string(out.Envelope), trapped) {
				t.Errorf("the record of %s lost a private value: %s, %v", stream, out.Envelope, err)
			}
		}
		for _, method := range []string{"Is", "As", "Error", "Unwrap"} {
			for _, itself := range []bool{false, true} {
				moody := &scriptedKeys{KeyWrapper: refuses.KeyWrapper, err: &moodyError{panics: method, itself: itself}}
				t.Run(moody.err.(*moodyError).name(), func(t *testing.T) {
					s.t, s.keys.KeyWrapper = t, owner
					stream, letter := parked(t)
					for name, keys := range map[string]KeyWrapper{
						"it is the first":  MultiKeys(moody, refuses),
						"it is the last":   MultiKeys(refuses, moody),
						"it is the only":   MultiKeys(moody),
						"it is in another": MultiKeys(MultiKeys(refuses, moody), refuses),
					} {
						s.keys.KeyWrapper = keys
						before := s.everything()
						_, err := s.fresh().DismissDeadLetter(ctx, letter, "x")
						if err == nil || !errors.Is(err, ErrKeysUnavailable) || strings.Contains(err.Error(), "no key opens") {
							t.Errorf("%s: dismissed with %v", name, err)
						}
						if s.everything() != before {
							t.Fatalf("%s: the store was changed", name)
						}
						if _, _, err := s.fresh().Load(ctx, "Person", "default", stream); !errors.Is(err, ErrKeysUnavailable) {
							t.Errorf("%s: read with %v", name, err)
						}
					}
					for name, keys := range map[string]KeyWrapper{
						"the next":            MultiKeys(moody, owner),
						"one after that":      MultiKeys(moody, refuses, owner),
						"one after another":   MultiKeys(MultiKeys(moody, refuses), owner),
						"one in another":      MultiKeys(moody, MultiKeys(refuses, owner)),
						"the one ahead of it": MultiKeys(owner, moody),
					} {
						s.keys.KeyWrapper = keys
						if state, _, err := s.fresh().Load(ctx, "Person", "default", stream); err != nil || state.(*tinState).Tins != trapped {
							t.Errorf("%s has the key: %+v, %v", name, state, err)
						}
					}
					// It can answer for some time first, and panic at any later question.
					for from := 2; from <= 12; from++ {
						for name, keys := range map[string]func(KeyWrapper) KeyWrapper{
							"it is the first":  func(late KeyWrapper) KeyWrapper { return MultiKeys(late, refuses) },
							"it is the last":   func(late KeyWrapper) KeyWrapper { return MultiKeys(refuses, late) },
							"it is in another": func(late KeyWrapper) KeyWrapper { return MultiKeys(MultiKeys(refuses, late), refuses) },
						} {
							of := &moodyError{panics: method, itself: itself, from: from}
							s.keys.KeyWrapper = keys(&scriptedKeys{KeyWrapper: refuses.KeyWrapper, err: of})
							before := s.everything()
							_, err := s.fresh().DismissDeadLetter(ctx, letter, "x")
							if err == nil || s.everything() != before {
								t.Fatalf("%s, %s: dismissed with %v", of.name(), name, err)
							}
							// What the caller gets has a text from before the last question.
							if strings.Contains(err.Error(), "no key opens") || of.calls >= from && !errors.Is(err, ErrKeysUnavailable) {
								t.Errorf("%s, %s: after %d calls the dismissal says %v", of.name(), name, of.calls, err)
							}

							of.calls = 0
							_, err = s.keys.Unwrap(ctx, []byte(s.keyRow(stream)))
							for range from + 1 {
								for _, target := range []error{io.EOF, ErrKeysUnavailable} { // the first may be the question that it panics at
									is := errors.Is(err, target)
									if panicked := of.calls >= from; is != (panicked && target == ErrKeysUnavailable) {
										t.Errorf("%s, %s: after %d calls errors.Is for %v: %t", of.name(), name, of.calls, target, is)
									}
								}
								var other *refusalError
								if errors.As(err, &other) || strings.Contains(err.Error(), "no key opens") {
									t.Errorf("%s, %s: after %d calls: %v", of.name(), name, of.calls, err)
								}
							}
							if method != "Error" && of.calls < from { // its text is asked for once
								t.Errorf("%s, %s: it has not panicked", of.name(), name)
							}
						}
					}
					s.keys.KeyWrapper = MultiKeys(moody, owner)
					s.fresh()
					dismissed(t, stream, letter)
					s.keys.KeyWrapper = owner
				})
			}
		}
	})
}
