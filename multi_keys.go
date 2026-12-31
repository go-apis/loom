package loom

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
)

// ErrKeysUnavailable marks a failure of a KeyWrapper that passes: the key service is down or
// too slow, a quota is used up, the credentials could not be fetched. It says nothing about the data key, so
// the same call can succeed later. A wrapper adds it to its own error:
//
//	return nil, fmt.Errorf("mykms: unwrap: %w: %w", loom.ErrKeysUnavailable, err)
//
// See KeyWrapper for what to mark, and MultiKeys for what it changes.
var ErrKeysUnavailable = errors.New("loom: the key service cannot answer now, try again")

// MultiKeys opens data keys that any of several wrappers has wrapped, and wraps with primary only. The
// wrappers can be of any kind, such as LocalKeys and gkms.Keys together. With it a running service
// can go from one master key to another, in the steps that Rewrap has: first with the old one as primary, then with the new one.
//
// Unwrap asks primary, then each older one in the order given, and answers the first success. Each is given the
// bytes as they were stored, in a slice of its own.
//
//   - A wrapper that refuses, which is any error but those below, is passed over. If all of them
//     refuse, the error joins what each said, so errors.Is and errors.As find each.
//   - A failure that passes ends the search and is returned as it is: ErrKeysUnavailable,
//     context.Canceled or context.DeadlineExceeded. The wrapper that failed may be the one that has the key, so
//     what the others say would make a sound key look damaged.
//   - So does the end of ctx: no other wrapper is asked, and the error has that of ctx and what was said so far.
//   - An error that panics when it is asked what it is tells neither. The next wrapper is asked, and if none opens the data key
//     the error is ErrKeysUnavailable too: the wrapper that could not say may be the one that has the key.
//
// A wrapper that marks no failure works too. When it is down the others are asked: a key of theirs
// opens, and for one of its own the error has what it said beside their refusals.
//
// MultiKeys panics if a wrapper is nil.
func MultiKeys(primary KeyWrapper, older ...KeyWrapper) KeyWrapper {
	all := append([]KeyWrapper{primary}, older...)
	if i := slices.Index(all, nil); i >= 0 {
		panic(fmt.Sprintf("loom: MultiKeys was given nil for %s", keyRank(i)))
	}
	return &multiKeys{all: all}
}

// errUnasked is that what a KeyWrapper answered cannot be asked what it is. So it is no refusal: nothing is known of the data key.
var errUnasked = fmt.Errorf("%w: what a key answered panics when it is asked", ErrKeysUnavailable)

// wrapperError is what a KeyWrapper answered, whose methods are code of the service. It is asked in a guard, now and whenever somebody asks
// again. Once one of them panics it is errUnasked, and so ErrKeysUnavailable, for good. A panic that got out would pass for one of the
// KeyWrapper itself, after which a letter is dismissed without its key (protectLetter).
type wrapperError struct {
	cause   error
	text    string
	unasked atomic.Bool
}

// answered is err to be asked, after each of its methods was asked once.
func answered(err error) *wrapperError {
	e := &wrapperError{cause: err}
	text, panicked := guarded(func() (string, error) { return err.Error(), nil })
	if e.text = text; panicked != nil {
		e.text = panickedError
		e.unasked.Store(true)
	}
	type nobody struct{ error } // is in no error, as neverSaid, so each one in the tree is asked
	neverSaid := errors.New("loom: nobody")
	_, _ = e.Is(neverSaid), e.As(new(nobody))
	return e
}

func (e *wrapperError) Error() string {
	if e.unasked.Load() {
		return errUnasked.Error() + ": " + e.text
	}
	return e.text
}

func (e *wrapperError) Is(target error) bool {
	yes, panicked := guarded(func() (bool, error) { return errors.Is(e.cause, target), nil })
	if panicked != nil {
		e.unasked.Store(true)
	}
	return yes || e.unasked.Load() && errors.Is(errUnasked, target)
}

func (e *wrapperError) As(target any) bool {
	yes, panicked := guarded(func() (bool, error) { return errors.As(e.cause, target), nil })
	if panicked != nil {
		e.unasked.Store(true)
	}
	return yes
}

// passes reports that err is a failure that passes, and no refusal. Give it what answered made of one of a KeyWrapper.
// ErrKeysUnavailable is asked for last: a panic at any question until then makes that true.
func passes(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrKeysUnavailable)
}

// keysSaid is what each wrapper of a MultiKeys has answered, in their order.
type keysSaid []*wrapperError

func (s keysSaid) Error() string {
	var all []string
	for i, one := range s {
		all = append(all, keyRank(i)+": "+one.Error())
	}
	return strings.Join(all, "; ")
}

func (s keysSaid) Unwrap() (all []error) {
	for _, one := range s {
		all = append(all, one)
	}
	return all
}

type ownKeyOnlyKey struct{}

// ownKeyOnly has MultiKeys open only what its primary has wrapped. It is said by the context, as it may be
// inside another wrapper, such as gkms.Multi.
func ownKeyOnly(ctx context.Context) context.Context {
	return context.WithValue(ctx, ownKeyOnlyKey{}, true)
}

type multiKeys struct{ all []KeyWrapper } // the primary first

func (m *multiKeys) Wrap(ctx context.Context, dek []byte) ([]byte, error) {
	return m.all[0].Wrap(ctx, bytes.Clone(dek))
}

func (m *multiKeys) Unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	var said keysSaid
	all := m.all
	if ctx.Value(ownKeyOnlyKey{}) != nil {
		all = all[:1]
	}
	for _, k := range all {
		dek, err := k.Unwrap(ctx, bytes.Clone(wrapped))
		if err == nil {
			return dek, nil
		}
		one := answered(err)
		if passes(one) && !errors.Is(one, errUnasked) { // asked last: a panic until then counts
			return nil, err
		}
		said = append(said, one)
		if ended := ctx.Err(); ended != nil {
			return nil, fmt.Errorf("loom: %w while a data key was opened: %w", ended, said)
		}
	}
	// Whoever wraps this keeps the text, and an error can panic at a later question. So the text never says that no key opens it.
	return nil, fmt.Errorf("loom: the data key was not opened: %w", said)
}

// keyRank names a wrapper by its place, since it has no name of its own.
func keyRank(i int) string {
	if i == 0 {
		return "the primary key"
	}
	return fmt.Sprintf("older key %d", i)
}
