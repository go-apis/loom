package loom

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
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

// passes reports that err is a failure that passes, and no refusal.
func passes(err error) bool {
	return errors.Is(err, ErrKeysUnavailable) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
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
	var said error
	all := m.all
	if ctx.Value(ownKeyOnlyKey{}) != nil {
		all = all[:1]
	}
	for i, k := range all {
		dek, err := k.Unwrap(ctx, bytes.Clone(wrapped))
		if err == nil {
			return dek, nil
		}
		if passes(err) {
			return nil, err
		}
		if said == nil {
			said = fmt.Errorf("%s: %w", keyRank(i), err)
		} else {
			said = fmt.Errorf("%w; %s: %w", said, keyRank(i), err)
		}
		if ended := ctx.Err(); ended != nil {
			return nil, fmt.Errorf("loom: %w while a data key was opened: %w", ended, said)
		}
	}
	return nil, fmt.Errorf("loom: no key opens the data key: %w", said)
}

// keyRank names a wrapper by its place, since it has no name of its own.
func keyRank(i int) string {
	if i == 0 {
		return "the primary key"
	}
	return fmt.Sprintf("older key %d", i)
}
