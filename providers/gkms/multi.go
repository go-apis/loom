package gkms

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/go-apis/loom"
)

// Multi wraps loom data keys with one Cloud KMS crypto key and opens those of several, as loom.MultiKeys does.
type Multi struct {
	loom.KeyWrapper
	keys []*Keys
}

// NewMulti connects to Cloud KMS as New does, for several crypto keys: it wraps with primary, and unwraps
// with primary and then with each older one in order. A service can fill it from a list in its settings:
//
//	keys, err := gkms.NewMulti(ctx, names[0], names[1:]...)
//
// Space around a name is ignored. A name that is empty, or given twice, is an error, and nothing is opened then.
// Close it once the service has stopped.
func NewMulti(ctx context.Context, primary string, older ...string) (*Multi, error) {
	return newMulti(func(name string) (*Keys, error) { return New(ctx, name) }, primary, older...)
}

func newMulti(open func(name string) (*Keys, error), primary string, older ...string) (*Multi, error) {
	names := append([]string{primary}, older...)
	for i, name := range names {
		names[i] = strings.TrimSpace(name)
		if names[i] == "" {
			return nil, fmt.Errorf("gkms: crypto key %d of %d has no resource name", i+1, len(names))
		}
		if first := slices.Index(names[:i], names[i]); first >= 0 {
			return nil, fmt.Errorf("gkms: crypto keys %d and %d are the same: %s", first+1, i+1, names[i])
		}
	}
	m := &Multi{}
	var wrappers []loom.KeyWrapper
	for _, name := range names {
		keys, err := open(name)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("gkms: crypto key %s: %w", name, err), m.Close())
		}
		m.keys = append(m.keys, keys)
		wrappers = append(wrappers, keys)
	}
	m.KeyWrapper = loom.MultiKeys(wrappers[0], wrappers[1:]...)
	return m, nil
}

// Close closes the client of each key, also after one that fails.
func (m *Multi) Close() error {
	var errs []error
	for _, k := range m.keys {
		errs = append(errs, k.Close())
	}
	return errors.Join(errs...)
}
