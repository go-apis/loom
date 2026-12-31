package gcs

import (
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/go-apis/loom"
)

// TestWatchSettles: a file the upload does not take is over with, as another
// service's object is; any other failure has its notification come again.
func TestWatchSettles(t *testing.T) {
	s := &Store{log: slog.New(slog.DiscardHandler)}
	for _, c := range []struct {
		err  error
		want bool
	}{
		{nil, true},
		{fmt.Errorf("finalize: %w", loom.ErrForeignObject), true},
		{fmt.Errorf("finalize: %w", loom.ErrUploadRejected), true},
		{errors.New("database is down"), false},
	} {
		if got := s.settled(t.Context(), "k", c.err); got != c.want {
			t.Errorf("settled(%v) = %v", c.err, got)
		}
	}
}
