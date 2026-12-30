package graphql

import (
	"context"
	"net/http"
	"sync"
	"time"
)

// leasedWriter writes a stream for as long as the Access of its ctx holds
// (untilExpiry). A write that would begin later is refused, and one the
// client has not taken by then is cut off, with its connection. Each Write
// is flushed, so none is left buffered past the expiry.
type leasedWriter struct {
	http.ResponseWriter
	ctx context.Context

	mu      sync.Mutex
	writing bool
}

// leased is w under ctx, until done is called.
func leased(ctx context.Context, w http.ResponseWriter) (lw *leasedWriter, done func()) {
	lw = &leasedWriter{ResponseWriter: w, ctx: ctx}
	stop := context.AfterFunc(ctx, func() {
		lw.mu.Lock()
		defer lw.mu.Unlock()
		if lw.writing && accessExpired(ctx) != nil {
			_ = http.NewResponseController(w).SetWriteDeadline(time.Now())
		}
	})
	return lw, func() { stop() }
}

// Unwrap is for http.ResponseController.
func (w *leasedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *leasedWriter) during(write func() error) error {
	w.mu.Lock()
	if err := accessExpired(w.ctx); err != nil {
		w.mu.Unlock()
		return err
	}
	w.writing = true
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.writing = false
		w.mu.Unlock()
	}()
	return write()
}

func (w *leasedWriter) Write(p []byte) (n int, err error) {
	err = w.during(func() error {
		if n, err = w.ResponseWriter.Write(p); err != nil {
			return err
		}
		return http.NewResponseController(w.ResponseWriter).Flush()
	})
	return n, err
}

func (w *leasedWriter) Flush() { _ = w.FlushError() }

func (w *leasedWriter) FlushError() error {
	return w.during(http.NewResponseController(w.ResponseWriter).Flush)
}
