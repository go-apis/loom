// Package stopsignal turns the signals that ask a process to stop into the
// end of a context.
package stopsignal

import (
	"context"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// Context answers a context that ends with parent, or at the first SIGINT or
// SIGTERM. A second signal ends the process at once, with the exit status a
// shell gives for it, 128 and its number: whoever sends it does not want to
// wait for the clean end. Only signals count, so one that arrives after parent
// has ended is still the first. The function answered gives the signals back;
// call it when the work has ended.
func Context(parent context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		select {
		case <-signals:
			cancel()
		case <-done:
			return
		}
		select {
		case s := <-signals:
			status := 1
			if n, ok := s.(syscall.Signal); ok {
				status = 128 + int(n)
			}
			os.Exit(status)
		case <-done:
		}
	}()
	return ctx, sync.OnceFunc(func() {
		signal.Stop(signals)
		close(done)
		cancel()
	})
}
