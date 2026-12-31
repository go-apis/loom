package loom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/go-apis/loom/internal/stopsignal"
)

const (
	serveDrainLimit        = 30 * time.Second
	serveDeliverLimit      = 30 * time.Second
	serveReadHeaderTimeout = 10 * time.Second
	serveReadTimeout       = 5 * time.Minute
	serveIdleTimeout       = 2 * time.Minute

	// serveHandlerGrace is how long a handler has to return after its
	// connection was closed. One that heeds neither that nor its context
	// cannot be ended.
	serveHandlerGrace = 5 * time.Second
	// serveSlowStop is how long the runners take to stop before the log says so.
	serveSlowStop = 10 * time.Second
)

// ServeOptions are the options of Serve. The zero value serves on :8080 with
// the limits given below.
type ServeOptions struct {
	// Addr is the TCP address to listen on, ":8080" when empty.
	Addr string
	// Listener is served in place of Addr. Serve closes it, whatever it returns.
	Listener net.Listener
	// DrainLimit is how long the requests in progress have to finish once the
	// service stops: 30 seconds when 0, and no time when negative. An open
	// subscription is such a request, and lasts to the limit unless it ends.
	DrainLimit time.Duration
	// DeliverLimit is how long the runners have after that to handle and
	// publish what was dispatched while the service drained, 30 seconds when 0
	// or negative. Serve returns an error if some of it is left: it is in the
	// log, for the next instance. Nothing is waited for if there is none.
	DeliverLimit time.Duration
	// Poll is the runners' poll, as given to Client.Start.
	Poll time.Duration
	// ReadHeaderTimeout, ReadTimeout and IdleTimeout bound the wait for a
	// request's header, for all of it with its body, and for the next request
	// on a connection: 10 seconds, 5 minutes and 2 minutes when 0, no limit
	// when negative. A request that has been read is not bound by ReadTimeout.
	// There is no limit for the answer, which may be a subscription.
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	IdleTimeout       time.Duration
	// Logger gets the stages and the HTTP server's own errors, the client's
	// logger when nil.
	Logger *slog.Logger
	// OnListen, if set, is called once with the listener's address when
	// requests are being served. Serve waits for it to return.
	OnListen func(net.Addr)
	// IgnoreSignals leaves SIGINT and SIGTERM to the caller: only the end of
	// the context stops the service.
	IgnoreSignals bool
}

func (o ServeOptions) withDefaults(c *Client) ServeOptions {
	limit := func(d *time.Duration, otherwise time.Duration) {
		if *d == 0 {
			*d = otherwise
		}
	}
	limit(&o.DrainLimit, serveDrainLimit)
	limit(&o.ReadHeaderTimeout, serveReadHeaderTimeout)
	limit(&o.ReadTimeout, serveReadTimeout)
	limit(&o.IdleTimeout, serveIdleTimeout)
	if o.DeliverLimit <= 0 {
		o.DeliverLimit = serveDeliverLimit
	}
	if o.Addr == "" {
		o.Addr = ":8080"
	}
	if o.Logger == nil {
		o.Logger = c.log
	}
	return o
}

// Serve runs a service: it starts the client's runners, serves handler, and
// returns when the service has stopped. SIGINT, SIGTERM or the end of ctx stops
// it. It then takes no more requests, gives those in progress DrainLimit to
// finish, closes the connections that remain, waits until the runners have
// delivered what was dispatched meanwhile, and only then stops the runners. A
// second signal ends the process at once.
//
// Serve owns the client: it calls Close on it, and returns when no runner is
// left, whatever the outcome. A tick, reaction or driver call that does not
// heed the end of its context holds it up; a second signal does not wait for
// that. A pool given as Config.DB stays open. The error is nil after a stop
// that was asked for, even if connections had to be closed. It is otherwise
// what kept the service from starting, serving or delivering.
func Serve(ctx context.Context, client *Client, handler http.Handler, opts ServeOptions) error {
	opts = opts.withDefaults(client)
	stopping := ctx
	if !opts.IgnoreSignals {
		var release context.CancelFunc
		stopping, release = stopsignal.Context(ctx)
		defer release()
	}
	listener := opts.Listener
	if listener != nil {
		defer listener.Close()
	}
	// What runs outlasts the end of ctx, and keeps its values.
	life := context.WithoutCancel(ctx)

	if handler == nil {
		return errors.Join(errors.New("loom: Serve needs a handler"), client.stopRunners(life, opts.Logger))
	}
	if err := client.startUnless(stopping, life, opts.Poll); err != nil {
		if stopping.Err() != nil && errors.Is(err, context.Canceled) {
			err = nil // asked to stop before it had started
		}
		return errors.Join(err, client.stopRunners(life, opts.Logger))
	}
	if listener == nil {
		var err error
		if listener, err = net.Listen("tcp", opts.Addr); err != nil {
			err = errors.Join(fmt.Errorf("loom: listen: %w", err), client.stopRunners(life, opts.Logger))
			opts.Logger.InfoContext(life, "stopped")
			return err
		}
	}

	requestLife, endRequests := context.WithCancel(life)
	defer endRequests()
	var requests inFlight
	var hijacked hijackedConns
	server := &http.Server{
		Handler:           counted(handler, &requests),
		ReadHeaderTimeout: opts.ReadHeaderTimeout,
		ReadTimeout:       opts.ReadTimeout,
		IdleTimeout:       opts.IdleTimeout,
		ErrorLog:          slog.NewLogLogger(opts.Logger.Handler(), slog.LevelWarn),
		ConnState:         hijacked.note,
		BaseContext:       func(net.Listener) context.Context { return requestLife },
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	opts.Logger.InfoContext(life, "listening", "address", listener.Addr().String())
	if opts.OnListen != nil {
		opts.OnListen(listener.Addr())
	}

	var failed error
	select {
	case <-stopping.Done():
	case failed = <-served:
	}

	// What this instance's reader has seen was dispatched before the drain.
	// Reading it from memory neither delays the drain nor takes a change of a
	// request in progress for an earlier one, as a query now could.
	before := client.fan.headSeq()
	opts.Logger.InfoContext(life, "draining", "limit", opts.DrainLimit)
	drain, cancelDrain := context.WithTimeout(life, opts.DrainLimit)
	defer cancelDrain()
	// Shutdown does not know of the connections that a handler took over, and
	// may return nil past the limit. The waits fail only if something is left.
	err := errors.Join(server.Shutdown(drain), requests.wait(drain), hijacked.wait(drain))
	if failed == nil {
		// The listener may have failed as the service was asked to stop.
		failed = <-served
	}
	if errors.Is(failed, http.ErrServerClosed) {
		failed = nil
	} else {
		failed = fmt.Errorf("loom: serve: %w", failed)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		opts.Logger.WarnContext(life, "drain limit reached: closing the remaining connections", "limit", opts.DrainLimit, "requests", requests.running())
		endRequests()
		_ = server.Close()
		hijacked.close()
		// A handler uses the client until it returns.
		grace, cancelGrace := context.WithTimeout(life, serveHandlerGrace)
		defer cancelGrace()
		_ = requests.wait(grace)
	} else if err != nil {
		failed = errors.Join(failed, fmt.Errorf("loom: close listener: %w", err))
	}

	deliver, cancelDeliver := context.WithTimeout(life, opts.DeliverLimit)
	defer cancelDeliver()
	if err := client.awaitDelivery(deliver, before); err != nil {
		failed = errors.Join(failed, fmt.Errorf("loom: not delivered before the stop, and left to the next instance: %w", err))
	}
	failed = errors.Join(failed, client.stopRunners(life, opts.Logger))
	if failed != nil {
		opts.Logger.ErrorContext(life, "stopped", "error", failed)
	} else {
		opts.Logger.InfoContext(life, "stopped")
	}
	return failed
}

// startUnless starts the client for as long as life, and gives up if stopping
// ends before it has started.
func (c *Client) startUnless(stopping, life context.Context, poll time.Duration) error {
	life, cancel := context.WithCancel(life)
	unhook := context.AfterFunc(stopping, cancel)
	err := c.Start(life, poll)
	if !unhook() && err == nil {
		err = context.Canceled
	}
	if err != nil {
		cancel()
	}
	return err // Close ends life otherwise
}

// stopRunners closes the client, and returns when none of its work is left.
func (c *Client) stopRunners(ctx context.Context, log *slog.Logger) error {
	slow := time.AfterFunc(serveSlowStop, func() {
		log.WarnContext(ctx, "waiting for background work that has not stopped", "workers", c.work.busy())
	})
	defer slow.Stop()
	return c.Close(ctx)
}

// awaitDelivery returns once the runners have handled every event that the log
// now has past the sequence after and the relay has published those it should,
// or with an error that says what is left when ctx ends. A runner that was
// stalled before that holds it up only if it has a newer event to handle.
func (c *Client) awaitDelivery(ctx context.Context, after int64) error {
	head, err := c.maxLogSeq(ctx)
	if err != nil {
		return err
	}
	runners := map[string][]string{}
	for _, p := range c.reg.Projections {
		runners["projection:"+p.Name] = p.Events
	}
	for _, p := range c.reg.Processes {
		if local, _ := c.splitSubscriptions(p); len(local) > 0 {
			runners["process:"+p.Name] = local
		}
	}
	// left keeps what is still to do, so that a runner that is through is not
	// asked again.
	left := func() error {
		for runner, events := range runners {
			behind, err := c.owes(ctx, runner, events, after, head)
			if err != nil {
				return err
			}
			if behind {
				return fmt.Errorf("%s has events to handle", runner)
			}
			delete(runners, runner)
		}
		var depth int
		err := c.db.QueryRow(ctx, `
			SELECT count(*) FROM loom_outbox
			WHERE service=$1 AND published_at IS NULL AND (envelope->>'global_seq')::bigint > $2`,
			c.reg.Service, after).Scan(&depth)
		if err == nil && depth > 0 {
			err = fmt.Errorf("%d events to publish", depth)
		}
		return err
	}
	var last error
	for wait := 5 * time.Millisecond; ; wait = min(2*wait, 100*time.Millisecond) {
		err := left()
		if err == nil {
			return nil
		}
		if ctx.Err() == nil || last == nil {
			last = err
		}
		select {
		case <-ctx.Done():
			return last
		case <-time.After(wait):
		}
	}
}

// owes reports whether the log has an event of the given types past the
// runner's checkpoint and past after, at or before seq. A runner without a
// checkpoint has handled none.
func (c *Client) owes(ctx context.Context, runner string, events []string, after, seq int64) (bool, error) {
	in, types := c.typeIn("e.type", 5, events)
	var owes bool
	err := c.db.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM loom_events e
			WHERE e.service=$1 AND e.global_seq > $3 AND e.global_seq <= $4 AND e.global_seq > coalesce(
				(SELECT c.global_seq FROM loom_checkpoints c WHERE c.service=$1 AND c.runner=$2), 0)
				AND `+in+`)`,
		c.reg.Service, runner, after, seq, types).Scan(&owes)
	return owes, err
}

// inFlight counts requests in progress, so that Serve can wait for them.
type inFlight struct {
	mu   sync.Mutex
	n    int
	idle chan struct{} // closed when n is next 0; nil while nobody waits
}

func (f *inFlight) add() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
}

func (f *inFlight) leave() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.n--; f.n == 0 && f.idle != nil {
		close(f.idle)
		f.idle = nil
	}
}

func (f *inFlight) running() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.n
}

// wait answers once no request is left, or with ctx's error.
func (f *inFlight) wait(ctx context.Context) error {
	f.mu.Lock()
	if f.n == 0 {
		f.mu.Unlock()
		return nil
	}
	if f.idle == nil {
		f.idle = make(chan struct{})
	}
	idle := f.idle
	f.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// counted counts the requests in progress.
func counted(h http.Handler, requests *inFlight) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.add()
		defer requests.leave()
		h.ServeHTTP(w, r)
	})
}

// hijackedConns are the connections that handlers took over from the server,
// a WebSocket for one, which neither Shutdown nor Close of the server covers.
type hijackedConns struct {
	mu     sync.Mutex
	conns  []net.Conn
	sweep  int  // the length at which the closed ones are next dropped
	closed bool // by close, as is any that comes later
}

// note is the server's ConnState hook.
func (h *hijackedConns) note(conn net.Conn, state http.ConnState) {
	if state != http.StateHijacked {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		closeNow(conn)
		return
	}
	h.conns = append(h.conns, conn)
	if len(h.conns) >= h.sweep {
		h.conns = slices.DeleteFunc(h.conns, connClosed)
		h.sweep = max(64, 2*len(h.conns))
	}
}

// wait returns once every one of them is closed, or with ctx's error.
func (h *hijackedConns) wait(ctx context.Context) error {
	for {
		h.mu.Lock()
		h.conns = slices.DeleteFunc(h.conns, connClosed)
		n := len(h.conns)
		h.mu.Unlock()
		if n == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (h *hijackedConns) close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for _, conn := range h.conns {
		closeNow(conn)
	}
	h.conns = nil
}

func closeNow(conn net.Conn) {
	if t, ok := conn.(interface{ NetConn() net.Conn }); ok {
		conn = t.NetConn() // closing the TLS one would wait for its writer
	}
	_ = conn.Close()
}

// connClosed reports whether this side has closed the connection, as far as
// its type can tell.
func connClosed(conn net.Conn) bool {
	if t, ok := conn.(interface{ NetConn() net.Conn }); ok {
		conn = t.NetConn()
	}
	c, ok := conn.(syscall.Conn)
	if !ok {
		return false
	}
	raw, err := c.SyscallConn()
	return err != nil || raw.Control(func(uintptr) {}) != nil
}
