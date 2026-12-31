package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/google/uuid"
)

// serveLog keeps what Serve logs.
type serveLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *serveLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *serveLog) logger() *slog.Logger { return slog.New(slog.NewJSONHandler(l, nil)) }

// stages answers the messages in order, each with its level.
func (l *serveLog) stages(t *testing.T) (stages []string, records []map[string]any) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	for d := json.NewDecoder(bytes.NewReader(l.buf.Bytes())); d.More(); {
		var r map[string]any
		if err := d.Decode(&r); err != nil {
			t.Fatal(err)
		}
		stages = append(stages, fmt.Sprintf("%s %s", r["level"], r["msg"]))
		records = append(records, r)
	}
	return stages, records
}

const (
	serveListening = "INFO listening"
	serveDraining  = "INFO draining"
	serveForced    = "WARN drain limit reached: closing the remaining connections"
	serveStopped   = "INFO stopped"
)

// serveRun is a Serve under way.
type serveRun struct {
	log  serveLog
	url  string
	addr net.Addr
	end  chan error
}

func startServe(t *testing.T, ctx context.Context, c *Client, h http.Handler, opts ServeOptions) *serveRun {
	t.Helper()
	r := &serveRun{end: make(chan error, 1)}
	opened := make(chan net.Addr, 1)
	if opts.Listener == nil {
		opts.Addr = "127.0.0.1:0"
	}
	opts.Poll = 10 * time.Millisecond
	opts.Logger = r.log.logger()
	opts.OnListen = func(a net.Addr) {
		if !c.started.Load() {
			t.Error("the listener is open and the runners have not started")
		}
		opened <- a
	}
	go func() { r.end <- Serve(ctx, c, h, opts) }()
	select {
	case r.addr = <-opened:
	case err := <-r.end:
		t.Fatalf("Serve ended before it listened: %v", err)
	}
	r.url = "http://" + r.addr.String()
	return r
}

func (r *serveRun) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-r.end:
		return err
	case <-time.After(20 * time.Second):
		t.Fatal("Serve does not return")
		return nil
	}
}

func (r *serveRun) logged(t *testing.T, want ...string) []map[string]any {
	t.Helper()
	got, records := r.log.stages(t)
	if !slices.Equal(got, want) {
		t.Fatalf("logged %q, want %q", got, want)
	}
	return records
}

// refused waits until the address takes no more connections.
func (r *serveRun) refused(t *testing.T) {
	t.Helper()
	waitUntil(t, "the listener to close", 5*time.Second, func() bool {
		conn, err := net.Dial("tcp", r.addr.String())
		if err == nil {
			conn.Close()
		}
		return err != nil
	})
}

type serveAnswer struct {
	body string
	err  error
}

func serveGet(url string) <-chan serveAnswer {
	answer := make(chan serveAnswer, 1)
	go func() {
		client := &http.Client{Transport: &http.Transport{}}
		defer client.CloseIdleConnections()
		res, err := client.Get(url)
		if err != nil {
			answer <- serveAnswer{err: err}
			return
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		answer <- serveAnswer{string(body), err}
	}()
	return answer
}

func signalSelf(t *testing.T, s os.Signal) {
	t.Helper()
	p, err := os.FindProcess(os.Getpid())
	if err == nil {
		err = p.Signal(s)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func serveRegistry() *Registry {
	reg := snapshotDispatchRegistry(0)
	reg.Events[0].Publish = true
	return reg
}

// hookedLog calls hook with each message before Serve goes on.
type hookedLog struct {
	slog.Handler
	hook func(msg string)
}

func (l hookedLog) Enabled(context.Context, slog.Level) bool { return true }
func (l hookedLog) Handle(_ context.Context, r slog.Record) error {
	l.hook(r.Message)
	return nil
}

var errBrokenListener = errors.New("the listener broke")

// brokenListener fails at once.
type brokenListener struct {
	addr   net.Addr
	failed chan struct{}
}

func (l *brokenListener) Accept() (net.Conn, error) {
	close(l.failed)
	return nil, errBrokenListener
}
func (l *brokenListener) Close() error   { return nil }
func (l *brokenListener) Addr() net.Addr { return l.addr }

const serveChild = "LOOM_TEST_SERVE_CHILD"

// Serve is a service's main: it starts the runners, serves, and stops in
// order on a signal or at the end of its context.
func TestProductGapG69(t *testing.T) {
	if dir := os.Getenv(serveChild); dir != "" {
		serveUntilKilled(t, dir)
		return
	}
	e2e.ResourceStores(t, func(t *testing.T, store e2e.ResourceStore) {
		open := func(t *testing.T) *Client {
			t.Helper()
			c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: serveRegistry(), Generation: -1})
			if err := c.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			return c
		}
		stopped := func(t *testing.T, c *Client) {
			t.Helper()
			if n := c.work.running(); n != 0 {
				t.Errorf("%d workers are left", n)
			}
			if err := c.Start(t.Context(), time.Second); !errors.Is(err, ErrClosed) {
				t.Errorf("Start after Serve = %v, want ErrClosed", err)
			}
		}
		note := func() *plannedCmd {
			return &plannedCmd{CommandBase: CommandBase{Namespace: "acme", AggregateID: uuid.New()}, Note: "x"}
		}

		for _, by := range []string{"SIGTERM", "SIGINT", "context"} {
			t.Run("drains on "+by, func(t *testing.T) {
				c := open(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				during, last := note(), note()
				entered, proceed := make(chan struct{}), make(chan struct{})
				r := startServe(t, ctx, c, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(entered)
					<-proceed
					// The runners work on while the service drains.
					err := c.Dispatch(r.Context(), during)
					var head int64
					if err == nil {
						head, err = c.Head(r.Context())
					}
					if err == nil {
						err = c.AwaitProjection(r.Context(), "Notes", head)
					}
					// They have no time for this one before the request ends.
					if err == nil {
						err = c.Dispatch(r.Context(), last)
					}
					fmt.Fprintf(w, "done %v", err)
				}), ServeOptions{})
				answer := serveGet(r.url)
				<-entered
				switch by {
				case "SIGTERM":
					signalSelf(t, syscall.SIGTERM)
				case "SIGINT":
					signalSelf(t, os.Interrupt)
				default:
					cancel()
				}
				r.refused(t)
				select {
				case err := <-r.end:
					t.Fatalf("Serve returned during a request: %v", err)
				default:
				}
				close(proceed)
				if got := <-answer; got.err != nil || got.body != "done <nil>" {
					t.Errorf("the request in progress got %q, %v", got.body, got.err)
				}
				if err := r.wait(t); err != nil {
					t.Fatal(err)
				}
				stopped(t, c)
				records := r.logged(t, serveListening, serveDraining, serveStopped)
				if records[0]["address"] != r.addr.String() || records[1]["limit"] != float64(30*time.Second) {
					t.Errorf("logged %v", records)
				}

				next := open(t)
				for _, cmd := range []*plannedCmd{during, last} {
					if n := countResource(t, next, `SELECT count(*) FROM loom_entities WHERE id=$1`, cmd.AggregateID); n != 1 {
						t.Errorf("%d rows of a change dispatched while draining, want 1", n)
					}
				}
				if depth, _, err := next.OutboxDepth(t.Context()); err != nil || depth != 0 {
					t.Errorf("%d events are not published, %v", depth, err)
				}
			})
		}

		t.Run("closes a request past the limit", func(t *testing.T) {
			c := open(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered, ended := make(chan struct{}), make(chan int, 1)
			r := startServe(t, ctx, c, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(entered)
				<-r.Context().Done()
				time.Sleep(20 * time.Millisecond) // it still uses the client
				ended <- c.work.running()
			}), ServeOptions{DrainLimit: 200 * time.Millisecond})
			answer := serveGet(r.url)
			<-entered
			began := time.Now()
			cancel()
			if err := r.wait(t); err != nil {
				t.Fatal(err)
			}
			if took := time.Since(began); took < 200*time.Millisecond {
				t.Errorf("the request had %s", took)
			}
			if got := <-answer; got.err == nil {
				t.Errorf("the request was answered %q", got.body)
			}
			select {
			case n := <-ended:
				if n == 0 {
					t.Error("the runners had stopped before the request ended")
				}
			default:
				t.Error("Serve did not wait for the handler to return")
			}
			stopped(t, c)
			if records := r.logged(t, serveListening, serveDraining, serveForced, serveStopped); records[2]["requests"] != 1.0 {
				t.Errorf("logged %v", records[2])
			}
		})

		t.Run("a taken port", func(t *testing.T) {
			taken, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer taken.Close()
			c := open(t)
			var log serveLog
			err = Serve(t.Context(), c, http.NotFoundHandler(), ServeOptions{
				Addr: taken.Addr().String(), Logger: log.logger(),
				OnListen: func(net.Addr) { t.Error("OnListen was called") },
			})
			if !errors.Is(err, syscall.EADDRINUSE) {
				t.Errorf("Serve = %v, want the address in use", err)
			}
			if !c.started.Load() {
				t.Error("the runners were not started before the listener")
			}
			stopped(t, c)
			if got, _ := log.stages(t); !slices.Equal(got, []string{serveStopped}) {
				t.Errorf("logged %q", got)
			}
		})

		t.Run("a listener that fails", func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			c := open(t)
			r := startServe(t, t.Context(), c, http.NotFoundHandler(), ServeOptions{Listener: listener})
			if r.addr != listener.Addr() {
				t.Errorf("served on %s", r.addr)
			}
			listener.Close()
			if err := r.wait(t); !errors.Is(err, net.ErrClosed) {
				t.Errorf("Serve = %v, want the listener's error", err)
			}
			stopped(t, c)
			r.logged(t, serveListening, serveDraining, "ERROR stopped")
		})

		// Both are ready when Serve looks: the failure is not lost.
		t.Run("a listener that fails as the service stops", func(t *testing.T) {
			for range 6 {
				c := open(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				listener := &brokenListener{addr: &net.TCPAddr{}, failed: make(chan struct{})}
				err := Serve(ctx, c, http.NotFoundHandler(), ServeOptions{Listener: listener, OnListen: func(net.Addr) {
					<-listener.failed
					time.Sleep(20 * time.Millisecond)
					cancel()
				}})
				if !errors.Is(err, errBrokenListener) {
					t.Fatalf("Serve = %v, want the listener's error", err)
				}
				stopped(t, c)
			}
		})

		t.Run("connections that a handler took over", func(t *testing.T) {
			for _, tt := range []struct {
				returns bool // the handler, with the connection left open
				limit   time.Duration
			}{
				{false, 200 * time.Millisecond},
				{true, 200 * time.Millisecond},
				{false, -1},
				{true, -1},
			} {
				c := open(t)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				r := startServe(t, ctx, c, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					conn, _, err := http.NewResponseController(w).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					fmt.Fprint(conn, "x")
					if r.URL.Path == "/closes" {
						conn.Close()
					} else if !tt.returns {
						_, _ = conn.Read(make([]byte, 1)) // until it is closed
					}
				}), ServeOptions{DrainLimit: tt.limit})
				dial := func(path string) net.Conn {
					t.Helper()
					conn, err := net.Dial("tcp", r.addr.String())
					if err != nil {
						t.Fatal(err)
					}
					_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
					fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: x\r\n\r\n", path)
					if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
						t.Fatal(err)
					}
					return conn
				}
				defer dial("/closes").Close()
				conn := dial("/")
				defer conn.Close()
				cancel()
				if err := r.wait(t); err != nil {
					t.Fatal(err)
				}
				if _, err := conn.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
					t.Errorf("%+v: the connection was left open: %v", tt, err)
				}
				stopped(t, c)
				r.logged(t, serveListening, serveDraining, serveForced, serveStopped)
			}

			// One taken over just as the others are closed.
			var late hijackedConns
			late.close()
			ours, theirs := net.Pipe()
			defer theirs.Close()
			late.note(ours, http.StateHijacked)
			_ = theirs.SetDeadline(time.Now().Add(time.Second))
			if _, err := theirs.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
				t.Errorf("a connection taken over late was left open: %v", err)
			}
		})

		t.Run("returns only when the runners have stopped", func(t *testing.T) {
			c := open(t)
			ticking, finish := make(chan struct{}), make(chan struct{})
			var once sync.Once
			if err := c.Every("work", time.Hour, func(ctx context.Context) error {
				once.Do(func() { close(ticking) })
				<-finish // it does not heed its context
				return ctx.Err()
			}); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r := startServe(t, ctx, c, http.NotFoundHandler(), ServeOptions{})
			<-ticking
			cancel()
			select {
			case err := <-r.end:
				t.Fatalf("Serve returned during a tick: %v", err)
			case <-time.After(300 * time.Millisecond):
			}
			close(finish)
			if err := r.wait(t); err != nil {
				t.Fatal(err)
			}
			stopped(t, c)
		})

		// The projection stalls on every change, so that Serve's answer tells
		// which changes it waited for.
		t.Run("a change that cannot be delivered", func(t *testing.T) {
			stalling := func(t *testing.T, service string) *Client {
				t.Helper()
				reg := serveRegistry()
				reg.Service = service
				reg.Aggregates[0].NewState = func() AggregateState { return &retentionAggState{} }
				reg.Aggregates[0].Commands[0].Handle = func(context.Context, AggregateState, Command) ([]any, error) {
					return []any{&onlineNote{Bad: true}}, nil
				}
				c := openResourceTest(t, Config{DB: store.DB, SQLitePath: store.SQLitePath, Registry: reg, Generation: -1})
				if err := c.Migrate(t.Context()); err != nil {
					t.Fatal(err)
				}
				return c
			}
			undelivered := func(t *testing.T, err error) {
				t.Helper()
				if err == nil || !strings.Contains(err.Error(), "projection:Notes has events to handle") {
					t.Errorf("Serve = %v, want what is not delivered", err)
				}
			}

			// A stall from before the stop does not hold it up.
			c := stalling(t, "stalled-before")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r := startServe(t, ctx, c, http.NotFoundHandler(), ServeOptions{DeliverLimit: 300 * time.Millisecond})
			if err := c.Dispatch(t.Context(), note()); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, "the reader", 10*time.Second, func() bool { return c.fan.headSeq() > 0 })
			cancel()
			if err := r.wait(t); err != nil {
				t.Error(err)
			}
			stopped(t, c)

			// By a request in progress, after the listener has closed.
			c = stalling(t, "stalled-draining")
			ctx, cancel = context.WithCancel(t.Context())
			defer cancel()
			entered, proceed := make(chan struct{}), make(chan struct{})
			r = startServe(t, ctx, c, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(entered)
				<-proceed
				fmt.Fprint(w, c.Dispatch(r.Context(), note()))
			}), ServeOptions{DeliverLimit: 300 * time.Millisecond})
			answer := serveGet(r.url)
			<-entered
			cancel()
			r.refused(t)
			close(proceed)
			if got := <-answer; got.err != nil || got.body != "<nil>" {
				t.Errorf("the request got %q, %v", got.body, got.err)
			}
			undelivered(t, r.wait(t))
			stopped(t, c)

			// At the very moment that draining begins.
			c = stalling(t, "stalled-at-once")
			ctx, cancel = context.WithCancel(t.Context())
			defer cancel()
			var err error
			log := slog.New(hookedLog{slog.DiscardHandler, func(msg string) {
				if msg == "draining" {
					err = c.Dispatch(t.Context(), note())
					// Even if the reader has it before the drain goes on.
					waitUntil(t, "the reader", 10*time.Second, func() bool { return c.fan.headSeq() > 0 })
				}
			}})
			undelivered(t, Serve(ctx, c, http.NotFoundHandler(), ServeOptions{
				Addr: "127.0.0.1:0", Poll: 10 * time.Millisecond, DeliverLimit: 300 * time.Millisecond, Logger: log,
				OnListen: func(net.Addr) { cancel() },
			}))
			if err != nil {
				t.Error(err)
			}
			stopped(t, c)
		})

		t.Run("never serves without runners", func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			c := open(t)
			if err := c.Close(t.Context()); err != nil {
				t.Fatal(err)
			}
			opts := ServeOptions{Listener: listener, OnListen: func(net.Addr) { t.Error("OnListen was called") }}
			if err := Serve(t.Context(), c, http.NotFoundHandler(), opts); !errors.Is(err, ErrClosed) {
				t.Errorf("Serve = %v, want ErrClosed", err)
			}
			if _, err := listener.Accept(); !errors.Is(err, net.ErrClosed) {
				t.Errorf("the listener was left open: %v", err)
			}
			// Asked to stop before it began, it has nothing to report.
			c = open(t)
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			opts.Listener = nil
			if err := Serve(ctx, c, http.NotFoundHandler(), opts); err != nil {
				t.Errorf("Serve with an ended context = %v", err)
			}
			stopped(t, c)
			c = open(t)
			if err := Serve(t.Context(), c, nil, opts); err == nil {
				t.Error("Serve took a nil handler")
			}
			stopped(t, c)
		})

		t.Run("signals left to the caller", func(t *testing.T) {
			signals := make(chan os.Signal, 1)
			signal.Notify(signals, syscall.SIGTERM)
			defer signal.Stop(signals)
			c := open(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			r := startServe(t, ctx, c, http.NotFoundHandler(), ServeOptions{IgnoreSignals: true})
			signalSelf(t, syscall.SIGTERM)
			<-signals
			select {
			case err := <-r.end:
				t.Fatalf("Serve returned at the caller's signal: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			r.logged(t, serveListening)
			cancel()
			if err := r.wait(t); err != nil {
				t.Fatal(err)
			}
		})

		// A subscription outlasts it: the timeout is for reading the request.
		t.Run("a request longer than the read timeout", func(t *testing.T) {
			c := open(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			const limit = 200 * time.Millisecond
			r := startServe(t, ctx, c, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, err := io.Copy(io.Discard, r.Body)
				if err == nil {
					select {
					case <-r.Context().Done():
						err = r.Context().Err()
					case <-time.After(2 * limit):
					}
				}
				fmt.Fprintf(w, "done %v", err)
			}), ServeOptions{ReadTimeout: limit})
			if got := <-serveGet(r.url); got.err != nil || got.body != "done <nil>" {
				t.Errorf("GET got %q, %v", got.body, got.err)
			}
			res, err := http.Post(r.url, "text/plain", strings.NewReader("body"))
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil || string(body) != "done <nil>" {
				t.Errorf("POST got %q, %v", body, err)
			}
			// A body that does not arrive is still cut off.
			conn, err := net.Dial("tcp", r.addr.String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
			fmt.Fprint(conn, "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 9\r\n\r\nhalf")
			if got, err := io.ReadAll(conn); err != nil || !strings.Contains(string(got), "i/o timeout") {
				t.Errorf("half a body got %q, %v", got, err)
			}
			cancel()
			if err := r.wait(t); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("a second signal", func(t *testing.T) {
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestProductGapG69$")
		cmd.Env = append(os.Environ(), serveChild+"="+t.TempDir())
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() { _ = cmd.Process.Kill() }()
		lines := json.NewDecoder(out)
		next := func(want string) map[string]any {
			t.Helper()
			var line map[string]any
			if err := lines.Decode(&line); err != nil || line["msg"] != want {
				t.Fatalf("the service said %v, %v, want %s; %s", line, err, want, stderr.String())
			}
			return line
		}
		answer := serveGet("http://" + next("listening")["address"].(string))
		next("in progress")
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		next("draining")
		began := time.Now()
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		if rest, err := io.ReadAll(io.MultiReader(lines.Buffered(), out)); err != nil || len(bytes.TrimSpace(rest)) != 0 {
			t.Errorf("after the second signal the service said %q, %v", rest, err)
		}
		_ = cmd.Wait()
		if code := cmd.ProcessState.ExitCode(); code != 128+int(syscall.SIGTERM) {
			t.Errorf("exit status %d, want %d", code, 128+int(syscall.SIGTERM))
		}
		if took := time.Since(began); took > 10*time.Second {
			t.Errorf("the process took %s to end", took)
		}
		if got := <-answer; got.err == nil {
			t.Errorf("the request was answered %q", got.body)
		}
	})
}

// serveUntilKilled is a service with a request that does not end.
func serveUntilKilled(t *testing.T, dir string) {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	c, err := New(Config{SQLitePath: filepath.Join(dir, "loom.db"), Registry: serveRegistry(), Generation: -1})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	err = Serve(t.Context(), c, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		log.Info("in progress")
		<-r.Context().Done()
	}), ServeOptions{Addr: "127.0.0.1:0", DrainLimit: time.Minute, Logger: log})
	t.Fatalf("Serve returned: %v", err)
}
