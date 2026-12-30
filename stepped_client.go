package loom

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// steppedCloseTimeout bounds each wait of a stepped client's close.
const steppedCloseTimeout = 30 * time.Second

// steppedClient is a client that a test polls: it runs the steps that Start's
// process and timer runners would, on its store and by the given clock, and
// only when it is told to.
type steppedClient struct {
	*Client
	pool  *pgxpool.Pool
	steps []func(context.Context) (int, error)

	closeMu sync.Mutex // held by close throughout
	closed  bool

	pollMu  sync.Mutex
	closing bool
	polls   map[uuid.UUID]context.CancelFunc // of the polls under way
}

func newSteppedClient(ctx context.Context, cfg Config, clock *faultschedule.Clock, last *faultschedule.Stepper) (*Client, *faultschedule.Stepper, error) {
	if len(cfg.ProcessConcurrency) > 0 {
		return nil, nil, errors.New("loomtest: a stepper reacts to one event at a time: leave Config.ProcessConcurrency unset")
	}
	owner := storeOwner(uuid.NewString())
	s := &steppedClient{polls: map[uuid.UUID]context.CancelFunc{}}
	var head int64
	var err error
	owner.do(ctx, func(ctx context.Context) {
		var store Storage
		pool := &steppedPool{owner: owner}
		if s.Client, s.pool, store, err = openWorkflowTestStore(cfg, clock, pool.configure); err != nil {
			return
		}
		s.stepped, s.owner = true, owner
		if s.pool != nil {
			pool.pool = s.pool
			store = pool
		}
		store = newSteppedStorage(store, s.owner)
		s.db = &workflowTestStorage{workflowTestSQL{store, clock, s.pool == nil}, store}
		head, err = s.open(ctx, last)
	})
	if s.Client == nil {
		return nil, nil, errors.Join(err, owner.join())
	}
	if err != nil {
		return nil, nil, errors.Join(err, s.close())
	}
	return s.Client, &faultschedule.Stepper{Head: head, Processes: s.stepProcesses, Timers: s.stepTimers, Close: s.close}, nil
}

// open does what Start does before it starts the runners. A process that has
// not saved a checkpoint since the first open starts where that one put it.
func (s *steppedClient) open(ctx context.Context, last *faultschedule.Stepper) (head int64, err error) {
	c := s.Client
	if err := c.refuseMultiInstanceSQLite(); err != nil {
		return 0, err
	}
	if last == nil {
		if err := c.Migrate(ctx); err != nil {
			return 0, err
		}
	}
	if err := c.checkFloor(ctx); err != nil {
		return 0, err
	}
	if last != nil {
		head = last.Head
	} else if head, err = c.maxLogSeq(ctx); err != nil {
		return 0, err
	}
	for _, p := range c.reg.Processes {
		local, _ := c.splitSubscriptions(p)
		if len(local) == 0 {
			continue
		}
		if err := c.seedProcessCheckpoint(ctx, p, head); err != nil {
			return 0, err
		}
		runner := "process:" + p.Name
		pos := c.track(newRunnerPos(runner, c.fan.register(runner, local)))
		s.steps = append(s.steps, c.processStep(p, local, pos))
	}
	c.mayClaim.Store(true)
	c.leader.Store(true) // no election: the caller sees to it that no other client reacts
	return head, nil
}

// enter counts a poll as the client's work, which close cancels and waits for.
func (s *steppedClient) enter(ctx context.Context) (context.Context, func(), error) {
	s.pollMu.Lock()
	defer s.pollMu.Unlock()
	if s.closing || !s.work.enter() {
		return nil, nil, ErrClosed
	}
	id := uuid.New()
	var cancel context.CancelFunc
	// Labelled, because a goroutine passes on the end of a context of the
	// caller's that is not one of package context's.
	s.owner.do(ctx, func(context.Context) { ctx, cancel = context.WithCancel(ctx) })
	s.polls[id] = cancel
	return ctx, func() {
		s.owner.do(ctx, func(context.Context) { cancel() })
		s.pollMu.Lock()
		delete(s.polls, id)
		s.pollMu.Unlock()
		s.work.leave()
	}, nil
}

// endPolls refuses new polls and cancels those under way. It does so itself,
// and not from a hook on the client's lifetime, which would run in a goroutine
// that nobody waits for.
func (s *steppedClient) endPolls() {
	s.pollMu.Lock()
	defer s.pollMu.Unlock()
	s.closing = true
	for _, cancel := range s.polls {
		cancel()
	}
}

// stepProcesses has each process take one step, in the registry's order, and
// saves the checkpoints. One that fails does not keep the others from theirs.
func (s *steppedClient) stepProcesses(ctx context.Context) (n int, err error) {
	ctx, leave, err := s.enter(ctx)
	if err != nil {
		return 0, err
	}
	defer leave()
	var errs []error
	for _, step := range s.steps {
		// There is no reader to fill the fan-out: with its head at the log's,
		// a process that is behind reads the log itself.
		head, err := s.maxLogSeq(ctx)
		if err != nil {
			return n, errors.Join(append(errs, err)...)
		}
		s.fan.setHead(head)
		read, err := step(ctx)
		n += read
		if err != nil {
			errs = append(errs, err)
		}
	}
	return n, errors.Join(append(errs, s.flushCheckpoints(ctx))...)
}

// stepTimers fires one batch of the timers that are due.
func (s *steppedClient) stepTimers(ctx context.Context, limit int) (int, error) {
	if limit <= 0 {
		return 0, errors.New("loomtest: timer poll limit must be positive")
	}
	ctx, leave, err := s.enter(ctx)
	if err != nil {
		return 0, err
	}
	defer leave()
	if err := s.ensureSchedules(ctx); err != nil {
		return 0, err
	}
	return s.fireDueTimers(ctx, limit)
}

// close ends the polls under way, then the store, and answers once none of
// their goroutines is left. After an error it can be called again.
func (s *steppedClient) close() error {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closed {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), steppedCloseTimeout)
	defer cancel()
	var err error
	s.owner.do(ctx, func(ctx context.Context) {
		s.endPolls()
		err = s.Client.Close(ctx)
	})
	if s.work.running() > 0 {
		return err // a poll has not ended: it still needs the store
	}
	if s.pool != nil {
		s.owner.do(ctx, func(context.Context) { s.pool.Close() })
	}
	if joined := s.owner.join(); joined != nil {
		return errors.Join(err, joined)
	}
	s.closed = true
	return err
}

// backgroundReader is the goroutine that pgx reads in when a write takes long.
const backgroundReader = "/bgreader.(*BGReader).bgRead"

// timerGoroutines are the functions that a timer, or the end of a context, runs
// in a goroutine without the store's label. None of them lasts, but nothing
// waits for them to return.
var timerGoroutines = []string{
	"context.WithDeadlineCause.func",
	"github.com/jackc/pgx/v5/pgconn.connectOne.func",
	"github.com/jackc/pgx/v5/pgconn/ctxwatch.(*ContextWatcher).Watch.func",
	"github.com/go-apis/loom.(*workers).bind.func",
	"modernc.org/sqlite.(*conn).retry.func",
}

// ending reports whether a record of the goroutine profile is of a goroutine
// that join waits for. One of timerGoroutines may be another client's: it does
// not last, so that is no matter. The background reader of another client
// does, in Read, and there a stepper's has the label.
func (o storeOwner) ending(record string) bool {
	if strings.Contains(record, string(o)) {
		return true
	}
	record = strings.TrimSpace(record)
	first := strings.Fields(record[strings.LastIndexByte(record, '\n')+1:])
	if len(first) < 3 {
		return false
	}
	if strings.Contains(first[2], backgroundReader) {
		return !strings.Contains(record, ").Read+")
	}
	return slices.ContainsFunc(timerGoroutines, func(f string) bool { return strings.HasPrefix(first[2], f) })
}

// join waits until none of the store's goroutines is left. The caller does not
// have the label. No timer is left that could start another: the store's calls
// have stopped theirs, and steppedPool keeps pgxpool from setting one.
func (o storeOwner) join() error {
	deadline := time.Now().Add(steppedCloseTimeout)
	for {
		var running bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&running, 1); err != nil {
			return err
		}
		if !slices.ContainsFunc(strings.Split(running.String(), "\n\n"), o.ending) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("loomtest: the store's goroutines are still running after %s", steppedCloseTimeout)
		}
		time.Sleep(time.Millisecond)
	}
}
