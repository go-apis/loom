package loom

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-apis/loom/internal/ledgerlaws"
	"github.com/jackc/pgx/v5"
	modernsqlite "modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// lawTurns lets the calls of a move send one statement at a time, and a number decides whose turn it is. So calls that overlap do so in the
// same way each time that a case runs. It stands below Loom, in the driver of either store, so Loom does what it always does.
type lawTurns struct {
	mu      sync.Mutex
	changed chan struct{} // has something in it once a task has stopped, waited or ended
	tasks   []*lawTask
	// ended counts the transactions and statements that have let go of their locks. Who waited for one may then go on.
	ended int
	// waiting is how many statements of the store wait for a lock. It is nil for SQLite, where a task says that itself.
	waiting func() (int, error)
}

// lawTask is a call that sends statements.
type lawTask struct {
	turns   *lawTurns
	process *lawProcess
	cut     ledgerlaws.Cut
	turn    chan struct{}
	// under the mutex of turns:
	at    lawTaskAt
	since int // the count of ended when it began to wait
	conns map[*pgx.Conn]bool

	sent  []string // the statements, without those that roll back
	isCut bool
	// lastCommit is which of these was the last commit so far
	lastCommit int
}

type lawTaskAt int

const (
	lawAsks  lawTaskAt = iota // it has a statement to send
	lawRuns                   // it had its turn, and has not stopped again
	lawWaits                  // the store has its statement, which waits for a lock
	lawBusy                   // SQLite has refused its statement, as another one writes
	lawOver
)

// lawProcess is a process that uses the store, and may die.
type lawProcess struct {
	dead bool // written in the turn of a task of it
	die  func()
}

type lawTaskKey struct{}

func lawTaskOf(ctx context.Context) *lawTask {
	t, _ := ctx.Value(lawTaskKey{}).(*lawTask)
	return t
}

var (
	errLawCut  = errors.New("the store failed here, as the case says")
	errLawDead = errors.New("the process is dead")
	errLawHung = errors.New("the calls wait for each other")
)

// lawLimit is only for a call that hangs. It is above the 15 s after which Loom gives up waiting for the lock of its log.
const lawLimit = 25 * time.Second

func newLawTurns(waiting func() (int, error)) *lawTurns {
	return &lawTurns{changed: make(chan struct{}, 1), waiting: waiting}
}

func (s *lawTurns) set(t *lawTask, at lawTaskAt) {
	s.mu.Lock()
	t.at, t.since = at, s.ended
	s.mu.Unlock()
	s.tell()
}

func (s *lawTurns) tell() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *lawTurns) letGo() {
	s.mu.Lock()
	s.ended++
	s.mu.Unlock()
}

// run makes the calls, each with a context of its own, and returns when all have ended. order decides who goes next.
func (s *lawTurns) run(ctx context.Context, order uint64, tasks []*lawTask, call func(context.Context, int)) error {
	r := rand.New(rand.NewPCG(order, 14))
	stays := []int{0, 5, 9}[r.IntN(3)] // of ten: how often the same one goes on
	s.mu.Lock()
	s.tasks = tasks
	for _, t := range tasks {
		t.turns, t.turn, t.at, t.conns = s, make(chan struct{}), lawAsks, map[*pgx.Conn]bool{}
	}
	s.mu.Unlock()
	for i, t := range tasks {
		go func() {
			defer s.set(t, lawOver)
			<-t.turn
			call(context.WithValue(ctx, lawTaskKey{}, t), i)
		}()
	}
	var last *lawTask
	for {
		if err := s.settle(); err != nil {
			return err
		}
		s.mu.Lock()
		var ready []*lawTask
		waits, over := false, 0
		for _, t := range tasks {
			switch {
			case t.at == lawAsks || t.at == lawBusy && t.since != s.ended:
				ready = append(ready, t)
			case t.at == lawOver:
				over++
			case t.at == lawWaits:
				waits = true
			}
		}
		s.mu.Unlock()
		if over == len(tasks) {
			return nil
		}
		if len(ready) == 0 {
			if !waits {
				return errLawHung
			}
			// PostgreSQL ends one of them after a second, if they wait for each other. All may also end, if their process was killed.
			if err := s.await("one of the calls that wait for each other", func() bool {
				return !slices.ContainsFunc(tasks, func(t *lawTask) bool { return t.at == lawWaits }) ||
					slices.ContainsFunc(tasks, func(t *lawTask) bool { return t.at != lawWaits && t.at != lawOver && t.at != lawBusy })
			}); err != nil {
				return errors.Join(errLawHung, err)
			}
			continue
		}
		next := ready[r.IntN(len(ready))]
		if r.IntN(10) < stays && slices.Contains(ready, last) {
			next = last
		}
		last = next
		s.set(next, lawRuns)
		next.turn <- struct{}{}
	}
}

func (s *lawTurns) await(what string, is func() bool) error {
	for until := time.Now().Add(lawLimit); ; {
		s.mu.Lock()
		done := is()
		s.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-s.changed:
		case <-time.After(time.Until(until)):
			return fmt.Errorf("still waiting for %s after %v", what, lawLimit)
		}
	}
}

// settle returns when each task has stopped, has ended, or waits for a lock that another one has.
func (s *lawTurns) settle() error {
	runs := func() (runs, waits int) {
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, t := range s.tasks {
			if t.at == lawWaits && t.since != s.ended {
				t.at = lawRuns // the lock may be free now
			}
			switch t.at {
			case lawRuns:
				runs++
			case lawWaits:
				waits++
			}
		}
		return runs, waits
	}
	pause := time.Millisecond
	for until := time.Now().Add(lawLimit); ; {
		if n, _ := runs(); n == 0 {
			return nil
		}
		// PostgreSQL tells nobody that a statement waits, so it has to be asked
		select {
		case <-s.changed:
			continue
		case <-time.After(pause):
			pause = min(2*pause, 20*time.Millisecond)
		}
		if time.Now().After(until) {
			return fmt.Errorf("a statement has not ended after %v: %s", lawLimit, s.last())
		}
		if s.waiting == nil {
			continue
		}
		locked, err := s.waiting()
		if err != nil {
			return err
		}
		if n, waits := runs(); n > 0 && locked == n+waits {
			s.mu.Lock()
			for _, t := range s.tasks {
				if t.at == lawRuns {
					t.at, t.since = lawWaits, s.ended
				}
			}
			s.mu.Unlock()
			return nil
		}
	}
}

func (s *lawTurns) last() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for i, t := range s.tasks {
		if t.at == lawRuns {
			out = append(out, fmt.Sprintf("call %d", i+1))
		}
	}
	return strings.Join(out, ", ")
}

// next stops until it is the turn of the task, and says whether it may send the statement.
func (t *lawTask) next(sql string) error {
	if t.process.dead {
		return errLawDead
	}
	t.turns.set(t, lawAsks)
	<-t.turn
	if t.process.dead {
		return errLawDead
	}
	t.sent = append(t.sent, strings.Join(strings.Fields(sql), " "))
	if t.cut.At != len(t.sent) {
		return nil
	}
	t.isCut = true
	if t.cut.How == "crash" {
		t.process.kill()
	}
	return errLawCut
}

func (p *lawProcess) kill() {
	if !p.dead {
		p.dead = true
		p.die()
	}
}

// committed is after a transaction has committed, in which nothing may be lost any more. A timer has commits of its own before that
// of what it dispatches: lost@30 is after the first commit that is the 30th statement or a later one.
func (t *lawTask) committed() {
	t.lastCommit = len(t.sent)
	if t.cut.How == "lost" && len(t.sent) >= t.cut.At && !t.process.dead {
		t.isCut = true
		t.process.kill()
	}
}

func lawRollsBack(sql string) bool {
	return len(sql) >= 8 && strings.EqualFold(sql[:8], "rollback")
}

// lawTracer stands before each statement of PostgreSQL.
type lawTracer struct {
	// end ends connections, and waits until the server has given up their transactions
	end func(...*pgx.Conn)
}

var (
	_ pgx.QueryTracer = (*lawTracer)(nil)
	_ pgx.BatchTracer = (*lawTracer)(nil)
)

func (l *lawTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	t := lawTaskOf(ctx)
	if t == nil || lawRollsBack(data.SQL) {
		return ctx
	}
	t.turns.mu.Lock()
	t.conns[conn] = true
	t.turns.mu.Unlock()
	if err := t.next(data.SQL); err != nil {
		l.end(conn) // so the statement fails, and the pool does not keep the connection
	}
	return ctx
}

func (l *lawTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	t := lawTaskOf(ctx)
	if t == nil {
		return
	}
	if status := conn.PgConn().TxStatus(); status == 'I' || conn.IsClosed() {
		t.turns.mu.Lock()
		delete(t.conns, conn)
		t.turns.ended++
		t.turns.mu.Unlock()
	}
	if data.Err == nil && data.CommandTag.String() == "COMMIT" {
		t.committed()
	}
}

func (l *lawTracer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	return l.TraceQueryStart(ctx, conn, pgx.TraceQueryStartData{SQL: fmt.Sprintf("a batch of %d: %s", data.Batch.Len(), data.Batch.QueuedQueries[0].SQL)})
}

func (l *lawTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (l *lawTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}

// lawConnector opens the connections of a SQLite file so that lawConn stands before each statement.
type lawConnector struct {
	driver driver.Driver
	dsn    string
}

func (c *lawConnector) Driver() driver.Driver { return c.driver }

func (c *lawConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	return &lawConn{lawSQLiteConn: conn.(lawSQLiteConn)}, nil
}

// lawSQLiteConn is what the driver's connection can do.
type lawSQLiteConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

type lawConn struct {
	lawSQLiteConn
	inTx bool
}

// send sends a statement once it is the turn of the task, and again after another one has ended if that was in its way.
func (c *lawConn) send(ctx context.Context, sql string, send func() error) error {
	t := lawTaskOf(ctx)
	if t == nil || lawRollsBack(sql) {
		return send()
	}
	if err := t.next(sql); err != nil {
		return err
	}
	for {
		err := send()
		var is *modernsqlite.Error
		if !errors.As(err, &is) || is.Code()&0xff != sqlite3.SQLITE_BUSY {
			if !c.inTx {
				t.turns.letGo()
			}
			return err
		}
		t.turns.set(t, lawBusy)
		<-t.turn
		if t.process.dead {
			return errLawDead
		}
	}
}

func (c *lawConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	var tx driver.Tx
	err := c.send(ctx, "begin", func() (err error) {
		tx, err = c.lawSQLiteConn.BeginTx(ctx, opts)
		return err
	})
	if err != nil {
		return nil, err
	}
	c.inTx = true
	return &lawTx{tx, c, ctx}, nil
}

func (c *lawConn) ExecContext(ctx context.Context, sql string, args []driver.NamedValue) (out driver.Result, err error) {
	err = c.send(ctx, sql, func() (err error) {
		out, err = c.lawSQLiteConn.ExecContext(ctx, sql, args)
		return err
	})
	return out, err
}

func (c *lawConn) QueryContext(ctx context.Context, sql string, args []driver.NamedValue) (out driver.Rows, err error) {
	err = c.send(ctx, sql, func() (err error) {
		out, err = c.lawSQLiteConn.QueryContext(ctx, sql, args)
		return err
	})
	return out, err
}

type lawTx struct {
	tx   driver.Tx
	conn *lawConn
	ctx  context.Context
}

func (x *lawTx) over() {
	x.conn.inTx = false
	if t := lawTaskOf(x.ctx); t != nil {
		t.turns.letGo()
	}
}

func (x *lawTx) Commit() error {
	defer x.over()
	t := lawTaskOf(x.ctx)
	if t == nil {
		return x.tx.Commit()
	}
	if err := t.next("commit"); err != nil {
		return errors.Join(err, x.tx.Rollback()) // database/sql does not roll it back
	}
	if err := x.tx.Commit(); err != nil {
		return err
	}
	t.committed()
	return nil
}

func (x *lawTx) Rollback() error {
	defer x.over()
	return x.tx.Rollback()
}
