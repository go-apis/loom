package loom

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Transaction is a transaction of the caller's own on the store, for work
// that must commit together with something the caller keeps: an import's
// progress row, say. Dispatch runs commands in it, Exec and Query run the
// caller's SQL, and all of it commits or rolls back as one.
//
// Nobody is told of an event before Commit: log followers, the relay and the
// batch runner are woken once it has succeeded, and after a Rollback never.
//
// From the first event it appends until it ends, the transaction holds the
// service's log lock, and on SQLite it is the store's one writer from the
// start. Every other dispatch waits for it, up to Config.LogLockWait, or on
// SQLite for the busy timeout. So keep it short, do not
// call out to anything from it, and use the Transaction rather than the
// Client for whatever happens before it ends. A Transaction serves one call
// at a time.
type Transaction struct {
	c      *Client
	tx     Tx
	parent *Transaction // the transaction a savepoint is in

	// what Commit has to announce
	appended, published, batched bool

	done bool
	// leave ends the client's count of the transaction (Client.enter), so
	// Close waits for its Commit or Rollback. A savepoint has none.
	leave func()
	// broken is the error of a Dispatch that could not be undone: the
	// transaction holds part of a unit of work and must not commit
	broken error
}

// Begin opens a transaction. End it with Commit or Rollback, which does
// nothing after a Commit and so can be deferred. ctx must last as long as
// the transaction: on SQLite its end rolls the transaction back. A closed
// client refuses it with ErrClosed, and Close waits for one that is open
// to end.
func (c *Client) Begin(ctx context.Context) (*Transaction, error) {
	if Planning(ctx) {
		return nil, errors.New("loom: Begin while planning: a plan runs nothing")
	}
	ctx, leave, err := c.enter(ctx, "transaction")
	if err != nil {
		return nil, err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		leave()
		return nil, err
	}
	return &Transaction{c: c, tx: tx, leave: leave}, nil
}

// end ends the count of a transaction that is over.
func (t *Transaction) end() {
	if t.leave != nil {
		t.leave()
		t.leave = nil
	}
}

type inTransactionKey struct{}

// inTransaction reports whether ctx's work is in a caller's Transaction. A
// row its earlier work wrote looks committed to the later: it is, to the
// savepoint around that work. So nothing read here may be cached as
// committed.
func inTransaction(ctx context.Context) bool {
	in, _ := ctx.Value(inTransactionKey{}).(bool)
	return in
}

// Dispatch is Client.Dispatch in the transaction: the same checks, handlers,
// policies and idempotency key. Aggregate and record commands are loaded and
// written together, up to 256 at a time, so the number of statements grows
// with the number of batches. Commands to one stream take effect one after
// another, each handled on a state of its own as the one before it left the
// stream, and a handler's reads show the commands before its own. The log
// has every event in the order of the commands. A stream takes statements of
// its own for a second command only if JSON does not carry its state.
//
// An error undoes this call alone, and the transaction goes on without it. A
// *ConflictError is returned and not retried as Client.Dispatch would: call
// Dispatch again to handle the commands on fresh state. After an error that
// ends the connection, such as a *LogLockError or the end of ctx, only
// Rollback is left.
func (t *Transaction) Dispatch(ctx context.Context, cmds ...Command) (err error) {
	if err := t.usable(); err != nil {
		return err
	}
	c := t.c
	ctx, names, end, err := c.startDispatch(ctx, cmds)
	if err != nil {
		return err
	}
	defer func() { end(err) }()

	sp, err := t.tx.Begin(ctx)
	if err != nil {
		return err
	}
	u, err := t.dispatch(ctx, sp, cmds)
	if err == nil {
		err = sp.Commit(ctx)
	}
	if err != nil {
		t.undo(ctx, sp, err)
		c.nameLogLockHolder(ctx, err, names)
		var conflict *ConflictError
		if errors.As(err, &conflict) {
			c.tel.count(ctx, c.tel.conflicts, 1)
		}
		return err
	}
	if u != nil {
		t.appended = true
		t.published = t.published || u.published
		t.batched = t.batched || u.batched
	}
	return nil
}

// dispatch runs cmds on sp. It returns no unit for a repeat of a dispatch
// that was made under the same idempotency key.
func (t *Transaction) dispatch(ctx context.Context, sp Tx, cmds []Command) (*unit, error) {
	meta := MetaFrom(ctx)
	if meta.CorrelationID == "" {
		meta.CorrelationID = uuid.NewString()
	}
	ctx = withTxReader(t.context(ctx), t.c, sp)
	run, err := t.c.claimIdempotency(ctx, sp, cmds)
	if err != nil || !run {
		return nil, err
	}
	u := &unit{c: t.c, tx: sp, meta: meta, grouped: true}
	return u, u.run(ctx, cmds)
}

func (t *Transaction) context(ctx context.Context) context.Context {
	return context.WithValue(ctx, inTransactionKey{}, true)
}

// undoWait bounds a rollback, which runs also when the caller's context has
// ended.
const undoWait = 5 * time.Second

func rollback(ctx context.Context, tx Tx) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoWait)
	defer cancel()
	return tx.Rollback(ctx)
}

// undo rolls sp back after cause.
func (t *Transaction) undo(ctx context.Context, sp Tx, cause error) {
	if err := rollback(ctx, sp); err != nil {
		t.broken = cause
	}
}

// usable is the error of a transaction that nothing more may run on.
func (t *Transaction) usable() error {
	if t.done {
		return errors.New("loom: the transaction has ended")
	}
	if t.broken != nil {
		return fmt.Errorf("loom: the transaction can only be rolled back, after: %w", t.broken)
	}
	return nil
}

// ran takes the error of a statement of the caller's. One that ctx cut short
// has ended the transaction: PostgreSQL's connection is closed, and SQLite
// rolls back, after which a statement would commit by itself.
func (t *Transaction) ran(ctx context.Context, err error) error {
	if err != nil && ctx.Err() != nil && t.broken == nil {
		t.broken = err
	}
	return err
}

// LoadMany is Client.LoadMany in the transaction, whose own writes it sees.
func (t *Transaction) LoadMany(ctx context.Context, aggregate, namespace string, ids []uuid.UUID) (map[uuid.UUID]LoadedState, error) {
	if err := t.usable(); err != nil {
		return nil, err
	}
	return t.c.loadMany(t.context(ctx), t.tx, aggregate, namespace, ids)
}

// Records is Client.Records in the transaction, whose own writes it sees.
func (t *Transaction) Records(ctx context.Context, record, namespace string, ids []uuid.UUID) (map[uuid.UUID]any, error) {
	if err := t.usable(); err != nil {
		return nil, err
	}
	return t.c.recordsByID(t.context(ctx), t.tx, record, namespace, ids)
}

// Exec runs the caller's SQL, written for PostgreSQL with $1 parameters. On
// SQLite the common forms are translated, as Loom's own are. On PostgreSQL
// a statement that fails leaves only Rollback: run one that may fail in a
// savepoint (Begin).
func (t *Transaction) Exec(ctx context.Context, sql string, args ...any) (CommandTag, error) {
	if err := t.usable(); err != nil {
		return nil, err
	}
	tag, err := t.tx.Exec(ctx, sql, args...)
	return tag, t.ran(ctx, err)
}

// Query is Exec for a statement that returns rows. Close them before the
// transaction is used again.
func (t *Transaction) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if err := t.usable(); err != nil {
		return nil, err
	}
	rows, err := t.tx.Query(ctx, sql, args...)
	return rows, t.ran(ctx, err)
}

// QueryRow is Query for one row. Scan answers ErrNoRows when there is none.
func (t *Transaction) QueryRow(ctx context.Context, sql string, args ...any) ScanRow {
	if err := t.usable(); err != nil {
		return transactionRow{t: t, err: err}
	}
	return transactionRow{t: t, ctx: ctx, row: t.tx.QueryRow(ctx, sql, args...)}
}

type transactionRow struct {
	t   *Transaction
	ctx context.Context
	row ScanRow
	err error
}

func (r transactionRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	return r.t.ran(r.ctx, r.row.Scan(dest...))
}

// Begin opens a savepoint: a transaction in this one, whose Rollback undoes
// only what was done on it and whose Commit leaves the rest to this one's.
// End it before this one is used again.
func (t *Transaction) Begin(ctx context.Context) (*Transaction, error) {
	if err := t.usable(); err != nil {
		return nil, err
	}
	sp, err := t.tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &Transaction{c: t.c, tx: sp, parent: t}, nil
}

// Commit commits the transaction, then wakes those who follow the log. A
// savepoint's leaves the wake to the transaction it is in.
func (t *Transaction) Commit(ctx context.Context) error {
	if err := t.usable(); err != nil {
		_ = t.Rollback(ctx)
		return err
	}
	if err := t.tx.Commit(ctx); err != nil {
		return err
	}
	t.done = true
	defer t.end()
	if p := t.parent; p != nil {
		p.appended = p.appended || t.appended
		p.published = p.published || t.published
		p.batched = p.batched || t.batched
		return nil
	}
	if t.appended {
		t.c.announce(t.published, t.batched)
	}
	return nil
}

// Rollback undoes everything done on the transaction and wakes nobody.
func (t *Transaction) Rollback(ctx context.Context) error {
	if t.done {
		return nil
	}
	t.done = true
	defer t.end()
	err := rollback(ctx, t.tx)
	if err != nil && t.parent != nil && t.parent.broken == nil {
		t.parent.broken = fmt.Errorf("savepoint rollback: %w", err)
	}
	return err
}
