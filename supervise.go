package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
)

// Supervision: a @loop aggregate that declares `@supervised_by(Parent,
// field)` is a child of the Parent instance whose id its state holds.
// When a child is parked (its looks failed past the limit), reaches its
// end (LookDone) or is told a wait ran out, the runner leaves a
// ChildNote on its parent's row and brings the parent's look to within
// LoopSoon. The parent's look is told its live children (Looking.
// Children) and the notes since its last look (Looking.ChildNotes, each
// retained until a successful look). It can issue ordinary commands or
// restart a child with RestartChild. A parent that fails its own looks is parked and
// told to its own supervisor the same way: escalation is failing.

// ParentDef is a child aggregate's supervisor: the parent aggregate, and
// how its id is read from the child's state (a uuid.UUID field, or a
// pointer to one; nil or the zero uuid for none).
type ParentDef struct {
	Aggregate string
	ID        func(AggregateState) any
}

// ChildRef names an aggregate instance in a namespace.
type ChildRef struct {
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
}

// Child is how a live child stands, as its parent's look is told.
type Child struct {
	ChildRef
	// Version is the version of its loop that the child began with.
	Version   int              `json:"version"`
	Failures  int              `json:"failures"`
	LastError string           `json:"last_error,omitempty"`
	Failure   *WorkflowFailure `json:"failure,omitempty"`
	RetryAt   *time.Time       `json:"retry_at,omitempty"`
	Parked    bool             `json:"parked"`
	Waits     []Wait           `json:"waits,omitempty"`
}

// What a ChildNote says happened.
const (
	ChildParked      = "parked"
	ChildDone        = "done"
	ChildWaitExpired = "wait expired"
)

// ChildNote is something that happened to a child since its parent's
// last look: it was parked, it reached its end, or a wait of its ran
// out.
type ChildNote struct {
	ChildRef
	What      string           `json:"what"`
	Wait      string           `json:"wait,omitempty"`
	LastError string           `json:"last_error,omitempty"`
	Failure   *WorkflowFailure `json:"failure,omitempty"`
	At        time.Time        `json:"at"`
}

// RestartChild queues a restart of an existing child in the parent's
// namespace. A successful parent turn commits the restart with its
// settlement. The child is unparked and due at once, with its other
// waits intact. A child that is held because no handler fits its version stays
// held (NoWorkflowHandler). Outside a look RestartChild does nothing.
func RestartChild(ctx context.Context, child ChildRef) {
	if s, ok := ctx.Value(lookSaidKey{}).(*lookSaid); ok {
		s.restarts = append(s.restarts, child)
	}
}

// uuidOf reads a parent id from a state field: a uuid.UUID, a pointer to
// one, or anything else as no parent.
func uuidOf(v any) uuid.UUID {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return uuid.Nil
		}
		rv = rv.Elem()
	}
	if id, ok := rv.Interface().(uuid.UUID); ok {
		return id
	}
	return uuid.Nil
}

// supervises reports whether any aggregate of the registry declares
// aggregate as its supervisor.
func (c *Client) supervises(aggregate string) bool {
	for _, a := range c.reg.Aggregates {
		if a.Parent != nil && a.Parent.Aggregate == aggregate {
			return true
		}
	}
	return false
}

// childrenOf reads the live children of a parent instance.
func (c *Client) childrenOf(ctx context.Context, aggregate, namespace string, id uuid.UUID) ([]Child, error) {
	rows, err := c.db.Query(ctx, `
		SELECT aggregate_type, aggregate_id, failures, last_error, parked, waits, workflow_failure, workflow_retry_at, definition_version
		FROM loom_loop_due
		WHERE service=$1 AND namespace=$2 AND parent_type=$3 AND parent_id=$4
		ORDER BY aggregate_type, aggregate_id`,
		c.reg.Service, namespace, aggregate, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Child
	for rows.Next() {
		var (
			ch             Child
			waits, failure []byte
			version        *int
		)
		if err := rows.Scan(&ch.Aggregate, &ch.ID, &ch.Failures, &ch.LastError, &ch.Parked, &waits, &failure, &ch.RetryAt, &version); err != nil {
			return nil, err
		}
		if len(failure) > 0 {
			if err := json.Unmarshal(failure, &ch.Failure); err != nil {
				return nil, err
			}
		}
		ch.Namespace, ch.Version = namespace, versionOf(version)
		_ = json.Unmarshal(waits, &ch.Waits)
		out = append(out, ch)
	}
	return out, rows.Err()
}

// Older SQLite builds appended JSON arrays as text (e.g. [][{...}]).
// Decode each complete array, without replacing delimiters inside strings.
// The next successful append or settlement writes a single array again.
func decodeChildNotes(raw []byte) ([]ChildNote, error) {
	var notes []ChildNote
	if err := json.Unmarshal(raw, &notes); err == nil {
		return notes, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	notes = nil
	for {
		var part []ChildNote
		err := dec.Decode(&part)
		if err == io.EOF {
			return notes, nil
		}
		if err != nil {
			return nil, fmt.Errorf("loom: decode pending child notes: %w", err)
		}
		notes = append(notes, part...)
	}
}

type handoffBusy struct {
	target ChildRef
	cause  error
}

func (e *handoffBusy) Error() string {
	return fmt.Sprintf("loom: workflow handoff row busy: %v", e.cause)
}
func (e *handoffBusy) Unwrap() error { return e.cause }

func asHandoffBusy(err error) *handoffBusy {
	var busy *handoffBusy
	_ = errors.As(err, &busy)
	return busy
}

func handoffError(target ChildRef, err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "55P03" || pgErr.Code == "40P01") {
		return &handoffBusy{target: target, cause: err}
	}
	return err
}

// noteParent leaves notes on a parent's row and brings its look to
// within LoopSoon, in the transaction settling the child. A parent
// with no row is given one, due at once.
func (c *Client) noteParent(ctx context.Context, tx Tx, parent ChildRef, notes []ChildNote) error {
	if len(notes) == 0 || parent.ID == uuid.Nil {
		return nil
	}
	appendNotes := `loom_loop_due.child_notes || EXCLUDED.child_notes`
	if c.pool == nil {
		// SQLite has one writer. Merge under the settlement transaction,
		// including legacy adjacent arrays that json_each cannot read.
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT child_notes FROM loom_loop_due
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
			c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID).Scan(&raw)
		if err == nil {
			prior, err := decodeChildNotes(raw)
			if err != nil {
				return err
			}
			notes = append(prior, notes...)
		} else if !errors.Is(err, ErrNoRows) {
			return err
		}
		appendNotes = `EXCLUDED.child_notes`
	} else {
		// A dispatch can hold the parent and then need this child. Bound
		// the reverse lock wait, including a concurrently inserted parent.
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '100ms'`); err != nil {
			return err
		}
	}
	raw, err := json.Marshal(notes)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO loom_loop_due (service, aggregate_type, namespace, aggregate_id, next_look, event_at, outside_at, child_notes, event_version, outside_version, definition_version)
		VALUES ($1,$2,$3,$4, clock_timestamp(), clock_timestamp(), clock_timestamp(), $5, 1, 1, `+c.newLoopVersionSQL(parent.Aggregate, "$7")+`)
		ON CONFLICT (service, aggregate_type, namespace, aggregate_id) DO UPDATE
		SET child_notes = `+appendNotes+`,
		    event_at = clock_timestamp(), outside_at = clock_timestamp(),
		    event_version = COALESCE(loom_loop_due.event_version, 1) + 1,
		    outside_version = COALESCE(loom_loop_due.outside_version, 1) + 1,
		    next_look = LEAST(loom_loop_due.next_look, clock_timestamp() + $6 * interval '1 microsecond')`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, raw, LoopSoon.Microseconds(), c.newLoopVersion(parent.Aggregate))
	return handoffError(parent, err)
}

// restartChildren starts again the children a parent's look asked to
// restart: only its own, each cleared, unparked and due at once.
func (c *Client) restartChildren(ctx context.Context, tx Tx, parent ChildRef, children []ChildRef) error {
	if c.pool != nil {
		// The child may hold its own row while trying to notify this parent.
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '100ms'`); err != nil {
			return err
		}
	}
	by := parent.Aggregate + "/" + parent.ID.String()
	const owned = `WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
			  AND parent_type=$5 AND parent_id=$6`
	seen := make(map[ChildRef]bool, len(children))
	for _, ch := range children {
		if ch.Namespace != parent.Namespace || ch == parent || seen[ch] {
			continue
		}
		seen[ch] = true
		args := []any{c.reg.Service, ch.Aggregate, ch.Namespace, ch.ID, parent.Aggregate, parent.ID}
		var raw, failureRaw, held []byte
		var parked bool
		err := tx.QueryRow(ctx, `SELECT waits, parked, workflow_failure, version_hold FROM loom_loop_due `+owned+` FOR UPDATE`, args...).Scan(&raw, &parked, &failureRaw, &held)
		if errors.Is(err, ErrNoRows) {
			continue
		}
		if err != nil {
			return handoffError(ch, err)
		}
		if hold, err := storedHold(held, parked, failureRaw); err != nil {
			return err
		} else if hold != nil {
			c.log.InfoContext(ctx, "child not restarted: "+ErrWorkflowHeld.Error(), "aggregate", ch.Aggregate, "namespace", ch.Namespace, "id", ch.ID, "parent", by)
			continue
		}
		var waits []Wait
		if err := json.Unmarshal(raw, &waits); err != nil {
			return err
		}
		raw, err = json.Marshal(withoutWait(waits, LoopParkedWait))
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			UPDATE loom_loop_due SET
				failures = 0, last_error = '', parked = false, leased_until = NULL,
				workflow_failure = NULL, workflow_retry_at = NULL,
				lease_worker = NULL, lease_worker_until = NULL,
				waits = $7, next_look = LEAST(next_look, clock_timestamp()),
				acting = 0, acting_sent = '',
				restarted_at = clock_timestamp(), restarted_by = $8
			`+owned, append(args, raw, by)...)
		if err != nil {
			return fmt.Errorf("loom: restart %s %s: %w", ch.Aggregate, ch.ID, handoffError(ch, err))
		}
	}
	return nil
}
