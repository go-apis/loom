package loom

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// An approval is a wait on a person's yes or no. It belongs to one
// instance of a @loop aggregate and says four things: what is asked,
// who may answer (approval_answer.go), the deadline, and what happens at the
// deadline if nobody has answered. It is kept as a record
// (loom_approvals), so a product can list what is waiting on whom, and
// as a wait on its instance, so the loop is called when it is settled:
//
//   - answered in time (Client.AnswerApproval, or
//     Client.AnswerApprovalWith beside commands), by someone who
//     may: the record says who, yes or no, and why, and the instance is
//     looked at at once;
//   - not answered by the deadline: the record takes its declared
//     deadline action — approved, rejected or expired, by "deadline" —
//     and the instance is looked at, told the wait has expired;
//   - withdrawn before either (WithdrawApproval in a look,
//     Client.WithdrawApproval outside one), because the question no longer
//     stands: the record says who withdrew it and why.
//
// Each way the look reads how it came out with LookingAt(ctx).Approval
// and decides the next step. A look asks with AskApproval; code outside
// a look uses Client.AskApproval.

// Approval is what is asked, of whom, and until when.
type Approval struct {
	// Name is unique among its instance's approvals.
	Name string `json:"name"`
	// What says what is being approved, for whoever is asked.
	What string `json:"what"`
	// Role is the role that may answer. It may be left out when Command is
	// set; when both are, the answerer must satisfy both.
	Role string `json:"role"`
	// Deadline is when the approval stops waiting for an answer.
	Deadline time.Time `json:"deadline"`
	// AtDeadline is what an unanswered approval becomes: one of the
	// AtDeadline constants.
	AtDeadline string `json:"at_deadline"`
	// Command names a command of the asking aggregate whose @role and
	// @allow say who may answer: the answerer must hold one of its roles,
	// and one of its rules must hold for them, its Own pairs compared with
	// the asking instance's stored state. They are read when the answer
	// comes, and a grant is always needed: access to every namespace, or an
	// open gateway mount, is not one.
	Command string `json:"command,omitempty"`
	// Transports keeps answers to those that come over one of these: the
	// Transport constants, or names of your own (WithTransport). Empty
	// takes any.
	Transports []string `json:"transports,omitempty"`
	// NoGateway refuses answers that come through a gateway, by GraphQL or
	// MCP.
	NoGateway bool `json:"no_gateway,omitempty"`
}

// What an approval nobody answered becomes at its deadline
// (Approval.AtDeadline).
const (
	AtDeadlineApprove = "approve"
	AtDeadlineReject  = "reject"
	AtDeadlineExpire  = "expire"
)

// How an approval stands (ApprovalRecord.Status).
const (
	ApprovalOpen      = "open"
	ApprovalApproved  = "approved"
	ApprovalRejected  = "rejected"
	ApprovalExpired   = "expired"
	ApprovalWithdrawn = "withdrawn"
)

// ApprovalByDeadline is who answered an approval that took its deadline
// action (ApprovalRecord.AnsweredBy).
const ApprovalByDeadline = "deadline"

// ApprovalByLook is who withdrew an approval that its instance's look
// withdrew (ApprovalRecord.AnsweredBy).
const ApprovalByLook = "look"

// ApprovalRecord is an approval and how it stands.
type ApprovalRecord struct {
	Approval
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
	Status    string    `json:"status"`
	// AnsweredBy is the actor who answered or withdrew it, "deadline" or
	// "look". Reason and AnsweredAt are of that answer or withdrawal.
	AnsweredBy string `json:"answered_by,omitempty"`
	Reason     string `json:"reason,omitempty"`
	// Evidence is the answer's reference to what it rests on, if it gave
	// one (ApprovalAnswer.Evidence).
	Evidence   string     `json:"evidence,omitempty"`
	AskedAt    time.Time  `json:"asked_at"`
	AnsweredAt *time.Time `json:"answered_at,omitempty"`
}

// Settled reports whether the approval has been answered, has taken its
// deadline action or was withdrawn.
func (r ApprovalRecord) Settled() bool { return r.Status != ApprovalOpen }

// ErrNotYourApproval is an answer from someone who does not hold the
// approval's role, or does not satisfy its command's rules.
var ErrNotYourApproval = errors.New("loom: this approval is not yours to answer")

// Why else an approval cannot be answered or withdrawn. An error matches at
// most one of these and ErrNotYourApproval, and a failure of the store none.
var (
	// ErrApprovalMissing is an approval that was never asked for.
	ErrApprovalMissing = errors.New("loom: there is no such approval")
	// ErrApprovalSettled is an approval answered or withdrawn already.
	ErrApprovalSettled = errors.New("loom: this approval is settled")
	// ErrApprovalExpired is an approval nobody answered by its deadline,
	// whether or not it has taken its deadline action yet, and whichever
	// that is.
	ErrApprovalExpired = errors.New("loom: this approval is past its deadline")
)

func (a Approval) check() error {
	switch {
	case a.Name == "":
		return errors.New("loom: an approval needs a name")
	case a.What == "":
		return fmt.Errorf("loom: approval %q does not say what is asked", a.Name)
	case a.Role == "" && a.Command == "":
		return fmt.Errorf("loom: approval %q names no role or command: say who may answer", a.Name)
	case a.Deadline.IsZero():
		return fmt.Errorf("loom: approval %q has no deadline", a.Name)
	}
	if err := a.checkTransports(); err != nil {
		return err
	}
	switch a.AtDeadline {
	case AtDeadlineApprove, AtDeadlineReject, AtDeadlineExpire:
		return nil
	}
	return fmt.Errorf("loom: approval %q: at the deadline it is approve, reject or expire, not %q", a.Name, a.AtDeadline)
}

// approvalWait is the name of the wait an approval keeps on its instance.
func approvalWait(name string) string { return "approval:" + name }

func (a Approval) wait() Wait {
	owner := "role:" + a.Role
	if a.Role == "" {
		owner = "command:" + a.Command
	}
	return Wait{Name: approvalWait(a.Name), Owner: owner, Deadline: a.Deadline.UTC()}
}

// AskApproval asks for an approval for the instance being looked at. An
// approval of the same name that is still open is replaced; one already
// settled is asked afresh. It is an error outside a look the runtime is
// making, and for an approval that leaves out what, who, when or what
// happens at the deadline, or whose Command declares no @role or @allow.
func AskApproval(ctx context.Context, a Approval) error {
	s, ok := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok {
		return errors.New("loom: AskApproval outside a look: use Client.AskApproval")
	}
	if err := a.check(); err != nil {
		return err
	}
	if _, err := a.command(s.aggregate); err != nil {
		return err
	}
	a.Deadline, a.Transports = a.Deadline.UTC(), slices.Clone(a.Transports)
	s.withdrawn = slices.DeleteFunc(s.withdrawn, func(r ApprovalRecord) bool { return r.Name == a.Name })
	s.approvals = append(s.approvals, a)
	s.waits = append(s.waits, a.wait())
	return nil
}

// WithdrawApproval withdraws an approval that the instance being looked at
// has open: its question no longer stands, for the reason given, which is
// required. When the look is settled the record becomes ApprovalWithdrawn,
// by ApprovalByLook, and its wait ends with it. LookDone may be said in the
// same look. An answer or a new request that arrives while the look runs
// stands instead, and the next look reads it. A look that fails withdraws
// nothing.
//
// It is an error outside a look the runtime is making, and for an approval
// the look was not told is open (Looking.Approval). Of an AskApproval and a
// WithdrawApproval of one name in a look, the last stands.
func WithdrawApproval(ctx context.Context, name, reason string) error {
	s, ok := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok {
		return errors.New("loom: WithdrawApproval outside a look: use Client.WithdrawApproval")
	}
	told := LookingAt(ctx)
	rec, ok := told.Approval(name)
	if !ok {
		return fmt.Errorf("%w: %s %s has no approval %q", ErrApprovalMissing, told.Aggregate, told.ID, name)
	}
	rec, err := rec.Withdraw(ApprovalByLook, reason, told.At)
	if err != nil {
		return err
	}
	s.approvals = slices.DeleteFunc(s.approvals, func(a Approval) bool { return a.Name == name })
	s.waits = slices.DeleteFunc(s.waits, func(w Wait) bool { return w.Name == approvalWait(name) })
	s.withdrawn = slices.DeleteFunc(s.withdrawn, func(r ApprovalRecord) bool { return r.Name == name })
	s.withdrawn = append(s.withdrawn, rec)
	return nil
}

// Approval is the instance's approval of that name as the look finds
// it, if there is one: open, or settled with who answered and why.
func (l Looking) Approval(name string) (ApprovalRecord, bool) {
	for _, a := range l.Approvals {
		if a.Name == name {
			return a, true
		}
	}
	return ApprovalRecord{}, false
}

// AskApproval asks for an approval for an instance of a @loop
// aggregate, from outside a look.
func (c *Client) AskApproval(ctx context.Context, aggregate, namespace string, id uuid.UUID, a Approval) error {
	ctx, leave, err := c.enter(ctx, "ask approval")
	if err != nil {
		return err
	}
	defer leave()
	if err := a.check(); err != nil {
		return err
	}
	if c.looping(aggregate) == nil {
		return fmt.Errorf("loom: %s declares no @loop: an approval belongs to a loop", aggregate)
	}
	if _, err := a.command(c.reg.aggregateDef(aggregate)); err != nil {
		return err
	}
	a.Deadline = a.Deadline.UTC()
	if err := c.keepVersionFloor(ctx); err != nil {
		return err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := c.writeApproval(ctx, tx, aggregate, namespace, id, a, nil); err != nil {
		return err
	}
	if err := c.changeWaitsTx(ctx, tx, aggregate, namespace, id, true, func(s LoopState) (LoopState, bool) { return s.Waited(a.wait()), false }); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// An external request deliberately replaces its predecessor. A look may
// replace only the exact version it read, never a newer answer or request.
func (c *Client) writeApproval(ctx context.Context, q dbConn, aggregate, namespace string, id uuid.UUID, a Approval, told *Looking) (bool, error) {
	var prior ApprovalRecord
	if told != nil {
		prior, _ = told.Approval(a.Name)
	}
	tag, err := q.Exec(ctx, `
		INSERT INTO loom_approvals (service, aggregate_type, namespace, aggregate_id, name, what, role, deadline, at_deadline, command, transports, no_gateway)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$13,$14,$15)
		ON CONFLICT (service, aggregate_type, namespace, aggregate_id, name) DO UPDATE
		SET what = EXCLUDED.what, role = EXCLUDED.role, deadline = EXCLUDED.deadline, at_deadline = EXCLUDED.at_deadline,
		    command = EXCLUDED.command, transports = EXCLUDED.transports, no_gateway = EXCLUDED.no_gateway,
		    status = 'open', answered_by = '', reason = '', evidence = '', asked_at = now(), answered_at = NULL
		WHERE $10 OR (loom_approvals.status=$11 AND loom_approvals.asked_at=$12)`,
		c.reg.Service, aggregate, namespace, id, a.Name, a.What, a.Role, a.Deadline, a.AtDeadline, told == nil, prior.Status, prior.AskedAt,
		a.Command, strings.Join(a.Transports, ","), a.NoGateway)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() != 0, nil
}

// writeWithdrawn records a look's withdrawal of the approval it was told
// of. withdrawn is false when that one was answered or asked afresh since.
func (c *Client) writeWithdrawn(ctx context.Context, q dbConn, aggregate, namespace string, id uuid.UUID, r ApprovalRecord) (withdrawn bool, err error) {
	tag, err := q.Exec(ctx, `
		UPDATE loom_approvals SET status=$6, answered_by=$7, reason=$8, answered_at=$9
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5
		  AND status = 'open' AND deadline=$10 AND asked_at=$11`,
		c.reg.Service, aggregate, namespace, id, r.Name, r.Status, r.AnsweredBy, r.Reason, *r.AnsweredAt, r.Deadline, r.AskedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() != 0, nil
}

// ApprovalAnswer is a yes or a no.
type ApprovalAnswer struct {
	Approve bool
	// Reason says why; optional for a yes, and worth giving for a no.
	Reason string
	// Evidence refers to what the answer rests on: a URL, or the id of a
	// report or a file. It is optional, and Loom keeps it as it is given,
	// without space around it.
	Evidence string
	// Roles is the roles the answerer holds. The approval's role must
	// be among them, and one of its command's.
	Roles []string
	// Attrs is what the answerer is, as the @allow rules of the approval's
	// command compare it.
	Attrs map[string]string
	// Lists is the lists of values the answerer holds, by namespace and
	// then by name, for the same rules (Grants.Lists).
	Lists map[string]map[string][]string
	// Transport is what the answer came over; empty is TransportClient.
	// Client.AnswerApproval takes its context's instead when that has one
	// (WithTransport), as every request to a gateway does.
	Transport string
	// AskedAt, when set, is the ApprovalRecord.AskedAt of the request
	// answered: if it has been asked afresh since, the answer is refused.
	AskedAt time.Time

	// match tests the asking instance's state where there is a database to
	// ask for related rows; nil tests the state alone (Where.Match).
	match func(doc map[string]any, w Where) (bool, error)
}

// AnswerApproval answers an open approval. The answerer (the context's
// Metadata.Actor) must hold the approval's role and satisfy its command's
// rules (ErrNotYourApproval), by the Roles, Attrs and Lists given, and the answer
// must come over a transport it takes (ErrApprovalTransport). An
// approval that is not there (ErrApprovalMissing), already settled
// (ErrApprovalSettled), or past its deadline (ErrApprovalExpired) is
// refused: the deadline's action stands. On an answer the approval's
// wait ends and its instance is looked at at once.
func (c *Client) AnswerApproval(ctx context.Context, aggregate, namespace string, id uuid.UUID, name string, answer ApprovalAnswer) (*ApprovalRecord, error) {
	return c.settleApproval(ctx, aggregate, namespace, id, name, c.answering(ctx, aggregate, namespace, id, answer))
}

// AnswerApprovalWith is AnswerApproval in one transaction with commands,
// which run as Client.Dispatch runs them, with its checks, policies and
// retries. The answer, its evidence, the end of the approval's wait and what
// the commands did are committed together. If the answer is refused or a
// command fails, none of it is, and an approval that was open still is.
//
// The commands run once the answer has been accepted, whether it is a yes or
// a no: give those that belong to this answer. Under an idempotency key
// (WithIdempotencyKey) a repeat of an answer that was committed runs nothing
// and returns the approval as that answer left it.
func (c *Client) AnswerApprovalWith(ctx context.Context, aggregate, namespace string, id uuid.UUID, name string, answer ApprovalAnswer, cmds ...Command) (*ApprovalRecord, error) {
	ctx, leave, err := c.enter(ctx, "answer approval")
	if err != nil {
		return nil, err
	}
	defer leave()
	settle := c.answering(ctx, aggregate, namespace, id, answer)
	var (
		rec      *ApprovalRecord
		replayed bool
	)
	// The approval's row is locked before the log and the loop's row after
	// it, as a look's settlement and every dispatch do.
	err = c.dispatch(ctx, func(ctx context.Context, tx Tx) (err error) {
		key, _ := ctx.Value(idempotencyKey{}).(*idempotency)
		if replayed = key != nil && key.replayed && len(cmds) > 0; replayed {
			rec, err = c.answeredBefore(ctx, tx, aggregate, namespace, id, name, answer)
			return err
		}
		rec, err = c.recordSettled(ctx, tx, aggregate, namespace, id, name, settle)
		return err
	}, func(ctx context.Context, tx Tx) error {
		if replayed {
			return nil
		}
		return c.releaseApproval(ctx, tx, aggregate, namespace, id, name)
	}, cmds...)
	if err != nil {
		return nil, err
	}
	return rec, nil
}

// answeredBefore is the approval that a repeat of answer, under an
// idempotency key already used, finds answered so. Any other is an error: the
// key's commands were committed without this answer.
func (c *Client) answeredBefore(ctx context.Context, tx Tx, aggregate, namespace string, id uuid.UUID, name string, answer ApprovalAnswer) (*ApprovalRecord, error) {
	rec, err := c.approval(ctx, tx, aggregate, namespace, id, name, false)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, noApproval(aggregate, id, name)
	}
	status := ApprovalRejected
	if answer.Approve {
		status = ApprovalApproved
	}
	switch {
	case !rec.Settled():
		return nil, fmt.Errorf("loom: approval %q is open, but its answer's idempotency key is used already: answer under another", name)
	case rec.Status != status || rec.AnsweredBy != MetaFrom(ctx).Actor ||
		rec.Reason != strings.TrimSpace(answer.Reason) || rec.Evidence != strings.TrimSpace(answer.Evidence) ||
		!answer.AskedAt.IsZero() && !answer.AskedAt.Equal(rec.AskedAt):
		return nil, fmt.Errorf("%w: approval %q is %s already, by %s", ErrApprovalSettled, name, rec.Status, rec.AnsweredBy)
	}
	return rec, nil
}

// answering is how settleApproval settles an approval with answer.
func (c *Client) answering(ctx context.Context, aggregate, namespace string, id uuid.UUID, answer ApprovalAnswer) settleApprovalFunc {
	if t := transportFrom(ctx); t != "" {
		answer.Transport = t
	}
	agg := c.reg.aggregateDef(aggregate)
	return func(ctx context.Context, tx Tx, rec ApprovalRecord, at time.Time) (ApprovalRecord, error) {
		var state AggregateState
		if def, err := rec.command(agg); err == nil && def != nil && slices.ContainsFunc(def.Allow, Rule.RowRules) {
			stored, version, err := c.loadState(ctx, tx, agg, namespace, id)
			if err != nil {
				return rec, err
			}
			if version > 0 {
				state = stored
			}
		}
		answer.match = func(doc map[string]any, w Where) (bool, error) {
			ok, err := c.matchRows(ctx, tx, aggregate, []map[string]any{doc}, []Where{w})
			return err == nil && ok[0], err
		}
		return rec.AnswerOn(agg, state, MetaFrom(ctx).Actor, answer, at)
	}
}

// WithdrawApproval withdraws an open approval from outside a look: its
// question no longer stands, for the reason given, which is required. The
// record becomes ApprovalWithdrawn, by the context's Metadata.Actor. In
// the same transaction the approval's wait ends and its instance is made
// due at once. An approval that is not there, already settled, or past its
// deadline is refused, with the errors AnswerApproval gives, so of an answer
// and a withdrawal one succeeds. No
// role is checked: callers authorize who may withdraw.
func (c *Client) WithdrawApproval(ctx context.Context, aggregate, namespace string, id uuid.UUID, name, reason string) (*ApprovalRecord, error) {
	return c.settleApproval(ctx, aggregate, namespace, id, name, func(ctx context.Context, _ Tx, rec ApprovalRecord, at time.Time) (ApprovalRecord, error) {
		return rec.Withdraw(MetaFrom(ctx).Actor, reason, at)
	})
}

// settleApprovalFunc is how an open approval stands once it is settled at a
// time, or why it cannot be.
type settleApprovalFunc func(ctx context.Context, tx Tx, rec ApprovalRecord, at time.Time) (ApprovalRecord, error)

// settleApproval settles an open approval from outside a look, as settle
// says, under its row's lock, and tells its loop.
func (c *Client) settleApproval(ctx context.Context, aggregate, namespace string, id uuid.UUID, name string, settle settleApprovalFunc) (*ApprovalRecord, error) {
	ctx, leave, err := c.enter(ctx, "answer approval")
	if err != nil {
		return nil, err
	}
	defer leave()
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	rec, err := c.recordSettled(ctx, tx, aggregate, namespace, id, name, settle)
	if err != nil {
		return nil, err
	}
	if err := c.releaseApproval(ctx, tx, aggregate, namespace, id, name); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return rec, nil
}

func noApproval(aggregate string, id uuid.UUID, name string) error {
	return fmt.Errorf("%w: %s %s has no approval %q", ErrApprovalMissing, aggregate, id, name)
}

// recordSettled locks an approval's row and writes it as settle says.
func (c *Client) recordSettled(ctx context.Context, tx Tx, aggregate, namespace string, id uuid.UUID, name string, settle settleApprovalFunc) (*ApprovalRecord, error) {
	rec, err := c.approval(ctx, tx, aggregate, namespace, id, name, true)
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, noApproval(aggregate, id, name)
	}
	var now time.Time
	if c.pool == nil {
		var err error
		if now, err = sqliteNow(ctx, tx); err != nil {
			return nil, err
		}
	} else if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return nil, err
	}
	settled, err := settle(ctx, tx, *rec, now)
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE loom_approvals SET status=$6, answered_by=$7, reason=$8, answered_at=$9, evidence=$10
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5`,
		c.reg.Service, aggregate, namespace, id, name, settled.Status, settled.AnsweredBy, settled.Reason, now, settled.Evidence); err != nil {
		return nil, err
	}
	return &settled, nil
}

// releaseApproval ends the wait of an approval that was settled. An answer or
// a withdrawal is news for the loop: it looks now.
func (c *Client) releaseApproval(ctx context.Context, tx Tx, aggregate, namespace string, id uuid.UUID, name string) error {
	if err := c.noteLoopAnswer(ctx, tx, aggregate, namespace, id); err != nil {
		return err
	}
	return c.endWaitTx(ctx, tx, aggregate, namespace, id, approvalWait(name))
}

// settleAtDeadline gives each approval whose wait has expired its
// declared deadline action, if it is still open.
func (c *Client) settleAtDeadline(ctx context.Context, aggregate, namespace string, id uuid.UUID, at time.Time, expired []Wait) error {
	for _, w := range expired {
		name, ok := approvalOfWait(w.Name)
		if !ok {
			continue
		}
		rec, err := c.approval(ctx, c.db, aggregate, namespace, id, name, false)
		if err != nil {
			return err
		}
		if rec == nil {
			continue
		}
		settled, changed := rec.PastDeadline(at)
		if !changed {
			continue
		}
		// an answer that landed since the read stands
		if _, err := c.db.Exec(ctx, `
			UPDATE loom_approvals SET status=$6, answered_by=$7, answered_at=$8
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5
			  AND status = 'open' AND deadline=$9 AND asked_at=$10 AND at_deadline=$11`,
			c.reg.Service, aggregate, namespace, id, name, settled.Status, settled.AnsweredBy, at, rec.Deadline, rec.AskedAt, rec.AtDeadline); err != nil {
			return err
		}
	}
	return nil
}

const approvalColumns = `aggregate_type, namespace, aggregate_id, name, what, role, deadline, at_deadline, status, answered_by, reason, asked_at, answered_at, command, transports, no_gateway, evidence`

func scanApproval(row ScanRow) (*ApprovalRecord, error) {
	var r ApprovalRecord
	var transports string
	err := row.Scan(&r.Aggregate, &r.Namespace, &r.ID, &r.Name, &r.What, &r.Role, &r.Deadline, &r.AtDeadline, &r.Status, &r.AnsweredBy, &r.Reason, &r.AskedAt, &r.AnsweredAt, &r.Command, &transports, &r.NoGateway, &r.Evidence)
	if errors.Is(err, ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if transports != "" {
		r.Transports = strings.Split(transports, ",")
	}
	return &r, nil
}

func (c *Client) approval(ctx context.Context, q querier, aggregate, namespace string, id uuid.UUID, name string, lock bool) (*ApprovalRecord, error) {
	sql := `SELECT ` + approvalColumns + ` FROM loom_approvals
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5`
	if lock {
		sql += ` FOR UPDATE`
	}
	return scanApproval(q.QueryRow(ctx, sql, c.reg.Service, aggregate, namespace, id, name))
}

// Approval reads one approval of an instance; nil when it has none of
// that name. It checks no caller: VisibleApproval does.
func (c *Client) Approval(ctx context.Context, aggregate, namespace string, id uuid.UUID, name string) (*ApprovalRecord, error) {
	return c.approval(ctx, c.db, aggregate, namespace, id, name, false)
}

// ApprovalVisibility reports whether the caller on ctx may see an approval.
// An error stops the read.
type ApprovalVisibility func(ctx context.Context, r ApprovalRecord) (bool, error)

// VisibleApproval is Approval for a caller who may not see them all: nil when
// there is none of that name, and when visible says no, so the caller cannot
// tell the two apart. Give Approvals the same visible (ApprovalQuery.Visible)
// and both show the same approvals. A nil visible shows any.
func (c *Client) VisibleApproval(ctx context.Context, aggregate, namespace string, id uuid.UUID, name string, visible ApprovalVisibility) (*ApprovalRecord, error) {
	rec, err := c.Approval(ctx, aggregate, namespace, id, name)
	if err != nil || rec == nil || visible == nil {
		return rec, err
	}
	if ok, err := visible(ctx, *rec); err != nil || !ok {
		return nil, err
	}
	return rec, nil
}

// ApprovalQuery says which approvals to list.
type ApprovalQuery struct {
	// Namespace is required.
	Namespace string
	// Status keeps one status; empty keeps the open ones.
	Status string
	// Role keeps the approvals one role may answer; empty keeps all.
	Role string
	// Aggregate and ID keep one aggregate type's, or one instance's.
	Aggregate string
	ID        uuid.UUID
	// Visible keeps the approvals it says yes to; nil keeps all. Limit
	// counts only those, so a page never tells of an approval left out.
	// It is asked of each approval in turn until the page is full: when few
	// are visible, that can be every approval the other fields keep.
	Visible ApprovalVisibility
	Limit   int
	// After reads the page past an approval: the last of the previous page
	// of this same query. Nil reads the first page.
	After *ApprovalRecord
}

// approvalScan is how many approvals a list reads at a time once its first
// read has not filled the page.
const approvalScan = 1000

// Approvals lists approvals, those whose deadline is nearest first: what
// is waiting on whom.
func (c *Client) Approvals(ctx context.Context, q ApprovalQuery) ([]ApprovalRecord, error) {
	if q.Namespace == "" {
		return nil, errors.New("loom: approvals are listed for a namespace")
	}
	if q.Status == "" {
		q.Status = ApprovalOpen
	}
	if q.Limit <= 0 || q.Limit > 1000 {
		q.Limit = 100
	}
	if q.Visible == nil {
		return c.approvalPage(ctx, q)
	}
	out, limit := []ApprovalRecord{}, q.Limit
	for {
		recs, err := c.approvalPage(ctx, q)
		if err != nil {
			return nil, err
		}
		for _, r := range recs {
			ok, err := q.Visible(ctx, r)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			if out = append(out, r); len(out) == limit {
				return out, nil
			}
		}
		if len(recs) < q.Limit {
			return out, nil
		}
		q.After, q.Limit = &recs[len(recs)-1], approvalScan
	}
}

// approvalPage reads one page of a query with its defaults set, whoever may
// see it. The rows are closed when it returns, so Visible may read the store.
func (c *Client) approvalPage(ctx context.Context, q ApprovalQuery) ([]ApprovalRecord, error) {
	args := []any{c.reg.Service, q.Namespace, q.Status, q.Role, q.Aggregate, nullUUID(q.ID), q.Limit}
	after := ""
	if q.After != nil {
		after = ` AND (deadline, aggregate_id, name, aggregate_type) > ($8, $9, $10, $11)`
		args = append(args, q.After.Deadline, q.After.ID, q.After.Name, q.After.Aggregate)
	}
	rows, err := c.db.Query(ctx, `
		SELECT `+approvalColumns+` FROM loom_approvals
		WHERE service=$1 AND namespace=$2 AND status=$3
		  AND ($4 = '' OR role = $4) AND ($5 = '' OR aggregate_type = $5)
		  AND ($6::uuid IS NULL OR aggregate_id = $6)`+after+`
		ORDER BY deadline, aggregate_id, name, aggregate_type
		LIMIT $7`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ApprovalRecord{}
	for rows.Next() {
		r, err := scanApproval(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *r)
	}
	return out, rows.Err()
}

func nullUUID(id uuid.UUID) *uuid.UUID {
	if id == uuid.Nil {
		return nil
	}
	return &id
}

// approvalsOf is every approval of one instance, for its look.
func (c *Client) approvalsOf(ctx context.Context, aggregate, namespace string, id uuid.UUID) ([]ApprovalRecord, error) {
	rows, err := c.db.Query(ctx, `
		SELECT `+approvalColumns+` FROM loom_approvals
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
		ORDER BY name`,
		c.reg.Service, aggregate, namespace, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ApprovalRecord
	for rows.Next() {
		r, err := scanApproval(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *r)
	}
	return out, rows.Err()
}
