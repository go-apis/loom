package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
)

// A workflow that no handler fits (ADR 0022). An instance keeps the version it
// began with. A build that carries no look of that version, or has no such loop
// any more, runs no other look on it: it holds the instance, which is a
// classified park (workflow_failure.go) that an older Loom respects as well.
//
//   - What is on the row stays there: its input, its waits and its children's
//     notes are for the first look after the hold. Only the failure state is
//     set aside, in version_hold.
//   - EndWait and RestartChild do not end a hold. A build that carries the
//     version does (checkVersionHolds): when it takes over, which is when it
//     starts or becomes the newest again, for holdWindow after that, and, if it
//     declares any version, once a minute.
//   - A build that a newer one has taken over from may be anywhere in a batch of
//     looks. It holds nothing more: the statement that holds asks for a live newer
//     generation (newerAlive). What that statement could not see yet is a hold
//     that commits just after the takeover, and the server ends its transaction
//     if it stalls for holdStall. So it is there before holdWindow is over.
//   - An older Loom knows no version_hold, and can clear the park and look. So
//     a hold stands only while the park that belongs to it does (heldBy).

const (
	// NoWorkflowHandler is the WorkflowFailure.Code of an instance held because
	// no look of the build fits its version.
	NoWorkflowHandler = "no_workflow_handler"
	// ResolveVersion is the LoopAction.Kind of such an instance.
	ResolveVersion = "resolve_version"
)

const (
	// holdStall is how long a transaction that holds may do nothing before
	// PostgreSQL ends it. So a build that stalls before its commit cannot commit
	// the hold long after a newer one took over.
	holdStall = 10 * time.Second
	// holdWindow is how long after it took over a build goes on to look for what
	// the older one held meanwhile, every holdAgain. It is far more than
	// holdStall and the one statement before it.
	holdWindow = 30 * time.Second
	holdAgain  = 5 * time.Second
)

// errHoldSuperseded is holdLook's answer when a newer generation is alive: the
// instance, and the rest of the batch, are that one's.
var errHoldSuperseded = errors.New("loom: a newer generation has taken over: the workflow is not held")

// ErrWorkflowHeld is EndWait's refusal to resume an instance that no handler
// of the newest build fits. Deploy a build that carries its version: that
// releases it.
var ErrWorkflowHeld = errors.New("loom: workflow is held until a build carries its version")

// WorkflowHold is why no look of the newest build fits an instance.
type WorkflowHold struct {
	Since time.Time `json:"since"`
	// Version is the instance's.
	Version int `json:"version"`
	// Carries are the versions of the loop that the holding build has. It is
	// empty if the build has no such loop.
	Carries []int  `json:"carries"`
	Remedy  string `json:"remedy"`
}

// versionHold is what loom_loop_due.version_hold keeps.
type versionHold struct {
	Since   time.Time  `json:"since"`
	Carries []int      `json:"carries"` // of the build that holds it
	Before  holdBefore `json:"before"`
}

// holdBefore is the failure state that a release puts back.
type holdBefore struct {
	Failures  int              `json:"failures,omitempty"`
	LastError string           `json:"last_error,omitempty"`
	Failure   *WorkflowFailure `json:"failure,omitempty"`
	RetryAt   *time.Time       `json:"retry_at,omitempty"`
	Parked    bool             `json:"parked,omitempty"`
	Wait      *Wait            `json:"wait,omitempty"` // the LoopParkedWait
}

// heldBy answers the hold that stands on a row, or nil.
func heldBy(raw []byte, parked bool, failure *WorkflowFailure) (*versionHold, error) {
	if len(raw) == 0 || !parked || failure == nil || failure.Code != NoWorkflowHandler {
		return nil, nil
	}
	var hold versionHold
	if err := json.Unmarshal(raw, &hold); err != nil {
		return nil, fmt.Errorf("loom: invalid workflow hold: %w", err)
	}
	return &hold, nil
}

// storedHold is heldBy for a row whose failure is not decoded.
func storedHold(raw []byte, parked bool, failureRaw []byte) (*versionHold, error) {
	if len(raw) == 0 || len(failureRaw) == 0 {
		return nil, nil
	}
	var failure *WorkflowFailure
	if err := json.Unmarshal(failureRaw, &failure); err != nil {
		return nil, err
	}
	return heldBy(raw, parked, failure)
}

// noHandler is the failure of an instance at version that no look fits, given
// the versions that the build carries. Its text is the same for all of them.
func noHandler(aggregate string, version int, carries []int) *WorkflowFailure {
	has := fmt.Sprintf("this build has no loop of %s", aggregate)
	if len(carries) > 0 {
		has = fmt.Sprintf("this build carries %s at %v", aggregate, carries)
	}
	return &WorkflowFailure{
		Class: FailureDependency, Code: NoWorkflowHandler, Owner: LoopParkedOwner,
		Remedy: fmt.Sprintf("%s: deploy a build that carries version %d, or migrate the instance", has, version),
	}
}

// carriedLooks are the versions of a loop that this build has a look of.
func (c *Client) carriedLooks(aggregate string) []int {
	def := c.looping(aggregate)
	if def == nil {
		return []int{}
	}
	carries := []int{def.currentVersion()}
	for v, look := range def.Looks {
		if look != nil && !slices.Contains(carries, v) {
			carries = append(carries, v)
		}
	}
	slices.Sort(carries)
	return carries
}

// holdsRemovedLoops reports whether this build may hold the instances of a loop
// that it does not have. Without a generation on PostgreSQL a newer build may
// have the loop, and nothing says which of the two is the newer.
func (c *Client) holdsRemovedLoops() bool { return c.pool == nil || c.gen.n > 0 }

// newerAlive is an SQL condition: an instance of a newer generation is alive, by
// the store's clock and the rule of runInstances. $1 is the service. It is for a
// build that has a generation: without one, none is newer.
func (c *Client) newerAlive() string {
	alive := max(c.beatFreshFor, instanceAlive(0))
	return fmt.Sprintf(`EXISTS (SELECT 1 FROM loom_instances
		WHERE service=$1 AND generation > %d AND seen_at > clock_timestamp() - %d * interval '1 millisecond')`, c.gen.n, alive.Milliseconds())
}

// holdLook holds a claimed instance. It consumes nothing: what is recorded on
// the row is told to the first look after the hold. If a newer generation is
// alive it holds nothing, gives the claim back, and answers errHoldSuperseded.
func (c *Client) holdLook(ctx context.Context, l dueLook, start time.Time) (err error) {
	defer func() {
		if busy := asHandoffBusy(err); busy != nil {
			err = c.deferHandoff(ctx, l, busy)
		}
	}()
	version := versionOf(l.version)
	carries := c.carriedLooks(l.aggregate)
	failure := noHandler(l.aggregate, version, carries)
	parent, known := c.parentOf(ctx, l)

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var (
		before                  holdBefore
		waitsRaw, prior, holdAt []byte
		parentType              *string
		parentID                *uuid.UUID
	)
	limit := `''`
	if c.pool != nil {
		limit = fmt.Sprintf(`set_config('idle_in_transaction_session_timeout', '%d', true)`, holdStall.Milliseconds())
	}
	var stall string // the limit as it is set
	err = tx.QueryRow(ctx, `
		SELECT waits, failures, last_error, parked, workflow_failure, workflow_retry_at, parent_type, parent_id, version_hold, `+limit+` FROM loom_loop_due
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND leased_until=$5
		FOR UPDATE`,
		c.reg.Service, l.aggregate, l.namespace, l.id, l.leaseTo).
		Scan(&waitsRaw, &before.Failures, &before.LastError, &before.Parked, &prior, &before.RetryAt, &parentType, &parentID, &holdAt, &stall)
	if errors.Is(err, ErrNoRows) {
		return nil // another runner has it
	}
	if err != nil {
		return err
	}
	var waits []Wait
	if err := json.Unmarshal(waitsRaw, &waits); err != nil {
		return fmt.Errorf("loom: invalid workflow wait metadata: %w", err)
	}
	if len(prior) > 0 {
		if err := json.Unmarshal(prior, &before.Failure); err != nil {
			return err
		}
	}
	if i := slices.IndexFunc(waits, func(w Wait) bool { return w.Name == LoopParkedWait }); i >= 0 {
		before.Wait = &waits[i]
	}
	hold := versionHold{Since: start, Before: before}
	// An older Loom cleared the park of a hold. It goes on as it was, and has
	// been told and recorded already.
	again := len(holdAt) > 0
	if again {
		hold = versionHold{}
		if err := json.Unmarshal(holdAt, &hold); err != nil {
			return fmt.Errorf("loom: invalid workflow hold: %w", err)
		}
	}
	hold.Carries = carries
	if !known && parentType != nil && parentID != nil {
		parent = &ChildRef{Aggregate: *parentType, Namespace: l.namespace, ID: *parentID}
	}
	if !again {
		if parent != nil {
			note := ChildNote{ChildRef: ChildRef{l.aggregate, l.namespace, l.id}, What: ChildParked, LastError: failure.Error(), Failure: failure, At: start}
			if err := c.noteParent(ctx, tx, *parent, []ChildNote{note}); err != nil {
				return err
			}
		}
		if err := c.auditVersion(ctx, tx, "hold", loopInstance{l.aggregate, l.namespace, l.id}, version, nil, failure.Remedy, start); err != nil {
			return err
		}
	}
	if err := c.holdOpenOperations(ctx, tx, loopInstance{l.aggregate, l.namespace, l.id}, version, start); err != nil {
		return err
	}
	review := start.Add(LoopParkFor).UTC()
	waits = append(withoutWait(waits, LoopParkedWait), Wait{Name: LoopParkedWait, Owner: failure.Owner, Deadline: review})
	if waitsRaw, err = json.Marshal(waits); err != nil {
		return err
	}
	failureRaw, err := workflowFailureJSON(failure)
	if err != nil {
		return err
	}
	holdRaw, err := json.Marshal(hold)
	if err != nil {
		return err
	}
	parentType, parentID = nil, nil
	if parent != nil {
		parentType, parentID = &parent.Aggregate, &parent.ID
	}
	// failures stays what it was: no look was made, so none has failed. Only the
	// commit follows this statement, so a newer build that it does not see begins
	// its holdWindow after it.
	generations, unlessNewer := c.pool != nil && c.gen.n > 0, ``
	if generations {
		unlessNewer = ` AND NOT ` + c.newerAlive()
	}
	tag, err := tx.Exec(ctx, `
		UPDATE loom_loop_due SET parked=true, workflow_failure=$5, workflow_retry_at=NULL, last_error=$6, waits=$7, version_hold=$8, next_look=$9,
		       parent_type=coalesce($10, parent_type), parent_id=coalesce($11, parent_id),
		       leased_until=NULL, lease_worker=NULL, lease_worker_until=NULL, handoff_contention=NULL
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
		AND leased_until >= clock_timestamp()`+unlessNewer,
		c.reg.Service, l.aggregate, l.namespace, l.id, failureRaw, failure.Error(), waitsRaw, holdRaw, review, parentType, parentID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		if !generations {
			return nil // the lease ran out
		}
		var newer bool
		if err := tx.QueryRow(ctx, `SELECT `+c.newerAlive(), c.reg.Service).Scan(&newer); err != nil || !newer {
			return err
		}
		if err := tx.Rollback(ctx); err != nil {
			return err
		}
		c.releaseLooks([]dueLook{l})
		return errHoldSuperseded
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.log.WarnContext(ctx, "workflow held: no handler of this build fits its version, and no other runs", "aggregate", l.aggregate,
		"namespace", l.namespace, "id", l.id, "version", version, "owner", failure.Owner, "review_by", review, "remedy", failure.Remedy)
	return nil
}

// parentOf reads an instance's supervisor from its state, as a look does. known
// is false if this build cannot say, and then the row's last one counts.
func (c *Client) parentOf(ctx context.Context, l dueLook) (parent *ChildRef, known bool) {
	def := c.reg.aggregateDef(l.aggregate)
	if def == nil || def.Parent == nil {
		return nil, false
	}
	state, _, err := c.load(ctx, c.db, l.aggregate, l.namespace, l.id)
	if err != nil {
		// a newer build may have written what this one cannot fold
		c.log.WarnContext(ctx, "the state of a workflow to hold cannot be read for its parent", "aggregate", l.aggregate, "namespace", l.namespace, "id", l.id, "error", err)
		return nil, false
	}
	if id := uuidOf(def.Parent.ID(state)); id != uuid.Nil {
		return &ChildRef{Aggregate: def.Parent.Aggregate, Namespace: l.namespace, ID: id}, true
	}
	return nil, true
}

// auditVersion records what was done about an instance's version. The record
// outlives the instance's loop.
func (c *Client) auditVersion(ctx context.Context, tx Tx, action string, in loopInstance, from int, to *int, reason string, at time.Time) error {
	r := WorkflowRecord{Action: action, Outcome: workflowDone, Instance: ChildRef{in.aggregate, in.namespace, in.id}, From: from, Reason: reason, At: at}
	if to != nil {
		r.To = *to
	}
	return c.writeWorkflowRecord(ctx, tx, r)
}

// holdChecks is when the loop runner looks for held instances next.
type holdChecks struct {
	next time.Time
	// until is when the holdWindow of the last takeover ends. It is zero once a
	// check that began after it has succeeded.
	until time.Time
}

// checkVersionHolds releases the held instances that this build fits, if it is
// time to ask for them: askHolds is set, the build has just taken over, or a
// service with versions has come to its next check.
func (c *Client) checkVersionHolds(ctx context.Context, at *holdChecks) {
	now := c.clock.Now()
	asked := c.askHolds.Swap(false)
	if asked {
		at.next, at.until = now, now
		if c.gen.n > 0 { // without one nobody takes over
			at.until = now.Add(holdWindow)
		}
	}
	window := !at.until.IsZero()
	if now.Before(at.next) || !window && !c.reg.declaresVersions() {
		return
	}
	if err := c.releaseVersionHolds(ctx, window); err != nil {
		if asked {
			c.askHolds.Store(true)
		}
		if ctx.Err() == nil {
			c.log.ErrorContext(ctx, "releasing held workflows failed", "error", err)
		}
	} else if !now.Before(at.until) {
		at.until = time.Time{}
	}
	at.next = now.Add(LoopEvery)
	if !at.until.IsZero() {
		at.next = now.Add(holdAgain)
	}
}

// releaseVersionHolds releases every held instance that a look of this build
// fits. With restate, those that stay held say what this build carries.
func (c *Client) releaseVersionHolds(ctx context.Context, restate bool) error {
	type held struct {
		aggregate string
		version   int
	}
	rows, err := c.db.Query(ctx, `
		SELECT DISTINCT aggregate_type, coalesce(definition_version, 1) FROM loom_loop_due
		WHERE service=$1 AND version_hold IS NOT NULL`, c.reg.Service)
	if err != nil {
		return err
	}
	all, err := collectRows(rows, func(row ScanRow) (h held, err error) { return h, row.Scan(&h.aggregate, &h.version) })
	if err != nil {
		return err
	}
	for _, h := range all {
		def := c.looping(h.aggregate)
		if def != nil && def.ForVersion(h.version) != nil {
			if err := c.releaseHeld(ctx, h.aggregate, h.version); err != nil {
				return err
			}
			continue
		}
		if !restate || def == nil && !c.holdsRemovedLoops() {
			continue
		}
		carries := c.carriedLooks(h.aggregate)
		failure := noHandler(h.aggregate, h.version, carries)
		raw, err := workflowFailureJSON(failure)
		if err != nil {
			return err
		}
		patch, err := json.Marshal(map[string][]int{"carries": carries})
		if err != nil {
			return err
		}
		merged := `version_hold || $7::jsonb`
		if c.pool == nil {
			merged = `json_patch(version_hold, $7)`
		}
		// last_error holds the remedy too, and only a hold's begins like this
		if _, err := c.db.Exec(ctx, `
			UPDATE loom_loop_due SET workflow_failure=$4, last_error=$5, version_hold=`+merged+`
			WHERE service=$1 AND aggregate_type=$2 AND coalesce(definition_version, 1)=$3 AND version_hold IS NOT NULL
			  AND parked AND last_error<>$5 AND last_error LIKE $6`,
			c.reg.Service, h.aggregate, h.version, raw, failure.Error(), "loom: "+string(FailureDependency)+"/"+NoWorkflowHandler+":%", string(patch)); err != nil {
			return err
		}
	}
	return nil
}

// releaseHeld releases the held instances of one version, each by itself.
func (c *Client) releaseHeld(ctx context.Context, aggregate string, version int) error {
	const batch = 100
	for {
		rows, err := c.db.Query(ctx, `
			SELECT namespace, aggregate_id FROM loom_loop_due
			WHERE service=$1 AND aggregate_type=$2 AND version_hold IS NOT NULL AND coalesce(definition_version, 1)=$3
			LIMIT $4`, c.reg.Service, aggregate, version, batch)
		if err != nil {
			return err
		}
		held, err := collectRows(rows, func(row ScanRow) (loopInstance, error) {
			in := loopInstance{aggregate: aggregate}
			return in, row.Scan(&in.namespace, &in.id)
		})
		if err != nil {
			return err
		}
		for _, in := range held {
			if !c.newest() {
				return nil // a newer build came, and may lack the version
			}
			if err := c.releaseHold(ctx, in, version); err != nil {
				return fmt.Errorf("loom: release %s %s: %w", in.aggregate, in.id, err)
			}
		}
		if len(held) < batch {
			return nil
		}
	}
}

// releaseHold puts an instance back as it was before its hold, and has it
// looked at now.
func (c *Client) releaseHold(ctx context.Context, in loopInstance, version int) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var (
		waitsRaw, failureRaw, holdRaw []byte
		parked                        bool
		event                         *time.Time
		at                            time.Time
		failure                       *WorkflowFailure
	)
	args := []any{c.reg.Service, in.aggregate, in.namespace, in.id}
	const loopIs = ` WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`
	err = tx.QueryRow(ctx, `SELECT waits, parked, workflow_failure, version_hold, event_at FROM loom_loop_due`+loopIs+` AND version_hold IS NOT NULL FOR UPDATE`, args...).
		Scan(&waitsRaw, &parked, &failureRaw, &holdRaw, &event)
	if errors.Is(err, ErrNoRows) {
		return nil // released or ended meanwhile
	}
	if err != nil {
		return err
	}
	if len(failureRaw) > 0 {
		if err := json.Unmarshal(failureRaw, &failure); err != nil {
			return err
		}
	}
	hold, err := heldBy(holdRaw, parked, failure)
	if err != nil {
		return err
	}
	if err := c.releaseOpenOperations(ctx, tx, in); err != nil {
		return err
	}
	if hold == nil {
		// An older Loom ended it. What the row says now is that one's.
		if _, err := tx.Exec(ctx, `UPDATE loom_loop_due SET version_hold=NULL`+loopIs, args...); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	var waits []Wait
	if err := json.Unmarshal(waitsRaw, &waits); err != nil {
		return fmt.Errorf("loom: invalid workflow wait metadata: %w", err)
	}
	before := hold.Before
	waits = withoutWait(waits, LoopParkedWait)
	if before.Wait != nil {
		waits = append(waits, *before.Wait)
	}
	if waitsRaw, err = json.Marshal(waits); err != nil {
		return err
	}
	if failureRaw, err = workflowFailureJSON(before.Failure); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE loom_loop_due SET waits=$5, failures=$6, last_error=$7, parked=$8, workflow_failure=$9, workflow_retry_at=$10,
		       version_hold=NULL, next_look=LEAST(next_look, clock_timestamp())`+loopIs,
		append(args, waitsRaw, before.Failures, before.LastError, before.Parked, failureRaw, before.RetryAt)...); err != nil {
		return err
	}
	// A build without the loop does not note the instance's events on its row.
	var last time.Time
	err = tx.QueryRow(ctx, `SELECT at FROM loom_events
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 ORDER BY version DESC LIMIT 1`, args...).Scan(&last)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return err
	}
	if err == nil && (event == nil || last.After(*event)) {
		if err := c.noteLoopAnswer(ctx, tx, in.aggregate, in.namespace, in.id); err != nil {
			return err
		}
	}
	if at, err = c.agentClock(ctx, tx); err != nil {
		return err
	}
	if err := c.auditVersion(ctx, tx, "release", in, version, &version, "this build carries the version", at); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.log.InfoContext(ctx, "workflow released: this build carries its version", "aggregate", in.aggregate, "namespace", in.namespace, "id", in.id,
		"version", version, "held_since", hold.Since)
	return nil
}

// hasLoops reports whether the store has a loop's row of this service.
func (c *Client) hasLoops(ctx context.Context) (has bool, err error) {
	err = c.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_loop_due WHERE service=$1)`, c.reg.Service).Scan(&has)
	return has, err
}

// WorkflowVersion counts the open work at one version.
type WorkflowVersion struct {
	// Kind is "loop" for instances of a @loop aggregate, "operation" for
	// operations that have not joined, and "delivery" for unfinished deliveries
	// to a process. Those are the ones with a recorded version, and also the dead
	// letters, waiting retries and cut off calls that have none.
	Kind string `json:"kind"`
	// Name is the aggregate's, or the process's.
	Name    string `json:"name"`
	Version int    `json:"version"`
	Open    int64  `json:"open"`
	// Held is how many of the loops no handler fits.
	Held int64 `json:"held,omitempty"`
}

// WorkflowVersions counts this service's open work at each version, in every
// namespace. Work without a recorded version is at 1. A build may drop a
// version once nothing is counted at it.
//
// It reads the service's whole journal of effects, so do not poll it.
func (c *Client) WorkflowVersions(ctx context.Context) ([]WorkflowVersion, error) {
	rows, err := c.db.Query(ctx, `
		SELECT kind, name, version, count(*) AS open, count(hold) AS held FROM (
			SELECT 'loop' AS kind, aggregate_type AS name, coalesce(definition_version, 1) AS version, version_hold AS hold
			FROM loom_loop_due WHERE service=$1
			UNION ALL
			SELECT 'operation', r.aggregate_type, coalesce(r.advanced_by, p.definition_version, 1), NULL
			FROM loom_operation_runs r LEFT JOIN loom_operation_plans p ON p.service=r.service AND p.aggregate_type=r.aggregate_type
				AND p.namespace=r.namespace AND p.aggregate_id=r.aggregate_id AND p.operation_id=r.operation_id
			WHERE r.service=$1 AND NOT r.joined
			UNION ALL
			SELECT 'delivery', process, version, NULL FROM loom_delivery_versions WHERE service=$1 AND version > 0
			UNION ALL
			SELECT 'delivery', process, version, NULL FROM (`+unrecordedDeliveriesSQL+`) unrecorded
		) work GROUP BY kind, name, version ORDER BY kind, name, version`, c.reg.Service)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(row ScanRow) (v WorkflowVersion, err error) {
		return v, row.Scan(&v.Kind, &v.Name, &v.Version, &v.Open, &v.Held)
	})
}
