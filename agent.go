package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/mesh"
)

// An agent step is a @loop aggregate asking an AI agent, run by Mesh,
// for an answer (ADR 0017). The schema declares it on the aggregate:
//
//	agent triage { kind: "triage", deadline: 30m }
//
// A look asks with AskAgent (or the generated Ask<Aggregate><Agent>).
// The ask is recorded (loom_agents, status requested) and one Mesh job
// of the declared kind is offered for it, under an idempotency key that
// names the instance, the agent and the attempt, so an offer made again
// — after a restart, or a lost answer — converges on the same job. The
// instance waits on it (AgentWait(name), owned by AgentOwner) until the
// declared deadline or an earlier configured operation timeout.
//
// Mesh reports the job's end on its signed hook (Client.MeshHook): the
// record becomes finished or failed with Mesh's outcome, the wait ends
// and the instance is looked at at once. An agent that does not answer
// by the deadline is expired. Loom requests cancellation and tells the
// look the wait expired. The look reads the outcome with LookingAt(ctx).Agent(name).
//
// A look is level-triggered and may ask again on every look: an ask
// while the agent's request is still open does nothing. After settlement,
// the operation number and timing budget determine whether an ask opens
// another attempt.

// Mesh is how a service reaches Mesh: mesh.HTTPClient against the real
// API, mesh.Fake in tests.
type Mesh interface {
	OfferJob(ctx context.Context, o mesh.Offer) (mesh.Offered, error)
	CancelJob(ctx context.Context, jobID, reason string) error
}

// AgentDef is an agent step a @loop aggregate declares: its name, the
// Mesh job kind it is offered as, and how long the instance waits.
type AgentDef struct {
	Name     string
	Kind     string
	Deadline time.Duration
	// Versions (@in) are the loop's versions that it belongs to; nil is all.
	Versions []int
}

// AgentAsk is what a look says about one ask, beyond the declared kind
// and deadline. All of it is optional.
type AgentAsk struct {
	// Tenant is the Mesh tenant the job runs for; empty takes
	// Config.MeshTenant.
	Tenant string `json:"tenant,omitempty"`
	// Subject is what the job is about; empty is the instance (its
	// aggregate type and id).
	Subject mesh.Subject `json:"subject,omitempty"`
	// Key, Priority, Group, Code, Git and Access are the offer's own
	// (mesh.Offer).
	Key      string          `json:"key,omitempty"`
	Priority string          `json:"priority,omitempty"`
	Group    string          `json:"group,omitempty"`
	Code     json.RawMessage `json:"code,omitempty"`
	Git      json.RawMessage `json:"git,omitempty"`
	Access   json.RawMessage `json:"access,omitempty"`
	// Refs is the product's own JSON object; loom adds its own "loom"
	// key, which names the request on the job's hooks.
	Refs json.RawMessage `json:"refs,omitempty"`
	// Operation is a product-owned number scoped to this instance and agent.
	// Increase it to start new work after the prior attempt has ended. A
	// smaller positive number is stale. The same number retries unsuccessful
	// work within its original budget and does nothing after a valid finish.
	// Zero follows the current operation. If no number has been set, zero
	// retains the behavior of starting new work after a valid finish.
	Operation uint64 `json:"operation,omitempty"`
	// Timeouts opts an operation into timing. Retries keep the operation's
	// original limits, even if omitted here. A new operation takes its own
	// limits and may omit them for untimed work.
	Timeouts *AgentTimeouts `json:"timeouts,omitempty"`
}

// How an agent's request stands (AgentRecord.Status).
const (
	AgentRequested = "requested"
	AgentFinished  = "finished"
	AgentFailed    = "failed"
	AgentExpired   = "expired"
)

// AgentOwner owns the waits on agents: Mesh is to answer.
const AgentOwner = "mesh"

// AgentWait is the name of the wait an agent's request keeps on its
// instance.
func AgentWait(name string) string { return agentPrefix + name }

const agentPrefix = "agent:"

// AgentRecord is one agent's latest request for an instance, and how
// it stands.
type AgentRecord struct {
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Kind      string    `json:"kind"`
	// Attempt counts the requests made. An eligible ask after settlement
	// opens a new attempt with its own provider key.
	Attempt int      `json:"attempt"`
	Ask     AgentAsk `json:"ask"`
	// JobID is the Mesh job, once offered.
	JobID    string    `json:"job_id,omitempty"`
	Status   string    `json:"status"`
	Deadline time.Time `json:"deadline"`
	// AskedAt is sampled from the store at opening for timed attempts.
	// Untimed attempts record the turn start.
	AskedAt time.Time `json:"asked_at"`
	// EndedAt and Outcome are a settled request's: Mesh's outcome for a
	// finished or failed one; none for an expired one.
	EndedAt *time.Time    `json:"ended_at,omitempty"`
	Outcome *mesh.Outcome `json:"outcome,omitempty"`
	// OfferAttempts counts offer attempts against one provider key, including
	// slow probes and attempts interrupted before an answer was recorded.
	OfferAttempts  int              `json:"offer_attempts,omitempty"`
	OfferUncertain bool             `json:"offer_uncertain,omitempty"`
	OfferFailure   *WorkflowFailure `json:"offer_failure,omitempty"`
	// OfferRetryAt is the earliest next offer, when one fits before the deadline.
	OfferRetryAt *time.Time `json:"offer_retry_at,omitempty"`
	// Timing is present for requests opened with operation timeouts.
	// Deadline then holds the earliest active limit for this attempt.
	// A request written by an older runner can leave timing from a prior
	// attempt. If the current ask has no timeouts, the runtime uses its stored
	// Deadline and handles it as untimed, with nil Timing.
	Timing *AgentTiming `json:"timing,omitempty"`
	// For untimed attempts, late termination evidence is stored in outcome
	// without publishing it as the outcome of the expired attempt.
	lateEndRecorded bool
}

// Settled reports whether the agent has answered, failed or run out of
// time.
func (r AgentRecord) Settled() bool { return r.Status != AgentRequested }

// Result decodes a finished agent's result into v.
func (r AgentRecord) Result(v any) error {
	if failure := r.Failure(); failure != nil {
		return failure
	}
	if r.Status != AgentFinished {
		return fmt.Errorf("loom: agent %s has no result: it is %s", r.Name, r.Status)
	}
	if err := json.Unmarshal(r.Outcome.Result, v); err != nil {
		return &WorkflowFailure{Class: FailureInvalidResult, Code: "invalid_finalization", Owner: AgentOwner,
			Remedy: "obtain a valid finalization for this attempt", Cause: err}
	}
	return nil
}

// Failure reports a recorded operation timeout or classifies the latest
// provider observation. A finished job still needs product validation of
// its result. Expiry alone cannot establish the provider's outcome.
func (r AgentRecord) Failure() *WorkflowFailure {
	if r.Status == AgentExpired && r.Timing != nil {
		return r.timeoutFailure(r.Timing.Limit)
	}
	failure := &WorkflowFailure{Owner: AgentOwner}
	switch r.Status {
	case AgentRequested, AgentExpired:
		if r.OfferUncertain {
			failure.Class, failure.Code = FailureDependency, "offer_acceptance_unknown"
			failure.Remedy = "check acceptance with the provider using the original key"
			if r.OfferRetryAt != nil && r.Status == AgentRequested {
				failure.RetryAt = *r.OfferRetryAt
				failure.Remedy = "check provider availability while Loom retries with the original key"
			}
			return failure
		}
		if r.OfferFailure != nil {
			return r.OfferFailure
		}
		if r.Status == AgentRequested {
			return nil
		}
		failure.Class, failure.Code = FailureInfrastructure, "finalization_timeout"
		failure.Remedy = "check the provider for completion and recover finalization"
	case AgentFinished:
		if r.Outcome != nil {
			raw := bytes.TrimSpace(r.Outcome.Result)
			if len(raw) != 0 && !bytes.Equal(raw, []byte("null")) && json.Valid(raw) {
				return nil
			}
		}
		failure.Class, failure.Code = FailureInvalidResult, "missing_finalization"
		failure.Remedy = "obtain a valid finalization for this attempt"
	case AgentFailed:
		if r.Outcome == nil {
			return &WorkflowFailure{Class: FailureInvalidResult, Code: "missing_outcome", Owner: AgentOwner,
				Remedy: "obtain the provider's terminal outcome"}
		}
		failure.Code = r.Outcome.End
		if r.Outcome.Cause != "" {
			failure.Code = r.Outcome.Cause
		}
		switch r.Outcome.End {
		case mesh.EndCancelled, mesh.EndNoLongerNeeded:
			failure.Class, failure.Remedy = FailureCancellation, "check the cancellation and current run"
		case mesh.EndHeldOut:
			failure.Class, failure.Remedy = FailureCapacity, "check eligible worker capacity"
		case mesh.EndFailed:
			switch r.Outcome.Cause {
			case "work":
				failure.Class, failure.Remedy = FailureWork, "inspect the work outcome"
			case "credential_exposed", "stopped_by_rule":
				failure.Class, failure.Remedy = FailurePermission, "review provider access and rules"
			default:
				failure.Class, failure.Remedy = FailureInfrastructure, "inspect the provider failure"
			}
		default:
			failure.Class, failure.Remedy = FailureInvalidResult, "obtain a recognized terminal outcome"
		}
	default:
		return nil
	}
	return failure
}

// IdempotencyKey is the key the request's job is offered under: one per
// instance, agent and attempt, so offering it again converges on the
// same job.
func (r AgentRecord) IdempotencyKey(service string) string {
	k := strings.Join([]string{"loom", service, r.Aggregate, r.Namespace, r.ID.String(), r.Name, strconv.Itoa(r.Attempt)}, "/")
	if len(k) <= mesh.MaxIdempotencyKey {
		return k
	}
	sum := sha256.Sum256([]byte(k))
	return "loom/" + hex.EncodeToString(sum[:])
}

// agentRef is what loom puts in a job's refs to find its request again.
type agentRef struct {
	Service   string    `json:"service"`
	Aggregate string    `json:"aggregate"`
	Namespace string    `json:"namespace"`
	ID        uuid.UUID `json:"id"`
	Agent     string    `json:"agent"`
	Attempt   int       `json:"attempt"`
}

// MeshOffer is the offer of the request's job for service.
func (r AgentRecord) MeshOffer(service string) (mesh.Offer, error) {
	refs := map[string]json.RawMessage{}
	if len(r.Ask.Refs) > 0 {
		if err := json.Unmarshal(r.Ask.Refs, &refs); err != nil {
			return mesh.Offer{}, fmt.Errorf("loom: agent %s: refs is not a JSON object: %w", r.Name, err)
		}
	}
	own, _ := json.Marshal(agentRef{Service: service, Aggregate: r.Aggregate, Namespace: r.Namespace, ID: r.ID, Agent: r.Name, Attempt: r.Attempt})
	refs["loom"] = own
	raw, err := json.Marshal(refs)
	if err != nil {
		return mesh.Offer{}, err
	}
	if len(raw) > mesh.MaxRefs {
		return mesh.Offer{}, fmt.Errorf("loom: agent %s: refs is %d bytes, more than Mesh's %d", r.Name, len(raw), mesh.MaxRefs)
	}
	sub := r.Ask.Subject
	if sub.Type == "" && sub.ID == "" {
		sub = mesh.Subject{Type: r.Aggregate, ID: r.ID.String()}
	}
	return mesh.Offer{
		Kind: r.Kind, Tenant: r.Ask.Tenant, Subject: sub, IdempotencyKey: r.IdempotencyKey(service),
		Key: r.Ask.Key, Priority: r.Ask.Priority, Group: r.Ask.Group,
		Code: r.Ask.Code, Git: r.Ask.Git, Access: r.Ask.Access, Refs: raw,
	}, nil
}

// agentAsked is one ask a look made.
type agentAsked struct {
	def AgentDef
	ask AgentAsk
}

// AskAgent asks the instance being looked at's declared agent of that
// name. An ask while its last request is still open does nothing; one
// after settlement can retry within the original timing budget or start a
// new operation by increasing AgentAsk.Operation. An expired attempt must
// have terminal evidence or definite non-acceptance before numbered work
// can follow it. A provider finish with a non-null JSON result closes the
// operation. Result validation belongs to the caller. An ask requires a
// runtime look, a declared agent, a Mesh configuration and a tenant.
func AskAgent(ctx context.Context, name string, ask AgentAsk) error {
	s, ok := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok {
		return errors.New("loom: AskAgent outside a look: an agent is asked by a @loop aggregate's look")
	}
	var def *AgentDef
	for i := range s.agentDefs {
		if s.agentDefs[i].Name == name {
			def = &s.agentDefs[i]
		}
	}
	if def == nil {
		return fmt.Errorf("loom: AskAgent: the aggregate declares no agent %q", name)
	}
	if !s.meshOn {
		return fmt.Errorf("loom: AskAgent %s: no Mesh is configured (Config.Mesh)", name)
	}
	if ask.Tenant == "" {
		ask.Tenant = s.meshTenant
	}
	if ask.Tenant == "" {
		return fmt.Errorf("loom: AskAgent %s: no tenant: set AgentAsk.Tenant or Config.MeshTenant", name)
	}
	if err := ask.Timeouts.validate(); err != nil {
		return fmt.Errorf("loom: AskAgent %s: %w", name, err)
	}
	if ask.Timeouts != nil {
		limits := *ask.Timeouts
		ask.Timeouts = &limits
	}
	if l := LookingAt(ctx); !l.At.IsZero() {
		if prior, ok := l.Agent(name); ok && prior.Settled() {
			if prior.ignoresOperation(ask.Operation) {
				return nil
			}
			if failure := prior.nextAgentFailure(l.At, ask.Operation); failure != nil {
				return failure
			}
			ask.Operation = max(ask.Operation, prior.Ask.Operation)
		}
	}
	// Reject invalid raw JSON in the turn, before commands are dispatched.
	// An error first raised in openAgents rolls back the failure counter too.
	if _, err := json.Marshal(ask); err != nil {
		return fmt.Errorf("loom: AskAgent %s: %w", name, err)
	}
	s.agents = append(s.agents, agentAsked{def: *def, ask: ask})
	return nil
}

// Agent is the instance's latest request of that agent as the look
// finds it, if it has asked: open, or settled with its outcome.
func (l Looking) Agent(name string) (AgentRecord, bool) {
	for _, a := range l.Agents {
		if a.Name == name {
			return a, true
		}
	}
	return AgentRecord{}, false
}

// AgentAsked is one AskAgent a look made.
type AgentAsked struct {
	Def AgentDef
	Ask AgentAsk
}

// --- the runtime ---

const agentColumns = `aggregate_type, namespace, aggregate_id, name, kind, attempt, ask, job_id, status, deadline, asked_at, ended_at, outcome, offer_attempts, offer_uncertain, offer_failure, offer_retry_at, timing`

func scanAgent(row ScanRow) (*AgentRecord, error) {
	var (
		r                                  AgentRecord
		ask, outcome, offerFailure, timing []byte
	)
	err := row.Scan(&r.Aggregate, &r.Namespace, &r.ID, &r.Name, &r.Kind, &r.Attempt, &ask, &r.JobID, &r.Status, &r.Deadline, &r.AskedAt, &r.EndedAt, &outcome, &r.OfferAttempts, &r.OfferUncertain, &offerFailure, &r.OfferRetryAt, &timing)
	if errors.Is(err, ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal(ask, &r.Ask)
	r.Timing, err = r.Ask.decodeTiming(timing)
	if err != nil {
		return nil, err
	}
	if len(outcome) > 0 && string(outcome) != "null" {
		if r.Status == AgentFinished || r.Status == AgentFailed {
			r.Outcome = &mesh.Outcome{}
			_ = json.Unmarshal(outcome, r.Outcome)
		} else {
			r.lateEndRecorded = true
		}
	}
	if r.OfferRetryAt != nil && !r.OfferRetryAt.Before(r.Deadline) {
		r.OfferRetryAt = nil
	}
	if len(offerFailure) > 0 {
		if err := json.Unmarshal(offerFailure, &r.OfferFailure); err != nil {
			return nil, err
		}
		if r.OfferFailure != nil && r.OfferRetryAt != nil {
			r.OfferFailure.RetryAt = *r.OfferRetryAt
		}
	}
	return &r, nil
}

// Agent reads an instance's latest request of one agent; nil when it
// has never asked.
func (c *Client) Agent(ctx context.Context, aggregate, namespace string, id uuid.UUID, name string) (*AgentRecord, error) {
	return scanAgent(c.db.QueryRow(ctx, `SELECT `+agentColumns+` FROM loom_agents
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5`,
		c.reg.Service, aggregate, namespace, id, name))
}

// agentsOf is every agent request of one instance, for its look.
func (c *Client) agentsOf(ctx context.Context, aggregate, namespace string, id uuid.UUID) ([]AgentRecord, error) {
	rows, err := c.db.Query(ctx, `SELECT `+agentColumns+` FROM loom_agents
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 ORDER BY name`,
		c.reg.Service, aggregate, namespace, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AgentRecord
	for rows.Next() {
		r, err := scanAgent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, *r)
	}
	return out, rows.Err()
}

// openAgents records the asks a look made: a new request for each
// agent whose last one is settled (or that never asked). Timed asks use
// the store clock at opening. Legacy asks use the turn start. An ask
// while the last request is open changes nothing.
func (c *Client) openAgents(ctx context.Context, tx Tx, aggregate, namespace string, id uuid.UUID, told Looking, said *lookSaid, start time.Time) error {
	for _, a := range said.agents {
		// A finish may land between the callback and this transaction.
		// A request repeated while open is a no-op, not the next attempt.
		prior, seen := told.Agent(a.def.Name)
		if seen && !prior.Settled() {
			continue
		}
		if seen && (prior.Timing != nil || prior.Ask.Operation != 0 || a.ask.Operation != 0) {
			// Recheck termination evidence on the current attempt before it
			// can be replaced. Take the agent lock before the loop lock.
			locked, err := scanAgent(tx.QueryRow(ctx, `SELECT `+agentColumns+` FROM loom_agents
				WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6 FOR UPDATE`,
				c.reg.Service, aggregate, namespace, id, a.def.Name, prior.Attempt))
			if err != nil {
				return err
			}
			if locked == nil || !locked.Settled() {
				continue
			}
			prior = *locked
		}
		if prior.ignoresOperation(a.ask.Operation) {
			continue
		}
		ask := a.ask
		if prior.Ask.Operation != 0 && ask.Operation <= prior.Ask.Operation {
			ask.Operation, ask.Timeouts = prior.Ask.Operation, prior.Ask.Timeouts
		}
		timedRetry := prior.continuesAgentTiming(ask.Operation)
		withTiming := ask.Timeouts != nil || timedRetry
		at := start
		if withTiming {
			var err error
			at, err = c.agentClock(ctx, tx)
			if err != nil {
				return err
			}
		}
		if failure := prior.nextAgentFailure(at, ask.Operation); failure != nil {
			return failure
		}
		r := AgentRecord{Ask: ask, AskedAt: at, Deadline: at.Add(a.def.Deadline).UTC()}
		var timing []byte
		if withTiming {
			r.startAgentTiming(prior, a.def, timedRetry)
			var err error
			timing, err = json.Marshal(r.Timing)
			if err != nil {
				return err
			}
		}
		rawAsk, err := json.Marshal(r.Ask)
		if err != nil {
			return err
		}
		var attempt int
		err = tx.QueryRow(ctx, `
			INSERT INTO loom_agents (service, aggregate_type, namespace, aggregate_id, name, kind, attempt, ask, deadline, asked_at, timing)
			VALUES ($1,$2,$3,$4,$5,$6,1,$7,$8,$9,$10)
			ON CONFLICT (service, aggregate_type, namespace, aggregate_id, name) DO UPDATE
			SET kind = EXCLUDED.kind, attempt = loom_agents.attempt + 1, ask = EXCLUDED.ask, deadline = EXCLUDED.deadline,
			    asked_at = EXCLUDED.asked_at, status = 'requested', job_id = '', ended_at = NULL, outcome = NULL,
			    offer_attempts = 0, offer_uncertain = false, offer_failure = NULL, offer_retry_at = NULL, timing = EXCLUDED.timing
			WHERE loom_agents.status <> 'requested' AND loom_agents.attempt = $11
			RETURNING attempt`,
			c.reg.Service, aggregate, namespace, id, a.def.Name, a.def.Kind, rawAsk, r.Deadline, r.AskedAt, timing, prior.Attempt).Scan(&attempt)
		if errors.Is(err, ErrNoRows) {
			continue // a different attempt is already in hand
		}
		if err != nil {
			return err
		}
		said.waits = append(said.waits, Wait{Name: AgentWait(a.def.Name), Owner: AgentOwner, Deadline: r.Deadline})
		if timing != nil {
			// A crash after commit but before the first offer can otherwise
			// leave a short queue window with no eligible look until expiry.
			recovery := max(time.Microsecond, r.AskedAt.Add(agentOfferDelay(1)).Sub(start))
			if said.again == 0 || recovery < said.again {
				said.again = recovery
			}
		}
	}
	return nil
}

// offerAgents offers a job for each of the instance's open requests
// that has none yet. The idempotency key is the request's, so an offer
// repeated after a lost answer is the same job. Faster retries give way
// to slower probes until the existing answer deadline.
func (c *Client) offerAgents(ctx context.Context, aggregate, namespace string, id uuid.UUID) {
	if c.mesh == nil {
		return
	}
	rows, err := c.db.Query(ctx, `SELECT `+agentColumns+` FROM loom_agents
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND status='requested' AND job_id=''
		  AND deadline > clock_timestamp() AND (offer_retry_at IS NULL OR offer_retry_at <= clock_timestamp())`,
		c.reg.Service, aggregate, namespace, id)
	if err != nil {
		c.log.ErrorContext(ctx, "reading agent requests to offer failed", "error", err)
		return
	}
	var open []AgentRecord
	for rows.Next() {
		r, err := scanAgent(rows)
		if err != nil {
			rows.Close()
			c.log.ErrorContext(ctx, "reading agent requests to offer failed", "error", err)
			return
		}
		open = append(open, *r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		c.log.ErrorContext(ctx, "reading agent requests to offer failed", "error", err)
		return
	}
	for _, r := range open {
		if c.isolated != nil {
			c.refuseOffer(ctx, r)
			continue
		}
		if err := c.offerAgent(ctx, r); err != nil {
			c.log.WarnContext(ctx, "agent offer incomplete", "aggregate", aggregate,
				"namespace", namespace, "id", id, "agent", r.Name, "error", err)
		}
	}
}

// AgentOfferLimit is the number of attempts before Loom slows to periodic
// probes on the same key, only while the request is open and before its deadline.
const AgentOfferLimit = 3

const agentOfferProbeEvery = 30 * time.Second

func agentOfferDelay(attempts int) time.Duration {
	if attempts >= AgentOfferLimit {
		return agentOfferProbeEvery
	}
	return time.Duration(attempts) * 2 * time.Second
}

func (c *Client) offerAgent(ctx context.Context, r AgentRecord) error {
	args := []any{c.reg.Service, r.Aggregate, r.Namespace, r.ID, r.Name, r.Attempt, r.OfferAttempts}
	// Persist the reservation before sending. If recording the response is
	// interrupted, later looks wait for this reservation to age out.
	tag, err := c.db.Exec(ctx, `
		UPDATE loom_agents SET offer_attempts=offer_attempts+1, offer_uncertain=true,
		    offer_retry_at=LEAST(deadline, clock_timestamp() + $8 * interval '1 microsecond')
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6
		  AND offer_attempts=$7 AND status='requested' AND job_id='' AND deadline > clock_timestamp()
		  AND (offer_retry_at IS NULL OR offer_retry_at <= clock_timestamp())`, append(args, agentOfferProbeEvery.Microseconds())...)
	if err != nil || tag.RowsAffected() == 0 {
		return err
	}
	o, offerErr := r.MeshOffer(c.reg.Service)
	var failure *WorkflowFailure
	uncertain := r.OfferUncertain // an earlier response may still be missing
	var receipt mesh.Offered
	if offerErr != nil {
		failure = &WorkflowFailure{Class: FailureInvalidResult, Code: "invalid_offer", Owner: AgentOwner, Remedy: "correct the offer payload"}
	} else {
		offerCtx, cancel := context.WithDeadline(ctx, r.Deadline)
		if err := offerCtx.Err(); r.Timing != nil && err != nil {
			offerErr = &mesh.PreSendError{Err: err}
		} else {
			receipt, offerErr = c.mesh.OfferJob(offerCtx, o)
		}
		cancel()
		if offerErr == nil && receipt.JobID == "" {
			offerErr = errors.New("provider returned no job ID")
		}
		if offerErr == nil {
			uncertain = false
		} else {
			var ambiguous bool
			failure, ambiguous = agentOfferFailure(offerErr)
			uncertain = uncertain || ambiguous
		}
	}
	record, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if receipt.JobID != "" && offerErr == nil {
		// Acceptance settles the same key even if a later transport
		// attempt started while this reply was in flight.
		var status string
		err = c.db.QueryRow(record, `
			UPDATE loom_agents SET job_id=$7, offer_uncertain=false, offer_failure=NULL, offer_retry_at=NULL
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6
			  AND status IN ('requested','expired') AND job_id=''
			RETURNING status`, append(args[:6], receipt.JobID)...).Scan(&status)
		if errors.Is(err, ErrNoRows) {
			err = nil // the terminal hook or a newer attempt won
		}
		if err == nil && status == AgentExpired {
			err = c.mesh.CancelJob(record, receipt.JobID, "loom: the agent's deadline passed")
		}
	} else {
		err = c.recordAgentOfferFailure(record, r, failure, uncertain)
	}
	return errors.Join(offerErr, err)
}

func (c *Client) recordAgentOfferFailure(ctx context.Context, r AgentRecord, failure *WorkflowFailure, uncertain bool) error {
	raw, err := workflowFailureJSON(failure)
	if err != nil {
		return err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var retryAt, deadline time.Time
	err = tx.QueryRow(ctx, `UPDATE loom_agents SET offer_uncertain=$8, offer_failure=$9,
		    offer_retry_at=LEAST(deadline, clock_timestamp() + $10 * interval '1 microsecond')
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6
		  AND offer_attempts=$7+1 AND status='requested' AND job_id=''
		RETURNING offer_retry_at, deadline`, c.reg.Service, r.Aggregate, r.Namespace, r.ID, r.Name, r.Attempt,
		r.OfferAttempts, uncertain, raw, agentOfferDelay(r.OfferAttempts+1).Microseconds()).Scan(&retryAt, &deadline)
	if errors.Is(err, ErrNoRows) {
		return nil // a newer probe, receipt or terminal outcome won
	}
	if err != nil {
		return err
	}
	// Advance the existing loop timer without manufacturing an event or wake.
	if retryAt.Before(deadline) {
		if _, err := tx.Exec(ctx, `UPDATE loom_loop_due SET next_look=$5
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4
			  AND failures=0 AND NOT parked AND acting < $6 AND next_look > $5`,
			c.reg.Service, r.Aggregate, r.Namespace, r.ID, retryAt, LoopActingFrom); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func agentOfferFailure(err error) (*WorkflowFailure, bool) {
	failure := &WorkflowFailure{Class: FailureInfrastructure, Code: "offer_transport", Owner: AgentOwner,
		Remedy: "check provider availability and reconcile acceptance"}
	var preSend *mesh.PreSendError
	if errors.As(err, &preSend) {
		switch {
		case preSend.Token:
			failure.Class, failure.Code, failure.Remedy = FailurePermission, "offer_product_token", "restore access to the provider token"
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			failure.Class, failure.Code, failure.Remedy = FailureCancellation, "offer_cancelled_before_send", "check why the offer was interrupted"
		default:
			failure.Class, failure.Code, failure.Remedy = FailureInvalidResult, "invalid_offer_request", "check the request and provider URL"
		}
		return failure, false
	}
	var api *mesh.APIError
	if !errors.As(err, &api) {
		return failure, true
	}
	failure.Code = "offer_http_" + strconv.Itoa(api.Status)
	switch api.Status {
	case http.StatusUnauthorized, http.StatusForbidden:
		failure.Class, failure.Remedy = FailurePermission, "check provider authorization"
	case http.StatusTooManyRequests:
		failure.Class, failure.Remedy = FailureCapacity, "check provider limits and capacity"
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		failure.Class, failure.Remedy = FailureInvalidResult, "correct the provider request"
	case http.StatusNotFound:
		failure.Class, failure.Remedy = FailureDependency, "check the provider route and job kind"
	default:
		return failure, true
	}
	return failure, false
}

// prepareLookAgents reconciles the claimed waits with observations that
// committed before the callback. Settling expiry still checks the live row
// so an observation that wins the expiry race keeps its new deadline.
func (c *Client) prepareLookAgents(ctx context.Context, told *Looking) error {
	var err error
	told.Agents, err = c.agentsOf(ctx, told.Aggregate, told.Namespace, told.ID)
	if err != nil {
		return err
	}
	waiting := told.Waiting[:0]
	for _, w := range told.Waiting {
		if name, ok := strings.CutPrefix(w.Name, agentPrefix); ok {
			if a, ok := told.Agent(name); ok && a.Timing != nil {
				if a.Status != AgentRequested && a.Status != AgentExpired {
					continue
				}
				w.Deadline = a.Deadline
				if w.Expired(told.At) {
					told.Expired = append(told.Expired, w)
					continue
				}
			}
		}
		waiting = append(waiting, w)
	}
	told.Waiting = waiting
	if !slices.ContainsFunc(told.Expired, func(w Wait) bool { return strings.HasPrefix(w.Name, agentPrefix) }) {
		return nil
	}
	if err := c.expireAgents(ctx, told.Aggregate, told.Namespace, told.ID, told.At, told.Expired); err != nil {
		return err
	}
	told.Agents, err = c.agentsOf(ctx, told.Aggregate, told.Namespace, told.ID)
	if err != nil {
		return err
	}
	expired := told.Expired[:0]
	for _, w := range told.Expired {
		name, managed := strings.CutPrefix(w.Name, agentPrefix)
		a, ok := told.Agent(name)
		switch {
		case !managed || !ok || a.Timing == nil:
			expired = append(expired, w)
		case a.Status == AgentExpired:
			w.Deadline = a.Deadline
			expired = append(expired, w)
		case a.Status == AgentRequested:
			w.Deadline = a.Deadline
			told.Waiting = append(told.Waiting, w)
		}
	}
	told.Expired = expired
	return nil
}

// expireAgents marks each open request whose wait has expired as
// expired, before the look that is told so, and cancels its job: an
// answer that comes later is not read. Use the same instant as StartLook:
// a backward clock step must not leave a request open without its wait.
func (c *Client) expireAgents(ctx context.Context, aggregate, namespace string, id uuid.UUID, at time.Time, expired []Wait) error {
	for _, w := range expired {
		name, ok := strings.CutPrefix(w.Name, agentPrefix)
		if !ok {
			continue
		}
		var jobID string
		var rawAsk, rawTiming []byte
		err := c.db.QueryRow(ctx, `
			UPDATE loom_agents SET status='expired', ended_at=$6, offer_retry_at=NULL
			WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5
			  AND status='requested' AND deadline <= $6
			RETURNING job_id, ask, timing`,
			c.reg.Service, aggregate, namespace, id, name, at).Scan(&jobID, &rawAsk, &rawTiming)
		if errors.Is(err, ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		var ask AgentAsk
		_ = json.Unmarshal(rawAsk, &ask)
		timing, err := ask.decodeTiming(rawTiming)
		if err != nil {
			return err
		}
		if jobID != "" && c.mesh != nil && (timing == nil || !timing.RemoteEnded) {
			reason := "loom: the agent's deadline passed"
			if timing != nil && timing.Limit != "" {
				reason = "loom: " + string(timing.Limit)
			}
			if err := c.mesh.CancelJob(ctx, jobID, reason); err != nil {
				c.log.WarnContext(ctx, "cancelling an expired agent's job failed", "agent", name, "job", jobID, "error", err)
			}
		}
	}
	return nil
}

// settleAgent records a job's end on the request it was offered for,
// if that request is still open: finished, or failed for any other
// nonempty end. The event establishes termination even with an unfamiliar
// end value. The wait ends and the instance is looked at at once. It answers
// whether it settled anything; a hook heard twice settles once.
func (c *Client) settleAgent(ctx context.Context, ref agentRef, jobID string, o mesh.Outcome) (bool, error) {
	// An incomplete job.ended is not a verdict. Keep the deadline and
	// allow a later complete delivery to settle the same request.
	if jobID == "" || o.End == "" {
		return false, nil
	}
	status := AgentFailed
	if o.End == mesh.EndFinished {
		status = AgentFinished
	}
	outcome, err := json.Marshal(o)
	if err != nil {
		return false, err
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	args := []any{c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, ref.Agent, ref.Attempt}
	// Serialize with timing observations before checking the live clock.
	// A late terminal hook can prove termination without admitting a result.
	var rawAsk, rawTiming, previousOutcome []byte
	err = tx.QueryRow(ctx, `SELECT ask, timing, outcome FROM loom_agents
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6
		  AND (job_id='' OR job_id=$7) AND status IN ('requested','expired')
		FOR UPDATE`, append(args, jobID)...).Scan(&rawAsk, &rawTiming, &previousOutcome)
	if errors.Is(err, ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if len(previousOutcome) > 0 && string(previousOutcome) != "null" {
		return false, nil
	}
	tag, err := tx.Exec(ctx, `
		UPDATE loom_agents SET status=$7, outcome=$8, ended_at=clock_timestamp(), job_id=CASE WHEN job_id='' THEN $9 ELSE job_id END,
		       offer_uncertain=false, offer_failure=NULL, offer_retry_at=NULL
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6 AND status='requested'
		  AND (job_id='' OR job_id=$9) AND deadline > clock_timestamp()`,
		append(args, status, outcome, jobID)...)
	if err != nil {
		return false, err
	}
	if tag.RowsAffected() == 0 {
		var ask AgentAsk
		_ = json.Unmarshal(rawAsk, &ask)
		timing, err := ask.decodeTiming(rawTiming)
		if err != nil {
			return false, err
		}
		if timing == nil {
			// A legacy attempt can precede numbered work. Keep only proof
			// of termination, with the existing expiry and wait intact.
			evidence, err := json.Marshal(mesh.Outcome{End: o.End})
			if err != nil {
				return false, err
			}
			if _, err := tx.Exec(ctx, `UPDATE loom_agents SET outcome=$7
				WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6`,
				append(args, evidence)...); err != nil {
				return false, err
			}
			return false, tx.Commit(ctx)
		}
		return false, c.recordLateAgentEnd(ctx, tx, ref, args, jobID, timing)
	}
	// an answer is news for the loop: look now
	if err := c.noteLoopAnswer(ctx, tx, ref.Aggregate, ref.Namespace, ref.ID); err != nil {
		return false, err
	}
	// Clear this attempt's wait before publishing the wake-up. A new
	// attempt may reuse the name as soon as the transaction commits.
	if err := c.endWaitTx(ctx, tx, ref.Aggregate, ref.Namespace, ref.ID, AgentWait(ref.Agent)); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// agentOpen reports whether the request a job was offered for is still
// open.
func (c *Client) agentOpen(ctx context.Context, ref agentRef) (bool, error) {
	var open bool
	err := c.db.QueryRow(ctx, `SELECT status='requested' AND deadline > clock_timestamp() FROM loom_agents
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND name=$5 AND attempt=$6`,
		c.reg.Service, ref.Aggregate, ref.Namespace, ref.ID, ref.Agent, ref.Attempt).Scan(&open)
	if errors.Is(err, ErrNoRows) {
		return false, nil
	}
	return open, err
}

// refOf reads loom's ref from a job's refs; ok is false for a job loom
// did not offer.
func refOf(refs json.RawMessage) (agentRef, bool) {
	var outer struct {
		Loom *agentRef `json:"loom"`
	}
	if json.Unmarshal(refs, &outer) != nil || outer.Loom == nil || outer.Loom.Service == "" || outer.Loom.Agent == "" {
		return agentRef{}, false
	}
	return *outer.Loom, true
}

// MeshHookService is the loom service a Mesh hook body is for, read from
// the job's refs; empty for a job no loom service offered. A gateway
// routing hooks among services reads it (graphql.MeshHooks).
func MeshHookService(body []byte) string {
	var b struct {
		Job struct {
			Refs json.RawMessage `json:"refs"`
		} `json:"job"`
	}
	if json.Unmarshal(body, &b) != nil {
		return ""
	}
	ref, _ := refOf(b.Job.Refs)
	return ref.Service
}

// MeshHook receives Mesh's job hooks for the service's agents, at the
// URL its catalogue names for hooks.jobs: mount it where the gateway
// faces Mesh, e.g. mux.Handle("POST /hooks/mesh", cli.MeshHook()).
//
// A body not signed under Config.MeshHookSecret is 401 and one that is
// not a feed entry 400 — both final for Mesh. A job.ended entry for an
// agent's open request settles it (finished, or failed for any other
// nonempty end). For timed requests job.taken records the first start.
// If a deadline change needs a wait that is already gone, the hook gets
// 200 and the request stays unchanged. A late job.ended with a nonempty
// end can confirm termination without changing the timeout, even if the
// end value is unfamiliar. For untimed attempts, it records termination
// evidence for a numbered follow-up without scheduling another look.
// Unrelated entries are acknowledged without changing the request. A job.confirm
// ask is answered run while the request is open, cancel once it is not.
// A failure to record is 500, and a client that was closed 503. Mesh retries both.
func (c *Client) MeshHook() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "post a hook", http.StatusMethodNotAllowed)
			return
		}
		if len(c.meshSecret) == 0 {
			http.Error(w, "no Mesh hook secret is configured (Config.MeshHookSecret)", http.StatusServiceUnavailable)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, mesh.MaxHookBody+1))
		if err != nil || len(body) > mesh.MaxHookBody {
			http.Error(w, "reading the body", http.StatusBadRequest)
			return
		}
		if !mesh.Verify(c.meshSecret, body, r.Header.Get(mesh.HeaderSignature)) {
			http.Error(w, "X-Mesh-Signature is not this product's", http.StatusUnauthorized)
			return
		}
		ctx := r.Context()
		var probe struct {
			Seq   int64  `json:"seq"`
			Event string `json:"event"`
		}
		if err := json.Unmarshal(body, &probe); err == nil && probe.Seq == 0 && probe.Event == mesh.EventJobConfirm {
			var ask mesh.ConfirmAsk
			if err := json.Unmarshal(body, &ask); err != nil {
				http.Error(w, "not a job.confirm ask", http.StatusBadRequest)
				return
			}
			reply := mesh.ConfirmReply{Answer: "run"}
			if ref, ok := refOf(ask.Job.Refs); ok && ref.Service == c.reg.Service {
				if open, err := c.agentOpen(ctx, ref); err == nil && !open {
					reply = mesh.ConfirmReply{Answer: "cancel", Reason: "loom: the agent's request is no longer open"}
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(reply)
			return
		}
		var change mesh.JobChange
		if err := json.Unmarshal(body, &change); err != nil || change.Seq <= 0 || change.Event == "" {
			http.Error(w, "not a feed entry with a seq and an event", http.StatusBadRequest)
			return
		}
		if ev := r.Header.Get(mesh.HeaderEvent); ev != "" && ev != change.Event {
			http.Error(w, "X-Mesh-Event is not the body's event", http.StatusBadRequest)
			return
		}
		ref, ok := refOf(change.Job.Refs)
		if !ok || ref.Service != c.reg.Service {
			w.WriteHeader(http.StatusOK)
			return
		}
		ctx, leave, err := c.enter(ctx, "mesh hook")
		if err != nil { // Mesh sends it again, to an instance that is open
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		defer leave()
		switch change.Event {
		case mesh.EventJobTaken:
			_, err = c.observeAgent(ctx, ref, AgentObservation{Kind: AgentStarted, JobID: change.Job.ID}, true)
			if errors.Is(err, ErrWorkflowInactive) {
				// The observation rolled back because its wait is gone. Acknowledge
				// delivery so Mesh can move on to subsequent hooks.
				err = nil
			}
		case mesh.EventJobEnded:
			if change.Outcome != nil {
				_, err = c.settleAgent(ctx, ref, change.Job.ID, *change.Outcome)
			}
		}
		if err != nil {
			c.log.ErrorContext(ctx, "recording an agent observation failed: Mesh retries the hook", "agent", ref.Agent, "job", change.Job.ID, "error", err)
			http.Error(w, "recording the observation failed", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}
