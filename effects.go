package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

// Effects are journaled external calls — the outbox's cousin for the
// request/response direction. Everything else in the runtime is safe to
// retry; a call to the outside world (an IRS transmission, a payment
// capture) is not. A process reaction wraps such a call in Once:
//
//	receipt, err := loom.Once(ctx, "iris_transmit", func(ctx context.Context) (string, error) {
//		return irs.Transmit(ctx, payload)
//	})
//
// The claim row commits before fn runs; success commits the result. A
// reaction retry (or a bus redelivery) replays the journaled result instead
// of calling again. If fn returns an error the effect is marked failed and
// the next attempt re-runs it — returning an error is the handler asserting
// the call did not happen.
//
// The settle write is decoupled from the reaction's own cancellation
// (context.WithoutCancel): once fn has returned, the outcome is a settled
// fact, and a per-step deadline that fires while the call was in flight
// must not turn it back into doubt. Only the call itself sees the
// reaction's ctx; recording what it did always completes.
//
// A crash between claim and settle leaves the effect in doubt: the call may
// or may not have executed. Two declarations let the runtime settle that
// doubt itself, before anyone is paged:
//
//   - `effect notify_customer @idempotent` says the call is safe to repeat,
//     so a claim left running simply re-runs.
//   - a Config.Reconcile hook for the effect asks the other side: "it
//     executed, here is the result" settles the row done and Once replays
//     that result; "it did not" re-runs the call.
//
// Otherwise (or when the hook errs) Once refuses to re-run it — the
// reaction parks to dead letters — until an operator settles the question
// (check with the other side, then ResolveEffect / POST /effects/resolve,
// with redrive: true to re-run the parked reaction in the same call).
// At-most-once, with loud ambiguity instead of silent repeats.
//
// A failed effect can become obsolete: a later delivery of the same event
// succeeds and does not make the call. That delivery marks it superseded
// (retireEffects). The row keeps its error, attempts and times, and is no
// longer an active failure. If a further delivery does make the call, it
// runs as after a failure.
//
// The schema declares which effects a process performs (`effect
// iris_transmit` in its process block); an undeclared key is an error, not
// a fresh journal identity.

// EffectInDoubtError means the journal has no definite outcome for an
// attempt. A provider lookup or an operator can resolve the uncertainty.
type EffectInDoubtError struct {
	Scope string
	Key   string
	// Reconcile is the error from a provider lookup or a Reconcile hook
	// that could not tell what happened.
	Reconcile error
}

func (e *EffectInDoubtError) Error() string {
	msg := fmt.Sprintf("loom: effect %s %s is in doubt (an earlier attempt may have executed the call) — resolve it, then redrive", e.Scope, e.Key)
	if e.Reconcile != nil {
		msg += fmt.Sprintf("; reconcile failed: %v", e.Reconcile)
	}
	return msg
}

// ReconcileFunc answers, for an effect left in doubt, whether the external
// call actually executed — typically by asking the other side (a lookup by
// the idempotency key the call carried). scope and key identify the journal
// row (key is the full Once key, "/suffix" and all). executed=true with the
// call's result settles the effect done and Once returns that result, as if
// it had been journaled; executed=false re-runs the call. An error leaves
// the effect in doubt for an operator, exactly as without a hook.
//
// The result must be the JSON encoding of Once's T; nil records null.
type ReconcileFunc func(ctx context.Context, scope, key string) (result json.RawMessage, executed bool, err error)

type effectScope struct {
	c     *Client
	p     *ReactorDef
	scope string
	// a is the attempt whose effects these are, which has to be the delivery's
	// for each of them (workflow_attempt.go). A replay has none.
	a      *attempt
	target EffectIntent
	// plan is set while a plan runs the reaction: the calls it reaches
	// are noted and not made (plans.go)
	plan *plannedEffects
	// refused is set once a replay has refused a call of the reaction
	// (replay_isolation.go)
	refused error
	// undecoded are the events that did not decode in the reaction, or in one that runs inside it, whose outer this is: an effect here can
	// have the error of that one.
	undecoded undecodedNotes
	outer     *effectScope
	invoked   []string   // the keys this reaction called
	mu        sync.Mutex // guards refused, invoked and what plan has: a reaction can make calls side by side
}

type effectScopeKey struct{}

// effectSink keeps the scope of the last reaction under a context that has no
// attempt, for retireEffects.
type effectSink struct {
	mu sync.Mutex
	es *effectScope
}

type effectSinkKey struct{}

func (s *effectSink) scope() *effectScope {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.es
}

func withEffectScope(ctx context.Context, c *Client, p *ReactorDef, evt *Event) context.Context {
	ctx, _ = newEffectScope(ctx, c, p, evt)
	return ctx
}

func newEffectScope(ctx context.Context, c *Client, p *ReactorDef, evt *Event) (context.Context, *effectScope) {
	scope := fmt.Sprintf("process:%s/%s:%d", p.Name, evt.Service, evt.GlobalSeq)
	a := attemptOf(ctx)
	// a replay's effects are its own: calling the outside world again
	// is what it is for (replay.go)
	if id, ok := ctx.Value(replayKey{}).(string); ok {
		scope, a = "replay:"+id+"/"+scope, nil
	}
	outer, _ := ctx.Value(effectScopeKey{}).(*effectScope)
	es := &effectScope{
		c: c, p: p, scope: scope, a: a, outer: outer,
		target: EffectIntent{Namespace: evt.Namespace, AggregateType: evt.AggregateType, AggregateID: evt.AggregateID},
	}
	if a != nil && outer == nil {
		a.mu.Lock()
		a.reacted = es // the last reaction's, for retireEffects
		a.mu.Unlock()
	}
	if sink, _ := ctx.Value(effectSinkKey{}).(*effectSink); sink != nil && outer == nil {
		sink.mu.Lock()
		sink.es = es
		sink.mu.Unlock()
	}
	return context.WithValue(ctx, effectScopeKey{}, es), es
}

func effectCallScope(ctx context.Context, api, key string) (*effectScope, error) {
	es, ok := ctx.Value(effectScopeKey{}).(*effectScope)
	if !ok {
		return nil, fmt.Errorf("loom: %s(%q) outside a process reaction — effects belong to processes", api, key)
	}
	if !es.p.declaresEffect(key) {
		return nil, fmt.Errorf("loom: process %s does not declare effect %q — add `effect %s` to its schema block", es.p.Name, key, effectName(key))
	}

	// a plan makes no outside call: it notes the one it reached, and the
	// reaction ends here
	if es.plan != nil {
		es.mu.Lock()
		defer es.mu.Unlock()
		es.plan.reached = append(es.plan.reached, key)
		return nil, &errPlannedEffect{key: key}
	}
	es.mu.Lock()
	es.invoked = append(es.invoked, key)
	es.mu.Unlock()
	return es, nil
}

// errorText is the text of an effect's error for its record. The error is asked for that alone, as in v0.223.0, since it goes to the reaction. It has no
// hiddenError: none is given to the service.
func (es *effectScope) errorText(err error) string {
	return storableText(es.undecoded.in(asked(err).Error()))
}

func (es *effectScope) startEffect(ctx context.Context, key string) (context.Context, func(string, error)) {
	tel := es.c.tel
	ctx, end := tel.span(ctx, "loom.effect", attribute.String("loom.effect", effectName(key)))
	return ctx, func(o string, err error) {
		if o != "" {
			tel.count(ctx, tel.effects, 1, attribute.String("loom.effect", effectName(key)), attribute.String("loom.outcome", o))
		}
		end(err)
	}
}

// Once executes fn at most once for the current reaction step, keyed by the
// event being reacted to plus key. The result must be JSON-serializable.
// A callback error asserts non-execution. Use OnceReconciled when acceptance
// can be ambiguous. A "name/suffix" key separates calls of the same kind.
func Once[T any](ctx context.Context, key string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	es, err := effectCallScope(ctx, "Once", key)
	if err != nil {
		return zero, err
	}
	// Counted by itself too: a reaction can leave a goroutine behind with it.
	ctx, leave, err := es.c.enter(ctx, "effect")
	if err != nil {
		return zero, err
	}
	defer leave()
	ctx, outcome := es.startEffect(ctx, key)

	replay, run, err := es.c.claimEffect(ctx, es.p, es.scope, key)
	if err != nil {
		var doubt *EffectInDoubtError
		if errors.As(err, &doubt) {
			outcome("in_doubt", err)
		} else {
			outcome("", err)
		}
		return zero, err
	}
	if !run {
		es.c.replayedEffect(es.scope, key)
		outcome("replayed", nil)
		if err := json.Unmarshal(replay, &zero); err != nil {
			return zero, fmt.Errorf("loom: effect %s %s: journaled result does not decode: %w", es.scope, key, err)
		}
		return zero, nil
	}

	if es.c.isolated != nil {
		err := es.refuseEffect(liveOnce, key, "")
		outcome("", err)
		return zero, err
	}
	out, err := fn(ctx)
	// fn has returned a definite answer, so the settle write must land even
	// if the reaction's own ctx died while the call was in flight — a
	// per-step deadline that fires as the call returns would otherwise
	// leave the row 'running', in doubt over a settled question
	settleCtx := context.WithoutCancel(ctx)
	if err != nil {
		defer outcome("failed", err)
		if serr := es.c.settleEffect(settleCtx, es.scope, key, nil, es.errorText(err)); serr != nil {
			return zero, errorf("loom: effect %s %s failed (%w) and the journal write also failed: %v", es.scope, key, err, serr)
		}
		return zero, err
	}
	raw, err := json.Marshal(out)
	if err != nil {
		outcome("executed", err)
		return zero, fmt.Errorf("loom: effect %s %s: result does not serialize: %w", es.scope, key, err)
	}
	// if this write fails the effect stays 'running': in doubt, never
	// silently re-executed
	if err := es.c.settleEffect(settleCtx, es.scope, key, raw, ""); err != nil {
		outcome("executed", err)
		return zero, fmt.Errorf("loom: effect %s %s executed but recording the result failed: %w", es.scope, key, err)
	}
	outcome("executed", nil)
	return out, nil
}

// Do is Once for calls with no result worth journaling.
func Do(ctx context.Context, key string, fn func(context.Context) error) error {
	_, err := Once(ctx, key, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, fn(ctx)
	})
	return err
}

func (p *ReactorDef) declaresEffect(key string) bool {
	return contains(p.Effects, effectName(key))
}

func (p *ReactorDef) idempotentEffect(key string) bool {
	return contains(p.IdempotentEffects, effectName(key))
}

func (r *Registry) declaresEffect(name string) bool {
	for _, p := range r.Processes {
		if p.declaresEffect(name) || slices.ContainsFunc(p.Carried, func(v ReactionDef) bool { return contains(v.Effects, name) }) {
			return true
		}
	}
	return false
}

func effectName(key string) string {
	if i := strings.IndexByte(key, '/'); i > 0 {
		return key[:i]
	}
	return key
}

// claimEffect wins, replays, or refuses one execution slot. The claim is
// its own committed write so a crash mid-call leaves evidence, the call's span
// included (OnEffectInDoubt).
//
// In a replay it claims nothing, and run says that the call is the next thing to do: Once
// refuses it there, so it does not matter what becomes of the row meanwhile.
func (c *Client) claimEffect(ctx context.Context, p *ReactorDef, scope, key string) (replay json.RawMessage, run bool, err error) {
	var a *attempt
	es, _ := ctx.Value(effectScopeKey{}).(*effectScope)
	if es != nil && es.scope == scope {
		a = es.a
	}
	if c.isolated == nil {
		cond, args := a.fence(c.reg.Service, scope, key, p.effectVersion(), storedTrace(ctx))
		tag, err := c.db.Exec(ctx, `
			INSERT INTO loom_effects (service, scope, key, status, definition_version, ended, started_at, trace)
			SELECT $1::text,$2::text,$3::text,'running',$4::int,0,clock_timestamp(),$5::text WHERE `+cond+`
			ON CONFLICT DO NOTHING`, args...)
		if err != nil {
			return nil, false, err
		}
		if tag.RowsAffected() == 1 {
			a.claimed(key)
			return nil, true, nil
		}
	}

	var status string
	var result []byte
	var providerKey *string
	var held bool
	cond, args := a.fence(c.reg.Service, scope, key)
	err = c.db.QueryRow(ctx, `
		SELECT status, result, provider_key, `+cond+` FROM loom_effects WHERE service=$1 AND scope=$2 AND key=$3`,
		args...).Scan(&status, &result, &providerKey, &held)
	if c.isolated != nil && errors.Is(err, ErrNoRows) {
		err := a.stands(ctx, c.db)
		return nil, err == nil, err
	}
	if a != nil && (errors.Is(err, ErrNoRows) || err == nil && !held) {
		return nil, false, a.lost(ctx, c.db)
	}
	if err != nil {
		return nil, false, err
	}
	if providerKey != nil && status != "done" {
		return nil, false, Persistent(fmt.Errorf("loom: effect %s %s requires OnceReconciled", scope, key))
	}
	switch status {
	case "done":
		return result, false, nil
	case "failed", "superseded":
		// the previous attempt asserted the call did not happen: re-claim
		return c.reclaimEffect(ctx, a, scope, key, status)
	case "running":
		// an earlier attempt claimed and never settled: in doubt, unless
		// the schema or a hook can say what happened
		if p.idempotentEffect(key) {
			c.log.InfoContext(ctx, "re-running unsettled @idempotent effect", "scope", scope, "key", key)
			return c.reclaimEffect(ctx, a, scope, key, "running")
		}
		hook := c.reconcile[effectName(key)]
		if hook == nil {
			c.markInDoubt(ctx, scope, key)
			return nil, false, &EffectInDoubtError{Scope: scope, Key: key}
		}
		if c.isolated != nil {
			return nil, false, es.refuseEffect(liveHook+".Reconcile", key, "")
		}
		result, executed, herr := hook(ctx, scope, key)
		if herr != nil {
			c.markInDoubt(ctx, scope, key)
			return nil, false, &EffectInDoubtError{Scope: scope, Key: key, Reconcile: herr}
		}
		if !executed {
			c.log.InfoContext(ctx, "reconcile: unsettled effect did not execute, re-running", "scope", scope, "key", key)
			return c.reclaimEffect(ctx, a, scope, key, "running")
		}
		if result == nil {
			result = json.RawMessage("null")
		}
		c.log.InfoContext(ctx, "reconcile: unsettled effect executed, settling done", "scope", scope, "key", key)
		if err := c.settleEffect(context.WithoutCancel(ctx), scope, key, result, ""); err != nil {
			return nil, false, fmt.Errorf("loom: effect %s %s reconciled as executed but recording the result failed: %w", scope, key, err)
		}
		return result, false, nil
	default:
		return nil, false, &EffectInDoubtError{Scope: scope, Key: key}
	}
}

// reclaimEffect takes the execution slot back from a row in status from:
// one more attempt, running again. In a replay it stays as it is (claimEffect).
func (c *Client) reclaimEffect(ctx context.Context, a *attempt, scope, key, from string) (replay json.RawMessage, run bool, err error) {
	if c.isolated != nil {
		return nil, true, nil
	}
	cond, args := a.fence(c.reg.Service, scope, key, from, storedTrace(ctx))
	tag, err := c.db.Exec(ctx, `
		UPDATE loom_effects SET status='running', ended=coalesce(ended, attempts), attempts=attempts+1, error='', started_at=clock_timestamp(), settled_at=NULL,
			in_doubt_at=NULL, doubt_notified_at=NULL, trace=$5
		WHERE service=$1 AND scope=$2 AND key=$3 AND status=$4 AND `+cond, args...)
	if err != nil {
		return nil, false, err
	}
	if tag.RowsAffected() == 1 {
		a.claimed(key)
		return nil, true, nil
	}
	if err := a.stands(ctx, c.db); err != nil {
		return nil, false, err
	}
	// lost the re-claim race to a concurrent runner
	return nil, false, &EffectInDoubtError{Scope: scope, Key: key}
}

func (c *Client) settleEffect(ctx context.Context, scope, key string, result []byte, errMsg string) error {
	status := "done"
	if errMsg != "" {
		status = "failed"
	}
	// A call that fails after an operator answered for it (resolveEffect) can be made
	// again, and its attempt has yet to end after all.
	_, err := c.db.Exec(ctx, `
		UPDATE loom_effects SET status=$4, result=$5, error=$6, settled_at=now(), in_doubt_at=NULL, doubt_notified_at=NULL,
			ended=CASE WHEN $4='failed' AND status='done' AND attempts=1 THEN 0 ELSE ended END
		WHERE service=$1 AND scope=$2 AND key=$3`,
		c.reg.Service, scope, key, status, result, errMsg)
	return err
}

// retireEffects ends a delivery that succeeded: the effects of its scope that
// failed before and that es, its last reaction, did not call are superseded.
// Effects in doubt stay so. It is part of recording the delivery, so on an
// error the delivery is not recorded either and comes again.
func (c *Client) retireEffects(ctx context.Context, q dbConn, es *effectScope) error {
	rows, err := q.Query(ctx, `
		SELECT key, attempts FROM loom_effects WHERE service=$1 AND scope=$2 AND status='failed'`,
		c.reg.Service, es.scope)
	if err != nil {
		return err
	}
	failed, err := collectRows(rows, func(row ScanRow) (r EffectRecord, err error) {
		err = row.Scan(&r.Key, &r.Attempts)
		return r, err
	})
	if err != nil {
		return err
	}
	es.mu.Lock()
	defer es.mu.Unlock()
	for _, r := range failed {
		if contains(es.invoked, r.Key) {
			continue
		}
		// a newer attempt is not this delivery's to retire
		if _, err := q.Exec(ctx, `
			UPDATE loom_effects SET status='superseded'
			WHERE service=$1 AND scope=$2 AND key=$3 AND attempts=$4 AND status='failed'`,
			c.reg.Service, es.scope, r.Key, r.Attempts); err != nil {
			return err
		}
	}
	return nil
}

// EffectRecord is one journal row, as listed by Effects and the /effects
// endpoint.
type EffectRecord struct {
	Scope       string          `json:"scope"`
	Key         string          `json:"key"`
	Status      string          `json:"status"`
	Result      json.RawMessage `json:"result,omitempty"`
	Error       string          `json:"error,omitempty"`
	Attempts    int             `json:"attempts"`
	StartedAt   time.Time       `json:"started_at"`
	SettledAt   *time.Time      `json:"settled_at,omitempty"`
	ProviderKey string          `json:"provider_key,omitempty"`
	InDoubtAt   *time.Time      `json:"in_doubt_at,omitempty"`
}

func scanEffectRecord(row ScanRow) (EffectRecord, error) { return scanEffectRecordWith(row) }

// scanEffectRecordWith also scans the columns selected after a record's.
func scanEffectRecordWith(row ScanRow, more ...any) (r EffectRecord, err error) {
	var result []byte
	err = row.Scan(append([]any{&r.Scope, &r.Key, &r.Status, &result, &r.Error, &r.Attempts, &r.StartedAt, &r.SettledAt, &r.ProviderKey, &r.InDoubtAt}, more...)...)
	r.Result = result
	return r, err
}

// Effects lists journal rows, optionally filtered by status
// (running/done/failed/superseded), newest first.
func (c *Client) Effects(ctx context.Context, status string, limit int) ([]EffectRecord, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	rows, err := c.db.Query(ctx, `
		SELECT scope, key, status, result, error, attempts, started_at, settled_at, COALESCE(provider_key,''), in_doubt_at
		FROM loom_effects
		WHERE service=$1 AND ($2 = '' OR status=$2)
		ORDER BY started_at DESC
		LIMIT $3`,
		c.reg.Service, status, limit)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, scanEffectRecord)
}

// ResolveOptions tunes ResolveEffect.
type ResolveOptions struct {
	// Redrive re-runs the dead letter the in-doubt effect parked, in the
	// same call, once the resolve has landed — the operator's two steps
	// in the one order that works.
	Redrive bool
}

// ResolveEffect settles an in-doubt effect after the operator has checked
// what actually happened on the other side. A non-nil result records the
// call as done with that result; nil records it as failed (the call did not
// happen), letting a redrive re-run it. With ResolveOptions{Redrive: true}
// the parked reaction is redriven too (see ResolveEffectRedrive).
func (c *Client) ResolveEffect(ctx context.Context, scope, key string, result json.RawMessage, opts ...ResolveOptions) error {
	ctx, leave, err := c.enter(ctx, "resolve effect")
	if err != nil {
		return err
	}
	defer leave()
	var o ResolveOptions
	for _, opt := range opts {
		o.Redrive = o.Redrive || opt.Redrive
	}
	if !o.Redrive {
		return c.resolveEffect(ctx, scope, key, result)
	}
	_, err = c.ResolveEffectRedrive(ctx, scope, key, result)
	return err
}

// ResolveEffectRedrive resolves an in-doubt effect, then redrives the dead
// letter its reaction parked: the letter whose runner is the effect's
// process and whose envelope is the event the effect's scope names. It
// returns the redriven letter's id, or 0 when there was none to redrive (the
// reaction had not parked yet, and its next retry sees the resolution; or
// the letter was dismissed, and nothing runs). The
// resolve stands even if the redrive fails — the dead letter stays, and a
// plain redrive retries it.
func (c *Client) ResolveEffectRedrive(ctx context.Context, scope, key string, result json.RawMessage) (letterID int64, err error) {
	ctx, leave, err := c.enter(ctx, "resolve effect")
	if err != nil {
		return 0, err
	}
	defer leave()
	if err := c.resolveEffect(ctx, scope, key, result); err != nil {
		return 0, err
	}
	return c.redriveEffectLetter(ctx, scope, key)
}

func (c *Client) redriveEffectLetter(ctx context.Context, scope, key string) (letterID int64, err error) {
	process, service, seq, ok := parseEffectScope(scope)
	if !ok {
		return 0, fmt.Errorf("loom: effect %s %s resolved, but its scope names no process reaction to redrive", scope, key)
	}
	err = c.db.QueryRow(ctx, `
		SELECT id FROM loom_dead_letters
		WHERE service=$1 AND runner=$2 AND `+c.letterIs(3)+`
		ORDER BY id ASC
		LIMIT 1`,
		c.reg.Service, "process:"+process, delivery{service: service, seq: seq}.key()).Scan(&letterID)
	if errors.Is(err, ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("loom: effect %s %s resolved, but finding its dead letter failed: %w", scope, key, err)
	}
	if err := c.RedriveDeadLetter(ctx, letterID); err != nil {
		return letterID, fmt.Errorf("loom: effect %s %s resolved, but redriving dead letter %d failed: %w", scope, key, letterID, err)
	}
	return letterID, nil
}

// parseEffectScope splits the scope withEffectScope builds,
// "process:<name>/<service>:<global_seq>".
func parseEffectScope(scope string) (process, service string, seq int64, ok bool) {
	rest, ok := strings.CutPrefix(scope, "process:")
	if !ok {
		return "", "", 0, false
	}
	process, rest, ok = strings.Cut(rest, "/")
	if !ok {
		return "", "", 0, false
	}
	i := strings.LastIndexByte(rest, ':')
	if i < 0 {
		return "", "", 0, false
	}
	seq, err := strconv.ParseInt(rest[i+1:], 10, 64)
	if err != nil {
		return "", "", 0, false
	}
	return process, rest[:i], seq, true
}

func (c *Client) resolveEffect(ctx context.Context, scope, key string, result json.RawMessage) error {
	var tag CommandTag
	var err error
	if result != nil {
		// The call was made, so nothing is left of it that a move of the delivery has to
		// wait for (moveDeliveryTo). If there were several, any of them may go on. And
		// one that was not made yet still can be, by a caller that stalled: that lapses.
		tag, err = c.db.Exec(ctx, `
			UPDATE loom_effects SET status='done', result=$4, error='', settled_at=now(),
				ended=CASE WHEN attempts=1 THEN 1 ELSE ended END, submit_until=NULL, in_doubt_at=NULL, doubt_notified_at=NULL
			WHERE service=$1 AND scope=$2 AND key=$3 AND status='running'
				AND (submit_until IS NULL OR submit_until <= now())`,
			c.reg.Service, scope, key, []byte(result))
	} else {
		tag, err = c.db.Exec(ctx, `
			UPDATE loom_effects SET status='failed', error='resolved by operator: call did not execute', settled_at=now(),
				submit_until=NULL, in_doubt_at=NULL, doubt_notified_at=NULL
			WHERE service=$1 AND scope=$2 AND key=$3 AND status='running'
				AND (submit_until IS NULL OR submit_until <= now())`,
			c.reg.Service, scope, key)
	}
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var status string
	var until *time.Time
	err = c.db.QueryRow(ctx, `
		SELECT status, submit_until FROM loom_effects WHERE service=$1 AND scope=$2 AND key=$3`,
		c.reg.Service, scope, key).Scan(&status, &until)
	if errors.Is(err, ErrNoRows) {
		return fmt.Errorf("loom: no effect %s %s", scope, key)
	}
	if err != nil {
		return err
	}
	if status == "running" && until != nil {
		return fmt.Errorf("loom: effect %s %s has an active submission lease until %s",
			scope, key, until.UTC().Format(time.RFC3339Nano))
	}
	return fmt.Errorf("loom: effect %s %s is %s, not in doubt", scope, key, status)
}
