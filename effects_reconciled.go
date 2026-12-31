package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// EffectIntent is the durable request passed to the provider adapter. Send
// ProviderKey as the provider's idempotency key and look up acceptance by
// the same key. Payload is the application-supplied JSON for the request.
type EffectIntent struct {
	ProviderKey   string          `json:"-"`
	Namespace     string          `json:"namespace"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   uuid.UUID       `json:"aggregate_id"`
	Payload       json.RawMessage `json:"payload"`
}

// EffectAcceptance is what a provider lookup can establish about a request.
type EffectAcceptance uint8

const (
	// EffectUnknown means acceptance cannot be established.
	EffectUnknown EffectAcceptance = iota
	// EffectAccepted means the provider accepted the request and returned its receipt.
	EffectAccepted
	// EffectAbsent means the provider can establish that it did not accept the request.
	EffectAbsent
)

// ErrEffectInProgress means a competing attempt owns the submission or has
// changed the journal since it was read. The reaction can retry.
var ErrEffectInProgress = errors.New("loom: effect submission is in progress or changed concurrently")

type effectSubmissionPending struct {
	doubt *EffectInDoubtError
	until time.Time
}

func (e *effectSubmissionPending) Error() string {
	return fmt.Sprintf("loom: effect %s %s is in doubt: submission lease is active until %s",
		e.doubt.Scope, e.doubt.Key, e.until.UTC().Format(time.RFC3339Nano))
}

func (e *effectSubmissionPending) Unwrap() []error {
	return []error{e.doubt, ErrEffectInProgress}
}

func submissionRetryAt(err error) (time.Time, bool) {
	var pending *effectSubmissionPending
	if errors.As(err, &pending) {
		return pending.until, true
	}
	return time.Time{}, false
}

// An inconclusive lookup should go straight to durable backoff or parking.
// Asking again immediately would usually observe the same provider state.
type effectLookupUncertain struct{ *EffectInDoubtError }

func (e *effectLookupUncertain) Unwrap() error { return e.EffectInDoubtError }

type effectNotExecutedError struct{ error }

func (e *effectNotExecutedError) Unwrap() error { return e.error }

// EffectNotExecuted marks a submit error as proof that the provider did
// not accept the request. A timeout or lost response does not establish
// this. EffectNotExecuted(nil) returns nil.
func EffectNotExecuted(err error) error {
	if err == nil {
		return nil
	}
	return &effectNotExecutedError{err}
}

// The lease keeps another reaction from resubmitting while the current
// attempt is active. A provider must deduplicate the stable key even if
// an expired attempt resumes or its request is still in transit.
const effectSubmitLease = 30 * time.Second

// OnceReconciled runs a declared process effect with a durable intent and
// provider idempotency key. A nil submit error records a receipt. Any submit
// error other than EffectNotExecuted leaves acceptance uncertain. An
// interrupted or uncertain attempt is looked up before another submission.
// An active submission lease delays delivery durably until it expires.
// An inconclusive lookup leaves the effect in doubt and uses the process's
// configured durable retry or dead-letter redrive policy, if any.
//
// Use the same JSON payload on retries. The provider must deduplicate
// submissions by key for as long as Loom can retry. Callbacks run outside
// a database transaction. The receipt must be JSON-serializable.
func OnceReconciled[T any](ctx context.Context, key string, payload json.RawMessage,
	submit func(context.Context, EffectIntent) (T, error),
	lookup func(context.Context, EffectIntent) (T, EffectAcceptance, error),
) (out T, err error) {
	es, err := effectCallScope(ctx, "OnceReconciled", key)
	if err != nil {
		return out, err
	}
	if submit == nil || lookup == nil {
		return out, fmt.Errorf("loom: effect %s %s requires submit and lookup callbacks", es.scope, key)
	}

	ctx, leave, err := es.c.enter(ctx, "effect")
	if err != nil {
		return out, err
	}
	defer leave()
	ctx, finish := es.startEffect(ctx, key)
	var outcome string
	defer func() { finish(outcome, err) }()

	e := effectSubmission{effectScope: es, key: key}
	row, err := e.reserve(ctx, payload)
	if err != nil {
		return out, err
	}

	// A replay goes the same way, writes nothing to the journal but that a submission under way is in
	// doubt, and is refused where either callback would be called.
	replaying := es.c.isolated != nil
	switch row.status {
	case "done":
		es.c.replayedEffect(es.scope, key)
		if err := json.Unmarshal(row.result, &out); err != nil {
			return out, fmt.Errorf("loom: effect %s %s: journaled result does not decode: %w", es.scope, key, err)
		}
		outcome = "replayed"
		return out, nil
	case "running":
		if row.submitUntil != nil && (row.active || !replaying) {
			outcome = "in_doubt"
			if err := e.markUnsettledSubmission(ctx); err != nil {
				return out, err
			}
		}
		if row.active {
			return out, &effectSubmissionPending{doubt: &EffectInDoubtError{Scope: es.scope, Key: key}, until: *row.submitUntil}
		}
		if replaying {
			return out, es.refuseEffect(liveLookup, key, e.intent.ProviderKey)
		}
		// The adapter must see the stored bytes. Keep them intact if the
		// lookup uses its copy as scratch space and then permits submission.
		query := e.intent
		query.Payload = bytes.Clone(query.Payload)
		receipt, state, lookupErr := lookup(ctx, query)
		if lookupErr != nil || (state != EffectAccepted && state != EffectAbsent) {
			outcome = "in_doubt"
			doubt := &EffectInDoubtError{Scope: es.scope, Key: key, Reconcile: lookupErr}
			if err := e.recordUncertainty(ctx, false, lookupErr); err != nil {
				return out, errors.Join(doubt, err)
			}
			return out, &effectLookupUncertain{doubt}
		}
		if state == EffectAccepted {
			outcome = "replayed"
			err = saveEffectReceipt(ctx, &e, false, receipt)
			if err != nil {
				return out, err
			}
			return receipt, nil
		}
		fallthrough
	case "failed", "superseded":
		if !replaying {
			if err := e.reclaim(ctx, row.status); err != nil {
				return out, err
			}
		}
	case "new":
		// The insert already claimed the submission slot.
	default:
		return out, fmt.Errorf("loom: effect %s %s has unexpected status %q", es.scope, key, row.status)
	}

	if replaying {
		return out, es.refuseEffect(liveSubmit, key, e.intent.ProviderKey)
	}
	submitCtx, cancel := context.WithTimeout(ctx, effectSubmitLease)
	defer cancel()
	receipt, submitErr := submit(submitCtx, e.intent)
	if submitErr == nil {
		outcome = "executed"
		if err := saveEffectReceipt(ctx, &e, true, receipt); err != nil {
			return out, err
		}
		return receipt, nil
	}
	var declined *effectNotExecutedError
	if errors.As(submitErr, &declined) {
		outcome = "failed"
		if err := e.writeOutcome(ctx, true, "failed", nil, e.errorText(submitErr)); err != nil {
			return out, errors.Join(submitErr, err)
		}
		return out, submitErr
	}
	outcome = "in_doubt"
	doubt := &EffectInDoubtError{Scope: es.scope, Key: key}
	if err := e.recordUncertainty(ctx, true, submitErr); err != nil {
		return out, errors.Join(doubt, submitErr, err)
	}
	return out, errors.Join(doubt, submitErr)
}

type effectSubmission struct {
	*effectScope
	key     string
	attempt int
	intent  EffectIntent
}

type effectSubmissionRow struct {
	status      string
	result      []byte
	submitUntil *time.Time
	active      bool
}

// reserve commits the request before either adapter callback sees it. Done
// legacy rows (including forked receipts) can replay without a provider key. In a
// replay nothing will be submitted, so nothing is reserved: a request that the journal does
// not have is new.
func (e *effectSubmission) reserve(ctx context.Context, payload json.RawMessage) (row effectSubmissionRow, err error) {
	intent := e.target
	intent.Payload = payload
	raw, err := json.Marshal(intent)
	if err != nil {
		return row, fmt.Errorf("loom: effect %s %s: invalid intent: %w", e.scope, e.key, err)
	}

	service := e.c.reg.Service
	identity, _ := json.Marshal([6]string{service, e.scope, e.key, intent.Namespace, intent.AggregateType, intent.AggregateID.String()})
	digest := sha256.Sum256(identity)
	providerKey := hex.EncodeToString(digest[:])
	if e.c.isolated == nil {
		e.c.mayClaim.Store(true)
		cond, args := e.a.fence(service, e.scope, e.key, providerKey, string(raw), effectSubmitLease.Microseconds(), e.p.effectVersion(), e.c.loopWorker, storedTrace(ctx))
		tag, err := e.c.db.Exec(ctx, claimClock+`
			INSERT INTO loom_effects (service, scope, key, status, provider_key, intent, submit_until, definition_version, ended, started_at,
				submit_worker, submit_worker_until, trace)
			SELECT $1::text,$2::text,$3::text,'running',$4::text,$5::text,claim_clock.at + $6::bigint * interval '1 microsecond',$7::int,0,clock_timestamp(),
				$8::text,claim_clock.at + $6::bigint * interval '1 microsecond',$9::text
			FROM claim_clock WHERE `+cond+`
			ON CONFLICT DO NOTHING`, args...)
		if err != nil {
			return row, err
		}
		if tag.RowsAffected() == 1 {
			row.status, e.attempt = "new", 1
			e.a.claimed(e.key)
		}
	}
	if row.status == "" {
		var storedKey, storedIntent *string
		var held bool
		cond, args := e.a.fence(service, e.scope, e.key)
		err := e.c.db.QueryRow(ctx, `
			SELECT status, result, attempts, provider_key, intent, submit_until, COALESCE(submit_until > now(), false), `+cond+`
			FROM loom_effects WHERE service=$1 AND scope=$2 AND key=$3`, args...).
			Scan(&row.status, &row.result, &e.attempt, &storedKey, &storedIntent, &row.submitUntil, &row.active, &held)
		if e.c.isolated != nil && errors.Is(err, ErrNoRows) {
			row.status, e.intent.ProviderKey = "new", providerKey
			return row, e.a.stands(ctx, e.c.db)
		}
		if e.a != nil && (errors.Is(err, ErrNoRows) || err == nil && !held) {
			return row, e.a.lost(ctx, e.c.db)
		}
		if err != nil {
			return row, err
		}
		if storedKey == nil && row.status == "done" {
			return row, nil
		}
		if storedKey == nil {
			return row, Persistent(fmt.Errorf("loom: effect %s %s has an unsettled Once record without a provider key", e.scope, e.key))
		}
		if storedIntent == nil || *storedIntent != string(raw) {
			return row, Persistent(fmt.Errorf("loom: effect %s %s intent differs from the journal", e.scope, e.key))
		}
		providerKey, raw = *storedKey, []byte(*storedIntent)
	}

	// Use the serialized payload for both the initial submission and recovery.
	if err := json.Unmarshal(raw, &e.intent); err != nil {
		return row, err
	}
	e.intent.ProviderKey = providerKey
	return row, nil
}

func (e *effectSubmission) reclaim(ctx context.Context, from string) error {
	e.c.mayClaim.Store(true)
	cond, args := e.a.fence(e.c.reg.Service, e.scope, e.key, e.attempt, from, effectSubmitLease.Microseconds(), e.c.loopWorker, storedTrace(ctx))
	tag, err := e.c.db.Exec(ctx, claimClock+`
		UPDATE loom_effects SET status='running', ended=coalesce(ended, attempts), attempts=attempts+1, error='', started_at=clock_timestamp(),
			settled_at=NULL, in_doubt_at=NULL, doubt_notified_at=NULL, trace=$8,
			submit_until=claim_clock.at + $6::bigint * interval '1 microsecond',
			submit_worker=$7, submit_worker_until=claim_clock.at + $6::bigint * interval '1 microsecond'
		FROM claim_clock
		WHERE service=$1 AND scope=$2 AND key=$3 AND attempts=$4 AND status=$5 AND `+cond, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		if err := e.a.stands(ctx, e.c.db); err != nil {
			return err
		}
		return ErrEffectInProgress
	}
	e.attempt++
	e.a.claimed(e.key)
	return nil
}

// Keep the existing attempt and lease so the submitter can still settle it.
func (e *effectSubmission) markUnsettledSubmission(ctx context.Context) error {
	tag, err := e.c.db.Exec(ctx, `
		UPDATE loom_effects SET in_doubt_at=coalesce(in_doubt_at, now()),
			error='submission outcome has not been recorded'
		WHERE service=$1 AND scope=$2 AND key=$3 AND attempts=$4 AND status='running' AND submit_until IS NOT NULL`,
		e.c.reg.Service, e.scope, e.key, e.attempt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrEffectInProgress
	}
	return nil
}

func (e *effectSubmission) recordUncertainty(ctx context.Context, submitting bool, cause error) error {
	message := "provider could not establish acceptance"
	if cause != nil {
		message = e.errorText(cause)
	}
	return e.writeOutcome(ctx, submitting, "running", nil, message)
}

func saveEffectReceipt[T any](ctx context.Context, e *effectSubmission, submitting bool, receipt T) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		cause := errorf("receipt does not serialize: %w", err)
		doubt := &EffectInDoubtError{Scope: e.scope, Key: e.key, Reconcile: cause}
		// The encoder's error can quote what is in the receipt, so the record has the types alone.
		if err := e.recordUncertainty(ctx, submitting, fmt.Errorf("receipt does not serialize: %T of a %T", err, receipt)); err != nil {
			return errors.Join(doubt, err)
		}
		return Persistent(doubt)
	}
	return e.writeOutcome(ctx, submitting, "done", raw, "")
}

// A late observation or response can never overwrite a newer attempt or an
// operator's settlement. A submitter must still own its submission slot;
// a lookup can only settle an abandoned or explicitly uncertain slot.
func (e *effectSubmission) writeOutcome(ctx context.Context, submitting bool, status string, result []byte, message string) error {
	tag, err := e.c.db.Exec(context.WithoutCancel(ctx), `
		UPDATE loom_effects SET status=$5, result=$6, error=$7, submit_until=NULL,
			settled_at=CASE WHEN $5='running' THEN NULL ELSE now() END,
			in_doubt_at=CASE WHEN $5='running' THEN coalesce(in_doubt_at, now()) ELSE NULL END,
			doubt_notified_at=CASE WHEN $5='running' THEN doubt_notified_at ELSE NULL END
		WHERE service=$1 AND scope=$2 AND key=$3 AND attempts=$4 AND status='running'
			AND CASE WHEN $8::bool THEN submit_until IS NOT NULL ELSE submit_until IS NULL OR submit_until <= now() END`,
		e.c.reg.Service, e.scope, e.key, e.attempt, status, result, message, submitting)
	if err != nil {
		return fmt.Errorf("loom: recording outcome for effect %s %s: %w", e.scope, e.key, err)
	}
	if tag.RowsAffected() != 1 {
		return ErrEffectInProgress
	}
	return nil
}
