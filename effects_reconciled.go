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
// An unknown lookup, including any lookup error, parks the reaction in doubt.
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

	ctx, finish := es.startEffect(ctx, key)
	var outcome string
	defer func() { finish(outcome, err) }()

	e := effectSubmission{effectScope: es, key: key}
	row, err := e.reserve(ctx, payload)
	if err != nil {
		return out, err
	}

	switch row.status {
	case "done":
		if err := json.Unmarshal(row.result, &out); err != nil {
			return out, fmt.Errorf("loom: effect %s %s: journaled result does not decode: %w", es.scope, key, err)
		}
		outcome = "replayed"
		return out, nil
	case "running":
		if row.active {
			return out, ErrEffectInProgress
		}
		// The adapter must see the stored bytes. Keep them intact if the
		// lookup uses its copy as scratch space and then permits submission.
		query := e.intent
		query.Payload = bytes.Clone(query.Payload)
		receipt, state, lookupErr := lookup(ctx, query)
		if lookupErr != nil || (state != EffectAccepted && state != EffectAbsent) {
			outcome = "in_doubt"
			return out, e.uncertain(ctx, false, lookupErr)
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
	case "failed":
		if err := e.reclaim(ctx, row.status); err != nil {
			return out, err
		}
	case "new":
		// The insert already claimed the submission slot.
	default:
		return out, fmt.Errorf("loom: effect %s %s has unexpected status %q", es.scope, key, row.status)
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
		if err := e.writeOutcome(ctx, true, "failed", nil, submitErr.Error()); err != nil {
			return out, errors.Join(submitErr, err)
		}
		return out, submitErr
	}
	outcome = "in_doubt"
	doubt := &EffectInDoubtError{Scope: es.scope, Key: key}
	if err := e.writeOutcome(ctx, true, "running", nil, submitErr.Error()); err != nil {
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
	status string
	result []byte
	active bool
}

// reserve commits the request before either adapter callback sees it. Done
// legacy rows (including forked receipts) can replay without a provider key.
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
	tag, err := e.c.db.Exec(ctx, `
		INSERT INTO loom_effects (service, scope, key, status, provider_key, intent, submit_until)
		VALUES ($1,$2,$3,'running',$4,$5,now() + $6::bigint * interval '1 microsecond')
		ON CONFLICT DO NOTHING`, service, e.scope, e.key, providerKey, string(raw), effectSubmitLease.Microseconds())
	if err != nil {
		return row, err
	}
	if tag.RowsAffected() == 1 {
		row.status, e.attempt = "new", 1
	} else {
		var storedKey, storedIntent *string
		err := e.c.db.QueryRow(ctx, `
			SELECT status, result, attempts, provider_key, intent, COALESCE(submit_until > now(), false)
			FROM loom_effects WHERE service=$1 AND scope=$2 AND key=$3`, service, e.scope, e.key).
			Scan(&row.status, &row.result, &e.attempt, &storedKey, &storedIntent, &row.active)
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
	tag, err := e.c.db.Exec(ctx, `
		UPDATE loom_effects SET status='running', attempts=attempts+1, error='', started_at=now(),
			settled_at=NULL, in_doubt_at=NULL, doubt_notified_at=NULL,
			submit_until=now() + $6::bigint * interval '1 microsecond'
		WHERE service=$1 AND scope=$2 AND key=$3 AND attempts=$4 AND status=$5`,
		e.c.reg.Service, e.scope, e.key, e.attempt, from, effectSubmitLease.Microseconds())
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrEffectInProgress
	}
	e.attempt++
	return nil
}

func (e *effectSubmission) uncertain(ctx context.Context, submitting bool, cause error) error {
	doubt := &EffectInDoubtError{Scope: e.scope, Key: e.key, Reconcile: cause}
	message := "provider could not establish acceptance"
	if cause != nil {
		message = cause.Error()
	}
	if err := e.writeOutcome(ctx, submitting, "running", nil, message); err != nil {
		return errors.Join(doubt, err)
	}
	return Persistent(doubt)
}

func saveEffectReceipt[T any](ctx context.Context, e *effectSubmission, submitting bool, receipt T) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return e.uncertain(ctx, submitting, fmt.Errorf("receipt does not serialize: %w", err))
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
