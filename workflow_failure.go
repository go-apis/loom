package loom

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// WorkflowFailureClass describes what failed. Products decide which failures
// consume their own work or repair budgets.
type WorkflowFailureClass string

const (
	FailureWork           WorkflowFailureClass = "work"
	FailureInfrastructure WorkflowFailureClass = "infrastructure"
	FailureCapacity       WorkflowFailureClass = "capacity"
	FailureDependency     WorkflowFailureClass = "dependency"
	FailurePermission     WorkflowFailureClass = "permission"
	FailureCancellation   WorkflowFailureClass = "cancellation"
	FailureInvalidResult  WorkflowFailureClass = "invalid_result"
)

// WorkflowFailure is an error a workflow callback can return to request a
// bounded retry or operator intervention. Use a stable Code and an actionable
// Remedy. RetryAt is a lower bound on automatic retry. Zero requests a hold.
// Owner names the party responsible for recovery; loops default to operators.
// Cause is available in-process; the structured fields are stored separately.
type WorkflowFailure struct {
	Class   WorkflowFailureClass `json:"class"`
	Code    string               `json:"code"`
	RetryAt time.Time            `json:"retry_at,omitzero"`
	Remedy  string               `json:"remedy"`
	Owner   string               `json:"owner,omitempty"`
	Cause   error                `json:"-"`
}

func (f *WorkflowFailure) Error() string {
	if f.Cause != nil {
		return fmt.Sprintf("loom: %s/%s: %s: %v", f.Class, f.Code, f.Remedy, f.Cause)
	}
	return fmt.Sprintf("loom: %s/%s: %s", f.Class, f.Code, f.Remedy)
}

func (f *WorkflowFailure) Unwrap() error { return f.Cause }

func classifiedWorkflowFailure(err error) *WorkflowFailure {
	var failure *WorkflowFailure
	if errors.As(err, &failure) {
		return failure
	}
	return nil
}

// Acceptance ambiguity takes precedence over an adapter's error classification.
// The retry can stop polling, while the W05 journal stays unresolved.
func reactionWorkflowFailure(err error) *WorkflowFailure {
	var doubt *EffectInDoubtError
	if errors.As(err, &doubt) {
		return &WorkflowFailure{
			Class: FailureDependency, Code: "effect_acceptance_unknown", Owner: LoopParkedOwner,
			Remedy: "reconcile the provider response or resolve the effect with verified evidence",
		}
	}
	return classifiedWorkflowFailure(err)
}

func workflowRetryAt(cause error) (at time.Time, classified bool) {
	var doubt *EffectInDoubtError
	if errors.As(cause, &doubt) {
		return time.Time{}, false // leave W05 reconciliation and lease handling in charge
	}
	if failure := classifiedWorkflowFailure(cause); failure != nil {
		return failure.RetryAt, true
	}
	return time.Time{}, false
}

// A classified hold is resumed through the existing operator wait or
// a supervised restart. Wake and event writes can record input throughout.
const loopRetryAllowed = `(workflow_failure IS NULL OR NOT parked)`

const loopRetryReady = loopRetryAllowed + ` AND (workflow_failure IS NULL OR workflow_retry_at IS NULL OR workflow_retry_at <= now())`

func workflowFailureJSON(failure *WorkflowFailure) ([]byte, error) {
	if failure == nil {
		return nil, nil
	}
	kept := *failure
	for _, text := range []*string{(*string)(&kept.Class), &kept.Code, &kept.Remedy, &kept.Owner} {
		*text = storableText(*text)
	}
	raw, err := json.Marshal(kept)
	if err != nil {
		// JSON has no time after the year 9999, nor a zone of 24 hours.
		if kept.RetryAt = kept.RetryAt.UTC(); kept.RetryAt.Year() > 9999 {
			kept.RetryAt = time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC)
		} else if kept.RetryAt.Year() < 0 {
			kept.RetryAt = time.Time{}
		}
		return json.Marshal(kept)
	}
	return raw, nil
}
