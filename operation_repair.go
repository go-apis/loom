package loom

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// ErrOperationRepairConflict means a finding, rejected plan or replacement
// conflicts with one already recorded for the item.
var ErrOperationRepairConflict = errors.New("loom: operation repair conflicts with a recorded decision")

// ErrUnchangedOperationInput means a proposed replacement has the rejected
// plan's input digest.
var ErrUnchangedOperationInput = errors.New("loom: replacement operation has unchanged input")

// OperationFinding identifies a product finding and its evidence. Use stable
// IDs and immutable evidence references. Loom does not interpret them.
type OperationFinding struct {
	ID          string `json:"id"`
	EvidenceRef string `json:"evidence_ref"`
}

// OperationRepair is the obligation for one rejected input of a loop instance.
// OperationID identifies the original frozen plan. Findings are sorted by ID
// and may grow even after a replacement is recorded.
type OperationRepair struct {
	OperationID       string             `json:"operation_id"`
	InputDigest       string             `json:"input_digest"`
	Findings          []OperationFinding `json:"findings"`
	ReplacementID     string             `json:"replacement_id,omitempty"`
	ReplacementDigest string             `json:"replacement_digest,omitempty"`
}

type operationRepairDraft struct {
	digest            string
	replacementDigest string
	raw               []byte
}

// OperationRepair reads the committed obligation for the given parent and
// input digest, including after LookDone. The caller authorizes the parent.
func (c *Client) OperationRepair(ctx context.Context, parent ChildRef, inputDigest string) (OperationRepair, bool, error) {
	var raw []byte
	err := c.db.QueryRow(ctx, `SELECT state FROM loom_operation_repairs
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND input_digest=$5`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, inputDigest).Scan(&raw)
	if errors.Is(err, ErrNoRows) {
		return OperationRepair{}, false, nil
	}
	if err != nil {
		return OperationRepair{}, false, err
	}
	repair, err := decodeOperationRepair(raw)
	return repair, err == nil, err
}

// RecordOperationRepair stages one obligation for a committed plan's input
// digest in the current runtime look. When opened is true, return the repair
// command and stage its product wait in the same look. Those changes
// settle together under the lease. Do external work from the committed command's
// event with a stable idempotency key. The product decides when to reject.
//
// Supply at least one finding. An exact replay is idempotent. New finding IDs
// append to the original obligation without reopening it. Reusing a finding ID
// with different evidence or addressing the same digest through another plan
// returns ErrOperationRepairConflict. Separate deliveries can stage findings
// for the same repair in one look.
func RecordOperationRepair(ctx context.Context, operationID string, findings []OperationFinding) (OperationRepair, bool, error) {
	look, err := operationRepairForLook(ctx, operationID)
	if err != nil {
		return OperationRepair{}, false, err
	}
	if len(findings) == 0 {
		return OperationRepair{}, false, errors.New("loom: operation repair needs at least one finding")
	}
	repair := look.repair
	merged, err := mergeOperationFindings(repair.Findings, findings)
	if err != nil {
		return OperationRepair{}, false, err
	}
	if len(merged) != len(repair.Findings) {
		repair.Findings = merged
		draft, err := encodeOperationRepair(repair)
		if err != nil {
			return OperationRepair{}, false, err
		}
		look.stage(draft)
	}
	return repair, !look.exists, nil
}

// StageOperationReplacement freezes a replacement plan and links it to a
// committed or staged repair in the current runtime look. It returns true
// when it stages the link. On true, return the product's transition commands and
// update its waits in that look. AdvanceOperation can start the replacement in
// the same turn. A rollback leaves both the plan and the link uncommitted.
//
// Use a fresh operation ID and input digest. A rejected or previously reserved
// replacement digest cannot serve as another replacement for this item. Exact
// replay returns false with no error. A different replacement for the same
// repair returns ErrOperationRepairConflict. The product must authorize the
// change, track its active input and require approvals and evidence for it.
func StageOperationReplacement(ctx context.Context, rejectedID string, replacement OperationPlan) (bool, error) {
	look, err := operationRepairForLook(ctx, rejectedID)
	if err != nil {
		return false, err
	}
	if !look.exists {
		return false, fmt.Errorf("loom: operation %q has no repair to replace", rejectedID)
	}
	repair := look.repair
	if repair.InputDigest == replacement.InputDigest {
		return false, ErrUnchangedOperationInput
	}
	raw, err := encodeOperationPlan(replacement)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrInvalidOperationPlan, err)
	}
	c, parent := look.client, look.parent
	prior, err := c.readOperationPlan(ctx, c.db, parent.Aggregate, parent.Namespace, parent.ID, replacement.ID)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return false, err
	}
	if repair.ReplacementID != "" {
		if staged := look.said.plan; staged != nil && staged.id == replacement.ID {
			prior = staged.raw
		}
		if repair.ReplacementID == replacement.ID && bytes.Equal(prior, raw) {
			return false, nil
		}
		return false, fmt.Errorf("%w: operation %q already has a replacement", ErrOperationRepairConflict, rejectedID)
	}
	if err == nil {
		return false, fmt.Errorf("%w: replacement plan %q already exists", ErrOperationRepairConflict, replacement.ID)
	}
	if inUse, err := look.replacementInputInUse(ctx, replacement.InputDigest); err != nil {
		return false, err
	} else if inUse {
		return false, fmt.Errorf("%w: replacement input has already been rejected or reserved", ErrOperationRepairConflict)
	}
	repair.ReplacementID, repair.ReplacementDigest = replacement.ID, replacement.InputDigest
	draft, err := encodeOperationRepair(repair)
	if err != nil {
		return false, err
	}
	if err := stageOperationPlan(look.said, operationPlanDraft{id: replacement.ID, raw: raw}); err != nil {
		return false, err
	}
	look.stage(draft)
	return true, nil
}

type operationRepairLook struct {
	client *Client
	said   *lookSaid
	parent ChildRef
	repair OperationRepair
	exists bool
	index  int // existing staged draft, or -1
}

func operationRepairForLook(ctx context.Context, operationID string) (operationRepairLook, error) {
	c, ok := ctx.Value(readerKey{}).(*Client)
	said, looking := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok || !looking {
		return operationRepairLook{}, errors.New("loom: operation repair needs a runtime look context")
	}
	l := LookingAt(ctx)
	parent := ChildRef{l.Aggregate, l.Namespace, l.ID}
	plan, found, err := c.OperationPlan(ctx, l.Aggregate, l.Namespace, l.ID, operationID)
	if err == nil && !found {
		err = fmt.Errorf("%w: %q", ErrOperationNotFrozen, operationID)
	}
	if err != nil {
		return operationRepairLook{}, err
	}
	index := slices.IndexFunc(said.repairs, func(d operationRepairDraft) bool { return d.digest == plan.InputDigest })
	var repair OperationRepair
	if index >= 0 {
		repair, err = decodeOperationRepair(said.repairs[index].raw)
		found = true
	} else {
		repair, found, err = c.OperationRepair(ctx, parent, plan.InputDigest)
	}
	if err != nil {
		return operationRepairLook{}, err
	}
	if !found {
		repair = OperationRepair{OperationID: plan.ID, InputDigest: plan.InputDigest}
	} else if repair.OperationID != operationID {
		err = fmt.Errorf("%w: input belongs to plan %q", ErrOperationRepairConflict, repair.OperationID)
	}
	return operationRepairLook{c, said, parent, repair, found, index}, err
}

func (l operationRepairLook) stage(draft operationRepairDraft) {
	if l.index < 0 {
		l.said.repairs = append(l.said.repairs, draft)
	} else {
		l.said.repairs[l.index] = draft
	}
}

func (l operationRepairLook) replacementInputInUse(ctx context.Context, digest string) (bool, error) {
	for _, draft := range l.said.repairs {
		if draft.digest == digest || draft.replacementDigest == digest {
			return true, nil
		}
	}
	var inUse bool
	err := l.client.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM loom_operation_repairs
		WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND (input_digest=$5 OR replacement_digest=$5))`,
		l.client.reg.Service, l.parent.Aggregate, l.parent.Namespace, l.parent.ID, digest).Scan(&inUse)
	return inUse, err
}

func mergeOperationFindings(prior, added []OperationFinding) ([]OperationFinding, error) {
	byID := make(map[string]string, len(prior)+len(added))
	for _, finding := range prior {
		byID[finding.ID] = finding.EvidenceRef
	}
	merged := prior
	for _, finding := range added {
		if !operationPlanKey(finding.ID) || !operationPlanKey(finding.EvidenceRef) {
			return nil, errors.New("loom: operation finding needs an ID and evidence reference")
		}
		if evidence, found := byID[finding.ID]; found {
			if evidence != finding.EvidenceRef {
				return nil, fmt.Errorf("%w: evidence changed for finding %q", ErrOperationRepairConflict, finding.ID)
			}
			continue
		}
		byID[finding.ID] = finding.EvidenceRef
		merged = append(merged, finding)
	}
	if len(merged) != len(prior) {
		slices.SortFunc(merged, func(a, b OperationFinding) int { return cmp.Compare(a.ID, b.ID) })
	}
	return merged, nil
}

func encodeOperationRepair(repair OperationRepair) (operationRepairDraft, error) {
	raw, err := json.Marshal(repair)
	return operationRepairDraft{repair.InputDigest, repair.ReplacementDigest, raw}, err
}

func decodeOperationRepair(raw []byte) (OperationRepair, error) {
	var repair OperationRepair
	if err := json.Unmarshal(raw, &repair); err != nil {
		return OperationRepair{}, fmt.Errorf("loom: decode operation repair: %w", err)
	}
	return repair, nil
}

// Only turn settlement can write repairs. It holds the parent loop row and
// fences the lease before commit, so we never overwrite a newer decision.
func (c *Client) writeOperationRepair(ctx context.Context, tx Tx, parent ChildRef, draft operationRepairDraft) error {
	_, err := tx.Exec(ctx, `INSERT INTO loom_operation_repairs (service, aggregate_type, namespace, aggregate_id, input_digest, replacement_digest, state)
		VALUES ($1,$2,$3,$4,$5,NULLIF($6,''),$7) ON CONFLICT (service, aggregate_type, namespace, aggregate_id, input_digest)
		DO UPDATE SET replacement_digest=excluded.replacement_digest, state=excluded.state`,
		c.reg.Service, parent.Aggregate, parent.Namespace, parent.ID, draft.digest, draft.replacementDigest, draft.raw)
	return err
}
