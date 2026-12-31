package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// OperationPlanVersion is the supported snapshot format. PolicyRevision
// identifies the product's policy independently of the format.
const OperationPlanVersion = 1

// ErrInvalidOperationPlan means a proposed snapshot failed validation.
var ErrInvalidOperationPlan = errors.New("loom: invalid operation plan")

// ErrOperationPlanConflict means a different snapshot was already staged in
// this turn or committed under the same operation ID for this instance.
var ErrOperationPlanConflict = errors.New("loom: operation plan already frozen")

// OperationPlan is the immutable, versioned specification for one operation of
// a loop instance. Give each distinct operation or input revision a new ID.
// InputDigest is a product-supplied identifier for the exact input. Workflows
// that record repairs must use a canonical digest across IDs and policies. Policy
// contains the product's JSON snapshot at PolicyRevision. Loom stores both
// without interpreting them. The absolute deadline is recorded in UTC.
type OperationPlan struct {
	ID             string          `json:"id"`
	Version        int             `json:"version"`
	InputDigest    string          `json:"input_digest"`
	PolicyRevision string          `json:"policy_revision"`
	Policy         json.RawMessage `json:"policy"`
	Deadline       time.Time       `json:"deadline"`
	// AdvisoryOnly permits an explicitly all-advisory plan. Other plans
	// must contain at least one required child.
	AdvisoryOnly bool             `json:"advisory_only,omitempty"`
	Groups       []OperationGroup `json:"groups"`
}

// OperationGroup is a heading over checks. Its stable ID is independent of
// its display heading. A zero deadline inherits the operation's deadline.
// A zero OutcomeMode uses OperationAllRequired.
type OperationGroup struct {
	ID          string               `json:"id"`
	Heading     string               `json:"heading,omitempty"`
	Deadline    time.Time            `json:"deadline"`
	Children    []OperationChild     `json:"children"`
	OutcomeMode OperationOutcomeMode `json:"outcome_mode,omitempty"`
}

// OperationRequirement is an explicit required or advisory designation.
type OperationRequirement string

const (
	OperationRequired OperationRequirement = "required"
	OperationAdvisory OperationRequirement = "advisory"
)

// OperationChild is a check with an ID unique across the plan. DependsOn lists
// child IDs and may cross groups. A zero deadline inherits the group's deadline.
type OperationChild struct {
	ID          string               `json:"id"`
	Heading     string               `json:"heading,omitempty"`
	Requirement OperationRequirement `json:"requirement"`
	DependsOn   []string             `json:"depends_on,omitempty"`
	Deadline    time.Time            `json:"deadline"`
}

type operationPlanDraft struct {
	id  string
	raw []byte
}

// FreezeOperationPlan validates and stages one operation plan in the current
// look. Return any error from the look. The runtime commits the snapshot with
// the look's commands, requests and waits under its lease. An exact replay of
// the normalized snapshot is idempotent. A different snapshot for the same ID
// fails settlement and rolls back the turn. Read an existing plan with
// LoadOperationPlan before proposing one from current product configuration.
func FreezeOperationPlan(ctx context.Context, plan OperationPlan) error {
	said, ok := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok {
		return errors.New("loom: FreezeOperationPlan needs a look context")
	}
	raw, err := encodeOperationPlan(plan)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidOperationPlan, err)
	}
	return stageOperationPlan(said, operationPlanDraft{id: plan.ID, raw: raw})
}

func stageOperationPlan(said *lookSaid, draft operationPlanDraft) error {
	if prior := said.plan; prior != nil {
		if !bytes.Equal(prior.raw, draft.raw) {
			return ErrOperationPlanConflict
		}
		return nil
	}
	said.plan = &draft
	return nil
}

// LoadOperationPlan reads a committed snapshot for the current runtime look's
// instance. A plan staged during this look becomes readable after settlement.
func LoadOperationPlan(ctx context.Context, operationID string) (OperationPlan, bool, error) {
	c, ok := ctx.Value(readerKey{}).(*Client)
	_, looking := ctx.Value(lookSaidKey{}).(*lookSaid)
	if !ok || !looking {
		return OperationPlan{}, false, errors.New("loom: LoadOperationPlan needs a runtime look context")
	}
	l := LookingAt(ctx)
	return c.OperationPlan(ctx, l.Aggregate, l.Namespace, l.ID, operationID)
}

// OperationPlan reads a committed snapshot scoped to this service and the
// given instance. It returns false for a missing plan. Plans remain readable
// after LookDone. The caller authorizes access to the requested namespace.
func (c *Client) OperationPlan(ctx context.Context, aggregate, namespace string, id uuid.UUID, operationID string) (OperationPlan, bool, error) {
	plan, _, found, err := c.operationPlanAt(ctx, aggregate, namespace, id, operationID)
	return plan, found, err
}

// operationPlanAt is OperationPlan with the version of the look that may advance it.
func (c *Client) operationPlanAt(ctx context.Context, aggregate, namespace string, id uuid.UUID, operationID string) (plan OperationPlan, at int, found bool, err error) {
	raw, at, err := c.readOperationPlanAt(ctx, c.db, aggregate, namespace, id, operationID)
	if errors.Is(err, ErrNoRows) {
		return OperationPlan{}, 0, false, nil
	}
	if err != nil {
		return OperationPlan{}, 0, false, err
	}
	if err := json.Unmarshal(raw, &plan); err != nil {
		return OperationPlan{}, 0, false, fmt.Errorf("loom: decode operation plan: %w", err)
	}
	if plan.Version != OperationPlanVersion {
		return OperationPlan{}, 0, false, fmt.Errorf("loom: unsupported operation plan version %d", plan.Version)
	}
	return plan, at, true, nil
}

func (c *Client) readOperationPlan(ctx context.Context, q querier, aggregate, namespace string, id uuid.UUID, operationID string) ([]byte, error) {
	raw, _, err := c.readOperationPlanAt(ctx, q, aggregate, namespace, id, operationID)
	return raw, err
}

func (c *Client) readOperationPlanAt(ctx context.Context, q querier, aggregate, namespace string, id uuid.UUID, operationID string) (raw []byte, at int, err error) {
	err = q.QueryRow(ctx, `SELECT p.plan, `+planVersionSQL+` FROM loom_operation_plans p LEFT JOIN `+planRunSQL+`
		WHERE p.service=$1 AND p.aggregate_type=$2 AND p.namespace=$3 AND p.aggregate_id=$4 AND p.operation_id=$5`,
		c.reg.Service, aggregate, namespace, id, operationID).Scan(&raw, &at)
	return raw, at, err
}

// writeOperationPlan freezes the plan at the version of the look. If the same plan is frozen
// already, it keeps its version, and the look may advance it only if that is its own. advances
// says that it changes the run: AdvanceOperation had only the look's copy, and could not tell.
func (c *Client) writeOperationPlan(ctx context.Context, tx Tx, l dueLook, plan *operationPlanDraft, advances bool) error {
	tag, err := tx.Exec(ctx, `INSERT INTO loom_operation_plans (service, aggregate_type, namespace, aggregate_id, operation_id, plan, definition_version)
		VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (service, aggregate_type, namespace, aggregate_id, operation_id) DO NOTHING`,
		c.reg.Service, l.aggregate, l.namespace, l.id, plan.id, plan.raw, l.version)
	if err != nil || tag.RowsAffected() != 0 {
		return err
	}
	prior, at, err := c.readOperationPlanAt(ctx, tx, l.aggregate, l.namespace, l.id, plan.id)
	if err != nil {
		return err
	}
	if !bytes.Equal(prior, plan.raw) {
		return fmt.Errorf("%w: %q", ErrOperationPlanConflict, plan.id)
	}
	if look := versionOf(l.version); advances && at != look {
		return fmt.Errorf("loom: operation %q: %s", plan.id, otherVersion(at, look))
	}
	return nil
}

func operationPlanKey(s string) bool {
	return strings.TrimSpace(s) != "" && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func encodeOperationPlan(plan OperationPlan) ([]byte, error) {
	if plan.Version != OperationPlanVersion {
		return nil, fmt.Errorf("unsupported version %d", plan.Version)
	}
	if !operationPlanKey(plan.ID) || !operationPlanKey(plan.InputDigest) || !operationPlanKey(plan.PolicyRevision) || plan.Deadline.IsZero() {
		return nil, errors.New("operation ID, input digest, policy revision and deadline are required")
	}
	if !validOperationPolicy(plan.Policy) {
		return nil, errors.New("policy must be non-null JSON")
	}
	if len(plan.Groups) == 0 {
		return nil, errors.New("at least one group is required")
	}
	plan.Deadline = plan.Deadline.UTC()
	plan.Groups = slices.Clone(plan.Groups)
	ids := make(map[string]bool)
	children := make(map[string][]string)
	hasRequired := false
	for i := range plan.Groups {
		group := &plan.Groups[i]
		if err := addOperationNode(ids, group.ID, group.Heading); err != nil {
			return nil, err
		}
		if _, err := group.OutcomeMode.waitForAdvisory(); err != nil {
			return nil, fmt.Errorf("group %q: %w", group.ID, err)
		}
		if group.Deadline.IsZero() {
			group.Deadline = plan.Deadline
		}
		if group.Deadline.After(plan.Deadline) || len(group.Children) == 0 {
			return nil, fmt.Errorf("group %q needs children and a deadline within the operation", group.ID)
		}
		group.Deadline = group.Deadline.UTC()
		group.Children = slices.Clone(group.Children)
		for j := range group.Children {
			child := &group.Children[j]
			if err := addOperationNode(ids, child.ID, child.Heading); err != nil {
				return nil, err
			}
			switch child.Requirement {
			case OperationRequired:
				hasRequired = true
			case OperationAdvisory:
			default:
				return nil, fmt.Errorf("child %q must be required or advisory", child.ID)
			}
			if child.Deadline.IsZero() {
				child.Deadline = group.Deadline
			}
			if child.Deadline.After(group.Deadline) {
				return nil, fmt.Errorf("child %q has a deadline after its group", child.ID)
			}
			child.Deadline = child.Deadline.UTC()
			children[child.ID] = child.DependsOn
		}
	}
	if !hasRequired && !plan.AdvisoryOnly {
		return nil, errors.New("at least one required child is needed unless advisory-only is explicit")
	}
	if hasRequired && plan.AdvisoryOnly {
		return nil, errors.New("an advisory-only plan cannot contain required children")
	}
	if err := validateOperationDependencies(plan.Groups, children); err != nil {
		return nil, err
	}
	return json.Marshal(plan)
}

func addOperationNode(ids map[string]bool, id, heading string) error {
	if !operationPlanKey(id) || !utf8.ValidString(heading) {
		return fmt.Errorf("invalid group or child ID or heading for %q", id)
	}
	if ids[id] {
		return fmt.Errorf("duplicate group or child ID %q", id)
	}
	ids[id] = true
	return nil
}

func validateOperationDependencies(groups []OperationGroup, children map[string][]string) error {
	visiting, visited := make(map[string]bool), make(map[string]bool)
	var visit func(string) error
	visit = func(id string) error {
		if visiting[id] {
			return fmt.Errorf("dependency cycle through child %q", id)
		}
		if visited[id] {
			return nil
		}
		visiting[id] = true
		seen := make(map[string]bool)
		for _, dep := range children[id] {
			if _, ok := children[dep]; !ok {
				return fmt.Errorf("child %q depends on unknown child %q", id, dep)
			}
			if seen[dep] {
				return fmt.Errorf("child %q repeats dependency %q", id, dep)
			}
			seen[dep] = true
			if err := visit(dep); err != nil {
				return err
			}
		}
		delete(visiting, id)
		visited[id] = true
		return nil
	}
	for _, group := range groups {
		for _, child := range group.Children {
			if err := visit(child.ID); err != nil {
				return err
			}
		}
	}
	return nil
}
