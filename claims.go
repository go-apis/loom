package loom

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ClaimStatus is one piece of work that a client holds under a lease, so that
// no other client does it as well.
type ClaimStatus struct {
	// Kind is timer, batch, loop, resource, cleanup or effect.
	Kind string `json:"kind"`
	// Key names the work within its kind: a timer's key, a batch item's
	// batch and number, a loop's aggregate, namespace and id, a resource's
	// or cleanup's driver and outside name, an effect's scope and key.
	Key string `json:"key"`
	// Owner is the WorkerID of the client that holds it, or "operator" for
	// a resource that a person works on. It is empty for a claim made by a
	// build that did not record it.
	Owner string `json:"owner,omitempty"`
	// Here is whether that is the client that answered.
	Here bool `json:"here"`
	// Until is when the claim runs out, unless it is settled, extended or
	// handed back before.
	Until time.Time `json:"until"`
}

// claimClock gives a claim's statement one time for its lease and its owner,
// which must agree. now() is that already on PostgreSQL, but SQLite reads the
// clock again for each call.
const claimClock = `WITH claim_clock AS MATERIALIZED (SELECT now() AS at)`

// WorkerID identifies this client in the claims it makes. Every client from
// New has its own.
func (c *Client) WorkerID() string { return c.loopWorker }

// Claims reads the live claims on the service's work, whichever client holds
// them. The leases of whole runners are not among them: Status.Lease has the
// one for the processes. Timers claimed by a build that did not record owners
// cannot be told from timers due later, and are left out.
func (c *Client) Claims(ctx context.Context) ([]ClaimStatus, error) {
	out := []ClaimStatus{}
	read := func(kind, query string, args ...any) error {
		rows, err := c.db.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			claim := ClaimStatus{Kind: kind}
			var number int64
			if err := rows.Scan(&claim.Key, &number, &claim.Owner, &claim.Until); err != nil {
				return err
			}
			if kind == "batch" {
				claim.Key = fmt.Sprintf("%s/%d", claim.Key, number)
				claim.Until = claim.Until.Add(batchStaleReclaim)
			}
			claim.Here = claim.Owner == c.loopWorker
			out = append(out, claim)
		}
		return rows.Err()
	}
	service := c.reg.Service
	if err := read("timer", `
		SELECT key, 0, coalesce(claimed_by, ''), fire_at FROM loom_timers
		WHERE service=$1 AND claimed_until=fire_at AND fire_at > now()
		ORDER BY key`, service); err != nil {
		return nil, err
	}
	if err := read("batch", `
		SELECT CAST(batch_id AS text), seq, CASE WHEN claimed_by_at=claimed_at THEN coalesce(claimed_by, '') ELSE '' END, claimed_at
		FROM loom_batch_items
		WHERE service=$1 AND status='working' AND claimed_at >= now() - make_interval(secs => $2)
		ORDER BY batch_id, seq`, service, batchStaleReclaim.Seconds()); err != nil {
		return nil, err
	}
	if err := read("loop", c.loopInspectionSQL("")+`
		SELECT aggregate_type || ' ' || namespace || '/' || CAST(aggregate_id AS text), 0,
			CASE WHEN lease_worker_until=leased_until THEN coalesce(lease_worker, '') ELSE '' END, leased_until
		FROM inspected WHERE `+loopLiveClaim+`
		ORDER BY aggregate_type, namespace, aggregate_id`, service); err != nil {
		return nil, err
	}
	if err := read("effect", `
		SELECT scope || ' ' || key, 0, CASE WHEN submit_worker_until=submit_until THEN coalesce(submit_worker, '') ELSE '' END, submit_until
		FROM loom_effects WHERE service=$1 AND status='running' AND submit_until > now()
		ORDER BY scope, key`, service); err != nil {
		return nil, err
	}
	if kept, err := resourcesKept(ctx, c.db); err != nil || !kept {
		return out, err
	}
	for _, held := range [...]struct{ kind, table string }{{"resource", "loom_resources"}, {"cleanup", "loom_resource_cleanups"}} {
		if err := read(held.kind, `
			SELECT driver || '/' || outside, 0, coalesce(claimed_by, ''), lease_until FROM `+held.table+`
			WHERE service=$1 AND claim_id IS NOT NULL AND lease_until > clock_timestamp()
			ORDER BY driver, outside`, service); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// releaseClaims hands back what this client's workers still had claimed when
// they stopped: they do so themselves where they can. A failure at one kind
// does not keep the others.
func (c *Client) releaseClaims(ctx context.Context) error {
	var errs []error
	release := func(statement string) {
		if _, err := c.db.Exec(ctx, statement, c.reg.Service, c.loopWorker); err != nil {
			errs = append(errs, err)
		}
	}
	release(`UPDATE loom_timers SET fire_at=claimed_due, claimed_by=NULL, claimed_until=NULL, claimed_due=NULL
		WHERE service=$1 AND claimed_by=$2 AND claimed_until=fire_at`)
	release(`UPDATE loom_batch_items SET status='pending', claimed_at=NULL, claimed_by=NULL, claimed_by_at=NULL
		WHERE service=$1 AND claimed_by=$2 AND status='working' AND claimed_by_at=claimed_at`)
	release(`UPDATE loom_loop_due SET leased_until=NULL, lease_worker=NULL, lease_worker_until=NULL
		WHERE service=$1 AND lease_worker=$2 AND lease_worker_until=leased_until`)
	// The provider may have the request: the next delivery asks it before it
	// submits again, as after a lease that ran out.
	release(`UPDATE loom_effects SET submit_until=NULL, submit_worker=NULL, submit_worker_until=NULL, in_doubt_at=coalesce(in_doubt_at, now())
		WHERE service=$1 AND submit_worker=$2 AND status='running' AND submit_worker_until=submit_until`)
	if kept, err := resourcesKept(ctx, c.db); err != nil {
		errs = append(errs, err)
	} else if kept {
		release(`UPDATE loom_resources SET claim_id=NULL, claimed_by=NULL, lease_until=NULL, claim_epoch=claim_epoch+1
			WHERE service=$1 AND claimed_by=$2`)
		release(`UPDATE loom_resource_cleanups SET claim_id=NULL, lease_until=NULL, updated_at=clock_timestamp()
			WHERE service=$1 AND claimed_by=$2 AND claim_id IS NOT NULL`)
	}
	return errors.Join(errs...)
}

// aggregateTime reads a min or max of times. SQLite knows a time by its
// column's declared type, which an aggregate does not have: it answers the
// stored microseconds.
type aggregateTime struct{ at **time.Time }

func (a aggregateTime) Scan(v any) error {
	var at time.Time
	switch v := v.(type) {
	case nil:
		*a.at = nil
		return nil
	case time.Time:
		at = v
	case int64:
		at = time.UnixMicro(v).UTC()
	default:
		return fmt.Errorf("loom: a time expected, got %T", v)
	}
	*a.at = &at
	return nil
}
