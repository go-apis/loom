package loom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// How long attempts are kept (spec §8). loom_resources has everything a loop
// or the runner still needs. Settled attempts move to loom_resource_archive,
// which has their identity and outcome without the spec and the backend's
// identity. What keeps an outside name from ever being used again, and a
// revoked resource revoked, is in tables of its own that neither retention,
// deletion nor Reset touches: the attempt numbers and barriers in
// loom_resource_owners, and the incarnation in loom_resource_bindings.

var errResourceDeletion = errors.New("loom: resources are not released yet: nothing was deleted")

const resourceArchiveBatch = 250

// resourceArchivable holds for a released attempt older than $4 that nobody
// will ask for again. While its loop lives, that is one whose notes were all
// delivered and that a later attempt followed: looks still read the last.
// Once the loop has ended with everything released, there is nobody left to
// tell, and its notes are archived with it.
const resourceArchivable = `installation=$1 AND service=$2 AND aggregate_type=$3
	AND status='released' AND NOT uncertain_start AND ended_at<$4
	AND (notes='[]' AND EXISTS (SELECT 1 FROM loom_resources later
		WHERE later.installation=loom_resources.installation AND later.service=loom_resources.service
		AND later.aggregate_type=loom_resources.aggregate_type AND later.namespace=loom_resources.namespace
		AND later.aggregate_id=loom_resources.aggregate_id AND later.name=loom_resources.name AND later.seq>loom_resources.seq)
	OR NOT EXISTS (SELECT 1 FROM loom_loop_due d
		WHERE d.service=loom_resources.service AND d.aggregate_type=loom_resources.aggregate_type
		AND d.namespace=loom_resources.namespace AND d.aggregate_id=loom_resources.aggregate_id)
	AND NOT EXISTS (SELECT 1 FROM loom_resources held
		WHERE held.installation=loom_resources.installation AND held.service=loom_resources.service
		AND held.aggregate_type=loom_resources.aggregate_type AND held.namespace=loom_resources.namespace
		AND held.aggregate_id=loom_resources.aggregate_id AND held.status<>'released'))`

// archiveResources applies an aggregate's archive policy to its attempts. Those
// of a quarantined driver are all kept: they may be needed to account for what
// it lists.
func (c *Client) archiveResources(ctx context.Context, aggregate string, cutoff time.Time) error {
	if c.resourceInstallation() == uuid.Nil {
		return nil
	}
	if kept, err := resourcesKept(ctx, c.db); err != nil || !kept {
		return err
	}
	for {
		n := 0
		err := c.inTx(ctx, func(tx Tx) error {
			b, err := c.readResourceBinding(ctx, tx, " FOR SHARE")
			if err != nil || b == nil || !b.trustsAny() || b.InstallationID != c.resourceInstallation() {
				return err
			}
			where, args := resourceArchivable, []any{c.resourceInstallation(), c.reg.Service, aggregate, cutoff}
			var trusted []string
			for _, name := range b.trusts() {
				args = append(args, name)
				trusted = append(trusted, fmt.Sprintf("$%d", len(args)))
			}
			where += ` AND driver IN (` + strings.Join(trusted, ", ") + `)`
			settled, err := c.queryResourceAttempts(ctx, tx, where+fmt.Sprintf(` ORDER BY ended_at LIMIT %d FOR UPDATE SKIP LOCKED`, resourceArchiveBatch), args...)
			if err != nil {
				return err
			}
			n = len(settled)
			for _, a := range settled {
				if err := moveResourcesToArchive(ctx, tx, resourceAttemptIs, c.resourceAttemptArgs(a)...); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil || n < resourceArchiveBatch {
			return err
		}
	}
}

// moveResourcesToArchive moves the attempts matching where. The caller has
// made sure that they are released, and that the set cannot change.
func moveResourcesToArchive(ctx context.Context, tx Tx, where string, args ...any) error {
	const kept = `installation, incarnation, service, aggregate_type, namespace, aggregate_id, name, attempt, seq, driver, outside,
		owner_digest, spec_digest, status, last, error, error_detail, start_tries, stop_tries, claim_epoch, barrier_generation, notes, opened_at, started_at, ended_at`
	if _, err := tx.Exec(ctx, `INSERT INTO loom_resource_archive (`+kept+`, archived_at)
		SELECT `+kept+`, clock_timestamp() FROM loom_resources WHERE `+where, args...); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM loom_resources WHERE `+where, args...)
	return err
}

// resourceArchived reports that an attempt of this name was released and
// archived, so an instance under it is not one to adopt.
func (c *Client) resourceArchived(ctx context.Context, tx Tx, key ResourceKey) (archived bool, err error) {
	err = tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_resource_archive WHERE installation=$1 AND service=$2 AND driver=$3 AND outside=$4)`,
		c.resourceInstallation(), c.reg.Service, key.Scope.Driver, key.Name).Scan(&archived)
	return archived, err
}

// deleteStreamResources refuses the deletion of a stream whose loop holds
// anything or is ending, whatever installation or schema it was opened under.
// Otherwise it archives the attempts. It runs first in the deletion's
// transaction: the instance's lock keeps a look from opening another attempt
// until that commits. A store without the tables has nothing to refuse for.
func (c *Client) deleteStreamResources(ctx context.Context, tx Tx, namespace string, id uuid.UUID) error {
	if kept, err := resourcesKept(ctx, tx); err != nil || !kept {
		return err
	}
	bound := true
	if c.resourcesDisabled { // without a binding nothing can be opened, and there is no installation to lock under
		var err error
		if bound, err = c.knowsResources(ctx, tx); err != nil {
			return err
		}
	}
	for _, a := range c.reg.Aggregates {
		if len(a.Resources) == 0 || !bound {
			continue
		}
		var owns bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_events WHERE service=$1 AND namespace=$2 AND aggregate_id=$3 AND aggregate_type=$4)`,
			c.reg.Service, namespace, id, a.Name).Scan(&owns); err != nil {
			return err
		}
		if owns {
			if _, _, err := c.lockResourceInstance(ctx, tx, loopInstance{a.Name, namespace, id}); err != nil {
				return err
			}
		}
	}
	const stream = `service=$1 AND namespace=$2 AND aggregate_id=$3`
	args := []any{c.reg.Service, namespace, id}
	rows, err := tx.Query(ctx, `SELECT aggregate_type FROM loom_resource_instances WHERE `+stream+` ORDER BY installation, aggregate_type FOR UPDATE`, args...)
	if err != nil {
		return err
	}
	for rows.Next() { // for their locks alone
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	var held, ending bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_resources WHERE `+stream+` AND (status<>'released' OR uncertain_start)),
		EXISTS (SELECT 1 FROM loom_resource_endings WHERE `+stream+` AND escalated_at IS NULL AND completed_at IS NULL)`, args...).Scan(&held, &ending); err != nil {
		return err
	}
	if held || ending {
		return fmt.Errorf("%w: stream %s/%s", errResourceDeletion, namespace, id)
	}
	return moveResourcesToArchive(ctx, tx, stream, args...)
}

// deleteStreamLoops removes the loop rows of a deleted stream that could hold
// resources. Left behind, the loop would be looked at without its history and
// could hold them again. Without its row, a look under way cannot settle.
// The record of an ended loop goes for every aggregate (AdoptLoop).
func (c *Client) deleteStreamLoops(ctx context.Context, tx Tx, namespace string, id uuid.UUID) error {
	for _, a := range c.reg.Aggregates {
		// a stream made again under this id starts at version 1
		if _, err := tx.Exec(ctx, `DELETE FROM loom_loop_ended WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
			c.reg.Service, a.Name, namespace, id); err != nil {
			return err
		}
		if len(a.Resources) == 0 {
			continue
		}
		if _, err := tx.Exec(ctx, `DELETE FROM loom_loop_due WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4`,
			c.reg.Service, a.Name, namespace, id); err != nil {
			return err
		}
	}
	return nil
}

// resetResources is Reset's part: it refuses while any service in the schema
// holds anything, and archives the rest.
func (c *Client) resetResources(ctx context.Context, tx Tx) error {
	if c.pool != nil {
		if _, err := tx.Exec(ctx, `LOCK TABLE loom_resources IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
	}
	var held bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM loom_resources WHERE status<>'released' OR uncertain_start)`).Scan(&held); err != nil {
		return err
	}
	if held {
		return errResourceDeletion
	}
	return moveResourcesToArchive(ctx, tx, `status='released'`)
}
