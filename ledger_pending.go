package loom

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// What waits. loom_ledger_pending has one row for each pending transfer, written and removed in the
// transactions that write its steps, so that nobody has to go through all that ever settled to
// find them. A transfer with a timeout also has a timer (timers.go) for as long as it is
// pending. The timer only asks: whether the transfer still waits is decided under the log lock, by the
// steps that the log has, as for any other step.

// ReasonTimedOut is the reason of a transfer that failed since it was pending for longer than
// its timeout.
const ReasonTimedOut = "timed_out"

// transferTimeout fails a transfer if it is still pending. Only a timer of Loom's holds one: no
// caller can make it, and decodeCommand, which reads what comes over HTTP, does not know it.
type transferTimeout struct {
	Ledger     string    `json:"ledger"`
	Namespace  string    `json:"namespace"`
	TransferID uuid.UUID `json:"aggregate_id"` // by that name each has a lane of its own (timerRows)
}

// timeoutCommand is the name under which the timers of a ledger's transfers are stored. No
// command of a schema can carry a ':'.
func timeoutCommand(ledger string) string { return "loom:timeout:" + ledger }

func (t *transferTimeout) LoomCommand() string                { return timeoutCommand(t.Ledger) }
func (t *transferTimeout) CommandTarget() (string, uuid.UUID) { return t.Namespace, t.TransferID }

// startsWaiting notes that a transfer was posted and is pending. Its time runs from when it was
// recorded, and a timeout that is declared later is not for it.
func (c *Client) startsWaiting(ctx context.Context, tx Tx, p *posting, evt *Event) error {
	if err := c.addPending(ctx, tx, p.ledger.Name, p.transfer.Name, evt); err != nil {
		return err
	}
	if p.transfer.Timeout <= 0 {
		return nil
	}
	return c.writeTimer(ctx, tx, &scheduledCommand{
		Command: &transferTimeout{Ledger: p.ledger.Name, Namespace: p.namespace, TransferID: p.id},
		at:      evt.At.Add(p.transfer.Timeout),
	}, evt.Meta)
}

func (c *Client) addPending(ctx context.Context, tx Tx, ledger, transfer string, first *Event) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO loom_ledger_pending (service, namespace, ledger, transfer_id, transfer, global_seq, recorded_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		c.reg.Service, first.Namespace, ledger, first.AggregateID, transfer, first.GlobalSeq, first.At)
	return err
}

// endsWaiting notes that a pending transfer has settled or failed. Its timer goes too, if this build
// declares a timeout. One that is left, since another build posted the transfer, finds nothing to do.
func (c *Client) endsWaiting(ctx context.Context, tx Tx, l *LedgerDef, first *transferStep) error {
	namespace, id := first.evt.Namespace, first.evt.AggregateID
	if _, err := tx.Exec(ctx, `DELETE FROM loom_ledger_pending WHERE service=$1 AND namespace=$2 AND ledger=$3 AND transfer_id=$4`,
		c.reg.Service, namespace, l.Name, id); err != nil {
		return err
	}
	for i := range l.Transfers {
		if t := &l.Transfers[i]; t.Name == first.Transfer && t.Timeout > 0 {
			return c.deleteTimer(ctx, tx, &cancelTimer{Command: &transferTimeout{Ledger: l.Name, Namespace: namespace, TransferID: id}})
		}
	}
	return nil
}

// PendingTransfer is a transfer that was posted, and has neither settled nor failed.
type PendingTransfer struct {
	// GlobalSeq is the position of its first step in the log, by which the list is ordered.
	GlobalSeq int64     `json:"global_seq"`
	Namespace string    `json:"namespace"`
	Ledger    string    `json:"ledger"`
	ID        uuid.UUID `json:"id"`
	// Name is the declared transfer, such as Pay.
	Name string        `json:"name"`
	From LedgerAccount `json:"from"`
	To   LedgerAccount `json:"to"`
	// Amount is in the smallest part of the unit.
	Amount int64  `json:"amount,string"`
	Unit   string `json:"unit"`
	// Scale — see AccountBalance.
	Scale string `json:"scale"`
	// At is the date as it was reported, and RecordedAt when Loom recorded the transfer.
	At         time.Time `json:"at"`
	RecordedAt time.Time `json:"recorded_at"`
}

// PendingTransfers lists the transfers of every ledger of the service that are pending, and that
// were recorded olderThan ago or before. With 0 it lists all of them. Those without a timeout wait until
// a command settles or fails them, so somebody has to look.
//
// It is in the order in which they were recorded. Start with after 0, and go on with the GlobalSeq of
// the last transfer of the page before, until a page is empty. Limit is from 1 to 1000. The gauge
// loom.ledger.pending counts all that are pending, by ledger and transfer.
func (c *Client) PendingTransfers(ctx context.Context, olderThan time.Duration, after int64, limit int) ([]PendingTransfer, error) {
	switch {
	case limit < 1 || limit > 1000:
		return nil, errors.New("loom: pending transfers are read with a limit from 1 to 1000")
	case olderThan < 0:
		return nil, fmt.Errorf("loom: pending transfers: an age is zero or more, not %s", olderThan)
	}
	args, old := []any{c.reg.Service, after, limit}, ""
	if olderThan > 0 {
		old = ` AND p.recorded_at<=$4`
		args = append(args, c.workflowNow().Add(-olderThan))
	}
	// the first step of a pending transfer has one entry for each of its accounts
	const first = `.service=p.service AND %[1]s.namespace=p.namespace AND %[1]s.ledger=p.ledger AND %[1]s.transfer_id=p.transfer_id AND %[1]s.version=1`
	rows, err := c.db.Query(ctx, `
		SELECT p.global_seq, p.namespace, p.ledger, p.transfer_id, p.transfer,
			payer.account, payer.account_id, receiver.account, receiver.account_id, payer.pending_out, payer.unit, `+keptScale+`, payer.at, p.recorded_at
		FROM loom_ledger_pending p
		`+fmt.Sprintf(keptScaleOf, "p")+`
		JOIN loom_ledger_entries payer ON payer`+fmt.Sprintf(first, "payer")+` AND payer.pending_out>0
		JOIN loom_ledger_entries receiver ON receiver`+fmt.Sprintf(first, "receiver")+` AND receiver.pending_in>0
		WHERE p.service=$1 AND p.global_seq>$2`+old+`
		ORDER BY p.global_seq LIMIT $3`, args...)
	if err != nil {
		return nil, noLedgerError("pending transfers", err)
	}
	defer rows.Close()
	var out []PendingTransfer
	for rows.Next() {
		var p PendingTransfer
		if err := rows.Scan(&p.GlobalSeq, &p.Namespace, &p.Ledger, &p.ID, &p.Name,
			&p.From.Name, &p.From.ID, &p.To.Name, &p.To.ID, &p.Amount, &p.Unit, &p.Scale, &p.At, &p.RecordedAt); err != nil {
			return nil, err
		}
		p.From.Ledger, p.To.Ledger = p.Ledger, p.Ledger
		p.At, p.RecordedAt = p.At.UTC(), p.RecordedAt.UTC()
		out = append(out, p)
	}
	rows.Close()
	return out, c.listed(ctx, "pending transfers", len(out), rows.Err())
}

// pendingCounts is how many transfers are pending, by ledger and transfer. It has a zero for
// each transfer of this build that can be, so that a gauge comes back to it.
func (c *Client) pendingCounts(ctx context.Context) (map[[2]string]int64, error) {
	rows, err := c.db.Query(ctx, `SELECT ledger, transfer, count(*) FROM loom_ledger_pending WHERE service=$1 GROUP BY ledger, transfer`, c.reg.Service)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := map[[2]string]int64{}
	for _, l := range c.reg.Ledgers {
		for _, t := range l.Transfers {
			if !t.Instant {
				counts[[2]string{l.Name, t.Name}] = 0
			}
		}
	}
	for rows.Next() {
		var of [2]string
		var n int64
		if err := rows.Scan(&of[0], &of[1], &n); err != nil {
			return nil, err
		}
		counts[of] = n
	}
	return counts, rows.Err()
}

// registerLedgerGauge adds the gauge of a service with a ledger to those of registerGauges.
func (c *Client) registerLedgerGauge() {
	if len(c.reg.Ledgers) == 0 {
		return
	}
	m := otel.Meter(otelScope)
	pending, _ := m.Int64ObservableGauge("loom.ledger.pending", metric.WithDescription("transfers that have neither settled nor failed, by ledger and transfer"))
	_, _ = m.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, leave, err := c.enter(ctx, "metrics")
		if err != nil {
			return nil
		}
		defer leave()
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		counts, err := c.pendingCounts(ctx)
		if err != nil {
			return nil // as the other gauges: no number rather than a wrong one
		}
		for of, n := range counts {
			o.ObserveInt64(pending, n, metric.WithAttributes(c.tel.service, attribute.String("loom.ledger", of[0]), attribute.String("loom.transfer", of[1])))
		}
		return nil
	}, pending)
}
