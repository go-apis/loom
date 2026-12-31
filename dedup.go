package loom

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// One bit per actual delivery. The watermark bounds the work, NOT what
// is considered delivered: gaps below it must still run on late arrival.
// Use 63 bits so every mask is a positive signed bigint in both stores.
const dedupDDL = `
CREATE TABLE IF NOT EXISTS loom_dedup_blocks (
 service text NOT NULL, process text NOT NULL, source text NOT NULL,
 block bigint NOT NULL, mask bigint NOT NULL,
 PRIMARY KEY (service,process,source,block)
);`

// DedupStatus describes live receipts and the smaller set of permanent
// replay guards. Oldest is nil when no individual receipts remain.
type DedupStatus struct {
	Receipts int64      `json:"receipts"`
	Oldest   *time.Time `json:"oldest,omitempty"`
	Blocks   int64      `json:"blocks"`
}

func (c *Client) DedupStats(ctx context.Context) (DedupStatus, error) {
	var s DedupStatus
	err := c.db.QueryRow(ctx, `SELECT (SELECT count(*) FROM loom_dedup WHERE service=$1),
 (SELECT count(*) FROM loom_dedup_blocks WHERE service=$1)`, c.reg.Service).Scan(&s.Receipts, &s.Blocks)
	if err == nil && s.Receipts > 0 {
		// Read the column directly so SQLite decodes the declared timestamp.
		err = c.db.QueryRow(ctx, `SELECT at FROM loom_dedup WHERE service=$1 ORDER BY at LIMIT 1`, c.reg.Service).Scan(&s.Oldest)
		if errors.Is(err, ErrNoRows) {
			err = nil
		}
	}
	return s, err
}

func receiptBit(key string) (source string, block, mask int64) {
	i := strings.LastIndexByte(key, ':')
	if i < 1 {
		return
	}
	raw := key[i+1:]
	seq, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || seq <= 0 || strconv.FormatInt(seq, 10) != raw {
		return
	}
	return key[:i], (seq - 1) / 63, 1 << ((seq - 1) % 63)
}

// receivedSQL says whether there is a receipt of d: $1 is the service, and the others are numbered as given. Two events
// from the bus can have one number, if two publishers have one name or one begins to count again. Before the bus's attempt begins, it is asked for no more than the
// number (readForeign), as in v0.223.0, unless a dismissal left the receipt (writeReceiptOf). From then on only a receipt that names the very event (delivery.event) ends an attempt, a dead letter or a retry. One that names none proves nothing about
// this one, and what is not ended is parked or runs, as in v0.223.0: that wrote such receipts, and so does the dismissal of a letter that does not say which event it has. A bit in a block names none either.
// If the event of a letter or a retry is not told apart from any other (delivery.unsure), or nothing says which event it is, no receipt ends it.
func receivedSQL(d delivery, process, key, event, source, block, mask int) string {
	names := d.event != "" && !(d.parked && d.unsure)
	return fmt.Sprintf(`(%[4]t AND EXISTS (SELECT 1 FROM loom_dedup WHERE service=$1 AND process=$%[1]d AND event_key IN ($%[2]d::text, $%[2]d::text || '#' || $%[3]d::text) AND event=$%[3]d::text)
		OR false AND `, process, key, event, names) + blockReceivedSQL(process, source, block, mask) + `)` // so that every argument is named here too
}

// numberReceivedSQL is receivedSQL for whatever event has the number.
func numberReceivedSQL(process, key, source, block, mask int) string {
	return fmt.Sprintf(`(EXISTS (SELECT 1 FROM loom_dedup WHERE service=$1 AND process=$%d AND event_key=$%d) OR `, process, key) + blockReceivedSQL(process, source, block, mask) + `)`
}

func blockReceivedSQL(process, source, block, mask int) string {
	return fmt.Sprintf(`EXISTS (SELECT 1 FROM loom_dedup_blocks WHERE service=$1 AND process=$%d AND source=$%d AND block=$%d AND (mask & $%d::bigint)<>0)`, process, source, block, mask)
}

// writeReceipt leaves the receipt of a delivery that was settled: see writeReceiptOf.
func writeReceipt(ctx context.Context, q executor, d delivery, cond string, args ...any) (bool, error) {
	return writeReceiptOf(ctx, q, d, false, cond, args...)
}

// writeReceiptOf leaves the receipt of a delivery if cond holds, and answers whether it did. args are those of cond, and
// begin with the service, the process and the key. If the number has the receipt of another event, or one that does not say of
// which it is, this one gets a key of its own beside it. The receipt that is there is also that of a letter or a retry which no receipt ends.
//
// Before its attempt the bus goes by the number (readForeign), so a receipt must end no other event there that v0.223.0 would have run:
//   - dismissed marks that of a dismissal, which v0.223.0 does not have. The bus passes only the very event by for it. Once something with the
//     number is settled the number is over, as there, and the mark goes.
//   - v0.223.0 leaves none if a retry or a redrive settles an event that names this service as its source. So such a one, and its
//     dismissal, leaves only the one of its own key, which v0.223.0 beside this release does not find either.
//
// What does not say which event it is leaves none there.
func writeReceiptOf(ctx context.Context, q executor, d delivery, dismissed bool, cond string, args ...any) (bool, error) {
	n := len(args) + 1
	args = append(args, d.event)
	there, alone := `NOTHING`, d.itself && d.parked
	if d.parked && d.unsure {
		there = fmt.Sprintf(`UPDATE SET dismissed=loom_dedup.dismissed AND excluded.dismissed WHERE $%[1]d::text='' OR coalesce(loom_dedup.event, '')=$%[1]d::text`, n)
	}
	if alone && d.event == "" {
		return true, nil // no receipt ends it, which is all that cond asks of one without a row
	}
	if !alone {
		tag, err := q.Exec(ctx, fmt.Sprintf(`
		INSERT INTO loom_dedup (service, process, event_key, event, dismissed) SELECT $1::text,$2::text,$3::text,nullif($%d::text, ''),%t WHERE %s
		ON CONFLICT (service, process, event_key) DO %s`, n, dismissed, cond, there), args...)
		if err != nil || tag.RowsAffected() > 0 || d.event == "" {
			return err == nil && tag.RowsAffected() > 0, err
		}
	}
	tag, err := q.Exec(ctx, fmt.Sprintf(`
		INSERT INTO loom_dedup (service, process, event_key, event, dismissed) SELECT $1::text,$2::text,$3::text || '#' || $%d::text,$%d::text,%t
		WHERE (%t OR EXISTS (SELECT 1 FROM loom_dedup WHERE service=$1 AND process=$2 AND event_key=$3 AND coalesce(event, '')<>$%d::text)) AND %s
		ON CONFLICT (service, process, event_key) DO %s`, n, n, dismissed, alone, n, cond, there), args...)
	if err != nil || tag.RowsAffected() == 0 {
		return false, err
	}
	if !dismissed && !alone {
		_, err = q.Exec(ctx, `UPDATE loom_dedup SET dismissed=false WHERE service=$1 AND process=$2 AND event_key=$3 AND dismissed`, args[:3]...)
	}
	return err == nil, err
}

// CompactDedup packs this process's native positive receipts up to the
// source's inclusive replay watermark. Run only after ALL consumers have
// upgraded to block-aware reads; do not downgrade after compaction. Safe
// to repeat, including after cancellation: each batch commits atomically.
// Nonstandard keys and negative legacy ordinals are intentionally retained, and
// so is a receipt whose number a dead letter or a retry has, or that of a dismissal
// while nothing else with the number was settled, or that a retry, a redrive or a dismissal of an event from the bus left that
// names this service as its source: a bit does not say which event it is of.
// So an event that cannot be decoded, and whose dead letter was dismissed, is parked again if the
// bus brings it again after another one with its number was settled and compacted.
func (c *Client) CompactDedup(ctx context.Context, process, source string, through int64) (int64, error) {
	ctx, leave, err := c.enter(ctx, "compact dedup")
	if err != nil {
		return 0, err
	}
	defer leave()
	if process == "" || source == "" || through < 1 {
		return 0, fmt.Errorf("loom: compaction needs a process, source and positive watermark")
	}
	var total int64
	cursor := source + ":"
	for {
		next, n, err := c.compactReceipts(ctx, process, source, through, cursor)
		if err != nil {
			return total, err
		}
		total += n
		if next == cursor {
			return total, nil
		}
		cursor = next
	}
}

func (c *Client) compactReceipts(ctx context.Context, process, source string, through int64, cursor string) (string, int64, error) {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return cursor, 0, err
	}
	defer tx.Rollback(ctx)
	svc := c.reg.Service
	rows, err := tx.Query(ctx, `SELECT event_key FROM loom_dedup
 WHERE service=$1 AND process=$2 AND event_key>$3 AND substr(event_key,1,length($4::text))=$4 AND NOT dismissed
 AND event_key NOT IN (SELECT coalesce(`+c.letterKey()+`, '') FROM loom_dead_letters WHERE service=$1 AND runner='process:' || $2::text)
 AND '`+retryTimerType+`:process:' || $2::text || '/' || event_key NOT IN (SELECT coalesce(`+c.letterRetryKey()+`, '') FROM loom_dead_letters WHERE service=$1 AND runner='retry')
 AND NOT EXISTS (SELECT 1 FROM loom_timers t WHERE t.service=$1 AND t.key='`+retryTimerType+`:process:' || $2::text || '/' || loom_dedup.event_key AND t.`+isRetry+`)
 ORDER BY event_key LIMIT 512 FOR UPDATE`, svc, process, cursor, source+":")
	if err != nil {
		return cursor, 0, err
	}
	var keys []string
	masks := map[int64]int64{}
	for rows.Next() {
		if err := rows.Scan(&cursor); err != nil {
			rows.Close()
			return cursor, 0, err
		}
		src, block, bit := receiptBit(cursor)
		if src != source {
			continue
		}
		if block > (through-1)/63 || block == (through-1)/63 && bit > 1<<((through-1)%63) {
			continue
		}
		masks[block] |= bit
		keys = append(keys, cursor)
	}
	rows.Close()
	if err := rows.Err(); err != nil || len(keys) == 0 {
		return cursor, 0, err
	}
	for block, mask := range masks {
		if _, err := tx.Exec(ctx, `INSERT INTO loom_dedup_blocks(service,process,source,block,mask) VALUES($1,$2,$3,$4,$5)
 ON CONFLICT(service,process,source,block) DO UPDATE SET mask=loom_dedup_blocks.mask | excluded.mask`, svc, process, source, block, mask); err != nil {
			return cursor, 0, err
		}
	}
	args := []any{svc, process}
	marks := make([]string, len(keys))
	for i, k := range keys {
		args = append(args, k)
		marks[i] = "$" + strconv.Itoa(len(args))
	}
	tag, err := tx.Exec(ctx, `DELETE FROM loom_dedup WHERE service=$1 AND process=$2 AND event_key IN (`+strings.Join(marks, ",")+")", args...)
	if err != nil {
		return cursor, 0, err
	}
	return cursor, tag.RowsAffected(), tx.Commit(ctx)
}
