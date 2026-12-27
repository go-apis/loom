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

// CompactDedup packs this process's native positive receipts up to the
// source's inclusive replay watermark. Run only after ALL consumers have
// upgraded to block-aware reads; do not downgrade after compaction. Safe
// to repeat, including after cancellation: each batch commits atomically.
// Nonstandard keys and negative legacy ordinals are intentionally retained.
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
 WHERE service=$1 AND process=$2 AND event_key>$3 AND substr(event_key,1,length($4::text))=$4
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
