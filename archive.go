package loom

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/google/uuid"
)

// archive_state: 0 = hot, 1 = archived, 2 = explicitly restored (pinned).
// Keep the stream key, version and global sequence on the original row.
// A read sees the payload and its location in ONE statement snapshot, even
// while a concurrent worker moves it. No second connection or N+1 reads.
const eventPayloadSQL = `CASE WHEN archive_state<>1 THEN data END,
 CASE WHEN archive_state=1 THEN (SELECT packed FROM loom_event_archive WHERE seq=loom_events.global_seq) END`

const pgArchiveDDL = `
ALTER TABLE loom_events ADD COLUMN IF NOT EXISTS archive_state smallint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS loom_event_archive (
 seq bigint PRIMARY KEY REFERENCES loom_events(global_seq) ON DELETE CASCADE,
 packed bytea NOT NULL, raw_bytes bigint NOT NULL, archived_at timestamptz NOT NULL DEFAULT now()
);`

// SQLite doesn't enforce foreign keys by default. Use a trigger for stream
// deletion even for installations created before the archive migration.
const sqliteArchiveDDL = `
CREATE TABLE IF NOT EXISTS loom_event_archive (
 seq INTEGER PRIMARY KEY, packed blob NOT NULL, raw_bytes integer NOT NULL, archived_at timestamp NOT NULL DEFAULT (now())
);
CREATE TRIGGER IF NOT EXISTS loom_archive_delete AFTER DELETE ON loom_events
BEGIN DELETE FROM loom_event_archive WHERE seq=OLD.global_seq; END;`

func (c *Client) migrateArchive(ctx context.Context) error {
	if c.pool != nil {
		_, err := c.db.Exec(ctx, pgArchiveDDL)
		return err
	}
	var exists bool
	if err := c.db.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pragma_table_info('loom_events') WHERE name='archive_state')`).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := c.db.Exec(ctx, `ALTER TABLE loom_events ADD COLUMN archive_state integer NOT NULL DEFAULT 0`); err != nil {
			return err
		}
	}
	_, err := c.db.Exec(ctx, sqliteArchiveDDL)
	return err
}

// v1: version, uncompressed length, SHA-256 of the exact stored JSON,
// zlib stream. Never open a key or archive decrypted event fields.
const archiveHeader = 1 + 8 + sha256.Size

func packEvent(raw []byte) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte(1)
	buf.Write(binary.BigEndian.AppendUint64(nil, uint64(len(raw))))
	sum := sha256.Sum256(raw)
	buf.Write(sum[:])
	w := zlib.NewWriter(&buf)
	if _, err := w.Write(raw); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func eventPayload(hot, packed []byte) ([]byte, error) {
	if hot != nil {
		return hot, nil
	}
	if len(packed) < archiveHeader || packed[0] != 1 {
		return nil, errors.New("loom: missing or invalid event archive")
	}
	n := binary.BigEndian.Uint64(packed[1:9])
	if n > 1<<30 {
		return nil, errors.New("loom: oversized event archive")
	}
	r, err := zlib.NewReader(bytes.NewReader(packed[archiveHeader:]))
	if err != nil {
		return nil, fmt.Errorf("loom: opening archive: %w", err)
	}
	defer r.Close()
	raw, err := io.ReadAll(io.LimitReader(r, int64(n)+1))
	if err != nil {
		return nil, fmt.Errorf("loom: reading archive: %w", err)
	}
	sum := sha256.Sum256(raw)
	if len(raw) != int(n) || !bytes.Equal(sum[:], packed[9:archiveHeader]) {
		return nil, errors.New("loom: event archive checksum or size mismatch")
	}
	return raw, nil
}

type archiveRow struct {
	seq     int64
	payload []byte
}

func readArchiveRows(ctx context.Context, tx Tx, sql string, args ...any) ([]archiveRow, error) {
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batch []archiveRow
	for rows.Next() {
		var r archiveRow
		if err := rows.Scan(&r.seq, &r.payload); err != nil {
			return nil, err
		}
		batch = append(batch, r)
	}
	return batch, rows.Err()
}

// RestoreStream atomically puts all archived payloads of this stream back
// in the hot log. Pin those events so the next sweep won't undo the restore.
// Newly appended versions remain subject to the configured age policy.
func (c *Client) RestoreStream(ctx context.Context, aggregate, namespace string, id uuid.UUID) (int, error) {
	if c.retentionDryRun {
		return 0, fmt.Errorf("loom: retention is in dry-run mode")
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	total := 0
	for {
		batch, err := readArchiveRows(ctx, tx, `SELECT global_seq,(SELECT packed FROM loom_event_archive WHERE seq=global_seq)
   FROM loom_events WHERE service=$1 AND aggregate_type=$2 AND namespace=$3 AND aggregate_id=$4 AND archive_state=1
   ORDER BY global_seq LIMIT 250 FOR UPDATE`, c.reg.Service, aggregate, namespace, id)
		if err != nil {
			return 0, err
		}
		if len(batch) == 0 {
			break
		}
		for _, r := range batch {
			raw, err := c.payload(ctx, r.seq, nil, r.payload)
			if err != nil {
				return 0, err
			}
			if _, err := tx.Exec(ctx, `UPDATE loom_events SET data=$1::jsonb,archive_state=2 WHERE global_seq=$2`, string(raw), r.seq); err != nil {
				return 0, err
			}
			if _, err := tx.Exec(ctx, `DELETE FROM loom_event_archive WHERE seq=$1`, r.seq); err != nil {
				return 0, err
			}
			total++
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return total, nil
}
