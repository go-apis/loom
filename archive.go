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

const sqliteArchiveColumnDDL = `ALTER TABLE loom_events ADD COLUMN archive_state integer NOT NULL DEFAULT 0`

// SQLite doesn't enforce foreign keys by default. Use a trigger for stream
// deletion even for installations created before the archive migration.
const sqliteArchiveTableDDL = `
CREATE TABLE IF NOT EXISTS loom_event_archive (
 seq INTEGER PRIMARY KEY, packed blob NOT NULL, raw_bytes integer NOT NULL, archived_at timestamp NOT NULL DEFAULT (now())
);`

const sqliteArchiveDDL = sqliteArchiveTableDDL + `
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
		if _, err := c.db.Exec(ctx, sqliteArchiveColumnDDL); err != nil {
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
	raw, _, err := unpackEvent(context.Background(), packed)
	return raw, err
}

// Older readers stop at the end of the zlib stream. New local archives
// append a checksum binding the exact v1 bytes to their service and sequence.
func unpackEvent(ctx context.Context, packed []byte) (raw, trailer []byte, err error) {
	if len(packed) < archiveHeader || packed[0] != 1 {
		return nil, nil, errors.New("loom: missing or invalid event archive")
	}
	n := binary.BigEndian.Uint64(packed[1:9])
	if n > 1<<30 {
		return nil, nil, errors.New("loom: oversized event archive")
	}
	src := bytes.NewReader(packed[archiveHeader:])
	r, err := zlib.NewReader(src)
	if err != nil {
		return nil, nil, fmt.Errorf("loom: opening archive: %w", err)
	}
	defer r.Close()
	raw, err = io.ReadAll(io.LimitReader(archiveInflateReader{ctx, r}, int64(n)+1))
	if err != nil {
		return nil, nil, fmt.Errorf("loom: reading archive: %w", err)
	}
	sum := sha256.Sum256(raw)
	if len(raw) != int(n) || !bytes.Equal(sum[:], packed[9:archiveHeader]) {
		return nil, nil, errors.New("loom: event archive checksum or size mismatch")
	}
	return raw, packed[len(packed)-src.Len():], nil
}

type archiveInflateReader struct {
	ctx context.Context
	io.Reader
}

func (r archiveInflateReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

func (c *Client) archiveIdentity(seq int64, packed []byte) []byte {
	return archiveIdentity(c.reg.Service, seq, packed)
}

func archiveIdentity(service string, seq int64, packed []byte) []byte {
	h := sha256.New()
	h.Write(binary.BigEndian.AppendUint64([]byte(service), uint64(seq)))
	h.Write(packed)
	return h.Sum(nil)
}

type archiveRow struct {
	seq     int64
	payload []byte
}

func readArchiveRows(ctx context.Context, q querier, sql string, args ...any) ([]archiveRow, error) {
	rows, err := q.Query(ctx, sql, args...)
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
