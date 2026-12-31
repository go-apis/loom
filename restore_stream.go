package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"

	"github.com/google/uuid"
)

const restoreScope = ` FROM loom_events e WHERE e.service=$1 AND e.aggregate_type=$2 AND e.namespace=$3 AND e.aggregate_id=$4`
const restoreSelect = `SELECT e.global_seq,e.version,e.archive_state,(SELECT packed FROM loom_event_archive WHERE seq=e.global_seq)`

var errRestoreChanged = errors.New("loom: stream changed during restore, retry")

// Hash a length-delimited, ordered snapshot including hot and pinned members.
// Keeping only the digest avoids a stream-sized manifest of payloads or keys.
type restoreRow struct {
	seq     int64
	version int
	state   int
	packed  []byte
}

func (r restoreRow) fingerprint(h hash.Hash) {
	var header [32]byte
	binary.BigEndian.PutUint64(header[:8], uint64(r.seq))
	binary.BigEndian.PutUint64(header[8:16], uint64(r.version))
	binary.BigEndian.PutUint64(header[16:24], uint64(r.state))
	binary.BigEndian.PutUint64(header[24:], uint64(len(r.packed)))
	h.Write(header[:])
	h.Write(r.packed)
}

// RestoreStream atomically returns this stream's archived events to hot SQL
// and pins them. Newly appended versions remain subject to the age policy.
func (c *Client) RestoreStream(ctx context.Context, aggregate, namespace string, id uuid.UUID) (int, error) {
	ctx, leave, err := c.enter(ctx, "restore stream")
	if err != nil {
		return 0, err
	}
	defer leave()
	if c.retentionDryRun {
		return 0, errors.New("loom: retention is in dry-run mode")
	}
	if err := c.reg.notForLedgers("restore", aggregate, keepsSteps); err != nil {
		return 0, err
	}
	scope := []any{c.reg.Service, aggregate, namespace, id}
	expected, last, archived, err := c.restoreSnapshot(ctx, scope)
	if err != nil || !archived {
		return 0, err
	}

	staged := sha256.New()
	spool, err := c.stageRemoteArchives(ctx, scope, last, staged)
	defer func() {
		if spool != nil {
			spool.Close()
			os.Remove(spool.Name())
		}
	}()
	if err != nil {
		return 0, err
	}

	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	// Serialize appends as well as locking existing members. The event locks
	// exclude retention/deletion; the conditional delete also checks offload.
	if err := c.lockLog(ctx, tx); err != nil {
		return 0, err
	}
	actual := sha256.New()
	remote := sha256.New()
	total := 0
	var after int64
	for {
		batch, err := lockedRestoreBatch(ctx, tx, scope, after)
		if err != nil {
			return 0, err
		}
		if len(batch) == 0 {
			break
		}
		for _, r := range batch {
			r.fingerprint(actual)
			after = r.seq
			if r.state != 1 {
				continue
			}
			if len(r.packed) > 0 && r.packed[0] == remoteVersion {
				remote.Write(r.packed)
			}
			raw, err := c.stagedPayload(r, spool)
			if err != nil {
				return 0, err
			}
			tag, err := tx.Exec(ctx, `DELETE FROM loom_event_archive WHERE seq=$1 AND packed=$2`, r.seq, r.packed)
			if err != nil {
				return 0, err
			}
			if tag.RowsAffected() != 1 {
				return 0, errRestoreChanged
			}
			if _, err := tx.Exec(ctx, `UPDATE loom_events SET data=$1::jsonb,archive_state=2 WHERE global_seq=$2`, string(raw), r.seq); err != nil {
				return 0, err
			}
			total++
		}
	}
	if !bytes.Equal(expected, actual.Sum(nil)) || !bytes.Equal(staged.Sum(nil), remote.Sum(nil)) {
		return 0, errRestoreChanged
	}
	if err := c.looksAgain(ctx, tx); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return total, nil
}

func (c *Client) restoreSnapshot(ctx context.Context, scope []any) (digest []byte, last int64, archived bool, err error) {
	rows, err := c.db.Query(ctx, restoreSelect+restoreScope+` ORDER BY e.global_seq`, scope...)
	if err != nil {
		return nil, 0, false, err
	}
	defer rows.Close()
	h := sha256.New()
	for rows.Next() {
		var r restoreRow
		if err := rows.Scan(&r.seq, &r.version, &r.state, &r.packed); err != nil {
			return nil, 0, false, err
		}
		r.fingerprint(h)
		last = r.seq
		archived = archived || r.state == 1
	}
	return h.Sum(nil), last, archived, rows.Err()
}

// Copy just the authenticated event slices, in sequence order. Rows are
// closed by readArchiveRows before the first cache miss can block.
func (c *Client) stageRemoteArchives(ctx context.Context, scope []any, last int64, staged hash.Hash) (*os.File, error) {
	var spool *os.File
	var after int64
	for {
		args := append(scope, after, last, []byte{remoteVersion}, binary.Size(archiveRef{})+1)
		batch, err := readArchiveRows(ctx, c.db, `SELECT e.global_seq,substr(a.packed,1,$8)
 FROM loom_event_archive a JOIN loom_events e ON e.global_seq=a.seq
 WHERE e.service=$1 AND e.aggregate_type=$2 AND e.namespace=$3 AND e.aggregate_id=$4
 AND e.archive_state=1 AND e.global_seq>$5 AND e.global_seq<=$6 AND substr(a.packed,1,1)=$7
 ORDER BY e.global_seq LIMIT 250`, args...)
		if err != nil {
			return spool, err
		}
		if len(batch) == 0 {
			break
		}
		for _, r := range batch {
			ref, err := decodeArchiveRef(r.payload)
			if err != nil {
				return spool, err
			}
			sealed, err := c.archiveCiphertext(ctx, ref)
			if err != nil {
				return spool, err
			}
			if _, err := c.openArchiveEvent(r.seq, ref, sealed); err != nil {
				return spool, err
			}
			if spool == nil {
				spool, err = os.CreateTemp("", "loom-restore-*")
				if err != nil {
					return spool, err
				}
			}
			if _, err := spool.Write(sealed); err != nil {
				return spool, err
			}
			staged.Write(r.payload) // fixed-size references in stream order
			after = r.seq
		}
	}
	if spool != nil {
		if _, err := spool.Seek(0, io.SeekStart); err != nil {
			return spool, err
		}
	}

	return spool, nil
}

func lockedRestoreBatch(ctx context.Context, tx Tx, scope []any, after int64) ([]restoreRow, error) {
	rows, err := tx.Query(ctx, restoreSelect+restoreScope+` AND e.global_seq>$5 ORDER BY e.global_seq LIMIT 250 FOR UPDATE OF e`, append(scope, after)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batch []restoreRow
	size := 0
	for rows.Next() {
		var r restoreRow
		if err := rows.Scan(&r.seq, &r.version, &r.state, &r.packed); err != nil {
			return nil, err
		}
		batch = append(batch, r)
		size += len(r.packed)
		if size >= blockTarget {
			break
		}
	}
	return batch, rows.Err()
}

func (c *Client) stagedPayload(r restoreRow, spool *os.File) ([]byte, error) {
	if len(r.packed) == 0 || r.packed[0] != remoteVersion {
		return eventPayload(nil, r.packed)
	}
	ref, err := decodeArchiveRef(r.packed)
	if err != nil {
		return nil, err
	}
	if spool == nil || ref.Length > maxBlock {
		return nil, errRestoreChanged
	}
	sealed := make([]byte, ref.Length)
	if _, err := io.ReadFull(spool, sealed); err != nil {
		return nil, fmt.Errorf("loom: reading staged ciphertext: %w", err)
	}
	return c.openArchiveEvent(r.seq, ref, sealed)
}
