package loom

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"
)

// ArchiveStore holds immutable, encrypted blocks. Use a private gcs.Store
// separate from uploads. CreateArchive must refuse to replace an object.
type ArchiveStore interface {
	CreateArchive(ctx context.Context, key string, data []byte) error
	Open(ctx context.Context, key string) (io.ReadCloser, error)
}

const (
	remoteVersion       = 2
	archiveTimeout      = 30 * time.Second
	blockTarget         = 4 << 20
	maxBlock            = 32 << 20
	maxBlockEvents      = 250
	archiveSealOverhead = 12 + 16 // GCM nonce and authentication tag
)

// The database holds either the original v1 packed event or a fixed-size v2
// reference. The random key is unique to ONE event, never stored in GCS, a
// URL or the block cache. Deleting a reference cannot strand a shared key.
// All readers must understand v2 before offload is enabled.
type archiveRef struct {
	Version        uint8
	Digest         [sha256.Size]byte
	Offset, Length uint32
	Key            [32]byte
}

func (r *archiveRef) aead() (cipher.AEAD, error) {
	block, err := aes.NewCipher(r.Key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func blockKey(id [32]byte) string { return fmt.Sprintf("loom-archive/v1/%x", id) }
func (c *Client) archiveAAD(seq int64) []byte {
	return binary.BigEndian.AppendUint64([]byte(c.reg.Service), uint64(seq))
}

var errArchiveBlockChecksum = errors.New("loom: archive block size or checksum mismatch")

func (c *Client) readBlock(ctx context.Context, id [32]byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, archiveTimeout)
	defer cancel()
	// cachedBlock calls this in a goroutine of its own, where no caller could catch a panic.
	block, err := shielded(ctx, c.log, "the ArchiveStore", func() ([]byte, error) {
		r, err := c.archiveStore.Open(ctx, blockKey(id))
		if err != nil {
			return nil, fmt.Errorf("loom: read archive block: %w", asked(err))
		}
		defer r.Close()
		block, err := io.ReadAll(io.LimitReader(r, maxBlock+1))
		if err != nil {
			return nil, fmt.Errorf("loom: download archive block: %w", asked(err))
		}
		return block, nil
	})
	if err != nil {
		return nil, err
	}
	if len(block) > maxBlock || sha256.Sum256(block) != id {
		return nil, errArchiveBlockChecksum
	}
	return block, nil
}

// payload handles all readers (log, fold, replay, export, comparison, fork
// and restore). GCS never sees the uncompressed bytes or a stream name.
func (c *Client) payload(ctx context.Context, seq int64, hot, packed []byte) ([]byte, error) {
	if hot != nil || len(packed) == 0 || packed[0] != remoteVersion {
		return eventPayload(hot, packed)
	}
	ref, err := decodeArchiveRef(packed)
	if err != nil {
		return nil, err
	}
	sealed, err := c.archiveCiphertext(ctx, ref)
	if err != nil {
		return nil, err
	}
	return c.openArchiveEvent(seq, ref, sealed)
}

func decodeArchiveRef(packed []byte) (archiveRef, error) {
	var ref archiveRef
	if len(packed) != binary.Size(ref) {
		return ref, errors.New("loom: malformed archive reference")
	}
	_, err := binary.Decode(packed, binary.BigEndian, &ref)
	return ref, err
}

func (c *Client) archiveCiphertext(ctx context.Context, ref archiveRef) ([]byte, error) {
	if c.archiveStore == nil {
		return nil, errors.New("loom: reading an offloaded event requires Config.ArchiveStore")
	}
	block, err := c.cachedBlock(ctx, ref.Digest)
	if err != nil {
		return nil, err
	}
	return ref.ciphertext(block)
}

func (ref archiveRef) ciphertext(block []byte) ([]byte, error) {
	end := uint64(ref.Offset) + uint64(ref.Length)
	if end > uint64(len(block)) {
		return nil, errors.New("loom: invalid archive block offset")
	}
	return block[ref.Offset:end], nil
}

func (c *Client) openArchiveEvent(seq int64, ref archiveRef, sealed []byte) ([]byte, error) {
	local, err := c.openArchivePacked(seq, ref, sealed)
	if err != nil {
		return nil, err
	}
	return eventPayload(nil, local)
}

func (c *Client) openArchivePacked(seq int64, ref archiveRef, sealed []byte) ([]byte, error) {
	aead, err := ref.aead()
	if err != nil {
		return nil, err
	}
	local, err := aead.Open(nil, nil, sealed, c.archiveAAD(seq))
	if err != nil {
		return nil, fmt.Errorf("loom: authenticate archived event %d: %w", seq, err)
	}
	return local, nil
}

// OffloadArchives moves existing local archives of one aggregate, including
// those written by v0.152. Oversize v1 events remain local and are counted
// by PreviewRetention. No hot or restored event is eligible. Each block
// is verified independently. A retry skips all committed references.
func (c *Client) OffloadArchives(ctx context.Context, aggregate string) (int, error) {
	ctx, leave, err := c.enter(ctx, "offload archives")
	if err != nil {
		return 0, err
	}
	defer leave()
	return c.offloadArchives(ctx, aggregate)
}

func (c *Client) offloadArchives(ctx context.Context, aggregate string) (int, error) {
	if c.retentionDryRun {
		return 0, errors.New("loom: retention is in dry-run mode")
	}
	if c.archiveStore == nil {
		return 0, errors.New("loom: offload requires Config.ArchiveStore")
	}
	if c.reg.aggregateDef(aggregate) == nil {
		return 0, fmt.Errorf("loom: unknown aggregate %q", aggregate)
	}
	var after int64
	total := 0
	for {
		batch, err := c.localArchives(ctx, aggregate, after)
		if err != nil || len(batch) == 0 {
			return total, err
		}
		n, err := c.offloadBlock(ctx, aggregate, batch)
		if err != nil {
			return total, err
		}
		total += n
		after = batch[len(batch)-1].seq
	}
}

func (c *Client) localArchives(ctx context.Context, aggregate string, after int64) ([]archiveRow, error) {
	rows, err := c.db.Query(ctx, `SELECT a.seq,a.packed FROM loom_event_archive a JOIN loom_events e ON a.seq=e.global_seq
 WHERE e.service=$1 AND e.aggregate_type=$2 AND e.archive_state=1 AND a.seq>$3
 AND length(a.packed)<=$4 AND substr(a.packed,1,1)=$5
 ORDER BY a.seq LIMIT $6`, c.reg.Service, aggregate, after, c.maxPackedBytes, []byte{1}, maxBlockEvents)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batch []archiveRow
	size := 0
	for rows.Next() {
		var r archiveRow
		if err := rows.Scan(&r.seq, &r.payload); err != nil {
			return nil, err
		}
		size += len(r.payload) + archiveSealOverhead
		if size > blockTarget && len(batch) > 0 {
			break
		}
		batch = append(batch, r)
	}
	return batch, rows.Err()
}

// No database connection, row lock or transaction is retained across cloud
// writes or readback. If restore/delete/another uploader won the race, the
// compare-and-swap cannot publish stale bytes. Orphans contain no keys.
func (c *Client) offloadBlock(ctx context.Context, aggregate string, batch []archiveRow) (int, error) {
	refs := make([]archiveRef, len(batch))
	var block []byte
	for i, r := range batch {
		if _, err := eventPayload(nil, r.payload); err != nil {
			return 0, fmt.Errorf("loom: invalid local archive at %d: %w", r.seq, err)
		}
		ref := &refs[i]
		ref.Version = remoteVersion
		if _, err := rand.Read(ref.Key[:]); err != nil {
			return 0, err
		}
		aead, err := ref.aead()
		if err != nil {
			return 0, err
		}
		ref.Offset = uint32(len(block))
		block = aead.Seal(block, nil, r.payload, c.archiveAAD(r.seq))
		ref.Length = uint32(len(block)) - ref.Offset
	}
	digest := sha256.Sum256(block)
	upload, cancel := context.WithTimeout(ctx, archiveTimeout)
	err := c.archiveStore.CreateArchive(upload, blockKey(digest), block)
	cancel()
	if err != nil {
		return 0, fmt.Errorf("loom: create archive block: %w", err)
	}
	// Always bypass the cache for readback. Digest covers every byte, including
	// the nonce and authentication tag of every event in this block.
	if _, err := c.readBlock(ctx, digest); err != nil {
		return 0, fmt.Errorf("loom: verify archive upload: %w", err)
	}
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)
	n := 0
	for i, r := range batch {
		refs[i].Digest = digest
		ref, err := binary.Append(nil, binary.BigEndian, refs[i])
		if err != nil {
			return 0, err
		}
		tag, err := tx.Exec(ctx, `UPDATE loom_event_archive SET packed=$1 WHERE seq=$2 AND packed=$3
    AND EXISTS(SELECT 1 FROM loom_events WHERE global_seq=$2 AND service=$4 AND aggregate_type=$5 AND archive_state=1)`, ref, r.seq, r.payload, c.reg.Service, aggregate)
		if err != nil {
			return 0, err
		}
		n += int(tag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return n, nil
}
