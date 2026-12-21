package loom

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// ArchiveVerifyPage describes one ordered page of archived events.
// After is an exclusive global sequence. Limit defaults to 100 (maximum 250).
type ArchiveVerifyPage struct {
	After int64
	Limit int
}

// ArchiveFailure contains only the event sequence and a fixed diagnostic code.
type ArchiveFailure struct {
	Sequence int64  `json:"sequence"`
	Reason   string `json:"reason"`
}

// ArchiveVerification covers completed rows, including failures. Resume with
// After=LastSequence until Checked is zero. A short page can have a successor.
type ArchiveVerification struct {
	LastSequence int64            `json:"last_sequence"`
	Checked      int              `json:"checked"`
	Verified     int              `json:"verified"`
	Local        int              `json:"local"`
	Remote       int              `json:"remote"`
	StoredBytes  int64            `json:"stored_bytes"` // packed SQL bytes, including references
	RawBytes     int64            `json:"raw_bytes"`    // verified JSON bytes
	BlockBytes   int64            `json:"block_bytes"`  // digest-verified bytes fetched from store
	Failures     []ArchiveFailure `json:"failures,omitempty"`
}

// VerifyArchives cold-reads one page for the configured service. Both shared
// block caches are bypassed. Integrity failures are returned in the report.
func (c *Client) VerifyArchives(ctx context.Context, page ArchiveVerifyPage) (ArchiveVerification, error) {
	report, err := c.verifyArchives(ctx, page, "", nil)
	if err == nil {
		c.lastArchivePage.Store(&DiagnosticArchivePage{
			At: time.Now().UTC(), After: page.After, LastSequence: report.LastSequence,
			Checked: report.Checked, Verified: report.Verified,
		})
	}
	return report, err
}

// VerifyArchiveScope cold-reads one page for an exact aggregate and namespace.
func (c *Client) VerifyArchiveScope(ctx context.Context, aggregate, namespace string, page ArchiveVerifyPage) (ArchiveVerification, error) {
	return c.verifyArchives(ctx, page, " AND e.aggregate_type=$4 AND e.namespace=$5", []any{aggregate, namespace})
}

// RehearseRestoreStream checks the cold payloads RestoreStream would need
// for one stream. It never pins events, invokes handlers or writes a spool.
func (c *Client) RehearseRestoreStream(ctx context.Context, aggregate, namespace string, id uuid.UUID, page ArchiveVerifyPage) (ArchiveVerification, error) {
	return c.verifyArchives(ctx, page, " AND e.aggregate_type=$4 AND e.namespace=$5 AND e.aggregate_id=$6", []any{aggregate, namespace, id})
}

type verifyRow struct {
	archiveRow
	rawSize int64
	missing bool
}

func (c *Client) verifyArchives(ctx context.Context, page ArchiveVerifyPage, scope string, args []any) (ArchiveVerification, error) {
	report := ArchiveVerification{LastSequence: page.After}
	if page.After < 0 || page.Limit < 0 || page.Limit > maxBlockEvents {
		return report, errors.New("loom: invalid archive verification page")
	}
	if page.Limit == 0 {
		page.Limit = 100
	}
	rows, err := c.db.Query(ctx, `SELECT e.global_seq,a.packed,coalesce(a.raw_bytes,0),a.seq IS NULL
 FROM loom_events e LEFT JOIN loom_event_archive a ON a.seq=e.global_seq
 WHERE e.service=$1 AND e.archive_state=1 AND e.global_seq>$2`+scope+` ORDER BY e.global_seq LIMIT $3`,
		append([]any{c.reg.Service, page.After, page.Limit}, args...)...)
	if err != nil {
		return report, verifyQueryError(ctx)
	}
	var batch []verifyRow
	size := 0
	for rows.Next() {
		var r verifyRow
		if err := rows.Scan(&r.seq, &r.payload, &r.rawSize, &r.missing); err != nil {
			rows.Close()
			return report, verifyQueryError(ctx)
		}
		batch = append(batch, r)
		size += len(r.payload)
		if size >= blockTarget {
			break
		}
	}
	rows.Close()
	if rows.Err() != nil {
		return report, verifyQueryError(ctx)
	}
	// Retain at most the last cold block and only within this request.
	var cold verifyBlock
	for _, r := range batch {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		remote := len(r.payload) > 0 && r.payload[0] == remoteVersion
		raw, reason := c.verifyArchiveRow(ctx, r, remote, &cold, &report)
		if err := ctx.Err(); err != nil {
			return report, err
		}
		if remote {
			report.Remote++
		} else if !r.missing && len(r.payload) > 0 && r.payload[0] == 1 {
			report.Local++
		}
		report.Checked++
		report.LastSequence = r.seq
		report.StoredBytes += int64(len(r.payload))
		if reason != "" {
			report.Failures = append(report.Failures, ArchiveFailure{r.seq, reason})
		} else {
			report.Verified++
			report.RawBytes += int64(len(raw))
		}
	}
	return report, ctx.Err()
}

func verifyQueryError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New("loom: archive verification query failed")
}

type verifyBlock struct {
	id      [32]byte
	data    []byte
	failure string
}

func (c *Client) verifyArchiveRow(ctx context.Context, r verifyRow, remote bool, cold *verifyBlock, report *ArchiveVerification) ([]byte, string) {
	if r.missing {
		return nil, "missing_archive"
	}
	packed := r.payload
	if remote {
		ref, err := decodeArchiveRef(packed)
		if err != nil {
			return nil, "invalid_reference"
		}
		if c.archiveStore == nil {
			return nil, "store_unconfigured"
		}
		if (cold.data == nil && cold.failure == "") || cold.id != ref.Digest {
			*cold = verifyBlock{id: ref.Digest}
			cold.data, err = c.readBlock(ctx, ref.Digest)
			switch {
			case errors.Is(err, errArchiveBlockChecksum):
				cold.failure = "block_checksum"
			case err != nil:
				cold.failure = "block_unavailable"
			default:
				report.BlockBytes += int64(len(cold.data))
			}
		}
		if cold.failure != "" {
			return nil, cold.failure
		}
		sealed, err := ref.ciphertext(cold.data)
		if err != nil {
			return nil, "invalid_reference"
		}
		packed, err = c.openArchivePacked(r.seq, ref, sealed)
		if err != nil {
			return nil, "authentication"
		}
	}
	raw, trailer, err := unpackEvent(ctx, packed)
	if err != nil || int64(len(raw)) != r.rawSize {
		return nil, "invalid_payload"
	}
	if !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, "invalid_json"
	}
	if len(trailer) == 0 {
		if !remote {
			return nil, "legacy_identity_unverified"
		}
	} else if !bytes.Equal(trailer, c.archiveIdentity(r.seq, packed[:len(packed)-len(trailer)])) {
		return nil, "identity"
	}
	return raw, ""
}
