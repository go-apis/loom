package loom

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// ArchiveObject identifies a live immutable object generation. Size is in bytes.
type ArchiveObject struct {
	Key        string    `json:"key"`
	Generation uint64    `json:"generation,string"`
	Size       int64     `json:"size_bytes"`
	Created    time.Time `json:"created"`
}

// ArchiveLister enumerates every live object under loom-archive/ in one bucket.
// ListArchives must call visit synchronously, follow every page, and propagate
// visitor and provider errors. No reads of object contents or writes are needed.
type ArchiveLister interface {
	ArchiveBucket() string
	ListArchives(ctx context.Context, visit func(ArchiveObject) error) error
}

// ArchiveOrphanReport is an observation about the selected database only.
type ArchiveOrphanReport struct {
	Candidates     []ArchiveObject `json:"candidates"`
	CandidateBytes int64           `json:"candidate_bytes"`
	Cost           string          `json:"cost"`
	Recovery       string          `json:"recovery"`
}

var errOrphanInventory = errors.New("loom: incomplete or invalid archive object inventory")
var errOrphanScan = errors.New("loom: incomplete or invalid database archive inventory")

// PreviewArchiveOrphans checks all services and namespaces, independent of the
// client registry. confirmedBucket is the caller's deployment-level assertion
// that ALL remote references in this database use that single bucket. A zero
// grace uses 24 hours. An error invalidates the whole report.
func (c *Client) PreviewArchiveOrphans(ctx context.Context, list ArchiveLister, confirmedBucket string, grace time.Duration) (ArchiveOrphanReport, error) {
	var empty ArchiveOrphanReport
	if list == nil || strings.TrimSpace(confirmedBucket) == "" || confirmedBucket != list.ArchiveBucket() {
		return empty, errors.New("loom: confirm the single archive bucket for this database")
	}
	if grace == 0 {
		grace = 24 * time.Hour
	}
	if grace < 2*archiveTimeout {
		return empty, errors.New("loom: archive grace must be at least one minute")
	}
	cutoff := nowUTC().Add(-grace)
	var candidates map[string]ArchiveObject
	for pass := 0; pass < 2; pass++ {
		objects, err := listArchiveObjects(ctx, list, confirmedBucket)
		if err != nil {
			return empty, err
		}
		used, err := c.orphanReferences(ctx, objects)
		if ctx.Err() != nil {
			return empty, ctx.Err()
		}
		if err != nil {
			return empty, err
		}
		for k, o := range objects {
			prev, existed := candidates[k]
			if used[k] || !o.Created.Before(cutoff) || (pass == 1 && (!existed || prev.Generation != o.Generation || prev.Size != o.Size || !prev.Created.Equal(o.Created))) {
				delete(objects, k)
			}
		}
		candidates = objects
	}
	report := ArchiveOrphanReport{
		Candidates: []ArchiveObject{},
		Cost:       "Candidate bytes are live ciphertext storage. Pricing depends on storage class, region, retention and operation charges.",
		Recovery:   "Backups, other databases and pending uploads may need these exact generations. Preserve ciphertext and matching database backups for recovery.",
	}
	for _, o := range candidates {
		if o.Size > math.MaxInt64-report.CandidateBytes {
			return empty, errOrphanInventory
		}
		report.Candidates = append(report.Candidates, o)
		report.CandidateBytes += o.Size
	}
	sort.Slice(report.Candidates, func(i, j int) bool { return report.Candidates[i].Key < report.Candidates[j].Key })
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	return report, nil
}

func listArchiveObjects(ctx context.Context, list ArchiveLister, confirmedBucket string) (map[string]ArchiveObject, error) {
	objects := make(map[string]ArchiveObject)
	err := list.ListArchives(ctx, func(o ArchiveObject) error {
		suffix, ok := strings.CutPrefix(o.Key, "loom-archive/v1/")
		if !ok || len(suffix) != 64 || suffix != strings.ToLower(suffix) || o.Generation == 0 || o.Size <= 0 || o.Size > maxBlock || o.Created.IsZero() {
			return errOrphanInventory
		}
		if _, err := hex.DecodeString(suffix); err != nil {
			return errOrphanInventory
		}
		if _, ok := objects[o.Key]; ok {
			return errOrphanInventory
		}
		objects[o.Key] = o
		return ctx.Err()
	})
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || list.ArchiveBucket() != confirmedBucket {
		return nil, errOrphanInventory
	}
	return objects, nil
}

func (c *Client) orphanReferences(ctx context.Context, objects map[string]ArchiveObject) (map[string]bool, error) {
	var q querier = c.db
	if c.pool != nil {
		// A role subject to row-level security must fail rather than silently
		// seeing a filtered set of references. Keep this setting transaction-local.
		tx, err := c.db.Begin(ctx)
		if err != nil {
			return nil, errOrphanScan
		}
		defer tx.Rollback(ctx)
		if _, err = tx.Exec(ctx, "SET LOCAL row_security = off"); err != nil {
			return nil, errOrphanScan
		}
		q = tx
	}
	// The first arm includes detached archive rows. The second detects missing
	// rows and unsupported states in the same statement snapshot.
	rows, err := q.Query(ctx, `SELECT a.seq,e.service,e.archive_state,a.packed,a.raw_bytes
 FROM loom_event_archive a LEFT JOIN loom_events e ON e.global_seq=a.seq
 UNION ALL SELECT e.global_seq,e.service,e.archive_state,NULL,0 FROM loom_events e
 WHERE e.archive_state NOT IN (0,1,2) OR (e.archive_state=1 AND NOT EXISTS
 (SELECT 1 FROM loom_event_archive a WHERE a.seq=e.global_seq))`)
	if err != nil {
		return nil, errOrphanScan
	}
	defer rows.Close()
	used := make(map[string]bool)
	for rows.Next() {
		var seq, rawBytes int64
		var state int
		var service string
		var packed []byte
		if err := rows.Scan(&seq, &service, &state, &packed, &rawBytes); err != nil || state != 1 || len(packed) == 0 || rawBytes < 0 || rawBytes > 1<<30 {
			return nil, errOrphanScan
		}
		switch packed[0] {
		case 1:
			raw, trailer, err := unpackEvent(ctx, packed)
			if err != nil || int64(len(raw)) != rawBytes || !utf8.Valid(raw) || !json.Valid(raw) {
				return nil, errOrphanScan
			}
			if len(trailer) > 0 && !bytes.Equal(trailer, archiveIdentity(service, seq, packed[:len(packed)-len(trailer)])) {
				return nil, errOrphanScan
			}
		case remoteVersion:
			ref, err := decodeArchiveRef(packed)
			key := blockKey(ref.Digest)
			obj, ok := objects[key]
			if err == nil && !ok {
				return nil, errors.New("loom: referenced archive block absent from the confirmed bucket inventory")
			}
			if err != nil || ref.Length <= archiveSealOverhead+archiveHeader || uint64(ref.Offset)+uint64(ref.Length) > uint64(obj.Size) {
				return nil, errOrphanScan
			}
			used[key] = true
		default:
			return nil, errOrphanScan
		}
	}
	if rows.Err() != nil {
		return nil, errOrphanScan
	}
	return used, nil
}
