package loom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
)

// RecoveryManifest is independent evidence for one complete namespace/aggregate
// prefix. Streams must enumerate every stream present through Watermark.
type RecoveryManifest struct {
	Service   string           `json:"service"`
	Namespace string           `json:"namespace"`
	Aggregate string           `json:"aggregate"`
	Watermark int64            `json:"watermark"`
	Streams   []RecoveryStream `json:"streams"`
}

// RecoveryStream records the expected version, canonical state digest and known
// key erasure of one stream at the cut. A stream that got new personal data after
// its erasure has a new key: what is older than the key counts as erased.
type RecoveryStream struct {
	ID          uuid.UUID `json:"id"`
	Version     int       `json:"version"`
	StateSHA256 string    `json:"state_sha256"`
	Erased      bool      `json:"erased"`
}

// RecoveryReport counts completed work only. Status is "verified" only on success.
type RecoveryReport struct {
	Status            string `json:"status"`
	Watermark         int64  `json:"watermark"`
	SchemaCurrent     bool   `json:"schema_current"`
	StreamsVerified   int    `json:"streams_verified"`
	EventsRead        int64  `json:"events_read"`
	ArchivesVerified  int64  `json:"archives_verified"`
	OffloadedVerified int64  `json:"offloaded_verified"`
	FieldsDecrypted   int64  `json:"fields_decrypted"`
	FieldsErased      int64  `json:"fields_erased"`
}

func (m RecoveryManifest) valid(r *Registry) bool {
	if r == nil || m.Service == "" || r.Service != m.Service || strings.TrimSpace(m.Namespace) == "" || m.Watermark <= 0 || len(m.Streams) == 0 {
		return false
	}
	a := r.aggregateDef(m.Aggregate)
	if a == nil || !a.VerifyReplay || a.NewState == nil {
		return false
	}
	seen := map[uuid.UUID]bool{}
	for _, s := range m.Streams {
		digest, err := hex.DecodeString(s.StateSHA256)
		if s.ID == uuid.Nil || seen[s.ID] || s.Version < 1 || err != nil || len(digest) != sha256.Size {
			return false
		}
		seen[s.ID] = true
	}
	return true
}

// CheckRecovery uses only the registry, DB or SQLitePath, SQLiteListIndexes,
// Keys and ArchiveStore from cfg. isolatedRestore must match the absolute
// SQLite path or the actual PostgreSQL database name. Isolation is an
// operator assertion. No serving client or background workers are started.
func CheckRecovery(ctx context.Context, cfg Config, isolatedRestore string, m RecoveryManifest) (report RecoveryReport, err error) {
	defer func() {
		if recover() != nil {
			report.Status = "callback_failed"
			err = errors.New("loom: recovery callback failed")
		}
	}()
	report.Status = checkRecovery(ctx, cfg, isolatedRestore, m, &report)
	if ctx.Err() != nil {
		report.Status = "cancelled"
		return report, ctx.Err()
	}
	if report.Status != "verified" {
		return report, errors.New("loom: recovery check failed: " + report.Status)
	}
	return report, nil
}

func checkRecovery(ctx context.Context, cfg Config, isolatedRestore string, m RecoveryManifest, report *RecoveryReport) string {
	if strings.TrimSpace(isolatedRestore) == "" || !m.valid(cfg.Registry) || (cfg.DB == nil) == (cfg.SQLitePath == "") {
		return "invalid_request"
	}
	report.Watermark = m.Watermark
	c := &Client{reg: cfg.Registry, pool: cfg.DB, keys: cfg.Keys, archiveStore: cfg.ArchiveStore, deks: map[string]*dataKey{}, keyHomes: map[string]string{}}
	if c.pool == nil {
		if !filepath.IsAbs(isolatedRestore) || isolatedRestore != cfg.SQLitePath {
			return "target_mismatch"
		}
		db, e := openSQLite((&url.URL{Scheme: "file", Path: isolatedRestore, RawQuery: "mode=ro"}).String())
		if e != nil {
			return "target_unavailable"
		}
		defer db.Close()
		c.db = &sqliteStorage{db: db}
	}
	tx, e := c.beginHistory(ctx)
	if e != nil {
		return "target_unavailable"
	}
	defer tx.Rollback(ctx)
	var timescale bool
	if c.pool != nil {
		var name string
		if e := tx.QueryRow(ctx, "SELECT current_database(), EXISTS(SELECT 1 FROM pg_catalog.pg_extension WHERE extname='timescaledb')").Scan(&name, &timescale); e != nil {
			return "target_unavailable"
		}
		if name != isolatedRestore {
			return "target_mismatch"
		}
	}
	plan, e := cfg.Registry.MigrationSchema().inspectSnapshot(ctx, tx, timescale, c.pool == nil, cfg.SQLiteListIndexes)
	if e != nil || plan.Status != "current" {
		return "schema_failed"
	}
	report.SchemaCurrent = true
	var hasWatermark bool
	if e := tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM loom_events WHERE service=$1 AND global_seq=$2)", m.Service, m.Watermark).Scan(&hasWatermark); e != nil {
		return "read_failed"
	}
	if !hasWatermark {
		return "watermark_unavailable"
	}
	var count int
	if e := tx.QueryRow(ctx, "SELECT count(DISTINCT aggregate_id) FROM loom_events WHERE "+replayScope+" AND global_seq<=$4", m.Service, m.Namespace, m.Aggregate, m.Watermark).Scan(&count); e != nil {
		return "read_failed"
	}
	if count != len(m.Streams) {
		return "stream_inventory_mismatch"
	}
	for _, s := range m.Streams {
		if reason := c.recoveryStream(ctx, tx, m, s, report); reason != "" {
			return reason
		}
		report.StreamsVerified++
	}
	return "verified"
}

func (c *Client) recoveryStream(ctx context.Context, q querier, m RecoveryManifest, s RecoveryStream, report *RecoveryReport) string {
	home, err := c.keyHome(ctx, q, m.Namespace, s.ID)
	if err != nil {
		return "read_failed"
	}
	key := recoveryKey{data: dataKey{namespace: home}}
	err = q.QueryRow(ctx, "SELECT wrapped_dek,created_at,COALESCE(minted_after,-1) FROM loom_keys WHERE service=$1 AND namespace=$2 AND stream_id=$3", m.Service, home, s.ID).
		Scan(&key.wrapped, &key.data.created, &key.data.mintedAfter)
	if err != nil && !errors.Is(err, ErrNoRows) {
		return "read_failed"
	}

	a := c.reg.aggregateDef(m.Aggregate)
	states := [2]AggregateState{a.NewState(), a.NewState()}
	var cold verifyBlock
	version, after, from := 0, int64(0), 0
	erasedBefore := report.FieldsErased
	if a.FormerRecord != nil {
		var state []byte
		err := q.QueryRow(ctx, "SELECT version,state FROM loom_baselines WHERE "+replayStream, m.Service, m.Namespace, m.Aggregate, s.ID).Scan(&from, &state)
		switch {
		case errors.Is(err, ErrNoRows):
			// folded from its events alone; the manifest's digest decides
		case err != nil:
			return "read_failed"
		default:
			state, reason := key.openFields(ctx, c, q, m.Namespace, s, state, a.StatePII, sealedWhen{}, report)
			if reason != "" {
				return reason
			}
			for _, to := range states {
				if json.Unmarshal(state, to) != nil {
					return "replay_failed"
				}
			}
			version = from
		}
	}
	for more := true; more; {
		page, err := recoveryPage(ctx, q, m, s, after)
		if err != nil {
			return "read_failed"
		}
		more = len(page) == replayBatch
		for _, row := range page {
			after = row.seq
			// a former record's own events are in the baseline; their
			// archives are still checked
			if row.version > from {
				version++
				if version != row.version || row.version > s.Version {
					return "incomplete_history"
				}
			}
			data := row.data
			switch row.location {
			case 1:
				var reason string
				remote := len(row.payload) > 0 && row.payload[0] == remoteVersion
				data, reason = c.verifyArchiveRow(ctx, row.verifyRow, remote, &cold, &ArchiveVerification{})
				if reason != "" {
					return reason
				}
				report.ArchivesVerified++
				if remote {
					report.OffloadedVerified++
				}
			case 0, 2:
				if !row.missing {
					return "unexpected_archive"
				}
			default:
				return "invalid_archive_state"
			}
			if row.version <= from {
				report.EventsRead++
				continue
			}
			def := c.reg.eventDef(row.kind)
			if def == nil {
				return "unknown_event"
			}
			data, reason := key.openFields(ctx, c, q, m.Namespace, s, data, def.PII, sealedWhen{seq: row.seq, at: row.at}, report)
			if reason != "" {
				return reason
			}
			for _, state := range states {
				payload, e := c.decode(ctx, row.kind, row.schema, bytes.Clone(data))
				if e != nil || state.Fold(row.kind, payload) != nil {
					return "replay_failed"
				}
			}
			report.EventsRead++
		}
	}
	if version != s.Version {
		return "incomplete_history"
	}
	if s.Erased && erasedBefore == report.FieldsErased {
		if key.wrapped != nil { // it opens what should be erased, or nothing
			return "erasure_failed"
		}
		return "erasure_unexercised"
	}
	first, err := replayDocument(states[0])
	if err != nil {
		return "replay_failed"
	}
	second, err := replayDocument(states[1])
	if err != nil {
		return "replay_failed"
	}
	if !bytes.Equal(first, second) {
		return "nondeterminism"
	}
	if !strings.EqualFold(recoveryDigestHex(first), s.StateSHA256) {
		return "state_mismatch"
	}
	return ""
}

type recoveryRow struct {
	verifyRow
	version, schema, location int
	kind                      string
	at                        time.Time
	data                      []byte
}

// recoveryPage reads the next events of a stream. The rows are closed before
// they are used, since an erased field can take another query.
func recoveryPage(ctx context.Context, q querier, m RecoveryManifest, s RecoveryStream, after int64) ([]recoveryRow, error) {
	rows, err := q.Query(ctx, `SELECT e.global_seq,e.version,e.type,e.schema_version,e.at,e.archive_state,CASE WHEN e.archive_state<>1 THEN e.data END,
 a.packed,coalesce(a.raw_bytes,0),a.seq IS NULL FROM loom_events e LEFT JOIN loom_event_archive a ON a.seq=e.global_seq WHERE `+replayStream+` AND e.global_seq<=$5 AND e.global_seq>$6 ORDER BY e.global_seq LIMIT $7`,
		m.Service, m.Namespace, m.Aggregate, s.ID, m.Watermark, after, replayBatch)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(from ScanRow) (r recoveryRow, err error) {
		return r, from.Scan(&r.seq, &r.version, &r.kind, &r.schema, &r.at, &r.location, &r.data, &r.payload, &r.rawSize, &r.missing)
	})
}

type recoveryKey struct {
	wrapped []byte // nil if the stream has no key
	data    dataKey
}

func (k *recoveryKey) openFields(ctx context.Context, c *Client, q querier, namespace string, stream RecoveryStream, data []byte, fields []string, when sealedWhen, report *RecoveryReport) ([]byte, string) {
	if len(fields) == 0 {
		return data, ""
	}
	var doc map[string]json.RawMessage
	if json.Unmarshal(data, &doc) != nil {
		return nil, "invalid_payload"
	}
	var sealed int64
	for _, f := range fields {
		raw := doc[f]
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		if !isSealed(raw) {
			return nil, "unsealed_field"
		}
		sealed++
	}
	if sealed == 0 {
		return data, ""
	}
	var key *dataKey // none if the stream is erased, and has got no new data
	if k.wrapped != nil || !stream.Erased {
		if k.data.dek == nil {
			if k.wrapped == nil || c.keys == nil {
				return nil, "key_unavailable"
			}
			dek, err := c.keys.Unwrap(ctx, k.wrapped)
			if err != nil || len(dek) != 32 {
				return nil, "key_unavailable"
			}
			k.data.dek = dek
		}
		key = &k.data
	}
	erased, err := c.openPIIFields(ctx, q, namespace, stream.ID, doc, fields, key, when)
	if err != nil {
		return nil, "decryption_failed"
	}
	report.FieldsErased += erased
	report.FieldsDecrypted += sealed - erased
	plain, err := json.Marshal(doc)
	if err != nil {
		return nil, "decryption_failed"
	}
	return plain, ""
}

// RecoveryStateDigest hashes the canonical JSON of an independently obtained
// aggregate state for a private recovery manifest.
func RecoveryStateDigest(state AggregateState) (string, error) {
	doc, err := replayDocument(state)
	if err != nil {
		return "", errors.New("loom: cannot encode recovery state")
	}
	return recoveryDigestHex(doc), nil
}

func recoveryDigestHex(doc []byte) string {
	digest := sha256.Sum256(doc)
	return hex.EncodeToString(digest[:])
}
