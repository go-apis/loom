package loom

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
)

func recoveryDigest(doc string) string {
	sum := sha256.Sum256([]byte(doc))
	return hex.EncodeToString(sum[:])
}

func TestRoadmapRecoveryRestore(t *testing.T) {
	onlineRebuildStores(t, func(t *testing.T, c *Client, _ bool) {
		ctx := t.Context()
		replayNote(c)
		c.reg.Aggregates[0].ArchiveDays = 1
		blocks := new(testBlocks)
		c.archiveStore, c.archiveOffload = blocks, true
		id, erased := uuid.New(), uuid.New()
		appendNotes(t, c, []uuid.UUID{id, erased}, 2, map[string]any{"email": "private value"})
		if err := c.Shred(ctx, "default", erased); err != nil {
			t.Fatal(err)
		}
		m := RecoveryManifest{Service: c.reg.Service, Namespace: "default", Aggregate: "Note", Watermark: head(t, c), Streams: []RecoveryStream{
			{ID: id, Version: 2, StateSHA256: recoveryDigest(`{"count":2,"email":"private value"}`)},
			{ID: erased, Version: 2, Erased: true, StateSHA256: recoveryDigest(`{"count":2,"email":""}`)},
		}}
		cfg := Config{Registry: c.reg, SQLitePath: c.sqlitePath, DB: c.pool, Keys: c.keys, ArchiveStore: blocks}
		target := c.sqlitePath
		if c.pool != nil {
			target = c.pool.Config().ConnConfig.Database
		}
		check := func(want string) RecoveryReport {
			t.Helper()
			r, err := CheckRecovery(ctx, cfg, target, m)
			if r.Status != want || (err == nil) != (want == "verified") {
				t.Fatalf("want %s, got %+v, %v", want, r, err)
			}
			raw, _ := json.Marshal(r)
			for _, private := range []string{id.String(), target, "private value", "default", m.Streams[0].StateSHA256} {
				if bytes.Contains(raw, []byte(private)) {
					t.Fatal("private report")
				}
			}
			return r
		}
		appendNotes(t, c, []uuid.UUID{id}, 1, map[string]any{"email": "after cut"})
		pagingExec(t, c.db, "UPDATE loom_events SET at=$1", nowUTC().Add(-48*time.Hour))
		if n, err := c.ArchiveEvents(ctx, "Note"); err != nil || n != 5 {
			t.Fatal(n, err)
		}
		r := check("verified")
		if !r.SchemaCurrent || r.StreamsVerified != 2 || r.EventsRead != 4 || r.FieldsErased != 2 || r.FieldsDecrypted != 2 || r.ArchivesVerified != 4 || r.OffloadedVerified != 4 {
			t.Fatal(r)
		}
		if again := check("verified"); again != r {
			t.Fatal(again)
		}
		streams := m.Streams
		m.Streams = m.Streams[:1]
		check("stream_inventory_mismatch")
		m.Streams = streams
		m.Streams[0].Version++
		check("incomplete_history")
		m.Streams[0].Version--
		a := c.reg.Aggregates[0]
		factory := a.NewState
		value := 0
		a.NewState = func() AggregateState { return &replayTestFold{step: func() int { value++; return value }} }
		check("nondeterminism")
		a.NewState = func() AggregateState { panic("private value") }
		check("callback_failed")
		a.NewState = factory
		oldTarget := target
		target += "wrong"
		check("target_mismatch")
		target = oldTarget
		m.Watermark += 5
		check("watermark_unavailable")
		m.Watermark -= 5
		m.Streams[1].Erased = false
		check("key_unavailable")
		m.Streams[1].Erased = true
		m.Streams[0].Erased = true
		check("erasure_failed")
		m.Streams[0].Erased = false
		cfg.Keys = nil
		check("key_unavailable")
		cfg.Keys, _ = LocalKeys(bytes.Repeat([]byte{0}, 32))
		check("key_unavailable")
		cfg.Keys = c.keys
		blocks.corrupt = true
		check("block_checksum")
		blocks.corrupt = false
		cfg.ArchiveStore = new(testBlocks)
		check("block_unavailable")
		cfg.ArchiveStore = blocks
		old := m.Streams[0].StateSHA256
		m.Streams[0].StateSHA256 = recoveryDigest("{}")
		check("state_mismatch")
		m.Streams[0].StateSHA256 = old
		pagingExec(t, c.db, "DELETE FROM loom_events WHERE aggregate_id=$1 AND version=1", id)
		check("incomplete_history")
		pagingExec(t, c.db, "DROP INDEX loom_events_by_service_seq")
		check("schema_failed")
	})
}

func TestRoadmapRecoveryManifestBounds(t *testing.T) {
	reg := onlineRebuildRegistry(false)
	c := &Client{reg: reg}
	replayNote(c)
	stream := RecoveryStream{ID: uuid.New(), Version: 1, StateSHA256: recoveryDigest("{}")}
	m := RecoveryManifest{Service: reg.Service, Namespace: "default", Aggregate: "Note", Watermark: 1, Streams: []RecoveryStream{stream}}
	if !m.valid(reg) {
		t.Fatal("valid manifest rejected")
	}
	for _, edit := range []func(*RecoveryManifest){
		func(m *RecoveryManifest) { m.Service = "other" },
		func(m *RecoveryManifest) { m.Namespace = " " },
		func(m *RecoveryManifest) { m.Aggregate = "missing" },
		func(m *RecoveryManifest) { m.Watermark = 0 },
		func(m *RecoveryManifest) { m.Streams = nil },
		func(m *RecoveryManifest) { m.Streams = append(m.Streams, stream) },
		func(m *RecoveryManifest) { m.Streams[0].Version = 0 },
		func(m *RecoveryManifest) { m.Streams[0].ID = uuid.Nil },
		func(m *RecoveryManifest) { m.Streams[0].StateSHA256 = "zz" },
	} {
		test := m
		test.Streams = []RecoveryStream{stream}
		edit(&test)
		if test.valid(reg) {
			t.Fatal("invalid manifest accepted")
		}
	}
	reg.Aggregates[0].VerifyReplay = false
	if m.valid(reg) {
		t.Fatal("unapproved fold accepted")
	}
}
