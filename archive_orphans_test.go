package loom

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

type orphanListing struct {
	objects []ArchiveObject
	calls   int
	before  func(int)
	err     error
}

func (*orphanListing) ArchiveBucket() string { return "inventory" }
func (l *orphanListing) ListArchives(ctx context.Context, visit func(ArchiveObject) error) error {
	l.calls++
	if l.before != nil {
		l.before(l.calls)
	}
	for _, o := range l.objects {
		if err := visit(o); err != nil {
			return err
		}
	}
	return l.err
}

func TestRoadmapOrphanGlobalScan(t *testing.T) {
	verifyBackends(t, func(t *testing.T, c *Client, store *testBlocks) {
		ctx := t.Context()
		old := time.Now().UTC().Add(-48 * time.Hour)
		_, seq := startWorkflow(t, ctx, c, "different-namespace", old)
		if n, err := c.ArchiveEvents(ctx, "Workflow"); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		local := verifyPacked(t, c, seq)
		if n, err := c.OffloadArchives(ctx, "Workflow"); n != 1 || err != nil {
			t.Fatal(n, err)
		}
		packed := verifyPacked(t, c, seq)
		ref, err := decodeArchiveRef(packed)
		if err != nil {
			t.Fatal(err)
		}
		live := ArchiveObject{blockKey(ref.Digest), 10, int64(len(store.objects[blockKey(ref.Digest)])), old}
		candidate := ArchiveObject{blockKey([32]byte{1}), 11, 1024, old}
		young := ArchiveObject{blockKey([32]byte{2}), 12, 256, time.Now()}
		replaced := ArchiveObject{blockKey([32]byte{3}), 13, 512, old}
		list := &orphanListing{objects: []ArchiveObject{candidate, live, young, replaced}}
		// An inventory reader for a different service must still see all rows.
		reader := &Client{db: c.db, pool: c.pool, reg: &Registry{Service: "inventory-reader"}}
		list.before = func(i int) {
			if i == 2 {
				list.objects[3].Generation++
			}
		}
		report, err := reader.PreviewArchiveOrphans(ctx, list, "inventory", 0)
		if err != nil || report.CandidateBytes != 1024 || !reflect.DeepEqual(report.Candidates, []ArchiveObject{candidate}) || list.calls != 2 {
			t.Fatal(report, err)
		}

		// The first snapshot sees a local archive. Publish a v2 reference to an
		// older object between listings, as a delayed uploader could.
		verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", local, seq)
		list.calls = 0
		list.objects = []ArchiveObject{live}
		list.before = func(i int) {
			if i == 2 {
				verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", packed, seq)
			}
		}
		report, err = reader.PreviewArchiveOrphans(ctx, list, "inventory", time.Minute)
		if err != nil || len(report.Candidates) != 0 || list.calls != 2 {
			t.Fatal(report, err)
		}

		list.before = nil
		list.objects = []ArchiveObject{candidate}
		fail := func() {
			t.Helper()
			r, err := reader.PreviewArchiveOrphans(ctx, list, "inventory", 0)
			if err == nil || !reflect.DeepEqual(r, ArchiveOrphanReport{}) {
				t.Fatal(r, err)
			}
		}
		fail() // A referenced digest is absent from this bucket.
		list.objects = append(list.objects, live)
		list.objects[1].Size-- // The reference extends one byte beyond the block.
		fail()
		list.objects[1] = live
		for _, bad := range [][]byte{{}, {3}, {2}, append(local, 0), {1}} {
			verifyExec(t, c, "UPDATE loom_event_archive SET packed=$1 WHERE seq=$2", bad, seq)
			fail()
		}
		verifyExec(t, c, "DELETE FROM loom_event_archive WHERE seq=$1", seq)
		fail()
	})
}

func TestRoadmapOrphanIncomplete(t *testing.T) {
	c, _ := remoteClient(t, false, new(testBlocks))
	valid := ArchiveObject{blockKey([32]byte{}), 1, 1024, time.Now().Add(-48 * time.Hour)}
	for _, mutate := range []func(*ArchiveObject){
		func(o *ArchiveObject) { o.Generation = 0 }, func(o *ArchiveObject) { o.Size = -1 },
		func(o *ArchiveObject) { o.Created = time.Time{} }, func(o *ArchiveObject) { o.Key = "loom-archive/v2/future" },
		func(o *ArchiveObject) { o.Key = "private-canary" },
		func(o *ArchiveObject) { o.Key = valid.Key }, // duplicate key in a listing
	} {
		invalid := valid
		invalid.Key = blockKey([32]byte{1})
		mutate(&invalid)
		r, err := c.PreviewArchiveOrphans(t.Context(), &orphanListing{objects: []ArchiveObject{valid, invalid}}, "inventory", 0)
		if !errors.Is(err, errOrphanInventory) || len(r.Candidates) != 0 {
			t.Fatal(r, err)
		}
	}
	l := &orphanListing{objects: []ArchiveObject{valid}}
	for _, bucket := range []string{"", "wrong"} {
		if _, err := c.PreviewArchiveOrphans(t.Context(), l, bucket, 0); err == nil {
			t.Fatal("unconfirmed scope accepted")
		}
	}
	if _, err := c.PreviewArchiveOrphans(t.Context(), l, "inventory", time.Minute-1); err == nil || l.calls != 0 {
		t.Fatal("invalid grace reached lister")
	}
	l.before = func(i int) {
		if i == 2 {
			l.err = errors.New("private-canary")
		}
	}
	if r, err := c.PreviewArchiveOrphans(t.Context(), l, "inventory", time.Minute); err != errOrphanInventory || len(r.Candidates) != 0 {
		t.Fatal(r, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.PreviewArchiveOrphans(ctx, l, "inventory", 0); err != context.Canceled {
		t.Fatal(err)
	}
}
