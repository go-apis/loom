package loom

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

// Flags belong to the root test binary only. There is deliberately no option
// for an existing SQLite file or an application database.
var (
	scaleEvents   = flag.Int("scale.events", 48, "total event count (3 per client minimum, up to 1 million)")
	scaleClients  = flag.Int("scale.clients", 4, "concurrent stream writers (up to 1024)")
	scaleReplicas = flag.Int("scale.replicas", 2, "in-process Loom replicas (2..32)")
	scaleBatch    = flag.Int("scale.batch", 32, "maximum events per append transaction (1..256)")
)

type scalePlan struct{ events, clients, replicas, batch int }

func (p scalePlan) validate() error {
	if p.replicas < 2 || p.replicas > 32 || p.clients < p.replicas || p.clients > 1024 ||
		p.events < 3*p.clients || p.events > 1_000_000 || p.batch < 1 || p.batch > 256 {
		return fmt.Errorf("require 2..32 replicas, replicas..1024 clients, 3*clients..1000000 events and batch 1..256: %+v", p)
	}
	return nil
}

func (p scalePlan) count(worker int) int {
	n := p.events / p.clients
	if worker < p.events%p.clients {
		n++
	}
	return n
}

func scaleID(worker int) uuid.UUID {
	var id uuid.UUID
	binary.BigEndian.PutUint64(id[8:], uint64(worker+1))
	return id
}

type scaleDB struct {
	path string
	pool *pgxpool.Pool // factory connection to the helper's disposable database
}

func newScaleDB(t testing.TB, pg bool) scaleDB {
	t.Helper()
	if !pg {
		return scaleDB{path: filepath.Join(t.TempDir(), "scale.db")}
	}
	dsn := os.Getenv("LOOM_TEST_PG")
	if dsn == "" {
		t.Skip("PostgreSQL requires explicit LOOM_TEST_PG on a local test server")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid LOOM_TEST_PG")
	}
	local := func(host string) bool {
		return filepath.IsAbs(host) || host == "localhost" || net.ParseIP(host).IsLoopback()
	}
	if !local(cfg.ConnConfig.Host) {
		t.Fatal("LOOM_TEST_PG must use a local test server")
	}
	for _, f := range cfg.ConnConfig.Fallbacks {
		if !local(f.Host) {
			t.Fatal("LOOM_TEST_PG fallback must use a local test server")
		}
	}
	return scaleDB{pool: checkpointPG(t, nil)}
}

type scaleReplica struct {
	*Client
	close func()
}

func (db scaleDB) open(t testing.TB, schema int) scaleReplica {
	t.Helper()
	key := "value"
	if schema == 1 {
		key = "legacy"
	}
	def := &EventDef{Name: "Changed", SchemaVersion: schema, New: func() any { return &map[string]string{} }}
	if schema == 2 {
		def.Upcasts = map[int]UpcastFunc{1: func(data []byte) ([]byte, error) {
			var old map[string]string
			if err := json.Unmarshal(data, &old); err != nil {
				return nil, err
			}
			return json.Marshal(map[string]string{"value": old["legacy"]})
		}}
	}
	reg := &Registry{Service: "scale", Events: []*EventDef{def}, Aggregates: []*AggregateDef{{
		Name: "Stream", ArchiveDays: 1, NewState: func() AggregateState { return &scaleState{key: key} },
	}}}
	cfg := Config{Registry: reg, Generation: int64(schema), Release: int64(schema), SQLitePath: db.path}
	if db.pool != nil {
		poolCfg := db.pool.Config()
		poolCfg.MaxConns = 2
		var err error
		cfg.DB, err = pgxpool.NewWithConfig(t.Context(), poolCfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cfg.DB.Close)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.DB != nil {
		return scaleReplica{c, cfg.DB.Close}
	}
	sqlDB := c.db.(*sqliteStorage).db
	sqlDB.SetMaxOpenConns(1)
	closeDB := func() {
		if err := sqlDB.Close(); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(closeDB)
	return scaleReplica{c, closeDB}
}

type scaleState struct {
	key, stream, last string
	count             int
}

func (s *scaleState) Fold(_ string, data any) error {
	s.count++
	s.last = (*data.(*map[string]string))[s.key]
	if s.count == 1 {
		s.stream, _, _ = strings.Cut(s.last, "/")
	}
	if s.last != fmt.Sprintf("%s/%d", s.stream, s.count) {
		return fmt.Errorf("unexpected folded value %q at stream version %d", s.last, s.count)
	}
	return nil
}

func scaleAppend(ctx context.Context, c *Client, worker, first, last int) error {
	tx, err := c.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	schema := c.reg.Events[0].SchemaVersion
	key := "value"
	if schema == 1 {
		key = "legacy"
	}
	events := make([]*Event, 0, last-first+1)
	for version := first; version <= last; version++ {
		at := nowUTC()
		if version == 1 {
			at = at.Add(-48 * time.Hour)
		}
		events = append(events, &Event{Service: "scale", Namespace: "local", AggregateType: "Stream", AggregateID: scaleID(worker),
			Version: version, Type: "Changed", SchemaVersion: schema, At: at, Data: map[string]string{key: fmt.Sprintf("%d/%d", worker, version)}})
	}
	if err := c.appendEvents(ctx, tx, events); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func scaleMetrics(t testing.TB, phase string, events int, elapsed time.Duration, samples []time.Duration) {
	t.Helper()
	if events <= 0 || elapsed <= 0 || len(samples) == 0 {
		t.Fatal("empty measurement", phase)
	}
	slices.Sort(samples)
	p := func(percent int) time.Duration { return samples[(len(samples)*percent+99)/100-1] }
	t.Logf("%s: %d events, %d operations, %s, %.1f events/s; latency p50=%s p95=%s p99=%s", phase, events, len(samples), elapsed, float64(events)/elapsed.Seconds(), p(50), p(95), p(99))
}

func scaleWrite(t testing.TB, db scaleDB, p scalePlan) {
	t.Helper()
	replicas := make([]scaleReplica, p.replicas)
	var elapsed time.Duration
	var samples []time.Duration
	for phase := 0; phase < 3; phase++ {
		for i := range replicas {
			// Half upgrade for the middle third. The remainder follow for the last third.
			if phase == 0 {
				replicas[i] = db.open(t, 1)
			} else if phase == 1+i%2 {
				replicas[i].close()
				replicas[i] = db.open(t, 2)
			}
		}
		if phase == 0 {
			if err := replicas[0].Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		durations := make([][]time.Duration, p.clients)
		group, ctx := errgroup.WithContext(t.Context())
		start := time.Now()
		gate := make(chan struct{})
		for worker := range p.clients {
			group.Go(func() error {
				<-gate
				n := p.count(worker)
				end := (phase + 1) * n / 3
				for first := phase*n/3 + 1; first <= end; first += p.batch {
					begin := time.Now()
					if err := scaleAppend(ctx, replicas[worker%p.replicas].Client, worker, first, min(first+p.batch-1, end)); err != nil {
						return err
					}
					durations[worker] = append(durations[worker], time.Since(begin))
				}
				return nil
			})
		}
		close(gate)
		if err := group.Wait(); err != nil {
			t.Fatal(err)
		}
		elapsed += time.Since(start)
		for _, d := range durations {
			samples = append(samples, d...)
		}
	}
	scaleMetrics(t, "append", p.events, elapsed, samples)
	n, err := replicas[0].ArchiveEvents(t.Context(), "Stream")
	if err != nil || n != p.clients {
		t.Fatalf("archived %d, want %d: %v", n, p.clients, err)
	}
	// Confirm the cold rows and their payload location independently of the
	// archive worker's return value before exercising the public readers.
	var cold int
	if err := replicas[0].db.QueryRow(t.Context(), `SELECT count(*) FROM loom_events e
		JOIN loom_event_archive a ON a.seq=e.global_seq
		WHERE e.service='scale' AND e.version=1 AND e.archive_state=1 AND e.data::text='null'`).Scan(&cold); err != nil || cold != p.clients {
		t.Fatalf("persisted cold streams %d, want %d: %v", cold, p.clients, err)
	}
	for _, r := range replicas {
		r.close()
	}
}

// The oracle derives the stream and expected contents from the fixture plan
// and rows already consumed. No writer receipts are used as expectations.
func (p scalePlan) check(row LogEntry, worker, version int) error {
	n := p.count(worker)
	replica := worker % p.replicas
	schema := 1
	if version > 2*n/3 || (version > n/3 && replica%2 == 0) {
		schema = 2
	}
	if row.Namespace != "local" || row.Type != "Changed" || row.AggregateType != "Stream" || row.Version != version || row.SchemaVersion != schema || version > n {
		return fmt.Errorf("stream %d expected version %d schema %d, got %+v", worker, version, schema, row)
	}
	field := "value"
	if schema == 1 {
		field = "legacy"
	}
	var data map[string]string
	if err := json.Unmarshal(row.Data, &data); err != nil {
		return err
	}
	if len(data) != 1 || data[field] != fmt.Sprintf("%d/%d", worker, version) {
		return fmt.Errorf("wrong payload at %d: %s", row.GlobalSeq, row.Data)
	}
	return nil
}

func scaleReplay(t testing.TB, db scaleDB, p scalePlan) {
	t.Helper()
	r := db.open(t, 2)
	ids := make(map[string]int, p.clients)
	for w := range p.clients {
		ids[scaleID(w).String()] = w
	}
	counts := make([]int, p.clients)
	var cursor int64
	var samples []time.Duration
	var elapsed time.Duration
	pageSize := min(256, p.events/2)
	for {
		q := LogQuery{Ascending: true, AfterSeq: cursor, Limit: pageSize}
		start := time.Now()
		rows, err := r.QueryLog(t.Context(), q)
		latency := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			break
		}
		samples = append(samples, latency)
		elapsed += latency
		for _, row := range rows {
			w, ok := ids[row.AggregateID]
			if !ok || row.GlobalSeq <= cursor {
				t.Fatalf("unexpected row after %d: %+v", cursor, row)
			}
			counts[w]++
			if err := p.check(row, w, counts[w]); err != nil {
				t.Fatal(err)
			}
			cursor = row.GlobalSeq
		}
		if len(samples) == 1 {
			r.close()
			q.AfterSeq = cursor
			if _, err := r.QueryLog(t.Context(), q); err == nil {
				t.Fatal("closed reader accepted query")
			}
			r = db.open(t, 2)
		}
	}
	for w, count := range counts {
		want := p.count(w)
		if count != want {
			t.Fatalf("stream %d read %d, want %d", w, count, want)
		}
		state, version, err := r.Load(t.Context(), "Stream", "local", scaleID(w))
		if err != nil {
			t.Fatal(err)
		}
		got := state.(*scaleState)
		if version != want || got.count != want || got.last != fmt.Sprintf("%d/%d", w, want) {
			t.Fatalf("stream %d folded %+v version %d, want %d", w, got, version, want)
		}
	}
	scaleMetrics(t, "replay pages", p.events, elapsed, samples)
}

func TestRoadmapScaleRun(t *testing.T) {
	p := scalePlan{*scaleEvents, *scaleClients, *scaleReplicas, *scaleBatch}
	if err := p.validate(); err != nil {
		t.Fatal(err)
	}
	for _, store := range []string{"SQLite", "PostgreSQL"} {
		t.Run(store, func(t *testing.T) {
			db := newScaleDB(t, store == "PostgreSQL")
			scaleWrite(t, db, p)
			scaleReplay(t, db, p)
		})
	}
}

func BenchmarkScaleAppend(b *testing.B) {
	for _, batch := range []int{1, 16} {
		b.Run(fmt.Sprintf("batch%d", batch), func(b *testing.B) {
			r := newScaleDB(b, false).open(b, 2)
			if err := r.Migrate(b.Context()); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			version, commits := 1, 0
			for b.Loop() {
				for range 16 / batch {
					if err := scaleAppend(b.Context(), r.Client, 0, version, version+batch-1); err != nil {
						b.Fatal(err)
					}
					version += batch
					commits++
				}
			}
			var persisted int
			if err := r.db.QueryRow(b.Context(), `SELECT count(*) FROM loom_events WHERE service='scale'`).Scan(&persisted); err != nil || persisted != 16*b.N {
				b.Fatalf("stored %d, expected %d: %v", persisted, 16*b.N, err)
			}
			b.ReportMetric(float64(persisted)/float64(b.N), "events/op")
			b.ReportMetric(float64(commits)/float64(b.N), "commits/op")
		})
	}
}

func TestRoadmapScaleBounds(t *testing.T) {
	for _, p := range []scalePlan{{6, 2, 2, 1}, {1_000_000, 1024, 32, 256}} {
		if err := p.validate(); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []scalePlan{{5, 2, 2, 1}, {1_000_001, 4, 2, 1}, {48, 0, 2, 1}, {48, 2, 3, 1}, {48, 4, 1, 1}, {10000, 33, 33, 1}, {10000, 1025, 2, 1}, {48, 4, 2, 0}, {48, 4, 2, 257}} {
		if p.validate() == nil {
			t.Fatalf("accepted %+v", p)
		}
	}
	p := scalePlan{17, 3, 2, 1}
	if p.count(0) != 6 || p.count(1) != 6 || p.count(2) != 5 {
		t.Fatal("uneven stream sizes")
	}
}

func TestRoadmapScaleRejectsCorruption(t *testing.T) {
	// Read independently seeded, malformed persisted rows through QueryLog.
	// Each differs from worker 1's expected first row in one respect.
	for _, store := range []string{"SQLite", "PostgreSQL"} {
		t.Run(store, func(t *testing.T) {
			r := newScaleDB(t, store == "PostgreSQL").open(t, 2)
			if err := r.Migrate(t.Context()); err != nil {
				t.Fatal(err)
			}
			p := scalePlan{6, 2, 2, 1}
			for _, tc := range []struct {
				version, schema int
				payload         string
			}{
				{1, 1, `{"legacy":"1/1"}`},
				{2, 1, `{"legacy":"1/1"}`},
				{1, 2, `{"legacy":"1/1"}`},
				{1, 1, `{"legacy":"0/1"}`},
				{1, 1, `{"value":"1/1"}`},
				{1, 1, `{"legacy":"1/1","extra":"x"}`},
			} {
				// Each case gets its own stream to preserve the version uniqueness constraint.
				id := uuid.New()
				_, err := r.db.Exec(t.Context(), `INSERT INTO loom_events(service,namespace,aggregate_type,aggregate_id,version,type,schema_version,at,data)
					VALUES ('scale','local','Stream',$1,$2,'Changed',$3,$4,$5)`, id, tc.version, tc.schema, nowUTC(), []byte(tc.payload))
				if err != nil {
					t.Fatal(err)
				}
				rows, err := r.QueryLog(t.Context(), LogQuery{AggregateID: id.String()})
				if err != nil || len(rows) != 1 {
					t.Fatalf("read %d: %v", len(rows), err)
				}
				err = p.check(rows[0], 1, 1)
				valid := tc.version == 1 && tc.schema == 1 && tc.payload == `{"legacy":"1/1"}`
				if (err == nil) != valid {
					t.Fatalf("case %+v: %v", tc, err)
				}
			}
		})
	}
}
