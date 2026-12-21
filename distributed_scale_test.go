package loom

import (
	"context"
	"os"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

// TestContainerScale is the entry point for internal/scale/containers.sh, not
// a second way to select an arbitrary server for the local scale tests.
func TestContainerScale(t *testing.T) {
	role := os.Getenv("LOOM_SCALE_ROLE")
	if role == "" {
		t.Skip("only run via the disposable container harness")
	}
	run := os.Getenv("LOOM_SCALE_RUN")
	if !regexp.MustCompile(`^[a-f0-9]{32}$`).MatchString(run) {
		t.Fatal("expected a container run ID")
	}
	p := scalePlan{*scaleEvents, *scaleClients, 4, *scaleBatch}
	if err := p.validate(); err != nil {
		t.Fatal(err)
	}
	host := "store"
	if role == "restored" {
		host = "restored"
	}
	cfg, err := pgxpool.ParseConfig("host=" + host + " port=5432 user=postgres dbname=scale_" + run + " sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Password = os.Getenv("LOOM_SCALE_PASSWORD")
	if cfg.ConnConfig.Password == "" || cfg.ConnConfig.Host != host || len(cfg.ConnConfig.Fallbacks) != 0 {
		t.Fatal("expected the private scale server")
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var marker string
	if err := pool.QueryRow(t.Context(), `SELECT run FROM scale_marker`).Scan(&marker); err != nil || marker != run {
		t.Fatal("unmarked database")
	}
	db := scaleDB{pool: pool}
	switch role {
	case "hold":
		holdPendingAppend(t, db, p)
	case "restored":
		verifyReplicas(t, db, p)
		continueRestored(t, db, p)
	case "prepare":
		prepareReplicas(t, db)
	case "archive":
		archiveReplicas(t, db, p)
	case "verify":
		verifyReplicas(t, db, p)
	case "0", "1", "2", "3":
		replica, _ := strconv.Atoi(role)
		writeReplicas(t, db, p, replica, replica+1)
	default:
		t.Fatal("unknown container role")
	}
}

func prepareReplicas(t *testing.T, db scaleDB) {
	c := db.open(t, 1)
	defer c.close()
	if err := c.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.pool.Exec(t.Context(), `CREATE TABLE scale_ready(phase int, replica int, PRIMARY KEY (phase,replica))`); err != nil {
		t.Fatal(err)
	}
}

// Synchronize through the database, not a process-local mutex or host clock.
func joinPhase(ctx context.Context, pool *pgxpool.Pool, p scalePlan, phase, replica int) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	if _, err := pool.Exec(ctx, `INSERT INTO scale_ready VALUES ($1,$2)`, phase, replica); err != nil {
		return err
	}
	for {
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM scale_ready WHERE phase=$1`, phase).Scan(&n); err != nil {
			return err
		}
		if n == p.replicas {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func writeReplicas(t *testing.T, db scaleDB, p scalePlan, firstReplica, endReplica int) {
	t.Helper()
	for phase := range 3 {
		writers, ctx := errgroup.WithContext(t.Context())
		for replica := firstReplica; replica < endReplica; replica++ {
			schema := 1
			if phase > replica%2 {
				schema = 2
			}
			c := db.open(t, schema)
			writers.Go(func() error {
				defer c.close()
				if err := joinPhase(ctx, db.pool, p, phase, replica); err != nil {
					return err
				}
				group, ctx := errgroup.WithContext(ctx)
				start := time.Now()
				var events int
				for worker := replica; worker < p.clients; worker += p.replicas {
					n := p.count(worker)
					begin, end := phase*n/3, (phase+1)*n/3
					events += end - begin
					group.Go(func() error {
						for first := begin + 1; first <= end; first += p.batch {
							if err := scaleAppend(ctx, c.Client, worker, first, min(first+p.batch-1, end)); err != nil {
								return err
							}
						}
						return nil
					})
				}
				if err := group.Wait(); err != nil {
					return err
				}
				t.Logf("replica=%d phase=%d schema=%d committed=%d elapsed=%v", replica, phase, schema, events, time.Since(start))
				return nil
			})
		}
		if err := writers.Wait(); err != nil {
			t.Fatal(err)
		}
	}
}

func archiveReplicas(t *testing.T, db scaleDB, p scalePlan) {
	c := db.open(t, 2)
	defer c.close()
	if n, err := c.ArchiveEvents(t.Context(), "Stream"); err != nil || n != p.clients {
		t.Fatalf("archived %d, want %d: %v", n, p.clients, err)
	}
}

func verifyReplicas(t *testing.T, db scaleDB, p scalePlan) {
	var n int
	if err := db.pool.QueryRow(t.Context(), `SELECT count(*) FROM loom_events e JOIN loom_event_archive a ON a.seq=e.global_seq WHERE e.service='scale' AND e.version=1 AND e.archive_state=1 AND e.data::text='null'`).Scan(&n); err != nil || n != p.clients {
		t.Fatalf("archived %d, want %d: %v", n, p.clients, err)
	}
	scaleReplay(t, db, p)
	t.Logf("verified %d events and %d archived stream starts", p.events, n)
}

func TestRoadmapDistributed(t *testing.T) {
	db := newScaleDB(t, true)
	p := scalePlan{events: 101, clients: 9, replicas: 4, batch: 3}
	prepareReplicas(t, db)
	writeReplicas(t, db, p, 0, p.replicas)
	if err := joinPhase(t.Context(), db.pool, p, 0, 1); err == nil {
		t.Fatal("duplicate participant accepted")
	}
	archiveReplicas(t, db, p)
	verifyReplicas(t, db, p)
}
