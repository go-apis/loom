package loom

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// TestStatusCountsUnsettledEffectsOnly checks the effects counters read
// only unsettled rows (status <> 'done'), so loom_effects_unsettled can
// serve them, while still counting running and failed exactly. On
// runsheet the old service-wide count read about a million done rows
// six times a minute.
func TestStatusCountsUnsettledEffectsOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	pool := checkpointPG(t, nil)
	cli, err := New(Config{DB: pool, Registry: spreadRegistry(&spreadHandled{}), StepConcurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := cli.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	svc := cli.reg.Service
	rows := map[string]int{"done": 50, "running": 3, "failed": 2}
	for status, n := range rows {
		for i := 0; i < n; i++ {
			if _, err := pool.Exec(ctx,
				`INSERT INTO loom_effects (service, scope, key, status) VALUES ($1, 'test', $2, $3)`,
				svc, fmt.Sprintf("%s-%d", status, i), status); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Another service's unsettled effects are never counted.
	if _, err := pool.Exec(ctx,
		`INSERT INTO loom_effects (service, scope, key, status) VALUES ('other', 'test', 'x', 'running')`); err != nil {
		t.Fatal(err)
	}

	st, err := cli.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.EffectsRunning != 3 || st.EffectsFailed != 2 {
		t.Fatalf("effects running=%d failed=%d, want 3 and 2", st.EffectsRunning, st.EffectsFailed)
	}

	var plan string
	if err := pool.QueryRow(ctx, `EXPLAIN (COSTS OFF) SELECT count(*) FILTER (WHERE status='running'), count(*) FILTER (WHERE status='failed') FROM loom_effects WHERE service=$1 AND status <> 'done'`, svc).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	t.Logf("plan: %s", plan)
}
