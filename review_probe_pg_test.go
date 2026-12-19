package loom

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type observedNotificationSession struct {
	*pgx.Conn
	probes chan int32
}

func (s *observedNotificationSession) Ping(ctx context.Context) error {
	if err := s.Conn.Ping(ctx); err != nil {
		return err
	}
	var pid int32
	if err := s.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		return err
	}
	s.probes <- pid
	return nil
}
func TestRealPostgresIdleProbeKeepsTheListeningSession(t *testing.T) {
	pool := checkpointPG(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	defer conn.Conn().Close(context.Background())
	if _, err := conn.Exec(ctx, `LISTEN loom_probe_test`); err != nil {
		t.Fatal(err)
	}
	pid := conn.Conn().PgConn().PID()
	session := &observedNotificationSession{Conn: conn.Conn(), probes: make(chan int32, 4)}
	type result struct {
		n   *pgconn.Notification
		err error
	}
	done := make(chan result, 1)
	go func() { n, err := waitLogNotificationEvery(ctx, session, 100*time.Millisecond); done <- result{n, err} }()
	for range 3 {
		select {
		case got := <-session.probes:
			if uint32(got) != pid {
				t.Fatalf("probe changed backend: %d -> %d", pid, got)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if _, err := pool.Exec(ctx, `SELECT pg_notify('loom_probe_test','after idle probes')`); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.err != nil || r.n == nil || r.n.Payload != "after idle probes" {
			t.Fatalf("notification after timeout/ping=%v %v", r.n, r.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var listening int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_listening_channels() WHERE pg_listening_channels='loom_probe_test'`).Scan(&listening); err != nil {
		t.Fatal(err)
	}
	if listening != 1 {
		t.Fatal("idle probes lost the LISTEN registration")
	}
}
