package loom

import (
	"context"
	"fmt"
	"strings"
	"testing"

	sqlitedialect "github.com/go-apis/loom/internal/sqlite"
)

// The subscriber set is normally stable for the lifetime of a service.
// Time synchronous delivery, not subscription setup or serialization.
func BenchmarkMemoryBusPublish(b *testing.B) {
	for _, n := range []int{0, 1, 8, 64} {
		b.Run(fmt.Sprintf("subscribers=%d", n), func(b *testing.B) {
			bus := NewMemoryBus()
			ctx := b.Context()
			env := &Envelope{Type: "InvoicePaid"}
			calls := 0
			for i := range n {
				if err := bus.Subscribe(ctx, fmt.Sprint(i), func(context.Context, *Envelope) error { calls++; return nil }); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := bus.Publish(ctx, env); err != nil {
					b.Fatal(err)
				}
			}
			if calls != b.N*n {
				b.Fatalf("got %d deliveries, want %d", calls, b.N*n)
			}
		})
	}
}

// Repeated statements are the usual case on dispatch and polling paths.
// Also cycle through distinct list shapes to expose the cost of misses.
func BenchmarkSQLiteTranslate(b *testing.B) {
	const read = `SELECT version, type, data FROM loom_events WHERE service=$1 AND namespace=$2 AND aggregate_id=$3 AND version>$4 ORDER BY version`
	for _, tc := range []struct{ name, sql string }{
		{"read", read},
		{"timer", `SELECT id FROM loom_timers WHERE service=$1 AND due_at < now() + make_interval(secs => $2::float8) FOR UPDATE SKIP LOCKED`},
		{"lock", `SELECT pg_advisory_xact_lock(hashtext($1))`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				sqlitedialect.Translate(tc.sql)
			}
		})
	}
	b.Run("uncached_read", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			sqlitedialect.Rewrite(read)
		}
	})
	b.Run("rotating", func(b *testing.B) {
		var stmts [1024]string
		for i := range stmts {
			stmts[i] = fmt.Sprintf("%s LIMIT %d", read, i+1)
		}
		b.ReportAllocs()
		i := 0
		for b.Loop() {
			sqlitedialect.Translate(stmts[i%len(stmts)])
			i++
		}
	})
}

func BenchmarkRowCursor(b *testing.B) {
	for _, n := range []int{1, 25, 151} {
		var fields []string
		for i := range n {
			fields = append(fields, fmt.Sprintf(`"f%d":%d`, i, i))
		}
		row := Row{ID: "boundary", Data: []byte(`{` + strings.Join(fields, ",") + `}`)}
		b.Run(fmt.Sprintf("fields=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cursor, err := row.Cursor("-f0")
				if err != nil || cursor.Value != "0" {
					b.Fatalf("cursor=%v err=%v", cursor, err)
				}
			}
		})
	}
}
