package postgres

import (
	"strings"
	"testing"
)

func TestDialectPostgres(t *testing.T) {
	for _, fragment := range []string{"CREATE TABLE IF NOT EXISTS loom_events (", "bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY", "CREATE TABLE IF NOT EXISTS loom_checkpoints ("} {
		if !strings.Contains(DDL, fragment) {
			t.Errorf("missing PostgreSQL schema fragment %q", fragment)
		}
	}
}
