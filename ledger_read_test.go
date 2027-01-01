package loom

import (
	"context"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLedgerRead: a balance at a date is exact however many steps it adds up. No test can
// record that many, so it takes the parts of one step from the store and multiplies them, as
// SUM does with as many equal steps. SUM fails if one of those does not fit 64 bits.
func TestLedgerRead(t *testing.T) {
	check := func(t *testing.T, cfg Config) {
		cfg.Registry = &Registry{Service: "parts"}
		c, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close(context.Background()) })
		for _, amount := range []int64{-1, 1, 0, 65535, -65536, 1<<32 - 1, -1 << 32, 9007199254740993, ledgerLimit, -ledgerLimit, math.MaxInt64, math.MinInt64} {
			var one [ledgerParts]int64
			var into []any
			for i := range one {
				into = append(into, &one[i])
			}
			if err := c.db.QueryRow(t.Context(), `SELECT `+strings.Join(ledgerPartSums("n"), ", ")+` FROM (SELECT CAST($1 AS bigint) AS n) AS step`, amount).Scan(into...); err != nil {
				t.Fatal(err)
			}
			for _, steps := range []int64{1, 1<<31 + 1, 1 << 47} {
				var sums [ledgerParts]int64
				fits := true
				for i, part := range one {
					sum := new(big.Int).Mul(big.NewInt(part), big.NewInt(steps))
					if !sum.IsInt64() {
						fits = false
						t.Errorf("%d steps of %d: the sum of part %d is %s, which does not fit 64 bits", steps, amount, i, sum)
					}
					sums[i] = sum.Int64()
				}
				if want := new(big.Int).Mul(big.NewInt(amount), big.NewInt(steps)); fits && ledgerSum(sums).Cmp(want) != 0 {
					t.Errorf("%d steps of %d add up to %s, want %s", steps, amount, ledgerSum(sums), want)
				}
			}
		}
	}
	if os.Getenv("LOOM_TEST_STORE") != "sqlite" {
		t.Run("postgres", func(t *testing.T) { check(t, Config{DB: checkpointPG(t, nil)}) })
	}
	t.Run("sqlite", func(t *testing.T) { check(t, Config{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}) })
}
