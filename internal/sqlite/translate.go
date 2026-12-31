package sqlite

import (
	"hash/maphash"
	"regexp"
	"strings"
	"sync/atomic"
)

// Dispatch and polling repeatedly translate the same parameterized SQL.
// Cache only statement text (never arguments or results). A fixed slot count
// and size limit bound retention even for arbitrary list query shapes.
// Collisions simply replace a slot; only an exact match can use its result.
type sqliteTranslation struct{ source, sql string }

var (
	sqliteSQLSeed      = maphash.MakeSeed()
	sqliteTranslations [256]atomic.Pointer[sqliteTranslation]
)

// Translate caches rewrites of Loom's parameterized statements.
func Translate(s string) string {
	const maxBytes = 4096
	if len(s) > maxBytes {
		return Rewrite(s)
	}
	slot := &sqliteTranslations[maphash.String(sqliteSQLSeed, s)%uint64(len(sqliteTranslations))]
	if hit := slot.Load(); hit != nil && hit.source == s {
		return hit.sql
	}
	sql := Rewrite(s)
	if len(sql) <= maxBytes {
		// A short input can itself be a slice of a much larger statement.
		slot.Store(&sqliteTranslation{source: strings.Clone(s), sql: sql})
	}
	return sql
}

// Rewrite rewrites one statement from the Postgres dialect that
// the runtime writes to what SQLite accepts. Order mostly
// does not matter between these rules — they touch disjoint syntax — the
// one exception is the cast strip, which must run last so it also cleans
// up casts sitting inside text make_interval and the other rules just
// substituted in.
func Rewrite(s string) string {
	s = reDollarParam.ReplaceAllString(s, "?$1")
	s = reForUpdate.ReplaceAllString(s, "")
	s = reLockTable.ReplaceAllString(s, "SELECT 1")
	s = reConcurrently.ReplaceAllString(s, "")
	s = reAdvisoryLock.ReplaceAllString(s, "1")
	s = reLeast.ReplaceAllString(s, "MIN(")
	s = reStrpos.ReplaceAllString(s, "instr(")
	s = reMakeInterval.ReplaceAllString(s, "CAST(ROUND(($1) * 1000000) AS INTEGER)")
	s = reIntervalMicro.ReplaceAllString(s, "1")
	s = reIntervalSec.ReplaceAllString(s, "1000000")
	s = reIntervalMin.ReplaceAllString(s, "60000000")
	s = reToRegclass.ReplaceAllString(s, "(SELECT 1 FROM sqlite_master WHERE type='table' AND name='$1')")
	s = reCast.ReplaceAllString(s, "")
	return s
}

var (
	// $1, $2, ... -> ?1, ?2, ...: SQLite's ?NNN sets the bind index
	// explicitly, so args bind by position regardless of how many times
	// (or in what order) a placeholder's number first appears in the
	// text — unlike SQLite's $NNN, whose index SQLite instead assigns by
	// order of first appearance, which this codebase's SQL does not
	// always keep ascending.
	reDollarParam = regexp.MustCompile(`\$(\d+)`)
	// a lock this package takes to serialize writers has nothing to
	// serialize against in a single SQLite process; FOR UPDATE, FOR SHARE, their KEY forms
	// and SKIP LOCKED likewise guard against a concurrent claimant that cannot
	// exist here.
	reForUpdate    = regexp.MustCompile(`(?i)\s+FOR\s+(?:(?:NO\s+KEY\s+)?UPDATE|(?:KEY\s+)?SHARE)(\s+OF\s+\w+)?(\s+SKIP\s+LOCKED)?`)
	reLockTable    = regexp.MustCompile(`(?i)^\s*LOCK\s+TABLE\s+\w+\s+IN\s+[\w\s]+\s+MODE\s*$`) // likewise
	reConcurrently = regexp.MustCompile(`(?i)\bCONCURRENTLY\b`)
	// pg_(try_)advisory_(xact_)(un)lock(hashtext(...)) all become the
	// literal that a try-lock reports when it always succeeds: single
	// process, nothing else ever holds the lock.
	reAdvisoryLock = regexp.MustCompile(`(?i)pg_(?:try_)?advisory_(?:xact_)?(?:un)?lock\(hashtext\([^()]*\)\)`)
	reLeast        = regexp.MustCompile(`(?i)\bLEAST\(`)
	reStrpos       = regexp.MustCompile(`(?i)\bSTRPOS\(`)
	// make_interval(secs => EXPR) -> EXPR in microseconds, rounded to the
	// nearest as Postgres does: the fraction of a second counts. The result
	// is an integer so a stripped ::float8 upstream of it cannot turn the
	// sum it feeds into a REAL and break a later time.Time Scan.
	reMakeInterval  = regexp.MustCompile(`(?i)make_interval\(\s*secs\s*=>\s*([^()]+)\)`)
	reIntervalMicro = regexp.MustCompile(`(?i)interval\s*'1\s*microsecond'`)
	reIntervalSec   = regexp.MustCompile(`(?i)interval\s*'1\s*second'`)
	reIntervalMin   = regexp.MustCompile(`(?i)interval\s*'1\s*minute'`)
	reToRegclass    = regexp.MustCompile(`to_regclass\('([^']+)'\)`)
	reCast          = regexp.MustCompile(`::\w+(\[\])?`)
)
