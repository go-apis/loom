package loom

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"syscall"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	modernsqlite "modernc.org/sqlite"
)

// RewrapConfig says what RewrapKeys works on. Exactly one of DB and SQLitePath is required, as in Config.
type RewrapConfig struct {
	DB         *pgxpool.Pool
	SQLitePath string // a file that is there

	// From opens the keys that are to be moved, and To wraps them. Give each a wrapper that opens the keys of one
	// master only, such as LocalKeys or gkms.Keys, and not the MultiKeys of the service: a key that both open counts as
	// under the old one, so with a From that opens those of To too, each run wraps every key again and a
	// dry run never gets to 0. A MultiKeys as To does no harm: only what its primary opens counts as its own.
	// A wrapper of your own that opens keys of others as To hides those that From refuses.
	From, To KeyWrapper

	// DryRun counts and changes nothing. It asks From and To to open keys, and never to wrap one.
	DryRun bool
}

// RewrapReport counts data keys, one for each stream that has one.
type RewrapReport struct {
	UnderOld  int // only of a dry run: under an old key, so that a run would wrap them
	Rewrapped int // wrapped with To and stored. 0 in a dry run
	OnTarget  int // under To already, and not written
	Gone      int // no longer there as read: the stream was shredded, or another key or wrapping has replaced it meanwhile
	Failed    int // 1 if the run ended at a key. The error says which
}

// rewrapPage is how many keys RewrapKeys has in memory.
const rewrapPage = 500

// RewrapKeys moves the stored data keys of all services in a store from one KeyWrapper to another, on PostgreSQL and
// SQLite. Only the wrapping changes, as with Rewrap.
//
// It is not safe on its own while services run. It is step 4 of the sequence at Rewrap: every instance, of each service in the
// store, has to open the keys of both masters first, and wrap with the new one.
//
// It asks From first. What that opens is wrapped with To. What it refuses and To opens as its own is
// passed over and not written, so a second run changes only what came since the first. A failure that passes
// (ErrKeysUnavailable, the end of a context) is no refusal, and ends the run. So each key costs a call to From, and
// then a Wrap or an Unwrap of To. A dry run asks To only for what From refuses. Before the first key is stored To has to open what it has
// wrapped, which is one call more for a run that wraps any.
//
// It reads the keys in pages, in the order of their primary key, and goes over them once, up to the last one that was
// there when it began. It holds no connection while it asks a wrapper. A key that is made or replaced behind the page during the run
// is not seen: the next run finds it. So an answer without an error does not say that no key needs the
// old master. That is so once a dry run finds none UnderOld that began after the last instance that wraps with the old one
// had stopped. For PostgreSQL, Rewrap looks until it knows, for memory that grows with the number of streams.
//
// It writes only over the key that it read. A stream that was shredded meanwhile stays so, and a key made since is left alone.
//
// It stops at the first failure. The error says the service, the namespace and the ID of the stream, and at which step it was. It never
// has the text of what a wrapper or the store answered, since that can have a key in it, or a part of the connection string. It says only whether
// the failure passes, and the code of the store. errors.Is and errors.As find the error itself: look at its text before you print it. The report has what was done until then, and that stays: run it again to go on. If the
// context ended while a key was stored, that one may be done too.
func RewrapKeys(ctx context.Context, cfg RewrapConfig) (RewrapReport, error) {
	if (cfg.DB == nil) == (cfg.SQLitePath == "") {
		return RewrapReport{}, errors.New("loom: rewrap: exactly one of DB and SQLitePath is required")
	}
	if cfg.From == nil || cfg.To == nil {
		return RewrapReport{}, errors.New("loom: rewrap: From and To are required")
	}
	if cfg.DB != nil {
		return rewrapKeys(ctx, &pgPool{pool: cfg.DB}, cfg, rewrapPage)
	}
	file, err := filepath.Abs(sqliteFile(sqliteDSN(cfg.SQLitePath)))
	if err != nil {
		return RewrapReport{}, failedAt("loom: rewrap: the path of the SQLite file is not valid", err)
	}
	mode := "mode=rw" // which makes no file
	if cfg.DryRun {
		mode = "mode=ro"
	}
	db, err := openSQLite((&url.URL{Scheme: "file", Path: file, RawQuery: mode}).String())
	if err != nil {
		return RewrapReport{}, failedAt("loom: rewrap: open the SQLite file: "+storeSaid(err), err)
	}
	defer db.Close()
	return rewrapKeys(ctx, &sqliteStorage{db: db}, cfg, rewrapPage)
}

type storedKey struct {
	rewrapStream
	wrapped []byte
}

type keyMove struct {
	RewrapConfig
	db     dbConn
	proven bool // To has opened what it wrapped
	report RewrapReport
}

func rewrapKeys(ctx context.Context, db dbConn, cfg RewrapConfig, page int) (RewrapReport, error) {
	m := &keyMove{RewrapConfig: cfg, db: db}
	// Where the keys end now, or a service that makes keys as fast as this wraps them could keep it going for ever.
	var last rewrapStream
	err := db.QueryRow(ctx, `
		SELECT service, namespace, stream_id FROM loom_keys
		ORDER BY service DESC, namespace DESC, stream_id DESC LIMIT 1`).Scan(&last.service, &last.namespace, &last.id)
	if errors.Is(err, pgx.ErrNoRows) {
		return m.report, nil
	}
	if err != nil {
		return m.report, failedAt("loom: rewrap: read the keys: "+storeSaid(err), err)
	}
	var after *rewrapStream
	for {
		keys, err := keyPage(ctx, db, after, last, page)
		if err != nil {
			return m.report, failedAt("loom: rewrap: read the keys: "+storeSaid(err), err)
		}
		for _, k := range keys {
			if err := m.move(ctx, k); err != nil {
				m.report.Failed++
				return m.report, fmt.Errorf("loom: rewrap %s/%s/%s: %w", k.service, k.namespace, k.id, err)
			}
		}
		if len(keys) < page {
			return m.report, nil
		}
		after = &keys[len(keys)-1].rewrapStream // whether that row is still there or not
	}
}

// keyPage reads the next keys after one, or the first ones, up to last.
func keyPage(ctx context.Context, db dbConn, after *rewrapStream, last rewrapStream, limit int) ([]storedKey, error) {
	where, args := "", []any{last.service, last.namespace, last.id, limit}
	if after != nil {
		where = "AND (service, namespace, stream_id) > ($5,$6,$7)"
		args = append(args, after.service, after.namespace, after.id)
	}
	rows, err := db.Query(ctx, `
		SELECT service, namespace, stream_id, wrapped_dek FROM loom_keys
		WHERE (service, namespace, stream_id) <= ($1,$2,$3) `+where+`
		ORDER BY service, namespace, stream_id LIMIT $4`, args...)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(r ScanRow) (k storedKey, err error) {
		return k, r.Scan(&k.service, &k.namespace, &k.id, &k.wrapped)
	})
}

// move does one key, and counts it unless it fails.
func (m *keyMove) move(ctx context.Context, k storedKey) error {
	dek, err := m.open(ctx, k.wrapped)
	switch {
	case err != nil:
		return err
	case dek == nil:
		m.report.OnTarget++
		return nil
	case m.DryRun:
		m.report.UnderOld++
		return nil
	}
	// A wrapper may work in what it is given, and use its answer again.
	wrapped, err := m.To.Wrap(ctx, bytes.Clone(dek))
	if err != nil {
		err = answered(err)
		return failedAt("wrap with the new key: "+keySaid(err), err)
	}
	wrapped = bytes.Clone(wrapped)
	if !m.proven { // for example without the right to decrypt, no service could read what this stores
		opened, err := m.To.Unwrap(ownKeyOnly(ctx), bytes.Clone(wrapped))
		if err != nil {
			err = answered(err)
			return failedAt("the new key does not open what it has just wrapped: "+keySaid(err), err)
		}
		if subtle.ConstantTimeCompare(opened, dek) != 1 {
			return errors.New("the new key opens what it has just wrapped as something else")
		}
		m.proven = true
	}
	// Only over the key that was read: a Shred may have erased it since, and newer data may have made another
	// one, which this would destroy.
	tag, err := m.db.Exec(ctx, `
		UPDATE loom_keys SET wrapped_dek=$4
		WHERE service=$1 AND namespace=$2 AND stream_id=$3 AND wrapped_dek=$5`,
		k.service, k.namespace, k.id, wrapped, k.wrapped)
	if err != nil {
		return failedAt("store the key: "+storeSaid(err), err)
	}
	if tag.RowsAffected() == 0 {
		m.report.Gone++
	} else {
		m.report.Rewrapped++
	}
	return nil
}

// open answers the data key if an old key has wrapped it, and nil if To has.
func (m *keyMove) open(ctx context.Context, wrapped []byte) ([]byte, error) {
	dek, old := m.From.Unwrap(ctx, bytes.Clone(wrapped))
	if old == nil {
		return bytes.Clone(dek), notEmpty(dek)
	}
	old = answered(old)
	if ended := ctx.Err(); ended != nil {
		old = errors.Join(old, ended)
	}
	if passes(old) { // it may be the one that has the key
		return nil, failedAt("open with the old key: "+keySaid(old), old)
	}
	dek, err := m.To.Unwrap(ownKeyOnly(ctx), bytes.Clone(wrapped))
	if err == nil {
		return nil, notEmpty(dek)
	}
	if err = answered(err); !passes(err) && ctx.Err() == nil {
		// An older key of a MultiKeys may have it, which is no more to be kept than that of From.
		if dek, err = m.To.Unwrap(ctx, bytes.Clone(wrapped)); err == nil {
			return bytes.Clone(dek), notEmpty(dek)
		}
		err = answered(err)
	}
	return nil, failedAt("neither key opens it: the old one: "+keySaid(old)+"; the new one: "+keySaid(err), old, err)
}

// rewrapError says text, which is Loom's own. What others said is only to be found in it, as it can have a key.
type rewrapError struct {
	text   string
	causes []error
}

func failedAt(text string, causes ...error) error { return &rewrapError{text, causes} }

func (e *rewrapError) Error() string   { return e.text }
func (e *rewrapError) Unwrap() []error { return e.causes }

// keySaid tells what kind of failure a wrapper answered, without its text. Give it what answered made of that.
func keySaid(err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "the run was canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "it took too long"
	case errors.Is(err, ErrKeysUnavailable):
		return "the key service cannot answer now, try again"
	}
	return "it refuses (its text is withheld, as it may have a key)"
}

// storeSaid is keySaid for a store. It can repeat a key that it was given, and its driver the connection string or the path.
func storeSaid(err error) string {
	var pg *pgconn.PgError
	var lite *modernsqlite.Error
	var dns *net.DNSError
	var system syscall.Errno
	switch {
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		return keySaid(err)
	case errors.As(err, &pg):
		return "the store refuses with SQLSTATE " + pg.Code
	case errors.As(err, &lite):
		return fmt.Sprintf("the store refuses with SQLite code %d", lite.Code())
	case errors.As(err, &dns):
		return "the name of the store's host cannot be resolved"
	case errors.As(err, &system): // a text of a fixed list
		return "the store cannot be reached: " + system.Error()
	}
	return "the store failed (its text is withheld, as it may have a key or a part of the connection string)"
}

// notEmpty keeps a wrapper that answers nothing, and no error, from passing for a key under the new master.
func notEmpty(dek []byte) error {
	if len(dek) == 0 {
		return errors.New("it opens as an empty data key")
	}
	return nil
}
