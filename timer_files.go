package loom

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/google/uuid"
)

// The files of the timer claims (timer_hold.go) lie in a folder that may have
// been there before Loom, that anybody may put files in, and that a link may
// share with another database. So nothing in it is locked, moved or removed
// before it is known to be a file that Loom made for this database.
//
// That is told by a secret of the database (loom_timer_files), without a write
// for each claim, which would cost as much as firing it:
//
//   - the name ends in a code made of the rest of the name and the secret;
//   - the content ends in one made of the rest of the content, which says the
//     name too. An empty file with the name of a claim is not taken for one.
//
// The row is claimed only after the file has its content. A process that is killed
// before it has written it leaves an empty file, which stays: nothing in it says whose it is.
//
// A file that Loom did not make is still taken for its own if it is a copy, byte for
// byte, of one of its files under the name that it had
// (docs/adr/0002-no-transaction-across-a-dispatch.md).

// The kinds of names.
const (
	timerFileClaim = ".loom-"
	timerFileOld   = ".loom-old-" // about to be removed
	// Not of a claim: it stays, and says that Loom made the folder.
	timerFileFolder = ".loom-folder-"
)

// errNotTimerFile is a file that Loom did not make for this database, or can no
// longer tell that it did.
var errNotTimerFile = errors.New("loom: not the file of a timer claim")

// errEmptyTimerFile is an errNotTimerFile with one of Loom's names and nothing in it: its
// maker is about to write it, or was killed, or it is somebody else's.
var errEmptyTimerFile = fmt.Errorf("%w: it is empty", errNotTimerFile)

// timerFiles is the folder of one database. Without a secret nothing in it is
// Loom's.
type timerFiles struct {
	dir    string
	secret []byte
	log    *slog.Logger
}

func (f timerFiles) code(of string) string {
	h := hmac.New(sha256.New, f.secret)
	h.Write([]byte(of))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

func (f timerFiles) newName(kind string) string {
	name := uuid.NewString() + kind
	return name + f.code(name)
}

// kind is "" for a name that Loom did not give.
func (f timerFiles) kind(name string) string {
	if len(f.secret) == 0 {
		return ""
	}
	for _, kind := range []string{timerFileOld, timerFileFolder, timerFileClaim} {
		id, code, ok := strings.Cut(name, kind)
		if ok && uuid.Validate(id) == nil && hmac.Equal([]byte(code), []byte(f.code(id+kind))) {
			return kind
		}
	}
	return ""
}

func (f timerFiles) path(name string) string { return filepath.Join(f.dir, name) }

// database is the path of the database's own file.
func (f timerFiles) database() string { return strings.TrimSuffix(f.dir, "-timers") }

// another says that a claim is certainly not one on this database, which may share the
// folder with others. A copy has the secret too, so the path in the claim has to tell. The same
// database may have another path elsewhere, as in a container: if that one is not to
// be seen here, it may be this database.
func (f timerFiles) another(claim timerClaim) bool {
	if claim.Database == f.database() {
		return false
	}
	if len(f.secret) > 0 && f.kind(claim.ID) == "" {
		return true
	}
	theirs, err := os.Stat(claim.Database)
	if err != nil {
		return false
	}
	own, err := os.Stat(f.database())
	return err == nil && !os.SameFile(own, theirs)
}

// content is all that the file of a claim says.
func (f timerFiles) content(claim timerClaim) ([]byte, error) {
	claim.Code = ""
	raw, err := json.Marshal(claim)
	if err != nil {
		return nil, err
	}
	claim.Code = f.code(string(raw))
	return json.Marshal(claim)
}

// timerFileMax is the most that is read of a file, which may be anybody's. A claim
// with a longer key is not known by its file, and has the lease.
const timerFileMax = 1 << 20

// create makes the file of a claim, or the marker of the folder. It fails if there is
// anything of that name. The file is locked before it is written.
func (f timerFiles) create(claim timerClaim, mode os.FileMode) (*os.File, error) {
	claim.Database = f.database()
	raw, err := f.content(claim)
	if err != nil {
		return nil, err
	}
	path := f.path(claim.ID)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, mode)
	if err != nil {
		return nil, err
	}
	if err = lockTimerFile(file); err == nil {
		_, err = file.Write(raw)
	}
	if err != nil {
		_ = f.remove(file, path)
		return nil, err
	}
	if err := f.inPlace(file, path); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

// mark says in the folder that Loom has made it.
func (f timerFiles) mark(mode os.FileMode) error {
	file, err := f.create(timerClaim{ID: f.newName(timerFileFolder)}, mode)
	if err != nil {
		return err
	}
	return file.Close()
}

// open is the only way to a file in the folder that was already there: it answers
// none that is not known to be Loom's. That is errNotTimerFile, or another error
// if it could not find out.
func (f timerFiles) open(name string, flag int) (*os.File, timerClaim, error) {
	none := timerClaim{}
	if f.kind(name) == "" {
		return nil, none, errNotTimerFile
	}
	at, err := os.Lstat(f.path(name))
	if err != nil {
		return nil, none, err
	}
	if !at.Mode().IsRegular() { // Loom makes no other. A link would lead to somebody's file.
		return nil, none, errNotTimerFile
	}
	file, err := os.OpenFile(f.path(name), flag, 0)
	if err != nil {
		return nil, none, err
	}
	info, err := file.Stat()
	if err == nil && !os.SameFile(at, info) {
		err = errors.New("loom: the file of a timer claim was replaced")
	}
	var claim timerClaim
	if err == nil {
		claim, err = f.read(file)
	}
	if err != nil {
		_ = file.Close()
		return nil, none, err
	}
	return file, claim, nil
}

// read reads the claim in a file that has one of Loom's names. Before the lock is
// had, that may be old.
func (f timerFiles) read(file *os.File) (claim timerClaim, err error) {
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return claim, err
	}
	raw, err := io.ReadAll(io.LimitReader(file, timerFileMax+1))
	if err != nil {
		return claim, err
	}
	switch {
	case len(raw) == 0:
		return claim, errEmptyTimerFile
	case len(raw) > timerFileMax:
		return claim, errNotTimerFile
	}
	name := filepath.Base(file.Name())
	kind := f.kind(name)
	if json.Unmarshal(raw, &claim) == nil {
		want, err := f.content(claim)
		if err == nil && bytes.Equal(raw, want) && (claim.ID == name || kind == timerFileOld) {
			return claim, nil
		}
	}
	return timerClaim{}, errNotTimerFile
}

// inPlace fails with fs.ErrNotExist if path does not lead to the open file.
func (f timerFiles) inPlace(file *os.File, path string) error {
	own, err := file.Stat()
	if err != nil {
		return err
	}
	return sameTimerFile(own, path)
}

func sameTimerFile(own os.FileInfo, path string) error {
	at, err := os.Lstat(path)
	if err == nil && !os.SameFile(own, at) {
		err = fmt.Errorf("loom: another file is in its place: %w", fs.ErrNotExist)
	}
	return err
}

// timerFile is an *os.File, or a test's.
type timerFile interface {
	Stat() (os.FileInfo, error)
	Close() error
}

// remove removes and closes the file at path, that the caller has made, or has from open and
// has locked. In this order, so that nobody locks a file that is about to go, and
// since only an open file is sure to keep its number: a later one may get that of a
// file that is closed and gone, and would pass for it. An error says that the file is still there.
//
// Windows removes no open file, so there it is tried again after that. NTFS gives no
// number twice. One that somebody else has opened since stays as well.
func (f timerFiles) remove(file timerFile, path string) error {
	own, err := file.Stat()
	if err == nil {
		err = f.take(own, path)
	}
	_ = file.Close()
	if runtime.GOOS == "windows" && own != nil && err != nil && !errors.Is(err, fs.ErrNotExist) {
		err = f.take(own, path)
	}
	if errors.Is(err, fs.ErrNotExist) { // it has gone, or another file is in its place
		return nil
	}
	return err
}

// take removes the file at path if it is own. No system can remove a file on that
// condition, and somebody may put another one there after any look at it. So
// it is first moved to a name that nobody else knows, and looked at there. What
// is not Loom's goes back. If there is a file of the new name already, both stay.
func (f timerFiles) take(own os.FileInfo, path string) error {
	if err := sameTimerFile(own, path); err != nil {
		return err
	}
	return f.takeAside(own, path, f.path(f.newName(timerFileOld)))
}

// takeAside is take after its first look, with the new name.
func (f timerFiles) takeAside(own os.FileInfo, path, aside string) error {
	if err := moveTimerFile(path, aside); errors.Is(err, fs.ErrExist) || errors.Is(err, fs.ErrNotExist) {
		return err
	} else if err != nil { // there may be no such way here, which systems say with several errors
		if err := lookAndMoveTimerFile(path, aside); err != nil {
			return err
		}
	}
	at, err := os.Lstat(aside)
	if err != nil {
		return err
	}
	if os.SameFile(own, at) {
		return os.Remove(aside)
	}
	// Neither way replaces yet another file at path. Not every system has the first,
	// and the second is for plain files.
	if err = moveTimerFile(aside, path); err != nil && at.Mode().IsRegular() {
		if err = os.Link(aside, path); err == nil {
			return os.Remove(aside)
		}
	}
	if err != nil {
		f.log.Error("a file that Loom did not make was moved, and could not be moved back", "from", path, "to", aside, "error", err)
	}
	return nil
}

// lookAndMoveTimerFile is for where moveTimerFile does not work. A file that is put at to
// between the look and the renaming is replaced.
func lookAndMoveTimerFile(from, to string) error {
	if _, err := os.Lstat(to); err == nil {
		return &os.LinkError{Op: "rename", Old: from, New: to, Err: fs.ErrExist}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return os.Rename(from, to)
}

// timerFilesOf is the folder of this client's database, with dir "" if it has no
// file. It changes nothing: before the first claim there is no secret.
func (c *Client) timerFilesOf(ctx context.Context) (timerFiles, error) {
	f := timerFiles{log: c.log}
	var err error
	if f.dir, err = c.timerHoldDir(ctx); err != nil || f.dir == "" {
		return f, err
	}
	h := &c.timerHolds
	h.mu.Lock()
	f.secret = h.secret
	h.mu.Unlock()
	if f.secret != nil {
		return f, nil
	}
	err = c.db.QueryRow(ctx, `SELECT secret FROM loom_timer_files`).Scan(&f.secret)
	if errors.Is(err, ErrNoRows) {
		return f, nil
	}
	if err == nil {
		h.mu.Lock()
		h.secret = f.secret
		h.mu.Unlock()
	}
	return f, err
}

// marker is the name of the file that says that Loom made the folder, or "". A
// folder that somebody has put in its place since has none.
func (f timerFiles) marker() string {
	entries, _ := os.ReadDir(f.dir)
	for _, entry := range entries {
		if f.isMarker(entry.Name()) {
			return entry.Name()
		}
	}
	return ""
}

// isMarker goes by the content too: anything may have the name.
func (f timerFiles) isMarker(name string) bool {
	if f.kind(name) != timerFileFolder {
		return false
	}
	file, _, err := f.open(name, os.O_RDONLY)
	if err != nil {
		return false
	}
	_ = file.Close()
	return true
}

// makeTimerFolder sees to the folder and the secret before a claim is made, and
// says once if the folder is not of Loom's making. It writes to the database
// only for a client's first claim in a folder that Loom did not make, or that is not there.
func (c *Client) makeTimerFolder(ctx context.Context, mode os.FileMode) (timerFiles, error) {
	h := &c.timerHolds
	h.folder.Lock()
	defer h.folder.Unlock()
	f, err := c.timerFilesOf(ctx)
	if err != nil {
		return f, err
	}
	if h.judged && h.marker != "" && f.isMarker(h.marker) {
		return f, nil
	}
	if h.judged && h.marker == "" {
		if _, err := os.Stat(f.dir); err == nil {
			return f, nil
		}
	}
	marker := f.marker()
	if marker == "" {
		// In one transaction, so that no other client finds a folder that is not
		// marked yet.
		tx, err := c.db.Begin(ctx)
		if err != nil {
			return f, err
		}
		defer tx.Rollback(ctx)
		if _, err := tx.Exec(ctx, `INSERT INTO loom_timer_files (id, secret) VALUES (1, randomblob(32)) ON CONFLICT (id) DO NOTHING`); err != nil {
			return f, err
		}
		if err := tx.QueryRow(ctx, `SELECT secret FROM loom_timer_files`).Scan(&f.secret); err != nil {
			return f, err
		}
		switch err := os.Mkdir(f.dir, mode|mode>>2&0111); {
		case err == nil:
			if err := f.mark(mode); err != nil {
				return f, err
			}
		case !errors.Is(err, fs.ErrExist):
			return f, err
		}
		marker = f.marker()
		if err := tx.Commit(ctx); err != nil {
			return f, err
		}
	}
	if marker == "" && !(h.judged && h.marker == "") {
		c.log.WarnContext(ctx, "Loom did not make the folder for timer claims: it puts them there, and leaves every other file in it alone", "folder", f.dir)
	}
	h.judged, h.marker = true, marker
	return f, nil
}
