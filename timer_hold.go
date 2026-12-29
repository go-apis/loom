package loom

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Who fires a timer, on SQLite. A claim there is not left to its lease alone:
// for as long as a timer fires, the goroutine that fires it holds a lock on a
// file of that claim's own, in a directory beside the database, and the claimed
// row names the file (timerClaimedBy). The kernel gives the lock up when the
// process ends, however it ends, and not before. So of a claim that another
// client left in the store
//
//   - a file that cannot be locked means that somebody still fires it. It is
//     left alone, also when its lease has run out;
//   - a file that can be locked means that nobody does. The row gets its due
//     time back at once, and takes its old place in the order;
//   - a file that this process has no right to open, not even to read, says nothing
//     either way, and the lease decides. That is logged;
//   - a file that cannot be checked for any other reason counts as locked;
//   - no file, or something else in its place, proves nothing, and the lease decides. So it is for rows that an
//     older release claimed;
//   - a claim on another database, whose folder this one is too, says nothing of
//     this one, whoever fires it (timerFiles.another).
//
// Nothing is claimed without its lock: a client that cannot have the file does
// not fire, says why, and tries again at the next poll.
//
// The directory may have files that Loom did not make. How Loom's are known, and why
// no other is ever locked or removed, is in timer_files.go.
//
// The lock belongs to a fire and not to a client or a process, so it also
// tells clients of one process apart, and covers a client that is canceled, or
// whose Close timed out, for just as long as its last call runs.
//
// PostgreSQL has none of this: the holder may be on another host, and only the
// lease can tell.

// timerClaimedBy is the key in a row's meta that names its claim. It is only
// written along with timerClaimed, and each claim has a name of its own, so one
// that is left behind on a row names nothing.
const timerClaimedBy = "claimed_by"

// timerClaim is what the file of a claim says. It is complete before the row is
// claimed.
type timerClaim struct {
	ID       string `json:"id"` // also the name of the file
	Database string `json:"database"`
	Service  string `json:"service"`
	Key      string `json:"key"`
	Lane     string `json:"lane"`
	DueAt    int64  `json:"due_at"` // microseconds
	Code     string `json:"code"`   // shows that Loom wrote the rest
}

// timersHeld are the claims of this process, which it need not ask the kernel
// about. For a database without a file there is nothing else.
var timersHeld struct {
	sync.Mutex
	claims map[string]timerClaim // by ID
}

func (claim timerClaim) hold() {
	timersHeld.Lock()
	defer timersHeld.Unlock()
	if timersHeld.claims == nil {
		timersHeld.claims = map[string]timerClaim{}
	}
	timersHeld.claims[claim.ID] = claim
}

func unholdTimer(id string) {
	timersHeld.Lock()
	defer timersHeld.Unlock()
	delete(timersHeld.claims, id)
}

func heldHere(id string) (timerClaim, bool) {
	timersHeld.Lock()
	defer timersHeld.Unlock()
	claim, ok := timersHeld.claims[id]
	return claim, ok
}

// timerHolds is what a client remembers of the directory of its claims.
type timerHolds struct {
	mu        sync.Mutex
	known     bool
	dir       string          // "" for a database without a file
	unchecked map[string]bool // claims that were logged as such, or as closed to this process
	others    bool            // files of others were logged
	secret    []byte          // nil until it is known

	folder sync.Mutex // held while the folder is made
	judged bool       // it was seen who made the folder
	marker string     // the file that says that Loom did, or ""
}

// timerHoldDir is the directory of the claims on this client's database, or ""
// if there cannot be one. SQLite resolves the path, so that every name of one
// file leads to the same directory.
func (c *Client) timerHoldDir(ctx context.Context) (string, error) {
	if c.sqlite == nil {
		return "", nil
	}
	h := &c.timerHolds
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.known {
		return h.dir, nil
	}
	var path string
	if err := c.sqlite.QueryRowContext(ctx, `SELECT COALESCE(file, '') FROM pragma_database_list WHERE name='main'`).Scan(&path); err != nil {
		return "", translateSQLiteErr(err)
	}
	if path != "" {
		h.dir = path + "-timers"
	}
	h.known = true
	return h.dir, nil
}

// timerHold is one claim of this client, from before the row is claimed until
// what came of it is recorded.
type timerHold struct {
	id    string
	file  *os.File // nil for a database without a file
	files timerFiles
}

// holdTimer has to come before the claim it is for. After an error the row must
// not be claimed: no other process could tell that it fires. PostgreSQL has no
// holds.
func (c *Client) holdTimer(ctx context.Context, row timerRow) (*timerHold, error) {
	if c.sqlite == nil {
		return nil, nil
	}
	claim := timerClaim{Service: c.reg.Service, Key: row.key, Lane: row.lane, DueAt: row.at.UnixMicro()}
	file, files, err := c.createTimerHold(ctx, &claim)
	if err != nil {
		return nil, fmt.Errorf("loom: not fired, since its claim cannot be locked: %w", err)
	}
	if file == nil {
		claim.ID = uuid.NewString()
		claim.hold()
	}
	return &timerHold{id: claim.ID, file: file, files: files}, nil
}

// createTimerHold makes the locked file of a claim, and holds the claim by its name.
// For a database without a file it does nothing.
func (c *Client) createTimerHold(ctx context.Context, claim *timerClaim) (*os.File, timerFiles, error) {
	dir, err := c.timerHoldDir(ctx)
	if err != nil || dir == "" {
		return nil, timerFiles{}, err
	}
	// Whoever may open the database may see who holds its timers.
	info, err := os.Stat(strings.TrimSuffix(dir, "-timers"))
	if err != nil {
		return nil, timerFiles{}, err
	}
	mode := info.Mode().Perm() & 0666
	files, err := c.makeTimerFolder(ctx, mode)
	if err != nil {
		return nil, files, err
	}
	claim.ID, claim.Database = files.newName(timerFileClaim), files.database()
	claim.hold()
	file, err := files.create(*claim, mode)
	if err != nil {
		unholdTimer(claim.ID)
	}
	return file, files, err
}

// end gives a claim up. With settled its row is no longer claimed, or never
// was. Without it the row still is, and nobody fires it: the file stays, for
// the next pass over the timers to find.
func (h *timerHold) end(settled bool) {
	if h == nil {
		return
	}
	if h.file != nil {
		if settled {
			_ = h.files.remove(h.file, h.files.path(h.id)) // the next pass tries again, and says so
		}
		_ = h.file.Close()
	}
	unholdTimer(h.id)
}

// sweepTimerHolds looks at the claims on this database. held are those that
// somebody fires, this client among them. The rows of the others are due
// again, as they were before they were claimed: those are restored.
func (c *Client) sweepTimerHolds(ctx context.Context) (held, restored []timerClaim, err error) {
	files, err := c.timerFilesOf(ctx)
	if err != nil || files.dir == "" {
		return nil, nil, err
	}
	entries, err := os.ReadDir(files.dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, nil // nobody has fired a timer yet
	}
	if err != nil {
		return nil, nil, fmt.Errorf("loom: no timer is fired, since this client cannot see which ones others fire: %w", err)
	}
	for _, entry := range entries {
		if files.kind(entry.Name()) == timerFileFolder {
			file, _, err := files.open(entry.Name(), os.O_RDONLY)
			if err == nil {
				_ = file.Close()
			} else if errors.Is(err, errNotTimerFile) && !errors.Is(err, errEmptyTimerFile) {
				c.logOtherTimerFile(ctx, files.dir, entry.Name())
			}
			continue
		}
		claim, here := heldHere(entry.Name())
		if here {
			switch {
			case !files.another(claim):
				held = append(held, claim)
			case files.kind(entry.Name()) == "":
				c.logOtherTimerFile(ctx, files.dir, entry.Name())
			}
			continue
		}
		claim, busy, err := c.restoreTimer(ctx, files, entry.Name())
		switch {
		case errors.Is(err, errNotTimerFile):
			c.logOtherTimerFile(ctx, files.dir, entry.Name())
		case err != nil:
			return nil, nil, err
		case claim.ID == "":
		case busy:
			held = append(held, claim)
		default:
			restored = append(restored, claim)
		}
	}
	return held, restored, nil
}

// logOtherTimerFile says once that the directory is not Loom's alone.
func (c *Client) logOtherTimerFile(ctx context.Context, dir, name string) {
	h := &c.timerHolds
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.others {
		h.others = true
		c.log.WarnContext(ctx, "the folder for timer claims has files that Loom did not make for this database; they are left alone, and the claims go beside them", "folder", dir, "file", name)
	}
}

// timerFires tells for a reader whether the claim that a row names is still
// fired by somebody. If not, dueAt is when the row was due, and will be again
// after the next pass. It changes nothing. Without known, the lease decides.
//
// To look, it holds the lock of a claim left behind for a moment. A pass at that
// very moment leaves the row to the next one.
func (c *Client) timerFires(ctx context.Context, id string) (fires bool, dueAt time.Time, known bool) {
	claim, here := heldHere(id)
	files, err := c.timerFilesOf(ctx)
	if here && (err != nil || !files.another(claim)) {
		return true, dueAt, true
	}
	if here || err != nil {
		return false, dueAt, false
	}
	if files.dir == "" {
		return false, dueAt, true // nobody else can have the database
	}
	file, claim, err := files.open(id, os.O_RDONLY)
	if err != nil {
		return false, dueAt, false
	}
	defer file.Close()
	if err := lockTimerFile(file); err != nil {
		busy := errors.Is(err, errResourceControllerBusy) && !files.another(claim)
		return busy, dueAt, busy
	}
	claim, err = files.read(file)
	if err != nil {
		return false, dueAt, false
	}
	return false, time.UnixMicro(claim.DueAt).UTC(), true
}

// restoreTimer gives the row of one claim its due time back if nobody fires it.
// busy says that somebody does, or that nobody can say. Otherwise the claim it
// answers has no ID if there is nothing to say of it, or if this process has no
// right to look, so that the lease decides. For a file that is not Loom's it
// answers errNotTimerFile.
func (c *Client) restoreTimer(ctx context.Context, files timerFiles, id string) (claim timerClaim, busy bool, err error) {
	logOnce := func(text string, err error) {
		h := &c.timerHolds
		h.mu.Lock()
		defer h.mu.Unlock()
		if !h.unchecked[id+text] {
			if h.unchecked == nil {
				h.unchecked = map[string]bool{}
			}
			h.unchecked[id+text] = true
			c.log.ErrorContext(ctx, text, "file", files.path(id), "error", err)
		}
	}
	// Its ID is enough to leave its row alone.
	unchecked := func(err error) (timerClaim, bool, error) {
		logOnce("a timer claim cannot be checked; its timer is left alone until it can", err)
		return timerClaim{ID: id}, true, nil
	}
	remove := func(file *os.File) {
		if err := files.remove(file, files.path(id)); err != nil {
			logOnce("the file of a timer claim that nobody holds any more cannot be removed; it holds up no timer, and goes when a process that may remove it next looks", err)
		}
	}
	file, _, err := files.open(id, os.O_RDWR)
	if errors.Is(err, fs.ErrPermission) { // another user's: to read is enough for the lock
		file, _, err = files.open(id, os.O_RDONLY)
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, errEmptyTimerFile) {
		return claim, false, nil // it has ended, or not begun
	}
	if errors.Is(err, errNotTimerFile) {
		return claim, false, err
	}
	if errors.Is(err, fs.ErrPermission) {
		logOnce("this process may not open a timer claim; if its process dies, the timer waits for the end of its lease, and if it fires for longer than that, it may fire twice", err)
		return claim, false, nil
	}
	if err != nil {
		return unchecked(err)
	}
	defer file.Close()
	err = lockTimerFile(file)
	if busy = errors.Is(err, errResourceControllerBusy); err != nil && !busy {
		return unchecked(err)
	}
	claim, err = files.read(file) // it may have been written meanwhile
	switch {
	case errors.Is(err, errNotTimerFile):
		return claim, false, err
	case err != nil:
		return unchecked(err)
	case files.kind(id) != timerFileClaim: // it was about to be removed
		if !busy {
			remove(file)
		}
		return timerClaim{}, false, nil
	case busy && files.another(claim): // for a row of this database that it names, the lease decides
		return timerClaim{}, false, nil
	case busy:
		return claim, true, nil
	}
	// A row that was fired, canceled or armed again meanwhile has no such claim.
	tag, err := c.db.Exec(ctx, `
		UPDATE loom_timers SET fire_at = $4
		WHERE service = $1 AND key = $2 AND meta->>'`+timerClaimedBy+`' = $3 AND meta->>'`+timerClaimed+`' = fire_at`,
		claim.Service, claim.Key, claim.ID, time.UnixMicro(claim.DueAt).UTC())
	if err != nil {
		return timerClaim{}, false, err
	}
	// A copy of a database has its secret too, and maybe the claimed row. If a link
	// has both use one folder, the other still needs the file.
	if claim.Database == files.database() {
		remove(file)
	}
	if tag.RowsAffected() == 0 {
		return timerClaim{}, false, nil
	}
	c.log.InfoContext(ctx, "timer resumed: whoever was firing it has gone", "service", claim.Service, "key", claim.Key)
	return claim, false, nil
}
