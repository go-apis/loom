package loom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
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
//   - a file that cannot be checked, for whatever reason, counts as locked;
//   - no file proves nothing, and the lease decides. So it is for rows that an
//     older release claimed.
//
// Nothing is claimed without its lock: a client that cannot have the file does
// not fire, says why, and tries again at the next poll.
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
	ID      string `json:"-"`
	Service string `json:"service"`
	Key     string `json:"key"`
	Lane    string `json:"lane"`
	DueAt   int64  `json:"due_at"` // microseconds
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
	unchecked map[string]bool // claims that were logged as such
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
	id   string
	file *os.File // nil for a database without a file
}

// holdTimer has to come before the claim it is for. After an error the row must
// not be claimed: no other process could tell that it fires. PostgreSQL has no
// holds.
func (c *Client) holdTimer(ctx context.Context, row timerRow) (*timerHold, error) {
	if c.sqlite == nil {
		return nil, nil
	}
	claim := timerClaim{ID: uuid.NewString(), Service: c.reg.Service, Key: row.key, Lane: row.lane, DueAt: row.at.UnixMicro()}
	claim.hold()
	file, err := c.createTimerHold(ctx, &claim)
	if err != nil {
		unholdTimer(claim.ID)
		return nil, fmt.Errorf("loom: not fired, since its claim cannot be locked: %w", err)
	}
	return &timerHold{id: claim.ID, file: file}, nil
}

// createTimerHold makes the locked file of a claim. Until it has the lock,
// another client may take the file for one that was left behind and remove it.
// Then it tries another name.
func (c *Client) createTimerHold(ctx context.Context, claim *timerClaim) (*os.File, error) {
	dir, err := c.timerHoldDir(ctx)
	if err != nil || dir == "" {
		return nil, err
	}
	raw, err := json.Marshal(claim)
	if err != nil {
		return nil, err
	}
	// Whoever may open the database may see who holds its timers.
	info, err := os.Stat(dir[:len(dir)-len("-timers")])
	if err != nil {
		return nil, err
	}
	mode := info.Mode().Perm() & 0666
	if err := os.Mkdir(dir, mode|mode>>2&0111); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, err
	}
	for range 5 {
		path := filepath.Join(dir, claim.ID)
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, mode)
		if err != nil {
			return nil, err
		}
		err = lockTimerFile(file)
		if err == nil {
			_, err = file.Write(raw)
		}
		if err == nil {
			if _, err = os.Stat(path); err == nil {
				return file, nil
			}
		}
		_ = file.Close()
		_ = os.Remove(path)
		if !errors.Is(err, errResourceControllerBusy) && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		unholdTimer(claim.ID)
		claim.ID = uuid.NewString()
		claim.hold()
	}
	return nil, errors.New("another client took each new file for an old one")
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
			removeTimerFile(h.file)
		}
		_ = h.file.Close()
	}
	unholdTimer(h.id)
}

// removeTimerFile removes and closes a file that the caller has locked. In this
// order, so that nobody locks a file that is about to go. Windows removes no
// open file, but there one that somebody else has opened since stays as well.
func removeTimerFile(file *os.File) {
	err := os.Remove(file.Name())
	_ = file.Close()
	if err != nil {
		_ = os.Remove(file.Name())
	}
}

// sweepTimerHolds looks at the claims on this database. held are those that
// somebody fires, this client among them. The rows of the others are due
// again, as they were before they were claimed: those are restored.
func (c *Client) sweepTimerHolds(ctx context.Context) (held, restored []timerClaim, err error) {
	dir, err := c.timerHoldDir(ctx)
	if err != nil || dir == "" {
		return nil, nil, err
	}
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil, nil // nobody has fired a timer yet
	}
	if err != nil {
		return nil, nil, fmt.Errorf("loom: no timer is fired, since this client cannot see which ones others fire: %w", err)
	}
	for _, entry := range entries {
		if _, err := uuid.Parse(entry.Name()); err != nil {
			continue // not a claim
		}
		claim, here := heldHere(entry.Name())
		if here {
			held = append(held, claim)
			continue
		}
		claim, busy, err := c.restoreTimer(ctx, filepath.Join(dir, entry.Name()))
		switch {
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

// timerFires tells for a reader whether the claim that a row names is still
// fired by somebody. If not, dueAt is when the row was due, and will be again
// after the next pass. It changes nothing. Without known, the lease decides.
//
// To look, it holds the lock of a claim left behind for a moment. A pass at that
// very moment leaves the row to the next one.
func (c *Client) timerFires(ctx context.Context, id string) (fires bool, dueAt time.Time, known bool) {
	if _, here := heldHere(id); here {
		return true, dueAt, true
	}
	dir, err := c.timerHoldDir(ctx)
	if _, bad := uuid.Parse(id); err != nil || bad != nil {
		return false, dueAt, false
	}
	if dir == "" {
		return false, dueAt, true // nobody else can have the database
	}
	file, err := os.Open(filepath.Join(dir, id))
	if err != nil {
		return false, dueAt, false
	}
	defer file.Close()
	if err := lockTimerFile(file); err != nil {
		busy := errors.Is(err, errResourceControllerBusy)
		return busy, dueAt, busy
	}
	var claim timerClaim
	if err := json.NewDecoder(file).Decode(&claim); err != nil {
		return false, dueAt, false
	}
	return false, time.UnixMicro(claim.DueAt).UTC(), true
}

// restoreTimer gives the row of one claim its due time back if nobody fires it.
// busy says that somebody does, or that nobody can say. Otherwise the claim it
// answers has no ID if there is nothing to say of it.
func (c *Client) restoreTimer(ctx context.Context, path string) (claim timerClaim, busy bool, err error) {
	id := filepath.Base(path)
	// Its ID is enough to leave its row alone.
	unchecked := func(err error) (timerClaim, bool, error) {
		h := &c.timerHolds
		h.mu.Lock()
		defer h.mu.Unlock()
		if !h.unchecked[id] {
			if h.unchecked == nil {
				h.unchecked = map[string]bool{}
			}
			h.unchecked[id] = true
			c.log.ErrorContext(ctx, "a timer claim cannot be checked; its timer is left alone until it can", "file", path, "error", err)
		}
		return timerClaim{ID: id}, true, nil
	}
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return claim, false, nil // it has ended
	}
	if err != nil {
		return unchecked(err)
	}
	defer file.Close()
	err = lockTimerFile(file)
	if busy = errors.Is(err, errResourceControllerBusy); err != nil && !busy {
		return unchecked(err)
	}
	raw, err := io.ReadAll(file)
	if err != nil {
		return unchecked(err)
	}
	if err := json.Unmarshal(raw, &claim); err != nil {
		// Its row was not claimed yet.
		if busy {
			return timerClaim{ID: id}, true, nil
		}
		removeTimerFile(file)
		return timerClaim{}, false, nil
	}
	claim.ID = id
	if busy {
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
	removeTimerFile(file)
	if tag.RowsAffected() == 0 {
		return timerClaim{}, false, nil
	}
	c.log.InfoContext(ctx, "timer resumed: whoever was firing it has gone", "service", claim.Service, "key", claim.Key)
	return claim, false, nil
}
