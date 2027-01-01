//go:build unix

package loom

import (
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
)

// A pass that has no file descriptor left to look with does not take a claim for one
// that nobody fires.
func TestTimerHoldThatCannotBeChecked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), faultschedule.NewClock(timerTestStart))
	logs := &reportedLog{}
	c.log = slog.New(slog.NewTextHandler(logs, nil))
	hold, err := c.holdTimer(t.Context(), timerRow{key: "key", at: timerTestStart})
	if err != nil {
		t.Fatal(err)
	}
	hold.end(false) // the file stays, and is not locked
	files := timerFilesOf(t, c)

	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		t.Fatal(err)
	}
	none := limit
	none.Cur = 0 // what is open stays open
	restore := func() (timerClaim, bool, error) {
		if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &none); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
				t.Fatal(err)
			}
		}()
		return c.restoreTimer(t.Context(), files, hold.id)
	}
	for range 3 {
		if claim, busy, err := restore(); err != nil || !busy || claim.ID != hold.id {
			t.Fatalf("answered %+v, busy %t, %v", claim, busy, err)
		}
	}
	if n := strings.Count(logs.String(), "cannot be checked"); n != 1 {
		t.Errorf("logged %d times: %s", n, logs.String())
	}
	if left := timerClaimFiles(t, path); len(left) != 1 {
		t.Fatalf("files %q", left)
	}
	if _, busy, err := c.restoreTimer(t.Context(), files, hold.id); err != nil || busy {
		t.Fatalf("with descriptors: busy %t, %v", busy, err)
	}
	if left := timerClaimFiles(t, path); len(left) != 0 {
		t.Fatalf("left %q", left)
	}
}

// reusedTimerFile is the file of a claim that somebody has unlinked. When it is closed,
// the system gives its number to the next file that is made, which here comes to
// stand at path: the same file to os.SameFile, with the content of somebody else.
type reusedTimerFile struct {
	*os.File
	aside, path string
}

func (f reusedTimerFile) Close() error {
	return errors.Join(f.File.Close(), os.WriteFile(f.aside, []byte("theirs"), 0600), os.Rename(f.aside, f.path))
}

// Once a file is closed, nothing tells it from a later one with its number.
func TestTimerHoldRemovesNothingOnceItIsClosed(t *testing.T) {
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}), faultschedule.NewClock(timerTestStart))
	hold, err := c.holdTimer(t.Context(), timerRow{key: "key", at: timerTestStart})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.end(false)
	path := hold.files.path(hold.id)
	aside := filepath.Join(t.TempDir(), "aside")
	if err := os.Rename(path, aside); err != nil {
		t.Fatal(err)
	}
	if err := hold.files.remove(reusedTimerFile{hold.file, aside, path}, path); err != nil {
		t.Errorf("a file that is not there any more: %v", err)
	}
	if raw, err := os.ReadFile(path); err != nil || string(raw) != "theirs" {
		t.Errorf("somebody else's file has %q, %v", raw, err)
	}
}

// Where only the owner of a file may remove it, as in a folder with the sticky bit,
// another user's process restores the timer, leaves the file and says so. Here nobody may.
func TestTimerHoldThatCannotBeRemoved(t *testing.T) {
	if os.Getuid() <= 0 {
		t.Skip("the rights of a folder do not bind this user")
	}
	path := filepath.Join(t.TempDir(), "loom.db")
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), faultschedule.NewClock(timerTestStart))
	logs := &reportedLog{}
	c.log = slog.New(slog.NewTextHandler(logs, nil))
	timerSchedule(t, c, (&noteLog{}).note(t)("1"), timerTestStart, "key")
	hold, err := c.holdTimer(t.Context(), timersOf(t, c, 1).readOne())
	if err != nil {
		t.Fatal(err)
	}
	claimTimerRow(t, c, "key", hold.id)
	hold.end(false)
	dir := path + "-timers"
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
	for i, want := range []int{1, 0, 0} {
		if held, restored, err := c.sweepTimerHolds(t.Context()); err != nil || len(held) != 0 || len(restored) != want {
			t.Fatalf("pass %d: held %v, restored %v, %v", i, held, restored, err)
		}
	}
	if at := timerRowAt(t, c, "key"); !at.Equal(timerTestStart) {
		t.Errorf("due at %s", at)
	}
	if n := strings.Count(logs.String(), "cannot be removed"); n != 1 {
		t.Errorf("logged %d times: %s", n, logs.String())
	}
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.sweepTimerHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if left := timerClaimFiles(t, path); len(left) != 0 {
		t.Errorf("left %q", left)
	}
}
