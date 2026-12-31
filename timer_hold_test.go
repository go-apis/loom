package loom

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-apis/loom/internal/e2e"
	"github.com/go-apis/loom/internal/faultschedule"
	"github.com/google/uuid"
)

// PostgreSQL has no files for its claims, so these tests are of SQLite alone.

// otherFiles are files that Loom did not make, in and around a folder.
type otherFiles struct {
	paths map[string]string // by what they are
	was   map[string]string
	locks []*os.File
}

// unlock leaves the files to anybody who would take them.
func (o *otherFiles) unlock() {
	for _, file := range o.locks {
		_ = file.Close()
	}
}

func (o *otherFiles) look(t *testing.T) map[string]string {
	t.Helper()
	now := map[string]string{}
	for what, path := range o.paths {
		info, err := os.Lstat(path)
		if err != nil {
			now[what] = err.Error()
			continue
		}
		now[what] = info.Mode().String() + " " + info.ModTime().String() + " "
		switch {
		case info.Mode().IsRegular():
			raw, err := os.ReadFile(path)
			now[what] += string(raw)
			if err != nil {
				t.Fatal(err)
			}
		case info.Mode()&fs.ModeSymlink != 0:
			to, err := os.Readlink(path)
			now[what] += to
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	return now
}

func (o *otherFiles) unchanged(t *testing.T) {
	t.Helper()
	now := o.look(t)
	for what, was := range o.was {
		if now[what] != was {
			t.Errorf("%s was %q, now %q", what, was, now[what])
		}
	}
}

// endedClaimName is a name that Loom gave a claim which has ended.
func endedClaimName(t *testing.T, c *Client) string {
	t.Helper()
	hold, err := c.holdTimer(t.Context(), timerRow{key: "ended", at: timerTestStart})
	if err != nil {
		t.Fatal(err)
	}
	hold.end(true)
	return hold.id
}

// putOtherFiles puts one of each kind that could be taken for a claim into dir.
// row is one that exists, and c is a client on the database of the folder. The regular
// files stay locked by the test, as their owner may do: whoever tries the lock
// takes them for claims that somebody fires.
func putOtherFiles(t *testing.T, dir string, row timerRow, c *Client) *otherFiles {
	t.Helper()
	names := func() string { return endedClaimName(t, c) }
	names() // the first one makes the secret
	files := timerFilesOf(t, c)
	o := &otherFiles{paths: map[string]string{}}
	t.Cleanup(o.unlock)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	put := func(what, path, content string) {
		t.Helper()
		must(os.WriteFile(path, []byte(content), 0600))
		file, err := os.Open(path)
		must(err)
		o.locks = append(o.locks, file)
		must(lockTimerFile(file))
		o.paths[what] = path
	}
	claim := func(id string) string {
		raw, err := json.Marshal(map[string]any{"id": id, "service": "Lease", "key": row.key, "lane": row.lane, "due_at": row.at.UnixMicro()})
		must(err)
		return string(raw)
	}
	in := func(name string) string { return filepath.Join(dir, name) }
	outside := t.TempDir()

	put("a file", in("notes.txt"), "notes")
	put("a file named by a UUID", in(uuid.NewString()), "unrelated application data")
	put("an empty file named by a UUID", in(uuid.NewString()), "")
	id := uuid.NewString()
	put("a file that reads like a claim", in(id), claim(id))
	put("a file under a claim's name", in(names()), "unrelated application data")
	put("an empty file under a claim's name", in(names()), "")
	put("JSON under a claim's name", in(names()), `{}`)
	id = names()
	put("a claim under its own name that Loom did not write", in(id), claim(id))
	put("a claim under another one's name", in(names()), claim(names()))
	put("a file under a marker's name", in(files.newName(timerFileFolder)), "unrelated application data")
	put("an empty file under a marker's name", in(files.newName(timerFileFolder)), "")
	put("the target of a link", filepath.Join(outside, "target"), "")
	put("the target of a link under a claim's name", filepath.Join(outside, "target of claim"), "")
	put("a file in a folder named by a UUID", filepath.Join(outside, "in folder"), "kept")

	link := func(what, name, to string) {
		must(os.Symlink(o.paths[to], in(name)))
		o.paths[what] = in(name)
	}
	link("a link", uuid.NewString(), "the target of a link")
	link("a link under a claim's name", names(), "the target of a link under a claim's name")
	for what, name := range map[string]string{"a folder": uuid.NewString(), "a folder under a claim's name": names()} {
		must(os.Mkdir(in(name), 0700))
		o.paths[what] = in(name)
	}
	hard := in(uuid.NewString())
	must(os.Link(o.paths["a file in a folder named by a UUID"], hard))
	o.paths["a hard link"] = hard
	o.was = o.look(t)
	return o
}

func TestTimerClaimsLeaveOtherFiles(t *testing.T) {
	for _, when := range []string{"a folder from before", "a link to a folder from before", "files put in later"} {
		t.Run(when, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "loom.db")
			clock := faultschedule.NewClock(timerTestStart)
			c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), clock)
			var logged strings.Builder
			c.log = slog.New(slog.NewTextHandler(&logged, nil))
			log := &noteLog{}
			note := log.note(t)
			timerSchedule(t, c, note("1"), clock.Now(), "key")
			reader := timersOf(t, c, 4)
			row := reader.readOne()

			dir := path + "-timers"
			switch when {
			case "a folder from before":
				if err := os.Mkdir(dir, 0700); err != nil {
					t.Fatal(err)
				}
			case "a link to a folder from before":
				if err := os.Symlink(t.TempDir(), dir); err != nil {
					t.Fatal(err)
				}
			}
			endedClaimName(t, c) // which makes the folder if there is none
			others := putOtherFiles(t, dir, row, c)

			r := timersOf(t, c, 4)
			r.step()
			r.fires("key") // no other file holds it back
			r.ends()
			others.unlock() // and none is taken for a claim that was left behind
			timerSchedule(t, c, note("2"), clock.Now(), "key")
			r.step()
			r.fires("key")
			r.ends()
			log.want(t, "1", "2")

			others.unchanged(t)
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range entries {
				if when == "files put in later" && entry.Name() == timerFolderMarker(t, path) {
					continue // it made this folder
				}
				if !slices.Contains(slices.Collect(maps.Values(others.paths)), filepath.Join(dir, entry.Name())) {
					t.Errorf("Loom left %s", entry.Name())
				}
			}
			if n := strings.Count(logged.String(), "that Loom did not make"); n != 1 {
				t.Errorf("logged %d times: %s", n, logged.String())
			}
		})
	}
}

// What a row names is no proof either: such a file is not even looked at, and
// the lease decides.
func TestTimerHoldOfARowThatNamesAnotherFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	clock := faultschedule.NewClock(timerTestStart)
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), clock)
	log := &noteLog{}
	timerSchedule(t, c, log.note(t)("1"), clock.Now(), "key")
	row := timersOf(t, c, 4).readOne()
	endedClaimName(t, c)
	others := putOtherFiles(t, path+"-timers", row, c)
	for what, file := range others.paths {
		if filepath.Dir(file) != path+"-timers" {
			continue
		}
		if fires, _, known := c.timerFires(t.Context(), filepath.Base(file)); fires || known {
			t.Errorf("%s: fires %t, known %t", what, fires, known)
		}
	}
	others.unlock()
	others.unchanged(t)

	lease := timerTestStart.Add(timerLease)
	execResource(t, c, `UPDATE loom_timers SET fire_at=$1, meta=json_object('claimed_until', $1, 'claimed_by', $2)`,
		lease, filepath.Base(others.paths["a file that reads like a claim"]))
	r := timersOf(t, c, 4)
	r.step()
	r.fires()
	clock.Jump(timerLease)
	r.step()
	r.fires("key")
	r.ends()
	log.want(t, "1")
	others.unchanged(t)
}

// A folder that somebody else keeps for themselves stops the timers, not the client.
func TestTimerHoldInAFolderOfSomebodyElse(t *testing.T) {
	if os.Getuid() <= 0 {
		t.Skip("the rights of a folder do not bind this user")
	}
	path := filepath.Join(t.TempDir(), "loom.db")
	dir := path + "-timers"
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	theirs := filepath.Join(dir, uuid.NewString())
	if err := os.WriteFile(theirs, nil, 0600); err != nil {
		t.Fatal(err)
	}
	mode := func(mode os.FileMode) {
		t.Helper()
		if err := os.Chmod(dir, mode); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
	c := openCloseTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}))
	logs := &reportedLog{}
	c.log = slog.New(slog.NewTextHandler(logs, nil))
	log := &noteLog{}
	note := log.note(t)
	timerSchedule(t, c, note("timer"), nowUTC().Add(-time.Hour), "key")

	mode(0500) // it can be read, but not written
	if err := c.Start(context.Background(), 20*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	logged := func(text string) {
		t.Helper()
		eventually(t, text, func() bool { return strings.Contains(logs.String(), text) })
	}
	logged("that Loom did not make")
	logged("its claim cannot be locked")
	mode(0) // nor read
	logged("cannot see which ones others fire")
	if err := c.Dispatch(t.Context(), note("command")); err != nil {
		t.Fatal(err)
	}
	log.want(t, "command")
	mode(0700)
	eventually(t, "the timer", func() bool {
		log.mu.Lock()
		defer log.mu.Unlock()
		return slices.Equal(log.ran, []string{"command", "timer"})
	})
	if err := c.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(theirs); err != nil {
		t.Error(err)
	}
}

// Nor does one that nobody has put anything in yet go unsaid.
func TestTimerHoldInAnEmptyFolderFromBefore(t *testing.T) {
	for _, before := range []bool{true, false} {
		t.Run(fmt.Sprint(before), func(t *testing.T) {
			store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
			if before {
				if err := os.Mkdir(store.SQLitePath+"-timers", 0700); err != nil {
					t.Fatal(err)
				}
			}
			for range 2 { // the second client must know what the first one did
				c := openTimerTest(t, timerConfig(store), faultschedule.NewClock(timerTestStart))
				logs := &reportedLog{}
				c.log = slog.New(slog.NewTextHandler(logs, nil))
				for range 2 {
					endedClaimName(t, c)
					timersOf(t, c, 4).step()
				}
				want := 0
				if before {
					want = 1
				}
				if n := strings.Count(logs.String(), "Loom did not make the folder"); n != want {
					t.Errorf("logged %d times, want %d: %s", n, want, logs.String())
				}
				if strings.Contains(logs.String(), "files that Loom did not make") {
					t.Errorf("there are none: %s", logs.String())
				}
			}
		})
	}
}

// Somebody may put a folder of their own in the place of Loom's. What is in it
// under the name of Loom's marker, but is not one, does not make it Loom's.
func TestTimerHoldInAFolderThatWasReplaced(t *testing.T) {
	for what, put := range map[string]func(marker string) error{
		"empty":           func(string) error { return nil },
		"with a file":     func(marker string) error { return os.WriteFile(marker, []byte("theirs"), 0600) },
		"with an empty":   func(marker string) error { return os.WriteFile(marker, nil, 0600) },
		"with a folder":   func(marker string) error { return os.Mkdir(marker, 0700) },
		"with a bad link": func(marker string) error { return os.Symlink("nowhere", marker) },
	} {
		t.Run(what, func(t *testing.T) {
			store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
			dir := store.SQLitePath + "-timers"
			open := func() func() int {
				c := openTimerTest(t, timerConfig(store), faultschedule.NewClock(timerTestStart))
				logs := &reportedLog{}
				c.log = slog.New(slog.NewTextHandler(logs, nil))
				return func() int { // how often it has said so, after two more claims
					t.Helper()
					endedClaimName(t, c)
					endedClaimName(t, c)
					return strings.Count(logs.String(), "Loom did not make the folder")
				}
			}
			remove := func() {
				t.Helper()
				if err := os.RemoveAll(dir); err != nil {
					t.Fatal(err)
				}
			}
			running := open()
			if n := running(); n != 0 {
				t.Errorf("logged %d times of Loom's own folder", n)
			}
			marker := timerFolderMarker(t, store.SQLitePath)
			if marker == "" {
				t.Fatal("Loom's folder has no marker")
			}
			remove()
			if err := errors.Join(os.Mkdir(dir, 0700), put(filepath.Join(dir, marker))); err != nil {
				t.Fatal(err)
			}
			if a, b := running(), open()(); a != 1 || b != 1 {
				t.Errorf("of another folder, the running client logged %d times and a new one %d, want 1 and 1", a, b)
			}
			remove() // Loom makes the next one
			if a, b := running(), open()(); a != 1 || b != 0 {
				t.Errorf("of the next folder of Loom's, they logged %d more and %d times", a-1, b)
			}
		})
	}
}

// A pass may look at the folder while Loom makes it again, as after somebody has
// removed it. The claim it is made for must not fail for that.
func TestTimerHoldMakesItsFolderBesideASweep(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	clock := faultschedule.NewClock(timerTestStart)
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), clock)
	endedClaimName(t, c) // so that the passes know the secret
	logs := &reportedLog{}
	c.log = slog.New(slog.NewTextHandler(logs, nil))
	stop := make(chan struct{})
	var sweeps sync.WaitGroup
	defer sweeps.Wait()
	defer close(stop)
	for range 4 {
		sweeper := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), clock)
		sweeps.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, _, err := sweeper.sweepTimerHolds(context.Background()); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for range 300 {
		if err := os.RemoveAll(path + "-timers"); err != nil {
			t.Fatal(err)
		}
		hold, err := c.holdTimer(t.Context(), timerRow{key: "key", at: timerTestStart})
		if err != nil {
			t.Fatal(err)
		}
		hold.end(true)
		if left := timerClaimFiles(t, path); len(left) != 0 { // but for one marker
			t.Fatalf("left %q", left)
		}
	}
	if strings.Contains(logs.String(), "Loom did not make the folder") {
		t.Error(logs.String())
	}
}

// timerFolderMarker is the file that says that Loom made the folder of the claims
// on the database at path, or "".
func timerFolderMarker(t *testing.T, path string) string {
	t.Helper()
	db, err := openSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	files := timerFiles{dir: path + "-timers"}
	if err := db.QueryRowContext(t.Context(), `SELECT secret FROM loom_timer_files`).Scan(&files.secret); err != nil && !errors.Is(err, sql.ErrNoRows) {
		t.Fatal(err)
	}
	return files.marker()
}

func timerFilesOf(t *testing.T, c *Client) timerFiles {
	t.Helper()
	files, err := c.timerFilesOf(t.Context())
	if err != nil || files.secret == nil {
		t.Fatal(files, err)
	}
	return files
}

// Somebody moves a claim away and puts something of their own in its place, before
// the claim ends or in the moment in which it does.
func TestTimerHoldEndsBesideAFileInItsPlace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), faultschedule.NewClock(timerTestStart))
	puts := map[string]func(string) error{
		"a file":   func(at string) error { return os.WriteFile(at, []byte("theirs"), 0600) },
		"a link":   func(at string) error { return os.Symlink("theirs", at) },
		"a folder": func(at string) error { return os.Mkdir(at, 0700) },
	}
	for what, put := range puts {
		for _, moment := range []string{"before", "meanwhile"} {
			t.Run(what+" "+moment, func(t *testing.T) {
				hold, err := c.holdTimer(t.Context(), timerRow{key: "key", at: timerTestStart})
				if err != nil {
					t.Fatal(err)
				}
				file := filepath.Join(path+"-timers", hold.id)
				own, err := os.Lstat(file)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(file, filepath.Join(t.TempDir(), "aside")); err != nil {
					t.Fatal(err)
				}
				if err := put(file); err != nil {
					t.Fatal(err)
				}
				others := &otherFiles{paths: map[string]string{what: file}}
				others.was = others.look(t)
				if moment == "meanwhile" { // it has just looked, and it was its own
					if err := hold.files.takeAside(own, file, hold.files.path(hold.files.newName(timerFileOld))); err != nil {
						t.Fatal(err)
					}
				}
				hold.end(true)
				others.unchanged(t)
				if err := os.Remove(file); err != nil {
					t.Fatal(err)
				}
				if left := timerClaimFiles(t, path); len(left) != 0 {
					t.Fatalf("left %q", left)
				}
			})
		}
	}
}

// A process may be killed between taking the name of a claim away and removing the file.
func TestTimerKillHalfwayLeavesNoFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), faultschedule.NewClock(timerTestStart))
	endedClaimName(t, c)
	files := timerFilesOf(t, c)
	content, err := files.content(timerClaim{ID: files.newName(timerFileClaim), Database: files.database(), Key: "key"})
	if err != nil {
		t.Fatal(err)
	}
	file := files.path(files.newName(timerFileOld))
	if err := os.WriteFile(file, content, 0600); err != nil {
		t.Fatal(err)
	}
	maker, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := lockTimerFile(maker); err != nil {
		t.Fatal(err)
	}
	timersOf(t, c, 4).step()
	if _, err := os.Stat(file); err != nil {
		t.Fatal("removed while its maker lives:", err)
	}
	if err := maker.Close(); err != nil {
		t.Fatal(err)
	}
	timersOf(t, c, 4).step()
	if left := timerClaimFiles(t, path); len(left) != 0 {
		t.Fatalf("left %q", left)
	}
}

// What goes back to its place replaces nothing that has come there since.
func TestTimerHoldMovesNothingOverAnotherFile(t *testing.T) {
	puts := map[string]func(string) error{
		"a file":   func(at string) error { return os.WriteFile(at, []byte("theirs"), 0600) },
		"a link":   func(at string) error { return os.Symlink("theirs", at) },
		"a folder": func(at string) error { return os.Mkdir(at, 0700) },
	}
	for from, putFrom := range puts {
		for to, putTo := range puts {
			t.Run(from+" to "+to, func(t *testing.T) {
				dir := t.TempDir()
				others := &otherFiles{paths: map[string]string{"from": filepath.Join(dir, "from"), "to": filepath.Join(dir, "to")}}
				if err := errors.Join(putFrom(others.paths["from"]), putTo(others.paths["to"])); err != nil {
					t.Fatal(err)
				}
				others.was = others.look(t)
				if err := moveTimerFile(others.paths["from"], others.paths["to"]); err == nil {
					t.Error("it was moved")
				}
				if err := lookAndMoveTimerFile(others.paths["from"], others.paths["to"]); !errors.Is(err, fs.ErrExist) {
					t.Errorf("where a system has no such way: %v", err)
				}
				others.unchanged(t)
			})
		}
	}
}

// Nor does a file that is about to be removed, under the name that it gets for that. It
// stays where it is, and goes with the next pass.
func TestTimerHoldEndsBesideAFileWithItsNewName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), faultschedule.NewClock(timerTestStart))
	puts := map[string]func(string) error{
		"a file":   func(at string) error { return os.WriteFile(at, []byte("theirs"), 0600) },
		"a link":   func(at string) error { return os.Symlink("theirs", at) },
		"a folder": func(at string) error { return os.Mkdir(at, 0700) },
	}
	for what, put := range puts {
		t.Run(what, func(t *testing.T) {
			hold, err := c.holdTimer(t.Context(), timerRow{key: "key", at: timerTestStart})
			if err != nil {
				t.Fatal(err)
			}
			defer hold.end(false)
			file, aside := hold.files.path(hold.id), hold.files.path(hold.files.newName(timerFileOld))
			own, err := os.Lstat(file)
			if err != nil {
				t.Fatal(err)
			}
			if err := put(aside); err != nil {
				t.Fatal(err)
			}
			others := &otherFiles{paths: map[string]string{what: aside}}
			others.was = others.look(t)
			if err := hold.files.takeAside(own, file, aside); !errors.Is(err, fs.ErrExist) {
				t.Errorf("answered %v", err)
			}
			others.unchanged(t)
			if err := sameTimerFile(own, file); err != nil {
				t.Errorf("the claim: %v", err)
			}
			hold.end(false)
			if _, _, err := c.sweepTimerHolds(t.Context()); err != nil {
				t.Fatal(err)
			}
			others.unchanged(t)
			if err := os.Remove(aside); err != nil {
				t.Fatal(err)
			}
			if left := timerClaimFiles(t, path); len(left) != 0 {
				t.Errorf("left %q", left)
			}
		})
	}
}

// If it is killed before it has written anything, nothing in the file says that it
// is Loom's. So it stays, and holds up no timer.
func TestTimerKillBeforeTheFileIsWritten(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	clock := faultschedule.NewClock(timerTestStart)
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), clock)
	logs := &reportedLog{}
	c.log = slog.New(slog.NewTextHandler(logs, nil))
	endedClaimName(t, c)
	files := timerFilesOf(t, c)
	empty := files.path(files.newName(timerFileClaim))
	if err := os.WriteFile(empty, nil, 0600); err != nil {
		t.Fatal(err)
	}
	left := &otherFiles{paths: map[string]string{"the empty file": empty}}
	left.was = left.look(t)

	log := &noteLog{}
	timerSchedule(t, c, log.note(t)("1"), clock.Now(), "key")
	r := timersOf(t, c, 4)
	r.step()
	r.fires("key")
	r.ends()
	r.step()
	log.want(t, "1")
	left.unchanged(t)
	if files := timerClaimFiles(t, path); !slices.Equal(files, []string{filepath.Base(empty)}) {
		t.Errorf("files %q", files)
	}
	if strings.Contains(logs.String(), "that Loom did not make") {
		t.Errorf("it may be Loom's: %s", logs.String())
	}
}

// Somebody may have taken the name of a claim before its file is made.
func TestTimerHoldTakesNoNameThatIsTaken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), faultschedule.NewClock(timerTestStart))
	endedClaimName(t, c)
	files := timerFilesOf(t, c)
	for what, put := range map[string]func(string) error{
		"a file":        func(at string) error { return os.WriteFile(at, []byte("theirs"), 0600) },
		"an empty file": func(at string) error { return os.WriteFile(at, nil, 0600) },
		"a link":        func(at string) error { return os.Symlink("nowhere", at) },
		"a folder":      func(at string) error { return os.Mkdir(at, 0700) },
	} {
		for _, kind := range []string{timerFileClaim, timerFileFolder} {
			t.Run(what+" "+kind, func(t *testing.T) {
				name := files.newName(kind)
				if err := put(files.path(name)); err != nil {
					t.Fatal(err)
				}
				others := &otherFiles{paths: map[string]string{what: files.path(name)}}
				others.was = others.look(t)
				file, err := files.create(timerClaim{ID: name, Key: "key"}, 0600)
				if err == nil {
					_ = file.Close()
				}
				if !errors.Is(err, fs.ErrExist) {
					t.Errorf("made it: %v", err)
				}
				others.unchanged(t)
			})
		}
	}
}

// A file under one of Loom's names may be of any size. It is not read to its end.
func TestTimerHoldReadsNoLargeFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	clock := faultschedule.NewClock(timerTestStart)
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), clock)
	endedClaimName(t, c)
	files := timerFilesOf(t, c)
	const size = 256 << 20
	large := []string{endedClaimName(t, c), files.newName(timerFileFolder)}
	for _, name := range large {
		if err := errors.Join(os.WriteFile(files.path(name), nil, 0600), os.Truncate(files.path(name), size)); err != nil {
			t.Fatal(err)
		}
	}
	log := &noteLog{}
	timerSchedule(t, c, log.note(t)("1"), clock.Now(), "key")
	r := timersOf(t, c, 4)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	r.step()
	r.fires("key")
	r.ends()
	runtime.ReadMemStats(&after)
	if took := after.TotalAlloc - before.TotalAlloc; took > size/2 {
		t.Errorf("took %d MiB", took>>20)
	}
	log.want(t, "1")
	for _, name := range large {
		if info, err := os.Stat(files.path(name)); err != nil || info.Size() != size {
			t.Errorf("%s: %v, %v", name, info, err)
		}
	}
}

// If something else is in the place of a killed process's claim, nobody can tell that
// the process has gone. Then the lease decides, and the timer does not wait for ever.
func TestTimerKillWhereTheClaimWasReplaced(t *testing.T) {
	if raw := os.Getenv(timerKillEnv); raw != "" {
		timerKillChild(t, raw)
	}
	for what, put := range map[string]func(string) error{
		"a file":   func(at string) error { return os.WriteFile(at, []byte("theirs"), 0600) },
		"a link":   func(at string) error { return os.Symlink("nowhere", at) },
		"a folder": func(at string) error { return os.Mkdir(at, 0700) },
	} {
		t.Run(what, func(t *testing.T) {
			store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
			k, _, kill := startTimerKill(t, "plain", store)
			kill()
			names := timerClaimFiles(t, store.SQLitePath)
			if len(names) != 1 {
				t.Fatalf("claims %q", names)
			}
			file := filepath.Join(store.SQLitePath+"-timers", names[0])
			if err := errors.Join(os.Remove(file), put(file)); err != nil {
				t.Fatal(err)
			}
			others := &otherFiles{paths: map[string]string{what: file}}
			others.was = others.look(t)

			clock := faultschedule.NewClock(nowUTC())
			c := k.client(t, store, func() {}, func(cfg Config) (*Client, error) { return newSimulatedClient(cfg, clock) })
			execResource(t, c, `DELETE FROM loom_timers WHERE key IN ('a','b')`)
			lease := timerRowAt(t, c, "plain")
			clock.Jump(lease.Add(-time.Second).Sub(clock.Now()))
			r := timersOf(t, c, 1)
			r.step()
			r.fires()
			clock.Jump(time.Second)
			r.step()
			r.fires("plain")
			r.ends()
			others.unchanged(t)
		})
	}
}

// The process that looks may be another user's, whom the file of a claim lets read but not
// write, or neither. To read is enough for the lock. Without that the lease decides, as it
// does for a claim without a file, so that the timer of a dead process does not wait for ever.
func TestTimerKillOfAnotherUsersProcess(t *testing.T) {
	if raw := os.Getenv(timerKillEnv); raw != "" {
		timerKillChild(t, raw)
	}
	if os.Getuid() <= 0 {
		t.Skip("the rights of a file do not bind this user")
	}
	for mode, atOnce := range map[os.FileMode]bool{0400: true, 0200: false, 0: false} {
		t.Run(mode.String(), func(t *testing.T) {
			store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
			k, _, kill := startTimerKill(t, "plain", store)
			names := timerClaimFiles(t, store.SQLitePath)
			if len(names) != 1 {
				t.Fatalf("claims %q", names)
			}
			file := filepath.Join(store.SQLitePath+"-timers", names[0])
			if err := os.Chmod(file, mode); err != nil {
				t.Fatal(err)
			}
			clock := faultschedule.NewClock(nowUTC())
			c := k.client(t, store, func() {}, func(cfg Config) (*Client, error) { return newSimulatedClient(cfg, clock) })
			logs := &reportedLog{}
			c.log = slog.New(slog.NewTextHandler(logs, nil))
			execResource(t, c, `DELETE FROM loom_timers WHERE key IN ('a','b')`)
			lease := timerRowAt(t, c, "plain")
			r := timersOf(t, c, 1)
			r.step()
			r.fires() // it lives
			kill()
			if !atOnce {
				clock.Jump(lease.Add(-time.Second).Sub(clock.Now()))
				r.step()
				r.fires()
				clock.Jump(time.Second)
			}
			r.step()
			r.fires("plain")
			r.ends()
			r.step()
			want := 1 // for each claim, not for each look
			if atOnce {
				want = 0
			}
			if n := strings.Count(logs.String(), "may not open a timer claim"); n != want {
				t.Errorf("logged %d times, want %d: %s", n, want, logs.String())
			}
			if err := os.Chmod(file, 0600); err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			r.step() // which removes the file once it may
			if left := timerClaimFiles(t, store.SQLitePath); len(left) != 0 {
				t.Errorf("left %q", left)
			}
		})
	}
}

// A link may have two databases use one folder. Neither takes the claims of the
// other, not even if it is a copy, which has the secret and maybe the claimed row.
func TestTimerKillBesideAnotherDatabase(t *testing.T) {
	if raw := os.Getenv(timerKillEnv); raw != "" {
		timerKillChild(t, raw)
	}
	for _, kind := range []string{"another", "a copy from before the claim", "a copy with the claim"} {
		t.Run(kind, func(t *testing.T) {
			store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
			other := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
			copyStore := func() {
				t.Helper()
				c := openTimerTest(t, timerConfig(store), faultschedule.NewClock(timerTestStart))
				execResource(t, c, `VACUUM INTO '`+other.SQLitePath+`'`)
				if err := c.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if kind == "a copy from before the claim" {
				c := openTimerTest(t, timerConfig(store), faultschedule.NewClock(timerTestStart))
				endedClaimName(t, c) // which makes the secret
				if err := c.Close(t.Context()); err != nil {
					t.Fatal(err)
				}
				copyStore()
			}
			k, due, kill := startTimerKill(t, "plain", store)
			restores := 0
			if kind == "a copy with the claim" {
				copyStore()
				restores = 1 // its own row
			}
			if err := os.Symlink(store.SQLitePath+"-timers", other.SQLitePath+"-timers"); err != nil {
				t.Fatal(err)
			}
			kill()
			clock := faultschedule.NewClock(nowUTC())
			neighbor := openTimerTest(t, timerConfig(other), clock)
			endedClaimName(t, neighbor)
			for range 2 {
				if _, restored, err := neighbor.sweepTimerHolds(t.Context()); err != nil || len(restored) != restores {
					t.Fatalf("the other database restored %v, %v, want %d", restored, err, restores)
				}
				restores = 0
			}
			if files := timerClaimFiles(t, store.SQLitePath); len(files) != 1 {
				t.Fatalf("the other database left %q", files)
			}

			var again time.Time
			c := k.client(t, store, func() { again = claimedDue("plain") }, func(cfg Config) (*Client, error) { return newSimulatedClient(cfg, clock) })
			r := timersOf(t, c, 1)
			r.step()
			r.fires("plain")
			for len(r.firing) > 0 {
				r.ends()
			}
			if !again.Equal(due) {
				t.Errorf("due at %s, want %s", again, due)
			}
			if files := timerClaimFiles(t, store.SQLitePath); len(files) != 0 {
				t.Errorf("files %q", files)
			}
		})
	}
}

// claimTimerRow writes a claim into a row, as a client does when it has the file.
func claimTimerRow(t *testing.T, c *Client, key, id string) {
	t.Helper()
	execResource(t, c, `UPDATE loom_timers SET fire_at=$2, meta=json_set(COALESCE(meta, '{}'), '$.claimed_until', $2, '$.claimed_by', $3) WHERE key=$1`,
		key, timerTestStart.Add(timerLease), id)
}

// Nor does a claim that somebody fires on one of the databases hold up a timer of the
// other, of the same service and lane, whether one process has both open or two.
func TestTimerHoldBesideAnotherDatabase(t *testing.T) {
	for _, kind := range []string{"another", "a copy from before the claim", "a copy with the claim"} {
		for _, processes := range []int{1, 2} {
			t.Run(fmt.Sprint(kind, " ", processes), func(t *testing.T) {
				clock := faultschedule.NewClock(timerTestStart)
				path, otherPath := filepath.Join(t.TempDir(), "loom.db"), filepath.Join(t.TempDir(), "loom.db")
				if err := os.Symlink(path+"-timers", otherPath+"-timers"); err != nil {
					t.Fatal(err)
				}
				c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), clock)
				endedClaimName(t, c) // which makes the secret
				log := &noteLog{}
				note := log.note(t)
				timerSchedule(t, c, note("1"), clock.Now(), "key")
				row := timersOf(t, c, 1).readOne()
				copyStore := func() { execResource(t, c, `VACUUM INTO '`+otherPath+`'`) }
				if kind == "a copy from before the claim" {
					copyStore()
				}
				hold, err := c.holdTimer(t.Context(), row)
				if err != nil {
					t.Fatal(err)
				}
				defer hold.end(true)
				claimTimerRow(t, c, "key", hold.id)
				if kind == "a copy with the claim" {
					copyStore()
				}
				other := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: otherPath}), clock)
				if kind == "another" {
					timerSchedule(t, other, note("1"), clock.Now(), "key")
				}
				if processes == 2 {
					unholdTimer(hold.id) // so that only the lock tells of it
				}
				r := timersOf(t, other, 1)
				if kind == "a copy with the claim" { // which its lease protects there
					if fires, _, known := other.timerFires(t.Context(), hold.id); fires || known {
						t.Errorf("fires %t, known %t", fires, known)
					}
					r.step()
					r.fires()
					clock.Jump(timerLease)
				}
				r.step()
				r.fires("key")
				r.ends()
				log.want(t, "1")

				own := timersOf(t, c, 1) // where it still fires
				clock.Jump(3 * timerLease)
				own.step()
				own.fires()
			})
		}
	}
}

// One database may have two paths, as in two containers. Its claims are only taken for those
// of another database if that is certain.
func TestTimerHoldOfOneDatabaseWithTwoPaths(t *testing.T) {
	dir := t.TempDir()
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: filepath.Join(dir, "loom.db")}), faultschedule.NewClock(timerTestStart))
	endedClaimName(t, c)
	files := timerFilesOf(t, c)
	if err := errors.Join(os.Link(files.database(), filepath.Join(dir, "link")), os.WriteFile(filepath.Join(dir, "other"), nil, 0600)); err != nil {
		t.Fatal(err)
	}
	for name, another := range map[string]bool{"loom.db": false, "link": false, "not here": false, "other": true} {
		claim := timerClaim{ID: files.newName(timerFileClaim), Database: filepath.Join(dir, name)}
		if got := files.another(claim); got != another {
			t.Errorf("%s: another %t, want %t", name, got, another)
		}
	}
	if !files.another(timerClaim{ID: uuid.NewString() + timerFileClaim, Database: "not here"}) {
		t.Error("a claim with a name that this database did not give")
	}
}

// A reset must not take the secret from the clients that know it.
func TestTimerHoldAfterAReset(t *testing.T) {
	path := filepath.Join(t.TempDir(), "loom.db")
	c := openTimerTest(t, timerConfig(e2e.ResourceStore{SQLitePath: path}), faultschedule.NewClock(timerTestStart))
	endedClaimName(t, c)
	if _, err := c.Reset(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := countResource(t, c, `SELECT count(*) FROM loom_timer_files`); n != 1 {
		t.Fatalf("%d secrets", n)
	}
}

// The files of a killed process go at the next poll, and no others.
func TestTimerKillAmongOtherFiles(t *testing.T) {
	if raw := os.Getenv(timerKillEnv); raw != "" {
		timerKillChild(t, raw)
	}
	store := e2e.ResourceStore{SQLitePath: filepath.Join(t.TempDir(), "loom.db")}
	dir := store.SQLitePath + "-timers"
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	first := openTimerTest(t, timerConfig(store), faultschedule.NewClock(timerTestStart))
	others := putOtherFiles(t, dir, timerRow{key: "plain", at: timerTestStart}, first)
	others.unlock()
	before := timerClaimFiles(t, store.SQLitePath)

	k, due, kill := startTimerKill(t, "plain", store)
	if files := timerClaimFiles(t, store.SQLitePath); len(files) != len(before)+1 {
		t.Fatalf("the child has no claim: %q", files)
	}
	kill()

	clock := faultschedule.NewClock(nowUTC()) // within the lease
	var again time.Time
	c := k.client(t, store, func() { again = claimedDue("plain") }, func(cfg Config) (*Client, error) { return newSimulatedClient(cfg, clock) })
	if left := timerRowAt(t, c, "plain").Sub(clock.Now()); left < timerLease-time.Minute {
		t.Fatalf("the lease ends in %s, so this would prove nothing", left)
	}
	r := timersOf(t, c, 1)
	r.step()
	r.fires("plain")
	for len(r.firing) > 0 {
		r.ends()
	}
	if !again.Equal(due) {
		t.Errorf("due at %s, want %s", again, due)
	}
	if got := k.ran(t); !slices.Equal(got, []string{"plain", "plain", "second", "third"}) {
		t.Errorf("ran %q", got)
	}
	if files := timerClaimFiles(t, store.SQLitePath); !slices.Equal(files, before) {
		t.Errorf("files %q, want %q", files, before)
	}
	others.unchanged(t)
}
