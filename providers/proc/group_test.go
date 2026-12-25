//go:build linux || darwin

package proc

import (
	"testing"
	"time"

	"github.com/go-apis/loom"
)

// The leader of a group ends, and others of the group run on.
func TestAGroupOutlivesItsLeader(t *testing.T) {
	run := func(name string, test func(*lab)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(newLab(t, helperLifetime))
		})
	}
	run("members that replace themselves", testChain)
	run("a member that the process table misses", testMissedMember)
	run("a normal exit leaves no zombie", testNoZombie)
	run("the last member ends after the last probe", testLateReap)
	run("the controller ends first", testControllerEnds)
}

// No member that one probe sees is left at the next. The leader's PID is all
// that still identifies the group.
func testChain(l *lab) {
	d, seven := l.driver(), 7
	h := l.start(d, testKey("a"), "chain")
	worker := l.helper("worker")
	replaced := func() {
		l.Helper()
		seen := l.helpers("link")
		eventually(l.T, "every member is replaced", func() bool {
			for _, p := range seen {
				if !ended(l.T, p.process) {
					return false
				}
			}
			return len(l.helpers("link")) > len(seen)
		})
	}
	replaced()
	l.wantAlive(d, h, loom.ResourceRunning, "", nil)
	l.exit("worker", seven)
	l.waitEnded(worker.process)
	for range 5 {
		l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, &seven)
		replaced()
	}
	// And at any moment of a replacement.
	for end := time.Now().Add(time.Second); time.Now().Before(end) && !l.Failed(); {
		l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, &seven)
	}
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatalf("Stop = %v", err)
	}
	links := l.helpers("link")
	for _, p := range links {
		if p.Group != worker.PID {
			l.Errorf("link %d is in group %d, not %d", p.PID, p.Group, worker.PID)
		}
		if !ended(l.T, p.process) {
			l.Errorf("Stop answered while link %d runs", p.PID)
		}
	}
	time.Sleep(100 * time.Millisecond)
	if n := len(l.helpers("link")); n != len(links) {
		l.Errorf("%d members after Stop, %d before", n, len(links))
	}
	l.wantReaped(worker)
	l.wantAlive(d, h, loom.ResourceGone, loom.ResourceReasonMissing, nil)
}

// A member can fork a successor and end while the table is read. What is listed
// then does not show that the group is empty, and the leader is kept.
func testMissedMember(l *lab) {
	d, zero := l.driver(), 0
	h := l.start(d, testKey("a"), "family")
	worker, descendant := l.helper("worker"), l.helper("descendant")
	l.exit("worker", zero)
	l.waitEnded(worker.process)

	var looks int
	for name, look := range map[string]func(p process) (as []process, complete bool){
		"it was gone when it was looked up": func(process) ([]process, bool) { return nil, false },
		"it had just ended": func(p process) ([]process, bool) {
			p.PID, p.Ended = p.PID+looks, true // another one each time
			return []process{p}, true
		},
	} {
		d.groupMembers = func(group int) ([]process, bool, error) {
			looks++
			members, _, err := groupMembers(group)
			var seen []process
			complete := true
			for _, m := range members {
				if m.PID != descendant.PID {
					seen = append(seen, m)
					continue
				}
				as, ok := look(m)
				seen, complete = append(seen, as...), complete && ok
			}
			return seen, complete, err
		}
		looks = 0
		l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonCompleted, &zero)
		if _, err := d.List(l.Context(), h.Key.Scope); err != nil {
			l.Error(err)
		}
		if looks == 0 {
			l.Errorf("%s: the test missed nothing", name)
		}
		if p, found, err := lookupProcess(worker.PID); err != nil || !found || p.Start != worker.Start {
			l.Fatalf("%s: the leader was given up: %v", name, err)
		}
	}
	d.groupMembers = groupMembers
	l.mustRun(descendant.process)
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatal(err)
	}
	if !ended(l.T, descendant.process) {
		l.Error("Stop answered before the group ended")
	}
	l.wantReaped(worker)
}

func testNoZombie(l *lab) {
	d, zero := l.driver(), 0
	h := l.start(d, testKey("a"), "worker")
	worker := l.helper("worker")
	l.exit("worker", zero)
	l.waitEnded(worker.process)
	if _, found, err := lookupProcess(worker.PID); !found || err != nil {
		l.Fatalf("the test needs a zombie: %v", err)
	}
	eventually(l.T, "the leader is waited for", func() bool {
		l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonCompleted, &zero) // also before
		_, found, err := lookupProcess(worker.PID)
		return !found && err == nil
	})
	l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonCompleted, &zero) // and after
}

// Loom does not probe a resource again that has exited. It takes inventories.
func testLateReap(l *lab) {
	d, seven := l.driver(), 7
	h := l.start(d, testKey("a"), "family")
	worker, descendant := l.helper("worker"), l.helper("descendant")
	l.exit("worker", seven)
	l.waitEnded(worker.process)
	l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, &seven)
	list := func() {
		l.Helper()
		if list, err := d.List(l.Context(), h.Key.Scope); err != nil || len(list) != 1 {
			l.Errorf("List = %v, %v", list, err)
		}
	}
	list()
	if _, found, err := lookupProcess(worker.PID); !found || err != nil {
		l.Errorf("the leader was given up while a member runs: %v", err)
	}
	l.exit("descendant", 0)
	l.waitEnded(descendant.process)
	eventually(l.T, "the leader is waited for", func() bool {
		list()
		_, found, err := lookupProcess(worker.PID)
		return !found && err == nil
	})
	l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, &seven)
}

// A controller that keeps an ended leader ends without waiting for the group.
// The next one knows the group by the members on record.
func testControllerEnds(l *lab) {
	l.exit("worker", 7)
	cmd := l.controller("family", "leaving")
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			l.Fatalf("the controller failed: %v", err)
		}
	case <-time.After(20 * time.Second):
		_ = cmd.Process.Kill()
		l.Fatal("the controller hangs")
	}
	h, seven := l.reached(), 7
	descendant := l.helper("descendant")
	l.mustRun(descendant.process)
	d := l.driver()
	l.wantAlive(d, h, loom.ResourceExited, loom.ResourceReasonFailed, &seven)
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatal(err)
	}
	if !ended(l.T, descendant.process) {
		l.Error("Stop answered before the group ended")
	}
}

func (l *lab) wantReaped(leader registered) {
	l.Helper()
	if p, found, err := lookupProcess(leader.PID); err != nil || found && p.Start == leader.Start {
		l.Errorf("the leader was not waited for: %+v, %v", p, err)
	}
}
