//go:build linux || darwin

package proc

import (
	"context"
	"errors"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/go-apis/loom"
)

// macOS refuses to signal a group that is ending, or of which only zombies are
// left. These tests give that answer on every platform.
func TestSignalOfAnEndingGroup(t *testing.T) {
	run := func(name string, test func(*lab)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(newLab(t, helperLifetime))
		})
	}
	run("refused while it ends", testRefusedWhileEnding)
	run("refused while a member runs", testRefusedForGood)
	run("refused SIGTERM, then SIGKILL", testRefusedTerm)
	run("another error", testOtherSignalError)
	run("only zombies, this kernel", func(l *lab) { testOnlyZombies(l, killGroup) })
	run("only zombies, as macOS", func(l *lab) { testOnlyZombies(l, killAsMacOS) })
	run("a refusal is not an empty group", testRefusalIsNotEmpty)
}

// killAsMacOS signals a group, but refuses one of nothing but zombies.
func killAsMacOS(group int, sig syscall.Signal) error {
	members, _, err := groupMembers(group)
	if err != nil {
		return err
	}
	if len(members) > 0 && !slices.ContainsFunc(members, func(p process) bool { return !p.Ended }) {
		return syscall.EPERM
	}
	return killGroup(group, sig)
}

// signals has answer in place of the kernel, for this group only, and returns
// what was sent to it so far. Signal 0 sends nothing and is not in it.
func (l *lab) signals(d *Driver, group int, answer func(syscall.Signal) error) *[]syscall.Signal {
	sent := new([]syscall.Signal)
	d.killGroup = func(to int, sig syscall.Signal) error { // in the goroutine of Stop
		if to != group {
			l.Errorf("signal %d to group %d, not %d", sig, to, group)
			return syscall.EINVAL
		}
		if sig != 0 {
			*sent = append(*sent, sig)
		}
		return answer(sig)
	}
	return sent
}

// The process table still lists a member as running when the signal is refused.
func testRefusedWhileEnding(l *lab) {
	d := l.driver()
	d.grace = time.Minute // the group ends without SIGKILL
	h := l.start(d, testKey("a"), "worker")
	worker := l.helper("worker")
	sent := l.signals(d, worker.PID, func(sig syscall.Signal) error {
		if sig == 0 {
			return killAsMacOS(worker.PID, sig)
		}
		l.exit("worker", 0) // from here on it is ending
		return syscall.EPERM
	})
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatalf("Stop = %v, want nil once the group has ended", err)
	}
	if !ended(l.T, worker.process) {
		l.Error("Stop answered before the process ended")
	}
	if !slices.Equal(*sent, []syscall.Signal{syscall.SIGTERM}) {
		l.Errorf("sent %v, want one SIGTERM", *sent)
	}
	l.wantAlive(d, h, loom.ResourceGone, loom.ResourceReasonMissing, nil)
}

func testRefusedForGood(l *lab) {
	d, key := l.driver(), testKey("a")
	h := l.start(d, key, "worker")
	worker := l.helper("worker")
	ctx, cancel := context.WithCancel(l.Context())
	defer cancel()
	sent := l.signals(d, worker.PID, func(sig syscall.Signal) error {
		if sig == syscall.SIGKILL {
			cancel()
			time.Sleep(50 * time.Millisecond) // the next poll is due as well
		}
		return syscall.EPERM
	})
	err := d.Stop(ctx, h)
	for _, want := range []error{errStillRuns, context.Canceled, syscall.EPERM} {
		if !errors.Is(err, want) {
			l.Errorf("Stop = %v, want also %v", err, want)
		}
	}
	if !slices.Equal(*sent, []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL}) {
		l.Errorf("sent %v, want SIGTERM and SIGKILL", *sent)
	}
	l.mustRun(worker.process)
	l.wantAlive(d, h, loom.ResourceRunning, "", nil)
	if _, ok, err := l.driver().Find(l.Context(), key); !ok || err != nil {
		l.Errorf("Find = %v, %v; the record must not be settled", ok, err)
	}

	d.killGroup = killAsMacOS
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatalf("the repeated Stop = %v", err)
	}
	if !ended(l.T, worker.process) {
		l.Error("Stop answered before the process ended")
	}
}

func testRefusedTerm(l *lab) {
	d := l.driver()
	h := l.start(d, testKey("a"), "worker")
	worker := l.helper("worker")
	var killed time.Duration
	begin := time.Now()
	sent := l.signals(d, worker.PID, func(sig syscall.Signal) error {
		switch sig {
		case syscall.SIGTERM:
			return syscall.EPERM
		case syscall.SIGKILL:
			if killed == 0 {
				killed = time.Since(begin)
			}
		}
		return killAsMacOS(worker.PID, sig)
	})
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatal(err)
	}
	if !ended(l.T, worker.process) {
		l.Error("Stop answered before the process ended")
	}
	// SIGKILL is repeated until the process has ended.
	if s := slices.Compact(*sent); !slices.Equal(s, []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL}) {
		l.Errorf("sent %v, want SIGTERM, then SIGKILL", s)
	}
	if killed < d.grace {
		l.Errorf("SIGKILL after %v, before the grace period of %v", killed, d.grace)
	}
}

func testOtherSignalError(l *lab) {
	d := l.driver()
	d.grace = time.Minute
	h := l.start(d, testKey("a"), "worker")
	worker := l.helper("worker")
	sent := l.signals(d, worker.PID, func(syscall.Signal) error { return syscall.EINVAL })
	if err := d.Stop(l.Context(), h); !errors.Is(err, syscall.EINVAL) || errors.Is(err, errStillRuns) {
		l.Errorf("Stop = %v, want only %v", err, syscall.EINVAL)
	}
	if len(*sent) != 1 {
		l.Errorf("sent %v, want one signal", *sent)
	}
	l.mustRun(worker.process)
	l.wantAlive(d, h, loom.ResourceRunning, "", nil)
}

// The process has ended, and its parent does not wait for it. Another
// controller stops it.
func testOnlyZombies(l *lab, kill func(int, syscall.Signal) error) {
	parent := l.driver()
	h := l.start(parent, testKey("a"), "worker")
	worker := l.helper("worker")
	defer func() { _ = parent.children[h.Key.OwnerDigest].cmd.Wait() }()
	l.exit("worker", 0)
	l.waitEnded(worker.process)

	d := l.driver()
	var asked bool
	sent := l.signals(d, worker.PID, func(sig syscall.Signal) error {
		asked = true
		return kill(worker.PID, sig)
	})
	if err := d.Stop(l.Context(), h); err != nil {
		l.Errorf("Stop = %v, want nil", err)
	}
	if !asked || len(*sent) != 0 {
		l.Errorf("asked %v, sent %v; want only a question", asked, *sent)
	}
	if p, found, err := lookupProcess(worker.PID); err != nil || !found || !p.Ended {
		l.Errorf("%+v, %v, %v; the test needs a zombie", p, found, err)
	}
	l.wantAlive(d, h, loom.ResourceGone, loom.ResourceReasonMissing, nil)
}

func testRefusalIsNotEmpty(l *lab) {
	d := l.driver()
	h := l.start(d, testKey("a"), "worker")
	worker := l.helper("worker")
	refuse := func(int, syscall.Signal) error { return syscall.EPERM }
	notEmpty := func(when string) {
		l.Helper()
		if empty, err := d.groupEmpty(worker.PID); empty || err != nil {
			l.Errorf("%s: groupEmpty = %v, %v; want false", when, empty, err)
		}
	}
	d.killGroup = refuse
	notEmpty("a member runs")
	d.killGroup = killGroup
	if err := d.Stop(l.Context(), h); err != nil {
		l.Fatal(err)
	}
	d.killGroup = refuse
	notEmpty("no member is listed") // it can be hidden from this user
}
