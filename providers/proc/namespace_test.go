//go:build linux || darwin

package proc

import (
	"errors"
	"strings"
	"testing"

	"github.com/go-apis/loom"
)

// A replaced container leaves its records on a volume. The next one shares the
// boot, and not the PID namespace.
func TestAProcessOfAnotherNamespaceCanBeSettled(t *testing.T) {
	run := func(name string, test func(*lab)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			test(newLab(t, helperLifetime))
		})
	}
	run("settled on proof", testSettleNamespace)
	run("refused for a process that Stop settles", testSettleOwn)
	run("refused while it is being started", testSettleStarting)
}

const operatorProof = "the container that ran it was removed"

// elsewhere is the driver of another container on the same host.
func (l *lab) elsewhere() *Driver {
	d := l.driver()
	d.host.Space = "pid:[other]"
	return d
}

func testSettleNamespace(l *lab) {
	key := testKey("a")
	h := l.start(l.driver(), key, "worker")
	worker := l.helper("worker")

	d := l.elsewhere()
	unsettled := func() {
		l.Helper()
		if status, err := d.Alive(l.Context(), h); !errors.Is(err, errUnverified) {
			l.Errorf("Alive = %+v, %v; want %v", status, err, errUnverified)
		}
		if err := d.Stop(l.Context(), h); !errors.Is(err, errUnverified) {
			l.Errorf("Stop = %v, want %v", err, errUnverified)
		}
	}
	unsettled()
	if err := d.Abandon(key.Name); err == nil {
		l.Error("Abandon forgot a recorded process")
	}
	for _, proof := range []string{"", " \n"} {
		if err := d.AbandonProcess(key.Name, proof); err == nil {
			l.Errorf("settled on the proof %q", proof)
		}
	}
	if err := d.AbandonProcess("another", operatorProof); !errors.Is(err, errNoRecord) {
		l.Errorf("AbandonProcess of an unknown resource = %v", err)
	}
	unsettled()

	if err := d.AbandonProcess(key.Name, operatorProof); err != nil {
		l.Fatal(err)
	}
	l.mustRun(worker.process) // the driver signals nothing
	l.wantAlive(d, h, loom.ResourceGone, loom.ResourceReasonMissing, nil)
	if err := d.Stop(l.Context(), h); err != nil {
		l.Errorf("Stop = %v", err)
	}
	if _, ok, err := d.Find(l.Context(), key); ok || err != nil {
		l.Errorf("Find = %v, %v", ok, err)
	}
	if list, err := d.List(l.Context(), key.Scope); err != nil || len(list) != 0 {
		l.Errorf("List = %v, %v", list, err)
	}
	l.refuseStart(d, key) // for good
	if rec, err := d.read(key.OwnerDigest + settledSuffix); err != nil || rec.Proof != operatorProof {
		l.Errorf("the proof is not on record: %+v, %v", rec, err)
	}
}

func testSettleOwn(l *lab) {
	starter, key := l.driver(), testKey("a")
	h := l.start(starter, key, "worker")
	worker := l.helper("worker")
	refuse := func(what string, d *Driver) {
		l.Helper()
		if err := d.AbandonProcess(key.Name, operatorProof); err == nil || !strings.Contains(err.Error(), "Stop") {
			l.Errorf("%s: AbandonProcess = %v, want a reference to Stop", what, err)
		}
		l.mustRun(worker.process)
		l.wantAlive(starter, h, loom.ResourceRunning, "", nil)
	}
	refuse("its own controller", starter)
	refuse("the next controller", l.driver())
	restarted := l.elsewhere()
	restarted.host.Boot = "later"
	refuse("after a restart of the host", restarted)

	if err := restarted.Stop(l.Context(), h); err != nil { // that is the way there
		l.Errorf("Stop after a restart of the host = %v", err)
	}
}

func testSettleStarting(l *lab) {
	d, key := l.driver(), testKey("a")
	refuse := func(when string) {
		l.Helper()
		if err := d.AbandonProcess(key.Name, operatorProof); err == nil {
			l.Errorf("settled %s", when)
		}
	}
	d.afterReserve = func() {
		refuse("before the spawn")
		// Not even if the record claims a process of another namespace.
		reserved, err := d.read(key.OwnerDigest + activeSuffix)
		if err != nil {
			l.Error(err)
			return
		}
		l.forge(d, key, func(rec *record) {
			rec.Host.Space = "pid:[other]"
			rec.Process = &identity{Boot: rec.Host.Boot, Space: rec.Host.Space, PID: 2, Group: 2, Start: "1"}
		})
		refuse("by the record alone")
		if err := d.save(reserved); err != nil {
			l.Error(err)
		}
	}
	d.afterSpawn = func() { refuse("before the process is recorded") }
	h := l.start(d, key, "worker")
	l.helper("worker")
	l.wantAlive(d, h, loom.ResourceRunning, "", nil)

	// A lost start has no process on record. That is for Abandon.
	l.forge(d, testKey("a"), func(rec *record) { rec.Process, rec.Members = nil, nil })
	if err := l.elsewhere().AbandonProcess(key.Name, operatorProof); !errors.Is(err, ErrUnresolved) {
		l.Errorf("AbandonProcess without a process = %v, want %v", err, ErrUnresolved)
	}
}
