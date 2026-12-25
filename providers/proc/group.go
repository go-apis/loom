package proc

import (
	"errors"
	"fmt"
	"slices"
	"syscall"
)

// host tells apart what a PID means: which boot, and which PID namespace.
type host struct {
	Boot  string `json:"boot"`
	Space string `json:"space,omitempty"`
}

// process is one entry of the host's process table.
type process struct {
	PID, Group int
	Start      string // when it was created, as the kernel keeps it
	Ended      bool   // a zombie, with no thread left
}

// groupState is what is left of a resource.
type groupState struct {
	running bool // the leader runs
	leader  bool // the leader is in the process table
	empty   bool // confirmed: nothing of the group runs, the leader included
}

// observe finds out what is left of a recorded group, or answers an error if
// it cannot tell the group from another. What it relies on: neither Linux nor
// macOS gives a new process a PID that is still the ID of a group, or the PID
// of a zombie. So
//
//   - while the leader is there, the group is the resource's. A leader that is
//     a child of this driver stays there after it has ended, until the driver
//     waits for it. It does so only once the group is confirmed to be empty;
//   - if its PID belongs to another process, the group had become empty;
//   - if its PID is free, the group is the resource's as long as a member is
//     in it that was in it before. If it has only unknown members, it can be
//     what the resource left or a new group, and that is not decided here.
//
// It records the members it verified, and the exit of a leader that is a child
// of this driver. The caller holds d.mu until it has used the answer.
func (d *Driver) observe(rec *record) (groupState, error) {
	none, gone := groupState{}, groupState{empty: true}
	p, owner := rec.Process, rec.Key.OwnerDigest
	if p.Boot != d.host.Boot {
		return gone, nil
	}
	if p.Space != d.host.Space {
		return none, errUnverified
	}
	// Members can end between two looks at the process table.
	var left groupState
	var verified bool
	for range 3 {
		members, _, err := d.groupMembers(p.Group)
		if err != nil {
			return none, err
		}
		// Looked up after the members: what holds the group's ID now held it
		// while they were read.
		leader, found, err := lookupProcess(p.PID)
		if err != nil {
			return none, err
		}
		if err := d.recordExit(rec); err != nil {
			return none, err
		}
		if found && leader.Start != p.Start {
			return gone, nil
		}
		if found && !leader.Ended && leader.Group != p.Group {
			return none, errIdentity
		}
		verified = found
		if !found {
			if verified, err = holdsGroup(rec, members); err != nil {
				return none, err
			}
		}
		if verified {
			if err := d.recordMembers(rec, members); err != nil {
				return none, err
			}
		}
		left = groupState{running: found && !leader.Ended, leader: found}
		if anyRuns(members) {
			if verified {
				return left, nil
			}
			continue
		}
		if left.running {
			continue // it is a member, and was missed
		}
		// Nothing that runs was seen. A member forked meanwhile could have
		// been missed.
		empty, reaped, err := d.confirmEmpty(owner, p.Group)
		if err != nil {
			return none, err
		}
		if empty {
			left.empty = true
			return left, nil
		}
		if reaped {
			verified = false // the leader does not hold the PID any more
		}
	}
	if verified {
		return left, nil // not confirmed to be empty, but it is the group
	}
	return none, errUnverified
}

func anyRuns(members []process) bool {
	return slices.ContainsFunc(members, func(m process) bool { return !m.Ended })
}

// signalGroup is not refused for a group that is empty by now.
func (d *Driver) signalGroup(group int, sig syscall.Signal) error {
	if group <= 1 {
		return errIdentity
	}
	if err := d.killGroup(group, sig); !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

// groupEmpty reports whether it is certain that nothing in the group runs. The
// kernel's own answer counts for more than an empty list, which can lack
// processes that are hidden from this user. Only ESRCH proves an empty group.
// For a group of nothing but zombies the answer is nil on Linux and EPERM on
// macOS (see killGroup), and both are also what a group that runs can get. Then
// the process table decides: it must list members, and all of them as zombies.
//
// One look at the table can miss a member that forks a successor and ends
// while the table is read. On Linux such a member was listed, and then either
// it is gone when it is looked up, or it is a zombie that was not one at the
// look before. So a look counts only if there is neither. macOS does not show
// what ended meanwhile, but its answer to the signal tells that something runs.
func (d *Driver) groupEmpty(group int) (bool, error) {
	if group <= 1 {
		return false, errIdentity
	}
	var before []process
	for look := range 5 {
		err := d.killGroup(group, 0)
		if errors.Is(err, syscall.ESRCH) {
			return true, nil
		}
		if err == nil && !zombiesTakeSignals {
			return false, nil
		}
		members, complete, err := d.groupMembers(group)
		if err != nil {
			return false, err
		}
		if anyRuns(members) {
			return false, nil
		}
		known := !slices.ContainsFunc(members, func(m process) bool { return !slices.Contains(before, m) })
		if look > 0 && complete && known && len(members) > 0 {
			return true, nil
		}
		before = members
	}
	return false, nil
}

// confirmEmpty is groupEmpty for the group of a recorded process. Once that is
// confirmed, and not before, it waits for a leader that is a child of this
// driver. That gives up the leader's PID, and with it the proof of what the
// group is; reaped reports that it did. Without the leader's zombie the kernel
// can tell of members that the process table hides, so it is asked again.
func (d *Driver) confirmEmpty(owner string, group int) (empty, reaped bool, err error) {
	empty, err = d.groupEmpty(group)
	c := d.children[owner]
	if err != nil || !empty || c == nil || c.waited {
		return empty, false, err
	}
	if c.exit == nil {
		return false, false, nil // it cannot be waited for yet, for example if it is traced
	}
	_ = c.cmd.Wait() // does not block: the process has ended. An exit code other than 0 is an error too
	c.waited = true
	empty, err = d.groupEmpty(group)
	return empty, true, err
}

// reapEnded waits for the leaders whose exit is known and whose group has
// become empty since. Loom does not probe a resource again that has exited, so
// without this a leader that others outlived would stay a zombie until Stop.
func (d *Driver) reapEnded() {
	for owner, c := range d.children {
		if c.exit != nil && !c.waited {
			// On an error it stays, for the next time.
			_, _, _ = d.confirmEmpty(owner, c.cmd.Process.Pid)
		}
	}
}

// holdsGroup reports whether a member recorded before was in the group while
// members were read, and still is.
func holdsGroup(rec *record, members []process) (bool, error) {
	for _, m := range members {
		if !slices.Contains(rec.Members, member{m.PID, m.Start}) {
			continue
		}
		now, found, err := lookupProcess(m.PID)
		if err != nil {
			return false, err
		}
		if found && now.Start == m.Start && now.Group == m.Group {
			return true, nil
		}
	}
	return false, nil
}

func (d *Driver) recordMembers(rec *record, members []process) error {
	known := make([]member, 0, len(members))
	for _, m := range members {
		known = append(known, member{m.PID, m.Start})
	}
	slices.SortFunc(known, func(a, b member) int { return a.PID - b.PID })
	if len(known) == 0 || slices.Equal(known, rec.Members) {
		return nil
	}
	rec.Members = known
	return d.save(rec)
}

// recordExit learns how the leader ended, if it is a child of this driver and
// has ended. Only its parent can. It does not wait for the leader, which stays
// in the process table and holds its PID, see confirmEmpty.
func (d *Driver) recordExit(rec *record) error {
	c := d.children[rec.Key.OwnerDigest]
	if c == nil {
		return nil
	}
	if c.exit == nil && !c.waited {
		e, err := peekExit(c.cmd.Process.Pid)
		if errors.Is(err, syscall.ECHILD) {
			c.waited = true // something else in this program waited for it
		} else if err != nil {
			return fmt.Errorf("proc: learning how the process ended: %w", err)
		}
		c.exit = e
	}
	if c.exit == nil || rec.Exit != nil {
		return nil
	}
	rec.Exit = c.exit
	return d.save(rec)
}

// What waitid answers in si_code, on Linux and macOS alike.
const (
	childExited = 1 // CLD_EXITED
	childKilled = 2 // CLD_KILLED
	childDumped = 3 // CLD_DUMPED
)

// exitOf is nil unless the process has ended. macOS also answers for one that
// was only stopped, whatever it was asked.
func exitOf(code, status int32) *exit {
	switch code {
	case childExited:
		value := int(status & 0xff) // macOS keeps more of it than wait does
		return &exit{Code: &value}
	case childKilled, childDumped:
		return &exit{Signal: true}
	}
	return nil
}
