package proc

import (
	"errors"
	"os/exec"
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
	live    int  // members that run, the leader included
}

// observe finds out what is left of a recorded group, or answers an error if
// it cannot tell the group from another. What it relies on: neither Linux nor
// macOS gives a new process a PID that is still the ID of a group. So
//
//   - while the leader is there, the group is the resource's;
//   - if its PID belongs to another process, the group had become empty;
//   - if its PID is free, the group is the resource's as long as a member is
//     in it that was in it before. If it has only unknown members, it can be
//     what the resource left or a new group, and that is not decided here.
//
// It records the members it verified, and the exit of a leader that is a child
// of this driver. The caller holds d.mu until it has used the answer.
func (d *Driver) observe(rec *record) (groupState, error) {
	var none groupState
	p := rec.Process
	if p.Boot != d.host.Boot {
		return none, nil
	}
	if p.Space != d.host.Space {
		return none, errUnverified
	}
	// Members can end between two looks at the process table.
	for range 3 {
		members, err := groupMembers(p.Group)
		if err != nil {
			return none, err
		}
		// Looked up after the members: what holds the group's ID now held it
		// while they were read.
		leader, found, err := lookupProcess(p.PID)
		if err != nil {
			return none, err
		}
		if found && leader.Start != p.Start {
			return none, nil
		}
		if found && !leader.Ended && leader.Group != p.Group {
			return none, errIdentity
		}
		var live int
		for _, m := range members {
			if !m.Ended {
				live++
			}
		}
		verified := found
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
		if found && leader.Ended {
			if err := d.recordExit(rec); err != nil {
				return none, err
			}
		}
		if live > 0 {
			if verified {
				return groupState{running: found && !leader.Ended, leader: found, live: live}, nil
			}
			continue
		}
		if found && !leader.Ended {
			continue // it is a member, and was missed
		}
		// Nothing that runs was seen. A member forked meanwhile could have
		// been missed.
		empty, err := d.groupEmpty(p.Group)
		if err != nil {
			return none, err
		}
		if empty {
			return groupState{leader: found}, nil
		}
	}
	return none, errUnverified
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

// groupEmpty reports whether nothing in the group runs. The kernel's own
// answer counts for more than an empty list, which can lack processes that are
// hidden from this user. Only ESRCH is such an answer. For a group of nothing
// but zombies it is nil on Linux and EPERM on macOS (see killGroup), and both
// are also what a group that runs can get. Then the process table decides: the
// group has ended if it lists members, and all of them as zombies.
func (d *Driver) groupEmpty(group int) (bool, error) {
	if group <= 1 {
		return false, errIdentity
	}
	if err := d.killGroup(group, 0); errors.Is(err, syscall.ESRCH) {
		return true, nil
	}
	members, err := groupMembers(group)
	if err != nil {
		return false, err
	}
	for _, m := range members {
		if !m.Ended {
			return false, nil
		}
	}
	return len(members) > 0, nil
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

// recordExit waits for a leader that has ended, if it is a child of this
// driver. Only its parent learns how it ended.
func (d *Driver) recordExit(rec *record) error {
	c := d.children[rec.Key.OwnerDigest]
	if c == nil || rec.Exit != nil {
		return nil
	}
	if !c.waited {
		c.waited, c.exit = true, waitExit(c.cmd)
	}
	if c.exit == nil {
		return nil
	}
	rec.Exit = c.exit
	return d.save(rec)
}

// waitExit does not block: the process has ended.
func waitExit(cmd *exec.Cmd) *exit {
	_ = cmd.Wait() // an exit code other than 0 is an error too
	switch state := cmd.ProcessState; {
	case state == nil:
		return nil // something else in this program waited for it
	case state.Exited():
		code := state.ExitCode()
		return &exit{Code: &code}
	}
	return &exit{Signal: true}
}
