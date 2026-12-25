package proc

import (
	"errors"
	"fmt"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

const zombie = 5 // SZOMB in <sys/proc.h>

func currentHost() (host, error) {
	boot, err := unix.Sysctl("kern.bootsessionuuid")
	if err == nil && boot == "" {
		err = errors.New("the kernel names no boot")
	}
	return host{Boot: boot}, err
}

func lookupProcess(pid int) (process, bool, error) {
	found, err := processes("kern.proc.pid", pid)
	if err != nil || len(found) == 0 {
		return process{}, false, err
	}
	if len(found) != 1 || found[0].PID != pid {
		return process{}, false, errIdentity
	}
	return found[0], true, nil
}

// macOS refuses to signal a group of nothing but zombies.
const zombiesTakeSignals = false

// groupMembers lists a group. What ended while it was listed is not known, so
// complete says nothing here. See groupEmpty.
func groupMembers(group int) (members []process, complete bool, err error) {
	members, err = processes("kern.proc.pgrp", group)
	return members, err == nil, err
}

// siginfo is siginfo_t of <sys/signal.h>, 104 bytes.
type siginfo struct {
	Signo, Errno, Code, PID int32
	UID                     uint32
	Status                  int32
	_                       [10]uint64
}

// peekExit answers how a child ended, or nil if it has not. It neither blocks
// nor waits for the child, which keeps its PID. ECHILD: there is none.
func peekExit(pid int) (*exit, error) {
	const byPID = 1  // P_PID of <sys/wait.h>
	var info siginfo // the kernel leaves it as it is if the child has not ended
	for {
		_, _, errno := syscall.Syscall6(syscall.SYS_WAITID, byPID, uintptr(pid), uintptr(unsafe.Pointer(&info)),
			syscall.WEXITED|syscall.WNOWAIT|syscall.WNOHANG, 0, 0)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return nil, errno
		}
		break
	}
	if int(info.PID) != pid {
		return nil, nil
	}
	return exitOf(info.Code, info.Status), nil
}

func processes(query string, id int) ([]process, error) {
	entries, err := unix.SysctlKinfoProcSlice(query, id)
	if err != nil {
		return nil, fmt.Errorf("proc: listing processes: %w", err)
	}
	var found []process
	for _, e := range entries {
		start := e.Proc.P_starttime
		found = append(found, process{
			PID: int(e.Proc.P_pid), Group: int(e.Eproc.Pgid),
			Start: fmt.Sprintf("%d.%06d", start.Sec, start.Usec),
			Ended: e.Proc.P_stat == zombie,
		})
	}
	return found, nil
}
