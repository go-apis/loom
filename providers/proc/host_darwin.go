package proc

import (
	"errors"
	"fmt"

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

func groupMembers(group int) ([]process, error) { return processes("kern.proc.pgrp", group) }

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
