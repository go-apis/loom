package proc

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"syscall"
)

func currentHost() (host, error) {
	boot, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return host{}, err
	}
	space, err := os.Readlink("/proc/self/ns/pid")
	if err != nil {
		return host{}, err
	}
	h := host{Boot: strings.TrimSpace(string(boot)), Space: space}
	if h.Boot == "" {
		return host{}, errors.New("the kernel names no boot")
	}
	return h, nil
}

func lookupProcess(pid int) (process, bool, error) {
	raw, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
		return process{}, false, nil
	}
	if err != nil {
		return process{}, false, err
	}
	p, err := parseStat(string(raw))
	if err == nil && p.PID != pid {
		err = errIdentity
	}
	return p, err == nil, err
}

// parseStat reads /proc/<pid>/stat, see proc_pid_stat(5). The start time is in
// clock ticks since the boot.
func parseStat(text string) (process, error) {
	invalid := errors.New("proc: unexpected process status")
	// The command's name is in parentheses, and can hold any character.
	head, _, ok := strings.Cut(text, " (")
	end := strings.LastIndexByte(text, ')')
	if !ok || end < 0 {
		return process{}, invalid
	}
	fields := strings.Fields(text[end+1:]) // from field 3 on
	if len(fields) < 20 {
		return process{}, invalid
	}
	pid, err1 := strconv.Atoi(head)
	group, err2 := strconv.Atoi(fields[2])
	threads, err3 := strconv.Atoi(fields[17])
	if _, err4 := strconv.ParseUint(fields[19], 10, 64); errors.Join(err1, err2, err3, err4) != nil {
		return process{}, invalid
	}
	// The first thread of a process can end before the others.
	ended := (fields[0] == "Z" || fields[0] == "X") && threads <= 1
	return process{PID: pid, Group: group, Start: fields[19], Ended: ended}, nil
}

func groupMembers(group int) ([]process, error) {
	dir, err := os.Open("/proc")
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil, fmt.Errorf("proc: listing processes: %w", err)
	}
	var members []process
	for _, name := range names {
		pid, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		p, found, err := lookupProcess(pid)
		if err != nil {
			return nil, err
		}
		if found && p.Group == group {
			members = append(members, p)
		}
	}
	return members, nil
}
