package proc

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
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

// Linux signals a zombie without an error.
const zombiesTakeSignals = true

// groupMembers lists a group. complete is false if any process of the host
// ended between its listing and its lookup: it can have been a member, and can
// have forked another one that is not listed. On a busy host processes end all
// the time, so only a few are listed at once, and looked up before the next.
func groupMembers(group int) (members []process, complete bool, err error) {
	dir, err := os.Open("/proc")
	if err != nil {
		return nil, false, err
	}
	defer dir.Close()
	complete = true
	var names []string
	buf := make([]byte, 128) // an entry takes up to about 48 bytes
	for {
		n, err := unix.ReadDirent(int(dir.Fd()), buf)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return nil, false, fmt.Errorf("proc: listing processes: %w", err)
		}
		if n == 0 {
			return members, complete, nil
		}
		_, _, names = unix.ParseDirent(buf[:n], -1, names[:0])
		for _, name := range names {
			pid, err := strconv.Atoi(name)
			if err != nil {
				continue
			}
			p, found, err := lookupProcess(pid)
			if err != nil {
				return nil, false, err
			}
			complete = complete && found
			if found && p.Group == group {
				members = append(members, p)
			}
		}
	}
}

// peekExit answers how a child ended, or nil if it has not. It neither blocks
// nor waits for the child, which keeps its PID. ECHILD: there is none.
func peekExit(pid int) (*exit, error) {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT|unix.WNOHANG, nil)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return nil, err
		}
		break
	}
	// After three numbers, and aligned as a pointer: si_pid, si_uid, si_status.
	child := (*[3]int32)(unsafe.Add(unsafe.Pointer(&info), 8+unsafe.Sizeof(uintptr(0))))
	if int(child[0]) != pid {
		return nil, nil // the kernel left it 0: the child has not ended
	}
	return exitOf(info.Code, child[2]), nil
}
