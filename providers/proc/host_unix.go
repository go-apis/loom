//go:build linux || darwin

package proc

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

// ownSession has a process lead a new session, and so a new process group. A
// session leader cannot move to another group, and the controller's terminal
// does not signal it.
func ownSession() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setsid: true} }

func ownedByUser(info fs.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && int(stat.Uid) == os.Geteuid()
}

func signalGroup(group int, sig syscall.Signal) error {
	if group <= 1 {
		return errIdentity
	}
	if err := syscall.Kill(-group, sig); !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

// groupEmpty reports whether nothing in the group runs. The kernel's own
// answer counts for more than an empty list, which can lack processes that are
// hidden from this user.
func groupEmpty(group int) (bool, error) {
	if group <= 1 {
		return false, errIdentity
	}
	if err := syscall.Kill(-group, 0); errors.Is(err, syscall.ESRCH) {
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
