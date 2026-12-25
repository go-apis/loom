//go:build linux || darwin

package proc

import (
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

// killGroup has the kernel signal a whole group, or with signal 0 only answer
// whether it could. For a group in which nothing runs, but a zombie is left
// that nobody waited for, the answers differ: Linux says nil, macOS EPERM.
// macOS can say EPERM for a process that is still ending, too. Once the last
// zombie is waited for, both say ESRCH. So ESRCH proves that a group is empty,
// and neither nil nor EPERM tells whether something in it runs.
func killGroup(group int, sig syscall.Signal) error { return syscall.Kill(-group, sig) }
