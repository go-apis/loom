package loom

import "golang.org/x/sys/unix"

// moveTimerFile renames a file of any kind, and fails if there is one at to.
func moveTimerFile(from, to string) error {
	return unix.Renameat2(unix.AT_FDCWD, from, unix.AT_FDCWD, to, unix.RENAME_NOREPLACE)
}
