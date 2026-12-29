package loom

import "golang.org/x/sys/unix"

// moveTimerFile renames a file of any kind, and fails if there is one at to.
func moveTimerFile(from, to string) error { return unix.RenamexNp(from, to, unix.RENAME_EXCL) }
