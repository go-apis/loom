//go:build !windows && !illumos

package loom

import "os"

// lockTimerFile locks the file of a timer's claim until it is closed. It
// answers errResourceControllerBusy if somebody else has it.
func lockTimerFile(file *os.File) error { return tryResourceFileLock(file) }
