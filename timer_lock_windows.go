package loom

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

// lockTimerFile locks the file of a timer's claim until it is closed. It
// answers errResourceControllerBusy if somebody else has it. Nobody else can
// read what is locked here, so that is a byte far behind the content.
func lockTimerFile(file *os.File) error {
	err := windows.LockFileEx(windows.Handle(file.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0, &windows.Overlapped{OffsetHigh: 1})
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_IO_PENDING) {
		return errResourceControllerBusy
	}
	if err != nil {
		return fmt.Errorf("loom: locking a timer claim: %w", err)
	}
	return nil
}
