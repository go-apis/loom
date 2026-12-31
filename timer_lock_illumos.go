package loom

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// lockTimerFile locks the file of a timer's claim until it is closed. It
// answers errResourceControllerBusy if somebody else has it.
func lockTimerFile(file *os.File) error {
	for {
		err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, unix.EINTR):
			continue
		case errors.Is(err, unix.EWOULDBLOCK):
			return errResourceControllerBusy
		default:
			return fmt.Errorf("loom: locking a timer claim: %w", err)
		}
	}
}
