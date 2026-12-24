//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package loom

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func tryResourceFileLock(file *os.File) error {
	for {
		err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, syscall.EINTR):
			continue
		case errors.Is(err, syscall.EWOULDBLOCK):
			return errResourceControllerBusy
		default:
			return fmt.Errorf("loom: locking the local resource controller: %w", err)
		}
	}
}
