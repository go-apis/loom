//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package loom

import (
	"errors"
	"os"
)

func tryResourceFileLock(*os.File) error {
	return errors.New("loom: local resource controller locks are unavailable on this platform")
}
