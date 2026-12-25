//go:build !darwin && !dragonfly && !freebsd && !linux && !netbsd && !openbsd

package loom

import "os"

func tryResourceFileLock(*os.File) error { return errResourceLockUnsupported }

func tryResourceFileShare(*os.File) error { return errResourceLockUnsupported }
