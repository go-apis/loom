//go:build !linux && !darwin

package loom

import "errors"

// moveTimerFile would rename a file of any kind unless there is one at to.
func moveTimerFile(from, to string) error { return errors.ErrUnsupported }
