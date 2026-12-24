//go:build !linux && !darwin

package proc

import (
	"errors"
	"io/fs"
	"syscall"
)

var errPlatform = errors.New("processes are supported on Linux and macOS only")

// New fails on the first of these, so none of the others is reached.
func currentHost() (host, error)               { return host{}, errPlatform }
func lookupProcess(int) (process, bool, error) { return process{}, false, errPlatform }
func groupMembers(int) ([]process, error)      { return nil, errPlatform }
func groupEmpty(int) (bool, error)             { return false, errPlatform }
func signalGroup(int, syscall.Signal) error    { return errPlatform }
func ownSession() *syscall.SysProcAttr         { return nil }
func ownedByUser(fs.FileInfo) bool             { return false }
