//go:build !linux && !darwin

package proc

import (
	"errors"
	"io/fs"
	"syscall"
)

const zombiesTakeSignals = false

var errPlatform = errors.New("processes are supported on Linux and macOS only")

// New fails on the first of these, so none of the others is reached.
func currentHost() (host, error)                { return host{}, errPlatform }
func lookupProcess(int) (process, bool, error)  { return process{}, false, errPlatform }
func groupMembers(int) ([]process, bool, error) { return nil, false, errPlatform }
func peekExit(int) (*exit, error)               { return nil, errPlatform }
func killGroup(int, syscall.Signal) error       { return errPlatform }
func ownSession() *syscall.SysProcAttr          { return nil }
func ownedByUser(fs.FileInfo) bool              { return false }
