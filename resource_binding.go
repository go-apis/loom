package loom

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/resourceid"
)

var (
	errResourceUnbound              = errors.New("loom: resource installation has not been provisioned")
	errResourceInstallationMismatch = errors.New("loom: stored resource installation differs from Config.ResourceInstallationID")
	errResourceHostMismatch         = errors.New("loom: stored resource host differs from Config.ResourceHostID")
	errResourceControllerBusy       = errors.New("loom: another local resource controller, or an operator's action, holds the installation and service lock")
	errResourceControllerElsewhere  = errors.New("loom: another process holds the controller lock in Config.ResourceStateDir, so nothing was changed: stop the service first, or run this inside it")
	errResourceLockUnsupported      = errors.New("loom: local resource controller locks are unavailable on this platform")
)

// localResources reports that this controller has work tied to its host. A
// local driver no resource names counts only if the store holds attempts of
// it, or registering one would cost a service its hand-over.
func (c *Client) localResources() bool {
	left := c.resourcesLeft.Load()
	for name, driver := range c.resourceDrivers {
		if driver.Local() && (c.declaresResourceDriver(name) || left != nil && (*left)[name] > 0) {
			return true
		}
	}
	return false
}

// checkResourceBinding compares the provisioned values before the controller
// can use the inventory. A zero installation represents an unprovisioned
// store. A stored host continues to restrict access after a driver change.
func (c *Client) checkResourceBinding(installation uuid.UUID, host string) error {
	switch {
	case len(c.resourceDrivers) == 0:
		return nil
	case installation == uuid.Nil:
		return errResourceUnbound
	case installation != c.resourceInstallationID:
		return errResourceInstallationMismatch
	case host != c.resourceHostID:
		return errResourceHostMismatch
	default:
		return nil
	}
}

func (c *Client) lockLocalResources() (*resourceLock, error) {
	if !c.localResources() {
		return nil, nil
	}
	if c.gen.handover() {
		return nil, errors.New("loom: local resource drivers require generation handover to be disabled")
	}
	if c.pool != nil && strings.TrimSpace(c.resourceHostID) == "" {
		return nil, errors.New("loom: local resource drivers on PostgreSQL require Config.ResourceHostID")
	}
	if !filepath.IsAbs(c.resourceStateDir) {
		return nil, errors.New("loom: local resource drivers require an absolute Config.ResourceStateDir")
	}
	return c.takeResourceLock(false)
}

func (c *Client) resourceLockPath() string {
	name := resourceid.Digest("controller", c.resourceInstallationID.String(), c.reg.Service) + ".lock"
	return filepath.Join(c.resourceStateDir, name)
}

// resourceLock is the controller lock of one installation and service, held
// by this process until each of its holders has closed it.
type resourceLock struct {
	file    *os.File
	holders int
}

// resourceLocks are those this process holds. The kernel tells open files
// apart, not processes, so without them an operator's action inside a service
// could not tell the service's own lock from another process's.
var resourceLocks struct {
	sync.Mutex
	held []*resourceLock
}

// ownResourceLock finds this process's lock on a file. The caller holds the
// mutex.
func ownResourceLock(file *os.File) (*resourceLock, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("loom: reading local resource controller lock: %w", err)
	}
	for _, l := range resourceLocks.held {
		if held, err := l.file.Stat(); err == nil && os.SameFile(held, info) {
			return l, nil
		}
	}
	return nil, nil
}

// takeResourceLock takes the lock, or with join shares the one this process
// has already.
func (c *Client) takeResourceLock(join bool) (*resourceLock, error) {
	if err := os.MkdirAll(c.resourceStateDir, 0700); err != nil {
		return nil, fmt.Errorf("loom: creating local resource state directory: %w", err)
	}
	file, err := os.OpenFile(c.resourceLockPath(), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("loom: opening local resource controller lock: %w", err)
	}
	try := func() (*resourceLock, error) {
		resourceLocks.Lock()
		defer resourceLocks.Unlock()
		own, err := ownResourceLock(file)
		switch {
		case err != nil:
			return nil, err
		case own != nil && !join:
			return nil, errResourceControllerBusy
		case own != nil:
			own.holders++
			return own, nil
		}
		if err := tryResourceFileLock(file); err != nil {
			return nil, err
		}
		own = &resourceLock{file: file, holders: 1}
		resourceLocks.held = append(resourceLocks.held, own)
		return own, nil
	}
	lock, err := try()
	// ResourceControllerElsewhere has the lock for a moment when it asks.
	for n := 0; n < 5 && errors.Is(err, errResourceControllerBusy); n++ {
		time.Sleep(10 * time.Millisecond)
		lock, err = try()
	}
	if err != nil || lock.file != file {
		_ = file.Close()
	}
	return lock, err
}

// Close gives up one holder's part. Closing the file releases the kernel's
// lock. The file itself is kept so every contender opens the same inode,
// including across controller restarts.
func (l *resourceLock) Close() error {
	resourceLocks.Lock()
	defer resourceLocks.Unlock()
	if l.holders--; l.holders > 0 {
		return nil
	}
	resourceLocks.held = slices.DeleteFunc(resourceLocks.held, func(held *resourceLock) bool { return held == l })
	return l.file.Close()
}

// hasOperatorLock reports that a controller of this store can be told by its
// lock. PostgreSQL is made for an operator beside a running service.
func (c *Client) hasOperatorLock() bool {
	return c.pool == nil && len(c.resourceDrivers) > 0 && filepath.IsAbs(c.resourceStateDir)
}

// lockResourceOperation keeps controllers in other processes away from a
// SQLite store while an operator changes something. It is refused if one is
// there. Call the answer when the action is over.
func (c *Client) lockResourceOperation(ctx context.Context) (unlock func(), err error) {
	if !c.hasOperatorLock() {
		return func() {}, nil
	}
	lock, err := c.takeResourceLock(true)
	switch {
	case err == nil:
		return func() { _ = lock.Close() }, nil
	case errors.Is(err, errResourceLockUnsupported): // no controller can have it here either
		return func() {}, nil
	case errors.Is(err, errResourceControllerBusy):
		return nil, errResourceControllerElsewhere
	}
	c.log.ErrorContext(ctx, "resource controller lock not taken", "error", err)
	return nil, resourceRequestError("loom: the controller lock in Config.ResourceStateDir could not be taken, so nothing was changed")
}

// ResourceControllerElsewhere reports that another process holds the
// controller lock in Config.ResourceStateDir on a SQLite store: a running
// controller, or an operator's action. The operator methods that change
// something are refused meanwhile. It is always false on PostgreSQL, and
// without a ResourceStateDir, where there is no lock to ask. Only a client
// with a local driver takes the lock when it starts.
func (c *Client) ResourceControllerElsewhere() (bool, error) {
	if !c.hasOperatorLock() {
		return false, nil
	}
	file, err := os.Open(c.resourceLockPath())
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("loom: opening local resource controller lock: %w", err)
	}
	defer file.Close()
	resourceLocks.Lock()
	defer resourceLocks.Unlock()
	if own, err := ownResourceLock(file); own != nil || err != nil {
		return false, err
	}
	err = tryResourceFileShare(file)
	switch {
	case errors.Is(err, errResourceControllerBusy):
		return true, nil
	case errors.Is(err, errResourceLockUnsupported):
		return false, nil
	}
	return false, err
}
