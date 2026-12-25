package loom

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/google/uuid"

	"github.com/go-apis/loom/internal/resourceid"
)

var (
	errResourceUnbound              = errors.New("loom: resource installation has not been provisioned")
	errResourceInstallationMismatch = errors.New("loom: stored resource installation differs from Config.ResourceInstallationID")
	errResourceHostMismatch         = errors.New("loom: stored resource host differs from Config.ResourceHostID")
	errResourceControllerBusy       = errors.New("loom: another local resource controller holds the installation and service lock")
)

func (c *Client) localResources() bool {
	for _, driver := range c.resourceDrivers {
		if driver.Local() {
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

func (c *Client) lockLocalResources() (*os.File, error) {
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
	if err := os.MkdirAll(c.resourceStateDir, 0700); err != nil {
		return nil, fmt.Errorf("loom: creating local resource state directory: %w", err)
	}
	name := resourceid.Digest("controller", c.resourceInstallationID.String(), c.reg.Service) + ".lock"
	file, err := os.OpenFile(filepath.Join(c.resourceStateDir, name), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("loom: opening local resource controller lock: %w", err)
	}
	if err := tryResourceFileLock(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	// Closing releases the kernel lock. Keep the file so every contender
	// opens the same inode, including across controller restarts.
	return file, nil
}
