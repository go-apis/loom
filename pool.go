package loom

import (
	"fmt"
	"strings"
)

// What Start counts as work, beside the connections a client keeps. Work never
// needs a second connection while it holds one, so one each is enough for both
// to go on.
const (
	backgroundConns = 1 // runner steps, the relay, timers, beats and the like
	foregroundConns = 1 // Dispatch, reads and requests
)

// keptConnections names the connections of its pool that this client may keep
// for as long as it runs or leads. stands reports that it contests the process
// lease. A client with the resource runner that may find resources later counts
// the lease for them.
func (c *Client) keptConnections(stands bool) []string {
	kept := []string{"one to LISTEN"}
	if stands {
		kept = append(kept, "one for the process lease")
	}
	if c.runsResources() && !c.localResources() {
		kept = append(kept, "one for the resource lease")
	}
	return kept
}

// refuseSmallPool is Client.Start's check that a client has connections left to
// work with, beside those it keeps. Without any, everything in it waits for
// ever, and nothing says so. It knows of this client only, not of others that
// share the pool.
func (c *Client) refuseSmallPool(stands bool) error {
	if c.pool == nil {
		return nil
	}
	kept := c.keptConnections(stands)
	least := len(kept) + backgroundConns + foregroundConns
	if have := int(c.pool.Config().MaxConns); have < least {
		return fmt.Errorf("loom: this client may keep %d connections of its pool (%s) and needs %d more to work with (%d for background work, %d for foreground work): MaxConns is %d, set it to at least %d",
			len(kept), strings.Join(kept, ", "), backgroundConns+foregroundConns, backgroundConns, foregroundConns, have, least)
	}
	return nil
}
