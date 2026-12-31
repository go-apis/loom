package loom

// CloseSQLite closes a client's file: v0.223.0 has no Client.Close, and the
// simulated clock's bubble ends only when nothing in it is left.
func CloseSQLite(c *Client) error { return c.db.(*sqliteStorage).db.Close() }
