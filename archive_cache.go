package loom

import (
	"container/list"
	"context"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

// ArchiveCacheStats is local to one client. Only read-path object requests
// count; mandatory upload verification is deliberately outside the cache.
type ArchiveCacheStats struct {
	Hits      uint64 `json:"hits"`
	Misses    uint64 `json:"misses"`
	Downloads uint64 `json:"downloads"`
	Evictions uint64 `json:"evictions"`
	Bytes     int64  `json:"bytes"`
	Limit     int64  `json:"limit"`
}

type blockCache struct {
	byteCache
	requests singleflight.Group
}

// Separate instances and budgets for archived data and plain snapshots.
type byteCache struct {
	mu     sync.Mutex
	ttl    time.Duration
	byID   map[[32]byte]*list.Element
	recent list.List
	stats  ArchiveCacheStats
}

type cachedBytes struct {
	id      [32]byte
	data    []byte
	expires time.Time
}

func (b *byteCache) init(limit int64, ttl time.Duration) {
	if limit == 0 {
		limit = 32 << 20
	}
	if ttl == 0 {
		ttl = 5 * time.Minute
	}
	b.ttl = ttl
	b.stats.Limit = max(limit, 0)
	b.byID = make(map[[32]byte]*list.Element)
}

// ArchiveCacheStats returns a consistent per-process snapshot.
func (c *Client) ArchiveCacheStats() ArchiveCacheStats {
	return c.archiveCache.snapshot()
}
func (cache *byteCache) snapshot() ArchiveCacheStats {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	return cache.stats
}

// ClearArchiveCache evicts all retained memory blocks. VerifyArchives
// bypasses both caches and requires no eviction or reader quiescence.
func (c *Client) ClearArchiveCache() {
	c.archiveCache.clear()
}
func (b *byteCache) clear() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for b.recent.Len() != 0 {
		b.remove(b.recent.Back())
	}
}

func (b *byteCache) remove(e *list.Element) {
	entry := b.recent.Remove(e).(*cachedBytes)
	delete(b.byID, entry.id)
	b.stats.Evictions++
	b.stats.Bytes -= int64(cap(entry.data))
}

func (b *byteCache) get(id [32]byte, count bool) []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if e := b.byID[id]; e != nil {
		entry := e.Value.(*cachedBytes)
		if time.Now().Before(entry.expires) {
			b.recent.MoveToFront(e)
			if count {
				b.stats.Hits++
			}
			return entry.data
		}
		b.remove(e)
	}
	if count {
		b.stats.Misses++
	}
	return nil
}

func (b *byteCache) put(id [32]byte, block []byte) {
	size := int64(len(block))
	if size > b.stats.Limit {
		return
	}
	// io.ReadAll can retain a much larger backing array. Charge exactly the
	// allocation we keep and do the copy outside the lock.
	if cap(block) > len(block) {
		exact := make([]byte, len(block))
		copy(exact, block)
		block = exact
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if prev := b.byID[id]; prev != nil {
		b.remove(prev)
	}
	for size+b.stats.Bytes > b.stats.Limit {
		b.remove(b.recent.Back())
	}
	b.byID[id] = b.recent.PushFront(&cachedBytes{id, block, time.Now().Add(b.ttl)})
	b.stats.Bytes += size
}

// A canceled waiter can return immediately without poisoning another
// reader's shared request. The underlying download has its own deadline.
func (c *Client) cachedBlock(ctx context.Context, id [32]byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b := &c.archiveCache
	if data := b.get(id, true); data != nil {
		return data, nil
	}
	// The download goes on when its last waiter has left. Close waits for it.
	leave := c.work.join("archive download")
	result := b.requests.DoChan(string(id[:]), func() (any, error) {
		if data := b.get(id, false); data != nil {
			return data, nil
		}
		if data := c.archiveDisk.get(id); data != nil {
			b.put(id, data)
			return data, nil
		}
		b.mu.Lock()
		b.stats.Downloads++
		b.mu.Unlock()
		data, err := c.readBlock(context.WithoutCancel(ctx), id)
		if err != nil {
			return nil, err
		}
		c.archiveDisk.put(id, data)
		b.put(id, data)
		return data, nil
	})
	select {
	case <-ctx.Done():
		go func() { <-result; leave() }()
		return nil, ctx.Err()
	case res := <-result:
		leave()
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.([]byte), nil
	}
}
