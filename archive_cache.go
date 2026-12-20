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
	mu       sync.Mutex
	requests singleflight.Group
	ttl      time.Duration
	byID     map[[32]byte]*list.Element
	recent   list.List
	stats    ArchiveCacheStats
}

type cachedArchive struct {
	id         [32]byte
	ciphertext []byte
	expires    time.Time
}

func (b *blockCache) init(limit int64, ttl time.Duration) {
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
	cache := &c.archiveCache
	cache.mu.Lock()
	defer cache.mu.Unlock()
	return cache.stats
}

// ClearArchiveCache evicts all retained blocks. Use before a cold-read
// verification on a quiescent client. It doesn't cancel in-flight requests.
func (c *Client) ClearArchiveCache() {
	b := &c.archiveCache
	b.mu.Lock()
	defer b.mu.Unlock()
	for b.recent.Len() != 0 {
		b.remove(b.recent.Back())
	}
}

func (b *blockCache) remove(e *list.Element) {
	entry := b.recent.Remove(e).(*cachedArchive)
	delete(b.byID, entry.id)
	b.stats.Evictions++
	b.stats.Bytes -= int64(cap(entry.ciphertext))
}

func (b *blockCache) get(id [32]byte, count bool) []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	if e := b.byID[id]; e != nil {
		entry := e.Value.(*cachedArchive)
		if time.Now().Before(entry.expires) {
			b.recent.MoveToFront(e)
			if count {
				b.stats.Hits++
			}
			return entry.ciphertext
		}
		b.remove(e)
	}
	if count {
		b.stats.Misses++
	} else {
		b.stats.Downloads++
	}
	return nil
}

func (b *blockCache) put(id [32]byte, block []byte) {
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
	for size+b.stats.Bytes > b.stats.Limit {
		b.remove(b.recent.Back())
	}
	b.byID[id] = b.recent.PushFront(&cachedArchive{id, block, time.Now().Add(b.ttl)})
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
	result := b.requests.DoChan(string(id[:]), func() (any, error) {
		if data := b.get(id, false); data != nil {
			return data, nil
		}
		data, err := c.readBlock(context.WithoutCancel(ctx), id)
		if err != nil {
			return nil, err
		}
		b.put(id, data)
		return data, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-result:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.([]byte), nil
	}
}
