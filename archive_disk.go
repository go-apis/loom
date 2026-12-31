package loom

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// ArchiveDiskConfig opts into a durable cache of immutable encrypted GCS
// blocks. Give one client exclusive use of a dedicated private directory.
// MaxBytes is required, TTL defaults to 24 hours from the original fill.
type ArchiveDiskConfig struct {
	Dir      string
	MaxBytes int64
	TTL      time.Duration
}

type archiveDisk struct {
	mu      sync.Mutex
	cfg     ArchiveDiskConfig
	entries map[[32]byte]*list.Element
	recent  list.List
	stats   ArchiveCacheStats
}
type diskBlock struct {
	id      [32]byte
	size    int64
	written time.Time
}

const blockPrefix = "loom-block-v1-"

func (d *archiveDisk) path(id [32]byte) string {
	return filepath.Join(d.cfg.Dir, blockPrefix+hex.EncodeToString(id[:]))
}

func openArchiveDisk(cfg ArchiveDiskConfig, store ArchiveStore) (*archiveDisk, error) {
	if cfg == (ArchiveDiskConfig{}) {
		return nil, nil
	}
	if store == nil || cfg.Dir == "" || cfg.MaxBytes <= 0 || cfg.TTL < 0 {
		return nil, errors.New("loom: archive disk cache requires ArchiveStore, a directory, positive MaxBytes and nonnegative TTL")
	}
	if cfg.TTL == 0 {
		cfg.TTL = 24 * time.Hour
	}
	dir, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, err
	}
	cfg.Dir = dir
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("loom: archive disk cache requires a private directory (0700), not a symlink")
	}
	d := &archiveDisk{cfg: cfg, entries: make(map[[32]byte]*list.Element)}
	d.stats.Limit = cfg.MaxBytes
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var blocks []diskBlock
	for _, f := range files {
		var id [32]byte
		name := f.Name()
		if len(name) != len(blockPrefix)+64 {
			continue
		}
		if _, err := hex.Decode(id[:], []byte(name[len(blockPrefix):])); err != nil || d.path(id) != filepath.Join(dir, name) {
			continue
		}
		info, err := f.Info()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return nil, errors.New("loom: expected a private regular file in archive disk cache")
		}
		blocks = append(blocks, diskBlock{id, info.Size(), info.ModTime()})
	}
	sort.Slice(blocks, func(i, j int) bool { return blocks[i].written.Before(blocks[j].written) })
	for _, b := range blocks {
		d.track(b)
		if b.size == 0 || b.size > maxBlock || time.Since(b.written) >= cfg.TTL {
			if err := d.remove(b.id); err != nil {
				return nil, err
			}
		}
	}
	if err := d.reserve(0); err != nil {
		return nil, err
	}
	return d, nil
}

func (d *archiveDisk) track(b diskBlock) {
	d.entries[b.id] = d.recent.PushFront(b)
	d.stats.Bytes += b.size
}

func (d *archiveDisk) remove(id [32]byte) error {
	e := d.entries[id]
	if e == nil {
		return nil
	}
	if err := os.Remove(d.path(id)); err != nil && !os.IsNotExist(err) {
		return err
	}
	d.stats.Bytes -= d.recent.Remove(e).(diskBlock).size
	delete(d.entries, id)
	d.stats.Evictions++
	return nil
}

func (d *archiveDisk) reserve(n int64) error {
	for d.stats.Bytes > d.stats.Limit-n {
		if err := d.remove(d.recent.Back().Value.(diskBlock).id); err != nil {
			return err
		}
	}
	return nil
}

func (d *archiveDisk) snapshot() ArchiveCacheStats {
	if d == nil {
		return ArchiveCacheStats{}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stats
}

func (d *archiveDisk) get(id [32]byte) []byte {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if e := d.entries[id]; e != nil {
		b := e.Value.(diskBlock)
		if time.Since(b.written) < d.cfg.TTL {
			if f, err := os.Open(d.path(id)); err == nil {
				data, err := io.ReadAll(io.LimitReader(f, b.size+1))
				f.Close()
				if err == nil && int64(len(data)) == b.size && sha256.Sum256(data) == id {
					d.recent.MoveToFront(e)
					d.stats.Hits++
					return data
				}
			}
		}
		_ = d.remove(id)
	}
	d.stats.Misses++
	return nil
}

func (d *archiveDisk) put(id [32]byte, data []byte) {
	if d == nil || len(data) == 0 || int64(len(data)) > d.cfg.MaxBytes {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.entries[id] != nil || d.reserve(int64(len(data))) != nil {
		return
	}
	// Only a fully written object is made visible; a failed local fill must
	// never turn a verified remote read into a failure.
	f, err := os.CreateTemp(d.cfg.Dir, ".loom-block-*")
	if err != nil {
		return
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if f.Close() != nil || err != nil {
		return
	}
	if os.Rename(f.Name(), d.path(id)) == nil {
		d.track(diskBlock{id, int64(len(data)), time.Now()})
	}
}

// ClearArchiveDisk deletes only managed blocks. ClearArchiveCache separately
// to also evict memory. Quiesce readers first to prevent concurrent refill.
func (c *Client) ClearArchiveDisk() error {
	_, leave, err := c.enter(context.Background(), "clear archive disk")
	if err != nil {
		return err
	}
	defer leave()
	d := c.archiveDisk
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reserve(d.stats.Limit)
}
