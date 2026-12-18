package remotereader

import (
	"bytes"
	"sync"
)

// DefaultRAMCacheBytes is the default capacity of RAMCache (64 MiB).
const DefaultRAMCacheBytes int64 = 64 << 20

// BlockKey uniquely identifies a cached range block strictly by the immutable
// content hash of its segment, the block alignment size, and the block index.
// It NEVER keys by relative path so cross-rebuild segments with reused
// filenames cannot poison each other, and including BlockSize prevents readers
// with different block sizes from aliasing different byte ranges.
type BlockKey struct {
	SegmentSHA256 string
	BlockSize     int64
	BlockIdx      int64
}

type lruBlockEntry struct {
	key  BlockKey
	data []byte
	prev *lruBlockEntry
	next *lruBlockEntry
}

// RAMCache is a concurrency-safe, bounded in-memory LRU cache of
// immutable range blocks keyed by (SegmentSHA256, BlockIdx).
type RAMCache struct {
	mu       sync.Mutex
	maxBytes int64
	curBytes int64
	entries  map[BlockKey]*lruBlockEntry
	head     *lruBlockEntry // most recently used
	tail     *lruBlockEntry // least recently used
}

// NewRAMCache creates a bounded in-memory LRU cache. If maxBytes
// is <= 0, DefaultRAMCacheBytes is used.
func NewRAMCache(maxBytes int64) *RAMCache {
	if maxBytes <= 0 {
		maxBytes = DefaultRAMCacheBytes
	}
	return &RAMCache{
		maxBytes: maxBytes,
		entries:  make(map[BlockKey]*lruBlockEntry),
	}
}

// Get returns the immutable cached block bytes for key if present. Callers must
// treat the returned slice as read-only.
func (c *RAMCache) Get(key BlockKey) ([]byte, bool) {
	if c == nil || key.SegmentSHA256 == "" || key.BlockSize <= 0 || key.BlockIdx < 0 {
		return nil, false
	}
	c.mu.Lock()
	e, ok := c.entries[key]
	if !ok {
		c.mu.Unlock()
		return nil, false
	}
	c.moveToFrontLocked(e)
	data := e.data
	c.mu.Unlock()
	return data, true
}

// Has reports whether key is currently resident in the RAM cache without
// mutating LRU recency or allocating.
func (c *RAMCache) Has(key BlockKey) bool {
	if c == nil || key.SegmentSHA256 == "" || key.BlockSize <= 0 || key.BlockIdx < 0 {
		return false
	}
	c.mu.Lock()
	_, ok := c.entries[key]
	c.mu.Unlock()
	return ok
}

// MaxBytes returns the configured capacity in bytes of the RAM cache.
func (c *RAMCache) MaxBytes() int64 {
	if c == nil {
		return 0
	}
	return c.maxBytes
}

// Put inserts a copy of data under key, evicting least-recently-used entries as
// needed to remain within maxBytes. Blocks larger than maxBytes are not cached.
func (c *RAMCache) Put(key BlockKey, data []byte) {
	if c == nil || key.SegmentSHA256 == "" || key.BlockSize <= 0 || key.BlockIdx < 0 || len(data) == 0 {
		return
	}
	size := int64(len(data))
	if size > c.maxBytes {
		return
	}
	cloned := bytes.Clone(data)

	c.mu.Lock()
	defer c.mu.Unlock()

	if existing, ok := c.entries[key]; ok {
		c.curBytes -= int64(len(existing.data))
		existing.data = cloned
		c.curBytes += size
		c.moveToFrontLocked(existing)
		c.evictLocked()
		return
	}

	e := &lruBlockEntry{
		key:  key,
		data: cloned,
	}
	c.entries[key] = e
	c.pushFrontLocked(e)
	c.curBytes += size
	c.evictLocked()
}

// Len returns the number of cached blocks.
func (c *RAMCache) Len() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	n := len(c.entries)
	c.mu.Unlock()
	return n
}

// Bytes returns the total cached payload bytes currently retained.
func (c *RAMCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	b := c.curBytes
	c.mu.Unlock()
	return b
}

// Clear removes all cached blocks.
func (c *RAMCache) Clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	clear(c.entries)
	c.head = nil
	c.tail = nil
	c.curBytes = 0
	c.mu.Unlock()
}

func (c *RAMCache) pushFrontLocked(e *lruBlockEntry) {
	e.prev = nil
	e.next = c.head
	if c.head != nil {
		c.head.prev = e
	} else {
		c.tail = e
	}
	c.head = e
}

func (c *RAMCache) removeLocked(e *lruBlockEntry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		c.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		c.tail = e.prev
	}
	e.prev = nil
	e.next = nil
}

func (c *RAMCache) moveToFrontLocked(e *lruBlockEntry) {
	if c.head == e {
		return
	}
	c.removeLocked(e)
	c.pushFrontLocked(e)
}

func (c *RAMCache) evictLocked() {
	for c.curBytes > c.maxBytes && c.tail != nil {
		victim := c.tail
		c.removeLocked(victim)
		delete(c.entries, victim.key)
		c.curBytes -= int64(len(victim.data))
	}
}
