package collections

import (
	"crypto/sha256"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/internal/ordinalset"
)

const defaultRLSTenantBitmapCacheBytes uint64 = 32 << 20

// rlsCoordinateDomain separates incompatible ordinal spaces so text-index
// ordinals can never be conflated with physical hnsw_search_pack row ordinals.
type rlsCoordinateDomain uint8

const (
	rlsDomainTextIndex rlsCoordinateDomain = iota + 1
	rlsDomainVectorPack
)

type rlsTextBitmapKey struct {
	collectionName        string
	collectionIncarnation uint64
	indexName             string
	textRootGeneration    uint64
	stateToken            CollectionStateToken
	policyGeneration      uint64
	tenantID              string
}

type rlsVectorBitmapKey struct {
	collectionName        string
	collectionIncarnation uint64
	indexName             string
	packManifestGen       uint64
	packManifestChecksum  uint64
	packMembershipDigest  [sha256.Size]byte
	onlineIdentity        uint64
	stateToken            CollectionStateToken
	policyGeneration      uint64
	tenantID              string
}

type rlsCacheKey struct {
	domain rlsCoordinateDomain
	text   rlsTextBitmapKey
	vector rlsVectorBitmapKey
}

type rlsVectorBitmapEntry struct {
	basePackRows      *ordinalset.Set
	onlineDeltaDocIDs SortedDocIDSet
}

type rlsCachedEntry struct {
	collectionName string
	textSet        *ordinalset.Set
	vectorEntry    rlsVectorBitmapEntry
	bytes          uint64
}

// rlsTenantBitmapCache is a byte-bounded, FIFO-evicted, coordinate-domain-
// separated cache of immutable per-tenant *ordinalset.Set visibility bitmaps.
//
// Cached *ordinalset.Set values are strictly immutable after publication and
// are NOT returned to ordinalset's pool on eviction or Purge, so concurrent
// readers holding a returned pointer remain race-free without extra refcounts.
type rlsTenantBitmapCache struct {
	mu           sync.RWMutex
	maxBytes     uint64
	usedBytes    uint64
	entries      map[rlsCacheKey]*rlsCachedEntry
	order        []rlsCacheKey
	orderHead    int
	policyEpochs map[string]uint64
	entriesCount atomic.Int64
}

func (c *rlsTenantBitmapCache) effectiveMaxBytes() uint64 {
	if c.maxBytes > 0 {
		return c.maxBytes
	}
	return defaultRLSTenantBitmapCacheBytes
}

// Len returns the number of cached entries (lock-free).
func (c *rlsTenantBitmapCache) Len() int {
	if c == nil {
		return 0
	}
	return int(c.entriesCount.Load())
}

// Bytes returns the tracked byte footprint of cached entries.
func (c *rlsTenantBitmapCache) Bytes() uint64 {
	if c == nil {
		return 0
	}
	c.mu.RLock()
	b := c.usedBytes
	c.mu.RUnlock()
	return b
}

// PolicyGeneration returns the monotonic policy invalidation epoch for a collection.
func (c *rlsTenantBitmapCache) PolicyGeneration(collectionName string) uint64 {
	if c == nil || collectionName == "" {
		return 0
	}
	c.mu.RLock()
	g := c.policyEpochs[collectionName]
	c.mu.RUnlock()
	return g
}

// InvalidateCollection bumps the collection's policy epoch and evicts all
// cached bitmaps belonging to that collection without affecting other collections.
func (c *rlsTenantBitmapCache) InvalidateCollection(collectionName string) {
	if c == nil || collectionName == "" {
		return
	}
	c.mu.Lock()
	if c.policyEpochs == nil {
		c.policyEpochs = make(map[string]uint64)
	}
	c.policyEpochs[collectionName]++
	if len(c.entries) > 0 {
		kept := c.order[:0]
		for _, k := range c.order[c.orderHead:] {
			if k.collectionName() == collectionName {
				if e, ok := c.entries[k]; ok {
					c.subtractBytesLocked(e.bytes)
					delete(c.entries, k)
				}
				continue
			}
			kept = append(kept, k)
		}
		clear(c.order[len(kept):])
		if len(c.entries) == 0 {
			c.entries = nil
			c.order = nil
		} else {
			c.order = kept
		}
		c.orderHead = 0
		c.entriesCount.Store(int64(len(c.entries)))
	}
	c.mu.Unlock()
}

// Purge evicts every cached entry across all collections while preserving
// monotonic policy epochs so in-flight builders cannot repopulate stale policies.
func (c *rlsTenantBitmapCache) Purge() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.entries = nil
	c.order = nil
	c.orderHead = 0
	c.usedBytes = 0
	c.entriesCount.Store(0)
	c.mu.Unlock()
}

func (k rlsCacheKey) collectionName() string {
	switch k.domain {
	case rlsDomainTextIndex:
		return k.text.collectionName
	case rlsDomainVectorPack:
		return k.vector.collectionName
	default:
		return ""
	}
}

func (c *rlsTenantBitmapCache) subtractBytesLocked(b uint64) {
	if b >= c.usedBytes {
		c.usedBytes = 0
		return
	}
	c.usedBytes -= b
}

func rlsOrdinalSetBytes(s *ordinalset.Set) uint64 {
	if s == nil {
		return 0
	}
	return uint64(unsafe.Sizeof(ordinalset.Set{})) + s.MemBytes()
}

func rlsTextEntryBytes(key rlsTextBitmapKey, set *ordinalset.Set) uint64 {
	// Account for both external rlsCacheKey copies (map key + FIFO order slot).
	return uint64(unsafe.Sizeof(rlsCachedEntry{})) +
		2*uint64(unsafe.Sizeof(rlsCacheKey{})) +
		uint64(len(key.collectionName)+len(key.indexName)+len(key.tenantID)) +
		rlsOrdinalSetBytes(set)
}

func rlsVectorDeltaBytes(ids SortedDocIDSet) (totalIDBytes uint64, accounted uint64) {
	for _, id := range ids.IDs {
		totalIDBytes += uint64(len(id))
	}
	accounted = uint64(len(ids.IDs))*uint64(unsafe.Sizeof([]byte(nil))) + totalIDBytes
	return totalIDBytes, accounted
}

func cloneCompactSortedDocIDSet(src SortedDocIDSet, totalIDBytes uint64) SortedDocIDSet {
	if len(src.IDs) == 0 {
		return SortedDocIDSet{}
	}
	out := make([][]byte, len(src.IDs))
	if totalIDBytes == 0 {
		return SortedDocIDSet{IDs: out}
	}
	arena := make([]byte, totalIDBytes)
	off := 0
	for i, id := range src.IDs {
		n := copy(arena[off:], id)
		out[i] = arena[off : off+n : off+n]
		off += n
	}
	return SortedDocIDSet{IDs: out}
}

func (c *rlsTenantBitmapCache) storeLocked(key rlsCacheKey, entry *rlsCachedEntry) bool {
	maxBytes := c.effectiveMaxBytes()
	if entry.bytes > maxBytes {
		return false
	}
	if c.entries == nil {
		c.entries = make(map[rlsCacheKey]*rlsCachedEntry)
	}
	if prev, exists := c.entries[key]; exists {
		c.subtractBytesLocked(prev.bytes)
		c.entries[key] = entry
		c.usedBytes += entry.bytes
		c.evictOverflowLocked(maxBytes)
		c.entriesCount.Store(int64(len(c.entries)))
		return true
	}
	c.entries[key] = entry
	c.order = append(c.order, key)
	c.usedBytes += entry.bytes
	c.evictOverflowLocked(maxBytes)
	c.entriesCount.Store(int64(len(c.entries)))
	return true
}

func (c *rlsTenantBitmapCache) evictOverflowLocked(maxBytes uint64) {
	for c.usedBytes > maxBytes && c.orderHead < len(c.order) {
		idx := c.orderHead
		k := c.order[idx]
		c.order[idx] = rlsCacheKey{}
		c.orderHead++
		if e, ok := c.entries[k]; ok {
			c.subtractBytesLocked(e.bytes)
			delete(c.entries, k)
		}
	}
	if c.orderHead == len(c.order) {
		c.order = c.order[:0]
		c.orderHead = 0
		if len(c.entries) == 0 {
			c.entries = nil
			c.order = nil
		}
		return
	}
	if c.orderHead >= 64 && c.orderHead*2 >= len(c.order) {
		remaining := copy(c.order, c.order[c.orderHead:])
		clear(c.order[remaining:])
		c.order = c.order[:remaining]
		c.orderHead = 0
	}
}

// GetText looks up an immutable text-domain ordinal set.
func (c *rlsTenantBitmapCache) GetText(key rlsTextBitmapKey) (*ordinalset.Set, bool) {
	if c == nil || key.collectionName == "" || key.tenantID == "" {
		return nil, false
	}
	ck := rlsCacheKey{domain: rlsDomainTextIndex, text: key}
	c.mu.RLock()
	e, ok := c.entries[ck]
	c.mu.RUnlock()
	if !ok {
		return nil, false
	}
	return e.textSet, true
}

// PutText caches an immutable text-domain ordinal set if policyGeneration matches
// the collection's current epoch.
func (c *rlsTenantBitmapCache) PutText(key rlsTextBitmapKey, set *ordinalset.Set) bool {
	if c == nil || set == nil || key.collectionName == "" || key.tenantID == "" {
		return false
	}
	ck := rlsCacheKey{domain: rlsDomainTextIndex, text: key}
	entry := &rlsCachedEntry{
		collectionName: key.collectionName,
		textSet:        set,
		bytes:          rlsTextEntryBytes(key, set),
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if key.policyGeneration != c.policyEpochs[key.collectionName] {
		return false
	}
	return c.storeLocked(ck, entry)
}

// GetVector looks up an immutable vector-pack-domain visibility entry.
func (c *rlsTenantBitmapCache) GetVector(key rlsVectorBitmapKey) (rlsVectorBitmapEntry, bool) {
	if c == nil || key.collectionName == "" || key.tenantID == "" {
		return rlsVectorBitmapEntry{}, false
	}
	ck := rlsCacheKey{domain: rlsDomainVectorPack, vector: key}
	c.mu.RLock()
	e, ok := c.entries[ck]
	c.mu.RUnlock()
	if !ok {
		return rlsVectorBitmapEntry{}, false
	}
	return e.vectorEntry, true
}

// PutVector caches an immutable vector-pack-domain visibility entry if
// policyGeneration matches the collection's current epoch.
func (c *rlsTenantBitmapCache) PutVector(key rlsVectorBitmapKey, vecEntry rlsVectorBitmapEntry) bool {
	if c == nil || vecEntry.basePackRows == nil || key.collectionName == "" || key.tenantID == "" {
		return false
	}
	totalIDBytes, deltaBytes := rlsVectorDeltaBytes(vecEntry.onlineDeltaDocIDs)
	// Account for both external rlsCacheKey copies (map key + FIFO order slot).
	entryBytes := uint64(unsafe.Sizeof(rlsCachedEntry{})) +
		2*uint64(unsafe.Sizeof(rlsCacheKey{})) +
		uint64(len(key.collectionName)+len(key.indexName)+len(key.tenantID)) +
		rlsOrdinalSetBytes(vecEntry.basePackRows) +
		deltaBytes
	if entryBytes > c.effectiveMaxBytes() {
		return false
	}
	compactEntry := rlsVectorBitmapEntry{
		basePackRows:      vecEntry.basePackRows,
		onlineDeltaDocIDs: cloneCompactSortedDocIDSet(vecEntry.onlineDeltaDocIDs, totalIDBytes),
	}
	ck := rlsCacheKey{domain: rlsDomainVectorPack, vector: key}
	entry := &rlsCachedEntry{
		collectionName: key.collectionName,
		vectorEntry:    compactEntry,
		bytes:          entryBytes,
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if key.policyGeneration != c.policyEpochs[key.collectionName] {
		return false
	}
	return c.storeLocked(ck, entry)
}

// UnionOrdinalSets returns the union of immutable per-tenant sets without
// mutating or cloning a single-tenant result (zero-copy when len == 1).
func UnionOrdinalSets(sets []*ordinalset.Set) *ordinalset.Set {
	switch len(sets) {
	case 0:
		return ordinalset.Empty()
	case 1:
		if sets[0] == nil {
			return ordinalset.Empty()
		}
		return sets[0]
	}
	acc := ordinalset.Empty()
	var dst *ordinalset.Set
	for _, s := range sets {
		if s == nil || s.IsEmpty() {
			continue
		}
		if acc.IsEmpty() {
			acc = s
			continue
		}
		if dst == nil {
			dst = ordinalset.AcquireSet()
		}
		next := ordinalset.Or(dst, acc, s)
		if acc != next {
			if dst == next {
				dst = nil
			}
			// Never release caller-owned input sets from the cache.
			if isOwnedByUnion(acc, sets) {
				dst = nil
			} else {
				dst = acc
			}
			acc = next
		}
	}
	if dst != nil && !isOwnedByUnion(dst, sets) {
		ordinalset.ReleaseSet(dst)
	}
	return acc
}

func isOwnedByUnion(target *ordinalset.Set, sets []*ordinalset.Set) bool {
	for _, s := range sets {
		if s == target {
			return true
		}
	}
	return false
}
