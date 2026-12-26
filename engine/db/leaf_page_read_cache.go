package db

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/engine/page"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/valuelog"
	"treedb.dev/internal/zipper"
)

const (
	// LeafPageReadCacheEntriesEnvKey names the environment variable that
	// overrides the process default when Options.LeafPageReadCacheEntries is 0.
	LeafPageReadCacheEntriesEnvKey     = "TREEDB_LEAF_PAGE_CACHE_ENTRIES"
	defaultLeafPageReadCacheEntries    = 32768
	maxLeafPageReadCacheEntries        = 1 << 18
	leafPageReadCacheWays              = 4
	leafPageReadCacheMinShardSlabPages = 8
	leafPageReadCacheMaxShardSlabPages = 128
	leafPageReadCacheSlabShards        = 16
	// Bound miss-admission observer retries so high contention yields a skipped
	// admission instead of unbounded reader spinning. 64 odd-epoch yields cover
	// transient reset windows; 256 stable-epoch retries bound CAS churn; and a
	// hard total-iteration cap guarantees termination under sustained churn.
	maxReadMissOddEpochSpins    = 64
	maxReadMissStableEpochSpins = 256
	maxReadMissTotalSpins       = 1024

	leafPageReadCacheWriteAdmissionSampleMask      = 63
	leafPageReadCacheWriteAdmissionMinReadCount    = 1024
	leafPageReadCacheWriteAdmissionHitMissRatioDiv = 32
	// Cap adaptive cold-write warmup so large read-cache capacities (e.g. 32768
	// entries = 128 MiB) do not eagerly retain tens or hundreds of MiB of
	// unverified write-origin leaves before reads justify them.
	leafPageReadCacheAdaptiveWriteWarmupMax = 256
)

var LeafPageReadCacheEntries = defaultLeafPageReadCacheEntries

// LeafPageReadCacheWriteAdmissionPolicy controls whether write-side outer-leaf
// appends immediately populate the in-memory read cache or use an opt-in,
// best-effort admission policy. It affects only cache population; leaf-log and
// value-log records remain persistent regardless of cache admission.
type LeafPageReadCacheWriteAdmissionPolicy uint8

const (
	// LeafPageReadCacheWriteAdmissionImmediate populates the read cache on
	// write-side outer-leaf appends using non-blocking TryLock() on cache buckets
	// and slots (skipping on contention and recording writeAdmissionLockSkips) so
	// zero-copy LeafPageViewLease holders cannot deadlock with colliding writes.
	LeafPageReadCacheWriteAdmissionImmediate LeafPageReadCacheWriteAdmissionPolicy = iota
	// LeafPageReadCacheWriteAdmissionAdaptive is a write-heavy policy that
	// warms a bounded prefix of the cache, samples cold write streams, re-admits
	// when read volume and hit ratio prove the cache is hot, and skips rather
	// than blocking on cache locks.
	LeafPageReadCacheWriteAdmissionAdaptive
)

// ParseLeafPageReadCacheWriteAdmissionPolicy parses public/user-facing policy
// strings. Empty/default keep the historical immediate behavior.
func ParseLeafPageReadCacheWriteAdmissionPolicy(raw string) (LeafPageReadCacheWriteAdmissionPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "default", "immediate", "always":
		return LeafPageReadCacheWriteAdmissionImmediate, nil
	case "adaptive", "guarded", "sampled":
		return LeafPageReadCacheWriteAdmissionAdaptive, nil
	default:
		return LeafPageReadCacheWriteAdmissionImmediate, fmt.Errorf("treedb: invalid leaf page read cache write admission policy %q", raw)
	}
}

func (p LeafPageReadCacheWriteAdmissionPolicy) String() string {
	switch p {
	case LeafPageReadCacheWriteAdmissionImmediate:
		return "immediate"
	case LeafPageReadCacheWriteAdmissionAdaptive:
		return "adaptive"
	default:
		return fmt.Sprintf("policy_%d", p)
	}
}

// ResolveLeafPageReadCacheEntries returns the effective cache size for an
// Options.LeafPageReadCacheEntries value after applying process/env defaults.
// It returns an error when the explicit option, environment override, or process
// default resolves outside the supported cache-size range.
func ResolveLeafPageReadCacheEntries(optionEntries int) (int, error) {
	return resolveLeafPageReadCacheEntries(optionEntries)
}

func configuredLeafPageReadCacheEntries(optionEntries int) int {
	entries, err := resolveLeafPageReadCacheEntries(optionEntries)
	if err != nil {
		return 0
	}
	return entries
}

func resolveLeafPageReadCacheEntries(optionEntries int) (int, error) {
	if optionEntries < 0 {
		return 0, nil
	}
	if optionEntries > 0 {
		return validateLeafPageReadCacheEntries(optionEntries)
	}
	if raw := strings.TrimSpace(os.Getenv(LeafPageReadCacheEntriesEnvKey)); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 0 {
			return validateLeafPageReadCacheEntries(v)
		}
	}
	return validateLeafPageReadCacheEntries(LeafPageReadCacheEntries)
}

func validateLeafPageReadCacheEntries(entries int) (int, error) {
	if entries < 0 {
		return 0, nil
	}
	if entries > maxLeafPageReadCacheEntries {
		return 0, fmt.Errorf("treedb: leaf page read cache entries out of range [0,%d]: %d", maxLeafPageReadCacheEntries, entries)
	}
	return entries, nil
}

type leafPageReadCacheEntry struct {
	key  leafPageReadCacheKey
	data []byte
}

type leafPageReadCacheKey struct {
	offset   uint64
	fileID   uint32
	subIndex uint16
}

func newLeafPageReadCacheKey(ptr page.LeafLogPtr) leafPageReadCacheKey {
	return leafPageReadCacheKey{
		offset:   ptr.Offset,
		fileID:   ptr.FileID,
		subIndex: uint16(ptr.GroupedSubIndex()),
	}
}

type leafPageReadCacheSlot struct {
	owner *leafPageReadCache
	mu    sync.RWMutex
	key   leafPageReadCacheKey
	keyFP atomic.Uint64
	data  []byte
	// A zero policy is uncredited. Only a successful bounded dictionary decode
	// may establish this certificate, under the same slot lock as its bytes.
	cowReadPolicy valuelog.COWReadLimits
	// Lazily slab-allocated COW shape/identity certificate so non-COW or
	// unpopulated slots do not pay ~208 bytes of inline metadata per slot.
	cowCert                *leafPageCOWShapeCert
	valid                  bool
	recordChecksumVerified bool
	// The ordinary key-only marker cannot establish proof for a bounded copy.
	copiedPageChecksumVerified atomic.Bool
	pageChecksumVerified       atomic.Bool
	recent                     atomic.Bool
}

func (s *leafPageReadCacheSlot) ReleaseLeafLogPageView() {
	if s == nil {
		return
	}
	s.mu.RUnlock()
}

func (s *leafPageReadCacheSlot) MarkLeafLogPageViewChecksumVerified() {
	if s == nil || !s.recordChecksumVerified {
		return
	}
	if s.pageChecksumVerified.CompareAndSwap(false, true) && s.owner != nil {
		s.owner.pageChecksumVerifiedMarks.Add(1)
	}
}

func (s *leafPageReadCacheSlot) markCopiedPageChecksumVerifiedLocked() {
	if s == nil || !s.recordChecksumVerified {
		return
	}
	if !s.copiedPageChecksumVerified.Load() {
		s.copiedPageChecksumVerified.Store(true)
	}
	s.MarkLeafLogPageViewChecksumVerified()
}

func (s *leafPageReadCacheSlot) markRecent() {
	if !s.recent.Load() {
		s.recent.Store(true)
	}
}

type leafPageReadMissAdmissionLane struct {
	candidateFP atomic.Uint64
	epoch       atomic.Uint64
}

type leafPageReadCacheBucket struct {
	mu                 sync.Mutex
	readMissCandidates [leafPageReadCacheWays]leafPageReadMissAdmissionLane
	clockHand          uint32
}

const leafPageReadCacheHitStripes = 64

type leafPageReadCacheHitStripe struct {
	pageChecksumVerifiedHits   atomic.Uint64
	pageChecksumUnverifiedHits atomic.Uint64
	misses                     atomic.Uint64
	_                          [104]byte // pad to 128-byte cache line (x86 64B + arm64 128B)
}

type leafPageReadCacheSlabShardState struct {
	mu             sync.Mutex
	slabPos        int32
	nextSlabPages  int32
	slab           []byte
	reserve        [][]byte
	freePages      [][]byte
	slabs          [][]byte
	remainingPages int64
	inflightPages  int64
	gen            uint64
	waitCh         chan struct{}
}

type leafPageReadCacheSlabShard struct {
	leafPageReadCacheSlabShardState
	_ [128 - unsafe.Sizeof(leafPageReadCacheSlabShardState{})%128]byte
}

type leafPageReadCacheCOWCertShardState struct {
	mu             sync.Mutex
	slabPos        int32
	nextSlabLen    int32
	slab           []leafPageCOWShapeCert
	reserve        [][]leafPageCOWShapeCert
	freeCerts      []*leafPageCOWShapeCert
	slabs          [][]leafPageCOWShapeCert
	remainingCerts int64
	inflightCerts  int64
	gen            uint64
	waitCh         chan struct{}
}

type leafPageReadCacheCOWCertShard struct {
	leafPageReadCacheCOWCertShardState
	_ [128 - unsafe.Sizeof(leafPageReadCacheCOWCertShardState{})%128]byte
}

type leafPageReadCacheTable struct {
	slots   []leafPageReadCacheSlot
	buckets []leafPageReadCacheBucket
}

type leafPageReadCache struct {
	capacity    int
	bucketCount int
	ways        int

	tableOnce sync.Once
	table     atomic.Pointer[leafPageReadCacheTable]

	writeAdmissionPolicy LeafPageReadCacheWriteAdmissionPolicy

	// disabled temporarily bypasses all cache reads and writes during storage
	// maintenance/compaction so stale leaf-log pages are not served while value-log
	// rewrite/GC and leaf-generation pack/GC mutate underlying storage.
	disabled atomic.Bool

	hitStripes [leafPageReadCacheHitStripes]leafPageReadCacheHitStripe

	hits      atomic.Uint64
	misses    atomic.Uint64
	stores    atomic.Uint64
	evictions atomic.Uint64
	entries   atomic.Uint64
	// Page backing belongs to fixed slots and survives eviction. Keep this
	// distinct from the bytes occupied by valid entries.
	backingBytes atomic.Uint64

	clearMu sync.Mutex

	// Exact atomic page ceiling across all sharded backing-slab allocators so
	// concurrent refills can never overshoot c.capacity * page.PageSize bytes.
	remainingSlabPages atomic.Int64
	slabAllocatedBytes atomic.Int64
	slabShards         [leafPageReadCacheSlabShards]leafPageReadCacheSlabShard

	remainingCOWCerts atomic.Int64
	cowCertAllocated  atomic.Int64
	cowCertShards     [leafPageReadCacheSlabShards]leafPageReadCacheCOWCertShard

	conflictEvictions atomic.Uint64
	capacityEvictions atomic.Uint64

	readMissAdmissionSkips          atomic.Uint64
	readMissAdmissionCandidateSkips atomic.Uint64
	readMissAdmissionLockSkips      atomic.Uint64
	readMissAdmissionStores         atomic.Uint64

	writeAdmissionAttempts  atomic.Uint64
	writeAdmissionStores    atomic.Uint64
	writeAdmissionSkips     atomic.Uint64
	writeAdmissionLockSkips atomic.Uint64

	recordChecksumVerifiedStores atomic.Uint64
	pageChecksumVerifiedMarks    atomic.Uint64
	pageChecksumMarkMisses       atomic.Uint64
	pageChecksumMarkUnsafeSkips  atomic.Uint64
}

type leafPageReadCacheStats struct {
	Hits                            uint64
	Misses                          uint64
	Stores                          uint64
	Evictions                       uint64
	ConflictEvictions               uint64
	CapacityEvictions               uint64
	Entries                         uint64
	Capacity                        uint64
	Buckets                         uint64
	Ways                            uint64
	Bytes                           uint64
	BackingBytes                    uint64
	COWReadPolicyBytes              uint64
	ReadMissAdmissionSkips          uint64
	ReadMissAdmissionCandidateSkips uint64
	ReadMissAdmissionLockSkips      uint64
	ReadMissAdmissionStores         uint64
	WriteAdmissionAttempts          uint64
	WriteAdmissionStores            uint64
	WriteAdmissionSkips             uint64
	WriteAdmissionLockSkips         uint64
	RecordChecksumVerifiedStores    uint64
	PageChecksumVerifiedMarks       uint64
	PageChecksumVerifiedHits        uint64
	PageChecksumUnverifiedHits      uint64
	PageChecksumMarkMisses          uint64
	PageChecksumMarkUnsafeSkips     uint64
}

func newLeafPageReadCache(entries int) *leafPageReadCache {
	return newLeafPageReadCacheWithWriteAdmission(entries, LeafPageReadCacheWriteAdmissionImmediate)
}

func newLeafPageReadCacheWithWriteAdmission(entries int, writeAdmission LeafPageReadCacheWriteAdmissionPolicy) *leafPageReadCache {
	if entries <= 0 {
		return nil
	}
	if writeAdmission != LeafPageReadCacheWriteAdmissionAdaptive {
		writeAdmission = LeafPageReadCacheWriteAdmissionImmediate
	}
	ways := leafPageReadCacheWays
	if entries < ways {
		ways = entries
	}
	bucketCount := (entries + ways - 1) / ways
	c := &leafPageReadCache{
		capacity:             entries,
		bucketCount:          bucketCount,
		ways:                 ways,
		writeAdmissionPolicy: writeAdmission,
	}
	c.remainingSlabPages.Store(int64(entries))
	c.remainingCOWCerts.Store(int64(entries))
	for s := 0; s < leafPageReadCacheSlabShards; s++ {
		shardCap := int64(c.slabShardCapacity(s))
		c.slabShards[s].remainingPages = shardCap
		c.cowCertShards[s].remainingCerts = shardCap
	}
	return c
}

func (c *leafPageReadCache) slabShardCapacity(shardIdx int) int {
	if c == nil || c.capacity <= 0 || c.ways <= 0 || shardIdx < 0 || shardIdx >= leafPageReadCacheSlabShards {
		return 0
	}
	fullBuckets := c.capacity / c.ways
	rem := c.capacity % c.ways
	count := fullBuckets / leafPageReadCacheSlabShards
	if shardIdx < fullBuckets%leafPageReadCacheSlabShards {
		count++
	}
	slots := count * c.ways
	if rem > 0 && fullBuckets&(leafPageReadCacheSlabShards-1) == shardIdx {
		slots += rem
	}
	return slots
}

func (c *leafPageReadCache) ensureTable() *leafPageReadCacheTable {
	if c == nil || c.capacity <= 0 || c.bucketCount <= 0 {
		return nil
	}
	if tbl := c.table.Load(); tbl != nil {
		return tbl
	}
	c.tableOnce.Do(func() {
		tbl := &leafPageReadCacheTable{
			slots:   make([]leafPageReadCacheSlot, c.capacity),
			buckets: make([]leafPageReadCacheBucket, c.bucketCount),
		}
		for i := range tbl.slots {
			tbl.slots[i].owner = c
		}
		c.table.Store(tbl)
	})
	return c.table.Load()
}

func (c *leafPageReadCache) store(ptr page.LeafLogPtr, leafPage []byte) {
	c.storeWithRecordChecksumState(ptr, leafPage, false)
}

func (c *leafPageReadCache) storeWrite(ptr page.LeafLogPtr, leafPage []byte) {
	c.storeWriteWithRecordChecksumState(ptr, leafPage, false)
}

func (c *leafPageReadCache) storeWithRecordChecksumState(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified bool) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || len(leafPage) != page.PageSize {
		return
	}
	tbl := c.ensureTable()
	if tbl == nil {
		return
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex := c.bucketIndex(key)
	bucket := &tbl.buckets[bucketIndex]
	bucket.mu.Lock()
	result, ok := c.storeInBucketLocked(tbl, bucketIndex, key, leafPage, recordChecksumVerified, false)
	if ok {
		c.resetReadMissCandidatesForStoreLocked(tbl, bucketIndex, key, result)
	}
	bucket.mu.Unlock()
	if ok {
		c.recordStore(result, key, recordChecksumVerified)
	}
}

func (c *leafPageReadCache) storeWriteWithRecordChecksumState(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified bool) {
	if c == nil {
		return
	}
	if c.writeAdmissionPolicy != LeafPageReadCacheWriteAdmissionAdaptive {
		c.storeWriteImmediateWithRecordChecksumState(ptr, leafPage, recordChecksumVerified)
		return
	}
	c.storeWriteAdaptiveWithRecordChecksumState(ptr, leafPage, recordChecksumVerified)
}

func (c *leafPageReadCache) storeWriteImmediateWithRecordChecksumState(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified bool) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || len(leafPage) != page.PageSize {
		return
	}
	tbl := c.ensureTable()
	if tbl == nil {
		return
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex := c.bucketIndex(key)
	bucket := &tbl.buckets[bucketIndex]
	if !bucket.mu.TryLock() {
		c.recordWriteAdmissionLockSkip()
		return
	}
	result, ok := c.storeInBucketLocked(tbl, bucketIndex, key, leafPage, recordChecksumVerified, true)
	if ok {
		c.resetReadMissCandidatesForStoreLocked(tbl, bucketIndex, key, result)
	}
	bucket.mu.Unlock()
	if !ok {
		c.recordWriteAdmissionLockSkip()
		return
	}
	c.recordStore(result, key, recordChecksumVerified)
}

func (c *leafPageReadCache) storeWriteAdaptiveWithRecordChecksumState(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified bool) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || len(leafPage) != page.PageSize {
		return
	}
	if !c.shouldAdmitWriteStoreAdaptive() {
		c.writeAdmissionSkips.Add(1)
		return
	}
	tbl := c.ensureTable()
	if tbl == nil {
		return
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex := c.bucketIndex(key)
	bucket := &tbl.buckets[bucketIndex]
	if !bucket.mu.TryLock() {
		c.recordWriteAdmissionLockSkip()
		return
	}
	result, ok := c.storeInBucketLocked(tbl, bucketIndex, key, leafPage, recordChecksumVerified, true)
	if ok {
		c.resetReadMissCandidatesForStoreLocked(tbl, bucketIndex, key, result)
	}
	bucket.mu.Unlock()
	if !ok {
		c.recordWriteAdmissionLockSkip()
		return
	}
	c.writeAdmissionStores.Add(1)
	c.recordStore(result, key, recordChecksumVerified)
}

func (c *leafPageReadCache) shouldAdmitWriteStoreAdaptive() bool {
	attempt := c.writeAdmissionAttempts.Add(1)
	capacity := uint64(c.capacity)
	if capacity == 0 {
		return false
	}
	warmup := capacity
	if warmup > leafPageReadCacheAdaptiveWriteWarmupMax {
		warmup = leafPageReadCacheAdaptiveWriteWarmupMax
	}
	if attempt <= warmup {
		return true
	}
	hits := c.totalHits()
	misses := c.totalMisses()
	reads := hits + misses
	if reads >= leafPageReadCacheWriteAdmissionMinReadCount && reads >= attempt && hits > 0 {
		if misses == 0 || hits >= (misses+leafPageReadCacheWriteAdmissionHitMissRatioDiv-1)/leafPageReadCacheWriteAdmissionHitMissRatioDiv {
			return true
		}
	}
	return attempt&leafPageReadCacheWriteAdmissionSampleMask == 0
}

// storeReadMiss admits read-miss pages only after a repeated miss in the same
// set-associative bucket with a matching fingerprint token in the same admission
// epoch (probabilistic under collisions). This keeps one-off sparse reads from
// copying 4KiB pages into the cache and evicting leaves that are likely to be
// reused during publish/apply.
func (c *leafPageReadCache) storeReadMiss(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified bool) bool {
	return c.storeReadMissWithAllocationPolicyAndCOWPolicy(ptr, leafPage, recordChecksumVerified, true, false, valuelog.COWReadLimits{})
}

type leafPageCOWShapeCert struct {
	shape    valuelog.COWRecordShape
	identity rootpublication.StableIdentity
	valid    bool
}

// storeReadMissWithCOWPolicy admits a read-miss page after repeated-miss
// probation and, when dictionary is true and recordChecksumVerified is true,
// publishes its COWReadLimits certificate under the same slot write lock as
// the copied bytes and recordChecksumVerified flag.
func (c *leafPageReadCache) storeReadMissWithCOWPolicy(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified, dictionary bool, limits valuelog.COWReadLimits) bool {
	return c.storeReadMissWithAllocationPolicyAndCOWPolicyAndShape(ptr, leafPage, recordChecksumVerified, true, dictionary, limits, leafPageCOWShapeCert{})
}

func (c *leafPageReadCache) storeReadMissWithCOWPolicyAndShape(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) bool {
	return c.storeReadMissWithAllocationPolicyAndCOWPolicyAndShape(ptr, leafPage, recordChecksumVerified, true, dictionary, limits, cert)
}

// storeReadMissNoAlloc follows the same probation, epoch and victim policy,
// but can only reuse page backing that already belongs to the selected slot.
func (c *leafPageReadCache) storeReadMissNoAlloc(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified bool) bool {
	return c.storeReadMissWithAllocationPolicyAndCOWPolicyAndShape(ptr, leafPage, recordChecksumVerified, false, false, valuelog.COWReadLimits{}, leafPageCOWShapeCert{})
}

func (c *leafPageReadCache) storeReadMissWithAllocationPolicy(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified, allowAllocation bool) bool {
	return c.storeReadMissWithAllocationPolicyAndCOWPolicyAndShape(ptr, leafPage, recordChecksumVerified, allowAllocation, false, valuelog.COWReadLimits{}, leafPageCOWShapeCert{})
}

func (c *leafPageReadCache) storeReadMissWithAllocationPolicyAndCOWPolicy(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified, allowAllocation, dictionary bool, limits valuelog.COWReadLimits) bool {
	return c.storeReadMissWithAllocationPolicyAndCOWPolicyAndShape(ptr, leafPage, recordChecksumVerified, allowAllocation, dictionary, limits, leafPageCOWShapeCert{})
}

func (c *leafPageReadCache) admitVerifiedWithShape(ptr page.LeafLogPtr, verifiedPage []byte, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) bool {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || len(verifiedPage) != page.PageSize {
		return false
	}
	if dictionary && !cowReadPolicyAllows(limits, limits) {
		return false
	}
	tbl := c.ensureTable()
	if tbl == nil {
		return false
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		if !slot.mu.TryLock() {
			break
		}
		if slot.valid && slot.key == key {
			if !c.disabled.Load() && bytes.Equal(slot.data, verifiedPage) {
				if cert.valid && slot.cowCert == nil {
					if fast := c.tryAllocCOWShapeCertFastForBucket(bucketIndex); fast != nil {
						slot.cowCert = fast
					} else {
						slot.mu.Unlock()
						newCert, certGen, fromBudget := c.allocCOWShapeCertForBucket(bucketIndex)
						if !slot.mu.TryLock() {
							if fromBudget {
								c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
							}
							break
						}
						if !slot.valid || slot.key != key {
							slot.mu.Unlock()
							if fromBudget {
								c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
							}
							continue
						}
						if c.disabled.Load() || !bytes.Equal(slot.data, verifiedPage) {
							slot.mu.Unlock()
							if fromBudget {
								c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
							}
							return false
						}
						if slot.cowCert == nil && (!fromBudget || c.cowCertGenCurrent(bucketIndex, certGen)) {
							if newCert == nil {
								slot.mu.Unlock()
								break
							}
							slot.cowCert = newCert
						} else if fromBudget {
							c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
						}
					}
				}
				slot.recordChecksumVerified = true
				if dictionary && !cowReadPolicyAllows(slot.cowReadPolicy, limits) {
					slot.cowReadPolicy = limits
				}
				if cert.valid {
					slot.setCOWShapeCertLocked(cert)
				}
				slot.mu.Unlock()
				return true
			}
			slot.mu.Unlock()
			return false
		}
		slot.mu.Unlock()
	}
	return c.storeReadMissBucketWithCOWPolicyAndShape(tbl, bucketIndex, key, keyFP, verifiedPage, true, true, dictionary, limits, cert)
}

func (c *leafPageReadCache) storeReadMissWithAllocationPolicyAndCOWPolicyAndShape(ptr page.LeafLogPtr, leafPage []byte, recordChecksumVerified, allowAllocation, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) bool {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || len(leafPage) != page.PageSize {
		return false
	}
	if dictionary && !cowReadPolicyAllows(limits, limits) {
		return false
	}
	tbl := c.ensureTable()
	if tbl == nil {
		return false
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	return c.storeReadMissBucketWithCOWPolicyAndShape(tbl, bucketIndex, key, keyFP, leafPage, recordChecksumVerified, allowAllocation, dictionary, limits, cert)
}

func (c *leafPageReadCache) storeReadMissBucketWithCOWPolicyAndShape(tbl *leafPageReadCacheTable, bucketIndex int, key leafPageReadCacheKey, keyFP uint64, leafPage []byte, recordChecksumVerified, allowAllocation, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) bool {
	bucket := &tbl.buckets[bucketIndex]

	fp := leafPageReadMissFingerprint(key)
	epoch, repeated := bucket.observeReadMissCandidate(fp)
	if !repeated {
		c.readMissAdmissionSkips.Add(1)
		return false
	}

	// Read-miss cache admission is best effort. If this bucket is currently under
	// store contention, skip admission rather than queuing behind a writer in the
	// random-read miss hot path.
	if !bucket.mu.TryLock() {
		c.recordReadMissAdmissionLockSkip()
		return false
	}
	defer bucket.mu.Unlock()

	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		if !slot.mu.TryRLock() {
			c.recordReadMissAdmissionLockSkip()
			return false
		}
		if slot.valid && slot.key == key {
			shapeOK := !cert.valid || (slot.cowCert != nil && slot.cowCert.valid && slot.cowCert.identity == cert.identity)
			if !dictionary && shapeOK {
				slot.markRecent()
				ok := !recordChecksumVerified || slot.recordChecksumVerified
				slot.mu.RUnlock()
				return ok
			}
			if dictionary && shapeOK && slot.recordChecksumVerified && cowReadPolicyAllows(slot.cowReadPolicy, limits) {
				slot.markRecent()
				slot.mu.RUnlock()
				return true
			}
			slot.mu.RUnlock()
			if !slot.mu.TryLock() {
				c.recordReadMissAdmissionLockSkip()
				return false
			}
			if slot.valid && slot.key == key {
				if !c.disabled.Load() && bytes.Equal(slot.data, leafPage) && (recordChecksumVerified || slot.recordChecksumVerified) {
					if cert.valid && slot.cowCert == nil {
						if fast := c.tryAllocCOWShapeCertFastForBucket(bucketIndex); fast != nil {
							slot.cowCert = fast
						} else {
							slot.mu.Unlock()
							newCert, certGen, fromBudget := c.allocCOWShapeCertForBucket(bucketIndex)
							if !slot.mu.TryLock() {
								if fromBudget {
									c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
								}
								c.recordReadMissAdmissionLockSkip()
								return false
							}
							if !slot.valid || slot.key != key || c.disabled.Load() || !bytes.Equal(slot.data, leafPage) || !(recordChecksumVerified || slot.recordChecksumVerified) {
								slot.mu.Unlock()
								if fromBudget {
									c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
								}
								return false
							}
							if slot.cowCert == nil && (!fromBudget || c.cowCertGenCurrent(bucketIndex, certGen)) {
								if newCert == nil {
									slot.mu.Unlock()
									c.recordReadMissAdmissionLockSkip()
									return false
								}
								slot.cowCert = newCert
							} else if fromBudget {
								c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
							}
						}
					}
					if recordChecksumVerified {
						slot.recordChecksumVerified = true
					}
					if dictionary && !cowReadPolicyAllows(slot.cowReadPolicy, limits) {
						slot.cowReadPolicy = limits
					}
					if cert.valid && slot.recordChecksumVerified {
						slot.setCOWShapeCertLocked(cert)
					}
					slot.markRecent()
					slot.mu.Unlock()
					return true
				}
				slot.mu.Unlock()
				return false
			}
			slot.mu.Unlock()
			continue
		}
		slot.mu.RUnlock()
	}

	if !bucket.readMissCandidateStillCurrent(fp, epoch) {
		// A writer/read race can repurpose this bucket between miss observation and
		// lock acquisition. Candidate mismatches include epoch resets and same-epoch
		// candidate churn under concurrent misses.
		c.readMissAdmissionCandidateSkips.Add(1)
		return false
	}
	if c.disabled.Load() {
		return false
	}
	slot, ok := c.lockVictimSlotLocked(tbl, bucketIndex, true)
	if !ok {
		c.recordReadMissAdmissionLockSkip()
		return false
	}
	result, ok := c.storeInSelectedSlotAndUnlock(bucketIndex, slot, key, leafPage, recordChecksumVerified, true, allowAllocation, dictionary, limits, cert)
	if !ok {
		if result.backingUnavailable {
			c.readMissAdmissionSkips.Add(1)
		} else {
			c.recordReadMissAdmissionLockSkip()
		}
		return false
	}
	c.resetReadMissCandidatesForStoreLocked(tbl, bucketIndex, key, result)
	c.readMissAdmissionStores.Add(1)
	c.recordStore(result, key, recordChecksumVerified)
	return true
}

type leafPageReadCacheStoreResult struct {
	wasValid           bool
	backingUnavailable bool
	prevKey            leafPageReadCacheKey
}

func (c *leafPageReadCache) storeInBucketLocked(tbl *leafPageReadCacheTable, bucketIndex int, key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified, nonBlocking bool) (leafPageReadCacheStoreResult, bool) {
	return c.storeInBucketWithAllocationPolicyAndCOWPolicyLocked(tbl, bucketIndex, key, leafPage, recordChecksumVerified, nonBlocking, true, false, valuelog.COWReadLimits{}, leafPageCOWShapeCert{})
}

func (c *leafPageReadCache) storeInBucketWithAllocationPolicyLocked(tbl *leafPageReadCacheTable, bucketIndex int, key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified, nonBlocking, allowAllocation bool) (leafPageReadCacheStoreResult, bool) {
	return c.storeInBucketWithAllocationPolicyAndCOWPolicyLocked(tbl, bucketIndex, key, leafPage, recordChecksumVerified, nonBlocking, allowAllocation, false, valuelog.COWReadLimits{}, leafPageCOWShapeCert{})
}

func (c *leafPageReadCache) storeInBucketWithAllocationPolicyAndCOWPolicyLocked(tbl *leafPageReadCacheTable, bucketIndex int, key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified, nonBlocking, allowAllocation, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) (leafPageReadCacheStoreResult, bool) {
	keyFP := leafPageReadCacheKeyFingerprint(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		if !lockLeafPageReadCacheSlot(slot, nonBlocking) {
			return leafPageReadCacheStoreResult{}, false
		}
		if slot.valid && slot.key == key {
			return c.storeInSelectedSlotAndUnlock(bucketIndex, slot, key, leafPage, recordChecksumVerified, nonBlocking, allowAllocation, dictionary, limits, cert)
		}
		slot.mu.Unlock()
	}

	slot, ok := c.lockVictimSlotLocked(tbl, bucketIndex, nonBlocking)
	if !ok {
		return leafPageReadCacheStoreResult{}, false
	}
	return c.storeInSelectedSlotAndUnlock(bucketIndex, slot, key, leafPage, recordChecksumVerified, nonBlocking, allowAllocation, dictionary, limits, cert)
}

func (c *leafPageReadCache) storeInSelectedSlotAndUnlock(
	bucketIndex int,
	slot *leafPageReadCacheSlot,
	key leafPageReadCacheKey,
	leafPage []byte,
	recordChecksumVerified, nonBlocking, allowAllocation, dictionary bool,
	limits valuelog.COWReadLimits,
	cert leafPageCOWShapeCert,
) (leafPageReadCacheStoreResult, bool) {
	needBacking := cap(slot.data) < page.PageSize
	if needBacking && !allowAllocation {
		slot.mu.Unlock()
		return leafPageReadCacheStoreResult{backingUnavailable: true}, false
	}
	needCert := cert.valid && recordChecksumVerified && !c.disabled.Load() && slot.cowCert == nil
	if needBacking || needCert {
		// Release slot.mu before allocating backing/cert slabs so readers are
		// never blocked on slot.mu during slab allocation or zeroing.
		// bucket.mu remains held, preserving lock ordering and preventing any
		// concurrent eviction, clear, or overwrite of this slot.
		slot.mu.Unlock()

		var (
			buf           []byte
			bufGen        uint64
			bufFromBudget bool
			newCert       *leafPageCOWShapeCert
			certGen       uint64
			certBudget    bool
		)
		if needBacking {
			buf, bufGen, bufFromBudget = c.allocBackingPageForBucket(bucketIndex)
		}
		if needCert {
			newCert, certGen, certBudget = c.allocCOWShapeCertForBucket(bucketIndex)
		}

		if !lockLeafPageReadCacheSlot(slot, nonBlocking) {
			if bufFromBudget {
				c.recycleBackingPageForBucket(bucketIndex, buf, bufGen)
			}
			if certBudget {
				c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
			}
			return leafPageReadCacheStoreResult{}, false
		}
		if buf != nil {
			if cap(slot.data) < page.PageSize && (!bufFromBudget || c.slabGenCurrent(bucketIndex, bufGen)) {
				if bufFromBudget {
					slot.data = buf
					c.backingBytes.Add(page.PageSize)
				}
			} else if bufFromBudget {
				c.recycleBackingPageForBucket(bucketIndex, buf, bufGen)
			}
		}
		if newCert != nil {
			if slot.cowCert == nil && (!certBudget || c.cowCertGenCurrent(bucketIndex, certGen)) {
				if certBudget {
					slot.cowCert = newCert
				}
			} else if certBudget {
				c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
			}
		}
	}
	if cap(slot.data) < page.PageSize {
		slot.mu.Unlock()
		return leafPageReadCacheStoreResult{backingUnavailable: true}, false
	}
	// Never allow storeIntoBackingWithCOWPolicyLocked to allocate or install an
	// unbudgeted shape cert under slot.mu if no budgeted cert was attached.
	storeCert := cert
	if slot.cowCert == nil {
		storeCert = leafPageCOWShapeCert{}
	}
	result := slot.storeIntoBackingWithCOWPolicyLocked(key, leafPage, recordChecksumVerified, dictionary, limits, storeCert)
	slot.mu.Unlock()
	return result, true
}

func (c *leafPageReadCache) lockVictimSlotLocked(tbl *leafPageReadCacheTable, bucketIndex int, nonBlocking bool) (*leafPageReadCacheSlot, bool) {
	start, end := c.bucketRange(bucketIndex)
	bucket := &tbl.buckets[bucketIndex]
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != 0 {
			continue
		}
		if !lockLeafPageReadCacheSlot(slot, nonBlocking) {
			continue
		}
		if !slot.valid {
			bucket.clockHand = uint32((i - start + 1) % (end - start))
			return slot, true
		}
		slot.mu.Unlock()
	}

	n := end - start
	if n <= 0 {
		return nil, false
	}
	hand := int(bucket.clockHand % uint32(n))
	for pass := 0; pass < 2; pass++ {
		firstVerifiedIdx := -1
		for step := 0; step < n; step++ {
			idx := start + (hand+step)%n
			slot := &tbl.slots[idx]
			if pass == 0 && slot.recent.Swap(false) {
				continue
			}
			if !lockLeafPageReadCacheSlot(slot, nonBlocking) {
				continue
			}
			if !slot.recordChecksumVerified {
				bucket.clockHand = uint32((idx - start + 1) % n)
				return slot, true
			}
			slot.mu.Unlock()
			if firstVerifiedIdx < 0 {
				firstVerifiedIdx = idx
			}
		}
		if firstVerifiedIdx >= 0 {
			slot := &tbl.slots[firstVerifiedIdx]
			if lockLeafPageReadCacheSlot(slot, nonBlocking) {
				bucket.clockHand = uint32((firstVerifiedIdx - start + 1) % n)
				return slot, true
			}
		}
	}

	if nonBlocking {
		for step := 0; step < n; step++ {
			idx := start + (hand+step)%n
			slot := &tbl.slots[idx]
			if !slot.mu.TryLock() {
				continue
			}
			bucket.clockHand = uint32((idx - start + 1) % n)
			return slot, true
		}
		return nil, false
	}

	idx := start + hand
	slot := &tbl.slots[idx]
	slot.mu.Lock()
	bucket.clockHand = uint32((hand + 1) % n)
	return slot, true
}

func lockLeafPageReadCacheSlot(slot *leafPageReadCacheSlot, nonBlocking bool) bool {
	if nonBlocking {
		return slot.mu.TryLock()
	}
	slot.mu.Lock()
	return true
}

func (s *leafPageReadCacheSlot) storeLocked(key leafPageReadCacheKey, leafPage []byte) leafPageReadCacheStoreResult {
	return s.storeLockedWithRecordChecksumState(key, leafPage, false)
}

func (s *leafPageReadCacheSlot) storeLockedWithRecordChecksumState(key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified bool) leafPageReadCacheStoreResult {
	return s.storeLockedWithRecordChecksumAndCOWPolicy(key, leafPage, recordChecksumVerified, false, valuelog.COWReadLimits{}, leafPageCOWShapeCert{})
}

func (s *leafPageReadCacheSlabShard) carveLocked() ([]byte, bool) {
	if n := len(s.freePages); n > 0 {
		buf := s.freePages[n-1]
		s.freePages[n-1] = nil
		s.freePages = s.freePages[:n-1]
		return buf, true
	}
	if int(s.slabPos)+page.PageSize > len(s.slab) {
		if n := len(s.reserve); n > 0 {
			s.slab = s.reserve[n-1]
			s.reserve[n-1] = nil
			s.reserve = s.reserve[:n-1]
			s.slabPos = 0
		} else {
			return nil, false
		}
	}
	off := int(s.slabPos)
	s.slabPos += page.PageSize
	return s.slab[off : off+page.PageSize : off+page.PageSize], true
}

func (s *leafPageReadCacheSlabShard) unusedPagesLocked() int64 {
	var unused int64
	if len(s.slab) > int(s.slabPos) {
		unused += int64((len(s.slab) - int(s.slabPos)) / page.PageSize)
	}
	for _, r := range s.reserve {
		unused += int64(len(r) / page.PageSize)
	}
	unused += int64(len(s.freePages))
	return unused
}

func (s *leafPageReadCacheSlabShard) wakeWaitersLocked() {
	if s.waitCh != nil {
		close(s.waitCh)
		s.waitCh = nil
	}
}

func (c *leafPageReadCache) reserveRemainingSlabPages(wantPages int64) int64 {
	if wantPages <= 0 {
		return 0
	}
	for {
		rem := c.remainingSlabPages.Load()
		if rem <= 0 {
			return 0
		}
		take := wantPages
		if take > rem {
			take = rem
		}
		if c.remainingSlabPages.CompareAndSwap(rem, rem-take) {
			return take
		}
	}
}

func (c *leafPageReadCache) allocBackingPageForBucket(bucketIndex int) ([]byte, uint64, bool) {
	if c == nil {
		return make([]byte, page.PageSize), 0, false
	}
	shard := &c.slabShards[bucketIndex&(leafPageReadCacheSlabShards-1)]
	for {
		shard.mu.Lock()
		if buf, ok := shard.carveLocked(); ok {
			gen := shard.gen
			shard.mu.Unlock()
			return buf, gen, true
		}
		if shard.remainingPages <= 0 {
			if shard.inflightPages <= 0 {
				shard.mu.Unlock()
				return nil, 0, false
			}
			ch := shard.waitCh
			if ch == nil {
				ch = make(chan struct{})
				shard.waitCh = ch
			}
			shard.mu.Unlock()
			<-ch
			continue
		}
		targetPages := int(shard.nextSlabPages)
		if targetPages <= 0 {
			targetPages = leafPageReadCacheMinShardSlabPages
		}
		wantPages := int64(targetPages)
		if wantPages > shard.remainingPages {
			wantPages = shard.remainingPages
		}
		reserved := c.reserveRemainingSlabPages(wantPages)
		if reserved <= 0 {
			if shard.inflightPages <= 0 {
				shard.mu.Unlock()
				return nil, 0, false
			}
			ch := shard.waitCh
			if ch == nil {
				ch = make(chan struct{})
				shard.waitCh = ch
			}
			shard.mu.Unlock()
			<-ch
			continue
		}
		shard.remainingPages -= reserved
		shard.inflightPages += reserved
		if targetPages < leafPageReadCacheMaxShardSlabPages {
			next := targetPages * 2
			if next > leafPageReadCacheMaxShardSlabPages {
				next = leafPageReadCacheMaxShardSlabPages
			}
			shard.nextSlabPages = int32(next)
		} else {
			shard.nextSlabPages = leafPageReadCacheMaxShardSlabPages
		}
		gen := shard.gen
		c.slabAllocatedBytes.Add(reserved * page.PageSize)
		shard.mu.Unlock()

		// Allocate and zero the backing slab completely unlocked (neither
		// shard.mu nor slot.mu is held).
		newSlab := make([]byte, int(reserved)*page.PageSize)

		shard.mu.Lock()
		shard.inflightPages -= reserved
		if shard.gen != gen {
			// clearAndReleaseBacking() ran while we allocated unlocked; discard
			// the stale slab and return its reserved pages to the new epoch.
			shard.remainingPages += reserved
			c.remainingSlabPages.Add(reserved)
			c.slabAllocatedBytes.Add(-reserved * page.PageSize)
			shard.wakeWaitersLocked()
			shard.mu.Unlock()
			continue
		}
		if int(shard.slabPos)+page.PageSize > len(shard.slab) {
			shard.slab = newSlab
			shard.slabPos = 0
		} else {
			shard.reserve = append(shard.reserve, newSlab)
		}
		shard.slabs = append(shard.slabs, newSlab)
		buf, ok := shard.carveLocked()
		shard.wakeWaitersLocked()
		shard.mu.Unlock()
		if ok {
			return buf, gen, true
		}
	}
}

func (c *leafPageReadCache) recycleBackingPageForBucket(bucketIndex int, buf []byte, gen uint64) {
	if c == nil || cap(buf) < page.PageSize {
		return
	}
	shard := &c.slabShards[bucketIndex&(leafPageReadCacheSlabShards-1)]
	shard.mu.Lock()
	if shard.gen != gen {
		shard.remainingPages++
		c.remainingSlabPages.Add(1)
		c.slabAllocatedBytes.Add(-page.PageSize)
		shard.wakeWaitersLocked()
		shard.mu.Unlock()
		return
	}
	shard.freePages = append(shard.freePages, buf[:page.PageSize:page.PageSize])
	shard.wakeWaitersLocked()
	shard.mu.Unlock()
}

func (s *leafPageReadCacheSlot) storeLockedWithRecordChecksumAndCOWPolicy(key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) leafPageReadCacheStoreResult {
	if cap(s.data) < page.PageSize {
		if s.owner != nil {
			buf, _, fromBudget := s.owner.allocBackingPageForBucket(s.owner.bucketIndex(key))
			if !fromBudget || cap(buf) < page.PageSize {
				return leafPageReadCacheStoreResult{backingUnavailable: true}
			}
			s.data = buf
			s.owner.backingBytes.Add(page.PageSize)
		} else {
			s.data = make([]byte, page.PageSize)
		}
	}
	return s.storeIntoBackingWithCOWPolicyLocked(key, leafPage, recordChecksumVerified, dictionary, limits, cert)
}

func (s *leafPageReadCacheSlot) storeWithAllocationPolicyLocked(key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified, allowAllocation bool) (leafPageReadCacheStoreResult, bool) {
	return s.storeWithAllocationPolicyAndCOWPolicyLocked(key, leafPage, recordChecksumVerified, allowAllocation, false, valuelog.COWReadLimits{}, leafPageCOWShapeCert{})
}

func (s *leafPageReadCacheSlot) storeWithAllocationPolicyAndCOWPolicyLocked(key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified, allowAllocation, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) (leafPageReadCacheStoreResult, bool) {
	if allowAllocation {
		res := s.storeLockedWithRecordChecksumAndCOWPolicy(key, leafPage, recordChecksumVerified, dictionary, limits, cert)
		if res.backingUnavailable {
			return res, false
		}
		return res, true
	}
	if cap(s.data) < page.PageSize {
		return leafPageReadCacheStoreResult{backingUnavailable: true}, false
	}
	return s.storeIntoBackingWithCOWPolicyLocked(key, leafPage, recordChecksumVerified, dictionary, limits, cert), true
}

// The caller holds the slot lock and has established sufficient existing
// backing. Keep the no-allocation copy separate from the allocating wrapper.
func (s *leafPageReadCacheSlot) storeIntoBackingLocked(key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified bool) leafPageReadCacheStoreResult {
	return s.storeIntoBackingWithCOWPolicyLocked(key, leafPage, recordChecksumVerified, false, valuelog.COWReadLimits{}, leafPageCOWShapeCert{})
}

func (s *leafPageReadCacheCOWCertShard) carveLocked() (*leafPageCOWShapeCert, bool) {
	if n := len(s.freeCerts); n > 0 {
		cert := s.freeCerts[n-1]
		s.freeCerts[n-1] = nil
		s.freeCerts = s.freeCerts[:n-1]
		*cert = leafPageCOWShapeCert{}
		return cert, true
	}
	if int(s.slabPos) >= len(s.slab) {
		if n := len(s.reserve); n > 0 {
			s.slab = s.reserve[n-1]
			s.reserve[n-1] = nil
			s.reserve = s.reserve[:n-1]
			s.slabPos = 0
		} else {
			return nil, false
		}
	}
	cert := &s.slab[int(s.slabPos)]
	s.slabPos++
	return cert, true
}

func (s *leafPageReadCacheCOWCertShard) unusedCertsLocked() int64 {
	var unused int64
	if len(s.slab) > int(s.slabPos) {
		unused += int64(len(s.slab) - int(s.slabPos))
	}
	for _, r := range s.reserve {
		unused += int64(len(r))
	}
	unused += int64(len(s.freeCerts))
	return unused
}

func (s *leafPageReadCacheCOWCertShard) wakeWaitersLocked() {
	if s.waitCh != nil {
		close(s.waitCh)
		s.waitCh = nil
	}
}

func (c *leafPageReadCache) reserveRemainingCOWCerts(want int64) int64 {
	if want <= 0 {
		return 0
	}
	for {
		rem := c.remainingCOWCerts.Load()
		if rem <= 0 {
			return 0
		}
		take := want
		if take > rem {
			take = rem
		}
		if c.remainingCOWCerts.CompareAndSwap(rem, rem-take) {
			return take
		}
	}
}

func (c *leafPageReadCache) tryAllocCOWShapeCertFastForBucket(bucketIndex int) *leafPageCOWShapeCert {
	if c == nil {
		return nil
	}
	shard := &c.cowCertShards[bucketIndex&(leafPageReadCacheSlabShards-1)]
	shard.mu.Lock()
	cert, ok := shard.carveLocked()
	shard.mu.Unlock()
	if !ok {
		return nil
	}
	return cert
}

func (c *leafPageReadCache) allocCOWShapeCertForBucket(bucketIndex int) (*leafPageCOWShapeCert, uint64, bool) {
	if c == nil {
		return new(leafPageCOWShapeCert), 0, false
	}
	shard := &c.cowCertShards[bucketIndex&(leafPageReadCacheSlabShards-1)]
	for {
		shard.mu.Lock()
		if cert, ok := shard.carveLocked(); ok {
			gen := shard.gen
			shard.mu.Unlock()
			return cert, gen, true
		}
		if shard.remainingCerts <= 0 {
			if shard.inflightCerts <= 0 {
				shard.mu.Unlock()
				return nil, 0, false
			}
			ch := shard.waitCh
			if ch == nil {
				ch = make(chan struct{})
				shard.waitCh = ch
			}
			shard.mu.Unlock()
			<-ch
			continue
		}
		targetLen := int(shard.nextSlabLen)
		if targetLen <= 0 {
			targetLen = leafPageReadCacheMinShardSlabPages
		}
		want := int64(targetLen)
		if want > shard.remainingCerts {
			want = shard.remainingCerts
		}
		reserved := c.reserveRemainingCOWCerts(want)
		if reserved <= 0 {
			if shard.inflightCerts <= 0 {
				shard.mu.Unlock()
				return nil, 0, false
			}
			ch := shard.waitCh
			if ch == nil {
				ch = make(chan struct{})
				shard.waitCh = ch
			}
			shard.mu.Unlock()
			<-ch
			continue
		}
		shard.remainingCerts -= reserved
		shard.inflightCerts += reserved
		if targetLen < leafPageReadCacheMaxShardSlabPages {
			next := targetLen * 2
			if next > leafPageReadCacheMaxShardSlabPages {
				next = leafPageReadCacheMaxShardSlabPages
			}
			shard.nextSlabLen = int32(next)
		} else {
			shard.nextSlabLen = leafPageReadCacheMaxShardSlabPages
		}
		gen := shard.gen
		c.cowCertAllocated.Add(reserved)
		shard.mu.Unlock()

		newSlab := make([]leafPageCOWShapeCert, int(reserved))

		shard.mu.Lock()
		shard.inflightCerts -= reserved
		if shard.gen != gen {
			shard.remainingCerts += reserved
			c.remainingCOWCerts.Add(reserved)
			c.cowCertAllocated.Add(-reserved)
			shard.wakeWaitersLocked()
			shard.mu.Unlock()
			continue
		}
		if int(shard.slabPos) >= len(shard.slab) {
			shard.slab = newSlab
			shard.slabPos = 0
		} else {
			shard.reserve = append(shard.reserve, newSlab)
		}
		shard.slabs = append(shard.slabs, newSlab)
		cert, ok := shard.carveLocked()
		shard.wakeWaitersLocked()
		shard.mu.Unlock()
		if ok {
			return cert, gen, true
		}
	}
}

func (c *leafPageReadCache) slabGenCurrent(bucketIndex int, gen uint64) bool {
	if c == nil {
		return true
	}
	shard := &c.slabShards[bucketIndex&(leafPageReadCacheSlabShards-1)]
	shard.mu.Lock()
	ok := shard.gen == gen
	shard.mu.Unlock()
	return ok
}

func (c *leafPageReadCache) cowCertGenCurrent(bucketIndex int, gen uint64) bool {
	if c == nil {
		return true
	}
	shard := &c.cowCertShards[bucketIndex&(leafPageReadCacheSlabShards-1)]
	shard.mu.Lock()
	ok := shard.gen == gen
	shard.mu.Unlock()
	return ok
}

func (c *leafPageReadCache) recycleCOWShapeCertForBucket(bucketIndex int, cert *leafPageCOWShapeCert, gen uint64) {
	if c == nil || cert == nil {
		return
	}
	shard := &c.cowCertShards[bucketIndex&(leafPageReadCacheSlabShards-1)]
	shard.mu.Lock()
	if shard.gen != gen {
		shard.remainingCerts++
		c.remainingCOWCerts.Add(1)
		c.cowCertAllocated.Add(-1)
		shard.wakeWaitersLocked()
		shard.mu.Unlock()
		return
	}
	*cert = leafPageCOWShapeCert{}
	shard.freeCerts = append(shard.freeCerts, cert)
	shard.wakeWaitersLocked()
	shard.mu.Unlock()
}

func (s *leafPageReadCacheSlot) setCOWShapeCertLocked(cert leafPageCOWShapeCert) {
	if s.cowCert == nil {
		if s.owner != nil {
			// Owned slots must only attach budgeted certs pre-allocated outside
			// slot.mu; never allocate under slot.mu or fall back to an
			// unbudgeted heap cert (clearAndReleaseBacking credits every
			// non-nil slot.cowCert back to remainingCOWCerts). When no cert
			// was available, leave s.cowCert nil so getVerifiedCOWViewLocked
			// safely falls back to full inspection.
			return
		}
		s.cowCert = new(leafPageCOWShapeCert)
	}
	*s.cowCert = cert
}

func (s *leafPageReadCacheSlot) clearCOWShapeCertLocked() {
	if s.cowCert != nil {
		*s.cowCert = leafPageCOWShapeCert{}
	}
}

func (s *leafPageReadCacheSlot) storeIntoBackingWithCOWPolicyLocked(key leafPageReadCacheKey, leafPage []byte, recordChecksumVerified, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) leafPageReadCacheStoreResult {
	result := leafPageReadCacheStoreResult{
		wasValid: s.valid,
		prevKey:  s.key,
	}
	s.data = s.data[:page.PageSize]
	copy(s.data, leafPage)
	s.key = key
	s.valid = true
	s.recordChecksumVerified = recordChecksumVerified
	if dictionary && recordChecksumVerified && (s.owner == nil || !s.owner.disabled.Load()) && cowReadPolicyAllows(limits, limits) {
		s.cowReadPolicy = limits
	} else {
		s.cowReadPolicy = valuelog.COWReadLimits{}
	}
	if cert.valid && recordChecksumVerified && (s.owner == nil || !s.owner.disabled.Load()) {
		s.setCOWShapeCertLocked(cert)
	} else {
		s.clearCOWShapeCertLocked()
	}
	s.pageChecksumVerified.Store(false)
	s.copiedPageChecksumVerified.Store(false)
	s.recent.Store(true)
	s.keyFP.Store(leafPageReadCacheKeyFingerprint(key))
	return result
}

// observeReadMissCandidate implements the read-miss admission state machine for
// one cache-bucket candidate lane:
//   - odd lane epoch values mean reset in progress (lane unstable),
//   - even values mean stable epoch (candidate token can be observed/published),
//   - repeated=true is only returned when the token matches in a stable epoch
//     without crossing into a newer stable epoch mid-observation.
//
// Each bucket has one candidate lane per cache way. That keeps read-miss
// admission non-blocking while avoiding the old direct-map behavior where every
// key colliding in a slot constantly overwrote one shared probation token.
// The multiple epoch reads fence reset races; bounded retry counters ensure this
// path eventually gives up and reports non-repeated under heavy contention.
func (b *leafPageReadCacheBucket) observeReadMissCandidate(fp uint64) (epoch uint64, repeated bool) {
	return b.readMissCandidateLane(fp).observeReadMissCandidate(fp)
}

func (l *leafPageReadMissAdmissionLane) observeReadMissCandidate(fp uint64) (epoch uint64, repeated bool) {
	totalSpins := 0
	oddEpochSpins := 0
	stableEpochSpins := 0
	lastStableEpoch := uint64(0)
	haveStableEpoch := false
	observedEpochAdvance := false
	for {
		totalSpins++
		if totalSpins >= maxReadMissTotalSpins {
			return epoch, false
		}
		epoch = l.epoch.Load()
		if epoch&1 != 0 {
			// Writer is resetting this lane's admission candidate.
			oddEpochSpins++
			if oddEpochSpins >= maxReadMissOddEpochSpins {
				return epoch, false
			}
			runtime.Gosched()
			continue
		}
		oddEpochSpins = 0
		if !haveStableEpoch {
			lastStableEpoch = epoch
			haveStableEpoch = true
		} else if epoch != lastStableEpoch {
			// Crossing into a new stable epoch means this observer raced a reset.
			// Treat subsequent matches as first-miss observations in the new epoch.
			lastStableEpoch = epoch
			stableEpochSpins = 0
			observedEpochAdvance = true
		}
		candidateToken := readMissCandidateToken(fp, epoch)
		candidate := l.candidateFP.Load()
		if candidate == candidateToken {
			if l.epoch.Load() == epoch {
				if observedEpochAdvance {
					return epoch, false
				}
				return epoch, true
			}
		} else if l.epoch.Load() == epoch {
			if observedEpochAdvance {
				return epoch, false
			}
			if l.candidateFP.CompareAndSwap(candidate, candidateToken) {
				if l.epoch.Load() == epoch {
					return epoch, false
				}
				// Epoch-scoped tokens fence stale publishes: even if this CAS raced
				// with reset and landed in a newer epoch, token mismatch prevents
				// first-miss admission in the newer epoch.
			}
		}
		stableEpochSpins++
		if stableEpochSpins >= maxReadMissStableEpochSpins {
			return epoch, false
		}
		if stableEpochSpins&15 == 0 {
			runtime.Gosched()
		}
	}
}

func (b *leafPageReadCacheBucket) readMissCandidateStillCurrent(fp, epoch uint64) bool {
	return b.readMissCandidateLane(fp).readMissCandidateStillCurrent(fp, epoch)
}

func (l *leafPageReadMissAdmissionLane) readMissCandidateStillCurrent(fp, epoch uint64) bool {
	if epoch&1 != 0 {
		return false
	}
	return l.epoch.Load() == epoch && l.candidateFP.Load() == readMissCandidateToken(fp, epoch)
}

func (b *leafPageReadCacheBucket) readMissCandidateLane(fp uint64) *leafPageReadMissAdmissionLane {
	return &b.readMissCandidates[leafPageReadMissCandidateLaneIndex(fp)]
}

func leafPageReadMissCandidateLaneIndex(fp uint64) int {
	return int(fp % leafPageReadCacheWays)
}

func (b *leafPageReadCacheBucket) resetReadMissCandidateLocked() {
	for i := range b.readMissCandidates {
		b.readMissCandidates[i].resetReadMissCandidateLocked()
	}
}

func (b *leafPageReadCacheBucket) resetReadMissCandidateFingerprintLocked(fp uint64) {
	b.readMissCandidateLane(fp).resetReadMissCandidateLocked()
}

func (l *leafPageReadMissAdmissionLane) resetReadMissCandidateLocked() {
	// Mark reset in-progress, clear candidate, then publish the next stable epoch.
	// observeReadMissCandidate() only accepts even (stable) epochs.
	start := l.epoch.Load()
	if start&1 != 0 {
		start++
	}
	l.epoch.Store(start + 1)
	l.candidateFP.Store(0)
	l.epoch.Store(start + 2)
}

func (c *leafPageReadCache) resetReadMissCandidatesForStoreLocked(tbl *leafPageReadCacheTable, bucketIndex int, key leafPageReadCacheKey, result leafPageReadCacheStoreResult) {
	bucket := &tbl.buckets[bucketIndex]
	if result.wasValid && result.prevKey != key {
		bucket.resetReadMissCandidateLocked()
		return
	}
	bucket.resetReadMissCandidateFingerprintLocked(leafPageReadMissFingerprint(key))
	if !result.wasValid && !c.bucketHasInvalidLocked(tbl, bucketIndex) {
		bucket.resetReadMissCandidateLocked()
	}
}

func (c *leafPageReadCache) bucketHasInvalidLocked(tbl *leafPageReadCacheTable, bucketIndex int) bool {
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		if !tbl.slots[i].valid {
			return true
		}
	}
	return false
}

func (c *leafPageReadCache) recordStore(result leafPageReadCacheStoreResult, key leafPageReadCacheKey, recordChecksumVerified bool) {
	c.stores.Add(1)
	if recordChecksumVerified {
		c.recordChecksumVerifiedStores.Add(1)
	}
	switch {
	case !result.wasValid:
		c.entries.Add(1)
	case result.prevKey != key:
		c.evictions.Add(1)
		if c.entries.Load() < uint64(c.capacity) {
			c.conflictEvictions.Add(1)
		} else {
			c.capacityEvictions.Add(1)
		}
	}
}

func (c *leafPageReadCache) recordReadMissAdmissionLockSkip() {
	c.readMissAdmissionSkips.Add(1)
	c.readMissAdmissionLockSkips.Add(1)
}

func (c *leafPageReadCache) recordWriteAdmissionLockSkip() {
	c.writeAdmissionSkips.Add(1)
	c.writeAdmissionLockSkips.Add(1)
}

func (c *leafPageReadCache) get(ptr page.LeafLogPtr) ([]byte, bool) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 {
		return nil, false
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	tbl := c.table.Load()
	if tbl == nil {
		c.recordMiss(keyFP)
		return nil, false
	}
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		slot.mu.RLock()
		if !slot.valid || slot.key != key {
			slot.mu.RUnlock()
			continue
		}
		state := leafPageReadCacheState{RecordChecksumVerified: slot.recordChecksumVerified, CacheEntryPresent: true, PageChecksumVerified: slot.pageChecksumVerified.Load()}
		data := cloneLeafPageReadCacheData(slot.data)
		slot.markRecent()
		slot.mu.RUnlock()
		c.recordHitState(keyFP, state)
		return data, true
	}
	c.recordMiss(keyFP)
	return nil, false
}

func (c *leafPageReadCache) getTo(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, bool) {
	data, usedDst, _, ok := c.getToWithState(ptr, dst)
	return data, usedDst, ok
}

type leafPageReadCacheState struct {
	RecordChecksumVerified bool
	CacheEntryPresent      bool
	PageChecksumVerified   bool
}

func (c *leafPageReadCache) getToWithState(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, leafPageReadCacheState, bool) {
	return c.getToWithRecordPolicy(ptr, dst, false)
}

// A bounded COW read may only reuse bytes whose record CRC was checked. Unlike
// ordinary tree reads it cannot accept write-origin or unchecked read entries.
func (c *leafPageReadCache) getToWithRecordPolicy(ptr page.LeafLogPtr, dst []byte, requireVerified bool) ([]byte, bool, leafPageReadCacheState, bool) {
	return c.getToWithCOWPolicy(ptr, dst, requireVerified, valuelog.COWReadLimits{})
}

// peekToWithState serves cache hits (updating recent and checksum hit counters)
// without recording misses on a cache miss. Used by range/iterator scans so
// cold sequential scans never inflate misses or poison adaptive admission.
func (c *leafPageReadCache) peekToWithState(ptr page.LeafLogPtr, dst []byte) ([]byte, bool, leafPageReadCacheState, bool) {
	return c.getToWithCOWPolicyInternal(ptr, dst, false, valuelog.COWReadLimits{}, false)
}

// A nonzero caller policy additionally requires credit from an actual bounded
// dictionary decode. No canonical-policy exception may bypass that credit.
func (c *leafPageReadCache) getToWithCOWPolicy(ptr page.LeafLogPtr, dst []byte, requireVerified bool, limits valuelog.COWReadLimits) ([]byte, bool, leafPageReadCacheState, bool) {
	return c.getToWithCOWPolicyInternal(ptr, dst, requireVerified, limits, true)
}

func (c *leafPageReadCache) getToWithCOWPolicyInternal(ptr page.LeafLogPtr, dst []byte, requireVerified bool, limits valuelog.COWReadLimits, recordMissOnMiss bool) ([]byte, bool, leafPageReadCacheState, bool) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 {
		return nil, false, leafPageReadCacheState{}, false
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	tbl := c.table.Load()
	if tbl == nil {
		if recordMissOnMiss {
			c.recordMiss(keyFP)
		}
		return nil, false, leafPageReadCacheState{}, false
	}
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		slot.mu.RLock()
		if !slot.valid || slot.key != key {
			slot.mu.RUnlock()
			continue
		}
		if (requireVerified && (c.disabled.Load() || !slot.recordChecksumVerified || cap(dst) < len(slot.data))) ||
			(limits != (valuelog.COWReadLimits{}) && !cowReadPolicyAllows(slot.cowReadPolicy, limits)) {
			slot.mu.RUnlock()
			if recordMissOnMiss {
				c.recordMiss(keyFP)
			}
			return nil, false, leafPageReadCacheState{}, false
		}
		state := leafPageReadCacheState{RecordChecksumVerified: slot.recordChecksumVerified, CacheEntryPresent: true}
		if requireVerified {
			state.PageChecksumVerified = slot.copiedPageChecksumVerified.Load()
		} else {
			state.PageChecksumVerified = slot.pageChecksumVerified.Load()
		}
		if cap(dst) >= len(slot.data) {
			out := dst[:len(slot.data)]
			copy(out, slot.data)
			slot.markRecent()
			slot.mu.RUnlock()
			c.recordHitState(keyFP, state)
			return out, true, state, true
		}
		data := cloneLeafPageReadCacheData(slot.data)
		slot.markRecent()
		slot.mu.RUnlock()
		c.recordHitState(keyFP, state)
		return data, false, state, true
	}
	if recordMissOnMiss {
		c.recordMiss(keyFP)
	}
	return nil, false, leafPageReadCacheState{}, false
}

// markCopiedPageChecksumVerified follows CRC and type validation of a bounded
// copy. Publish only if the current slot still owns those exact verified bytes.
func (c *leafPageReadCache) markCopiedPageChecksumVerified(ptr page.LeafLogPtr, verifiedPage []byte) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || len(verifiedPage) != page.PageSize {
		return
	}
	tbl := c.table.Load()
	if tbl == nil {
		return
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		if !slot.mu.TryRLock() {
			return
		}
		if slot.valid && slot.key == key {
			if slot.recordChecksumVerified && !c.disabled.Load() && bytes.Equal(slot.data, verifiedPage) {
				slot.copiedPageChecksumVerified.Store(true)
				slot.MarkLeafLogPageViewChecksumVerified()
			}
			slot.mu.RUnlock()
			return
		}
		slot.mu.RUnlock()
	}
}

// cowReadPolicyAllows keeps one complete certificate; incomparable policies
// must never be synthesized from successful reads with different limits.
func cowReadPolicyAllows(credit, caller valuelog.COWReadLimits) bool {
	return credit.MaxRecordBytes != 0 && credit.MaxRawBytes != 0 && credit.MaxValueBytes != 0 &&
		caller.MaxRecordBytes >= credit.MaxRecordBytes && caller.MaxRawBytes >= credit.MaxRawBytes && caller.MaxValueBytes >= credit.MaxValueBytes
}

// markCOWReadPolicy follows a successful full CRC-verified dictionary decode.
// An intervening overwrite can only lose credit: it must match both the exact
// key and copied bytes, and the slot must still have record verification.
func (c *leafPageReadCache) markCOWReadPolicy(ptr page.LeafLogPtr, verifiedPage []byte, limits valuelog.COWReadLimits) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || !cowReadPolicyAllows(limits, limits) {
		return
	}
	tbl := c.table.Load()
	if tbl == nil {
		return
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, fp := c.bucketIndexAndKeyFP(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != fp {
			continue
		}
		if !slot.mu.TryLock() {
			return
		}
		if slot.valid && slot.key == key && slot.recordChecksumVerified && !c.disabled.Load() && bytes.Equal(slot.data, verifiedPage) {
			// Keep an existing stricter certificate; otherwise retain this actual one.
			if !cowReadPolicyAllows(slot.cowReadPolicy, limits) {
				slot.cowReadPolicy = limits
			}
			slot.mu.Unlock()
			return
		}
		slot.mu.Unlock()
	}
}

// markRecordChecksumVerified upgrades only an existing byte-identical entry
// after the original reader has fully verified and decoded the same record.
// A concurrent eviction/rewrite or maintenance bypass simply loses the upgrade.
// No slot/backing is created, and page-checksum state remains independent.
func (c *leafPageReadCache) markRecordChecksumVerified(ptr page.LeafLogPtr, verifiedPage []byte) {
	c.markRecordChecksumVerifiedWithLockPolicy(ptr, verifiedPage, false)
}

func (c *leafPageReadCache) markRecordChecksumVerifiedWithLockPolicy(ptr page.LeafLogPtr, verifiedPage []byte, nonBlocking bool) bool {
	return c.markRecordChecksumVerifiedAndCOWPolicyWithLockPolicy(ptr, verifiedPage, nonBlocking, false, valuelog.COWReadLimits{})
}

// markRecordChecksumVerifiedAndCOWPolicyWithLockPolicy upgrades an existing
// byte-identical entry under a single slot write lock and bytes.Equal check,
// setting recordChecksumVerified and (when dictionary is true) crediting
// limits unless the slot already holds a stricter certificate.
func (c *leafPageReadCache) markRecordChecksumVerifiedAndCOWPolicyWithLockPolicy(ptr page.LeafLogPtr, verifiedPage []byte, nonBlocking, dictionary bool, limits valuelog.COWReadLimits) bool {
	return c.markRecordChecksumVerifiedAndCOWPolicyWithShape(ptr, verifiedPage, nonBlocking, dictionary, limits, leafPageCOWShapeCert{})
}

func (c *leafPageReadCache) markRecordChecksumVerifiedAndCOWPolicyWithShape(ptr page.LeafLogPtr, verifiedPage []byte, nonBlocking, dictionary bool, limits valuelog.COWReadLimits, cert leafPageCOWShapeCert) bool {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || len(verifiedPage) != page.PageSize {
		return false
	}
	if dictionary && !cowReadPolicyAllows(limits, limits) {
		return false
	}
	tbl := c.table.Load()
	if tbl == nil {
		return false
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		if !lockLeafPageReadCacheSlot(slot, nonBlocking) {
			return false
		}
		if slot.valid && slot.key == key && !c.disabled.Load() && bytes.Equal(slot.data, verifiedPage) {
			if cert.valid && slot.cowCert == nil {
				if fast := c.tryAllocCOWShapeCertFastForBucket(bucketIndex); fast != nil {
					slot.cowCert = fast
				} else {
					slot.mu.Unlock()
					newCert, certGen, fromBudget := c.allocCOWShapeCertForBucket(bucketIndex)
					if !lockLeafPageReadCacheSlot(slot, nonBlocking) {
						if fromBudget {
							c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
						}
						return false
					}
					if !slot.valid || slot.key != key || c.disabled.Load() || !bytes.Equal(slot.data, verifiedPage) {
						slot.mu.Unlock()
						if fromBudget {
							c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
						}
						continue
					}
					if slot.cowCert == nil && (!fromBudget || c.cowCertGenCurrent(bucketIndex, certGen)) {
						if newCert == nil {
							slot.mu.Unlock()
							continue
						}
						slot.cowCert = newCert
					} else if fromBudget {
						c.recycleCOWShapeCertForBucket(bucketIndex, newCert, certGen)
					}
				}
			}
			slot.recordChecksumVerified = true
			if dictionary && !cowReadPolicyAllows(slot.cowReadPolicy, limits) {
				slot.cowReadPolicy = limits
			}
			if cert.valid {
				slot.setCOWShapeCertLocked(cert)
			}
			slot.mu.Unlock()
			return true
		}
		slot.mu.Unlock()
	}
	return false
}

// getVerifiedCOWViewLocked acquires a zero-copy read-locked view of a verified
// COW leaf page when its cached immutable shape and segment identity satisfy
// file/ptr/limits checks, dictionary decode credit (when DictID != 0), and
// caller codec/capability policy. On success, the caller MUST call
// slot.ReleaseLeafLogPageView() after finishing all reads from data. Any
// mismatch returns ok=false without recording a miss so the caller falls back
// to full inspection and canonical error reporting.
func (c *leafPageReadCache) getVerifiedCOWViewLocked(
	ptr page.LeafLogPtr,
	identity rootpublication.StableIdentity,
	file *valuelog.File,
	limits valuelog.COWReadLimits,
	checkShape func(valuelog.COWRecordShape) bool,
) ([]byte, *leafPageReadCacheSlot, leafPageReadCacheState, bool) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 || file == nil {
		return nil, nil, leafPageReadCacheState{}, false
	}
	tbl := c.table.Load()
	if tbl == nil {
		return nil, nil, leafPageReadCacheState{}, false
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		slot.mu.RLock()
		if !slot.valid || slot.key != key {
			slot.mu.RUnlock()
			continue
		}
		if c.disabled.Load() || !slot.recordChecksumVerified || slot.cowCert == nil || !slot.cowCert.valid || slot.cowCert.identity != identity {
			slot.mu.RUnlock()
			return nil, nil, leafPageReadCacheState{}, false
		}
		shape := slot.cowCert.shape
		if !file.ValidateCachedCOWLeafShape(ptr.ValuePtr(), shape, limits) {
			slot.mu.RUnlock()
			return nil, nil, leafPageReadCacheState{}, false
		}
		if checkShape != nil && !checkShape(shape) {
			slot.mu.RUnlock()
			return nil, nil, leafPageReadCacheState{}, false
		}
		var state leafPageReadCacheState
		if shape.DictID != 0 {
			if !cowReadPolicyAllows(limits, limits) || !cowReadPolicyAllows(slot.cowReadPolicy, limits) {
				slot.mu.RUnlock()
				return nil, nil, leafPageReadCacheState{}, false
			}
			// Dictionary leaves never carry a reusable page-checksum proof.
			state = leafPageReadCacheState{}
		} else {
			state = leafPageReadCacheState{
				RecordChecksumVerified: true,
				CacheEntryPresent:      true,
				PageChecksumVerified:   slot.copiedPageChecksumVerified.Load(),
			}
		}
		data := slot.data
		slot.markRecent()
		c.recordHitState(keyFP, state)
		return data, slot, state, true
	}
	return nil, nil, leafPageReadCacheState{}, false
}

func (c *leafPageReadCache) getViewLocked(ptr page.LeafLogPtr) ([]byte, *leafPageReadCacheSlot, bool) {
	data, slot, _, ok := c.getViewLockedWithState(ptr)
	return data, slot, ok
}

func (c *leafPageReadCache) getViewLockedWithState(ptr page.LeafLogPtr) ([]byte, *leafPageReadCacheSlot, leafPageReadCacheState, bool) {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 {
		return nil, nil, leafPageReadCacheState{}, false
	}
	tbl := c.table.Load()
	if tbl == nil {
		return nil, nil, leafPageReadCacheState{}, false
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		slot.mu.RLock()
		if !slot.valid || slot.key != key {
			slot.mu.RUnlock()
			continue
		}
		state := leafPageReadCacheState{RecordChecksumVerified: slot.recordChecksumVerified, CacheEntryPresent: true, PageChecksumVerified: slot.pageChecksumVerified.Load()}
		data := slot.data
		slot.markRecent()
		c.recordHitState(keyFP, state)
		return data, slot, state, true
	}
	return nil, nil, leafPageReadCacheState{}, false
}

func (c *leafPageReadCache) recordHitState(keyFP uint64, state leafPageReadCacheState) {
	stripe := &c.hitStripes[keyFP&(leafPageReadCacheHitStripes-1)]
	if state.PageChecksumVerified {
		stripe.pageChecksumVerifiedHits.Add(1)
	} else {
		stripe.pageChecksumUnverifiedHits.Add(1)
	}
}

func (c *leafPageReadCache) recordMiss(keyFP uint64) {
	c.hitStripes[keyFP&(leafPageReadCacheHitStripes-1)].misses.Add(1)
}

func (c *leafPageReadCache) markPageChecksumVerified(ptr page.LeafLogPtr) bool {
	if c == nil || c.disabled.Load() || c.capacity <= 0 || c.bucketCount <= 0 {
		return false
	}
	tbl := c.table.Load()
	if tbl == nil {
		c.pageChecksumMarkMisses.Add(1)
		return false
	}
	key := newLeafPageReadCacheKey(ptr)
	bucketIndex, keyFP := c.bucketIndexAndKeyFP(key)
	start, end := c.bucketRange(bucketIndex)
	for i := start; i < end; i++ {
		slot := &tbl.slots[i]
		if slot.keyFP.Load() != keyFP {
			continue
		}
		slot.mu.Lock()
		if !slot.valid || slot.key != key {
			slot.mu.Unlock()
			continue
		}
		if !slot.recordChecksumVerified {
			slot.mu.Unlock()
			c.pageChecksumMarkUnsafeSkips.Add(1)
			return false
		}
		if slot.pageChecksumVerified.CompareAndSwap(false, true) {
			c.pageChecksumVerifiedMarks.Add(1)
		}
		slot.mu.Unlock()
		return true
	}
	c.pageChecksumMarkMisses.Add(1)
	return false
}

func (c *leafPageReadCache) hitCounts() (verifiedHits, unverifiedHits uint64) {
	for i := range c.hitStripes {
		verifiedHits += c.hitStripes[i].pageChecksumVerifiedHits.Load()
		unverifiedHits += c.hitStripes[i].pageChecksumUnverifiedHits.Load()
	}
	return verifiedHits, unverifiedHits
}

func (c *leafPageReadCache) totalHits() uint64 {
	verifiedHits, unverifiedHits := c.hitCounts()
	return verifiedHits + unverifiedHits
}

func (c *leafPageReadCache) totalMisses() uint64 {
	total := c.misses.Load()
	for i := range c.hitStripes {
		total += c.hitStripes[i].misses.Load()
	}
	return total
}

func (c *leafPageReadCache) stats() leafPageReadCacheStats {
	if c == nil || c.capacity <= 0 || c.bucketCount <= 0 {
		return leafPageReadCacheStats{}
	}
	entries := c.entries.Load()
	verifiedHits, unverifiedHits := c.hitCounts()
	return leafPageReadCacheStats{
		Hits:                            verifiedHits + unverifiedHits,
		Misses:                          c.totalMisses(),
		Stores:                          c.stores.Load(),
		Evictions:                       c.evictions.Load(),
		ConflictEvictions:               c.conflictEvictions.Load(),
		CapacityEvictions:               c.capacityEvictions.Load(),
		Entries:                         entries,
		Capacity:                        uint64(c.capacity),
		Buckets:                         uint64(c.bucketCount),
		Ways:                            uint64(c.ways),
		Bytes:                           entries * page.PageSize,
		BackingBytes:                    c.backingBytes.Load(),
		COWReadPolicyBytes:              uint64(c.capacity) * uint64(unsafe.Sizeof(valuelog.COWReadLimits{})),
		ReadMissAdmissionSkips:          c.readMissAdmissionSkips.Load(),
		ReadMissAdmissionCandidateSkips: c.readMissAdmissionCandidateSkips.Load(),
		ReadMissAdmissionLockSkips:      c.readMissAdmissionLockSkips.Load(),
		ReadMissAdmissionStores:         c.readMissAdmissionStores.Load(),
		WriteAdmissionAttempts:          c.writeAdmissionAttempts.Load(),
		WriteAdmissionStores:            c.writeAdmissionStores.Load(),
		WriteAdmissionSkips:             c.writeAdmissionSkips.Load(),
		WriteAdmissionLockSkips:         c.writeAdmissionLockSkips.Load(),
		RecordChecksumVerifiedStores:    c.recordChecksumVerifiedStores.Load(),
		PageChecksumVerifiedMarks:       c.pageChecksumVerifiedMarks.Load(),
		PageChecksumVerifiedHits:        verifiedHits,
		PageChecksumUnverifiedHits:      unverifiedHits,
		PageChecksumMarkMisses:          c.pageChecksumMarkMisses.Load(),
		PageChecksumMarkUnsafeSkips:     c.pageChecksumMarkUnsafeSkips.Load(),
	}
}

func (c *leafPageReadCache) bucketRange(bucketIndex int) (int, int) {
	start := bucketIndex * c.ways
	end := start + c.ways
	if end > c.capacity {
		end = c.capacity
	}
	return start, end
}

func (c *leafPageReadCache) bucketIndex(key leafPageReadCacheKey) int {
	return int(leafPageReadCacheHash(key) % uint64(c.bucketCount))
}

func (c *leafPageReadCache) bucketIndexAndKeyFP(key leafPageReadCacheKey) (int, uint64) {
	h := leafPageReadCacheHash(key)
	bucketIndex := int(h % uint64(c.bucketCount))
	if h == 0 {
		return bucketIndex, 1
	}
	return bucketIndex, h
}

func leafPageReadCacheHash(key leafPageReadCacheKey) uint64 {
	h := uint64(key.fileID)
	h ^= key.offset + 0x9e3779b97f4a7c15 + (h << 6) + (h >> 2)
	h ^= uint64(key.subIndex) + 0x9e3779b97f4a7c15 + (h << 6) + (h >> 2)
	// Avalanche high bits into low bits so aligned offsets (e.g. 4 KiB pages
	// or fixed-stride leaf-log records within one file) distribute uniformly
	// across power-of-2 buckets.
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func leafPageReadCacheKeyFingerprint(key leafPageReadCacheKey) uint64 {
	h := leafPageReadCacheHash(key)
	if h == 0 {
		return 1
	}
	return h
}

func leafPageReadMissFingerprint(key leafPageReadCacheKey) uint64 {
	// Admission is intentionally probabilistic under collisions, so keep this
	// hash stable but well-mixed (SplitMix64-style finalizer constants) to reduce
	// accidental first-miss admissions when unrelated keys map to the same bucket.
	h := uint64(key.fileID)*0x9e3779b97f4a7c15 + key.offset*0xbf58476d1ce4e5b9
	h ^= uint64(key.subIndex) * 0x94d049bb133111eb
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	if h == 0 {
		return 1
	}
	return h
}

func readMissCandidateToken(fp, epoch uint64) uint64 {
	token := fp ^ (epoch * 0x9e3779b97f4a7c15)
	if token == 0 {
		// Keep zero reserved for "no candidate recorded" without collapsing every
		// zero-token case onto a single sentinel value.
		token = (fp << 1) ^ (epoch >> 1) ^ 0x9e3779b97f4a7c15
		if token == 0 {
			token = 0x9e3779b97f4a7c15
		}
	}
	return token
}

type cachedLeafPageReader struct {
	cache    *leafPageReadCache
	fallback interface {
		ReadUnsafe(ptr page.ValuePtr) ([]byte, error)
	}
}

func newCachedLeafPageReader(cache *leafPageReadCache, fallback interface {
	ReadUnsafe(ptr page.ValuePtr) ([]byte, error)
}) *cachedLeafPageReader {
	return &cachedLeafPageReader{cache: cache, fallback: fallback}
}

func (db *DB) leafPageReader(fallback zipper.LeafPageReader) zipper.LeafPageReader {
	if db != nil && db.leafPageReadCache != nil {
		return newCachedLeafPageReader(db.leafPageReadCache, fallback)
	}
	return fallback
}

func (db *DB) disableLeafPageReadCacheForMaintenance() func() {
	if db == nil || db.leafPageReadCache == nil {
		return func() {}
	}
	prev := db.leafPageReadCache.disabled.Swap(true)
	return func() {
		db.leafPageReadCache.disabled.Store(prev)
	}
}

func (c *leafPageReadCache) evictFileID(fileID uint32) uint64 {
	if c == nil || fileID == 0 || c.capacity <= 0 || c.bucketCount <= 0 {
		return 0
	}
	return c.evictMatching(func(id uint32) bool { return id == fileID })
}

func (c *leafPageReadCache) evictFileIDs(fileIDs map[uint32]struct{}) uint64 {
	if c == nil || len(fileIDs) == 0 || c.capacity <= 0 || c.bucketCount <= 0 {
		return 0
	}
	return c.evictMatching(func(id uint32) bool {
		_, ok := fileIDs[id]
		return ok
	})
}

func (c *leafPageReadCache) evictMatching(match func(fileID uint32) bool) uint64 {
	if c == nil || match == nil || c.capacity <= 0 || c.bucketCount <= 0 {
		return 0
	}
	tbl := c.table.Load()
	if tbl == nil {
		return 0
	}
	var evicted uint64
	for bucketIndex := range tbl.buckets {
		bucket := &tbl.buckets[bucketIndex]
		start, end := c.bucketRange(bucketIndex)
		bucketEvicted := false
		bucket.mu.Lock()
		for i := start; i < end; i++ {
			slot := &tbl.slots[i]
			if slot.keyFP.Load() == 0 {
				continue
			}
			slot.mu.Lock()
			if slot.valid && match(slot.key.fileID) {
				slot.keyFP.Store(0)
				slot.valid = false
				slot.key = leafPageReadCacheKey{}
				slot.recordChecksumVerified = false
				slot.cowReadPolicy = valuelog.COWReadLimits{}
				slot.clearCOWShapeCertLocked()
				slot.pageChecksumVerified.Store(false)
				slot.copiedPageChecksumVerified.Store(false)
				slot.recent.Store(false)
				// Keep slot.data backing intact during partial file-ID eviction
				// so subsequent refills reuse the existing 64-page slab instead
				// of fragmenting slabs and allocating fresh backing pages. Full
				// slab release is handled by clearAndReleaseBacking().
				c.entries.Add(^uint64(0))
				c.evictions.Add(1)
				evicted++
				bucketEvicted = true
			}
			slot.mu.Unlock()
		}
		if bucketEvicted {
			bucket.resetReadMissCandidateLocked()
		}
		bucket.mu.Unlock()
	}
	return evicted
}

// retireLeafPtrs best-effort invalidates superseded COW outer-leaf entries from
// the read cache after the new root is published, while keeping each slot's
// 4 KiB backing buffer intact for zero-allocation reuse by subsequent flushes.
// Uncached pointers skip immediately via a lock-free fingerprint scan, and
// contended buckets/slots are skipped non-blockingly so concurrent readers are
// never stalled.
func (c *leafPageReadCache) retireLeafPtrs(ptrs []page.LeafLogPtr) uint64 {
	if c == nil || len(ptrs) == 0 || c.capacity <= 0 || c.bucketCount <= 0 {
		return 0
	}
	tbl := c.table.Load()
	if tbl == nil {
		return 0
	}
	var evicted uint64
	for _, ptr := range ptrs {
		key := newLeafPageReadCacheKey(ptr)
		fp := leafPageReadCacheKeyFingerprint(key)
		bucketIndex := c.bucketIndex(key)
		start, end := c.bucketRange(bucketIndex)
		matched := false
		for i := start; i < end; i++ {
			if tbl.slots[i].keyFP.Load() == fp {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		bucket := &tbl.buckets[bucketIndex]
		if !bucket.mu.TryLock() {
			continue
		}
		bucketEvicted := false
		var recycledBuf []byte
		for i := start; i < end; i++ {
			slot := &tbl.slots[i]
			if slot.keyFP.Load() != fp {
				continue
			}
			if !slot.mu.TryLock() {
				continue
			}
			if slot.valid && slot.key == key {
				slot.keyFP.Store(0)
				slot.valid = false
				slot.key = leafPageReadCacheKey{}
				slot.recordChecksumVerified = false
				slot.cowReadPolicy = valuelog.COWReadLimits{}
				slot.clearCOWShapeCertLocked()
				slot.pageChecksumVerified.Store(false)
				slot.copiedPageChecksumVerified.Store(false)
				slot.recent.Store(false)
				if cap(slot.data) >= page.PageSize {
					recycledBuf = slot.data[:page.PageSize:page.PageSize]
					slot.data = nil
					c.backingBytes.Add(^uint64(page.PageSize - 1))
				}
				c.entries.Add(^uint64(0))
				c.evictions.Add(1)
				evicted++
				bucketEvicted = true
				slot.mu.Unlock()
				break
			}
			slot.mu.Unlock()
		}
		if recycledBuf != nil {
			// Recycle while still holding bucket.mu (matching clearAndReleaseBacking's
			// bucket.mu -> slabShard.mu lock order) so concurrent clearAndReleaseBacking
			// cannot advance slabShard.gen before this page is accounted in freePages.
			slabShard := &c.slabShards[bucketIndex&(leafPageReadCacheSlabShards-1)]
			slabShard.mu.Lock()
			slabShard.freePages = append(slabShard.freePages, recycledBuf)
			slabShard.wakeWaitersLocked()
			slabShard.mu.Unlock()
		}
		if bucketEvicted {
			bucket.resetReadMissCandidateLocked()
		}
		bucket.mu.Unlock()
	}
	return evicted
}

func (c *leafPageReadCache) hasRetainedBacking() bool {
	return c != nil && (c.entries.Load() != 0 || c.backingBytes.Load() != 0 || c.slabAllocatedBytes.Load() != 0 || c.cowCertAllocated.Load() != 0)
}

func (c *leafPageReadCache) clearAndReleaseBacking() uint64 {
	return c.clearAndReleaseBackingWithMode(false)
}

func (c *leafPageReadCache) clearAndReleaseBackingNonBlocking() uint64 {
	return c.clearAndReleaseBackingWithMode(true)
}

type leafSlabAddrRange struct {
	base    uintptr
	end     uintptr
	slabIdx int
}

func buildByteSlabAddrRanges(slabs [][]byte) []leafSlabAddrRange {
	if len(slabs) == 0 {
		return nil
	}
	ranges := make([]leafSlabAddrRange, 0, len(slabs))
	for i, slab := range slabs {
		if len(slab) == 0 {
			continue
		}
		base := uintptr(unsafe.Pointer(unsafe.SliceData(slab)))
		ranges = append(ranges, leafSlabAddrRange{
			base:    base,
			end:     base + uintptr(len(slab)),
			slabIdx: i,
		})
	}
	slices.SortFunc(ranges, func(a, b leafSlabAddrRange) int {
		if a.base < b.base {
			return -1
		}
		if a.base > b.base {
			return 1
		}
		return 0
	})
	return ranges
}

func buildCOWCertSlabAddrRanges(slabs [][]leafPageCOWShapeCert) []leafSlabAddrRange {
	if len(slabs) == 0 {
		return nil
	}
	ranges := make([]leafSlabAddrRange, 0, len(slabs))
	elemBytes := unsafe.Sizeof(leafPageCOWShapeCert{})
	for i, slab := range slabs {
		if len(slab) == 0 {
			continue
		}
		base := uintptr(unsafe.Pointer(&slab[0]))
		ranges = append(ranges, leafSlabAddrRange{
			base:    base,
			end:     base + uintptr(len(slab))*elemBytes,
			slabIdx: i,
		})
	}
	slices.SortFunc(ranges, func(a, b leafSlabAddrRange) int {
		if a.base < b.base {
			return -1
		}
		if a.base > b.base {
			return 1
		}
		return 0
	})
	return ranges
}

func findLeafSlabAddrRange(ranges []leafSlabAddrRange, p uintptr) int {
	lo, hi := 0, len(ranges)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if p < ranges[mid].base {
			hi = mid
		} else if p >= ranges[mid].end {
			lo = mid + 1
		} else {
			return ranges[mid].slabIdx
		}
	}
	return -1
}

func (s *leafPageReadCacheSlabShard) reconcileSlabsOnNonBlockingClear(clearedPages [][]byte) int64 {
	var (
		slabsSnap      [][]byte
		ranges         []leafSlabAddrRange
		clearedSlabIdx []int
	)
	if len(clearedPages) > 0 {
		s.mu.Lock()
		if len(s.slabs) > 0 {
			slabsSnap = make([][]byte, len(s.slabs))
			copy(slabsSnap, s.slabs)
		}
		s.mu.Unlock()
		ranges = buildByteSlabAddrRanges(slabsSnap)
		clearedSlabIdx = make([]int, len(clearedPages))
		for i, buf := range clearedPages {
			if cap(buf) < page.PageSize {
				clearedSlabIdx[i] = -1
				continue
			}
			clearedSlabIdx[i] = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(unsafe.SliceData(buf))))
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.wakeWaitersLocked()

	if len(s.slabs) == 0 {
		s.slab = nil
		s.slabPos = 0
		s.reserve = nil
		s.freePages = nil
		return int64(len(clearedPages))
	}
	if len(s.slabs) != len(slabsSnap) {
		ranges = buildByteSlabAddrRanges(s.slabs)
		for i, buf := range clearedPages {
			if clearedSlabIdx[i] < 0 && cap(buf) >= page.PageSize {
				clearedSlabIdx[i] = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(unsafe.SliceData(buf))))
			}
		}
	} else if len(ranges) == 0 {
		ranges = buildByteSlabAddrRanges(s.slabs)
	}

	counts := make([]int, len(s.slabs))
	var orphanRefund int64
	for _, si := range clearedSlabIdx {
		if si >= 0 && si < len(counts) {
			counts[si]++
		} else {
			orphanRefund++
		}
	}

	freePages := s.freePages
	freeSlabIdx := make([]int, len(freePages))
	for i, buf := range freePages {
		si := -1
		if cap(buf) >= page.PageSize {
			si = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(unsafe.SliceData(buf))))
		}
		freeSlabIdx[i] = si
		if si >= 0 && si < len(counts) {
			counts[si]++
		} else {
			orphanRefund++
		}
	}

	curSlab := s.slab
	curSlabPos := int(s.slabPos)
	curSlabIdx := -1
	if len(curSlab) > curSlabPos {
		tailPages := (len(curSlab) - curSlabPos) / page.PageSize
		curSlabIdx = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(unsafe.SliceData(curSlab))))
		if curSlabIdx >= 0 && curSlabIdx < len(counts) {
			counts[curSlabIdx] += tailPages
		} else {
			orphanRefund += int64(tailPages)
		}
	}

	reserveSlabs := s.reserve
	var reserveSlabIdx []int
	if len(reserveSlabs) > 0 {
		reserveSlabIdx = make([]int, len(reserveSlabs))
		for i, r := range reserveSlabs {
			si := -1
			if len(r) >= page.PageSize {
				si = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(unsafe.SliceData(r))))
			}
			reserveSlabIdx[i] = si
			rPages := len(r) / page.PageSize
			if si >= 0 && si < len(counts) {
				counts[si] += rPages
			} else {
				orphanRefund += int64(rPages)
			}
		}
	}

	s.slab = nil
	s.slabPos = 0
	s.reserve = nil

	var refunded int64
	keptSlabs := s.slabs[:0]
	slabFreed := make([]bool, len(s.slabs))
	var retainedFreeCap int
	for si, slab := range s.slabs {
		totalPages := len(slab) / page.PageSize
		if counts[si] == totalPages {
			slabFreed[si] = true
			refunded += int64(totalPages)
		} else {
			keptSlabs = append(keptSlabs, slab)
			retainedFreeCap += counts[si]
		}
	}
	for i := len(keptSlabs); i < len(s.slabs); i++ {
		s.slabs[i] = nil
	}
	if len(keptSlabs) == 0 {
		s.slabs = nil
		s.freePages = nil
		s.nextSlabPages = 0
		s.gen++
		return refunded + orphanRefund
	}

	s.slabs = keptSlabs
	keptFree := make([][]byte, 0, retainedFreeCap)
	for i, buf := range clearedPages {
		si := clearedSlabIdx[i]
		if si >= 0 && !slabFreed[si] {
			keptFree = append(keptFree, buf)
		}
	}
	for i, buf := range freePages {
		si := freeSlabIdx[i]
		if si >= 0 && !slabFreed[si] {
			keptFree = append(keptFree, buf)
		}
	}
	if len(curSlab) > curSlabPos && curSlabIdx >= 0 && !slabFreed[curSlabIdx] {
		for off := curSlabPos; off+page.PageSize <= len(curSlab); off += page.PageSize {
			keptFree = append(keptFree, curSlab[off:off+page.PageSize:off+page.PageSize])
		}
	}
	for i, r := range reserveSlabs {
		si := reserveSlabIdx[i]
		if si >= 0 && !slabFreed[si] {
			for off := 0; off+page.PageSize <= len(r); off += page.PageSize {
				keptFree = append(keptFree, r[off:off+page.PageSize:off+page.PageSize])
			}
		}
	}
	s.freePages = keptFree
	return refunded + orphanRefund
}

func (s *leafPageReadCacheCOWCertShard) reconcileSlabsOnNonBlockingClear(clearedCerts []*leafPageCOWShapeCert) int64 {
	var (
		slabsSnap      [][]leafPageCOWShapeCert
		ranges         []leafSlabAddrRange
		clearedSlabIdx []int
	)
	if len(clearedCerts) > 0 {
		s.mu.Lock()
		if len(s.slabs) > 0 {
			slabsSnap = make([][]leafPageCOWShapeCert, len(s.slabs))
			copy(slabsSnap, s.slabs)
		}
		s.mu.Unlock()
		ranges = buildCOWCertSlabAddrRanges(slabsSnap)
		clearedSlabIdx = make([]int, len(clearedCerts))
		for i, cert := range clearedCerts {
			if cert == nil {
				clearedSlabIdx[i] = -1
				continue
			}
			clearedSlabIdx[i] = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(cert)))
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.wakeWaitersLocked()

	if len(s.slabs) == 0 {
		s.slab = nil
		s.slabPos = 0
		s.reserve = nil
		s.freeCerts = nil
		return int64(len(clearedCerts))
	}
	if len(s.slabs) != len(slabsSnap) {
		ranges = buildCOWCertSlabAddrRanges(s.slabs)
		for i, cert := range clearedCerts {
			if clearedSlabIdx[i] < 0 && cert != nil {
				clearedSlabIdx[i] = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(cert)))
			}
		}
	} else if len(ranges) == 0 {
		ranges = buildCOWCertSlabAddrRanges(s.slabs)
	}

	counts := make([]int, len(s.slabs))
	var orphanRefund int64
	for _, si := range clearedSlabIdx {
		if si >= 0 && si < len(counts) {
			counts[si]++
		} else {
			orphanRefund++
		}
	}

	freeCerts := s.freeCerts
	freeSlabIdx := make([]int, len(freeCerts))
	for i, cert := range freeCerts {
		si := -1
		if cert != nil {
			si = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(cert)))
		}
		freeSlabIdx[i] = si
		if si >= 0 && si < len(counts) {
			counts[si]++
		} else {
			orphanRefund++
		}
	}

	curSlab := s.slab
	curSlabPos := int(s.slabPos)
	curSlabIdx := -1
	if len(curSlab) > curSlabPos {
		tailCerts := len(curSlab) - curSlabPos
		curSlabIdx = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(&curSlab[0])))
		if curSlabIdx >= 0 && curSlabIdx < len(counts) {
			counts[curSlabIdx] += tailCerts
		} else {
			orphanRefund += int64(tailCerts)
		}
	}

	reserveSlabs := s.reserve
	var reserveSlabIdx []int
	if len(reserveSlabs) > 0 {
		reserveSlabIdx = make([]int, len(reserveSlabs))
		for i, r := range reserveSlabs {
			si := -1
			if len(r) > 0 {
				si = findLeafSlabAddrRange(ranges, uintptr(unsafe.Pointer(&r[0])))
			}
			reserveSlabIdx[i] = si
			if si >= 0 && si < len(counts) {
				counts[si] += len(r)
			} else {
				orphanRefund += int64(len(r))
			}
		}
	}

	s.slab = nil
	s.slabPos = 0
	s.reserve = nil

	var refunded int64
	keptSlabs := s.slabs[:0]
	slabFreed := make([]bool, len(s.slabs))
	var retainedFreeCap int
	for si, slab := range s.slabs {
		totalCerts := len(slab)
		if counts[si] == totalCerts {
			slabFreed[si] = true
			refunded += int64(totalCerts)
		} else {
			keptSlabs = append(keptSlabs, slab)
			retainedFreeCap += counts[si]
		}
	}
	for i := len(keptSlabs); i < len(s.slabs); i++ {
		s.slabs[i] = nil
	}
	if len(keptSlabs) == 0 {
		s.slabs = nil
		s.freeCerts = nil
		s.nextSlabLen = 0
		s.gen++
		return refunded + orphanRefund
	}

	s.slabs = keptSlabs
	keptFree := make([]*leafPageCOWShapeCert, 0, retainedFreeCap)
	for i, cert := range clearedCerts {
		si := clearedSlabIdx[i]
		if si >= 0 && !slabFreed[si] {
			keptFree = append(keptFree, cert)
		}
	}
	for i, cert := range freeCerts {
		si := freeSlabIdx[i]
		if si >= 0 && !slabFreed[si] {
			keptFree = append(keptFree, cert)
		}
	}
	if len(curSlab) > curSlabPos && curSlabIdx >= 0 && !slabFreed[curSlabIdx] {
		for idx := curSlabPos; idx < len(curSlab); idx++ {
			keptFree = append(keptFree, &curSlab[idx])
		}
	}
	for i, r := range reserveSlabs {
		si := reserveSlabIdx[i]
		if si >= 0 && !slabFreed[si] {
			for idx := range r {
				keptFree = append(keptFree, &r[idx])
			}
		}
	}
	s.freeCerts = keptFree
	return refunded + orphanRefund
}

func (c *leafPageReadCache) clearAndReleaseBackingWithMode(skipBusy bool) uint64 {
	if c == nil || c.capacity <= 0 || c.bucketCount <= 0 || !c.hasRetainedBacking() {
		return 0
	}
	tbl := c.table.Load()
	if tbl == nil {
		return 0
	}
	if skipBusy {
		if !c.clearMu.TryLock() {
			return 0
		}
	} else {
		c.clearMu.Lock()
	}
	defer c.clearMu.Unlock()
	if !c.hasRetainedBacking() {
		return 0
	}

	var evicted uint64
	for s := 0; s < leafPageReadCacheSlabShards; s++ {
		slabShard := &c.slabShards[s]
		certShard := &c.cowCertShards[s]
		var (
			shardClearedPages [][]byte
			shardClearedCerts []*leafPageCOWShapeCert
		)
		for bucketIndex := s; bucketIndex < len(tbl.buckets); bucketIndex += leafPageReadCacheSlabShards {
			bucket := &tbl.buckets[bucketIndex]
			start, end := c.bucketRange(bucketIndex)
			var clearedData int64
			var clearedCerts int64
			if skipBusy {
				if !bucket.mu.TryLock() {
					continue
				}
			} else {
				bucket.mu.Lock()
			}
			for i := start; i < end; i++ {
				slot := &tbl.slots[i]
				if skipBusy {
					if !slot.mu.TryLock() {
						continue
					}
				} else {
					slot.mu.Lock()
				}
				slot.keyFP.Store(0)
				if slot.valid {
					slot.valid = false
					c.entries.Add(^uint64(0))
					c.evictions.Add(1)
					evicted++
				}
				slot.key = leafPageReadCacheKey{}
				slot.recordChecksumVerified = false
				slot.cowReadPolicy = valuelog.COWReadLimits{}
				if slot.cowCert != nil {
					if skipBusy {
						*slot.cowCert = leafPageCOWShapeCert{}
						shardClearedCerts = append(shardClearedCerts, slot.cowCert)
					} else {
						clearedCerts++
					}
					slot.cowCert = nil
				}
				slot.pageChecksumVerified.Store(false)
				slot.copiedPageChecksumVerified.Store(false)
				slot.recent.Store(false)
				if cap(slot.data) >= page.PageSize {
					if skipBusy {
						shardClearedPages = append(shardClearedPages, slot.data[:page.PageSize:page.PageSize])
					} else {
						clearedData++
					}
					slot.data = nil
					c.backingBytes.Add(^uint64(page.PageSize - 1))
				}
				slot.mu.Unlock()
			}
			bucket.resetReadMissCandidateLocked()
			if !skipBusy && clearedData > 0 {
				slabShard.mu.Lock()
				slabShard.remainingPages += clearedData
				c.remainingSlabPages.Add(clearedData)
				c.slabAllocatedBytes.Add(-clearedData * page.PageSize)
				slabShard.wakeWaitersLocked()
				slabShard.mu.Unlock()
			}
			if !skipBusy && clearedCerts > 0 {
				certShard.mu.Lock()
				certShard.remainingCerts += clearedCerts
				c.remainingCOWCerts.Add(clearedCerts)
				c.cowCertAllocated.Add(-clearedCerts)
				certShard.wakeWaitersLocked()
				certShard.mu.Unlock()
			}
			bucket.mu.Unlock()
		}

		if skipBusy {
			if refundPages := slabShard.reconcileSlabsOnNonBlockingClear(shardClearedPages); refundPages > 0 {
				slabShard.mu.Lock()
				slabShard.remainingPages += refundPages
				c.remainingSlabPages.Add(refundPages)
				c.slabAllocatedBytes.Add(-refundPages * page.PageSize)
				slabShard.wakeWaitersLocked()
				slabShard.mu.Unlock()
			}
			if refundCerts := certShard.reconcileSlabsOnNonBlockingClear(shardClearedCerts); refundCerts > 0 {
				certShard.mu.Lock()
				certShard.remainingCerts += refundCerts
				c.remainingCOWCerts.Add(refundCerts)
				c.cowCertAllocated.Add(-refundCerts)
				certShard.wakeWaitersLocked()
				certShard.mu.Unlock()
			}
			continue
		}

		slabShard.mu.Lock()
		unusedPages := slabShard.unusedPagesLocked()
		slabShard.slab = nil
		slabShard.slabPos = 0
		slabShard.reserve = nil
		slabShard.freePages = nil
		slabShard.slabs = nil
		slabShard.nextSlabPages = 0
		slabShard.gen++
		if unusedPages > 0 {
			slabShard.remainingPages += unusedPages
			c.remainingSlabPages.Add(unusedPages)
			c.slabAllocatedBytes.Add(-unusedPages * page.PageSize)
		}
		slabShard.wakeWaitersLocked()
		slabShard.mu.Unlock()

		certShard.mu.Lock()
		unusedCerts := certShard.unusedCertsLocked()
		certShard.slab = nil
		certShard.slabPos = 0
		certShard.reserve = nil
		certShard.freeCerts = nil
		certShard.slabs = nil
		certShard.nextSlabLen = 0
		certShard.gen++
		if unusedCerts > 0 {
			certShard.remainingCerts += unusedCerts
			c.remainingCOWCerts.Add(unusedCerts)
			c.cowCertAllocated.Add(-unusedCerts)
		}
		certShard.wakeWaitersLocked()
		certShard.mu.Unlock()
	}
	return evicted
}

func (db *DB) evictLeafPageReadCacheFileID(fileID uint32) {
	if db == nil || db.leafPageReadCache == nil {
		return
	}
	db.leafPageReadCache.evictFileID(fileID)
}

func (db *DB) evictLeafPageReadCacheFileIDs(fileIDs map[uint32]struct{}) {
	if db == nil || db.leafPageReadCache == nil || len(fileIDs) == 0 {
		return
	}
	db.leafPageReadCache.evictFileIDs(fileIDs)
}

func (db *DB) clearLeafPageReadCacheBacking() {
	if db == nil || db.leafPageReadCache == nil {
		return
	}
	db.leafPageReadCache.clearAndReleaseBacking()
}

// HasRetainedReadCaches reports whether this database or any attached cached
// value-log reader currently retains outer-leaf page read-cache backing slabs
// or decoded value-log grouped-frame / scratch buffers.
func (db *DB) HasRetainedReadCaches() bool {
	if db == nil || db.closing.Load() {
		return false
	}
	if db.leafPageReadCache.hasRetainedBacking() {
		return true
	}
	if !db.mu.TryRLock() {
		return true
	}
	vm := db.valueLogManager
	db.mu.RUnlock()
	if vm != nil && vm.HasRetainedReadCaches() {
		return true
	}
	_, hasHook := db.readCacheHooksSnapshot()
	if hasHook != nil && hasHook() {
		return true
	}
	return false
}

// PurgeReadCaches releases all unpinned outer-leaf page read-cache backing
// slabs and decoded value-log grouped-frame / scratch caches across this
// database and any attached cached value-log reader while keeping the database
// open for serving.
func (db *DB) PurgeReadCaches() {
	if db == nil || db.closing.Load() {
		return
	}
	if db.leafPageReadCache != nil {
		db.leafPageReadCache.clearAndReleaseBackingNonBlocking()
	}
	if db.mu.TryRLock() {
		vm := db.valueLogManager
		db.mu.RUnlock()
		if vm != nil {
			vm.PurgeReadCachesNonBlocking()
		}
	}
	purgeHook, _ := db.readCacheHooksSnapshot()
	if purgeHook != nil {
		purgeHook()
	}
}

func (r *cachedLeafPageReader) ReadUnsafe(ptr page.ValuePtr) ([]byte, error) {
	var key page.LeafLogPtr
	var keyOK bool
	if k, err := page.LeafLogPtrFromValuePtr(ptr); err == nil {
		key = k
		keyOK = true
		if data, ok := r.cache.get(key); ok {
			return data, nil
		}
	}
	data, err := r.fallback.ReadUnsafe(ptr)
	if err != nil {
		return nil, err
	}
	r.storeReadMiss(key, keyOK, data)
	return data, nil
}

func (r *cachedLeafPageReader) ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error) {
	data, usedDst, _, err := r.ReadUnsafeToWithCacheHit(ptr, dst)
	return data, usedDst, err
}

// ReadUnsafeView borrows a zero-copy read-only view from leafPageReadCache on
// cache hits across all write-admission policies. Both Immediate and Adaptive
// production write-admission paths use strictly non-blocking TryLock() on cache
// buckets and slots, preventing self-deadlock if a zipper merge writes a new
// leaf that hashes to the same cache slot while the old leaf's read lease is
// still held.
func (r *cachedLeafPageReader) ReadUnsafeView(ptr page.ValuePtr) ([]byte, zipper.LeafPageViewLease, bool, error) {
	if r == nil || r.cache == nil || r.cache.disabled.Load() {
		return nil, nil, false, nil
	}
	key, err := page.LeafLogPtrFromValuePtr(ptr)
	if err != nil {
		return nil, nil, false, nil
	}
	if data, slot, ok := r.cache.getViewLocked(key); ok {
		return data, slot, true, nil
	}
	return nil, nil, false, nil
}

func (r *cachedLeafPageReader) ReadUnsafeToWithCacheHit(ptr page.ValuePtr, dst []byte) ([]byte, bool, bool, error) {
	var key page.LeafLogPtr
	var keyOK bool
	if k, err := page.LeafLogPtrFromValuePtr(ptr); err == nil {
		key = k
		keyOK = true
		if data, usedDst, ok := r.cache.getTo(key, dst); ok {
			return data, usedDst, true, nil
		}
	}
	if toReader, ok := r.fallback.(interface {
		ReadUnsafeTo(ptr page.ValuePtr, dst []byte) ([]byte, bool, error)
	}); ok {
		data, usedDst, err := toReader.ReadUnsafeTo(ptr, dst)
		if err != nil {
			return nil, false, false, err
		}
		r.storeReadMiss(key, keyOK, data)
		return data, usedDst, false, nil
	}
	data, err := r.fallback.ReadUnsafe(ptr)
	if err != nil {
		return nil, false, false, err
	}
	r.storeReadMiss(key, keyOK, data)
	return data, false, false, nil
}

func (r *cachedLeafPageReader) storeReadMiss(key page.LeafLogPtr, keyOK bool, leafPage []byte) {
	if r == nil || r.cache == nil || !keyOK || len(leafPage) != page.PageSize {
		return
	}
	recordChecksumVerified := false
	if cap, ok := r.fallback.(readChecksumCapability); ok {
		recordChecksumVerified = cap.ReadChecksumEnabled()
	}
	r.cache.storeReadMiss(key, leafPage, recordChecksumVerified)
}

func cloneLeafPageReadCacheData(data []byte) []byte {
	if len(data) == 0 {
		return nil
	}
	owned := make([]byte, len(data))
	copy(owned, data)
	return owned
}

func (c *leafPageReadCache) writeAdmissionPolicyName() string {
	if c == nil || c.capacity <= 0 || c.bucketCount <= 0 {
		return "disabled"
	}
	return c.writeAdmissionPolicy.String()
}

func (db *DB) storeLeafPageReadCache(ptr page.LeafLogPtr, leafPage []byte) {
	if db == nil {
		return
	}
	db.leafPageReadCache.storeWrite(ptr, leafPage)
}

func (db *DB) retireLeafPageReadCachePtrs(ptrs []page.LeafLogPtr) {
	if db == nil || db.leafPageReadCache == nil || len(ptrs) == 0 {
		return
	}
	db.leafPageReadCache.retireLeafPtrs(ptrs)
}
