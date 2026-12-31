package valuelog

import (
	"math"
	"sync"
	"sync/atomic"

	"treedb.dev/engine/page"
	"treedb.dev/internal/limits"
	templ "treedb.dev/internal/template"
)

const (
	groupedFrameCacheMaxShards       = 512
	groupedFrameCacheHitStripes      = 16
	groupedFrameScanWindowMaxSlots   = 8
	groupedFrameScanModeBurstCredits = 16
	groupedFrameScanModeLatchHits    = 2
)

type groupedFrameCacheHitStripe struct {
	hits       atomic.Uint64
	misses     atomic.Uint64
	windowHits atomic.Uint64
	_          [40]byte // pad to 64-byte cache line
}

type groupedFrameCacheLiveStripe struct {
	count atomic.Int64
	_     [56]byte // pad to 64-byte cache line
}

// GroupedFrameCacheStats captures decoded grouped-frame cache behavior.
// RetainedBytes is the currently retained decoded-raw bytes; BudgetBytes is the
// configured manager/file budget (0 means no byte budget beyond entry limits).
type GroupedFrameCacheStats struct {
	Hits              uint64
	Misses            uint64
	Stores            uint64
	Evictions         uint64
	Releases          uint64
	RetainedBytes     uint64
	BudgetBytes       uint64
	SkippedDisabled   uint64
	SkippedOversize   uint64
	SkippedBudget     uint64
	SkippedContention uint64
	SkippedAdmission  uint64
	SketchBytes       uint64
	Entries           int
	Capacity          int
	AllocatedShards   int
	AllocatedSlots    int
}

type groupedFrameCacheBudget struct {
	limit    atomic.Int64
	retained atomic.Int64
	evict    func(exclude *groupedFrameCache, need int) bool
}

func newGroupedFrameCacheBudget(limit int64) *groupedFrameCacheBudget {
	return newGroupedFrameCacheBudgetWithEvict(limit, nil)
}

func newGroupedFrameCacheBudgetWithEvict(limit int64, evict func(exclude *groupedFrameCache, need int) bool) *groupedFrameCacheBudget {
	b := &groupedFrameCacheBudget{evict: evict}
	b.setLimit(limit)
	return b
}

func (b *groupedFrameCacheBudget) setLimit(limit int64) {
	if b == nil {
		return
	}
	if limit < 0 {
		limit = 0
	}
	b.limit.Store(limit)
}

func (b *groupedFrameCacheBudget) reserve(n int) bool {
	if b == nil || n <= 0 {
		return true
	}
	limit := b.limit.Load()
	if limit <= 0 {
		b.retained.Add(int64(n))
		return true
	}
	want := int64(n)
	for {
		cur := b.retained.Load()
		if cur > limit-want {
			return false
		}
		if b.retained.CompareAndSwap(cur, cur+want) {
			return true
		}
	}
}

func (b *groupedFrameCacheBudget) release(n int) {
	if b == nil || n <= 0 {
		return
	}
	b.retained.Add(-int64(n))
}

func (b *groupedFrameCacheBudget) retainedBytes() uint64 {
	if b == nil {
		return 0
	}
	v := b.retained.Load()
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func (b *groupedFrameCacheBudget) budgetBytes() uint64 {
	if b == nil {
		return 0
	}
	v := b.limit.Load()
	if v < 0 {
		return 0
	}
	return uint64(v)
}

type groupedFrameCache struct {
	owner    *File
	maxRaw   int
	maxBytes int64
	budget   *groupedFrameCacheBudget
	capacity int
	shards   []groupedFrameCacheShard

	hitStripes  [groupedFrameCacheHitStripes]groupedFrameCacheHitStripe
	liveStripes [groupedFrameCacheHitStripes]groupedFrameCacheLiveStripe

	hits              atomic.Uint64
	misses            atomic.Uint64
	stores            atomic.Uint64
	evictions         atomic.Uint64
	releases          atomic.Uint64
	retainedBytes     atomic.Int64
	skippedDisabled   atomic.Uint64
	skippedOversize   atomic.Uint64
	skippedBudget     atomic.Uint64
	skippedContention atomic.Uint64
	skippedAdmission  atomic.Uint64

	// Inline FIFO scan window for multi-record (k > 1) frames rejected by
	// main-cache TinyLFU admission: absorbs intra-frame sequential reuse
	// without evicting hot main-cache residents or inflating TinyLFU counters.
	// Outside active sequential scans (scanModeBudget == 0), a rejected frame
	// must match the immediately preceding rejected frame (lastRejectedFP)
	// before entering the window, and 2 consecutive window hits without an
	// intervening miss are required to latch scanModeBudget, keeping
	// windowHasEntries cold during concurrent random reads.
	//
	// Cache-line padding isolates the read-mostly window header from
	// skippedAdmission above and from lastRejectedFP below so 16T random
	// reads never bounce shared lines on misses or rejected stores.
	_                 [64]byte
	windowCap         int
	windowHasEntries  atomic.Bool
	windowLastIdx     atomic.Int32
	scanModeBudget    atomic.Int32
	windowHitStreak   atomic.Int32
	_                 [64]byte
	lastRejectedFP    atomic.Uint64
	_                 [56]byte
	windowFPs         [groupedFrameScanWindowMaxSlots]atomic.Uint64
	windowMu          sync.Mutex
	windowHand        int
	windowLive        atomic.Int32
	windowEvictCursor atomic.Uint32
	windowSlots       [groupedFrameScanWindowMaxSlots]groupedFrameCacheSlot

	sketchMu sync.Mutex
	sketch   atomic.Pointer[groupedFrameTinyLFU]
}

func (c *groupedFrameCache) ensureTinyLFU() *groupedFrameTinyLFU {
	if c == nil || c.capacity <= 0 {
		return nil
	}
	if sk := c.sketch.Load(); sk != nil {
		return sk
	}
	c.sketchMu.Lock()
	defer c.sketchMu.Unlock()
	if sk := c.sketch.Load(); sk != nil {
		return sk
	}
	sk := newGroupedFrameTinyLFU(c.capacity)
	c.sketch.Store(sk)
	return sk
}

func (c *groupedFrameCache) metadataBytes() uint64 {
	if c == nil {
		return 0
	}
	return c.sketch.Load().memoryBytes()
}

func (c *groupedFrameCache) recordHit(start int64, verifyCRC bool, wasRef bool) {
	idx := ((uint64(start) * 0x9e3779b97f4a7c15) >> 60) & (groupedFrameCacheHitStripes - 1)
	n := c.hitStripes[idx].hits.Add(1)
	needAdvance := n&(tinyLFUAccessBatch-1) == 0
	// Always record the first hit after admission/CLOCK-sweep (!wasRef), and
	// sample ~1-in-8 steady-state hot hits using a Weyl-mixed top-bit predicate
	// so alternating hot keys in the same stripe never alias onto an unsampled residue.
	sampled := !wasRef || (((n*0x9e3779b97f4a7c15 ^ uint64(start)*0xbf58476d1ce4e5b9) >> 61) == 0)
	if sampled || needAdvance {
		if sk := c.sketch.Load(); sk != nil {
			if sampled {
				sk.increment(groupedFrameCacheHash(start, verifyCRC))
			}
			if needAdvance {
				sk.advanceWindow(tinyLFUAccessBatch, c)
			}
		}
	}
}

func (c *groupedFrameCache) recordWindowHit(start int64, verifyCRC bool) {
	_ = verifyCRC
	// Require 2 consecutive intra-frame scan-window hits (without an
	// intervening miss) before latching scan mode so a stray random hit never
	// triggers a 16-frame admission burst, while avoiding atomic writes once
	// scanModeBudget is already at full burst credit.
	if c.scanModeBudget.Load() < groupedFrameScanModeBurstCredits {
		if c.windowHitStreak.Add(1) >= groupedFrameScanModeLatchHits {
			c.scanModeBudget.Store(groupedFrameScanModeBurstCredits)
		}
	}
	// Count intra-frame scan-window hits in their own striped counter so they
	// appear in totalHits() without altering recordHit's main-hit batch
	// boundaries, sampling residues, or TinyLFU aging cadence.
	idx := ((uint64(start) * 0x9e3779b97f4a7c15) >> 60) & (groupedFrameCacheHitStripes - 1)
	c.hitStripes[idx].windowHits.Add(1)
}

// shouldAdmitScanWindow gates k > 1 scan-window admission so 1-hit random
// reads (random_read / random_read_parallel) never contend on windowMu or
// displace hot main residents, while sequential scans (full_scan / prefix_scan)
// admit on consecutive subIndex 0->1 touches and latch scan mode after 2
// consecutive intra-frame window hits so subsequent frames admit on subIndex 0.
func (c *groupedFrameCache) shouldAdmitScanWindow(wantFP uint64) bool {
	if c.windowCap <= 0 {
		return false
	}
	for {
		rem := c.scanModeBudget.Load()
		if rem <= 0 {
			break
		}
		if c.scanModeBudget.CompareAndSwap(rem, rem-1) {
			return true
		}
	}
	if c.lastRejectedFP.Load() == wantFP {
		c.lastRejectedFP.Store(0)
		return true
	}
	c.lastRejectedFP.Store(wantFP)
	return false
}

// mainLiveCount returns the number of currently occupied slots across main
// shards by summing the 16 cache-line-padded liveStripes (O(16) instead of
// scanning up to 512 shards). It is only called on cold scan-window paths when
// windowHasEntries is true.
func (c *groupedFrameCache) mainLiveCount() int {
	var total int64
	for i := range c.liveStripes {
		total += c.liveStripes[i].count.Load()
	}
	if total < 0 {
		return 0
	}
	return int(total)
}

// findWindowSlotByFP probes the single-cache-line windowFPs array starting
// with the most recently published slot (windowLastIdx), returning the first
// matching slot index or -1 on miss.
func (c *groupedFrameCache) findWindowSlotByFP(wantFP uint64) int {
	n := c.windowCap
	if n <= 0 {
		return -1
	}
	last := int(c.windowLastIdx.Load())
	if last < 0 || last >= n {
		last = 0
	}
	if c.windowFPs[last].Load() == wantFP {
		return last
	}
	for i := 0; i < n; i++ {
		if i != last && c.windowFPs[i].Load() == wantFP {
			return i
		}
	}
	return -1
}

func (c *groupedFrameCache) recordMiss(start int64, verifyCRC bool) {
	if c.windowHitStreak.Load() != 0 {
		c.windowHitStreak.Store(0)
	}
	idx := ((uint64(start) * 0x9e3779b97f4a7c15) >> 60) & (groupedFrameCacheHitStripes - 1)
	n := c.hitStripes[idx].misses.Add(1)
	if sk := c.sketch.Load(); sk != nil {
		sk.increment(groupedFrameCacheHash(start, verifyCRC))
		if n&(tinyLFUAccessBatch-1) == 0 {
			sk.advanceWindow(tinyLFUAccessBatch, c)
		}
	}
}

func (c *groupedFrameCache) totalHits() uint64 {
	total := c.hits.Load()
	for i := range c.hitStripes {
		total += c.hitStripes[i].hits.Load() + c.hitStripes[i].windowHits.Load()
	}
	return total
}

func (c *groupedFrameCache) totalMisses() uint64 {
	total := c.misses.Load()
	for i := range c.hitStripes {
		total += c.hitStripes[i].misses.Load()
	}
	return total
}

type groupedFrameCacheShard struct {
	mu           sync.Mutex
	cap          int
	stripe       uint8
	clock        uint64
	clockHand    int
	allocated    atomic.Bool
	liveCount    atomic.Int32
	admitFloor   atomic.Uint64 // packed (gen << 4) | (minEst & 0xF)
	rejectStreak atomic.Uint32
	slots        []groupedFrameCacheSlot
}

type groupedFrameCacheSlot struct {
	// fp is zero when the slot is empty or being mutated. Readers check fp before
	// taking the slot lock so non-matching slots are cheap and hit-path contention
	// is bounded to the target slot only.
	fp  atomic.Uint64
	ref atomic.Bool // CLOCK second-chance reference bit (test-before-set on hits)
	mu  sync.RWMutex

	valid             bool
	start             int64
	verifyCRC         bool
	expectedRecordLen uint32
	k                 int
	rawLen            uint32
	offsets           [MaxFrameK + 1]uint32
	raw               []byte
	rawPooled         bool
	buf               *groupedFrameRawBuf
	used              uint64

	// COW certificate fields: set only by storeCOWVerified after full CRC32
	// verification, COWRecordShape validation, and bounded decode.
	cowVerified    bool
	cowRecordBytes uint64
	cowDictID      uint64
	cowCodec       BlockCodec
	cowFrame       FrameHeader
	cowLimits      COWReadLimits
}

func newGroupedFrameCache(owner *File, entries, maxRaw int, maxBytes int64, budget *groupedFrameCacheBudget) *groupedFrameCache {
	if entries < 0 {
		entries = 0
	}
	if maxRaw < 0 {
		maxRaw = 0
	}
	if maxBytes < 0 {
		maxBytes = 0
	}
	c := &groupedFrameCache{owner: owner, maxRaw: maxRaw, maxBytes: maxBytes, budget: budget, capacity: entries}
	if entries <= 0 {
		return c
	}
	if entries >= 64 {
		c.windowCap = groupedFrameScanWindowMaxSlots
	} else if entries >= 16 {
		c.windowCap = 4
	}
	shards := groupedFrameShardCount(entries)
	c.shards = make([]groupedFrameCacheShard, shards)
	base := entries / shards
	rem := entries % shards
	for i := range c.shards {
		capForShard := base
		if i < rem {
			capForShard++
		}
		c.shards[i].cap = capForShard
		c.shards[i].stripe = uint8(i & (groupedFrameCacheHitStripes - 1))
	}
	return c
}

func groupedFrameShardCount(entries int) int {
	if entries <= 1 {
		if entries <= 0 {
			return 0
		}
		return 1
	}
	max := entries
	if entries >= 8 {
		// Target 4 slots/shard associativity so CLOCK second-chance and TinyLFU
		// admission operate over real intra-shard candidate sets.
		max = entries / 4
	}
	if max > groupedFrameCacheMaxShards {
		max = groupedFrameCacheMaxShards
	}
	shards := 1
	for shards*2 <= max {
		shards *= 2
	}
	return shards
}

func (c *groupedFrameCache) budgetBytes() uint64 {
	if c == nil {
		return 0
	}
	if c.budget != nil {
		return c.budget.budgetBytes()
	}
	if c.maxBytes <= 0 {
		return 0
	}
	return uint64(c.maxBytes)
}

func (c *groupedFrameCache) retained() uint64 {
	if c == nil {
		return 0
	}
	v := c.retainedBytes.Load()
	if v < 0 {
		return 0
	}
	return uint64(v)
}

func (c *groupedFrameCache) reserve(n int) bool {
	if c == nil || n <= 0 {
		return true
	}
	if c.maxBytes > 0 {
		want := int64(n)
		for {
			cur := c.retainedBytes.Load()
			if cur > c.maxBytes-want {
				return false
			}
			if c.retainedBytes.CompareAndSwap(cur, cur+want) {
				break
			}
		}
	} else {
		c.retainedBytes.Add(int64(n))
	}
	if c.budget != nil && !c.budget.reserve(n) {
		c.retainedBytes.Add(-int64(n))
		return false
	}
	return true
}

func (c *groupedFrameCache) reserveDeficit(n int) int {
	if c == nil || n <= 0 {
		return 0
	}
	var deficit int64
	if c.maxBytes > 0 {
		if need := c.retainedBytes.Load() + int64(n) - c.maxBytes; need > deficit {
			deficit = need
		}
	}
	if c.budget != nil {
		if limit := c.budget.limit.Load(); limit > 0 {
			if need := c.budget.retained.Load() + int64(n) - limit; need > deficit {
				deficit = need
			}
		}
	}
	if deficit <= 0 {
		return 0
	}
	if deficit > int64(n) {
		return n
	}
	return int(deficit)
}

func groupedFrameRawChargeBytes(raw []byte, pooled bool) int {
	if len(raw) == 0 {
		return 0
	}
	if pooled && cap(raw) > len(raw) {
		return cap(raw)
	}
	return len(raw)
}

func planOversizedPooledShrink(raw []byte, pooled bool) (needsShrink bool, usePooledShrink bool, targetCap int, chargeBytes int) {
	if pooled && len(raw) > 0 && cap(raw) > len(raw)*2 {
		needsShrink = true
		if len(raw) <= maxLargeDecodeScratchKeep {
			targetCap = roundUpDecodeScratchCap(len(raw))
			if targetCap > 0 && targetCap <= len(raw)*2 {
				return true, true, targetCap, targetCap
			}
		}
		return true, false, 0, len(raw)
	}
	return false, false, 0, groupedFrameRawChargeBytes(raw, pooled)
}

func (c *groupedFrameCache) commitOversizedPooledShrink(raw []byte, usePooledShrink bool, targetCap int, chargeBytes int) (shrunkRaw []byte, shrunkPooled bool, origRaw []byte) {
	origRaw = raw
	if usePooledShrink {
		shrunk := getDecodeScratch(len(raw))
		if cap(shrunk) == targetCap {
			shrunk = shrunk[:len(raw)]
			copy(shrunk, raw)
			return shrunk, true, origRaw
		}
		putDecodeScratch(shrunk)
	}
	shrunk := append([]byte(nil), raw...)
	if delta := chargeBytes - len(shrunk); delta > 0 {
		c.releaseRetained(delta)
	}
	return shrunk, false, origRaw
}

func slotReclaimableBytes(slot *groupedFrameCacheSlot) int {
	if slot == nil || !slot.valid {
		return 0
	}
	// Active COW borrows hold an extra reference on slot.buf, so evicting this
	// slot cannot immediately reclaim budget until the borrow releases.
	if slot.buf != nil && slot.buf.refs.Load() > 1 {
		return 0
	}
	return groupedFrameRawChargeBytes(slot.raw, slot.rawPooled)
}

func (c *groupedFrameCache) releaseRetained(n int) {
	if c == nil || n <= 0 {
		return
	}
	c.retainedBytes.Add(-int64(n))
	if c.budget != nil {
		c.budget.release(n)
	}
}

func groupedFrameCacheHash(start int64, verifyCRC bool) uint64 {
	x := uint64(start)
	if verifyCRC {
		x ^= 0x9e3779b97f4a7c15
	}
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

func (c *groupedFrameCache) shardFor(start int64, verifyCRC bool) *groupedFrameCacheShard {
	if c == nil || len(c.shards) == 0 {
		return nil
	}
	h := groupedFrameCacheHash(start, verifyCRC)
	return &c.shards[int(h&uint64(len(c.shards)-1))]
}

func validateGroupedFrameCacheState(k int, offsets *[MaxFrameK + 1]uint32, rawLen int) bool {
	if k <= 0 || k > MaxFrameK || rawLen < 0 {
		return false
	}
	prev := uint32(0)
	for i := 0; i < k+1; i++ {
		cur := offsets[i]
		if i == 0 && cur != 0 {
			return false
		}
		if cur < prev {
			return false
		}
		prev = cur
	}
	return uint32(rawLen) == offsets[k]
}

func groupedFrameOffsetsEqual(a, b *[MaxFrameK + 1]uint32, k int) bool {
	if k < 0 || k > MaxFrameK {
		return false
	}
	for i := 0; i < k+1; i++ {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

var emptyBorrowedValueBytes = []byte{}

type groupedFrameRawBuf struct {
	raw    []byte
	pooled bool
	refs   atomic.Int32
}

var groupedFrameRawBufPool = sync.Pool{
	New: func() any {
		return new(groupedFrameRawBuf)
	},
}

func getGroupedFrameRawBuf(raw []byte, pooled bool) *groupedFrameRawBuf {
	buf := groupedFrameRawBufPool.Get().(*groupedFrameRawBuf)
	buf.raw = raw
	buf.pooled = pooled
	buf.refs.Store(1)
	return buf
}

func putGroupedFrameRawBuf(buf *groupedFrameRawBuf) {
	if buf == nil {
		return
	}
	buf.raw = nil
	buf.pooled = false
	buf.refs.Store(0)
	groupedFrameRawBufPool.Put(buf)
}

func (c *groupedFrameCache) releaseRawBuf(buf *groupedFrameRawBuf, nonBlocking bool) bool {
	if buf == nil {
		return true
	}
	if buf.refs.Add(-1) != 0 {
		return false
	}
	raw, pooled := buf.raw, buf.pooled
	putGroupedFrameRawBuf(buf)
	c.releaseRawWithMode(raw, pooled, nonBlocking)
	return true
}

func (c *groupedFrameCache) releaseRaw(raw []byte, pooled bool) {
	c.releaseRawWithMode(raw, pooled, false)
}

func (c *groupedFrameCache) releaseRawNonBlocking(raw []byte, pooled bool) {
	c.releaseRawWithMode(raw, pooled, true)
}

func (c *groupedFrameCache) releaseRawWithMode(raw []byte, pooled, nonBlocking bool) {
	if c == nil || (len(raw) == 0 && (!pooled || cap(raw) == 0)) {
		return
	}
	c.releaseRetained(groupedFrameRawChargeBytes(raw, pooled))
	if !pooled {
		return
	}
	c.releases.Add(1)
	if c.owner != nil {
		if c.owner.closed.Load() {
			// A closed file cannot reuse its cached frames. Returning all of
			// them to the process pool can displace scratch used by live files.
			return
		}
		if nonBlocking {
			// Peer eviction reclaims a buffer from a cold victim file while
			// holding manager locks; return best-effort to the process-wide
			// pool without blocking or hoarding in the cold victim's stash.
			tryPutDecodeScratch(raw)
			return
		}
		c.owner.releaseDecodeScratch(raw)
		return
	}
	if nonBlocking {
		tryPutDecodeScratch(raw)
		return
	}
	putDecodeScratch(raw)
}

func allocGroupedReadBuf(dst []byte, oldLen, valLen int, growDst bool) []byte {
	need := oldLen + valLen
	if growDst && cap(dst) > 0 && need <= maxDecodeScratchKeep {
		nextCap := cap(dst) * 2
		if nextCap < need {
			nextCap = need
		}
		if nextCap > maxDecodeScratchKeep {
			nextCap = maxDecodeScratchKeep
		}
		return make([]byte, need, nextCap)
	}
	return make([]byte, need)
}

func (c *groupedFrameCache) readTo(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, f *File) (out []byte, usedDst bool, err error, hit bool) {
	return c.readAppendToWithGrow(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst[:0], false, false, f)
}

func (c *groupedFrameCache) readToWithGrow(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, growDst bool, f *File) (out []byte, usedDst bool, err error, hit bool) {
	return c.readAppendToWithGrow(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst[:0], false, growDst, f)
}

func (c *groupedFrameCache) readAppendTo(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, appendDst bool, f *File) (out []byte, usedDst bool, err error, hit bool) {
	return c.readAppendToWithGrow(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, subIndex, dst, appendDst, false, f)
}

func (c *groupedFrameCache) readAppendToWithGrow(start int64, verifyCRC bool, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, appendDst bool, growDst bool, f *File) (out []byte, usedDst bool, err error, hit bool) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 {
		return nil, false, nil, false
	}
	if expectedK <= 0 || expectedK > MaxFrameK || subIndex < 0 || subIndex >= expectedK {
		return nil, false, ErrCorrupt, true
	}
	var slots []groupedFrameCacheSlot
	countMiss := false
	s := c.shardFor(start, verifyCRC)
	if s != nil && s.cap > 0 {
		countMiss = true
		if s.allocated.Load() {
			slots = s.slots
		}
	}
	wantFP := groupedFrameCacheHash(start, verifyCRC) | 1
	// Keep the hot main-shard probe inline so k == 1 and hot main-cache hits
	// incur zero extra call overhead when the scan window is empty.
	for i := range slots {
		slot := &slots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || slot.start != start || slot.verifyCRC != verifyCRC || slot.k != expectedK || slot.rawLen != expectedRawLen || !groupedFrameOffsetsEqual(&slot.offsets, expectedOffsets, expectedK) {
			slot.mu.RUnlock()
			continue
		}
		valStart := slot.offsets[subIndex]
		valEnd := slot.offsets[subIndex+1]
		rawLen := slot.rawLen
		if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
			slot.mu.RUnlock()
			c.recordHit(start, verifyCRC, true)
			return nil, false, ErrCorrupt, true
		}
		wasRef := slot.ref.Load()
		if !wasRef {
			slot.ref.Store(true)
		}
		val := slot.raw[valStart:valEnd]
		if f != nil && f.templateLookup != nil && templ.IsEncodedPayload(val) {
			encoded := append([]byte(nil), val...)
			slot.mu.RUnlock()
			c.recordHit(start, verifyCRC, wasRef)
			if !appendDst {
				// ReadTo's existing template result is independently owned and
				// reports usedDst=false; append callers may reuse their full dst.
				dst = nil
			}
			decoded, decErr := templ.DecodePayloadAppend(dst, encoded, func(id uint64) (templ.TemplateDef, error) {
				return resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
			}, f.templateDecodeOpts)
			if decErr != nil {
				return nil, false, decErr, true
			}
			return decoded, false, nil, true
		}
		oldLen := len(dst)
		if dst != nil && cap(dst)-oldLen >= len(val) {
			out := dst[:oldLen+len(val)]
			copy(out[oldLen:], val)
			slot.mu.RUnlock()
			c.recordHit(start, verifyCRC, wasRef)
			return out, true, nil, true
		}
		// Materialize directly into the final owned append result while the
		// cache still owns raw. No borrowed bytes escape the slot lock.
		out := allocGroupedReadBuf(dst, oldLen, len(val), growDst)
		copy(out, dst)
		copy(out[oldLen:], val)
		slot.mu.RUnlock()
		c.recordHit(start, verifyCRC, wasRef)
		return out, false, nil, true
	}
	if c.windowCap > 0 && c.windowHasEntries.Load() {
		if winIdx := c.findWindowSlotByFP(wantFP); winIdx >= 0 {
			if out, usedDst, err, hit := c.readScanWindowAppendToWithGrow(winIdx, start, verifyCRC, wantFP, expectedK, expectedOffsets, expectedRawLen, subIndex, dst, appendDst, growDst, f); hit {
				return out, usedDst, err, true
			}
		}
	}
	// Stored slots are validated before publication, and hits match their full
	// identity under RLock. Only non-hits need the full offset walk.
	if !validateGroupedFrameCacheState(expectedK, expectedOffsets, int(expectedRawLen)) {
		return nil, false, ErrCorrupt, true
	}
	if countMiss {
		c.recordMiss(start, verifyCRC)
	}
	return nil, false, nil, false
}

func (c *groupedFrameCache) readScanWindowAppendTo(firstIdx int, start int64, verifyCRC bool, wantFP uint64, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, appendDst bool, f *File) (out []byte, usedDst bool, err error, hit bool) {
	return c.readScanWindowAppendToWithGrow(firstIdx, start, verifyCRC, wantFP, expectedK, expectedOffsets, expectedRawLen, subIndex, dst, appendDst, false, f)
}

func (c *groupedFrameCache) readScanWindowAppendToWithGrow(firstIdx int, start int64, verifyCRC bool, wantFP uint64, expectedK int, expectedOffsets *[MaxFrameK + 1]uint32, expectedRawLen uint32, subIndex int, dst []byte, appendDst bool, growDst bool, f *File) (out []byte, usedDst bool, err error, hit bool) {
	n := c.windowCap
	for step := 0; step < n; step++ {
		i := (firstIdx + step) % n
		if c.windowFPs[i].Load() != wantFP {
			continue
		}
		slot := &c.windowSlots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || slot.start != start || slot.verifyCRC != verifyCRC || slot.k != expectedK || slot.rawLen != expectedRawLen || !groupedFrameOffsetsEqual(&slot.offsets, expectedOffsets, expectedK) {
			slot.mu.RUnlock()
			continue
		}
		valStart := slot.offsets[subIndex]
		valEnd := slot.offsets[subIndex+1]
		rawLen := slot.rawLen
		if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
			slot.mu.RUnlock()
			c.recordWindowHit(start, verifyCRC)
			return nil, false, ErrCorrupt, true
		}
		val := slot.raw[valStart:valEnd]
		if f != nil && f.templateLookup != nil && templ.IsEncodedPayload(val) {
			encoded := append([]byte(nil), val...)
			slot.mu.RUnlock()
			c.recordWindowHit(start, verifyCRC)
			if !appendDst {
				// ReadTo's existing template result is independently owned and
				// reports usedDst=false; append callers may reuse their full dst.
				dst = nil
			}
			decoded, decErr := templ.DecodePayloadAppend(dst, encoded, func(id uint64) (templ.TemplateDef, error) {
				return resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
			}, f.templateDecodeOpts)
			if decErr != nil {
				return nil, false, decErr, true
			}
			return decoded, false, nil, true
		}
		oldLen := len(dst)
		if dst != nil && cap(dst)-oldLen >= len(val) {
			out := dst[:oldLen+len(val)]
			copy(out[oldLen:], val)
			slot.mu.RUnlock()
			c.recordWindowHit(start, verifyCRC)
			return out, true, nil, true
		}
		// Materialize directly into the final owned append result while the
		// cache still owns raw. No borrowed bytes escape the slot lock.
		out := allocGroupedReadBuf(dst, oldLen, len(val), growDst)
		copy(out, dst)
		copy(out[oldLen:], val)
		slot.mu.RUnlock()
		c.recordWindowHit(start, verifyCRC)
		return out, false, nil, true
	}
	return nil, false, nil, false
}

// readBatchAppend resolves all pointers in ptrs (all targeting the same grouped
// frame at start) from the decoded grouped-frame cache, pinning the backing
// buffer so slot.mu.RLock is released before copying/decoding each value.
func (c *groupedFrameCache) readBatchAppend(
	start int64,
	verifyCRC bool,
	expectedK int,
	expectedOffsets *[MaxFrameK + 1]uint32,
	expectedRawLen uint32,
	ptrs []page.ValuePtr,
	dst [][]byte,
	f *File,
) (hit bool, err error) {
	return c.readBatchAppendBounded(start, verifyCRC, expectedK, expectedOffsets, expectedRawLen, ptrs, dst, f, nil)
}

func (c *groupedFrameCache) readBatchAppendBounded(
	start int64,
	verifyCRC bool,
	expectedK int,
	expectedOffsets *[MaxFrameK + 1]uint32,
	expectedRawLen uint32,
	ptrs []page.ValuePtr,
	dst [][]byte,
	f *File,
	budget *groupedBatchBudget,
) (hit bool, err error) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 || len(ptrs) == 0 || len(dst) < len(ptrs) {
		return false, nil
	}
	if expectedK <= 0 || expectedK > MaxFrameK {
		return true, ErrCorrupt
	}
	s := c.shardFor(start, verifyCRC)
	if s == nil || s.cap <= 0 {
		return false, nil
	}
	var slots []groupedFrameCacheSlot
	if s.allocated.Load() {
		slots = s.slots
	}
	wantFP := groupedFrameCacheHash(start, verifyCRC) | 1
	pinFrom := func(target []groupedFrameCacheSlot, isWindow bool) (raw []byte, pinned *groupedFrameRawBuf, found bool, corrupt bool, missNilBuf bool) {
		for i := range target {
			slot := &target[i]
			if slot.fp.Load() != wantFP {
				continue
			}
			slot.mu.RLock()
			if slot.fp.Load() != wantFP || !slot.valid || slot.start != start || slot.verifyCRC != verifyCRC || slot.k != expectedK || slot.rawLen != expectedRawLen || !groupedFrameOffsetsEqual(&slot.offsets, expectedOffsets, expectedK) {
				slot.mu.RUnlock()
				continue
			}
			if uint32(len(slot.raw)) != expectedRawLen || slot.offsets[slot.k] != expectedRawLen {
				slot.mu.RUnlock()
				if isWindow {
					c.recordWindowHit(start, verifyCRC)
				} else {
					c.recordHit(start, verifyCRC, true)
				}
				return nil, nil, false, true, false
			}
			wasRef := true
			if !isWindow {
				wasRef = slot.ref.Load()
				if !wasRef {
					slot.ref.Store(true)
				}
			}
			raw = slot.raw
			if len(raw) > 0 {
				pinned = slot.buf
				if pinned == nil {
					slot.mu.RUnlock()
					return nil, nil, false, false, true
				}
				pinned.refs.Add(1)
			}
			slot.mu.RUnlock()
			if isWindow {
				c.recordWindowHit(start, verifyCRC)
			} else {
				c.recordHit(start, verifyCRC, wasRef)
			}
			return raw, pinned, true, false, false
		}
		return nil, nil, false, false, false
	}
	raw, pinned, found, corrupt, missNilBuf := pinFrom(slots, false)
	if corrupt {
		return true, ErrCorrupt
	}
	if missNilBuf {
		c.recordMiss(start, verifyCRC)
		return false, nil
	}
	if !found && c.windowCap > 0 && c.windowHasEntries.Load() {
		if winIdx := c.findWindowSlotByFP(wantFP); winIdx >= 0 {
			raw, pinned, found, corrupt, missNilBuf = pinFrom(c.windowSlots[winIdx:winIdx+1], true)
			if !found && !corrupt && !missNilBuf {
				raw, pinned, found, corrupt, missNilBuf = pinFrom(c.windowSlots[:c.windowCap], true)
			}
			if corrupt {
				return true, ErrCorrupt
			}
			if missNilBuf {
				c.recordMiss(start, verifyCRC)
				return false, nil
			}
		}
	}
	if !found {
		c.recordMiss(start, verifyCRC)
		return false, nil
	}
	if pinned != nil {
		defer c.releaseRawBuf(pinned, false)
	}
	bounded := budget != nil && budget.maxDecodedBytes > 0
	for i, ptr := range ptrs {
		if bounded && budget.baseIdx+i >= 2 && budget.decodedBytes >= budget.maxDecodedBytes {
			budget.written = i
			budget.stopped = true
			break
		}
		subIndex := int(page.ValuePtrSubIndex(ptr))
		if subIndex < 0 || subIndex >= expectedK {
			return true, ErrCorrupt
		}
		valStart := expectedOffsets[subIndex]
		valEnd := expectedOffsets[subIndex+1]
		if valEnd < valStart || valEnd > expectedRawLen {
			return true, ErrCorrupt
		}
		out, valErr := f.appendGroupedBatchValue(dst[i][:0], raw[valStart:valEnd])
		if valErr != nil {
			return true, valErr
		}
		if bounded && budget.baseIdx+i >= 2 && budget.decodedBytes+len(out) > budget.maxDecodedBytes {
			budget.written = i
			budget.stopped = true
			break
		}
		dst[i] = out
		if bounded {
			budget.decodedBytes += len(out)
			budget.written = i + 1
		}
	}
	return true, nil
}

// readByOffsetTo satisfies unverified (!verifyCRC) non-mmap grouped-frame reads
// directly from the cache before issuing a file ReadAt. Verified reads must
// validate the on-disk record CRC32 first and then use readTo to skip decode.
func (c *groupedFrameCache) readByOffsetTo(start int64, verifyCRC bool, ptr page.ValuePtr, subIndex int, dst []byte, f *File) (out []byte, usedDst bool, err error, hit bool) {
	return c.readByOffsetToWithGrow(start, verifyCRC, ptr, subIndex, dst, false, f)
}

func (c *groupedFrameCache) readByOffsetToWithGrow(start int64, verifyCRC bool, ptr page.ValuePtr, subIndex int, dst []byte, growDst bool, f *File) (out []byte, usedDst bool, err error, hit bool) {
	if verifyCRC || c == nil || c.capacity <= 0 || len(c.shards) == 0 {
		return nil, false, nil, false
	}
	lookupInSlots := func(slots []groupedFrameCacheSlot, shardVerifyCRC bool, wantFP uint64, isWindow bool) ([]byte, bool, error, bool) {
		recordHitFn := func(wasRef bool) {
			if isWindow {
				c.recordWindowHit(start, shardVerifyCRC)
			} else {
				c.recordHit(start, shardVerifyCRC, wasRef)
			}
		}
		for i := range slots {
			slot := &slots[i]
			if slot.fp.Load() != wantFP {
				continue
			}
			slot.mu.RLock()
			if slot.fp.Load() != wantFP || !slot.valid || slot.start != start || !(slot.verifyCRC || !verifyCRC) || slot.expectedRecordLen == 0 {
				slot.mu.RUnlock()
				continue
			}
			if !page.ValuePtrRecordLengthHintMatches(ptr, slot.expectedRecordLen) {
				slot.mu.RUnlock()
				recordHitFn(true)
				return nil, false, ErrCorrupt, true
			}
			if subIndex < 0 || subIndex >= slot.k {
				slot.mu.RUnlock()
				recordHitFn(true)
				return nil, false, ErrCorrupt, true
			}
			if slot.expectedRecordLen < uint32(headerWithoutCRC) {
				slot.mu.RUnlock()
				recordHitFn(true)
				return nil, false, ErrCorrupt, true
			}
			valueLen := slot.expectedRecordLen - uint32(headerWithoutCRC)
			if recordSizeExceedsMax(valueLen) {
				slot.mu.RUnlock()
				recordHitFn(true)
				return nil, false, ErrRecordTooLarge, true
			}
			rawLen := slot.rawLen
			if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
				slot.mu.RUnlock()
				recordHitFn(true)
				return nil, false, ErrRecordTooLarge, true
			}
			valStart := slot.offsets[subIndex]
			valEnd := slot.offsets[subIndex+1]
			if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
				slot.mu.RUnlock()
				recordHitFn(true)
				return nil, false, ErrCorrupt, true
			}
			wasRef := true
			if !isWindow {
				wasRef = slot.ref.Load()
				if !wasRef {
					slot.ref.Store(true)
				}
			}
			val := slot.raw[valStart:valEnd]
			if f != nil && f.templateLookup != nil && templ.IsEncodedPayload(val) {
				encoded := append([]byte(nil), val...)
				slot.mu.RUnlock()
				recordHitFn(wasRef)
				decoded, decErr := templ.DecodePayloadAppend(nil, encoded, func(id uint64) (templ.TemplateDef, error) {
					return resolveTemplateDef(id, f.templateLookup, f.templateDefCache)
				}, f.templateDecodeOpts)
				if decErr != nil {
					return nil, false, decErr, true
				}
				return decoded, false, nil, true
			}
			if dst != nil && cap(dst) >= len(val) {
				out := dst[:len(val)]
				copy(out, val)
				slot.mu.RUnlock()
				recordHitFn(wasRef)
				return out, true, nil, true
			}
			out := allocGroupedReadBuf(dst, 0, len(val), growDst)
			copy(out, val)
			slot.mu.RUnlock()
			recordHitFn(wasRef)
			return out, false, nil, true
		}
		return nil, false, nil, false
	}
	lookup := func(shardVerifyCRC bool) ([]byte, bool, error, bool) {
		wantFP := groupedFrameCacheHash(start, shardVerifyCRC) | 1
		s := c.shardFor(start, shardVerifyCRC)
		if s != nil && s.cap > 0 && s.allocated.Load() {
			if out, usedDst, err, hit := lookupInSlots(s.slots, shardVerifyCRC, wantFP, false); hit {
				return out, usedDst, err, true
			}
		}
		if c.windowCap > 0 && c.windowHasEntries.Load() {
			if winIdx := c.findWindowSlotByFP(wantFP); winIdx >= 0 {
				if out, usedDst, err, hit := lookupInSlots(c.windowSlots[winIdx:winIdx+1], shardVerifyCRC, wantFP, true); hit {
					return out, usedDst, err, true
				}
				return lookupInSlots(c.windowSlots[:c.windowCap], shardVerifyCRC, wantFP, true)
			}
		}
		return nil, false, nil, false
	}
	if verifyCRC {
		return lookup(true)
	}
	if out, usedDst, err, hit := lookup(false); hit {
		return out, usedDst, err, true
	}
	return lookup(true)
}

func cowReadLimitsDominate(caller, credit COWReadLimits) bool {
	return credit.MaxRecordBytes > 0 && credit.MaxRawBytes > 0 && credit.MaxValueBytes > 0 &&
		caller.MaxRecordBytes >= credit.MaxRecordBytes &&
		caller.MaxRawBytes >= credit.MaxRawBytes &&
		caller.MaxValueBytes >= credit.MaxValueBytes
}

// readCOWVerified serves a verified COW grouped value directly from a cached
// decoded frame without re-running CRC32 or decompression. It only matches
// slots populated by storeCOWVerified (full CRC32 + COWRecordShape + bounded
// decode), enforces caller COWReadLimits (including dictionary credit dominance
// for DictID != 0), and rejects template/compact-leaf payloads.
// checkShape runs while holding slot.mu.RLock() and MUST be lock-free / non-blocking.
// When useDst && requireDstCap is true, a hit is returned only if cap(dst) >= len(val),
// letting callers with pre-admitted scratch copy out under RLock without growing.
func (c *groupedFrameCache) readCOWVerified(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	dst []byte,
	useDst bool,
	requireDstCap bool,
) (out []byte, hit bool) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 || ptr.Offset < 4 || !page.ValuePtrIsGrouped(ptr) {
		return nil, false
	}
	start := int64(ptr.Offset - 4)
	subIndex := int(page.ValuePtrSubIndex(ptr))
	s := c.shardFor(start, true)
	if s == nil || s.cap <= 0 {
		return nil, false
	}
	var slots []groupedFrameCacheSlot
	if s.allocated.Load() {
		slots = s.slots
	}
	wantFP := groupedFrameCacheHash(start, true) | 1
	recordLenHint := page.ValuePtrRecordLength(ptr)
	if out, matched, hit := c.readSlotsCOWVerified(slots, ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, dst, useDst, requireDstCap, false); matched {
		if !hit {
			c.recordMiss(start, true)
		}
		return out, hit
	}
	if c.windowCap > 0 && c.windowHasEntries.Load() {
		if winIdx := c.findWindowSlotByFP(wantFP); winIdx >= 0 {
			if out, matched, hit := c.readSlotsCOWVerified(c.windowSlots[winIdx:winIdx+1], ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, dst, useDst, requireDstCap, true); matched {
				if !hit {
					c.recordMiss(start, true)
				}
				return out, hit
			}
			if out, matched, hit := c.readSlotsCOWVerified(c.windowSlots[:c.windowCap], ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, dst, useDst, requireDstCap, true); matched {
				if !hit {
					c.recordMiss(start, true)
				}
				return out, hit
			}
		}
	}
	c.recordMiss(start, true)
	return nil, false
}

func (c *groupedFrameCache) readSlotsCOWVerified(
	slots []groupedFrameCacheSlot,
	ptr page.ValuePtr,
	start int64,
	subIndex int,
	wantFP uint64,
	recordLenHint uint32,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	dst []byte,
	useDst bool,
	requireDstCap bool,
	isWindow bool,
) (out []byte, matched bool, hit bool) {
	for i := range slots {
		slot := &slots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || !slot.cowVerified || !slot.verifyCRC || slot.start != start {
			slot.mu.RUnlock()
			continue
		}
		if recordLenHint != 0 && uint64(recordLenHint)+4 != slot.cowRecordBytes {
			slot.mu.RUnlock()
			return nil, true, false
		}
		if subIndex < 0 || subIndex >= slot.k {
			slot.mu.RUnlock()
			return nil, true, false
		}
		valStart := slot.offsets[subIndex]
		valEnd := slot.offsets[subIndex+1]
		rawLen := slot.rawLen
		if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
			slot.mu.RUnlock()
			return nil, true, false
		}
		valLen := uint64(valEnd - valStart)
		if slot.cowRecordBytes > limits.MaxRecordBytes || uint64(rawLen) > limits.MaxRawBytes || valLen > limits.MaxValueBytes {
			slot.mu.RUnlock()
			return nil, true, false
		}
		if slot.cowDictID != 0 && !cowReadLimitsDominate(limits, slot.cowLimits) {
			slot.mu.RUnlock()
			return nil, true, false
		}
		if checkShape != nil {
			shape := COWRecordShape{
				RecordBytes: slot.cowRecordBytes,
				RawBytes:    uint64(rawLen),
				ValueBytes:  valLen,
				DictID:      slot.cowDictID,
				Compressed:  true,
				Codec:       slot.cowCodec,
				ptr:         ptr,
				limits:      limits,
				frame:       slot.cowFrame,
				valueStart:  valStart,
				valid:       true,
			}
			if !checkShape(shape) {
				slot.mu.RUnlock()
				return nil, true, false
			}
		}
		val := slot.raw[valStart:valEnd]
		if templ.IsEncodedPayload(val) || HasCompactLeafLogPayload(val) {
			slot.mu.RUnlock()
			return nil, true, false
		}
		if useDst {
			if requireDstCap && cap(dst) < len(val) {
				slot.mu.RUnlock()
				return nil, true, false
			}
			out = append(dst[:0], val...)
		} else {
			out = make([]byte, len(val))
			copy(out, val)
		}
		wasRef := true
		if !isWindow {
			wasRef = slot.ref.Load()
			if !wasRef {
				slot.ref.Store(true)
			}
		}
		slot.mu.RUnlock()
		if isWindow {
			c.recordWindowHit(start, true)
		} else {
			c.recordHit(start, true, wasRef)
		}
		return out, true, true
	}
	return nil, false, false
}

// pinCOWVerified locates a verified COW grouped frame entry matching ptr,
// limits, and checkShape, pins its backing buffer with an atomic refcount,
// releases slot.mu.RLock(), and returns the borrowed value subslice along with
// its pinned buffer handle. Callers MUST call c.releaseRawBuf(buf, false) once
// done with val when buf != nil.
//
// Template-encoded and compact-leaf payloads miss cleanly so callers fall back
// to the canonical decode+copy path.
func (c *groupedFrameCache) pinCOWVerified(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
) (val []byte, buf *groupedFrameRawBuf, hit bool) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 || ptr.Offset < 4 || !page.ValuePtrIsGrouped(ptr) {
		return nil, nil, false
	}
	start := int64(ptr.Offset - 4)
	subIndex := int(page.ValuePtrSubIndex(ptr))
	s := c.shardFor(start, true)
	if s == nil || s.cap <= 0 {
		return nil, nil, false
	}
	var slots []groupedFrameCacheSlot
	if s.allocated.Load() {
		slots = s.slots
	}
	wantFP := groupedFrameCacheHash(start, true) | 1
	recordLenHint := page.ValuePtrRecordLength(ptr)
	if rawVal, pinned, matched, hit := c.pinSlotsCOWVerified(slots, ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, false); matched {
		if !hit {
			c.recordMiss(start, true)
		}
		return rawVal, pinned, hit
	}
	if c.windowCap > 0 && c.windowHasEntries.Load() {
		if winIdx := c.findWindowSlotByFP(wantFP); winIdx >= 0 {
			if rawVal, pinned, matched, hit := c.pinSlotsCOWVerified(c.windowSlots[winIdx:winIdx+1], ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, true); matched {
				if !hit {
					c.recordMiss(start, true)
				}
				return rawVal, pinned, hit
			}
			if rawVal, pinned, matched, hit := c.pinSlotsCOWVerified(c.windowSlots[:c.windowCap], ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, true); matched {
				if !hit {
					c.recordMiss(start, true)
				}
				return rawVal, pinned, hit
			}
		}
	}
	c.recordMiss(start, true)
	return nil, nil, false
}

func (c *groupedFrameCache) pinSlotsCOWVerified(
	slots []groupedFrameCacheSlot,
	ptr page.ValuePtr,
	start int64,
	subIndex int,
	wantFP uint64,
	recordLenHint uint32,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	isWindow bool,
) (val []byte, buf *groupedFrameRawBuf, matched bool, hit bool) {
	for i := range slots {
		slot := &slots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || !slot.cowVerified || !slot.verifyCRC || slot.start != start {
			slot.mu.RUnlock()
			continue
		}
		if recordLenHint != 0 && uint64(recordLenHint)+4 != slot.cowRecordBytes {
			slot.mu.RUnlock()
			return nil, nil, true, false
		}
		if subIndex < 0 || subIndex >= slot.k {
			slot.mu.RUnlock()
			return nil, nil, true, false
		}
		valStart := slot.offsets[subIndex]
		valEnd := slot.offsets[subIndex+1]
		rawLen := slot.rawLen
		if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
			slot.mu.RUnlock()
			return nil, nil, true, false
		}
		valLen := uint64(valEnd - valStart)
		if slot.cowRecordBytes > limits.MaxRecordBytes || uint64(rawLen) > limits.MaxRawBytes || valLen > limits.MaxValueBytes {
			slot.mu.RUnlock()
			return nil, nil, true, false
		}
		if slot.cowDictID != 0 && !cowReadLimitsDominate(limits, slot.cowLimits) {
			slot.mu.RUnlock()
			return nil, nil, true, false
		}
		if checkShape != nil {
			shape := COWRecordShape{
				RecordBytes: slot.cowRecordBytes,
				RawBytes:    uint64(rawLen),
				ValueBytes:  valLen,
				DictID:      slot.cowDictID,
				Compressed:  true,
				Codec:       slot.cowCodec,
				ptr:         ptr,
				limits:      limits,
				frame:       slot.cowFrame,
				valueStart:  valStart,
				valid:       true,
			}
			if !checkShape(shape) {
				slot.mu.RUnlock()
				return nil, nil, true, false
			}
		}
		rawVal := slot.raw[valStart:valEnd:valEnd]
		if templ.IsEncodedPayload(rawVal) || HasCompactLeafLogPayload(rawVal) {
			slot.mu.RUnlock()
			return nil, nil, true, false
		}
		var pinned *groupedFrameRawBuf
		if len(rawVal) > 0 {
			pinned = slot.buf
			if pinned == nil {
				slot.mu.RUnlock()
				return nil, nil, true, false
			}
			pinned.refs.Add(1)
		} else {
			rawVal = emptyBorrowedValueBytes
		}
		wasRef := true
		if !isWindow {
			wasRef = slot.ref.Load()
			if !wasRef {
				slot.ref.Store(true)
			}
		}
		slot.mu.RUnlock()
		if isWindow {
			c.recordWindowHit(start, true)
		} else {
			c.recordHit(start, true, wasRef)
		}
		return rawVal, pinned, true, true
	}
	return nil, nil, false, false
}

// readCOWVerifiedBorrowed invokes fn with a zero-copy, pin-scoped borrowed
// slice of a cached verified COW grouped value. slot.mu.RLock() is always
// released before fn runs, and the backing buffer's releaseRaw is deferred
// until all pins drop to zero.
func (c *groupedFrameCache) readCOWVerifiedBorrowed(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	fn func([]byte) error,
) (handled bool, err error) {
	if fn == nil {
		return false, nil
	}
	val, buf, hit := c.pinCOWVerified(ptr, limits, checkShape)
	if !hit {
		return false, nil
	}
	if buf != nil {
		defer c.releaseRawBuf(buf, false)
	}
	return true, fn(val)
}

// VerifiedCOWGroupedFramePin holds a cursor-local pin on one decoded,
// COW-verified grouped value-log frame so sequential scans over adjacent
// records sharing (FileID, Offset) avoid repeated groupedFrameCache shard
// lookups, slot RWMutex acquisitions, atomic refcount traffic, and segment
// lookups.
//
// Callers MUST call Release when finished with the pin (and before closing the
// owning snapshot) so the backing buffer refcount or detached decode scratch is
// deterministically returned. Not safe for concurrent use; each scan cursor
// owns its own pin.
type VerifiedCOWGroupedFramePin struct {
	cache          *groupedFrameCache
	buf            *groupedFrameRawBuf
	detachedOwner  *File
	detachedRaw    []byte
	fileID         uint32
	offset         uint64
	raw            []byte
	offsets        [MaxFrameK + 1]uint32
	k              int
	rawLen         uint32
	cowRecordBytes uint64
	cowDictID      uint64
	cowCodec       BlockCodec
	cowFrame       FrameHeader
	cowLimits      COWReadLimits
	valid          bool
}

// Match reports whether this pin currently holds the decoded grouped frame for
// ptr's (FileID, Offset).
func (p *VerifiedCOWGroupedFramePin) Match(ptr page.ValuePtr) bool {
	return p != nil && p.valid && p.fileID == ptr.FileID && p.offset == ptr.Offset && page.ValuePtrIsGrouped(ptr)
}

// Release deterministically drops any pinned cache buffer or detached decode
// scratch held by this pin. Release is idempotent.
func (p *VerifiedCOWGroupedFramePin) Release() {
	if p == nil {
		return
	}
	if p.buf != nil {
		p.cache.releaseRawBuf(p.buf, false)
	} else if p.detachedRaw != nil {
		if p.detachedOwner != nil && !p.detachedOwner.closed.Load() {
			p.detachedOwner.releaseDecodeScratch(p.detachedRaw)
		}
	}
	p.cache = nil
	p.buf = nil
	p.detachedOwner = nil
	p.detachedRaw = nil
	p.raw = nil
	p.fileID = 0
	p.offset = 0
	p.k = 0
	p.rawLen = 0
	p.cowRecordBytes = 0
	p.cowDictID = 0
	p.cowCodec = 0
	p.cowFrame = FrameHeader{}
	p.cowLimits = COWReadLimits{}
	p.valid = false
}

// Value returns a zero-copy borrowed slice for ptr from this pinned frame after
// checking COW record length, sub-index bounds, COWReadLimits (including
// dictionary credit dominance), checkShape, and template/compact-leaf exclusion.
//
// Returned bytes remain valid only until the next Release or overwrite of p.
func (p *VerifiedCOWGroupedFramePin) Value(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
) ([]byte, bool) {
	if p == nil || !p.valid || p.fileID != ptr.FileID || p.offset != ptr.Offset || !page.ValuePtrIsGrouped(ptr) {
		return nil, false
	}
	recordLenHint := page.ValuePtrRecordLength(ptr)
	if recordLenHint != 0 && uint64(recordLenHint)+4 != p.cowRecordBytes {
		return nil, false
	}
	subIndex := int(page.ValuePtrSubIndex(ptr))
	if subIndex < 0 || subIndex >= p.k {
		return nil, false
	}
	valStart := p.offsets[subIndex]
	valEnd := p.offsets[subIndex+1]
	rawLen := p.rawLen
	if valEnd < valStart || valEnd > rawLen || uint32(len(p.raw)) != rawLen || p.offsets[p.k] != rawLen {
		return nil, false
	}
	valLen := uint64(valEnd - valStart)
	if p.cowRecordBytes > limits.MaxRecordBytes || uint64(rawLen) > limits.MaxRawBytes || valLen > limits.MaxValueBytes {
		return nil, false
	}
	if p.cowDictID != 0 && !cowReadLimitsDominate(limits, p.cowLimits) {
		return nil, false
	}
	if checkShape != nil {
		shape := COWRecordShape{
			RecordBytes: p.cowRecordBytes,
			RawBytes:    uint64(rawLen),
			ValueBytes:  valLen,
			DictID:      p.cowDictID,
			Compressed:  true,
			Codec:       p.cowCodec,
			ptr:         ptr,
			limits:      limits,
			frame:       p.cowFrame,
			valueStart:  valStart,
			valid:       true,
		}
		if !checkShape(shape) {
			return nil, false
		}
	}
	rawVal := p.raw[valStart:valEnd:valEnd]
	if templ.IsEncodedPayload(rawVal) || HasCompactLeafLogPayload(rawVal) {
		return nil, false
	}
	if len(rawVal) == 0 {
		rawVal = emptyBorrowedValueBytes
	}
	return rawVal, true
}

func (p *VerifiedCOWGroupedFramePin) setCached(
	c *groupedFrameCache,
	buf *groupedFrameRawBuf,
	fileID uint32,
	offset uint64,
	raw []byte,
	k int,
	offsets *[MaxFrameK + 1]uint32,
	rawLen uint32,
	cowRecordBytes uint64,
	cowDictID uint64,
	cowCodec BlockCodec,
	cowFrame FrameHeader,
	cowLimits COWReadLimits,
) {
	p.cache = c
	p.buf = buf
	p.detachedOwner = nil
	p.detachedRaw = nil
	p.fileID = fileID
	p.offset = offset
	p.raw = raw
	copy(p.offsets[:k+1], offsets[:k+1])
	p.k = k
	p.rawLen = rawLen
	p.cowRecordBytes = cowRecordBytes
	p.cowDictID = cowDictID
	p.cowCodec = cowCodec
	p.cowFrame = cowFrame
	p.cowLimits = cowLimits
	p.valid = true
}

func (p *VerifiedCOWGroupedFramePin) setDetached(
	owner *File,
	raw []byte,
	fileID uint32,
	offset uint64,
	k int,
	offsets *[MaxFrameK + 1]uint32,
	shape COWRecordShape,
) {
	p.cache = nil
	p.buf = nil
	p.detachedOwner = owner
	p.detachedRaw = raw
	p.fileID = fileID
	p.offset = offset
	p.raw = raw
	copy(p.offsets[:k+1], offsets[:k+1])
	p.k = k
	p.rawLen = uint32(len(raw))
	p.cowRecordBytes = shape.RecordBytes
	p.cowDictID = shape.DictID
	p.cowCodec = shape.Codec
	p.cowFrame = shape.frame
	p.cowLimits = shape.limits
	p.valid = true
}

// pinFrameCOWVerified locates a verified COW grouped frame entry matching ptr,
// limits, and checkShape, pins its backing buffer into dst, releases
// slot.mu.RLock(), and returns the borrowed value slice for ptr's sub-index.
// matched=true, hit=false means the frame is present in the cache but rejected
// by policy/template/compact-leaf checks so the caller should fall back without
// re-decoding the frame.
func (c *groupedFrameCache) pinFrameCOWVerified(
	ptr page.ValuePtr,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	dst *VerifiedCOWGroupedFramePin,
) (val []byte, matched bool, hit bool) {
	if c == nil || dst == nil || c.capacity <= 0 || len(c.shards) == 0 || ptr.Offset < 4 || !page.ValuePtrIsGrouped(ptr) {
		return nil, false, false
	}
	start := int64(ptr.Offset - 4)
	subIndex := int(page.ValuePtrSubIndex(ptr))
	s := c.shardFor(start, true)
	if s == nil || s.cap <= 0 {
		return nil, false, false
	}
	var slots []groupedFrameCacheSlot
	if s.allocated.Load() {
		slots = s.slots
	}
	wantFP := groupedFrameCacheHash(start, true) | 1
	recordLenHint := page.ValuePtrRecordLength(ptr)
	if rawVal, foundSlot, ok := c.pinSlotsFrameCOWVerified(slots, ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, false, dst); foundSlot {
		if !ok {
			c.recordMiss(start, true)
		}
		return rawVal, true, ok
	}
	if c.windowCap > 0 && c.windowHasEntries.Load() {
		if winIdx := c.findWindowSlotByFP(wantFP); winIdx >= 0 {
			if rawVal, foundSlot, ok := c.pinSlotsFrameCOWVerified(c.windowSlots[winIdx:winIdx+1], ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, true, dst); foundSlot {
				if !ok {
					c.recordMiss(start, true)
				}
				return rawVal, true, ok
			}
			if rawVal, foundSlot, ok := c.pinSlotsFrameCOWVerified(c.windowSlots[:c.windowCap], ptr, start, subIndex, wantFP, recordLenHint, limits, checkShape, true, dst); foundSlot {
				if !ok {
					c.recordMiss(start, true)
				}
				return rawVal, true, ok
			}
		}
	}
	c.recordMiss(start, true)
	return nil, false, false
}

func (c *groupedFrameCache) pinSlotsFrameCOWVerified(
	slots []groupedFrameCacheSlot,
	ptr page.ValuePtr,
	start int64,
	subIndex int,
	wantFP uint64,
	recordLenHint uint32,
	limits COWReadLimits,
	checkShape func(COWRecordShape) bool,
	isWindow bool,
	dst *VerifiedCOWGroupedFramePin,
) (val []byte, matched bool, hit bool) {
	for i := range slots {
		slot := &slots[i]
		if slot.fp.Load() != wantFP {
			continue
		}
		slot.mu.RLock()
		if slot.fp.Load() != wantFP || !slot.valid || !slot.cowVerified || !slot.verifyCRC || slot.start != start {
			slot.mu.RUnlock()
			continue
		}
		if recordLenHint != 0 && uint64(recordLenHint)+4 != slot.cowRecordBytes {
			slot.mu.RUnlock()
			return nil, true, false
		}
		if subIndex < 0 || subIndex >= slot.k {
			slot.mu.RUnlock()
			return nil, true, false
		}
		valStart := slot.offsets[subIndex]
		valEnd := slot.offsets[subIndex+1]
		rawLen := slot.rawLen
		if valEnd < valStart || valEnd > rawLen || uint32(len(slot.raw)) != rawLen || slot.offsets[slot.k] != rawLen {
			slot.mu.RUnlock()
			return nil, true, false
		}
		valLen := uint64(valEnd - valStart)
		if slot.cowRecordBytes > limits.MaxRecordBytes || uint64(rawLen) > limits.MaxRawBytes || valLen > limits.MaxValueBytes {
			slot.mu.RUnlock()
			return nil, true, false
		}
		if slot.cowDictID != 0 && !cowReadLimitsDominate(limits, slot.cowLimits) {
			slot.mu.RUnlock()
			return nil, true, false
		}
		if checkShape != nil {
			shape := COWRecordShape{
				RecordBytes: slot.cowRecordBytes,
				RawBytes:    uint64(rawLen),
				ValueBytes:  valLen,
				DictID:      slot.cowDictID,
				Compressed:  true,
				Codec:       slot.cowCodec,
				ptr:         ptr,
				limits:      limits,
				frame:       slot.cowFrame,
				valueStart:  valStart,
				valid:       true,
			}
			if !checkShape(shape) {
				slot.mu.RUnlock()
				return nil, true, false
			}
		}
		rawVal := slot.raw[valStart:valEnd:valEnd]
		if templ.IsEncodedPayload(rawVal) || HasCompactLeafLogPayload(rawVal) {
			slot.mu.RUnlock()
			return nil, true, false
		}
		var pinned *groupedFrameRawBuf
		if rawLen > 0 {
			pinned = slot.buf
			if pinned == nil {
				slot.mu.RUnlock()
				return nil, true, false
			}
			pinned.refs.Add(1)
		}
		if len(rawVal) == 0 {
			rawVal = emptyBorrowedValueBytes
		}
		dst.setCached(
			c,
			pinned,
			ptr.FileID,
			ptr.Offset,
			slot.raw,
			slot.k,
			&slot.offsets,
			rawLen,
			slot.cowRecordBytes,
			slot.cowDictID,
			slot.cowCodec,
			slot.cowFrame,
			slot.cowLimits,
		)
		wasRef := true
		if !isWindow {
			wasRef = slot.ref.Load()
			if !wasRef {
				slot.ref.Store(true)
			}
		}
		slot.mu.RUnlock()
		if isWindow {
			c.recordWindowHit(start, true)
		} else {
			c.recordHit(start, true, wasRef)
		}
		return rawVal, true, true
	}
	return nil, false, false
}

func (c *groupedFrameCache) store(start int64, verifyCRC bool, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	return c.storeEntry(start, verifyCRC, 0, k, offsets, raw, pooled, false, COWRecordShape{})
}

func (c *groupedFrameCache) storeWithRecordLen(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	return c.storeEntry(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, false, COWRecordShape{})
}

func (c *groupedFrameCache) storeCOWVerified(start int64, shape COWRecordShape, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) bool {
	if !shape.valid || shape.leaf || !shape.Compressed || shape.frame.K == 0 {
		return false
	}
	var expectedRecordLen uint32
	if shape.RecordBytes >= 4 && shape.RecordBytes-4 <= math.MaxUint32 {
		expectedRecordLen = uint32(shape.RecordBytes - 4)
	}
	return c.storeEntryWithPin(start, true, expectedRecordLen, int(shape.frame.K), offsets, raw, pooled, true, shape, nil, nil)
}

func (c *groupedFrameCache) storeCOWVerifiedAndPin(start int64, shape COWRecordShape, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool) (bool, *groupedFrameRawBuf, COWReadLimits) {
	if !shape.valid || shape.leaf || !shape.Compressed || shape.frame.K == 0 {
		return false, nil, COWReadLimits{}
	}
	var expectedRecordLen uint32
	if shape.RecordBytes >= 4 && shape.RecordBytes-4 <= math.MaxUint32 {
		expectedRecordLen = uint32(shape.RecordBytes - 4)
	}
	var pinned *groupedFrameRawBuf
	limitsOut := shape.limits
	stored := c.storeEntryWithPin(start, true, expectedRecordLen, int(shape.frame.K), offsets, raw, pooled, true, shape, &pinned, &limitsOut)
	if !stored {
		return false, nil, COWReadLimits{}
	}
	return true, pinned, limitsOut
}

func tinyLFUShouldAdmit(candEst, victimEst uint8, victimRef bool) bool {
	if victimEst == 0 {
		return true
	}
	if uint16(candEst) >= uint16(victimEst)+uint16(tinyLFUAdmitMargin) {
		return true
	}
	return !victimRef && candEst > victimEst
}

func (c *groupedFrameCache) storeEntry(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool, cowVerified bool, shape COWRecordShape) bool {
	return c.storeEntryWithPin(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, nil, nil)
}

func (c *groupedFrameCache) storeEntryWithPin(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool, cowVerified bool, shape COWRecordShape, pinOut **groupedFrameRawBuf, limitsOut *COWReadLimits) (stored bool) {
	if c == nil || c.capacity <= 0 || len(c.shards) == 0 {
		if c != nil {
			c.skippedDisabled.Add(1)
		}
		return false
	}
	if !validateGroupedFrameCacheState(k, &offsets, len(raw)) {
		c.skippedOversize.Add(1)
		return false
	}
	if c.maxRaw > 0 && len(raw) > c.maxRaw {
		c.skippedOversize.Add(1)
		return false
	}
	s := c.shardFor(start, verifyCRC)
	if s == nil || s.cap <= 0 {
		c.skippedDisabled.Add(1)
		return false
	}
	h := groupedFrameCacheHash(start, verifyCRC)
	wantFP := h | 1

	// Pre-lock fast-reject when the shard is already full and populated with
	// hot entries: avoid taking s.mu on cold 1-hit scan candidates while
	// resampling admitFloor every 64th rejected miss and never blocking
	// same-key replacements/upgrades.
	if s.cap > 1 && s.allocated.Load() && int(s.liveCount.Load()) >= s.cap {
		if sk := c.sketch.Load(); sk != nil {
			g := sk.gen.Load()
			packed := s.admitFloor.Load()
			floor := uint32(packed & 0xF)
			if g&1 == 0 && (packed>>4) == g && floor >= 2 {
				sameKey := false
				slots := s.slots
				for i := range slots {
					if slots[i].fp.Load() == wantFP {
						sameKey = true
						break
					}
				}
				est := sk.estimate(h)
				if !sameKey && uint32(est) <= floor {
					if s.rejectStreak.Add(1)&(tinyLFUAccessBatch-1) != 0 {
						if k > 1 && c.windowCap > 0 && c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, est >= 2) {
							return true
						}
						c.skippedAdmission.Add(1)
						return false
					}
				}
			}
		}
	}

	if !s.mu.TryLock() {
		c.skippedContention.Add(1)
		return false
	}
	shardLocked := true
	unlockShard := func() {
		if shardLocked {
			shardLocked = false
			s.mu.Unlock()
		}
	}
	defer unlockShard()

	victimIdx := -1
	replaced := false
	var sk *groupedFrameTinyLFU
	var candEst uint8

	needsShrink, usePooledShrink, targetCap, chargeBytes := planOversizedPooledShrink(raw, pooled)
	if !s.allocated.Load() {
		if !c.reserve(chargeBytes) {
			eligible, budgetImpossible := c.allowPeerEvictAdmissionLocked(h, chargeBytes)
			if budgetImpossible {
				c.skippedBudget.Add(1)
				return false
			}
			if !eligible {
				unlockShard()
				if k > 1 && c.windowCap > 0 && c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, false) {
					return true
				}
				c.skippedAdmission.Add(1)
				return false
			}
			if !c.reserveWithPeerEvict(chargeBytes) {
				c.skippedBudget.Add(1)
				return false
			}
		}
		s.slots = make([]groupedFrameCacheSlot, s.cap)
		s.allocated.Store(true)
		sk = c.ensureTinyLFU()
	} else {
		// Replace any existing entry for the same identity in this shard. The new
		// entry includes K/raw length/offsets, so stale state cannot be reused across
		// frame shape changes at the same file-local start. Preserve any stricter
		// existing dictionary COW credit so a racing broader reader cannot downgrade it.
		for i := range s.slots {
			slot := &s.slots[i]
			if slot.valid && slot.start == start && slot.verifyCRC == verifyCRC {
				if cowVerified && slot.cowVerified && shape.DictID != 0 && slot.cowDictID == shape.DictID &&
					cowReadLimitsDominate(shape.limits, slot.cowLimits) {
					shape.limits = slot.cowLimits
				}
				s.evictSlotLocked(c, i)
				replaced = true
			}
		}

		sk = c.ensureTinyLFU()
		candEstReady := false
		getCandEst := func() uint8 {
			if !candEstReady {
				candEst = sk.estimate(h)
				candEstReady = true
			}
			return candEst
		}
		if !replaced && s.emptyIndexLocked() >= 0 && c.windowCap > 0 && c.windowHasEntries.Load() && c.mainLiveCount()+int(c.windowLive.Load()) >= c.capacity {
			// Total entry capacity is full because the scan window is borrowing
			// slots from main shards. Only allow reclaiming this empty main slot
			// from the scan window when the candidate matches or beats this
			// shard's coldest resident (or has frequency >= 2 when empty); cold
			// 1-pass scan frames stay in the scan window instead of bypassing
			// TinyLFU through borrowed empty main slots.
			cand := getCandEst()
			hasResident := false
			var minEst uint8 = 15
			for i := range s.slots {
				sl := &s.slots[i]
				if !sl.valid {
					continue
				}
				hasResident = true
				if e := sk.estimate(groupedFrameCacheHash(sl.start, sl.verifyCRC)); e < minEst {
					minEst = e
				}
			}
			allowReclaim := (!hasResident && cand >= 2) || (hasResident && (minEst == 0 || (cand >= 2 && cand >= minEst)))
			if !allowReclaim {
				unlockShard()
				if k > 1 && c.windowCap > 0 && c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, cand >= 2) {
					return true
				}
				c.skippedAdmission.Add(1)
				return false
			}
		}
		if s.cap > 1 && !replaced && s.emptyIndexLocked() < 0 {
			var victimRef bool
			var victimEst uint8
			victimIdx, victimRef, victimEst = s.clockVictimLocked(sk)
			if victimIdx >= 0 && !tinyLFUShouldAdmit(getCandEst(), victimEst, victimRef) {
				allowPeer := getCandEst() >= 2
				unlockShard()
				if k > 1 && c.windowCap > 0 && c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, allowPeer) {
					return true
				}
				c.skippedAdmission.Add(1)
				return false
			}
		}

		for !c.reserve(chargeBytes) {
			if s.cap > 1 && !replaced {
				deficit := c.reserveDeficit(chargeBytes)
				if deficit <= 0 {
					continue
				}
				// Pre-validate ALL local victims needed to cover the actual
				// byte deficit against TinyLFU before evicting any resident
				// slot, accounting for COW-pinned frames (0 reclaimable bytes)
				// and CLOCK second-chance semantics without mutating ref bits.
				var planStack [8]int
				plan := planStack[:0]
				plannedBytes := 0
				if victimIdx >= 0 && s.slots[victimIdx].valid {
					plan = append(plan, victimIdx)
					plannedBytes += slotReclaimableBytes(&s.slots[victimIdx])
				}
				cand := getCandEst()
				hand := s.clockHand
				for pass := 0; pass < 2 && plannedBytes < deficit; pass++ {
					for step := 0; step < len(s.slots) && plannedBytes < deficit; step++ {
						i := (hand + step) % len(s.slots)
						if !s.slots[i].valid {
							continue
						}
						dup := false
						for _, p := range plan {
							if p == i {
								dup = true
								break
							}
						}
						if dup {
							continue
						}
						ref := s.slots[i].ref.Load()
						if pass == 0 && ref {
							continue
						}
						// Pass 1 treats Pass-0-skipped ref=true slots as
						// effRef=false, matching clockVictimLocked's second-chance sweep.
						effRef := ref && pass == 0
						vEst := sk.estimate(groupedFrameCacheHash(s.slots[i].start, s.slots[i].verifyCRC))
						if !tinyLFUShouldAdmit(cand, vEst, effRef) {
							unlockShard()
							if k > 1 && c.windowCap > 0 && c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, cand >= 2) {
								return true
							}
							c.skippedAdmission.Add(1)
							return false
						}
						plan = append(plan, i)
						plannedBytes += slotReclaimableBytes(&s.slots[i])
					}
				}
				if len(plan) == 0 {
					eligible, budgetImpossible := c.allowPeerEvictAdmissionLocked(h, chargeBytes)
					if budgetImpossible {
						c.skippedBudget.Add(1)
						return false
					}
					if !eligible {
						unlockShard()
						if k > 1 && c.windowCap > 0 && c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, false) {
							return true
						}
						c.skippedAdmission.Add(1)
						return false
					}
					if c.reserveWithPeerEvict(chargeBytes) {
						break
					}
					c.skippedBudget.Add(1)
					return false
				}
				reserved := false
				for _, idx := range plan {
					if c.reserve(chargeBytes) {
						reserved = true
						break
					}
					if !s.slots[idx].valid {
						continue
					}
					s.evictSlotLocked(c, idx)
					if len(s.slots) > 0 {
						s.clockHand = (idx + 1) % len(s.slots)
					}
					if idx == victimIdx {
						victimIdx = -1
					}
				}
				if reserved {
					break
				}
				continue
			}

			// Single-slot shard or same-key replacement: evict one local victim
			// (if any) or fall through to peer eviction.
			idx := victimIdx
			if idx >= 0 && !s.slots[idx].valid {
				idx = -1
				victimIdx = -1
			}
			if idx < 0 {
				idx, _, _ = s.clockVictimLocked(sk)
			}
			if idx < 0 {
				eligible, budgetImpossible := c.allowPeerEvictAdmissionLocked(h, chargeBytes)
				if budgetImpossible {
					c.skippedBudget.Add(1)
					return false
				}
				if !eligible {
					unlockShard()
					if k > 1 && c.windowCap > 0 && c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, false) {
						return true
					}
					c.skippedAdmission.Add(1)
					return false
				}
				if c.reserveWithPeerEvict(chargeBytes) {
					break
				}
				c.skippedBudget.Add(1)
				return false
			}
			s.evictSlotLocked(c, idx)
			if idx == victimIdx {
				victimIdx = -1
			}
		}
	}

	idx := s.emptyIndexLocked()
	if idx < 0 {
		if victimIdx >= 0 && s.slots[victimIdx].valid {
			idx = victimIdx
			s.evictSlotLocked(c, idx)
		} else {
			var victimRef bool
			var victimEst uint8
			idx, victimRef, victimEst = s.clockVictimLocked(sk)
			if idx >= 0 {
				est := sk.estimate(h)
				if s.cap > 1 && !replaced && !tinyLFUShouldAdmit(est, victimEst, victimRef) {
					c.releaseRetained(chargeBytes)
					unlockShard()
					if k > 1 && c.windowCap > 0 && c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, est >= 2) {
						return true
					}
					c.skippedAdmission.Add(1)
					return false
				}
				s.evictSlotLocked(c, idx)
			}
		}
	}
	if idx < 0 {
		// Should only happen with a zero-capacity shard, guarded above. Release the
		// reservation and let the caller keep ownership of raw.
		c.releaseRetained(chargeBytes)
		c.skippedBudget.Add(1)
		return false
	}

	var releaseOversizedPooled []byte
	if needsShrink {
		raw, pooled, releaseOversizedPooled = c.commitOversizedPooledShrink(raw, usePooledShrink, targetCap, chargeBytes)
	}

	var releaseZeroPooled []byte
	if len(raw) == 0 {
		if pooled && cap(raw) > 0 {
			releaseZeroPooled = raw
		}
		raw = nil
		pooled = false
	}
	var buf *groupedFrameRawBuf
	if len(raw) > 0 {
		buf = getGroupedFrameRawBuf(raw, pooled)
		if pinOut != nil {
			buf.refs.Store(2)
			*pinOut = buf
		}
	}
	if limitsOut != nil && cowVerified {
		*limitsOut = shape.limits
	}

	s.clock++
	slot := &s.slots[idx]
	slot.mu.Lock()
	// Block new readers while publishing; evictSlotLocked already clears fp, but
	// empty slots may still hold zero from initialization.
	slot.fp.Store(0)
	slot.ref.Store(false)
	slot.start = start
	slot.verifyCRC = verifyCRC
	slot.expectedRecordLen = expectedRecordLen
	slot.k = k
	slot.rawLen = uint32(len(raw))
	slot.offsets = offsets
	slot.raw = raw
	slot.rawPooled = pooled
	slot.buf = buf
	slot.used = s.clock
	slot.cowVerified = cowVerified
	if cowVerified {
		slot.cowRecordBytes = shape.RecordBytes
		slot.cowDictID = shape.DictID
		slot.cowCodec = shape.Codec
		slot.cowFrame = shape.frame
		slot.cowLimits = shape.limits
	} else {
		slot.cowRecordBytes = 0
		slot.cowDictID = 0
		slot.cowCodec = 0
		slot.cowFrame = FrameHeader{}
		slot.cowLimits = COWReadLimits{}
	}
	slot.valid = true
	s.liveCount.Add(1)
	c.liveStripes[s.stripe].count.Add(1)
	s.admitFloor.Store(0)
	s.rejectStreak.Store(0)
	slot.fp.Store(wantFP)
	slot.mu.Unlock()
	unlockShard()
	if c.windowCap > 0 && c.windowHasEntries.Load() {
		c.evictFromScanWindowIfPresent(start, verifyCRC, wantFP)
		for c.windowHasEntries.Load() && c.mainLiveCount()+int(c.windowLive.Load()) > c.capacity {
			if !c.evictOldestFromScanWindow() {
				break
			}
		}
	}
	if releaseOversizedPooled != nil {
		putDecodeScratch(releaseOversizedPooled)
	}
	if releaseZeroPooled != nil {
		c.releaseRaw(releaseZeroPooled, true)
	}
	c.stores.Add(1)
	return true
}

// storeScanWindow admits a multi-record (k > 1) frame rejected by main-cache
// TinyLFU into the small inline FIFO scan window so sequential intra-frame
// reads hit without evicting hot main-cache residents or inflating sketch
// counters. Callers MUST NOT hold any shard mutex.
func (c *groupedFrameCache) storeScanWindow(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool, cowVerified bool, shape COWRecordShape) bool {
	return c.storeScanWindowWithPin(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, nil, nil)
}

func (c *groupedFrameCache) storeScanWindowWithPin(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool, cowVerified bool, shape COWRecordShape, pinOut **groupedFrameRawBuf, limitsOut *COWReadLimits) (stored bool) {
	return c.storeScanWindowWithPinMode(start, verifyCRC, expectedRecordLen, k, offsets, raw, pooled, cowVerified, shape, pinOut, limitsOut, true)
}

func (c *groupedFrameCache) storeScanWindowWithPinMode(start int64, verifyCRC bool, expectedRecordLen uint32, k int, offsets [MaxFrameK + 1]uint32, raw []byte, pooled bool, cowVerified bool, shape COWRecordShape, pinOut **groupedFrameRawBuf, limitsOut *COWReadLimits, allowPeerEvict bool) (stored bool) {
	if c == nil || c.windowCap <= 0 || k <= 1 {
		return false
	}
	wantFP := groupedFrameCacheHash(start, verifyCRC) | 1
	if !c.shouldAdmitScanWindow(wantFP) {
		return false
	}
	needsShrink, usePooledShrink, targetCap, chargeBytes := planOversizedPooledShrink(raw, pooled)
	if c.maxBytes > 0 && int64(chargeBytes) > c.maxBytes {
		return false
	}
	if c.budget != nil {
		if limit := c.budget.limit.Load(); limit > 0 && int64(chargeBytes) > limit {
			return false
		}
	}
	if !c.windowMu.TryLock() {
		return false
	}
	winLocked := true
	unlockWin := func() {
		if winLocked {
			winLocked = false
			c.windowMu.Unlock()
		}
	}
	defer unlockWin()

	idx, evictedWindow := c.prepareWindowSlotLocked(start, verifyCRC, &shape, cowVerified)

	// Enforce total entry capacity (<= c.capacity) when expanding into a newly
	// occupied window slot while the main cache is already at full entry count.
	if !evictedWindow && c.mainLiveCount()+int(c.windowLive.Load()) >= c.capacity {
		unlockWin()
		c.evictOneMainSlotForWindow()
		c.windowMu.Lock()
		winLocked = true
		idx, _ = c.prepareWindowSlotLocked(start, verifyCRC, &shape, cowVerified)
		if c.mainLiveCount()+int(c.windowLive.Load()) >= c.capacity {
			if alt := c.findOccupiedWindowSlotLocked(idx); alt >= 0 {
				c.evictWindowSlotLocked(alt)
				idx = alt
			} else {
				return false
			}
		}
	}

	// Reserve byte budget. Once the scan window holds frames, steady-state
	// FIFO replacement frees the evicted frame above so c.reserve succeeds
	// immediately. If a larger scan frame needs more than one window slot's
	// bytes, evict additional FIFO window slots before touching main shards.
	// On initial bootstrap (main cache holds 100% of budget), unlock windowMu
	// and reclaim cold main/peer bytes.
	for !c.reserve(chargeBytes) {
		if alt := c.findOccupiedWindowSlotLocked(idx); alt >= 0 {
			c.evictWindowSlotLocked(alt)
			continue
		}
		unlockWin()
		if !c.reserveForWindowUnlocked(chargeBytes, allowPeerEvict) {
			return false
		}
		c.windowMu.Lock()
		winLocked = true
		idx, _ = c.prepareWindowSlotLocked(start, verifyCRC, &shape, cowVerified)
		if c.mainLiveCount()+int(c.windowLive.Load()) >= c.capacity {
			if alt := c.findOccupiedWindowSlotLocked(idx); alt >= 0 {
				c.evictWindowSlotLocked(alt)
				idx = alt
			} else {
				c.releaseRetained(chargeBytes)
				return false
			}
		}
		break
	}

	var releaseOversizedPooled []byte
	if needsShrink {
		raw, pooled, releaseOversizedPooled = c.commitOversizedPooledShrink(raw, usePooledShrink, targetCap, chargeBytes)
	}

	var releaseZeroPooled []byte
	if len(raw) == 0 {
		if pooled && cap(raw) > 0 {
			releaseZeroPooled = raw
		}
		raw = nil
		pooled = false
	}
	var buf *groupedFrameRawBuf
	if len(raw) > 0 {
		buf = getGroupedFrameRawBuf(raw, pooled)
		if pinOut != nil {
			buf.refs.Store(2)
			*pinOut = buf
		}
	}
	if limitsOut != nil && cowVerified {
		*limitsOut = shape.limits
	}

	slot := &c.windowSlots[idx]
	slot.mu.Lock()
	c.windowFPs[idx].Store(0)
	slot.fp.Store(0)
	slot.ref.Store(false)
	slot.start = start
	slot.verifyCRC = verifyCRC
	slot.expectedRecordLen = expectedRecordLen
	slot.k = k
	slot.rawLen = uint32(len(raw))
	slot.offsets = offsets
	slot.raw = raw
	slot.rawPooled = pooled
	slot.buf = buf
	slot.used = 0
	slot.cowVerified = cowVerified
	if cowVerified {
		slot.cowRecordBytes = shape.RecordBytes
		slot.cowDictID = shape.DictID
		slot.cowCodec = shape.Codec
		slot.cowFrame = shape.frame
		slot.cowLimits = shape.limits
	} else {
		slot.cowRecordBytes = 0
		slot.cowDictID = 0
		slot.cowCodec = 0
		slot.cowFrame = FrameHeader{}
		slot.cowLimits = COWReadLimits{}
	}
	slot.valid = true
	c.windowLive.Add(1)
	slot.fp.Store(wantFP)
	c.windowFPs[idx].Store(wantFP)
	c.windowLastIdx.Store(int32(idx))
	c.windowHasEntries.Store(true)
	slot.mu.Unlock()
	unlockWin()
	// Enforce entry capacity after publish (covering races where a concurrent
	// main-shard store published while prepareWindowSlotLocked detached the
	// sole window entry).
	for c.windowHasEntries.Load() && c.mainLiveCount()+int(c.windowLive.Load()) > c.capacity {
		if !c.evictOldestFromScanWindow() {
			break
		}
	}
	if releaseOversizedPooled != nil {
		putDecodeScratch(releaseOversizedPooled)
	}
	if releaseZeroPooled != nil {
		c.releaseRaw(releaseZeroPooled, true)
	}
	c.stores.Add(1)
	return true
}

// prepareWindowSlotLocked deduplicates (start, verifyCRC) inside the scan
// window (preserving stricter COW dict limits) or selects and evicts the next
// FIFO slot. It reports whether an occupied window slot was evicted.
// Caller MUST hold c.windowMu.
func (c *groupedFrameCache) prepareWindowSlotLocked(start int64, verifyCRC bool, shape *COWRecordShape, cowVerified bool) (int, bool) {
	for i := 0; i < c.windowCap; i++ {
		slot := &c.windowSlots[i]
		if slot.valid && slot.start == start && slot.verifyCRC == verifyCRC {
			if cowVerified && slot.cowVerified && shape.DictID != 0 && slot.cowDictID == shape.DictID &&
				cowReadLimitsDominate(shape.limits, slot.cowLimits) {
				shape.limits = slot.cowLimits
			}
			c.evictWindowSlotLocked(i)
			return i, true
		}
	}
	// Prefer an empty slot before evicting a live FIFO resident.
	for i := 0; i < c.windowCap; i++ {
		idx := (c.windowHand + i) % c.windowCap
		if !c.windowSlots[idx].valid {
			c.windowHand = (idx + 1) % c.windowCap
			return idx, false
		}
	}
	idx := c.windowHand
	if idx < 0 || idx >= c.windowCap {
		idx = 0
	}
	c.windowHand = (idx + 1) % c.windowCap
	evicted := false
	if c.windowSlots[idx].valid {
		evicted = c.evictWindowSlotLocked(idx)
	}
	return idx, evicted
}

func (c *groupedFrameCache) findOccupiedWindowSlotLocked(skip int) int {
	for step := 0; step < c.windowCap; step++ {
		idx := (c.windowHand + step) % c.windowCap
		if idx != skip && c.windowSlots[idx].valid {
			return idx
		}
	}
	return -1
}

func (c *groupedFrameCache) evictWindowSlotLocked(idx int) bool {
	if idx < 0 || idx >= c.windowCap {
		return false
	}
	slot := &c.windowSlots[idx]
	if !slot.valid {
		return false
	}
	c.windowFPs[idx].Store(0)
	slot.fp.Store(0)
	slot.ref.Store(false)
	slot.mu.Lock()
	buf := slot.buf
	slot.valid = false
	newWin := c.windowLive.Add(-1)
	c.windowHasEntries.Store(newWin > 0)
	slot.start = 0
	slot.verifyCRC = false
	slot.expectedRecordLen = 0
	slot.k = 0
	slot.rawLen = 0
	slot.offsets = [MaxFrameK + 1]uint32{}
	slot.raw = nil
	slot.rawPooled = false
	slot.buf = nil
	slot.used = 0
	slot.cowVerified = false
	slot.cowRecordBytes = 0
	slot.cowDictID = 0
	slot.cowCodec = 0
	slot.cowFrame = FrameHeader{}
	slot.cowLimits = COWReadLimits{}
	slot.mu.Unlock()
	c.releaseRawBuf(buf, false)
	c.evictions.Add(1)
	return true
}

func (c *groupedFrameCache) tryEvictWindowSlotLocked(idx int) (evicted bool, busy bool) {
	if idx < 0 || idx >= c.windowCap {
		return false, false
	}
	slot := &c.windowSlots[idx]
	if !slot.valid {
		return false, false
	}
	if !slot.mu.TryLock() {
		return false, true
	}
	c.windowFPs[idx].Store(0)
	slot.fp.Store(0)
	slot.ref.Store(false)
	buf := slot.buf
	slot.valid = false
	newWin := c.windowLive.Add(-1)
	c.windowHasEntries.Store(newWin > 0)
	slot.start = 0
	slot.verifyCRC = false
	slot.expectedRecordLen = 0
	slot.k = 0
	slot.rawLen = 0
	slot.offsets = [MaxFrameK + 1]uint32{}
	slot.raw = nil
	slot.rawPooled = false
	slot.buf = nil
	slot.used = 0
	slot.cowVerified = false
	slot.cowRecordBytes = 0
	slot.cowDictID = 0
	slot.cowCodec = 0
	slot.cowFrame = FrameHeader{}
	slot.cowLimits = COWReadLimits{}
	slot.mu.Unlock()
	c.releaseRawBuf(buf, false)
	c.evictions.Add(1)
	return true, false
}

func (c *groupedFrameCache) evictFromScanWindowIfPresent(start int64, verifyCRC bool, wantFP uint64) {
	if c == nil || c.windowCap <= 0 || !c.windowHasEntries.Load() {
		return
	}
	if c.findWindowSlotByFP(wantFP) < 0 {
		return
	}
	c.windowMu.Lock()
	for i := 0; i < c.windowCap; i++ {
		slot := &c.windowSlots[i]
		if slot.valid && slot.start == start && slot.verifyCRC == verifyCRC {
			c.evictWindowSlotLocked(i)
		}
	}
	c.windowMu.Unlock()
}

func (c *groupedFrameCache) evictOneMainSlotForWindow() bool {
	n := len(c.shards)
	if n == 0 {
		return false
	}
	startIdx := int(c.windowEvictCursor.Add(1)-1) % n
	for step := 0; step < n; step++ {
		idx := (startIdx + step) % n
		if c.tryEvictOldestFromMainShard(idx) > 0 {
			return true
		}
	}
	return false
}

func (c *groupedFrameCache) reserveForWindowUnlocked(need int, allowPeerEvict bool) bool {
	if c.reserve(need) {
		return true
	}
	n := len(c.shards)
	if n > 0 {
		startIdx := int(c.windowEvictCursor.Add(1)-1) % n
		mainLive := c.mainLiveCount()
		for pass := 0; pass < 2 && mainLive > 1; pass++ {
			progress := false
			for step := 0; step < n && mainLive > 1; step++ {
				// Keep at least one live main entry in this file so manager-level
				// shared-budget eviction (which visits shards with liveCount > 0)
				// can always discover and reclaim this file's scan window.
				idx := (startIdx + step) % n
				if c.tryEvictOldestFromMainShard(idx) > 0 {
					mainLive--
					progress = true
					if c.reserve(need) {
						return true
					}
				} else {
					mainLive = c.mainLiveCount()
				}
			}
			if !progress {
				break
			}
			mainLive = c.mainLiveCount()
		}
	}
	if !allowPeerEvict {
		return false
	}
	return c.reserveWithPeerEvict(need)
}

// allowPeerEvictAdmissionLocked decides whether a candidate frame that could
// not reserve free budget headroom may trigger cross-file/cross-shard peer
// eviction. Called ONLY after c.reserve(chargeBytes) returns false.
func (c *groupedFrameCache) allowPeerEvictAdmissionLocked(h uint64, chargeBytes int) (eligible bool, budgetImpossible bool) {
	if c.budget == nil || c.budget.evict == nil {
		return false, true
	}
	if c.maxBytes > 0 && int64(chargeBytes) > c.maxBytes {
		return false, true
	}
	if limit := c.budget.limit.Load(); limit > 0 && int64(chargeBytes) > limit {
		return false, true
	}
	sk := c.sketch.Load()
	if sk == nil {
		sk = c.ensureTinyLFU()
		sk.increment(h)
	}
	return sk.estimate(h) >= 2, false
}

// evictOldestFromScanWindow blocks on c.windowMu and the target slot's writer
// lock to guarantee eviction of the oldest valid scan-window entry during
// post-publish capacity repair. Callers MUST NOT hold any shard mutex.
func (c *groupedFrameCache) evictOldestFromScanWindow() bool {
	if c == nil || c.windowCap <= 0 || !c.windowHasEntries.Load() {
		return false
	}
	c.windowMu.Lock()
	if c.windowHand < 0 || c.windowHand >= c.windowCap {
		c.windowHand = 0
	}
	evicted := false
	for step := 0; step < c.windowCap; step++ {
		i := (c.windowHand + step) % c.windowCap
		if !c.windowSlots[i].valid {
			continue
		}
		c.windowHand = (i + 1) % c.windowCap
		evicted = c.evictWindowSlotLocked(i)
		break
	}
	c.windowMu.Unlock()
	return evicted
}

func (c *groupedFrameCache) tryEvictOldestFromScanWindow() int {
	if c == nil || c.windowCap <= 0 || !c.windowHasEntries.Load() || !c.windowMu.TryLock() {
		return 0
	}
	if c.windowHand < 0 || c.windowHand >= c.windowCap {
		c.windowHand = 0
	}
	var slot *groupedFrameCacheSlot
	slotIdx := -1
	for step := 0; step < c.windowCap; step++ {
		i := (c.windowHand + step) % c.windowCap
		cand := &c.windowSlots[i]
		if !cand.valid {
			continue
		}
		if !cand.mu.TryLock() {
			continue
		}
		c.windowHand = (i + 1) % c.windowCap
		slot = cand
		slotIdx = i
		break
	}
	if slot == nil {
		c.windowMu.Unlock()
		return 0
	}
	c.windowFPs[slotIdx].Store(0)
	slot.fp.Store(0)
	slot.ref.Store(false)
	buf := slot.buf
	freed := len(slot.raw)
	slot.valid = false
	newWin := c.windowLive.Add(-1)
	c.windowHasEntries.Store(newWin > 0)
	slot.start = 0
	slot.verifyCRC = false
	slot.expectedRecordLen = 0
	slot.k = 0
	slot.rawLen = 0
	slot.offsets = [MaxFrameK + 1]uint32{}
	slot.raw = nil
	slot.rawPooled = false
	slot.buf = nil
	slot.used = 0
	slot.cowVerified = false
	slot.cowRecordBytes = 0
	slot.cowDictID = 0
	slot.cowCodec = 0
	slot.cowFrame = FrameHeader{}
	slot.cowLimits = COWReadLimits{}
	slot.mu.Unlock()
	c.windowMu.Unlock()
	if !c.releaseRawBuf(buf, true) {
		freed = 0
	}
	c.evictions.Add(1)
	return freed
}

func (c *groupedFrameCache) reserveWithPeerEvict(n int) bool {
	if c.reserve(n) {
		return true
	}
	if c.budget == nil || c.budget.evict == nil {
		return false
	}
	for attempt := 0; attempt < 4; attempt++ {
		if !c.budget.evict(c, n) {
			return false
		}
		if c.reserve(n) {
			return true
		}
	}
	return false
}

// tryEvictOldestFromShard performs strictly non-blocking eviction so peer files
// sharing a manager byte budget can reclaim stale frames without deadlock.
// Cold scan-window entries are reclaimed BEFORE hot main-shard residents, and
// if evicting a main-shard entry leaves mainLiveCount == 0 any remaining
// scan-window entries are drained so manager.evictGroupedFrameCacheBytesLocal
// (which only visits shards with liveCount > 0) never spins over empty shards
// of a file whose retained bytes live solely in the scan window.
func (c *groupedFrameCache) tryEvictOldestFromShard(shardIdx int) int {
	if c == nil {
		return 0
	}
	if c.windowCap > 0 && c.windowHasEntries.Load() {
		if freed := c.tryEvictOldestFromScanWindow(); freed > 0 {
			return freed
		}
	}
	freed := c.tryEvictOldestFromMainShard(shardIdx)
	if freed > 0 && c.windowCap > 0 && c.windowHasEntries.Load() && c.mainLiveCount() == 0 {
		for c.windowHasEntries.Load() {
			wFreed := c.tryEvictOldestFromScanWindow()
			if wFreed == 0 {
				break
			}
			freed += wFreed
		}
	}
	return freed
}

func (c *groupedFrameCache) tryEvictOldestFromMainShard(shardIdx int) int {
	if c == nil || shardIdx < 0 || shardIdx >= len(c.shards) {
		return 0
	}
	s := &c.shards[shardIdx]
	if !s.allocated.Load() || s.liveCount.Load() <= 0 || !s.mu.TryLock() {
		return 0
	}
	n := len(s.slots)
	if n == 0 {
		s.mu.Unlock()
		return 0
	}
	if s.clockHand < 0 || s.clockHand >= n {
		s.clockHand = 0
	}
	var slot *groupedFrameCacheSlot
	for pass := 0; pass < 2 && slot == nil; pass++ {
		for step := 0; step < n; step++ {
			i := (s.clockHand + step) % n
			cand := &s.slots[i]
			if !cand.valid {
				continue
			}
			if pass == 0 && cand.ref.Load() {
				cand.ref.Store(false)
				continue
			}
			if !cand.mu.TryLock() {
				continue
			}
			s.clockHand = (i + 1) % n
			slot = cand
			break
		}
	}
	if slot == nil {
		s.mu.Unlock()
		return 0
	}
	slot.fp.Store(0)
	slot.ref.Store(false)
	buf := slot.buf
	freed := len(slot.raw)
	slot.valid = false
	s.liveCount.Add(-1)
	c.liveStripes[s.stripe].count.Add(-1)
	s.admitFloor.Store(0)
	s.rejectStreak.Store(0)
	slot.start = 0
	slot.verifyCRC = false
	slot.expectedRecordLen = 0
	slot.k = 0
	slot.rawLen = 0
	slot.offsets = [MaxFrameK + 1]uint32{}
	slot.raw = nil
	slot.rawPooled = false
	slot.buf = nil
	slot.used = 0
	slot.cowVerified = false
	slot.cowRecordBytes = 0
	slot.cowDictID = 0
	slot.cowCodec = 0
	slot.cowFrame = FrameHeader{}
	slot.cowLimits = COWReadLimits{}
	slot.mu.Unlock()
	s.mu.Unlock()
	if !c.releaseRawBuf(buf, true) {
		freed = 0
	}
	c.evictions.Add(1)
	return freed
}

// clockVictimLocked runs a CLOCK second-chance sweep starting at s.clockHand,
// clearing ref once per cycle before selecting a victim and refreshing
// s.admitFloor to the shard's minimum estimated frequency.
func (s *groupedFrameCacheShard) clockVictimLocked(sk *groupedFrameTinyLFU) (idx int, victimRef bool, victimEst uint8) {
	n := len(s.slots)
	if n == 0 {
		return -1, false, 0
	}
	if s.clockHand < 0 || s.clockHand >= n {
		s.clockHand = 0
	}
	idx = -1
	for pass := 0; pass < 2; pass++ {
		for step := 0; step < n; step++ {
			i := (s.clockHand + step) % n
			slot := &s.slots[i]
			if !slot.valid {
				continue
			}
			if pass == 0 && slot.ref.Load() {
				slot.ref.Store(false)
				continue
			}
			idx = i
			victimRef = slot.ref.Load()
			s.clockHand = (i + 1) % n
			break
		}
		if idx >= 0 {
			break
		}
	}
	if idx < 0 {
		return -1, false, 0
	}
	if sk != nil {
		g1 := sk.gen.Load()
		slot := &s.slots[idx]
		victimEst = sk.estimate(groupedFrameCacheHash(slot.start, slot.verifyCRC))
		if g1&1 == 0 {
			minEst := victimEst
			for i := range s.slots {
				sl := &s.slots[i]
				if !sl.valid || i == idx {
					continue
				}
				if e := sk.estimate(groupedFrameCacheHash(sl.start, sl.verifyCRC)); e < minEst {
					minEst = e
				}
			}
			if sk.gen.Load() == g1 {
				s.admitFloor.Store((g1 << 4) | uint64(minEst&0xF))
			} else {
				s.admitFloor.Store(0)
			}
		} else {
			s.admitFloor.Store(0)
		}
	}
	return idx, victimRef, victimEst
}

func (s *groupedFrameCacheShard) emptyIndexLocked() int {
	for i := range s.slots {
		if !s.slots[i].valid {
			return i
		}
	}
	return -1
}

func (s *groupedFrameCacheShard) evictSlotLocked(c *groupedFrameCache, idx int) bool {
	if idx < 0 || idx >= len(s.slots) {
		return false
	}
	slot := &s.slots[idx]
	if !slot.valid {
		return false
	}
	// Clear the fingerprint before taking the writer lock so new readers skip the
	// slot while we wait for existing readers to finish copying from raw.
	slot.fp.Store(0)
	slot.ref.Store(false)
	slot.mu.Lock()
	buf := slot.buf
	slot.valid = false
	s.liveCount.Add(-1)
	c.liveStripes[s.stripe].count.Add(-1)
	s.admitFloor.Store(0)
	s.rejectStreak.Store(0)
	slot.start = 0
	slot.verifyCRC = false
	slot.expectedRecordLen = 0
	slot.k = 0
	slot.rawLen = 0
	slot.offsets = [MaxFrameK + 1]uint32{}
	slot.raw = nil
	slot.rawPooled = false
	slot.buf = nil
	slot.used = 0
	slot.cowVerified = false
	slot.cowRecordBytes = 0
	slot.cowDictID = 0
	slot.cowCodec = 0
	slot.cowFrame = FrameHeader{}
	slot.cowLimits = COWReadLimits{}
	slot.mu.Unlock()
	c.releaseRawBuf(buf, false)
	c.evictions.Add(1)
	return true
}

func (s *groupedFrameCacheShard) tryEvictSlotLocked(c *groupedFrameCache, idx int) (evicted bool, busy bool) {
	if idx < 0 || idx >= len(s.slots) {
		return false, false
	}
	slot := &s.slots[idx]
	if !slot.valid {
		return false, false
	}
	if !slot.mu.TryLock() {
		return false, true
	}
	slot.fp.Store(0)
	slot.ref.Store(false)
	buf := slot.buf
	slot.valid = false
	s.liveCount.Add(-1)
	c.liveStripes[s.stripe].count.Add(-1)
	s.admitFloor.Store(0)
	s.rejectStreak.Store(0)
	slot.start = 0
	slot.verifyCRC = false
	slot.expectedRecordLen = 0
	slot.k = 0
	slot.rawLen = 0
	slot.offsets = [MaxFrameK + 1]uint32{}
	slot.raw = nil
	slot.rawPooled = false
	slot.buf = nil
	slot.used = 0
	slot.cowVerified = false
	slot.cowRecordBytes = 0
	slot.cowDictID = 0
	slot.cowCodec = 0
	slot.cowFrame = FrameHeader{}
	slot.cowLimits = COWReadLimits{}
	slot.mu.Unlock()
	c.releaseRawBuf(buf, false)
	c.evictions.Add(1)
	return true, false
}

func (c *groupedFrameCache) hasRetainedData() bool {
	if c == nil {
		return false
	}
	if c.retainedBytes.Load() > 0 || c.windowHasEntries.Load() || c.sketch.Load() != nil {
		return true
	}
	for i := range c.liveStripes {
		if c.liveStripes[i].count.Load() > 0 {
			return true
		}
	}
	return false
}

func (c *groupedFrameCache) clearNonBlocking() bool {
	if c == nil {
		return true
	}
	allCleared := true
	for i := range c.shards {
		s := &c.shards[i]
		if !s.mu.TryLock() {
			allCleared = false
			continue
		}
		shardBusy := false
		for j := range s.slots {
			if _, busy := s.tryEvictSlotLocked(c, j); busy {
				shardBusy = true
				allCleared = false
			}
		}
		if !shardBusy {
			s.clock = 0
			s.clockHand = 0
			s.admitFloor.Store(0)
			s.rejectStreak.Store(0)
		}
		s.mu.Unlock()
	}
	if c.windowCap > 0 {
		if !c.windowMu.TryLock() {
			allCleared = false
		} else {
			winBusy := false
			for i := 0; i < c.windowCap; i++ {
				if _, busy := c.tryEvictWindowSlotLocked(i); busy {
					winBusy = true
					allCleared = false
				}
			}
			if !winBusy {
				c.windowHand = 0
				c.windowLastIdx.Store(0)
				c.windowHasEntries.Store(false)
			}
			c.windowMu.Unlock()
		}
	}
	c.scanModeBudget.Store(0)
	c.windowHitStreak.Store(0)
	c.lastRejectedFP.Store(0)
	if c.sketch.Load() != nil {
		if c.sketchMu.TryLock() {
			c.sketch.Store(nil)
			c.sketchMu.Unlock()
		} else {
			allCleared = false
		}
	}
	if c.hasRetainedData() {
		allCleared = false
	}
	return allCleared
}

func (c *groupedFrameCache) clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		for j := range s.slots {
			s.evictSlotLocked(c, j)
		}
		s.clock = 0
		s.clockHand = 0
		s.admitFloor.Store(0)
		s.rejectStreak.Store(0)
		s.mu.Unlock()
	}
	if c.windowCap > 0 {
		c.windowMu.Lock()
		for i := 0; i < c.windowCap; i++ {
			c.evictWindowSlotLocked(i)
			c.windowFPs[i].Store(0)
		}
		c.windowHand = 0
		c.windowLastIdx.Store(0)
		c.windowHasEntries.Store(false)
		c.windowMu.Unlock()
	}
	c.scanModeBudget.Store(0)
	c.windowHitStreak.Store(0)
	c.lastRejectedFP.Store(0)
	if sk := c.sketch.Load(); sk != nil {
		sk.clear()
	}
}

func (c *groupedFrameCache) stats() GroupedFrameCacheStats {
	if c == nil {
		return GroupedFrameCacheStats{}
	}
	st := GroupedFrameCacheStats{
		Hits:              c.totalHits(),
		Misses:            c.totalMisses(),
		Stores:            c.stores.Load(),
		Evictions:         c.evictions.Load(),
		Releases:          c.releases.Load(),
		RetainedBytes:     c.retained(),
		BudgetBytes:       c.budgetBytes(),
		SkippedDisabled:   c.skippedDisabled.Load(),
		SkippedOversize:   c.skippedOversize.Load(),
		SkippedBudget:     c.skippedBudget.Load(),
		SkippedContention: c.skippedContention.Load(),
		SkippedAdmission:  c.skippedAdmission.Load(),
		SketchBytes:       c.metadataBytes(),
		Capacity:          c.capacity,
	}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.Lock()
		slots := s.slots
		if len(slots) > 0 {
			st.AllocatedShards++
			st.AllocatedSlots += len(slots)
		}
		for j := range slots {
			slot := &slots[j]
			slot.mu.RLock()
			valid := slot.valid
			slot.mu.RUnlock()
			if valid {
				st.Entries++
			}
		}
		s.mu.Unlock()
	}
	if c.windowCap > 0 {
		c.windowMu.Lock()
		winEntries := 0
		for i := 0; i < c.windowCap; i++ {
			slot := &c.windowSlots[i]
			slot.mu.RLock()
			valid := slot.valid
			slot.mu.RUnlock()
			if valid {
				winEntries++
			}
		}
		c.windowMu.Unlock()
		if winEntries > 0 {
			st.Entries += winEntries
			st.AllocatedSlots += c.windowCap
		}
	}
	return st
}

func (st *GroupedFrameCacheStats) add(other GroupedFrameCacheStats) {
	st.Hits += other.Hits
	st.Misses += other.Misses
	st.Stores += other.Stores
	st.Evictions += other.Evictions
	st.Releases += other.Releases
	st.RetainedBytes += other.RetainedBytes
	if other.BudgetBytes > st.BudgetBytes {
		st.BudgetBytes = other.BudgetBytes
	}
	st.SkippedDisabled += other.SkippedDisabled
	st.SkippedOversize += other.SkippedOversize
	st.SkippedBudget += other.SkippedBudget
	st.SkippedContention += other.SkippedContention
	st.SkippedAdmission += other.SkippedAdmission
	st.SketchBytes += other.SketchBytes
	st.Entries += other.Entries
	st.Capacity += other.Capacity
	st.AllocatedShards += other.AllocatedShards
	st.AllocatedSlots += other.AllocatedSlots
}
