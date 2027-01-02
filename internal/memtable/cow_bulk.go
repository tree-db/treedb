package memtable

import (
	"encoding/binary"
	"math"
	"math/bits"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/engine/page"
	btree "treedb.dev/internal/cowbtree"
	"treedb.dev/internal/node"
)

// Bounded tiered sorted-run front buffer for raw (non-ordered) COWWriter /
// COWRoot bulk non-delete sorted batches.
//
// Large sorted non-delete batches (>= cowBulkMinBatchEntries) arriving on an
// already-populated B-tree (>= cowBulkMinTreeEntries) append as an immutable
// sorted run instead of path-copying hundreds of shared degree-32 B-tree
// leaves. Base-cowBulkTierFanout geometric compaction keeps the number of runs
// O(log_8 N) (bounded by cowBulkMaxRuns) and total historical slice overhead
// small enough that bulk loads avoid mid-load rollovers and warm leaf merges.
//
// Precedence order across all layers:
//
//	L0 (delta) > L1 (l1) > bulk.runs[len-1] > ... > bulk.runs[0] > tree
const (
	cowBulkMinBatchEntries   = 64
	cowBulkMinTreeEntries    = 512
	cowBulkTierFanout        = 8
	cowBulkMaxRuns           = 24
	cowBulkSuffix8MinEntries = 32
)

// cowBuildBulkSuffix8WithSkip extracts a contiguous slice of big-endian uint64
// suffixes and the byte offset used when len(entries) >= cowBulkSuffix8MinEntries
// and every entry key has the same length L with 8 <= L <= sharedPrefix+8
// (including dense sequential IDs where sharedPrefix > L-8, backing up skip
// to L-8 so every comparison stays a single big-endian uint64 op). Pre-scans
// lengths before allocating so rejected runs incur zero allocation and zero
// budget charge. Returns (nil, 0) on any mismatch or when zero-copy string
// reads are disabled.
func cowBuildBulkSuffix8WithSkip(entries []cowDeltaEntry, sharedPrefix uint16) ([]uint64, uint16) {
	n := len(entries)
	if n < cowBulkSuffix8MinEntries || !bytesToStringZeroCopy {
		return nil, 0
	}
	firstLen := len(entries[0].key)
	if firstLen < 8 || len(entries[n-1].key) != firstLen {
		return nil, 0
	}
	skip := int(sharedPrefix)
	if skip > firstLen-8 {
		skip = firstLen - 8
	}
	if firstLen != skip+8 {
		return nil, 0
	}
	for i := 1; i < n-1; i++ {
		if len(entries[i].key) != firstLen {
			return nil, 0
		}
	}
	out := make([]uint64, n)
	for i := 0; i < n; i++ {
		out[i] = cowKeyPrefix8AtExact(entries[i].key, skip)
	}
	return out, uint16(skip)
}

// cowBuildBulkSuffix8 extracts a contiguous slice of big-endian uint64 suffixes
// when len(entries) >= cowBulkSuffix8MinEntries and every entry key has the
// same length >= 8. Returns nil if any entry violates the uniform length
// invariant or when zero-copy string reads are disabled.
func cowBuildBulkSuffix8(entries []cowDeltaEntry, sharedPrefix uint16) []uint64 {
	out, _ := cowBuildBulkSuffix8WithSkip(entries, sharedPrefix)
	return out
}

func cowBulkSuffix8SliceCharge(n int) uint64 {
	if n < cowBulkSuffix8MinEntries || !bytesToStringZeroCopy {
		return 0
	}
	if uint64(n) > math.MaxUint64/8 {
		return math.MaxUint64
	}
	return cowAllocation(uint64(n) * 8)
}

// cowBulkSuffix8PlannedSliceCharge returns a monotonic upper bound on
// cowBulkSuffix8SliceCharge(k) for all k <= maxLen. retainedalloc.AllocationCharge
// adds 16B metadata for ptr*ptr*8 < n < 32768, so n=32760 (4095*8) charges
// 40960 while n=32768 (4096*8) drops to 32768. Checking n=32767 whenever
// maxLen*8 >= 32768 covers that unique non-monotonic step cleanly.
func cowBulkSuffix8PlannedSliceCharge(maxLen int) uint64 {
	c := cowBulkSuffix8SliceCharge(maxLen)
	if !bytesToStringZeroCopy || maxLen < cowBulkSuffix8MinEntries || uint64(maxLen) > math.MaxUint64/8 {
		return c
	}
	if uint64(maxLen)*8 >= 32768 {
		if dip := cowAllocation(32767); dip > c {
			c = dip
		}
	}
	return c
}

func cowBulkSuffix8TableCharge(numRuns int) uint64 {
	if numRuns <= len(cowBulkRuns{}.inlineSuffix8) || !bytesToStringZeroCopy {
		return 0
	}
	s8Table := cowAllocation(uint64(numRuns) * uint64(unsafe.Sizeof([]uint64{})))
	skipTable := cowAllocation(uint64(numRuns) * uint64(unsafe.Sizeof(uint16(0))))
	total, ok := cowAdd(s8Table, skipTable)
	if !ok {
		return math.MaxUint64
	}
	return total
}

func cowBulkSuffix8Charge(numRuns, mergeMaxLen int) uint64 {
	sliceCharge := cowBulkSuffix8PlannedSliceCharge(mergeMaxLen)
	tableCharge := cowBulkSuffix8TableCharge(numRuns)
	total, ok := cowAdd(sliceCharge, tableCharge)
	if !ok {
		return math.MaxUint64
	}
	return total
}

func cowBulkSuffix8SkipAt(skips []uint16, i, fallback int) int {
	if i < len(skips) {
		return int(skips[i])
	}
	return fallback
}

// cowBulkFindSuffix8 binary-searches sorted contiguous big-endian uint64
// suffixes for target. Caller must guarantee len(suffix8) matches
// len(run.entries), every entry key and the probe key share sSkip bytes
// (where sSkip <= run.sharedPrefix), and all have exact length sSkip+8.
func cowBulkFindSuffix8(suffix8 []uint64, target uint64) (int, bool) {
	lo, hi := 0, len(suffix8)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		vm := suffix8[mid]
		if vm < target {
			lo = mid + 1
		} else if vm > target {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

// cowBulkAdvanceFindSuffix8 advances startIdx in sorted contiguous big-endian
// uint64 suffixes to the first index >= target using exponential galloping
// search followed by binary search. Caller must guarantee len(suffix8) matches
// len(run.entries), every entry key and the probe key share sSkip bytes
// (where sSkip <= run.sharedPrefix), and all have exact length sSkip+8.
func cowBulkAdvanceFindSuffix8(suffix8 []uint64, startIdx int, target uint64) (int, bool) {
	n := len(suffix8)
	if startIdx >= n {
		return n, false
	}
	v := suffix8[startIdx]
	if v >= target {
		return startIdx, v == target
	}
	lo := startIdx + 1
	if lo >= n {
		return n, false
	}
	v = suffix8[lo]
	if v >= target {
		return lo, v == target
	}
	lo++
	step := 1
	hi := lo
	for hi < n {
		vh := suffix8[hi]
		if vh >= target {
			if vh == target {
				return hi, true
			}
			if hi == lo {
				return lo, false
			}
			break
		}
		lo = hi + 1
		if lo >= n {
			return n, false
		}
		if step >= (n-lo)>>1 {
			hi = n
			break
		}
		step <<= 1
		hi = lo + step
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		vm := suffix8[mid]
		if vm < target {
			lo = mid + 1
		} else if vm > target {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

type cowBulkRun struct {
	minKey       string
	maxKey       string
	entries      []cowDeltaEntry
	entryBacking *cowDeltaEntryBacking
	bloom        cowBulkBloom
	sharedPrefix uint16
	tier         uint8
	rawInline    bool // when true, entries[i].value stores raw FlagInline payload bytes with Ptr=={}, Revision==0
}

// COWPrebuiltBulk holds an off-gate pre-encoded sorted non-delete bulk run
// ready to be adopted in O(1) by COWWriter.prepare without allocating arenas
// or copying payloads inside the serialized writer lock.
type COWPrebuiltBulk struct {
	entries       []cowDeltaEntry
	bloom         cowBulkBloom
	minKey        string
	maxKey        string
	payloadCharge uint64
	sliceCharge   uint64
	logicalDelta  cowLogicalDelta
	consumed      atomic.Bool
	rawInline     bool
	sharedPrefix  uint16
}

// RawInline reports whether the prebuilt bulk run borrows caller-owned inline
// payload slices without a separate valArena copy.
func (b *COWPrebuiltBulk) RawInline() bool {
	return b != nil && b.rawInline
}

// MeasureCOWPrebuiltBulk validates that entries is eligible for bulk-run
// prebuilding and returns the exact payload and slice allocation charges.
func MeasureCOWPrebuiltBulk(entries []COWMutation) (payloadCharge, sliceCharge uint64, ok bool) {
	if len(entries) < cowBulkMinBatchEntries || !cowEntriesStrictlySortedNonDelete(entries) {
		return 0, 0, false
	}
	var perKeyAdmitted, perValAdmitted, totalKeyBytes, totalValBytes uint64
	add := func(dst *uint64, n uint64) bool { v, ok := cowAdd(*dst, n); *dst = v; return ok }
	for i := range entries {
		e := &entries[i]
		valueSize, vok := cowValueSize(len(e.Value))
		if !vok {
			return 0, 0, false
		}
		kLen := uint64(len(e.Key))
		if !add(&totalKeyBytes, kLen) || !add(&perKeyAdmitted, cowAllocation(kLen)) {
			return 0, 0, false
		}
		if !(len(e.Value) == 0 && e.Revision == 0 && e.Ptr == (page.ValuePtr{}) && (e.Flags == node.FlagInline || e.Flags == node.FlagTombstone)) {
			vLen := uint64(valueSize)
			if !add(&totalValBytes, vLen) || !add(&perValAdmitted, cowAllocation(vLen)) {
				return 0, 0, false
			}
		}
	}
	keyPayload := perKeyAdmitted
	valPayload := perValAdmitted
	if bytesToStringZeroCopy {
		if totalValBytes > 0 {
			if vc := cowAllocation(totalValBytes); vc < valPayload {
				valPayload = vc
			}
		}
		if totalKeyBytes > 0 {
			if kc := cowAllocation(totalKeyBytes); kc < keyPayload {
				keyPayload = kc
			}
		}
	}
	payload, pok := cowAdd(keyPayload, valPayload)
	if !pok {
		return 0, 0, false
	}
	sliceCharge, sok := cowAdd(cowDeltaCharge(len(entries)), cowBulkBloomCharge(len(entries)))
	if !sok {
		return 0, 0, false
	}
	return payload, sliceCharge, true
}

//go:noinline
func cowCopyKeyBytesSlow(dst, src []byte) {
	kl := len(src)
	dp := unsafe.Pointer(unsafe.SliceData(dst))
	sp := unsafe.Pointer(unsafe.SliceData(src))
	switch {
	case kl > 32 && kl <= 64:
		*(*[16]byte)(dp) = *(*[16]byte)(sp)
		*(*[16]byte)(unsafe.Add(dp, 16)) = *(*[16]byte)(unsafe.Add(sp, 16))
		*(*[16]byte)(unsafe.Add(dp, kl-32)) = *(*[16]byte)(unsafe.Add(sp, kl-32))
		*(*[16]byte)(unsafe.Add(dp, kl-16)) = *(*[16]byte)(unsafe.Add(sp, kl-16))
	case kl >= 8 && kl < 16:
		*(*[8]byte)(dp) = *(*[8]byte)(sp)
		*(*[8]byte)(unsafe.Add(dp, kl-8)) = *(*[8]byte)(unsafe.Add(sp, kl-8))
	case kl >= 4 && kl < 8:
		*(*[4]byte)(dp) = *(*[4]byte)(sp)
		*(*[4]byte)(unsafe.Add(dp, kl-4)) = *(*[4]byte)(unsafe.Add(sp, kl-4))
	default:
		copy(dst, src)
	}
}

func cowCopyKeyBytes(arena []byte, off int, src []byte) string {
	kl := len(src)
	if kl == 0 {
		return ""
	}
	dst := arena[off : off+kl]
	if kl >= 16 && kl <= 32 {
		dp := unsafe.Pointer(unsafe.SliceData(dst))
		sp := unsafe.Pointer(unsafe.SliceData(src))
		*(*[16]byte)(dp) = *(*[16]byte)(sp)
		*(*[16]byte)(unsafe.Add(dp, kl-16)) = *(*[16]byte)(unsafe.Add(sp, kl-16))
		return bytesToStringNoCopy(dst)
	}
	cowCopyKeyBytesSlow(dst, src)
	return bytesToStringNoCopy(dst)
}

const cowZeroOverheadChunkMax = uint64(unsafe.Sizeof(uintptr(0))) * uint64(unsafe.Sizeof(uintptr(0))) * 8

func cowFreeArenaSlack(used, charge uint64) uint64 {
	if charge > 32768 {
		if charge > used {
			return charge - used
		}
		return 0
	}
	if charge == 32768 {
		if used < 32752 {
			return 32752 - used
		}
		return 0
	}
	if charge > cowZeroOverheadChunkMax {
		if charge > 16 && used < charge-16 {
			return (charge - 16) - used
		}
		return 0
	}
	if charge > used {
		return charge - used
	}
	return 0
}

// cowBulkChunkCursor packs a sequential stream of entry keys (forValues=false)
// or encoded values (forValues=true) into page-aligned (>=32KiB), medium
// power-of-2, and zero-overhead <=cowZeroOverheadChunkMax arenas without any
// auxiliary slice allocation. Every allocation satisfies
// sum(cowAllocation(alloc)) <= initialBudget whenever initialBudget >= perItemAdmitted
// (and <= perItemAdmitted otherwise).
type cowBulkChunkCursor struct {
	entries      []COWMutation
	forValues    bool
	chunkEnd     int
	curArena     []byte
	curOff       int
	remBytes     uint64
	remAdmitted  uint64
	budgetCap    uint64
	spent        uint64
	slabStart    int
	slabEnd      int
	slabMaxEnd   int
	slabBytes    uint64
	slabAdmitted uint64
	slabNonZero  int
	medSkipUntil int
}

func (c *cowBulkChunkCursor) itemSize(i int) uint64 {
	e := &c.entries[i]
	if !c.forValues {
		return uint64(len(e.Key))
	}
	if _, isConst := cowIsEmptyConstantValue(*e); isConst {
		return 0
	}
	return uint64(cowValueMetadataBytes + len(e.Value))
}

func (c *cowBulkChunkCursor) slack() uint64 {
	if c.budgetCap > c.remAdmitted {
		return c.budgetCap - c.remAdmitted
	}
	return 0
}

func (c *cowBulkChunkCursor) fits(charge, cAdmitted uint64) bool {
	return charge <= cAdmitted || charge-cAdmitted <= c.slack()
}

func (c *cowBulkChunkCursor) commitChunk(end int, cBytes, cAdmitted, charge uint64) bool {
	c.curArena = make([]byte, cBytes)
	c.curOff = 0
	c.chunkEnd = end
	c.remBytes -= cBytes
	c.remAdmitted -= cAdmitted
	c.spent += charge
	if charge <= c.budgetCap {
		c.budgetCap -= charge
	} else {
		c.budgetCap = 0
	}
	return true
}

func (c *cowBulkChunkCursor) refill(start int) bool {
	maxInt := int(^uint(0) >> 1)

	// 1. Single arena for all remaining items when it fits within remaining
	// per-item admission plus accumulated slack.
	if len(c.entries)-start > 1 && c.remBytes > 0 && c.remBytes <= uint64(maxInt) {
		if charge := cowAllocation(c.remBytes); c.fits(charge, c.remAdmitted) {
			return c.commitChunk(len(c.entries), c.remBytes, c.remAdmitted, charge)
		}
	}

	// 2. Page-aligned large slab (>= 32 KiB, multiple of 8 KiB) using a
	// monotonic O(N) sliding window [c.slabStart, c.slabEnd) so rejected slabs
	// never rescan previously examined entries on subsequent refills.
	if c.remBytes >= 32768 && c.budgetCap >= 32768 {
		slab := c.remBytes &^ 8191
		if capSlab := c.budgetCap &^ 8191; capSlab < slab {
			slab = capSlab
		}
		if slab > uint64(maxInt) {
			slab = uint64(maxInt) &^ 8191
		}
		if slab >= 32768 {
			if c.slabMaxEnd == 0 {
				c.slabMaxEnd = len(c.entries)
			}
			if c.slabEnd <= start {
				c.slabStart = start
				c.slabEnd = start
				c.slabBytes = 0
				c.slabAdmitted = 0
				c.slabNonZero = 0
			} else {
				for c.slabStart < start {
					s := c.itemSize(c.slabStart)
					c.slabBytes -= s
					if s > 0 {
						c.slabAdmitted -= cowAllocation(s)
						c.slabNonZero--
					}
					c.slabStart++
				}
				for c.slabEnd > c.slabStart && c.slabBytes > slab {
					c.slabEnd--
					c.slabMaxEnd = c.slabEnd
					s := c.itemSize(c.slabEnd)
					c.slabBytes -= s
					if s > 0 {
						c.slabAdmitted -= cowAllocation(s)
						c.slabNonZero--
					}
				}
			}

			var bestEnd, bestNonZero int
			var bestBytes, bestAdmitted uint64
			if c.slabBytes <= slab && c.slabBytes >= 32768 && c.slabBytes&8191 == 0 && c.slabNonZero > 1 {
				bestEnd = c.slabEnd
				bestBytes = c.slabBytes
				bestAdmitted = c.slabAdmitted
				bestNonZero = c.slabNonZero
			}
			safeEnd, safeNonZero := c.slabEnd, c.slabNonZero
			safeBytes, safeAdmitted := c.slabBytes, c.slabAdmitted
			hasSafe := c.slabBytes <= 32752

			for c.slabEnd < c.slabMaxEnd {
				s := c.itemSize(c.slabEnd)
				if c.slabBytes+s > slab {
					break
				}
				c.slabBytes += s
				if s > 0 {
					c.slabAdmitted += cowAllocation(s)
					c.slabNonZero++
				}
				c.slabEnd++
				if c.slabBytes <= 32752 {
					safeEnd = c.slabEnd
					safeBytes = c.slabBytes
					safeAdmitted = c.slabAdmitted
					safeNonZero = c.slabNonZero
					hasSafe = true
				} else if c.slabBytes >= 32768 && c.slabBytes&8191 == 0 && c.slabNonZero > 1 {
					bestEnd = c.slabEnd
					bestBytes = c.slabBytes
					bestAdmitted = c.slabAdmitted
					bestNonZero = c.slabNonZero
				}
			}

			if c.slabNonZero > 1 && c.slabBytes > 0 && c.slabBytes <= slab &&
				!(c.slabBytes > 32752 && c.slabBytes < 32768) {
				if charge := cowAllocation(c.slabBytes); c.fits(charge, c.slabAdmitted) {
					end := c.slabEnd
					cb, ca := c.slabBytes, c.slabAdmitted
					c.slabStart = end
					c.slabBytes = 0
					c.slabAdmitted = 0
					c.slabNonZero = 0
					return c.commitChunk(end, cb, ca, charge)
				}
			}
			if bestEnd > start+1 && bestNonZero > 1 && bestBytes > 0 {
				if charge := cowAllocation(bestBytes); c.fits(charge, bestAdmitted) {
					c.slabStart = bestEnd
					c.slabBytes -= bestBytes
					c.slabAdmitted -= bestAdmitted
					c.slabNonZero -= bestNonZero
					return c.commitChunk(bestEnd, bestBytes, bestAdmitted, charge)
				}
			}
			if hasSafe && c.slabBytes > 32752 && c.slabBytes < 32768 && safeNonZero > 1 && safeBytes > 0 {
				if charge := cowAllocation(safeBytes); c.fits(charge, safeAdmitted) {
					c.slabStart = safeEnd
					c.slabBytes -= safeBytes
					c.slabAdmitted -= safeAdmitted
					c.slabNonZero -= safeNonZero
					return c.commitChunk(safeEnd, safeBytes, safeAdmitted, charge)
				}
			}
		}
	}

	// 3. Medium power-of-2 chunks (cowZeroOverheadChunkMax < target <= 32752)
	// whenever slack or per-item rounding can absorb the +16 GC-header overhead.
	// Single-pass forward scan bounded by medSkipUntil on failure keeps total
	// lookahead work strictly O(N).
	remSlack := uint64(0)
	if c.remAdmitted > c.remBytes {
		remSlack = c.remAdmitted - c.remBytes
	}
	if start >= c.medSkipUntil && c.remBytes > cowZeroOverheadChunkMax && c.slack()+remSlack >= 16 {
		var maxTarget uint64
		if c.remBytes >= 32752 {
			maxTarget = 32752
		} else {
			pow2 := uint64(1) << (bits.Len64(c.remBytes+16) - 1)
			if pow2 > 32768 {
				pow2 = 32768
			}
			if pow2 > 16 && pow2-16 > cowZeroOverheadChunkMax {
				maxTarget = pow2 - 16
			}
		}
		if maxTarget > cowZeroOverheadChunkMax {
			var cBytes, cAdmitted uint64
			var bestBytes, bestAdmitted, bestCharge uint64
			bestEnd := 0
			nonZero := 0
			end := start
			bucketCap := (cowZeroOverheadChunkMax << 1) - 16
			if bucketCap > maxTarget {
				bucketCap = maxTarget
			}
			for end < len(c.entries) {
				s := c.itemSize(end)
				if cBytes+s > maxTarget {
					break
				}
				if cBytes+s > bucketCap {
					if nonZero > 1 && cBytes > cowZeroOverheadChunkMax {
						if charge := cowAllocation(cBytes); c.fits(charge, cAdmitted) {
							bestEnd = end
							bestBytes = cBytes
							bestAdmitted = cAdmitted
							bestCharge = charge
						}
					}
					for cBytes+s > bucketCap && bucketCap < maxTarget {
						bucketCap = ((bucketCap + 16) << 1) - 16
						if bucketCap > maxTarget {
							bucketCap = maxTarget
						}
					}
				}
				cBytes += s
				if s > 0 {
					cAdmitted += cowAllocation(s)
					nonZero++
				}
				end++
			}
			if nonZero > 1 && cBytes > cowZeroOverheadChunkMax {
				if charge := cowAllocation(cBytes); c.fits(charge, cAdmitted) {
					bestEnd = end
					bestBytes = cBytes
					bestAdmitted = cAdmitted
					bestCharge = charge
				}
			}
			if bestEnd > start+1 {
				return c.commitChunk(bestEnd, bestBytes, bestAdmitted, bestCharge)
			}
			c.medSkipUntil = end
		}
	}

	// 4. Zero-overhead small chunks (<= cowZeroOverheadChunkMax), stepping down
	// to the largest power of 2 < cBytes on partial tails so we pack in O(log)
	// chunks instead of falling back to per-item heap allocations.
	var cBytes, cAdmitted uint64
	nonZero := 0
	end := start
	for end < len(c.entries) {
		s := c.itemSize(end)
		if cBytes+s > cowZeroOverheadChunkMax {
			break
		}
		cBytes += s
		if s > 0 {
			cAdmitted += cowAllocation(s)
			nonZero++
		}
		end++
	}
	if nonZero > 1 && cBytes > 0 {
		charge := cowAllocation(cBytes)
		if c.fits(charge, cAdmitted) {
			return c.commitChunk(end, cBytes, cAdmitted, charge)
		}
		pow2 := uint64(1) << (bits.Len64(cBytes) - 1)
		for end > start+1 && cBytes > pow2 {
			end--
			s := c.itemSize(end)
			cBytes -= s
			if s > 0 {
				cAdmitted -= cowAllocation(s)
				nonZero--
			}
		}
		if nonZero > 1 && cBytes > 0 {
			if charge = cowAllocation(cBytes); c.fits(charge, cAdmitted) {
				return c.commitChunk(end, cBytes, cAdmitted, charge)
			}
		}
	}

	// Single-item fallback (e.g. item > cowZeroOverheadChunkMax or final item).
	s := c.itemSize(start)
	itemCharge := cowAllocation(s)
	c.remBytes -= s
	c.remAdmitted -= itemCharge
	c.spent += itemCharge
	if itemCharge <= c.budgetCap {
		c.budgetCap -= itemCharge
	} else {
		c.budgetCap = 0
	}
	c.curArena = nil
	c.curOff = 0
	c.chunkEnd = start
	return false
}

func (c *cowBulkChunkCursor) nextKey(idx int, key []byte) string {
	if len(key) == 0 {
		return ""
	}
	if idx >= c.chunkEnd {
		if !c.refill(idx) {
			return string(key)
		}
	}
	ownedKey := cowCopyKeyBytes(c.curArena, c.curOff, key)
	c.curOff += len(key)
	return ownedKey
}

func (c *cowBulkChunkCursor) nextVal(idx int, e COWMutation) cowValue {
	if v, isConst := cowIsEmptyConstantValue(e); isConst {
		return v
	}
	if idx >= c.chunkEnd {
		if !c.refill(idx) {
			return cowEncodeValue(e)
		}
	}
	val, nextOff := cowEncodeValueInto(c.curArena, c.curOff, e)
	c.curOff = nextOff
	return val
}

// cowPackChunkedKeysEmptyInline encodes entries whose values are all
// cowEmptyInlineValue into runEntries using page-aligned (>=32KiB) and
// chunked key arenas so total cowAllocation(chunk) never exceeds
// min(perKeyAdmitted, keyBudget).
func cowPackChunkedKeysEmptyInline(entries []COWMutation, runEntries []cowDeltaEntry, totalKeyBytes, perKeyAdmitted, keyBudget uint64) {
	limit := perKeyAdmitted
	if keyBudget < limit {
		limit = keyBudget
	}
	cur := cowBulkChunkCursor{
		entries:     entries,
		remBytes:    totalKeyBytes,
		remAdmitted: perKeyAdmitted,
		budgetCap:   limit,
	}
	for i := range entries {
		runEntries[i] = cowDeltaEntry{key: cur.nextKey(i, entries[i].Key), value: cowEmptyInlineValue}
	}
}

// cowPackChunkedKeyStrings packs entry keys into page-aligned (>=32KiB) and
// chunked arenas so total cowAllocation(chunk) never exceeds
// min(perKeyAdmitted, keyBudget). Callers fill runEntries[i].value separately.
func cowPackChunkedKeyStrings(entries []COWMutation, runEntries []cowDeltaEntry, totalKeyBytes, perKeyAdmitted, keyBudget uint64) {
	limit := perKeyAdmitted
	if keyBudget < limit {
		limit = keyBudget
	}
	cur := cowBulkChunkCursor{
		entries:     entries,
		remBytes:    totalKeyBytes,
		remAdmitted: perKeyAdmitted,
		budgetCap:   limit,
	}
	for i := range entries {
		runEntries[i].key = cur.nextKey(i, entries[i].Key)
	}
}

// cowBulkPayloadEncoder owns the key/value arena encoding state for a single
// cowBulkBuildAppend call without heap-allocating auxiliary key/entry slices.
type cowBulkPayloadEncoder struct {
	keyArena    []byte
	valArena    []byte
	keyOff      int
	valOff      int
	keyArenaEnd int
	valArenaEnd int
	keyCursor   cowBulkChunkCursor
	valCursor   cowBulkChunkCursor
	useKeyCur   bool
	useValCur   bool
	baseCharge  uint64
	fallback    uint64
}

func cowBulkInitPayloadEncoder(entries []COWMutation, admittedPayload uint64) cowBulkPayloadEncoder {
	var enc cowBulkPayloadEncoder
	if !bytesToStringZeroCopy || len(entries) == 0 {
		return enc
	}
	var totalKeyBytes, totalValBytes, perValAdmitted, perKeyAdmitted uint64
	for i := range entries {
		e := &entries[i]
		kLen := uint64(len(e.Key))
		totalKeyBytes += kLen
		perKeyAdmitted += cowAllocation(kLen)
		if _, isConst := cowIsEmptyConstantValue(*e); !isConst {
			vSize := uint64(cowValueMetadataBytes + len(e.Value))
			totalValBytes += vSize
			perValAdmitted += cowAllocation(vSize)
		}
	}
	if totalKeyBytes == 0 && totalValBytes == 0 {
		return enc
	}
	keyLimit := perKeyAdmitted
	if totalKeyBytes > 0 {
		if kc := cowAllocation(totalKeyBytes); kc < keyLimit {
			keyLimit = kc
		}
	}
	valLimit := perValAdmitted
	if totalValBytes > 0 {
		if vc := cowAllocation(totalValBytes); vc < valLimit {
			valLimit = vc
		}
	}
	// Cap total spend to min(admittedPayload, keyLimit+valLimit) so mixed
	// rawInline compaction never consumes normalization budget reserved for
	// older tail runs.
	entriesBudget := admittedPayload
	if sum, ok := cowAdd(keyLimit, valLimit); ok && sum < entriesBudget {
		entriesBudget = sum
	}
	maxInt := int(^uint(0) >> 1)

	// Fast path 1: prefer separate valArena and keyArena when both fit within
	// budget so Go GC can reclaim overwritten valArenas independently of
	// surviving key strings kept by compacted runs or flushed cowbtree nodes.
	// Fall back to a single combined arena only when separate rounding exceeds
	// budget (or only one side is non-empty).
	if totalValBytes > 0 && totalKeyBytes > 0 && totalValBytes <= uint64(maxInt) && totalKeyBytes <= uint64(maxInt) {
		valCharge := cowAllocation(totalValBytes)
		keyCharge := cowAllocation(totalKeyBytes)
		if valCharge <= valLimit && keyCharge <= keyLimit && valCharge <= entriesBudget && keyCharge <= entriesBudget-valCharge {
			enc.valArena = make([]byte, totalValBytes)
			enc.valArenaEnd = len(entries)
			enc.keyArena = make([]byte, totalKeyBytes)
			enc.keyArenaEnd = len(entries)
			enc.baseCharge = valCharge + keyCharge
			return enc
		}
	}

	// Fast path 1b: one combined arena for all keys and values.
	if totalBytes, ok := cowAdd(totalKeyBytes, totalValBytes); ok && totalBytes > 0 && totalBytes <= uint64(maxInt) {
		if combinedCharge := cowAllocation(totalBytes); combinedCharge <= entriesBudget {
			arena := make([]byte, totalBytes)
			if totalKeyBytes > 0 {
				enc.keyArena = arena[:totalKeyBytes]
				enc.keyArenaEnd = len(entries)
			}
			if totalValBytes > 0 {
				enc.valArena = arena[totalKeyBytes:]
				enc.valArenaEnd = len(entries)
			}
			enc.baseCharge = combinedCharge
			return enc
		}
	}

	// Fast path 2: single valArena + single keyArena or piggybacked key prefix
	// + chunked key cursor.
	if totalValBytes > 0 && totalValBytes <= uint64(maxInt) {
		valCharge := cowAllocation(totalValBytes)
		if valCharge <= valLimit && valCharge <= entriesBudget {
			keyBudget := entriesBudget - valCharge
			if totalKeyBytes == 0 {
				enc.valArena = make([]byte, totalValBytes)
				enc.valArenaEnd = len(entries)
				enc.baseCharge = valCharge
				return enc
			}
			if totalKeyBytes <= uint64(maxInt) {
				if keyCharge := cowAllocation(totalKeyBytes); keyCharge <= keyLimit && keyCharge <= keyBudget {
					enc.valArena = make([]byte, totalValBytes)
					enc.valArenaEnd = len(entries)
					enc.keyArena = make([]byte, totalKeyBytes)
					enc.keyArenaEnd = len(entries)
					enc.baseCharge = valCharge + keyCharge
					return enc
				}
			}
			// Piggyback a leading prefix of keys into valArena's free rounding
			// slack at zero additional allocation charge, turning that slack
			// into budget headroom for the remaining chunked key cursor.
			freeSlack := cowFreeArenaSlack(totalValBytes, valCharge)
			pigEnd := 0
			var pigBytes, pigAdmitted uint64
			if freeSlack > 0 {
				for pigEnd < len(entries) {
					kl := uint64(len(entries[pigEnd].Key))
					if pigBytes+kl > freeSlack {
						break
					}
					pigBytes += kl
					pigAdmitted += cowAllocation(kl)
					pigEnd++
				}
				if pigBytes > 0 && (totalValBytes+pigBytes > uint64(maxInt) || cowAllocation(totalValBytes+pigBytes) > valCharge) {
					pigEnd = 0
					pigBytes = 0
					pigAdmitted = 0
				}
			}
			combined := make([]byte, totalValBytes+pigBytes)
			enc.valArena = combined[:totalValBytes]
			enc.valArenaEnd = len(entries)
			if pigBytes > 0 {
				enc.keyArena = combined[totalValBytes:]
			}
			enc.keyArenaEnd = pigEnd
			enc.baseCharge = valCharge
			if pigEnd < len(entries) && totalKeyBytes > pigBytes {
				enc.keyCursor = cowBulkChunkCursor{
					entries:     entries,
					chunkEnd:    pigEnd,
					remBytes:    totalKeyBytes - pigBytes,
					remAdmitted: perKeyAdmitted - pigAdmitted,
					budgetCap:   keyBudget,
				}
				enc.useKeyCur = true
			}
			return enc
		}
	}

	// Fast path 3: single keyArena + piggybacked value prefix + chunked value cursor.
	if totalKeyBytes > 0 && totalKeyBytes <= uint64(maxInt) {
		keyCharge := cowAllocation(totalKeyBytes)
		if keyCharge <= keyLimit && keyCharge <= entriesBudget {
			valBudget := entriesBudget - keyCharge
			if totalValBytes == 0 {
				enc.keyArena = make([]byte, totalKeyBytes)
				enc.keyArenaEnd = len(entries)
				enc.baseCharge = keyCharge
				return enc
			}
			freeSlack := cowFreeArenaSlack(totalKeyBytes, keyCharge)
			pigEnd := 0
			var pigBytes, pigAdmitted uint64
			if freeSlack > 0 {
				for pigEnd < len(entries) {
					e := &entries[pigEnd]
					var vl uint64
					if _, isConst := cowIsEmptyConstantValue(*e); !isConst {
						vl = uint64(cowValueMetadataBytes + len(e.Value))
					}
					if pigBytes+vl > freeSlack {
						break
					}
					pigBytes += vl
					if vl > 0 {
						pigAdmitted += cowAllocation(vl)
					}
					pigEnd++
				}
				if pigBytes > 0 && (totalKeyBytes+pigBytes > uint64(maxInt) || cowAllocation(totalKeyBytes+pigBytes) > keyCharge) {
					pigEnd = 0
					pigBytes = 0
					pigAdmitted = 0
				}
			}
			combined := make([]byte, totalKeyBytes+pigBytes)
			enc.keyArena = combined[:totalKeyBytes]
			enc.keyArenaEnd = len(entries)
			if pigBytes > 0 {
				enc.valArena = combined[totalKeyBytes:]
			}
			enc.valArenaEnd = pigEnd
			enc.baseCharge = keyCharge
			if pigEnd < len(entries) && totalValBytes > pigBytes {
				enc.valCursor = cowBulkChunkCursor{
					entries:     entries,
					forValues:   true,
					chunkEnd:    pigEnd,
					remBytes:    totalValBytes - pigBytes,
					remAdmitted: perValAdmitted - pigAdmitted,
					budgetCap:   valBudget,
				}
				enc.useValCur = true
			}
			return enc
		}
	}

	// Path 3.5: when neither side fits as a standalone full arena, pack all
	// values plus a leading prefix of keys (or vice versa) into one
	// page-aligned 8 KiB slab so both sides share one allocation instead of
	// splitting into two independent cursors with separate remainder tails.
	if totalValBytes > 0 && totalKeyBytes > 0 {
		if totalBytes, ok := cowAdd(totalKeyBytes, totalValBytes); ok {
			slab := entriesBudget
			if totalBytes < slab {
				slab = totalBytes
			}
			if slab > uint64(maxInt) {
				slab = uint64(maxInt)
			}
			slab &^= 8191
			if slab >= 32768 {
				if totalValBytes < slab {
					remSlab := slab - totalValBytes
					keyEnd := 0
					var keyBytes, keyAdmitted uint64
					for keyEnd < len(entries) {
						kl := uint64(len(entries[keyEnd].Key))
						if keyBytes+kl > remSlab {
							break
						}
						keyBytes += kl
						if kl > 0 {
							keyAdmitted += cowAllocation(kl)
						}
						keyEnd++
					}
					if keyBytes > 0 {
						used := totalValBytes + keyBytes
						charge := cowAllocation(used)
						remKeyAdmitted := perKeyAdmitted - keyAdmitted
						if charge <= entriesBudget && remKeyAdmitted <= entriesBudget-charge {
							combined := make([]byte, used)
							enc.valArena = combined[:totalValBytes]
							enc.valArenaEnd = len(entries)
							enc.keyArena = combined[totalValBytes:]
							enc.keyArenaEnd = keyEnd
							enc.baseCharge = charge
							if keyEnd < len(entries) && totalKeyBytes > keyBytes {
								enc.keyCursor = cowBulkChunkCursor{
									entries:     entries,
									chunkEnd:    keyEnd,
									remBytes:    totalKeyBytes - keyBytes,
									remAdmitted: remKeyAdmitted,
									budgetCap:   entriesBudget - charge,
								}
								enc.useKeyCur = true
							}
							return enc
						}
					}
				} else if totalKeyBytes < slab {
					remSlab := slab - totalKeyBytes
					valEnd := 0
					var valBytes, valAdmitted uint64
					for valEnd < len(entries) {
						e := &entries[valEnd]
						var vl uint64
						if _, isConst := cowIsEmptyConstantValue(*e); !isConst {
							vl = uint64(cowValueMetadataBytes + len(e.Value))
						}
						if valBytes+vl > remSlab {
							break
						}
						valBytes += vl
						if vl > 0 {
							valAdmitted += cowAllocation(vl)
						}
						valEnd++
					}
					if valBytes > 0 {
						used := totalKeyBytes + valBytes
						charge := cowAllocation(used)
						remValAdmitted := perValAdmitted - valAdmitted
						if charge <= entriesBudget && remValAdmitted <= entriesBudget-charge {
							combined := make([]byte, used)
							enc.keyArena = combined[:totalKeyBytes]
							enc.keyArenaEnd = len(entries)
							enc.valArena = combined[totalKeyBytes:]
							enc.valArenaEnd = valEnd
							enc.baseCharge = charge
							if valEnd < len(entries) && totalValBytes > valBytes {
								enc.valCursor = cowBulkChunkCursor{
									entries:     entries,
									forValues:   true,
									chunkEnd:    valEnd,
									remBytes:    totalValBytes - valBytes,
									remAdmitted: remValAdmitted,
									budgetCap:   entriesBudget - charge,
								}
								enc.useValCur = true
							}
							return enc
						}
					}
				}
			}
		}
	}

	// Path 4: chunked packing for whichever sides are non-empty.
	valBudget := valLimit
	if entriesBudget < valBudget {
		valBudget = entriesBudget
	}
	if totalValBytes > 0 {
		enc.valCursor = cowBulkChunkCursor{
			entries:     entries,
			forValues:   true,
			remBytes:    totalValBytes,
			remAdmitted: perValAdmitted,
			budgetCap:   valBudget,
		}
		enc.useValCur = true
	}
	if totalKeyBytes > 0 {
		keyBudget := entriesBudget
		if totalValBytes > 0 {
			if valBudget <= keyBudget {
				keyBudget -= valBudget
			} else {
				keyBudget = 0
			}
		}
		if keyLimit < keyBudget {
			keyBudget = keyLimit
		}
		enc.keyCursor = cowBulkChunkCursor{
			entries:     entries,
			remBytes:    totalKeyBytes,
			remAdmitted: perKeyAdmitted,
			budgetCap:   keyBudget,
		}
		enc.useKeyCur = true
	}
	return enc
}

func (enc *cowBulkPayloadEncoder) encode(idx int, e COWMutation) cowDeltaEntry {
	var ownedKey string
	if idx < enc.keyArenaEnd {
		if len(e.Key) > 0 {
			ownedKey = cowCopyKeyBytes(enc.keyArena, enc.keyOff, e.Key)
			enc.keyOff += len(e.Key)
		}
	} else if enc.useKeyCur {
		ownedKey = enc.keyCursor.nextKey(idx, e.Key)
	} else if len(e.Key) > 0 {
		ownedKey = string(e.Key)
		enc.fallback += cowAllocation(uint64(len(e.Key)))
	}
	var val cowValue
	if idx < enc.valArenaEnd {
		val, enc.valOff = cowEncodeValueInto(enc.valArena, enc.valOff, e)
	} else if enc.useValCur {
		val = enc.valCursor.nextVal(idx, e)
	} else {
		val = cowEncodeValue(e)
		if _, isConst := cowIsEmptyConstantValue(e); !isConst {
			enc.fallback += cowAllocation(uint64(cowValueMetadataBytes + len(e.Value)))
		}
	}
	return cowDeltaEntry{key: ownedKey, value: val}
}

func (enc *cowBulkPayloadEncoder) actualCharge() uint64 {
	return enc.baseCharge + enc.keyCursor.spent + enc.valCursor.spent + enc.fallback
}

// BuildCOWPrebuiltBulk encodes entries into immutable arenas off-gate so
// COWWriter.prepare can adopt the sorted run without per-entry copies under
// the writer lock. Callers must first admit payloadCharge + sliceCharge from
// MeasureCOWPrebuiltBulk.
func BuildCOWPrebuiltBulk(entries []COWMutation, payloadCharge uint64) *COWPrebuiltBulk {
	if len(entries) == 0 {
		return nil
	}
	mid := len(entries) / 2
	var totalKeyBytes, totalValBytes, perValAdmitted, perKeyAdmitted uint64
	var midKeyOff, midValOff uint64
	allEmptyInline := true
	for i := range entries {
		if i == mid {
			midKeyOff = totalKeyBytes
			midValOff = totalValBytes
		}
		e := &entries[i]
		kLen := uint64(len(e.Key))
		totalKeyBytes += kLen
		perKeyAdmitted += cowAllocation(kLen)
		if len(e.Value) == 0 && e.Revision == 0 && e.Ptr == (page.ValuePtr{}) {
			if e.Flags == node.FlagInline {
				continue
			}
			allEmptyInline = false
			if e.Flags == node.FlagTombstone {
				continue
			}
		} else {
			allEmptyInline = false
		}
		vSize := uint64(cowValueMetadataBytes + len(e.Value))
		totalValBytes += vSize
		perValAdmitted += cowAllocation(vSize)
	}
	var valArena, keyArena []byte
	valSide := perValAdmitted
	if bytesToStringZeroCopy {
		if totalValBytes > 0 {
			valCharge := cowAllocation(totalValBytes)
			if valCharge <= perValAdmitted && valCharge <= payloadCharge {
				valArena = make([]byte, totalValBytes)
				valSide = valCharge
			}
		}
		if totalKeyBytes > 0 && valSide < payloadCharge {
			keyCharge := cowAllocation(totalKeyBytes)
			if keyCharge <= perKeyAdmitted && keyCharge <= payloadCharge-valSide {
				keyArena = make([]byte, totalKeyBytes)
			}
		}
	}
	runEntries := make([]cowDeltaEntry, len(entries))
	if allEmptyInline {
		var logicalDelta cowLogicalDelta
		if totalKeyBytes > math.MaxInt64 {
			logicalDelta.overflow = true
		} else {
			logicalDelta.bytes = int64(totalKeyBytes)
		}
		if keyArena != nil {
			kOff := 0
			for i := range entries {
				k := entries[i].Key
				ownedKey := cowCopyKeyBytes(keyArena, kOff, k)
				kOff += len(k)
				runEntries[i] = cowDeltaEntry{key: ownedKey, value: cowEmptyInlineValue}
			}
		} else if bytesToStringZeroCopy && totalKeyBytes > 0 && valSide < payloadCharge {
			cowPackChunkedKeysEmptyInline(entries, runEntries, totalKeyBytes, perKeyAdmitted, payloadCharge-valSide)
		} else {
			for i := range entries {
				runEntries[i] = cowDeltaEntry{key: string(entries[i].Key), value: cowEmptyInlineValue}
			}
		}
		minKey := runEntries[0].key
		maxKey := runEntries[len(runEntries)-1].key
		return &COWPrebuiltBulk{
			entries:       runEntries,
			bloom:         cowBulkBloomBuildEntries(runEntries),
			minKey:        minKey,
			maxKey:        maxKey,
			payloadCharge: payloadCharge,
			sliceCharge:   cowDeltaCharge(len(entries)) + cowBulkBloomCharge(len(entries)),
			logicalDelta:  logicalDelta,
			sharedPrefix:  cowSharedPrefixU16(minKey, maxKey),
		}
	}
	prepackedKeys := false
	if keyArena == nil && bytesToStringZeroCopy && totalKeyBytes > 0 && valSide < payloadCharge {
		cowPackChunkedKeyStrings(entries, runEntries, totalKeyBytes, perKeyAdmitted, payloadCharge-valSide)
		prepackedKeys = true
	}
	encodeRange := func(lo, hi, kOff, vOff int) cowLogicalDelta {
		var delta cowLogicalDelta
		for i := lo; i < hi; i++ {
			e := &entries[i]
			var ownedKey string
			if prepackedKeys {
				ownedKey = runEntries[i].key
			} else if keyArena != nil && len(e.Key) > 0 {
				ownedKey = cowCopyKeyBytes(keyArena, kOff, e.Key)
				kOff += len(e.Key)
			} else {
				ownedKey = string(e.Key)
			}
			var val cowValue
			if len(e.Value) == 0 && e.Revision == 0 && e.Ptr == (page.ValuePtr{}) && (e.Flags == node.FlagInline || e.Flags == node.FlagTombstone) {
				if e.Flags == node.FlagInline {
					val = cowEmptyInlineValue
				} else {
					val = cowEmptyTombstoneValue
				}
			} else if valArena != nil {
				val, vOff = cowEncodeValueInto(valArena, vOff, *e)
			} else {
				val = cowEncodeValue(*e)
			}
			runEntries[i] = cowDeltaEntry{key: ownedKey, value: val}
			delta.replace(len(e.Key), val, "")
		}
		return delta
	}
	var logicalDelta cowLogicalDelta
	if len(entries) >= 512 && totalValBytes >= 512<<10 && valArena != nil && runtime.GOMAXPROCS(0) > 1 {
		var rightDelta cowLogicalDelta
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			rightDelta = encodeRange(mid, len(entries), int(midKeyOff), int(midValOff))
		}()
		logicalDelta = encodeRange(0, mid, 0, 0)
		wg.Wait()
		if logicalDelta.overflow || rightDelta.overflow || (rightDelta.bytes > 0 && logicalDelta.bytes > math.MaxInt64-rightDelta.bytes) || (rightDelta.bytes < 0 && logicalDelta.bytes < math.MinInt64-rightDelta.bytes) {
			logicalDelta.overflow = true
		} else {
			logicalDelta.bytes += rightDelta.bytes
		}
	} else {
		logicalDelta = encodeRange(0, len(entries), 0, 0)
	}
	minKey := runEntries[0].key
	maxKey := runEntries[len(runEntries)-1].key
	return &COWPrebuiltBulk{
		entries:       runEntries,
		bloom:         cowBulkBloomBuildEntries(runEntries),
		minKey:        minKey,
		maxKey:        maxKey,
		payloadCharge: payloadCharge,
		sliceCharge:   cowDeltaCharge(len(entries)) + cowBulkBloomCharge(len(entries)),
		logicalDelta:  logicalDelta,
		sharedPrefix:  cowSharedPrefixU16(minKey, maxKey),
	}
}

// BuildCOWPrebuiltBulkOwnedValues builds a zero-copy rawInline COWPrebuiltBulk
// when the caller transfers immutable ownership of every entry's Value backing
// buffer (such as a detached wire request body) and every entry is a plain
// inline value (FlagInline, zero ValuePtr, zero Revision). It avoids allocating
// and copying valArena while retaining the exact payloadCharge budget bound.
// Falls back to BuildCOWPrebuiltBulk when any entry requires metadata or zero-copy
// string aliasing is disabled.
// ownedBackingBytes, when > 0, is the full capacity of the shared backing
// buffer (e.g., wire request body) that rawInline aliases would keep alive.
// Zero-copy adoption proceeds only when cowAllocation(ownedBackingBytes) fits
// within the value portion of payloadCharge; oversized/reused buffers fall back
// to BuildCOWPrebuiltBulk so retained memory never exceeds COW budget admission.
func BuildCOWPrebuiltBulkOwnedValues(entries []COWMutation, payloadCharge, ownedBackingBytes uint64) *COWPrebuiltBulk {
	if len(entries) == 0 {
		return nil
	}
	if !bytesToStringZeroCopy {
		return BuildCOWPrebuiltBulk(entries, payloadCharge)
	}
	var totalKeyBytes, perKeyAdmitted uint64
	for i := range entries {
		e := entries[i]
		if e.Flags != node.FlagInline || e.Ptr != (page.ValuePtr{}) || e.Revision != 0 {
			return BuildCOWPrebuiltBulk(entries, payloadCharge)
		}
		kLen := uint64(len(e.Key))
		totalKeyBytes += kLen
		perKeyAdmitted += cowAllocation(kLen)
	}
	keySide := perKeyAdmitted
	useKeyArena := false
	if totalKeyBytes > 0 {
		keyCharge := cowAllocation(totalKeyBytes)
		if keyCharge <= perKeyAdmitted && keyCharge <= payloadCharge {
			keySide = keyCharge
			useKeyArena = true
		}
	}
	keyBudget := payloadCharge
	if ownedBackingBytes > 0 {
		backingCharge := cowAllocation(ownedBackingBytes)
		if keySide > payloadCharge || backingCharge > payloadCharge-keySide {
			return BuildCOWPrebuiltBulk(entries, payloadCharge)
		}
		keyBudget = payloadCharge - backingCharge
	}
	var keyArena []byte
	if useKeyArena {
		keyArena = make([]byte, totalKeyBytes)
	}
	runEntries := make([]cowDeltaEntry, len(entries))
	prepackedKeys := false
	if !useKeyArena && totalKeyBytes > 0 {
		cowPackChunkedKeyStrings(entries, runEntries, totalKeyBytes, perKeyAdmitted, keyBudget)
		prepackedKeys = true
	}
	keyOff := 0
	var logicalDelta cowLogicalDelta
	for i := range entries {
		e := entries[i]
		var ownedKey string
		if prepackedKeys {
			ownedKey = runEntries[i].key
		} else if keyArena != nil && len(e.Key) > 0 {
			ownedKey = cowCopyKeyBytes(keyArena, keyOff, e.Key)
			keyOff += len(e.Key)
		} else {
			ownedKey = string(e.Key)
		}
		var rawVal cowValue
		if len(e.Value) > 0 {
			rawVal = cowValue(bytesToStringNoCopy(e.Value))
		}
		runEntries[i] = cowDeltaEntry{key: ownedKey, value: rawVal}
		logicalDelta.replaceWithRaw(len(e.Key), rawVal, true, true, "", false, false)
	}
	minKey := runEntries[0].key
	maxKey := runEntries[len(runEntries)-1].key
	return &COWPrebuiltBulk{
		entries:       runEntries,
		bloom:         cowBulkBloomBuildEntries(runEntries),
		minKey:        minKey,
		maxKey:        maxKey,
		payloadCharge: payloadCharge,
		sliceCharge:   cowDeltaCharge(len(entries)) + cowBulkBloomCharge(len(entries)),
		logicalDelta:  logicalDelta,
		rawInline:     true,
		sharedPrefix:  cowSharedPrefixU16(minKey, maxKey),
	}
}

func cowBulkEntriesRawInlineNormalizeCharge(entries []cowDeltaEntry) (uint64, bool) {
	var total uint64
	for _, de := range entries {
		if len(de.value) == 0 {
			continue
		}
		vSize, ok := cowValueSize(len(de.value))
		if !ok {
			return 0, false
		}
		next, ok := cowAdd(total, cowAllocation(uint64(vSize)))
		if !ok {
			return 0, false
		}
		total = next
	}
	return total, true
}

func cowBulkRunsRawInlineNormalizeCharge(runs []cowBulkRun) (uint64, bool) {
	var total uint64
	for i := range runs {
		if !runs[i].rawInline {
			continue
		}
		runCharge, ok := cowBulkEntriesRawInlineNormalizeCharge(runs[i].entries)
		if !ok {
			return 0, false
		}
		next, ok := cowAdd(total, runCharge)
		if !ok {
			return 0, false
		}
		total = next
	}
	return total, true
}

type cowBulkRuns struct {
	runs              []cowBulkRun // oldest (runs[0]) to newest (runs[len-1]), tiers non-increasing
	count             int          // sum of len(run.entries) across all runs
	minKey            string
	maxKey            string
	refs              atomic.Int32
	drainClaimed      atomic.Bool
	inlineRuns        [1]cowBulkRun // avoids separate slice allocation when len(runs) == 1
	suffix8           [][]uint64    // optional per-run contiguous big-endian uint64 suffixes (parallel to runs); kept off cowBulkRun to preserve sizeof(cowBulkRun)==96
	inlineSuffix8     [1][]uint64   // avoids separate slice allocation when len(runs) == 1
	suffix8Skip       []uint16      // optional per-run byte offset (<= run.sharedPrefix) used for suffix8; parallel to suffix8
	inlineSuffix8Skip [1]uint16     // avoids separate slice allocation when len(runs) == 1
}

func (b *cowBulkRuns) retain() {
	if b == nil {
		return
	}
	if b.refs.Add(1) <= 1 {
		panic("memtable: retained released cowBulkRuns")
	}
}

func (b *cowBulkRuns) releaseRef() bool {
	if b == nil {
		return false
	}
	n := b.refs.Add(-1)
	if n < 0 {
		panic("memtable: cowBulkRuns refcount underflow")
	}
	return n == 0
}

func (b *cowBulkRuns) drain() {
	if b == nil || !b.drainClaimed.CompareAndSwap(false, true) {
		return
	}
	for i := range b.runs {
		b.runs[i].entryBacking.release()
		b.runs[i].entryBacking = nil
	}
	clear(b.runs)
	b.runs = nil
	clear(b.suffix8)
	b.suffix8 = nil
	b.inlineSuffix8[0] = nil
	clear(b.suffix8Skip)
	b.suffix8Skip = nil
	b.inlineSuffix8Skip[0] = 0
}

func (b *cowBulkRuns) release() {
	if b.releaseRef() {
		b.drain()
	}
}

type cowBulkAppendPlan struct {
	mergeStart    int
	mergeMaxLen   int
	outRuns       int
	outTier       uint8
	compact       bool
	bloomCharge   uint64
	suffix8Charge uint64
	nodeCharge    uint64
}

func cowBulkRunsHeaderCharge(numRuns int) uint64 {
	charge := cowAllocation(uint64(unsafe.Sizeof(cowBulkRuns{})))
	if numRuns > len(cowBulkRuns{}.inlineRuns) {
		charge += cowAllocation(uint64(numRuns) * uint64(unsafe.Sizeof(cowBulkRun{})))
	}
	return charge
}

func (b *cowBulkRuns) len() int {
	if b == nil {
		return 0
	}
	return b.count
}

func (b *cowBulkRuns) get(key []byte) (cowDeltaEntry, bool, bool) {
	if b == nil || len(b.runs) == 0 {
		return cowDeltaEntry{}, false, false
	}
	if cowKeyCompare(b.maxKey, key) < 0 || cowKeyCompare(b.minKey, key) > 0 {
		return cowDeltaEntry{}, false, false
	}
	var wordHash uint
	var mask uint64
	hashed := false
	suffix8Runs := b.suffix8
	suffix8Skips := b.suffix8Skip
	for i := len(b.runs) - 1; i >= 0; i-- {
		run := &b.runs[i]
		if cowKeyCompare(run.maxKey, key) < 0 || cowKeyCompare(run.minKey, key) > 0 {
			continue
		}
		if !run.bloom.empty() {
			if !hashed {
				h := cowBulkBloomHashBytes(key)
				wordHash = uint(h >> 16)
				mask = cowBulkBloomMask(uint32(h))
				hashed = true
			}
			if !run.bloom.mayContainPrepared(wordHash, mask) {
				continue
			}
		}
		var idx int
		var ok bool
		skip := int(run.sharedPrefix)
		if i < len(suffix8Runs) && len(suffix8Runs[i]) == len(run.entries) {
			if sSkip := cowBulkSuffix8SkipAt(suffix8Skips, i, skip); len(key) == sSkip+8 {
				target := binary.BigEndian.Uint64(key[sSkip:])
				idx, ok = cowBulkFindSuffix8(suffix8Runs[i], target)
				if ok {
					return run.entries[idx], run.rawInline, true
				}
				continue
			}
		}
		if skip > 0 {
			idx, ok = cowDeltaFindSkip(run.entries, key, skip)
		} else {
			idx, ok = cowDeltaFind(run.entries, key)
		}
		if ok {
			return run.entries[idx], run.rawInline, true
		}
	}
	return cowDeltaEntry{}, false, false
}

func (b *cowBulkRuns) getRecord(key []byte) (COWRecord, bool) {
	e, rawInline, ok := b.get(key)
	if !ok {
		return COWRecord{}, false
	}
	if rawInline {
		return cowRawInlineRecord(e.key, e.value), true
	}
	return e.value.record(e.key), true
}

// advanceGet searches bulk runs from newest (len-1) to oldest (0) for key
// using per-run lower-bound cursors, run [minKey, maxKey] range pruning,
// entered/exhausted bitmasks, lazy per-run revalidation via revalMask (for
// >64B / truncated-prefix keys), shared-prefix skipping, and Bloom filter fast
// negative skips. Callers must guarantee key >= previous query key (or pass
// non-zero revalMask bits for any runs requiring lazy revalidation).
func (b *cowBulkRuns) advanceGet(pos *[cowBulkMaxRuns]int, exhausted, entered, revalMask *uint32, bulkSkip int, key []byte) (COWRecord, bool, bool) {
	if b == nil || len(b.runs) == 0 {
		*revalMask = 0
		return COWRecord{}, true, false
	}
	if cowKeyCompare(b.maxKey, key) < 0 {
		*revalMask = 0
		return COWRecord{}, true, false
	}
	if (*entered == 0 || *revalMask != 0) && cowKeyCompare(b.minKey, key) > 0 {
		return COWRecord{}, false, false
	}
	// b.minKey <= key <= b.maxKey is now established; every run's minKey and
	// maxKey shares bulkSkip bytes with key.
	var rem []byte
	if bulkSkip > 0 && len(key) >= bulkSkip {
		rem = key[bulkSkip:]
	} else {
		bulkSkip = 0
		rem = key
	}
	var wordHash uint
	var mask uint64
	hashed := false
	suffix8Runs := b.suffix8
	suffix8Skips := b.suffix8Skip
	for i := len(b.runs) - 1; i >= 0; i-- {
		run := &b.runs[i]
		if i < cowBulkMaxRuns {
			bit := uint32(1) << uint(i)
			if *revalMask&bit != 0 {
				*revalMask &^= bit
				if *exhausted&bit != 0 && cowCompareShortTail(run.maxKey[bulkSkip:], rem) >= 0 {
					*exhausted &^= bit
					*entered &^= bit
					pos[i] = 0
				} else if *entered&bit != 0 && cowCompareShortTail(run.minKey[bulkSkip:], rem) > 0 {
					*entered &^= bit
					pos[i] = 0
				} else if pos[i] > 0 && pos[i] <= len(run.entries) &&
					cowKeyCompareFast(run.entries[pos[i]-1].key, key) >= 0 {
					pos[i] = 0
				}
			}
			if *exhausted&bit != 0 {
				continue
			}
			if cowCompareShortTail(run.maxKey[bulkSkip:], rem) < 0 {
				*exhausted |= bit
				continue
			}
			if *entered&bit == 0 {
				if cowCompareShortTail(run.minKey[bulkSkip:], rem) > 0 {
					continue
				}
				*entered |= bit
			}
			if !run.bloom.empty() {
				if !hashed {
					h := cowBulkBloomHashBytes(key)
					wordHash = uint(h >> 16)
					mask = cowBulkBloomMask(uint32(h))
					hashed = true
				}
				if !run.bloom.mayContainPrepared(wordHash, mask) {
					continue
				}
			}
			var idx int
			var ok bool
			skip := int(run.sharedPrefix)
			sSkip := cowBulkSuffix8SkipAt(suffix8Skips, i, skip)
			if i < len(suffix8Runs) && len(suffix8Runs[i]) == len(run.entries) && len(key) == sSkip+8 {
				target := binary.BigEndian.Uint64(key[sSkip:])
				idx, ok = cowBulkAdvanceFindSuffix8(suffix8Runs[i], pos[i], target)
			} else {
				idx, ok = cowDeltaAdvanceFindSkip(run.entries, pos[i], key, skip)
			}
			pos[i] = idx
			if idx >= len(run.entries) {
				*exhausted |= bit
			}
			if ok {
				e := run.entries[idx]
				if run.rawInline {
					return cowRawInlineRecord(e.key, e.value), false, true
				}
				return e.value.record(e.key), false, true
			}
			continue
		}
		// Defensive fallback if len(runs) ever exceeds cowBulkMaxRuns.
		if cowKeyCompare(run.maxKey, key) < 0 || cowKeyCompare(run.minKey, key) > 0 {
			continue
		}
		if !run.bloom.empty() {
			if !hashed {
				h := cowBulkBloomHashBytes(key)
				wordHash = uint(h >> 16)
				mask = cowBulkBloomMask(uint32(h))
				hashed = true
			}
			if !run.bloom.mayContainPrepared(wordHash, mask) {
				continue
			}
		}
		var idx int
		var ok bool
		skip := int(run.sharedPrefix)
		sSkip := cowBulkSuffix8SkipAt(suffix8Skips, i, skip)
		if i < len(suffix8Runs) && len(suffix8Runs[i]) == len(run.entries) && len(key) == sSkip+8 {
			target := binary.BigEndian.Uint64(key[sSkip:])
			idx, ok = cowBulkFindSuffix8(suffix8Runs[i], target)
		} else {
			idx, ok = cowDeltaFindSkip(run.entries, key, skip)
		}
		if ok {
			e := run.entries[idx]
			if run.rawInline {
				return cowRawInlineRecord(e.key, e.value), false, true
			}
			return e.value.record(e.key), false, true
		}
	}
	allExhausted := *revalMask == 0 && len(b.runs) <= cowBulkMaxRuns && *exhausted == (uint32(1)<<uint(len(b.runs)))-1
	return COWRecord{}, allExhausted, false
}

func (b *cowBulkRuns) hasKey(key []byte) bool {
	_, _, ok := b.get(key)
	return ok
}

// cowBulkPlanAppend plans appending a sorted non-delete batch of batchLen
// entries to old, computing cascading base-8 geometric compaction and exact
// structural allocation charge without allocating.
func cowBulkPlanAppend(old *cowBulkRuns, batchLen int) (cowBulkAppendPlan, bool) {
	if batchLen <= 0 {
		return cowBulkAppendPlan{}, false
	}
	var oldRuns []cowBulkRun
	if old != nil {
		oldRuns = old.runs
	}
	tier := uint8(0)
	mergeStart := len(oldRuns)
	mergeMaxLen := batchLen
	maxInt := int(^uint(0) >> 1)
	for {
		same := 0
		for mergeStart-same > 0 && oldRuns[mergeStart-same-1].tier == tier {
			same++
		}
		if same+1 < cowBulkTierFanout {
			break
		}
		for i := mergeStart - same; i < mergeStart; i++ {
			n := len(oldRuns[i].entries)
			if n > maxInt-mergeMaxLen {
				return cowBulkAppendPlan{}, false
			}
			mergeMaxLen += n
		}
		mergeStart -= same
		tier++
	}
	outRuns := mergeStart + 1
	if outRuns > cowBulkMaxRuns {
		return cowBulkAppendPlan{}, false
	}
	header := cowBulkRunsHeaderCharge(outRuns)
	sliceBytes := cowDeltaCharge(mergeMaxLen)
	bloomBytes := cowBulkBloomCharge(mergeMaxLen)
	suffix8Bytes := cowBulkSuffix8Charge(outRuns, mergeMaxLen)
	structBytes, ok := cowAdd(header, sliceBytes)
	if !ok {
		return cowBulkAppendPlan{}, false
	}
	withBloom, ok := cowAdd(structBytes, bloomBytes)
	if !ok {
		return cowBulkAppendPlan{}, false
	}
	nodeCharge, ok := cowAdd(withBloom, suffix8Bytes)
	if !ok {
		return cowBulkAppendPlan{}, false
	}
	return cowBulkAppendPlan{
		mergeStart:    mergeStart,
		mergeMaxLen:   mergeMaxLen,
		outRuns:       outRuns,
		outTier:       tier,
		compact:       mergeStart < len(oldRuns),
		bloomCharge:   bloomBytes,
		suffix8Charge: suffix8Bytes,
		nodeCharge:    nodeCharge,
	}, true
}

// cowBulkAdvanceFind advances pos in sorted entries to the first index >= key
// using exponential galloping search followed by binary search. Zero-alloc.
func cowBulkAdvanceFind(entries []cowDeltaEntry, pos int, key []byte) (int, bool) {
	n := len(entries)
	if pos >= n {
		return n, false
	}
	c := cowKeyCompare(entries[pos].key, key)
	if c >= 0 {
		return pos, c == 0
	}
	step := 1
	lo := pos + 1
	hi := lo + step
	for hi < n && cowKeyCompare(entries[hi].key, key) < 0 {
		lo = hi + 1
		step <<= 1
		hi = lo + step
	}
	if hi > n {
		hi = n
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		if cowKeyCompare(entries[mid].key, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < n && cowKeyCompare(entries[lo].key, key) == 0 {
		return lo, true
	}
	return lo, false
}

type cowBulkPrevHit struct {
	val     cowValue
	raw     bool
	hasPrev bool
}

// cowBulkLookupOlderPrevParallel resolves older-run and private-tree previous
// values for sorted entries in parallel across runParallel. When outHits is
// non-nil it populates outHits[i] and skips logicalDelta aggregation; when
// outHits is nil it computes exact added count and logicalDelta against
// newEntries using deterministic ascending reduction matching
// buildCOWPrebuiltBulkForPrepare.
func cowBulkLookupOlderPrevParallel(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	oldRuns []cowBulkRun,
	probeLimit int,
	probeActive [cowBulkMaxRuns]bool,
	checkPrivate bool,
	entries []COWMutation,
	newEntries []cowDeltaEntry,
	rawInline bool,
	outHits []cowBulkPrevHit,
	runParallel func(tasks, work int, fn func(int)),
) (added int, logicalDelta cowLogicalDelta, ok bool) {
	return cowBulkLookupOlderPrevParallelSuffix8(
		private, privateMaxKey, hasPrivateMax,
		oldRuns, nil, nil, probeLimit, probeActive, checkPrivate,
		entries, newEntries, rawInline, outHits, runParallel,
	)
}

func cowBulkLookupOlderPrevParallelSuffix8(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	oldRuns []cowBulkRun,
	oldSuffix8 [][]uint64,
	oldSuffix8Skip []uint16,
	probeLimit int,
	probeActive [cowBulkMaxRuns]bool,
	checkPrivate bool,
	entries []COWMutation,
	newEntries []cowDeltaEntry,
	rawInline bool,
	outHits []cowBulkPrevHit,
	runParallel func(tasks, work int, fn func(int)),
) (added int, logicalDelta cowLogicalDelta, ok bool) {
	n := len(entries)
	if runParallel == nil || n < cowBulkParallelMinEntries {
		return 0, cowLogicalDelta{}, false
	}
	numTasks := n / cowBulkParallelMinChunk
	if numTasks < 2 {
		return 0, cowLogicalDelta{}, false
	}
	if numTasks > cowBulkParallelMaxTasks {
		numTasks = cowBulkParallelMaxTasks
	}
	chunk := (n + numTasks - 1) / numTasks
	numTasks = (n + chunk - 1) / chunk
	if numTasks < 2 {
		return 0, cowLogicalDelta{}, false
	}

	var taskAdded [cowBulkParallelMaxTasks]int
	var taskDeltas [cowBulkParallelMaxTasks]cowLogicalDelta
	wantDelta := outHits == nil

	runParallel(numTasks, n, func(t int) {
		lo := t * chunk
		hi := lo + chunk
		if hi > n {
			hi = n
		}
		var localPos [cowBulkMaxRuns]int
		var localAdded int
		var localDelta cowLogicalDelta
		var treeCur btree.BytesLeafCursor[cowValue]
		if checkPrivate {
			treeCur.Init(private)
		}
		for i := lo; i < hi; i++ {
			key := entries[i].Key
			var prev cowValue
			var prevRaw, hasPrev bool
			var (
				hashed   bool
				wordHash uint
				mask     uint64
			)
			for r := probeLimit - 1; r >= 0; r-- {
				if !probeActive[r] {
					continue
				}
				run := &oldRuns[r]
				pos := localPos[r]
				if pos >= len(run.entries) {
					continue
				}
				if cowKeyCompare(run.maxKey, key) < 0 {
					localPos[r] = len(run.entries)
					continue
				}
				if cowKeyCompare(run.minKey, key) > 0 {
					continue
				}
				if !run.bloom.empty() {
					if !hashed {
						h := cowBulkBloomHashBytes(key)
						wordHash = uint(h >> 16)
						mask = cowBulkBloomMask(uint32(h))
						hashed = true
					}
					if !run.bloom.mayContainPrepared(wordHash, mask) {
						continue
					}
				}
				var nextPos int
				var found bool
				skip := int(run.sharedPrefix)
				sSkip := cowBulkSuffix8SkipAt(oldSuffix8Skip, r, skip)
				if r < len(oldSuffix8) && len(oldSuffix8[r]) == len(run.entries) && len(key) == sSkip+8 {
					target := binary.BigEndian.Uint64(key[sSkip:])
					nextPos, found = cowBulkAdvanceFindSuffix8(oldSuffix8[r], pos, target)
				} else if skip > 0 {
					nextPos, found = cowDeltaAdvanceFindSkip(run.entries, pos, key, skip)
				} else {
					nextPos, found = cowBulkAdvanceFind(run.entries, pos, key)
				}
				localPos[r] = nextPos
				if found {
					prev = run.entries[nextPos].value
					prevRaw = run.rawInline
					hasPrev = true
					break
				}
			}
			if !hasPrev && checkPrivate && (!hasPrivateMax || cowKeyCompare(privateMaxKey, key) >= 0) {
				if _, tv, found := treeCur.Get(key); found {
					prev = tv
					prevRaw = false
					hasPrev = true
				}
			}
			if outHits != nil {
				outHits[i] = cowBulkPrevHit{val: prev, raw: prevRaw, hasPrev: hasPrev}
			}
			if wantDelta {
				if !hasPrev {
					localAdded++
				}
				localDelta.replaceWithRaw(len(key), newEntries[i].value, rawInline, true, prev, prevRaw, hasPrev)
			}
		}
		if wantDelta {
			taskAdded[t] = localAdded
			taskDeltas[t] = localDelta
		}
	})

	if wantDelta {
		for t := 0; t < numTasks; t++ {
			added += taskAdded[t]
		}
		for t := 0; t < numTasks; t++ {
			d := taskDeltas[t]
			if d.overflow || (d.bytes > 0 && logicalDelta.bytes > math.MaxInt64-d.bytes) || (d.bytes < 0 && logicalDelta.bytes < math.MinInt64-d.bytes) {
				logicalDelta.overflow = true
				logicalDelta.bytes = 0
				break
			}
			logicalDelta.bytes += d.bytes
		}
	}
	return added, logicalDelta, true
}

// cowBulkBuildAppend materializes the planned sorted-run append (and optional
// cascading geometric compaction), returning the immutable successor *cowBulkRuns,
// exact count of brand-new distinct keys added, exact cowLogicalDelta, and
// exact structural allocation charge. On deduplicating compactions or runs
// ineligible for suffix8, unused Bloom filter and suffix8 reservations are
// excluded from the returned charge so COWPrepared.reconcileNodes refunds them.
func cowBulkBuildAppend(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	old *cowBulkRuns,
	entries []COWMutation,
	plan cowBulkAppendPlan,
	admittedPayload uint64,
	knownBrandNewKeys bool,
	prebuilt *COWPrebuiltBulk,
) (*cowBulkRuns, int, cowLogicalDelta, uint64) {
	return cowBulkBuildAppendParallel(private, privateMaxKey, hasPrivateMax, old, entries, plan, admittedPayload, knownBrandNewKeys, prebuilt, nil)
}

func cowBulkBuildAppendParallel(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	old *cowBulkRuns,
	entries []COWMutation,
	plan cowBulkAppendPlan,
	admittedPayload uint64,
	knownBrandNewKeys bool,
	prebuilt *COWPrebuiltBulk,
	runParallel func(tasks, work int, fn func(int)),
) (*cowBulkRuns, int, cowLogicalDelta, uint64) {
	if prebuilt != nil && (len(prebuilt.entries) != len(entries) || !prebuilt.consumed.CompareAndSwap(false, true)) {
		prebuilt = nil
	}
	var enc cowBulkPayloadEncoder
	if prebuilt == nil {
		enc = cowBulkInitPayloadEncoder(entries, admittedPayload)
	}

	var oldRuns []cowBulkRun
	var oldSuffix8 [][]uint64
	var oldSuffix8Skip []uint16
	if old != nil {
		oldRuns = old.runs
		oldSuffix8 = old.suffix8
		oldSuffix8Skip = old.suffix8Skip
	}
	disjointStrictlyGreater := knownBrandNewKeys ||
		((!hasPrivateMax || cowKeyCompare(privateMaxKey, entries[0].Key) < 0) &&
			(old == nil || cowKeyCompare(old.maxKey, entries[0].Key) < 0))

	// Pre-filter older runs outside the compacted tail (or all old runs when not
	// compacting) that overlap [entries[0].Key, entries[last].Key].
	probeLimit := len(oldRuns)
	if plan.compact {
		probeLimit = plan.mergeStart
	}
	var probePos [cowBulkMaxRuns]int
	var probeActive [cowBulkMaxRuns]bool
	anyProbeActive := false
	firstKey := entries[0].Key
	lastKey := entries[len(entries)-1].Key
	if !disjointStrictlyGreater {
		for r := 0; r < probeLimit; r++ {
			run := &oldRuns[r]
			if cowKeyCompare(run.maxKey, firstKey) >= 0 && cowKeyCompare(run.minKey, lastKey) <= 0 {
				probeActive[r] = true
				anyProbeActive = true
			}
		}
	}
	checkPrivate := !disjointStrictlyGreater && private.Len() > 0 &&
		(!hasPrivateMax || cowKeyCompare(privateMaxKey, firstKey) >= 0)
	canParallelLookup := !disjointStrictlyGreater &&
		runParallel != nil &&
		len(entries) >= cowBulkParallelMinEntries &&
		(anyProbeActive || checkPrivate)

	var serialTreeCur btree.BytesLeafCursor[cowValue]
	if checkPrivate {
		serialTreeCur.Init(private)
	}
	lookupOlderPrev := func(key []byte) (cowValue, bool, bool) {
		if disjointStrictlyGreater {
			return "", false, false
		}
		var (
			hashed   bool
			wordHash uint
			mask     uint64
		)
		for r := probeLimit - 1; r >= 0; r-- {
			if !probeActive[r] {
				continue
			}
			run := &oldRuns[r]
			pos := probePos[r]
			if pos >= len(run.entries) {
				continue
			}
			if cowKeyCompare(run.maxKey, key) < 0 {
				probePos[r] = len(run.entries)
				continue
			}
			if cowKeyCompare(run.minKey, key) > 0 {
				continue
			}
			if !run.bloom.empty() {
				if !hashed {
					h := cowBulkBloomHashBytes(key)
					wordHash = uint(h >> 16)
					mask = cowBulkBloomMask(uint32(h))
					hashed = true
				}
				if !run.bloom.mayContainPrepared(wordHash, mask) {
					continue
				}
			}
			var nextPos int
			var found bool
			skip := int(run.sharedPrefix)
			sSkip := cowBulkSuffix8SkipAt(oldSuffix8Skip, r, skip)
			if r < len(oldSuffix8) && len(oldSuffix8[r]) == len(run.entries) && len(key) == sSkip+8 {
				target := binary.BigEndian.Uint64(key[sSkip:])
				nextPos, found = cowBulkAdvanceFindSuffix8(oldSuffix8[r], pos, target)
			} else if skip > 0 {
				nextPos, found = cowDeltaAdvanceFindSkip(run.entries, pos, key, skip)
			} else {
				nextPos, found = cowBulkAdvanceFind(run.entries, pos, key)
			}
			probePos[r] = nextPos
			if found {
				return run.entries[nextPos].value, run.rawInline, true
			}
		}
		if checkPrivate && (!hasPrivateMax || cowKeyCompare(privateMaxKey, key) >= 0) {
			if _, tv, found := serialTreeCur.Get(key); found {
				return tv, false, true
			}
		}
		return "", false, false
	}

	var added int
	var logicalDelta cowLogicalDelta
	var builtRun cowBulkRun
	var builtSuffix8 []uint64
	var builtSuffix8Skip uint16
	var actualBloom uint64

	if !plan.compact {
		if prebuilt != nil {
			if disjointStrictlyGreater {
				added = len(prebuilt.entries)
				logicalDelta = prebuilt.logicalDelta
			} else {
				usedParallel := false
				if canParallelLookup {
					if parAdded, parDelta, ok := cowBulkLookupOlderPrevParallelSuffix8(
						private, privateMaxKey, hasPrivateMax,
						oldRuns, oldSuffix8, oldSuffix8Skip, probeLimit, probeActive, checkPrivate,
						entries, prebuilt.entries, prebuilt.rawInline, nil, runParallel,
					); ok {
						added = parAdded
						logicalDelta = parDelta
						usedParallel = true
					}
				}
				if !usedParallel {
					for i, e := range entries {
						de := prebuilt.entries[i]
						prev, prevRaw, hasPrev := lookupOlderPrev(e.Key)
						if !hasPrev {
							added++
						}
						logicalDelta.replaceWithRaw(len(e.Key), de.value, prebuilt.rawInline, true, prev, prevRaw, hasPrev)
					}
				}
			}
			var runBloom cowBulkBloom
			if plan.bloomCharge > 0 {
				if len(prebuilt.bloom.words) > 0 {
					runBloom = prebuilt.bloom
				} else {
					runBloom = cowBulkBloomBuildEntries(prebuilt.entries)
				}
				actualBloom = cowBulkBloomCharge(len(prebuilt.entries))
			}
			sp := prebuilt.sharedPrefix
			if sp == 0 {
				sp = cowSharedPrefixU16(prebuilt.minKey, prebuilt.maxKey)
			}
			builtRun = cowBulkRun{
				minKey:       prebuilt.minKey,
				maxKey:       prebuilt.maxKey,
				entries:      prebuilt.entries,
				bloom:        runBloom,
				sharedPrefix: sp,
				tier:         plan.outTier,
				rawInline:    prebuilt.rawInline,
			}
			if plan.suffix8Charge > 0 {
				builtSuffix8, builtSuffix8Skip = cowBuildBulkSuffix8WithSkip(prebuilt.entries, sp)
			}
		} else {
			var runEntries []cowDeltaEntry
			runBacking := acquireCowDeltaEntryBacking(len(entries))
			if runBacking != nil {
				runEntries = runBacking.buf[:len(entries):len(entries)]
			} else {
				runEntries = make([]cowDeltaEntry, len(entries))
			}
			if canParallelLookup {
				for i, e := range entries {
					runEntries[i] = enc.encode(i, e)
				}
				if parAdded, parDelta, ok := cowBulkLookupOlderPrevParallelSuffix8(
					private, privateMaxKey, hasPrivateMax,
					oldRuns, oldSuffix8, oldSuffix8Skip, probeLimit, probeActive, checkPrivate,
					entries, runEntries, false, nil, runParallel,
				); ok {
					added = parAdded
					logicalDelta = parDelta
				} else {
					for i, e := range entries {
						prev, prevRaw, hasPrev := lookupOlderPrev(e.Key)
						if !hasPrev {
							added++
						}
						logicalDelta.replaceWithRaw(len(e.Key), runEntries[i].value, false, true, prev, prevRaw, hasPrev)
					}
				}
			} else {
				for i, e := range entries {
					de := enc.encode(i, e)
					runEntries[i] = de
					prev, prevRaw, hasPrev := lookupOlderPrev(e.Key)
					if !hasPrev {
						added++
					}
					logicalDelta.replaceWithRaw(len(e.Key), de.value, false, true, prev, prevRaw, hasPrev)
				}
			}
			var runBloom cowBulkBloom
			if plan.bloomCharge > 0 {
				runBloom = cowBulkBloomBuildEntries(runEntries)
				actualBloom = cowBulkBloomCharge(len(runEntries))
			}
			minKey := runEntries[0].key
			maxKey := runEntries[len(runEntries)-1].key
			sp := cowSharedPrefixU16(minKey, maxKey)
			builtRun = cowBulkRun{
				minKey:       minKey,
				maxKey:       maxKey,
				entries:      runEntries,
				entryBacking: runBacking,
				bloom:        runBloom,
				sharedPrefix: sp,
				tier:         plan.outTier,
			}
			if plan.suffix8Charge > 0 {
				builtSuffix8, builtSuffix8Skip = cowBuildBulkSuffix8WithSkip(runEntries, sp)
			}
		}
	} else if prebuilt != nil && disjointStrictlyGreater {
		tailRuns := oldRuns[plan.mergeStart:]
		allRawInline := prebuilt.rawInline
		anyRawInline := prebuilt.rawInline
		for i := range tailRuns {
			if tailRuns[i].rawInline {
				anyRawInline = true
			} else {
				allRawInline = false
			}
		}
		mergeTail := tailRuns
		mergePB := prebuilt
		if anyRawInline && !allRawInline {
			// Normalize any rawInline runs into standard metadata-prefixed cowValues
			// when compacting mixed rawInline and metadata runs together.
			mergeTail = make([]cowBulkRun, len(tailRuns))
			for i := range tailRuns {
				if !tailRuns[i].rawInline {
					mergeTail[i] = tailRuns[i]
					continue
				}
				norm := make([]cowDeltaEntry, len(tailRuns[i].entries))
				for j, de := range tailRuns[i].entries {
					norm[j] = cowDeltaEntry{key: de.key, value: cowEncodeRawInlineValue(de.value)}
				}
				mergeTail[i] = cowBulkRun{minKey: tailRuns[i].minKey, maxKey: tailRuns[i].maxKey, entries: norm, sharedPrefix: tailRuns[i].sharedPrefix, tier: tailRuns[i].tier}
			}
			if prebuilt.rawInline {
				norm := make([]cowDeltaEntry, len(prebuilt.entries))
				for j, de := range prebuilt.entries {
					norm[j] = cowDeltaEntry{key: de.key, value: cowEncodeRawInlineValue(de.value)}
				}
				mergePB = &COWPrebuiltBulk{entries: norm, minKey: prebuilt.minKey, maxKey: prebuilt.maxKey, sharedPrefix: prebuilt.sharedPrefix}
			}
		}
		var mergedBuf []cowDeltaEntry
		mergedBacking := acquireCowDeltaEntryBacking(plan.mergeMaxLen)
		if mergedBacking != nil {
			mergedBuf = mergedBacking.buf[:plan.mergeMaxLen:plan.mergeMaxLen]
		} else {
			mergedBuf = make([]cowDeltaEntry, plan.mergeMaxLen)
		}
		merged := cowBulkMergePrebuiltDisjointInto(mergeTail, mergePB, mergedBuf)
		added = len(prebuilt.entries)
		logicalDelta = prebuilt.logicalDelta
		var runBloom cowBulkBloom
		if plan.bloomCharge > 0 {
			runBloom = cowBulkBloomBuildEntries(merged)
			actualBloom = cowBulkBloomCharge(len(merged))
		}
		minKey := merged[0].key
		maxKey := merged[len(merged)-1].key
		sp := cowSharedPrefixU16(minKey, maxKey)
		builtRun = cowBulkRun{
			minKey:       minKey,
			maxKey:       maxKey,
			entries:      merged,
			entryBacking: mergedBacking,
			bloom:        runBloom,
			sharedPrefix: sp,
			tier:         plan.outTier,
			rawInline:    allRawInline,
		}
		if plan.suffix8Charge > 0 {
			builtSuffix8, builtSuffix8Skip = cowBuildBulkSuffix8WithSkip(merged, sp)
		}
	} else {
		// K-way merge oldRuns[plan.mergeStart:] + entries (newest) into one
		// compacted run of tier plan.outTier using a zero-alloc stack tournament
		// loser tree + strictly-dominant winner-sticky bulk copy.
		const cowBulkCompactMaxTree = 32 // next power of 2 >= cowBulkMaxRuns (24)
		tailRuns := oldRuns[plan.mergeStart:]
		numTail := len(tailRuns)
		var tailIdx [cowBulkMaxRuns]int
		var tailCurKey [cowBulkMaxRuns]string
		var lt [cowBulkCompactMaxTree]int8
		treeSize := 0
		winner := int8(-1)
		stickyValid := false
		hasBound := false
		var bound string

		tailRunBeats := func(a, b int8) bool {
			if a < 0 {
				return false
			}
			if b < 0 {
				return true
			}
			ka := tailCurKey[a]
			kb := tailCurKey[b]
			return ka < kb || (ka == kb && a > b)
		}
		if numTail == 1 {
			if len(tailRuns[0].entries) > 0 {
				winner = 0
				tailCurKey[0] = tailRuns[0].entries[0].key
				stickyValid = true
			}
		} else if numTail >= 2 && numTail <= cowBulkCompactMaxTree {
			treeSize = 1 << bits.Len(uint(numTail-1))
			var winners [cowBulkCompactMaxTree * 2]int8
			for i := 0; i < treeSize; i++ {
				if i < numTail && len(tailRuns[i].entries) > 0 {
					winners[treeSize+i] = int8(i)
					tailCurKey[i] = tailRuns[i].entries[0].key
				} else {
					winners[treeSize+i] = -1
				}
			}
			for node := treeSize - 1; node >= 1; node-- {
				left := winners[node*2]
				right := winners[node*2+1]
				if tailRunBeats(left, right) {
					winners[node] = left
					lt[node] = right
				} else {
					winners[node] = right
					lt[node] = left
				}
			}
			winner = winners[1]
		}
		replayTailWinner := func(r int8) {
			if numTail == 1 {
				if tailIdx[0] >= len(tailRuns[0].entries) {
					winner = -1
					stickyValid = false
				} else {
					tailCurKey[0] = tailRuns[0].entries[tailIdx[0]].key
					stickyValid = true
				}
				return
			}
			w := r
			if tailIdx[r] >= len(tailRuns[r].entries) {
				w = -1
			} else {
				tailCurKey[r] = tailRuns[r].entries[tailIdx[r]].key
			}
			samePath := true
			newHasBound := false
			var newBound string
			for node := (treeSize + int(r)) >> 1; node >= 1; node >>= 1 {
				opp := lt[node]
				if opp >= 0 {
					if w < 0 || tailRunBeats(opp, w) {
						lt[node] = w
						w = opp
						samePath = false
					} else if samePath {
						lk := tailCurKey[opp]
						if !newHasBound || lk < newBound {
							newBound = lk
							newHasBound = true
						}
					}
				}
			}
			winner = w
			if samePath && w >= 0 {
				stickyValid = true
				hasBound = newHasBound
				bound = newBound
			} else {
				stickyValid = false
			}
		}

		var preProbedPrev []cowBulkPrevHit
		if canParallelLookup {
			preProbedPrev = make([]cowBulkPrevHit, len(entries))
			if _, _, ok := cowBulkLookupOlderPrevParallelSuffix8(
				private, privateMaxKey, hasPrivateMax,
				oldRuns, oldSuffix8, oldSuffix8Skip, probeLimit, probeActive, checkPrivate,
				entries, nil, false, preProbedPrev, runParallel,
			); !ok {
				preProbedPrev = nil
			}
		}

		newIdx := 0
		var merged []cowDeltaEntry
		mergedBacking := acquireCowDeltaEntryBacking(plan.mergeMaxLen)
		if mergedBacking != nil {
			merged = mergedBacking.buf[:0:plan.mergeMaxLen]
		} else {
			merged = make([]cowDeltaEntry, 0, plan.mergeMaxLen)
		}

		for {
			hasNew := newIdx < len(entries)
			if winner < 0 && !hasNew {
				break
			}

			// Sticky bulk-copy fast path: runs with ZERO extra ancestor compares
			// whenever winner survived its replay path (samePath == true).
			if stickyValid && winner >= 0 && !tailRuns[winner].rawInline {
				hasStop := hasBound
				stopBound := bound
				if hasNew {
					k := entries[newIdx].Key
					var nk string
					if len(k) > 0 {
						nk = unsafe.String(unsafe.SliceData(k), len(k))
					}
					if !hasStop || nk < stopBound {
						stopBound = nk
						hasStop = true
					}
				}
				if !hasStop || tailCurKey[winner] < stopBound {
					wEntries := tailRuns[winner].entries
					startIdx := tailIdx[winner]
					wi := startIdx
					wLen := len(wEntries)
					if hasStop {
						for wi < wLen && wEntries[wi].key < stopBound {
							wi++
						}
					} else {
						wi = wLen
					}
					merged = append(merged, wEntries[startIdx:wi]...)
					tailIdx[winner] = wi
					replayTailWinner(winner)
					continue
				}
			}

			useNew := false
			shadowedTail := false
			var bestKey string
			var bestVal cowValue
			var bestRaw bool
			if winner < 0 {
				useNew = true
			} else {
				e := tailRuns[winner].entries[tailIdx[winner]]
				bestKey = e.key
				bestVal = e.value
				bestRaw = tailRuns[winner].rawInline
				if hasNew {
					cmp := cowKeyCompare(bestKey, entries[newIdx].Key)
					if cmp > 0 {
						useNew = true
					} else if cmp == 0 {
						useNew = true
						shadowedTail = true
					}
				}
			}

			if useNew {
				raw := entries[newIdx]
				var de cowDeltaEntry
				if prebuilt != nil {
					de = prebuilt.entries[newIdx]
					if prebuilt.rawInline {
						de.value = cowEncodeRawInlineValue(de.value)
					}
				} else {
					de = enc.encode(newIdx, raw)
				}
				var prev cowValue
				var prevRaw, hasPrev bool
				if shadowedTail {
					prev, prevRaw, hasPrev = bestVal, bestRaw, true
					for winner >= 0 && tailCurKey[winner] == bestKey {
						tailIdx[winner]++
						replayTailWinner(winner)
					}
				} else if preProbedPrev != nil {
					hit := preProbedPrev[newIdx]
					prev, prevRaw, hasPrev = hit.val, hit.raw, hit.hasPrev
				} else {
					prev, prevRaw, hasPrev = lookupOlderPrev(raw.Key)
				}
				if !hasPrev {
					added++
				}
				logicalDelta.replaceWithRaw(len(raw.Key), de.value, false, true, prev, prevRaw, hasPrev)
				merged = append(merged, de)
				newIdx++
			} else {
				outVal := bestVal
				if bestRaw {
					outVal = cowEncodeRawInlineValue(bestVal)
				}
				merged = append(merged, cowDeltaEntry{key: bestKey, value: outVal})
				for winner >= 0 && tailCurKey[winner] == bestKey {
					tailIdx[winner]++
					replayTailWinner(winner)
				}
			}
		}

		var runBloom cowBulkBloom
		if plan.bloomCharge > 0 {
			runBloom = cowBulkBloomBuildEntries(merged)
			actualBloom = cowBulkBloomCharge(len(merged))
		}
		minKey := merged[0].key
		maxKey := merged[len(merged)-1].key
		sp := cowSharedPrefixU16(minKey, maxKey)
		builtRun = cowBulkRun{
			minKey:       minKey,
			maxKey:       maxKey,
			entries:      merged,
			entryBacking: mergedBacking,
			bloom:        runBloom,
			sharedPrefix: sp,
			tier:         plan.outTier,
		}
		if plan.suffix8Charge > 0 {
			builtSuffix8, builtSuffix8Skip = cowBuildBulkSuffix8WithSkip(merged, sp)
		}
	}

	var next *cowBulkRuns
	var actualSuffix8 uint64
	if plan.outRuns == 1 {
		next = &cowBulkRuns{
			count:  len(builtRun.entries),
			minKey: builtRun.minKey,
			maxKey: builtRun.maxKey,
		}
		next.inlineRuns[0] = builtRun
		next.runs = next.inlineRuns[:1]
		if builtSuffix8 != nil {
			next.inlineSuffix8[0] = builtSuffix8
			next.suffix8 = next.inlineSuffix8[:1]
			next.inlineSuffix8Skip[0] = builtSuffix8Skip
			next.suffix8Skip = next.inlineSuffix8Skip[:1]
			actualSuffix8 = cowBulkSuffix8SliceCharge(len(builtSuffix8))
		}
	} else {
		outRuns := make([]cowBulkRun, plan.outRuns)
		copy(outRuns, oldRuns[:plan.mergeStart])
		for i := 0; i < plan.mergeStart; i++ {
			outRuns[i].entryBacking.retain()
		}
		outRuns[plan.mergeStart] = builtRun

		var outSuffix8 [][]uint64
		var outSuffix8Skip []uint16
		hasSuffix8 := builtSuffix8 != nil
		lim := plan.mergeStart
		if lim > len(oldSuffix8) {
			lim = len(oldSuffix8)
		}
		if !hasSuffix8 {
			for i := 0; i < lim; i++ {
				if oldSuffix8[i] != nil {
					hasSuffix8 = true
					break
				}
			}
		}
		if hasSuffix8 {
			outSuffix8 = make([][]uint64, plan.outRuns)
			outSuffix8Skip = make([]uint16, plan.outRuns)
			if lim > 0 {
				copy(outSuffix8, oldSuffix8[:lim])
				skipLim := lim
				if skipLim > len(oldSuffix8Skip) {
					skipLim = len(oldSuffix8Skip)
				}
				if skipLim > 0 {
					copy(outSuffix8Skip, oldSuffix8Skip[:skipLim])
				}
				for i := skipLim; i < lim; i++ {
					if outSuffix8[i] != nil {
						outSuffix8Skip[i] = oldRuns[i].sharedPrefix
					}
				}
			}
			outSuffix8[plan.mergeStart] = builtSuffix8
			outSuffix8Skip[plan.mergeStart] = builtSuffix8Skip
			actualSuffix8 = cowBulkSuffix8TableCharge(plan.outRuns)
			if builtSuffix8 != nil {
				actualSuffix8 += cowBulkSuffix8SliceCharge(len(builtSuffix8))
			}
		}

		totalCount := 0
		minKey := outRuns[0].minKey
		maxKey := outRuns[0].maxKey
		for i := range outRuns {
			totalCount += len(outRuns[i].entries)
			if outRuns[i].minKey < minKey {
				minKey = outRuns[i].minKey
			}
			if outRuns[i].maxKey > maxKey {
				maxKey = outRuns[i].maxKey
			}
		}
		next = &cowBulkRuns{
			runs:        outRuns,
			count:       totalCount,
			minKey:      minKey,
			maxKey:      maxKey,
			suffix8:     outSuffix8,
			suffix8Skip: outSuffix8Skip,
		}
	}
	next.refs.Store(1)
	actualCharge := plan.nodeCharge
	if plan.bloomCharge > 0 {
		actualCharge = actualCharge - plan.bloomCharge + actualBloom
	}
	if plan.suffix8Charge > 0 {
		actualCharge = actualCharge - plan.suffix8Charge + actualSuffix8
	}
	return next, added, logicalDelta, actualCharge
}

//go:noinline
func cowKeyPrefix8AtSlow(s string, skip int) uint64 {
	n := len(s) - skip
	if n <= 0 {
		return 0
	}
	var v uint64
	for i := 0; i < n; i++ {
		v |= uint64(s[skip+i]) << uint(56-i*8)
	}
	return v
}

// cowKeyPrefix8AtExact returns the 8 bytes of s starting at skip as a
// big-endian uint64. Caller MUST guarantee len(s) >= skip+8.
func cowKeyPrefix8AtExact(s string, skip int) uint64 {
	return binary.BigEndian.Uint64(unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s)), skip)), 8))
}

// cowKeyPrefix8At returns the 8 bytes of s starting at skip as a big-endian
// uint64, zero-padded on the right if len(s)-skip < 8. For any two strings
// sharing s[:skip], pA < pB strictly implies A < B, and pA > pB strictly
// implies A > B (for all binary strings, including zero bytes and short keys).
func cowKeyPrefix8At(s string, skip int) uint64 {
	if len(s)-skip >= 8 {
		return cowKeyPrefix8AtExact(s, skip)
	}
	return cowKeyPrefix8AtSlow(s, skip)
}

// cowMergeTieLoserBeats resolves loser-tree precedence when lKey and wKey have
// identical 8-byte prefixes at skip: returns lKey < wKey || (loser > w && lKey == wKey).
func cowMergeTieLoserBeats(lKey, wKey string, skip, loser, w int) bool {
	need8 := skip + 8
	if len(lKey) >= need8 && len(wKey) >= need8 {
		ls := lKey[need8:]
		ws := wKey[need8:]
		if len(ls) >= 8 && len(ws) >= 8 {
			pL := binary.BigEndian.Uint64(unsafe.Slice(unsafe.StringData(ls), 8))
			pW := binary.BigEndian.Uint64(unsafe.Slice(unsafe.StringData(ws), 8))
			if pL != pW {
				return pL < pW
			}
			ls = ls[8:]
			ws = ws[8:]
		}
		if loser > w {
			return ls <= ws
		}
		return ls < ws
	}
	ls := lKey[skip:]
	ws := wKey[skip:]
	if loser > w {
		return ls <= ws
	}
	return ls < ws
}

const cowMergePrefBatch = 32

func cowFillPrefixBuf(dst *[cowMergePrefBatch]uint64, entries []cowDeltaEntry, base, skip int) int {
	n := len(entries) - base
	if n > cowMergePrefBatch {
		n = cowMergePrefBatch
	}
	src := entries[base : base+n]
	needLen := skip + 8
	i := 0
	for ; i+4 <= n; i += 4 {
		s0, s1, s2, s3 := src[i].key, src[i+1].key, src[i+2].key, src[i+3].key
		if len(s0) >= needLen && len(s1) >= needLen && len(s2) >= needLen && len(s3) >= needLen {
			dst[i] = binary.BigEndian.Uint64(unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s0)), skip)), 8))
			dst[i+1] = binary.BigEndian.Uint64(unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s1)), skip)), 8))
			dst[i+2] = binary.BigEndian.Uint64(unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s2)), skip)), 8))
			dst[i+3] = binary.BigEndian.Uint64(unsafe.Slice((*byte)(unsafe.Add(unsafe.Pointer(unsafe.StringData(s3)), skip)), 8))
		} else {
			dst[i] = cowKeyPrefix8At(s0, skip)
			dst[i+1] = cowKeyPrefix8At(s1, skip)
			dst[i+2] = cowKeyPrefix8At(s2, skip)
			dst[i+3] = cowKeyPrefix8At(s3, skip)
		}
	}
	for ; i < n; i++ {
		dst[i] = cowKeyPrefix8At(src[i].key, skip)
	}
	return n
}

// cowBulkMergePrebuiltDisjoint compacts tailRuns (oldest..newest) plus a
// prebuilt brand-new run (newest, strictly disjoint from all older layers
// including tailRuns) into a single sorted slice of capacity mergeMaxLen.
//
// When all runs are pairwise strictly disjoint in key range (either already in
// ascending order or after sorting the <= cowBulkMaxRuns+1 run indices by
// minKey), it concatenates runs via O(N) slice copy with zero per-entry key
// comparisons. Otherwise it strips any strictly disjoint leading prefixes and
// trailing suffixes via bulk copy, then merges the remaining overlapping window
// via a zero-alloc fixed-stack prefix-buffered merge (specialized for 2-, 4-,
// and 8-way overlaps) with newest-run-wins tie-breaking so any internal
// duplicates among older tailRuns remain exact.
func cowBulkMergePrebuiltDisjoint(
	tailRuns []cowBulkRun,
	prebuilt *COWPrebuiltBulk,
	mergeMaxLen int,
) []cowDeltaEntry {
	return cowBulkMergePrebuiltDisjointInto(tailRuns, prebuilt, make([]cowDeltaEntry, mergeMaxLen))
}

func cowBulkMergePrebuiltDisjointInto(
	tailRuns []cowBulkRun,
	prebuilt *COWPrebuiltBulk,
	merged []cowDeltaEntry,
) []cowDeltaEntry {
	numTail := len(tailRuns)
	numRuns := numTail + 1

	var entries [cowBulkMaxRuns + 1][]cowDeltaEntry
	var minKeys [cowBulkMaxRuns + 1]string
	var maxKeys [cowBulkMaxRuns + 1]string
	for i := 0; i < numTail; i++ {
		entries[i] = tailRuns[i].entries
		minKeys[i] = tailRuns[i].minKey
		maxKeys[i] = tailRuns[i].maxKey
	}
	entries[numTail] = prebuilt.entries
	minKeys[numTail] = prebuilt.minKey
	maxKeys[numTail] = prebuilt.maxKey

	// Fast path 1: already strictly ascending and pairwise disjoint (common
	// monotonic primary-key append case).
	alreadyDisjoint := true
	for i := 0; i < numRuns-1; i++ {
		if maxKeys[i] >= minKeys[i+1] {
			alreadyDisjoint = false
			break
		}
	}
	if alreadyDisjoint {
		off := 0
		for i := 0; i < numRuns; i++ {
			off += copy(merged[off:], entries[i])
		}
		return merged[:off]
	}

	// Fast path 2: pairwise strictly disjoint after sorting run indices by minKey
	// (e.g. out-of-order monotonic ranges from concurrent producers).
	var order [cowBulkMaxRuns + 1]int
	for i := 0; i < numRuns; i++ {
		order[i] = i
	}
	for i := 1; i < numRuns; i++ {
		idx := order[i]
		k := minKeys[idx]
		j := i - 1
		for j >= 0 && minKeys[order[j]] > k {
			order[j+1] = order[j]
			j--
		}
		order[j+1] = idx
	}
	sortedDisjoint := true
	for i := 0; i < numRuns-1; i++ {
		if maxKeys[order[i]] >= minKeys[order[i+1]] {
			sortedDisjoint = false
			break
		}
	}
	if sortedDisjoint {
		off := 0
		for i := 0; i < numRuns; i++ {
			off += copy(merged[off:], entries[order[i]])
		}
		return merged[:off]
	}

	outLen := 0

	// Partial disjoint prefix & suffix bulk-copy fast paths: peel off any
	// leading runs/prefixes strictly less than the second-smallest minKey and
	// any trailing runs/suffixes strictly greater than the second-largest maxKey.
	var dropped [cowBulkMaxRuns + 1]bool
	activeCount := numRuns
	for headOrd := 0; headOrd < numRuns-1; {
		r := order[headOrd]
		nextMin := minKeys[order[headOrd+1]]
		if maxKeys[r] < nextMin {
			outLen += copy(merged[outLen:], entries[r])
			dropped[r] = true
			activeCount--
			headOrd++
			continue
		}
		if minKeys[r] < nextMin {
			es := entries[r]
			lo, hi := 1, len(es)
			for lo < hi {
				mid := lo + (hi-lo)>>1
				if es[mid].key < nextMin {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			outLen += copy(merged[outLen:], es[:lo])
			entries[r] = es[lo:]
			minKeys[r] = entries[r][0].key
		}
		break
	}

	var suffixSlices [cowBulkMaxRuns + 1][]cowDeltaEntry
	suffixCount := 0
	for activeCount > 1 {
		maxRun := -1
		var maxK, secondMaxK string
		hasSecond := false
		for r := 0; r < numRuns; r++ {
			if dropped[r] {
				continue
			}
			mk := maxKeys[r]
			if maxRun < 0 || mk > maxK {
				if maxRun >= 0 {
					secondMaxK = maxK
					hasSecond = true
				}
				maxRun = r
				maxK = mk
			} else if !hasSecond || mk > secondMaxK {
				secondMaxK = mk
				hasSecond = true
			}
		}
		if !hasSecond || maxK <= secondMaxK {
			break
		}
		if minKeys[maxRun] > secondMaxK {
			suffixSlices[suffixCount] = entries[maxRun]
			suffixCount++
			dropped[maxRun] = true
			activeCount--
			continue
		}
		es := entries[maxRun]
		lo, hi := 1, len(es)
		for lo < hi {
			mid := lo + (hi-lo)>>1
			if es[mid].key <= secondMaxK {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		suffixSlices[suffixCount] = es[lo:]
		suffixCount++
		entries[maxRun] = es[:lo]
		maxKeys[maxRun] = es[lo-1].key
		break
	}

	// Compact surviving active runs while strictly preserving ascending
	// original run indices so newest-run-wins precedence (a > b) stays exact.
	if activeCount < numRuns {
		dstIdx := 0
		for r := 0; r < numRuns; r++ {
			if !dropped[r] {
				entries[dstIdx] = entries[r]
				minKeys[dstIdx] = minKeys[r]
				maxKeys[dstIdx] = maxKeys[r]
				dstIdx++
			}
		}
		numRuns = activeCount
	}

	appendSuffixes := func() []cowDeltaEntry {
		for i := suffixCount - 1; i >= 0; i-- {
			outLen += copy(merged[outLen:], suffixSlices[i])
		}
		return merged[:outLen]
	}

	if numRuns == 1 {
		outLen += copy(merged[outLen:], entries[0])
		return appendSuffixes()
	}

	// Every remaining key k satisfies globalMin <= k <= globalMax, so
	// lcp(globalMin, globalMax) is a guaranteed common prefix of the overlap.
	globalMin := minKeys[0]
	globalMax := maxKeys[0]
	for i := 1; i < numRuns; i++ {
		if minKeys[i] < globalMin {
			globalMin = minKeys[i]
		}
		if maxKeys[i] > globalMax {
			globalMax = maxKeys[i]
		}
	}
	skip := 0
	minLen := len(globalMin)
	if len(globalMax) < minLen {
		minLen = len(globalMax)
	}
	for skip < minLen && globalMin[skip] == globalMax[skip] {
		skip++
	}

	// Fast path 3: prefix-buffered 2-way merge with burst copy.
	if numRuns == 2 {
		r0 := entries[0]
		r1 := entries[1]
		var pb0, pb1 [cowMergePrefBatch]uint64
		i0, i1 := 0, 0
		off0, end0 := 0, cowFillPrefixBuf(&pb0, r0, 0, skip)
		off1, end1 := 0, cowFillPrefixBuf(&pb1, r1, 0, skip)
		p0, p1 := pb0[0], pb1[0]
		for {
			if p0 < p1 {
				if off0+1 < end0 && pb0[off0+1] < p1 {
					start0 := i0
					off0 += 2
					i0 += 2
					for {
						for off0 < end0 && pb0[off0] < p1 {
							off0++
							i0++
						}
						if off0 < end0 || i0 >= len(r0) {
							break
						}
						end0 = cowFillPrefixBuf(&pb0, r0, i0, skip)
						off0 = 0
					}
					outLen += copy(merged[outLen:], r0[start0:i0])
					if i0 >= len(r0) {
						outLen += copy(merged[outLen:], r1[i1:])
						return appendSuffixes()
					}
					p0 = pb0[off0]
					continue
				}
				merged[outLen] = r0[i0]
				outLen++
				i0++
				off0++
				if off0 < end0 {
					p0 = pb0[off0]
				} else if i0 < len(r0) {
					end0 = cowFillPrefixBuf(&pb0, r0, i0, skip)
					off0 = 0
					p0 = pb0[0]
				} else {
					outLen += copy(merged[outLen:], r1[i1:])
					return appendSuffixes()
				}
			} else if p0 > p1 {
				if off1+1 < end1 && pb1[off1+1] < p0 {
					start1 := i1
					off1 += 2
					i1 += 2
					for {
						for off1 < end1 && pb1[off1] < p0 {
							off1++
							i1++
						}
						if off1 < end1 || i1 >= len(r1) {
							break
						}
						end1 = cowFillPrefixBuf(&pb1, r1, i1, skip)
						off1 = 0
					}
					outLen += copy(merged[outLen:], r1[start1:i1])
					if i1 >= len(r1) {
						outLen += copy(merged[outLen:], r0[i0:])
						return appendSuffixes()
					}
					p1 = pb1[off1]
					continue
				}
				merged[outLen] = r1[i1]
				outLen++
				i1++
				off1++
				if off1 < end1 {
					p1 = pb1[off1]
				} else if i1 < len(r1) {
					end1 = cowFillPrefixBuf(&pb1, r1, i1, skip)
					off1 = 0
					p1 = pb1[0]
				} else {
					outLen += copy(merged[outLen:], r0[i0:])
					return appendSuffixes()
				}
			} else {
				e0, e1 := r0[i0], r1[i1]
				var k0, k1 string
				if len(e0.key) >= skip+8 && len(e1.key) >= skip+8 {
					k0, k1 = e0.key[skip+8:], e1.key[skip+8:]
				} else {
					k0, k1 = e0.key[skip:], e1.key[skip:]
				}
				if k0 < k1 {
					merged[outLen] = e0
					outLen++
					i0++
					off0++
					if off0 < end0 {
						p0 = pb0[off0]
					} else if i0 < len(r0) {
						end0 = cowFillPrefixBuf(&pb0, r0, i0, skip)
						off0 = 0
						p0 = pb0[0]
					} else {
						outLen += copy(merged[outLen:], r1[i1:])
						return appendSuffixes()
					}
				} else if k0 > k1 {
					merged[outLen] = e1
					outLen++
					i1++
					off1++
					if off1 < end1 {
						p1 = pb1[off1]
					} else if i1 < len(r1) {
						end1 = cowFillPrefixBuf(&pb1, r1, i1, skip)
						off1 = 0
						p1 = pb1[0]
					} else {
						outLen += copy(merged[outLen:], r0[i0:])
						return appendSuffixes()
					}
				} else {
					// Equal key: run 1 (newer) wins and shadows run 0.
					merged[outLen] = e1
					outLen++
					i0++
					off0++
					i1++
					off1++
					if off0 < end0 {
						p0 = pb0[off0]
					} else if i0 < len(r0) {
						end0 = cowFillPrefixBuf(&pb0, r0, i0, skip)
						off0 = 0
						p0 = pb0[0]
					} else {
						outLen += copy(merged[outLen:], r1[i1:])
						return appendSuffixes()
					}
					if off1 < end1 {
						p1 = pb1[off1]
					} else if i1 < len(r1) {
						end1 = cowFillPrefixBuf(&pb1, r1, i1, skip)
						off1 = 0
						p1 = pb1[0]
					} else {
						outLen += copy(merged[outLen:], r0[i0:])
						return appendSuffixes()
					}
				}
			}
		}
	}

	// Overlapping runs: zero-alloc fixed-stack tournament loser tree
	// accelerated by batched L1-resident uint64 key-prefix lookahead buffers.
	// Total order: (exhausted, key asc, runIdx desc) so equal keys across older
	// tailRuns always emit the highest-precedence (newest) run first, and any
	// shadowed older duplicates arrive immediately after and are skipped.
	var prefBuf [cowBulkMaxRuns + 1][cowMergePrefBatch]uint64
	var prefOff [cowBulkMaxRuns + 1]int
	var prefEnd [cowBulkMaxRuns + 1]int
	var curPrefix [cowBulkMaxRuns + 1]uint64
	var pos [cowBulkMaxRuns + 1]int
	var tree [cowBulkMaxRuns + 1]int
	var treePref [cowBulkMaxRuns + 1]uint64
	for i := 0; i < numRuns; i++ {
		prefEnd[i] = cowFillPrefixBuf(&prefBuf[i], entries[i], 0, skip)
		curPrefix[i] = prefBuf[i][0]
		tree[i] = -1
	}

	for r := 0; r < numRuns; r++ {
		w := r
		wPref := curPrefix[w]
		p := (numRuns + r) >> 1
		for p > 0 {
			loser := tree[p]
			if loser < 0 {
				tree[p] = w
				treePref[p] = wPref
				w = -1
				break
			}
			lPref := treePref[p]
			if lPref < wPref || (lPref == wPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
				tree[p] = w
				treePref[p] = wPref
				w = loser
				wPref = lPref
			}
			p >>= 1
		}
		if w >= 0 {
			tree[0] = w
		}
	}

	var lastKey string
	var lastPref uint64
	hasLast := false

	w := tree[0]
	if numRuns == 4 {
		// Emit first element before loop to eliminate outLen/hasLast checks in hot loop.
		{
			e := entries[w][0]
			merged[outLen] = e
			outLen++
			lastKey = e.key
			lastPref = curPrefix[w]
			hasLast = true
			pos[w] = 1
			pOff := 1
			if pOff < prefEnd[w] {
				prefOff[w] = pOff
				wPref := prefBuf[w][pOff]
				curPrefix[w] = wPref
				p1 := (4 + w) >> 1
				loser1 := tree[p1]
				lPref1 := treePref[p1]
				if lPref1 != wPref {
					nw, nwp := w, wPref
					nl, nlp := loser1, lPref1
					if lPref1 < wPref {
						nw, nwp = loser1, lPref1
						nl, nlp = w, wPref
					}
					tree[p1] = nl
					treePref[p1] = nlp
					w = nw
					wPref = nwp
				} else if cowMergeTieLoserBeats(entries[loser1][pos[loser1]].key, entries[w][pos[w]].key, skip, loser1, w) {
					tree[p1] = w
					treePref[p1] = wPref
					w = loser1
					wPref = lPref1
				}
				loser2 := tree[1]
				lPref2 := treePref[1]
				if lPref2 != wPref {
					nw := w
					nl, nlp := loser2, lPref2
					if lPref2 < wPref {
						nw = loser2
						nl, nlp = w, wPref
					}
					tree[1] = nl
					treePref[1] = nlp
					w = nw
				} else if cowMergeTieLoserBeats(entries[loser2][pos[loser2]].key, entries[w][pos[w]].key, skip, loser2, w) {
					tree[1] = w
					treePref[1] = wPref
					w = loser2
				}
			} else {
				p := (4 + w) >> 1
				w = -1
				var remPref uint64
				for p > 0 {
					loser := tree[p]
					if loser >= 0 {
						lPref := treePref[p]
						if w < 0 {
							tree[p] = -1
							w = loser
							remPref = lPref
						} else if lPref < remPref || (lPref == remPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
							tree[p] = w
							treePref[p] = remPref
							w = loser
							remPref = lPref
						}
					}
					p >>= 1
				}
				goto generalLoop
			}
		}
		for {
			runEntries := entries[w]
			curIdx := pos[w]
			e := runEntries[curIdx]
			wPref := curPrefix[w]
			if wPref != lastPref || e.key != lastKey {
				merged[outLen] = e
				outLen++
				lastKey = e.key
				lastPref = wPref
			}
			idx := curIdx + 1
			pos[w] = idx
			pOff := prefOff[w] + 1
			if pOff < prefEnd[w] {
				prefOff[w] = pOff
				wPref = prefBuf[w][pOff]
			} else if idx < len(runEntries) {
				prefEnd[w] = cowFillPrefixBuf(&prefBuf[w], runEntries, idx, skip)
				prefOff[w] = 0
				pOff = 0
				wPref = prefBuf[w][0]
			} else {
				p := (4 + w) >> 1
				w = -1
				var remPref uint64
				for p > 0 {
					loser := tree[p]
					if loser >= 0 {
						lPref := treePref[p]
						if w < 0 {
							tree[p] = -1
							w = loser
							remPref = lPref
						} else if lPref < remPref || (lPref == remPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
							tree[p] = w
							treePref[p] = remPref
							w = loser
							remPref = lPref
						}
					}
					p >>= 1
				}
				break
			}
			curPrefix[w] = wPref

			origW := w
			p1 := (4 + w) >> 1
			loser1 := tree[p1]
			lPref1 := treePref[p1]
			if lPref1 != wPref {
				nw, nwp := w, wPref
				nl, nlp := loser1, lPref1
				if lPref1 < wPref {
					nw, nwp = loser1, lPref1
					nl, nlp = w, wPref
				}
				tree[p1] = nl
				treePref[p1] = nlp
				w = nw
				wPref = nwp
			} else if cowMergeTieLoserBeats(entries[loser1][pos[loser1]].key, runEntries[idx].key, skip, loser1, w) {
				tree[p1] = w
				treePref[p1] = wPref
				w = loser1
				wPref = lPref1
			}
			loser2 := tree[1]
			lPref2 := treePref[1]
			if lPref2 != wPref {
				nw := w
				nl, nlp := loser2, lPref2
				if lPref2 < wPref {
					nw = loser2
					nl, nlp = w, wPref
				}
				tree[1] = nl
				treePref[1] = nlp
				w = nw
			} else if cowMergeTieLoserBeats(entries[loser2][pos[loser2]].key, entries[w][pos[w]].key, skip, loser2, w) {
				tree[1] = w
				treePref[1] = wPref
				w = loser2
			}

			if w == origW {
				boundPref := lPref1
				if lPref2 < boundPref {
					boundPref = lPref2
				}
				pEnd := prefEnd[w]
				if wPref < boundPref && pOff+1 < pEnd && prefBuf[w][pOff+1] < boundPref {
					startIdx := idx
					prevPref := prefBuf[w][pOff+1]
					pOff += 2
					idx += 2
					for {
						for pOff < pEnd && prefBuf[w][pOff] < boundPref {
							prevPref = prefBuf[w][pOff]
							pOff++
							idx++
						}
						if pOff < pEnd || idx >= len(runEntries) {
							break
						}
						pEnd = cowFillPrefixBuf(&prefBuf[w], runEntries, idx, skip)
						pOff = 0
					}
					outLen += copy(merged[outLen:], runEntries[startIdx:idx])
					lastKey = runEntries[idx-1].key
					lastPref = prevPref
					pos[w] = idx
					prefOff[w] = pOff
					prefEnd[w] = pEnd
					if idx >= len(runEntries) {
						p := p1
						w = -1
						var remPref uint64
						for p > 0 {
							loser := tree[p]
							if loser >= 0 {
								lPref := treePref[p]
								if w < 0 {
									tree[p] = -1
									w = loser
									remPref = lPref
								} else if lPref < remPref || (lPref == remPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
									tree[p] = w
									treePref[p] = remPref
									w = loser
									remPref = lPref
								}
							}
							p >>= 1
						}
						break
					}
					wPref = prefBuf[w][pOff]
					curPrefix[w] = wPref
					if lPref1 != wPref {
						nw, nwp := w, wPref
						nl, nlp := loser1, lPref1
						if lPref1 < wPref {
							nw, nwp = loser1, lPref1
							nl, nlp = w, wPref
						}
						tree[p1] = nl
						treePref[p1] = nlp
						w = nw
						wPref = nwp
					} else if cowMergeTieLoserBeats(entries[loser1][pos[loser1]].key, runEntries[idx].key, skip, loser1, w) {
						tree[p1] = w
						treePref[p1] = wPref
						w = loser1
						wPref = lPref1
					}
					if lPref2 != wPref {
						nw := w
						nl, nlp := loser2, lPref2
						if lPref2 < wPref {
							nw = loser2
							nl, nlp = w, wPref
						}
						tree[1] = nl
						treePref[1] = nlp
						w = nw
					} else if cowMergeTieLoserBeats(entries[loser2][pos[loser2]].key, entries[w][pos[w]].key, skip, loser2, w) {
						tree[1] = w
						treePref[1] = wPref
						w = loser2
					}
				}
			}
		}
	} else if numRuns == 8 {
		// Emit first element before loop to eliminate outLen/hasLast checks in hot loop.
		{
			e := entries[w][0]
			merged[outLen] = e
			outLen++
			lastKey = e.key
			lastPref = curPrefix[w]
			hasLast = true
			pos[w] = 1
			pOff := 1
			if pOff < prefEnd[w] {
				prefOff[w] = pOff
				wPref := prefBuf[w][pOff]
				curPrefix[w] = wPref
				p1 := (8 + w) >> 1
				loser1 := tree[p1]
				lPref1 := treePref[p1]
				if lPref1 != wPref {
					nw, nwp := w, wPref
					nl, nlp := loser1, lPref1
					if lPref1 < wPref {
						nw, nwp = loser1, lPref1
						nl, nlp = w, wPref
					}
					tree[p1] = nl
					treePref[p1] = nlp
					w = nw
					wPref = nwp
				} else if cowMergeTieLoserBeats(entries[loser1][pos[loser1]].key, entries[w][pos[w]].key, skip, loser1, w) {
					tree[p1] = w
					treePref[p1] = wPref
					w = loser1
					wPref = lPref1
				}
				p2 := p1 >> 1
				loser2 := tree[p2]
				lPref2 := treePref[p2]
				if lPref2 != wPref {
					nw, nwp := w, wPref
					nl, nlp := loser2, lPref2
					if lPref2 < wPref {
						nw, nwp = loser2, lPref2
						nl, nlp = w, wPref
					}
					tree[p2] = nl
					treePref[p2] = nlp
					w = nw
					wPref = nwp
				} else if cowMergeTieLoserBeats(entries[loser2][pos[loser2]].key, entries[w][pos[w]].key, skip, loser2, w) {
					tree[p2] = w
					treePref[p2] = wPref
					w = loser2
					wPref = lPref2
				}
				loser3 := tree[1]
				lPref3 := treePref[1]
				if lPref3 != wPref {
					nw := w
					nl, nlp := loser3, lPref3
					if lPref3 < wPref {
						nw = loser3
						nl, nlp = w, wPref
					}
					tree[1] = nl
					treePref[1] = nlp
					w = nw
				} else if cowMergeTieLoserBeats(entries[loser3][pos[loser3]].key, entries[w][pos[w]].key, skip, loser3, w) {
					tree[1] = w
					treePref[1] = wPref
					w = loser3
				}
			} else {
				p := (8 + w) >> 1
				w = -1
				var remPref uint64
				for p > 0 {
					loser := tree[p]
					if loser >= 0 {
						lPref := treePref[p]
						if w < 0 {
							tree[p] = -1
							w = loser
							remPref = lPref
						} else if lPref < remPref || (lPref == remPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
							tree[p] = w
							treePref[p] = remPref
							w = loser
							remPref = lPref
						}
					}
					p >>= 1
				}
				goto generalLoop
			}
		}
		for {
			runEntries := entries[w]
			curIdx := pos[w]
			e := runEntries[curIdx]
			wPref := curPrefix[w]
			if wPref != lastPref || e.key != lastKey {
				merged[outLen] = e
				outLen++
				lastKey = e.key
				lastPref = wPref
			}
			idx := curIdx + 1
			pos[w] = idx
			pOff := prefOff[w] + 1
			if pOff < prefEnd[w] {
				prefOff[w] = pOff
				wPref = prefBuf[w][pOff]
			} else if idx < len(runEntries) {
				prefEnd[w] = cowFillPrefixBuf(&prefBuf[w], runEntries, idx, skip)
				prefOff[w] = 0
				pOff = 0
				wPref = prefBuf[w][0]
			} else {
				// First run exhausted; replay exhaustion and finish in general loop.
				p := (8 + w) >> 1
				w = -1
				var remPref uint64
				for p > 0 {
					loser := tree[p]
					if loser >= 0 {
						lPref := treePref[p]
						if w < 0 {
							tree[p] = -1
							w = loser
							remPref = lPref
						} else if lPref < remPref || (lPref == remPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
							tree[p] = w
							treePref[p] = remPref
							w = loser
							remPref = lPref
						}
					}
					p >>= 1
				}
				break
			}
			curPrefix[w] = wPref

			// Branchless-CMOV 3-level loser tree replay using treePref (zero
			// indirect curPrefix loads and zero branch mispredictions on
			// distinct 8-byte prefixes).
			origW := w
			p1 := (8 + w) >> 1
			loser1 := tree[p1]
			lPref1 := treePref[p1]
			if lPref1 != wPref {
				nw, nwp := w, wPref
				nl, nlp := loser1, lPref1
				if lPref1 < wPref {
					nw, nwp = loser1, lPref1
					nl, nlp = w, wPref
				}
				tree[p1] = nl
				treePref[p1] = nlp
				w = nw
				wPref = nwp
			} else if cowMergeTieLoserBeats(entries[loser1][pos[loser1]].key, runEntries[idx].key, skip, loser1, w) {
				tree[p1] = w
				treePref[p1] = wPref
				w = loser1
				wPref = lPref1
			}
			p2 := p1 >> 1
			loser2 := tree[p2]
			lPref2 := treePref[p2]
			if lPref2 != wPref {
				nw, nwp := w, wPref
				nl, nlp := loser2, lPref2
				if lPref2 < wPref {
					nw, nwp = loser2, lPref2
					nl, nlp = w, wPref
				}
				tree[p2] = nl
				treePref[p2] = nlp
				w = nw
				wPref = nwp
			} else if cowMergeTieLoserBeats(entries[loser2][pos[loser2]].key, entries[w][pos[w]].key, skip, loser2, w) {
				tree[p2] = w
				treePref[p2] = wPref
				w = loser2
				wPref = lPref2
			}
			loser3 := tree[1]
			lPref3 := treePref[1]
			if lPref3 != wPref {
				nw := w
				nl, nlp := loser3, lPref3
				if lPref3 < wPref {
					nw = loser3
					nl, nlp = w, wPref
				}
				tree[1] = nl
				treePref[1] = nlp
				w = nw
			} else if cowMergeTieLoserBeats(entries[loser3][pos[loser3]].key, entries[w][pos[w]].key, skip, loser3, w) {
				tree[1] = w
				treePref[1] = wPref
				w = loser3
			}

			// Dominant-suffix burst copy using L1-resident prefBuf (zero extra
			// key pointer chases when keys are interleaved).
			if w == origW {
				boundPref := lPref1
				if lPref2 < boundPref {
					boundPref = lPref2
				}
				if lPref3 < boundPref {
					boundPref = lPref3
				}
				pEnd := prefEnd[w]
				if wPref < boundPref && pOff+1 < pEnd && prefBuf[w][pOff+1] < boundPref {
					startIdx := idx
					prevPref := prefBuf[w][pOff+1]
					pOff += 2
					idx += 2
					for {
						for pOff < pEnd && prefBuf[w][pOff] < boundPref {
							prevPref = prefBuf[w][pOff]
							pOff++
							idx++
						}
						if pOff < pEnd || idx >= len(runEntries) {
							break
						}
						pEnd = cowFillPrefixBuf(&prefBuf[w], runEntries, idx, skip)
						pOff = 0
					}
					outLen += copy(merged[outLen:], runEntries[startIdx:idx])
					lastKey = runEntries[idx-1].key
					lastPref = prevPref
					pos[w] = idx
					prefOff[w] = pOff
					prefEnd[w] = pEnd
					if idx >= len(runEntries) {
						p := p1
						w = -1
						var remPref uint64
						for p > 0 {
							loser := tree[p]
							if loser >= 0 {
								lPref := treePref[p]
								if w < 0 {
									tree[p] = -1
									w = loser
									remPref = lPref
								} else if lPref < remPref || (lPref == remPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
									tree[p] = w
									treePref[p] = remPref
									w = loser
									remPref = lPref
								}
							}
							p >>= 1
						}
						break
					}
					wPref = prefBuf[w][pOff]
					curPrefix[w] = wPref
					if lPref1 != wPref {
						nw, nwp := w, wPref
						nl, nlp := loser1, lPref1
						if lPref1 < wPref {
							nw, nwp = loser1, lPref1
							nl, nlp = w, wPref
						}
						tree[p1] = nl
						treePref[p1] = nlp
						w = nw
						wPref = nwp
					} else if cowMergeTieLoserBeats(entries[loser1][pos[loser1]].key, runEntries[idx].key, skip, loser1, w) {
						tree[p1] = w
						treePref[p1] = wPref
						w = loser1
						wPref = lPref1
					}
					if lPref2 != wPref {
						nw, nwp := w, wPref
						nl, nlp := loser2, lPref2
						if lPref2 < wPref {
							nw, nwp = loser2, lPref2
							nl, nlp = w, wPref
						}
						tree[p2] = nl
						treePref[p2] = nlp
						w = nw
						wPref = nwp
					} else if cowMergeTieLoserBeats(entries[loser2][pos[loser2]].key, entries[w][pos[w]].key, skip, loser2, w) {
						tree[p2] = w
						treePref[p2] = wPref
						w = loser2
						wPref = lPref2
					}
					if lPref3 != wPref {
						nw := w
						nl, nlp := loser3, lPref3
						if lPref3 < wPref {
							nw = loser3
							nl, nlp = w, wPref
						}
						tree[1] = nl
						treePref[1] = nlp
						w = nw
					} else if cowMergeTieLoserBeats(entries[loser3][pos[loser3]].key, entries[w][pos[w]].key, skip, loser3, w) {
						tree[1] = w
						treePref[1] = wPref
						w = loser3
					}
				}
			}
		}
	}
generalLoop:
	for w >= 0 {
		runEntries := entries[w]
		curIdx := pos[w]
		e := runEntries[curIdx]
		wPref := curPrefix[w]
		if !hasLast || wPref != lastPref || e.key != lastKey {
			merged[outLen] = e
			outLen++
			lastKey = e.key
			lastPref = wPref
			hasLast = true
		}
		idx := curIdx + 1
		pos[w] = idx
		p := (numRuns + w) >> 1
		pOff := prefOff[w] + 1
		if pOff < prefEnd[w] || idx < len(runEntries) {
			if pOff < prefEnd[w] {
				prefOff[w] = pOff
				wPref = prefBuf[w][pOff]
			} else {
				prefEnd[w] = cowFillPrefixBuf(&prefBuf[w], runEntries, idx, skip)
				prefOff[w] = 0
				pOff = 0
				wPref = prefBuf[w][0]
			}
			curPrefix[w] = wPref

			origW := w
			stillOrig := true
			hasBound := false
			var boundPref uint64
			for p > 0 {
				loser := tree[p]
				if loser >= 0 {
					lPref := treePref[p]
					if lPref < wPref || (lPref == wPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
						tree[p] = w
						treePref[p] = wPref
						w = loser
						wPref = lPref
						stillOrig = false
					} else if stillOrig {
						if !hasBound || lPref < boundPref {
							boundPref = lPref
							hasBound = true
						}
					}
				}
				p >>= 1
			}
			if stillOrig {
				if !hasBound {
					// Last remaining active run: copy entire tail in one memmove.
					outLen += copy(merged[outLen:], runEntries[idx:])
					break
				}
				pEnd := prefEnd[origW]
				if wPref < boundPref && pOff+1 < pEnd && prefBuf[origW][pOff+1] < boundPref {
					startIdx := idx
					prevPref := prefBuf[origW][pOff+1]
					pOff += 2
					idx += 2
					for {
						for pOff < pEnd && prefBuf[origW][pOff] < boundPref {
							prevPref = prefBuf[origW][pOff]
							pOff++
							idx++
						}
						if pOff < pEnd || idx >= len(runEntries) {
							break
						}
						pEnd = cowFillPrefixBuf(&prefBuf[origW], runEntries, idx, skip)
						pOff = 0
					}
					outLen += copy(merged[outLen:], runEntries[startIdx:idx])
					lastKey = runEntries[idx-1].key
					lastPref = prevPref
					pos[origW] = idx
					prefOff[origW] = pOff
					prefEnd[origW] = pEnd
					p = (numRuns + origW) >> 1
					if idx < len(runEntries) {
						wPref = prefBuf[origW][pOff]
						curPrefix[origW] = wPref
						for p > 0 {
							loser := tree[p]
							if loser >= 0 {
								lPref := treePref[p]
								if lPref < wPref || (lPref == wPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
									tree[p] = w
									treePref[p] = wPref
									w = loser
									wPref = lPref
								}
							}
							p >>= 1
						}
					} else {
						w = -1
						var remPref uint64
						for p > 0 {
							loser := tree[p]
							if loser >= 0 {
								lPref := treePref[p]
								if w < 0 {
									tree[p] = -1
									w = loser
									remPref = lPref
								} else if lPref < remPref || (lPref == remPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
									tree[p] = w
									treePref[p] = remPref
									w = loser
									remPref = lPref
								}
							}
							p >>= 1
						}
					}
				}
			}
		} else {
			w = -1
			var remPref uint64
			for p > 0 {
				loser := tree[p]
				if loser >= 0 {
					lPref := treePref[p]
					if w < 0 {
						tree[p] = -1
						w = loser
						remPref = lPref
					} else if lPref < remPref || (lPref == remPref && cowMergeTieLoserBeats(entries[loser][pos[loser]].key, entries[w][pos[w]].key, skip, loser, w)) {
						tree[p] = w
						treePref[p] = remPref
						w = loser
						remPref = lPref
					}
				}
				p >>= 1
			}
		}
	}
	return appendSuffixes()
}

// cowDeltaScanMergedWithBulk performs a zero-allocation k-way streaming merge
// across tree, bulk runs, L1, and L0 (precedence L0 > L1 > bulk[len-1] > ... >
// bulk[0] > tree).
func cowDeltaScanMergedWithBulk(
	tree *btree.Map[string, cowValue],
	l0 []cowDeltaEntry,
	l1 *cowDeltaL1,
	bulk *cowBulkRuns,
	iter func(COWRecord) bool,
) {
	di := 0
	ci, ei := 0, 0
	l1Valid := l1 != nil && len(l1.chunks) > 0
	const cowBulkScanMaxTree = 32 // next power of 2 >= cowBulkMaxRuns (24)
	var bulkIdx [cowBulkMaxRuns]int
	var bulkCurKey [cowBulkMaxRuns]string
	var lt [cowBulkScanMaxTree]int8
	numRuns := 0
	if bulk != nil {
		numRuns = len(bulk.runs)
	}
	treeSize := 0
	winner := int8(-1)
	stickyValid := false
	hasBound := false
	var bound string

	// Ascending precedence among bulk runs: smaller key wins; on equal key,
	// higher run index wins so the highest-precedence duplicate always surfaces
	// first and any lower-index duplicates immediately follow and are drained.
	bulkRunBeats := func(a, b int8) bool {
		if a < 0 {
			return false
		}
		if b < 0 {
			return true
		}
		ka := bulkCurKey[a]
		kb := bulkCurKey[b]
		return ka < kb || (ka == kb && a > b)
	}

	if numRuns == 1 {
		if len(bulk.runs[0].entries) > 0 {
			winner = 0
			bulkCurKey[0] = bulk.runs[0].entries[0].key
			stickyValid = true
		}
	} else if numRuns >= 2 && numRuns <= cowBulkScanMaxTree {
		treeSize = 1 << bits.Len(uint(numRuns-1))
		var winners [cowBulkScanMaxTree * 2]int8
		for i := 0; i < treeSize; i++ {
			if i < numRuns && len(bulk.runs[i].entries) > 0 {
				winners[treeSize+i] = int8(i)
				bulkCurKey[i] = bulk.runs[i].entries[0].key
			} else {
				winners[treeSize+i] = -1
			}
		}
		for node := treeSize - 1; node >= 1; node-- {
			left := winners[node*2]
			right := winners[node*2+1]
			if bulkRunBeats(left, right) {
				winners[node] = left
				lt[node] = right
			} else {
				winners[node] = right
				lt[node] = left
			}
		}
		winner = winners[1]
	}

	replayBulkWinner := func(r int8) {
		if numRuns == 1 {
			if bulkIdx[0] >= len(bulk.runs[0].entries) {
				winner = -1
				stickyValid = false
			} else {
				bulkCurKey[0] = bulk.runs[0].entries[bulkIdx[0]].key
				stickyValid = true
			}
			return
		}
		w := r
		if bulkIdx[r] >= len(bulk.runs[r].entries) {
			w = -1
		} else {
			bulkCurKey[r] = bulk.runs[r].entries[bulkIdx[r]].key
		}
		samePath := true
		newHasBound := false
		var newBound string
		for node := (treeSize + int(r)) >> 1; node >= 1; node >>= 1 {
			opp := lt[node]
			if opp >= 0 {
				if w < 0 || bulkRunBeats(opp, w) {
					lt[node] = w
					w = opp
					samePath = false
				} else if samePath {
					lk := bulkCurKey[opp]
					if !newHasBound || lk < newBound {
						newBound = lk
						newHasBound = true
					}
				}
			}
		}
		winner = w
		if samePath && w >= 0 {
			stickyValid = true
			hasBound = newHasBound
			bound = newBound
		} else {
			stickyValid = false
		}
	}

	stopped := false

	emitBufferBefore := func(limit string, hasLimit bool) (matchedLimit bool) {
		for {
			l0Ok := di < len(l0)
			if !l0Ok && !l1Valid && winner < 0 {
				return false
			}

			// Sticky winner fast path: runs with ZERO extra ancestor compares
			// whenever winner survived its replay path (samePath == true).
			if stickyValid && winner >= 0 {
				hasStop := hasBound
				stopBound := bound
				if hasLimit && (!hasStop || limit < stopBound) {
					stopBound = limit
					hasStop = true
				}
				if l1Valid {
					k1 := l1.chunks[ci].entries[ei].key
					if !hasStop || k1 < stopBound {
						stopBound = k1
						hasStop = true
					}
				}
				if l0Ok {
					k0 := l0[di].key
					if !hasStop || k0 < stopBound {
						stopBound = k0
						hasStop = true
					}
				}
				if !hasStop || bulkCurKey[winner] < stopBound {
					wRun := &bulk.runs[winner]
					wEntries := wRun.entries
					wi := bulkIdx[winner]
					wLen := len(wEntries)
					if wRun.rawInline {
						if hasStop {
							for wi < wLen {
								e := wEntries[wi]
								if e.key >= stopBound {
									break
								}
								if !iter(cowRawInlineRecord(e.key, e.value)) {
									stopped = true
									return false
								}
								wi++
							}
						} else {
							for wi < wLen {
								e := wEntries[wi]
								if !iter(cowRawInlineRecord(e.key, e.value)) {
									stopped = true
									return false
								}
								wi++
							}
						}
					} else if hasStop {
						for wi < wLen {
							e := wEntries[wi]
							if e.key >= stopBound {
								break
							}
							if !iter(e.value.record(e.key)) {
								stopped = true
								return false
							}
							wi++
						}
					} else {
						for wi < wLen {
							e := wEntries[wi]
							if !iter(e.value.record(e.key)) {
								stopped = true
								return false
							}
							wi++
						}
					}
					bulkIdx[winner] = wi
					replayBulkWinner(winner)
					continue
				}
			}

			// Slow path: resolve boundary/tie across winner, L1, L0, and limit
			// using ascending precedence bulk < L1 < L0.
			var bestKey string
			var bestVal cowValue
			bestRaw := false
			found := false
			useBulk, useL1, useL0 := false, false, false
			if winner >= 0 {
				e := bulk.runs[winner].entries[bulkIdx[winner]]
				bestKey, bestVal, bestRaw, found = e.key, e.value, bulk.runs[winner].rawInline, true
				useBulk = true
			}
			if l1Valid {
				e1 := l1.chunks[ci].entries[ei]
				if !found || e1.key < bestKey {
					bestKey, bestVal, bestRaw, found = e1.key, e1.value, false, true
					useBulk = false
					useL1 = true
				} else if e1.key == bestKey {
					bestVal, bestRaw = e1.value, false
					useL1 = true
				}
			}
			if l0Ok {
				e0 := l0[di]
				if !found || e0.key < bestKey {
					bestKey, bestVal, bestRaw, found = e0.key, e0.value, false, true
					useBulk = false
					useL1 = false
					useL0 = true
				} else if e0.key == bestKey {
					bestVal, bestRaw = e0.value, false
					useL0 = true
				}
			}

			if hasLimit && bestKey > limit {
				return false
			}
			var rec COWRecord
			if bestRaw {
				rec = cowRawInlineRecord(bestKey, bestVal)
			} else {
				rec = bestVal.record(bestKey)
			}
			if !iter(rec) {
				stopped = true
				return false
			}
			if useL0 {
				di++
			}
			if useL1 {
				ci, ei, l1Valid = l1.nextPos(ci, ei)
			}
			if useBulk {
				for winner >= 0 && bulkCurKey[winner] == bestKey {
					bulkIdx[winner]++
					replayBulkWinner(winner)
				}
			}
			if hasLimit && bestKey == limit {
				return true
			}
		}
	}

	tree.Scan(func(key string, value cowValue) bool {
		shadowed := emitBufferBefore(key, true)
		if stopped {
			return false
		}
		if shadowed {
			return true
		}
		if !iter(value.record(key)) {
			stopped = true
			return false
		}
		return true
	})
	if stopped {
		return
	}
	emitBufferBefore("", false)
}

// --- Work-charged resumable traversal state for bulk sorted runs ---
// Allocated and budget-admitted in COWRoot.NewTraversal only when r.bulk != nil,
// keeping sizeof(cowDeltaTraversal) < 256B.
type cowBulkTraversal struct {
	runs       *cowBulkRuns
	idx        [cowBulkMaxRuns]int
	validMask  uint32
	winMask    uint32
	seekMask   uint32
	skipMask   uint32
	cmpMask    uint32
	cmpWinMask uint32
	winRun     int8
	curRun     int8
	cmpWinRun  int8
}

func (bt *cowBulkTraversal) allMask() uint32 {
	if bt == nil || bt.runs == nil || len(bt.runs.runs) == 0 {
		return 0
	}
	return (uint32(1) << uint(len(bt.runs.runs))) - 1
}

func (bt *cowBulkTraversal) currentEntry() cowDeltaEntry {
	r := bt.winRun
	return bt.runs.runs[r].entries[bt.idx[r]]
}

func (bt *cowBulkTraversal) currentRecord() COWRecord {
	r := bt.winRun
	run := &bt.runs.runs[r]
	e := run.entries[bt.idx[r]]
	if run.rawInline {
		return cowRawInlineRecord(e.key, e.value)
	}
	return e.value.record(e.key)
}

func (bt *cowBulkTraversal) positionFirst() {
	if bt == nil || bt.runs == nil {
		return
	}
	n := len(bt.runs.runs)
	bt.validMask = 0
	for r := 0; r < n; r++ {
		if len(bt.runs.runs[r].entries) > 0 {
			bt.idx[r] = 0
			bt.validMask |= uint32(1) << uint(r)
		}
	}
	bt.winRun = -1
	bt.winMask = 0
}

func (bt *cowBulkTraversal) positionLast() {
	if bt == nil || bt.runs == nil {
		return
	}
	n := len(bt.runs.runs)
	bt.validMask = 0
	for r := 0; r < n; r++ {
		if l := len(bt.runs.runs[r].entries); l > 0 {
			bt.idx[r] = l - 1
			bt.validMask |= uint32(1) << uint(r)
		}
	}
	bt.winRun = -1
	bt.winMask = 0
}

func (bt *cowBulkTraversal) stepRunForward(r int) {
	bit := uint32(1) << uint(r)
	if bt.validMask&bit == 0 {
		return
	}
	bt.idx[r]++
	if bt.idx[r] >= len(bt.runs.runs[r].entries) {
		bt.validMask &^= bit
	}
}

func (bt *cowBulkTraversal) stepRunBackward(r int) {
	bit := uint32(1) << uint(r)
	if bt.validMask&bit == 0 {
		return
	}
	bt.idx[r]--
	if bt.idx[r] < 0 {
		bt.validMask &^= bit
	}
}

func (bt *cowBulkTraversal) stepWinForward() {
	for m := bt.winMask; m != 0; {
		r := bits.TrailingZeros32(m)
		m &^= uint32(1) << uint(r)
		bt.stepRunForward(r)
	}
}

func (bt *cowBulkTraversal) stepWinBackward() {
	for m := bt.winMask; m != 0; {
		r := bits.TrailingZeros32(m)
		m &^= uint32(1) << uint(r)
		bt.stepRunBackward(r)
	}
}
