// Package txnhistory owns the engine's bounded mutation FIFO and its derived
// latest-key index. Callers serialize prepare/validation/install with publication.
package txnhistory

import (
	"encoding/binary"
	"errors"
	"hash/maphash"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"treedb.dev/engine/batch"
	"unsafe"
)

var ErrTooOld = errors.New("treedb: transaction conflict history expired")

type Lease interface{ Close() }
type Admit func(uint64, uint64, uint64, uint64, uint64) (Lease, error)
type Range struct{ Start, End []byte }
type barrierReason uint8

const (
	barrierLogicalReplacement barrierReason = iota + 1
	barrierEffectCapacity
	barrierByteCapacity

	bulkPointChunkThreshold       = 64
	bulkIndexSlot           int32 = -2
	bulkExternalSlot        int32 = -3

	latestHomeBits      = 19
	latestHomeMask      = (1 << latestHomeBits) - 1
	latestSlotBits      = 18
	latestSlotMask      = (1 << latestSlotBits) - 1
	latestSlotShift     = 19
	latestTagBits       = 12
	latestTagMask       = (1 << latestTagBits) - 1
	latestTagShift      = 37
	latestNSBits        = 15
	latestNSMask        = (1 << latestNSBits) - 1
	latestNSShift       = 49
	latestTagHomeNSMask = uint64(latestHomeMask) | (uint64(latestTagMask) << latestTagShift) | (uint64(latestNSMask) << latestNSShift)
	maxRingCapacity     = 1 << latestSlotBits // 262144 (4x MaxJournalCapacity)
	batchEvictMinRing   = 256
	batchEvictMax       = 64
	minFreeNSIDs        = 64
)

type bulkNSRange struct {
	ns     Namespace
	start  int32
	end    int32
	minOff uint32
	minLen uint32
	maxOff uint32
	maxLen uint32
}

type bulkPointChunk struct {
	seq          uint64
	startSlot    int32
	pointsCount  int32
	nsKindMask   uint8
	numNSRanges  uint8
	singleNS     bool
	compactArena bool
	arenaBucket  int8
	ns           Namespace
	nsRanges     [4]bulkNSRange
	arena        []byte
	pooledArena  *[]byte
	external     []effect
	prebuilt     *PrebuiltEffects
}

func (ch *bulkPointChunk) arenaKey(off, kl uint32) string {
	if kl == 0 {
		return ""
	}
	return unsafe.String(&ch.arena[off], kl)
}

func (ch *bulkPointChunk) compactKeyAt(rec *mutation) string {
	kl := binary.LittleEndian.Uint32(rec.inlineKey[4:8])
	if kl == 0 {
		return ""
	}
	off := binary.LittleEndian.Uint32(rec.inlineKey[0:4])
	return unsafe.String(&ch.arena[off], kl)
}

func bulkChunkCapacity(n int) int {
	if n < bulkPointChunkThreshold {
		return 0
	}
	return n / bulkPointChunkThreshold
}

// BarrierStats distinguishes accepted conservative fallbacks from real point
// overlap. Canceled preparation never advances these publication counters.
type BarrierStats struct {
	LogicalReplacement, EffectCapacity, ByteCapacity, Conflicts uint64
	Active                                                      bool
}
type effect struct {
	namespace                        Namespace
	key, end                         string
	rangeEffect, barrier, endBounded bool
	barrierReason                    barrierReason
}
type mutation struct {
	effect
	seq          uint64
	chunkEnd     int
	releaseBytes uint64
	lease        Lease
	indexSlot    int32 // -1 when not indexed or superseded
	bulkSlot     int32 // valid when indexSlot == bulkExternalSlot || indexSlot == bulkIndexSlot
	// Short singleton keys belong to their original FIFO slot. The slot is
	// not reused until its record and any matching latest-index alias retire.
	inlineKey [32]byte
}
type latest struct {
	key  string
	seq  uint64
	meta uint64 // [0..18]: home, [19..36]: recordSlot, [37..48]: hashTag (12 bits), [49..63]: nsID (15 bits)
}

func packLatestTagHomeNS(home uint32, fullHash uint64, nsID uint16) uint64 {
	tag := (fullHash >> 52) & latestTagMask
	return uint64(home&latestHomeMask) | (tag << latestTagShift) | (uint64(nsID&latestNSMask) << latestNSShift)
}

func packLatestMeta(tagHomeNS uint64, recordSlot int32) uint64 {
	return tagHomeNS | (uint64(uint32(recordSlot)&latestSlotMask) << latestSlotShift)
}

func (l latest) home() uint32      { return uint32(l.meta & latestHomeMask) }
func (l latest) recordSlot() int32 { return int32((l.meta >> latestSlotShift) & latestSlotMask) }
func (l latest) nsID() uint16      { return uint16(l.meta >> latestNSShift) }

type nsEntry struct {
	ns   Namespace
	hash uint64
}

// Prepared is a by-value capability for one serialized preaccept reservation.
// Copies become inert after Install/Cancel, including after later preparations.
// Its nonce is ownership identity, never a logical transaction/commit clock.
type Prepared struct {
	history *History
	token   uint64
}

func (p Prepared) Valid() bool {
	return p.history != nil && p.token != 0 && p.history.pending.token == p.token
}
func (p Prepared) Cancel() {
	if p.Valid() {
		p.history.clearPending(true)
	}
}

type preparation struct {
	effects         []effect
	prebuilt        *PrebuiltEffects
	arena           []byte
	pooledArena     *[]byte
	arenaBucket     int8
	bytes           uint64
	lease           Lease
	token           uint64
	inline          bool
	borrowed        bool
	allPoints       bool
	pointNSKindMask uint8
	pointSingleNS   bool
	pointFirstNS    Namespace
	// One private singleton staging buffer preserves accepted slot/index bytes
	// until Install. It belongs to the already admitted History allocation.
	inlineKey [32]byte
}

// PrebuiltEffects holds an immutable, sorted, deduplicated native effect set
// whose key arena was allocated and populated off-lock before acquiring writer
// exclusion. It is safe to reuse across conflict retries.
const (
	prebuiltEffectsPoolMinCap = 64
	prebuiltEffectsPoolMaxCap = 65536
	prebuiltEffectsPoolCount  = 11 // 64, 128, 256, ..., 65536

	prebuiltPointsPoolMinCap = 64
	prebuiltPointsPoolMaxCap = 131072
	prebuiltPointsPoolCount  = 12 // 64, 128, 256, ..., 131072

	prebuiltArenaPoolMinCap = 4096
	prebuiltArenaPoolMaxCap = 4 << 20 // 4 MiB
	prebuiltArenaPoolCount  = 21      // 4K, 6K, 8K, 12K, ..., 3M, 4M
)

var (
	prebuiltEffectsSlicePools [prebuiltEffectsPoolCount]sync.Pool
	prebuiltPointsSlicePools  [prebuiltPointsPoolCount]sync.Pool
	prebuiltArenaPools        [prebuiltArenaPoolCount]sync.Pool
)

// prebuiltPoint is a compact, pointer-free representation of a PointEffect
// whose key bytes live in PrebuiltEffects.arena and whose namespace lives in
// PrebuiltEffects.nsRanges[nsIdx]. Keeping bulk point slices pointer-free
// eliminates GC scanning, write barriers, and clear() work on pool reuse.
type prebuiltPoint struct {
	nsIdx  uint32
	keyOff uint32
	keyLen uint32
}

type prebuiltNSRange struct {
	ns    Namespace
	start uint32
	end   uint32
}

func prebuiltEffectsPoolBucket(n int) (bucket int, capSize int, ok bool) {
	if n <= 0 || n > prebuiltEffectsPoolMaxCap {
		return -1, n, false
	}
	capSize = prebuiltEffectsPoolMinCap
	for bucket = 0; bucket < prebuiltEffectsPoolCount; bucket++ {
		if n <= capSize {
			return bucket, capSize, true
		}
		capSize <<= 1
	}
	return -1, n, false
}

func prebuiltPointsPoolBucket(n int) (bucket int, capSize int, ok bool) {
	if n <= 0 || n > prebuiltPointsPoolMaxCap {
		return -1, n, false
	}
	capSize = prebuiltPointsPoolMinCap
	for bucket = 0; bucket < prebuiltPointsPoolCount; bucket++ {
		if n <= capSize {
			return bucket, capSize, true
		}
		capSize <<= 1
	}
	return -1, n, false
}

func prebuiltArenaPoolBucket(n uint64) (bucket int, capSize int, ok bool) {
	if n == 0 || n > prebuiltArenaPoolMaxCap {
		return -1, int(n), false
	}
	base := uint64(prebuiltArenaPoolMinCap)
	for k := 0; k <= 10; k++ {
		if n <= base {
			return 2 * k, int(base), true
		}
		if k < 10 {
			half := base + (base >> 1)
			if n <= half {
				return 2*k + 1, int(half), true
			}
		}
		base <<= 1
	}
	return -1, int(n), false
}

//go:noinline
func prebuiltCopyKeyBytesSlow(dst, src []byte) {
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

func prebuiltCopyKeyBytes(arena []byte, off int, src []byte) {
	kl := len(src)
	dst := arena[off : off+kl]
	if kl >= 16 && kl <= 32 {
		dp := unsafe.Pointer(unsafe.SliceData(dst))
		sp := unsafe.Pointer(unsafe.SliceData(src))
		*(*[16]byte)(dp) = *(*[16]byte)(sp)
		*(*[16]byte)(unsafe.Add(dp, kl-16)) = *(*[16]byte)(unsafe.Add(sp, kl-16))
		return
	}
	if kl >= 8 && kl < 16 {
		dp := unsafe.Pointer(unsafe.SliceData(dst))
		sp := unsafe.Pointer(unsafe.SliceData(src))
		*(*[8]byte)(dp) = *(*[8]byte)(sp)
		*(*[8]byte)(unsafe.Add(dp, kl-8)) = *(*[8]byte)(unsafe.Add(sp, kl-8))
		return
	}
	prebuiltCopyKeyBytesSlow(dst, src)
}

//go:noinline
func prebuiltBytesPrefix8Slow(b []byte) uint64 {
	var v uint64
	for i, c := range b {
		v |= uint64(c) << uint(56-i*8)
	}
	return v
}

func prebuiltBytesPrefix8(b []byte) uint64 {
	if len(b) >= 8 {
		return binary.BigEndian.Uint64(b)
	}
	return prebuiltBytesPrefix8Slow(b)
}

type PrebuiltEffects struct {
	effects         []effect
	pooled          *[]effect
	poolBucket      int
	compactPoints   []prebuiltPoint
	pooledPoints    *[]prebuiltPoint
	pointsBucket    int
	arena           []byte
	pooledArena     *[]byte
	arenaBucket     int
	arenaLeaked     atomic.Bool
	nsRanges        []prebuiltNSRange
	namespaces      []Namespace
	rawCount        int
	pointCount      int
	pointNSKindMask uint8
	pointSingleNS   bool
	pointFirstNS    Namespace
	keyBytes        uint64
	arenaBytes      uint64
	effBytes        uint64
	nsBytes         uint64
	wrapBytes       uint64
	hdrBytes        uint64
	charge          uint64
	rawCharge       uint64
	refs            atomic.Int32
	callerReleased  atomic.Bool
}

func (p *PrebuiltEffects) effectCount() int {
	if p == nil {
		return 0
	}
	if p.compactPoints != nil {
		return len(p.compactPoints)
	}
	return len(p.effects)
}

func (p *PrebuiltEffects) keyAt(pt prebuiltPoint) string {
	if pt.keyLen == 0 {
		return ""
	}
	return unsafe.String(&p.arena[pt.keyOff], pt.keyLen)
}

func (p *PrebuiltEffects) effectAt(i int) effect {
	if p.compactPoints != nil {
		pt := p.compactPoints[i]
		return effect{
			namespace: p.nsRanges[pt.nsIdx].ns,
			key:       p.keyAt(pt),
		}
	}
	return p.effects[i]
}

func (p *PrebuiltEffects) findNSRange(ns Namespace) (prebuiltNSRange, bool) {
	ranges := p.nsRanges
	lo, hi := 0, len(ranges)
	for lo < hi {
		mid := lo + (hi-lo)/2
		c := compareNamespace(ranges[mid].ns, ns)
		if c < 0 {
			lo = mid + 1
		} else if c > 0 {
			hi = mid
		} else {
			return ranges[mid], true
		}
	}
	return prebuiltNSRange{}, false
}

// Release relinquishes the caller's ownership of the PrebuiltEffects. When no
// History chunk retains a reference, pooled slice/arena backings are returned
// to their size-classed pools. Key strings copied into non-bulk History records
// mark arenaLeaked so the immutable arena stays alive for GC.
func (p *PrebuiltEffects) Release() {
	if p == nil || !p.callerReleased.CompareAndSwap(false, true) {
		return
	}
	p.releaseRef(true)
}

func (p *PrebuiltEffects) retainRef() {
	if p != nil {
		p.refs.Add(1)
	}
}

func (p *PrebuiltEffects) releaseRef(clearOnPool bool) {
	if p == nil || p.refs.Add(-1) != 0 {
		return
	}
	if pp := p.pooledPoints; pp != nil {
		bucket := p.pointsBucket
		p.pooledPoints = nil
		p.compactPoints = nil
		s := *pp
		if bucket >= 0 && bucket < len(prebuiltPointsSlicePools) && cap(s) == (prebuiltPointsPoolMinCap<<bucket) {
			*pp = s[:0]
			prebuiltPointsSlicePools[bucket].Put(pp)
		}
	} else {
		p.compactPoints = nil
	}
	if ap := p.pooledArena; ap != nil {
		bucket := p.arenaBucket
		p.pooledArena = nil
		p.arena = nil
		if !p.arenaLeaked.Load() {
			if bucket >= 0 && bucket < len(prebuiltArenaPools) {
				*ap = (*ap)[:0]
				prebuiltArenaPools[bucket].Put(ap)
			}
		}
	} else {
		p.arena = nil
	}
	sp := p.pooled
	bucket := p.poolBucket
	p.pooled = nil
	p.effects = nil
	if sp == nil {
		return
	}
	s := *sp
	if bucket >= 0 && bucket < len(prebuiltEffectsSlicePools) && cap(s) == (prebuiltEffectsPoolMinCap<<bucket) {
		if clearOnPool {
			clear(s)
			*sp = s[:0]
		}
		prebuiltEffectsSlicePools[bucket].Put(sp)
	}
}

// PreparationAllocationSizes reports the concrete external backing sizes that
// PreparePrebuiltEffects will admit for a History with the given ring capacity
// and byte limit, in O(1) time without rescanning the source Effect slice.
func (p *PrebuiltEffects) PreparationAllocationSizes(capacity int, maxBytes uint64) [5]uint64 {
	if p == nil || p.effectCount() == 0 {
		return [5]uint64{}
	}
	if p.rawCount > capacity || p.keyBytes > maxBytes/2 || p.rawCharge > maxBytes {
		return [5]uint64{}
	}
	if p.pointCount >= bulkPointChunkThreshold {
		return [5]uint64{p.arenaBytes, p.effBytes, p.nsBytes, p.wrapBytes, p.hdrBytes}
	}
	if p.arenaBytes == 0 {
		return [5]uint64{}
	}
	return [5]uint64{0, 0, p.arenaBytes, 0, 0}
}

// MeasurePrebuiltEffects returns the per-allocation backing sizes required to
// build a PrebuiltEffects for native (key arena, full-capacity effect/point slice,
// namespace slice, pooled slice wrapper, and PrebuiltEffects header) so callers
// can round and admit each allocation separately.
func MeasurePrebuiltEffects(native []Effect) ([5]uint64, bool) {
	if len(native) == 0 {
		return [5]uint64{}, false
	}
	var keyBytes uint64
	var uniqueNS [40]Namespace
	var lastNS Namespace
	nsCount := 0
	var extraNS []Namespace
	allPoints := true
	nsMonotone := true
	for i := range native {
		e := &native[i]
		kind := e.Kind
		if kind == PointEffect {
			kl := uint64(len(e.Key))
			if kl > ^uint64(0)-keyBytes {
				return [5]uint64{}, false
			}
			keyBytes += kl
		} else {
			if kind < PointEffect || kind > CapacityBarrierEffect {
				return [5]uint64{}, false
			}
			allPoints = false
			if kind == RangeEffect {
				kl := uint64(len(e.Key))
				if kl > ^uint64(0)-keyBytes {
					return [5]uint64{}, false
				}
				keyBytes += kl
				el := uint64(len(e.End))
				if el > ^uint64(0)-keyBytes {
					return [5]uint64{}, false
				}
				keyBytes += el
			}
		}
		if nsCount == 0 || e.Namespace != lastNS {
			ns := e.Namespace
			if nsCount > 0 && nsMonotone {
				if compareNamespace(lastNS, ns) < 0 {
					lastNS = ns
					if nsCount < len(uniqueNS) {
						uniqueNS[nsCount] = ns
					} else {
						extraNS = append(extraNS, ns)
					}
					nsCount++
					continue
				}
				nsMonotone = false
			}
			lastNS = ns
			seen := false
			limit := nsCount
			if limit > len(uniqueNS) {
				limit = len(uniqueNS)
			}
			for j := 0; j < limit; j++ {
				if uniqueNS[j] == ns {
					seen = true
					break
				}
			}
			if !seen {
				for _, existing := range extraNS {
					if existing == ns {
						seen = true
						break
					}
				}
			}
			if !seen {
				if nsCount < len(uniqueNS) {
					uniqueNS[nsCount] = ns
				} else {
					extraNS = append(extraNS, ns)
				}
				nsCount++
			}
		}
	}
	hdrBytes := uint64(unsafe.Sizeof(PrebuiltEffects{}))
	useCompact := allPoints && len(native) >= bulkPointChunkThreshold && keyBytes <= uint64(^uint32(0)) && uint64(nsCount) <= uint64(^uint32(0))
	if useCompact {
		arenaBytes := keyBytes
		var wrapBytes uint64
		if _, arenaCap, useArenaPool := prebuiltArenaPoolBucket(keyBytes); useArenaPool {
			arenaBytes = uint64(arenaCap)
			wrapBytes += uint64(unsafe.Sizeof([]byte{}))
		}
		_, ptsCap, usePtsPool := prebuiltPointsPoolBucket(len(native))
		ptSize := uint64(unsafe.Sizeof(prebuiltPoint{}))
		if uint64(ptsCap) > ^uint64(0)/ptSize {
			return [5]uint64{}, false
		}
		effBytes := uint64(ptsCap) * ptSize
		if usePtsPool {
			wrapBytes += uint64(unsafe.Sizeof([]prebuiltPoint{}))
		}
		nsRangeSize := uint64(unsafe.Sizeof(prebuiltNSRange{}))
		if uint64(nsCount) > ^uint64(0)/nsRangeSize {
			return [5]uint64{}, false
		}
		nsBytes := uint64(nsCount) * nsRangeSize
		return [5]uint64{arenaBytes, effBytes, nsBytes, wrapBytes, hdrBytes}, true
	}
	_, allocCap, usePool := prebuiltEffectsPoolBucket(len(native))
	effSize := uint64(unsafe.Sizeof(effect{}))
	if uint64(allocCap) > ^uint64(0)/effSize {
		return [5]uint64{}, false
	}
	effBytes := uint64(allocCap) * effSize
	nsSize := uint64(unsafe.Sizeof(Namespace{}))
	if uint64(nsCount) > ^uint64(0)/nsSize {
		return [5]uint64{}, false
	}
	nsBytes := uint64(nsCount) * nsSize
	var wrapBytes uint64
	if usePool {
		wrapBytes = uint64(unsafe.Sizeof([]effect{}))
	}
	return [5]uint64{keyBytes, effBytes, nsBytes, wrapBytes, hdrBytes}, true
}

func sortAndDedupCompactBucket(pts []prebuiltPoint, arena []byte) []prebuiltPoint {
	if len(pts) <= 1 {
		return pts
	}
	keyOf := func(pt prebuiltPoint) string {
		if pt.keyLen == 0 {
			return ""
		}
		return unsafe.String(&arena[pt.keyOff], pt.keyLen)
	}
	slices.SortFunc(pts, func(a, b prebuiltPoint) int {
		return strings.Compare(keyOf(a), keyOf(b))
	})
	out := 1
	prevKey := keyOf(pts[0])
	for i := 1; i < len(pts); i++ {
		k := keyOf(pts[i])
		if k != prevKey {
			pts[out] = pts[i]
			out++
			prevKey = k
		}
	}
	return pts[:out]
}

// BuildPrebuiltEffects validates, copies into a single contiguous key arena,
// and canonically orders/deduplicates native effects off-lock.
func BuildPrebuiltEffects(native []Effect) (*PrebuiltEffects, error) {
	if len(native) == 0 {
		return nil, nil
	}
	var keyBytes uint64
	// Collect unique namespaces and per-namespace counts into stack scratch
	// first to avoid heap allocations for typical <=40 namespace batches.
	var uniqueNS [40]Namespace
	var uniqueCounts [40]uint32
	var lastNS Namespace
	lastUniqueIdx := -1
	nsCount := 0
	var extraNS []Namespace
	var extraCounts []uint32
	allPoints := true
	nsMonotone := true
	for i := range native {
		e := &native[i]
		kind := e.Kind
		if kind == PointEffect {
			kl := uint64(len(e.Key))
			if kl > ^uint64(0)-keyBytes {
				return nil, ErrEffectCapacity
			}
			keyBytes += kl
		} else {
			if kind < PointEffect || kind > CapacityBarrierEffect {
				return nil, ErrInvalidEffect
			}
			allPoints = false
			if kind == RangeEffect {
				kl := uint64(len(e.Key))
				if kl > ^uint64(0)-keyBytes {
					return nil, ErrEffectCapacity
				}
				keyBytes += kl
				el := uint64(len(e.End))
				if el > ^uint64(0)-keyBytes {
					return nil, ErrEffectCapacity
				}
				keyBytes += el
			}
		}
		if lastUniqueIdx >= 0 && e.Namespace == lastNS {
			if lastUniqueIdx < len(uniqueCounts) {
				uniqueCounts[lastUniqueIdx]++
			} else {
				extraCounts[lastUniqueIdx-len(uniqueCounts)]++
			}
			continue
		}
		ns := e.Namespace
		if nsCount > 0 && nsMonotone {
			if compareNamespace(lastNS, ns) < 0 {
				idx := nsCount
				if idx < len(uniqueNS) {
					uniqueNS[idx] = ns
					uniqueCounts[idx] = 1
				} else {
					extraNS = append(extraNS, ns)
					extraCounts = append(extraCounts, 1)
				}
				nsCount++
				lastNS = ns
				lastUniqueIdx = idx
				continue
			}
			nsMonotone = false
		}
		lastNS = ns
		foundIdx := -1
		limit := nsCount
		if limit > len(uniqueNS) {
			limit = len(uniqueNS)
		}
		for j := 0; j < limit; j++ {
			if uniqueNS[j] == ns {
				foundIdx = j
				break
			}
		}
		if foundIdx < 0 {
			for j, existing := range extraNS {
				if existing == ns {
					foundIdx = len(uniqueNS) + j
					break
				}
			}
		}
		if foundIdx >= 0 {
			if foundIdx < len(uniqueCounts) {
				uniqueCounts[foundIdx]++
			} else {
				extraCounts[foundIdx-len(uniqueCounts)]++
			}
			lastUniqueIdx = foundIdx
		} else {
			idx := nsCount
			if idx < len(uniqueNS) {
				uniqueNS[idx] = ns
				uniqueCounts[idx] = 1
			} else {
				extraNS = append(extraNS, ns)
				extraCounts = append(extraCounts, 1)
			}
			nsCount++
			lastUniqueIdx = idx
		}
	}
	rawCount := len(native)
	effSize := uint64(unsafe.Sizeof(effect{}))
	if uint64(rawCount) > (^uint64(0)-256)/effSize {
		return nil, ErrEffectCapacity
	}
	rawEffBytes := uint64(rawCount) * effSize
	if keyBytes > ^uint64(0)-rawEffBytes-256 {
		return nil, ErrEffectCapacity
	}
	rawCharge := rawEffBytes + keyBytes + 256

	useCompact := allPoints && rawCount >= bulkPointChunkThreshold && keyBytes <= uint64(^uint32(0)) && uint64(nsCount) <= uint64(^uint32(0))
	if useCompact {
		var arena []byte
		var pooledArena *[]byte
		arenaBucket, arenaCap, useArenaPool := prebuiltArenaPoolBucket(keyBytes)
		arenaBytes := keyBytes
		var wrapBytes uint64
		if keyBytes > 0 {
			if useArenaPool {
				arenaBytes = uint64(arenaCap)
				wrapBytes += uint64(unsafe.Sizeof([]byte{}))
				if v := prebuiltArenaPools[arenaBucket].Get(); v != nil {
					pooledArena = v.(*[]byte)
					if cap(*pooledArena) == arenaCap {
						arena = (*pooledArena)[:keyBytes]
					} else {
						arena = make([]byte, keyBytes, arenaCap)
						*pooledArena = arena
					}
				} else {
					arena = make([]byte, keyBytes, arenaCap)
					pooledArena = &arena
				}
			} else {
				arena = make([]byte, keyBytes)
			}
		}

		var points []prebuiltPoint
		var pooledPoints *[]prebuiltPoint
		ptsBucket, ptsCap, usePtsPool := prebuiltPointsPoolBucket(rawCount)
		if usePtsPool {
			wrapBytes += uint64(unsafe.Sizeof([]prebuiltPoint{}))
			if v := prebuiltPointsSlicePools[ptsBucket].Get(); v != nil {
				pooledPoints = v.(*[]prebuiltPoint)
				if cap(*pooledPoints) == ptsCap {
					points = (*pooledPoints)[:rawCount]
				} else {
					points = make([]prebuiltPoint, rawCount, ptsCap)
					*pooledPoints = points
				}
			} else {
				points = make([]prebuiltPoint, rawCount, ptsCap)
				pooledPoints = &points
			}
		} else {
			points = make([]prebuiltPoint, rawCount)
		}

		nsRanges := make([]prebuiltNSRange, nsCount)
		for i := 0; i < nsCount; i++ {
			if i < len(uniqueNS) {
				nsRanges[i].ns = uniqueNS[i]
				nsRanges[i].end = uniqueCounts[i] // temporarily store count in .end
			} else {
				nsRanges[i].ns = extraNS[i-len(uniqueNS)]
				nsRanges[i].end = extraCounts[i-len(uniqueNS)]
			}
		}

		off := 0
		var pointCount int
		if nsMonotone {
			// Common bulk-insert path: namespaces are grouped and strictly
			// ascending. Process each namespace span directly without reloading
			// e.Namespace in the inner loop.
			inStart := 0
			outOff := 0
			for nsIdx := 0; nsIdx < nsCount; nsIdx++ {
				cnt := int(nsRanges[nsIdx].end)
				span := native[inStart : inStart+cnt]
				dst := points[outOff : outOff+cnt]
				nsIdxU32 := uint32(nsIdx)
				strictSorted := true
				var prevPref uint64
				var prevOff, prevLen uint32
				for j := range span {
					k := span[j].Key
					kl := len(k)
					kOff := uint32(off)
					var curPref uint64
					if kl != 0 {
						prebuiltCopyKeyBytes(arena, off, k)
						curPref = prebuiltBytesPrefix8(k)
						off += kl
					}
					dst[j] = prebuiltPoint{
						nsIdx:  nsIdxU32,
						keyOff: kOff,
						keyLen: uint32(kl),
					}
					if strictSorted && j > 0 {
						if curPref <= prevPref {
							if curPref < prevPref {
								strictSorted = false
							} else {
								var prevStr, curStr string
								if prevLen != 0 {
									prevStr = unsafe.String(&arena[prevOff], prevLen)
								}
								if kl != 0 {
									curStr = unsafe.String(&arena[kOff], kl)
								}
								if prevStr >= curStr {
									strictSorted = false
								}
							}
						}
					}
					prevPref = curPref
					prevOff = kOff
					prevLen = uint32(kl)
				}
				actual := cnt
				if !strictSorted {
					deduped := sortAndDedupCompactBucket(dst, arena)
					actual = len(deduped)
				}
				nsRanges[nsIdx].start = uint32(outOff)
				nsRanges[nsIdx].end = uint32(outOff + actual)
				outOff += actual
				inStart += cnt
			}
			pointCount = outOff
			points = points[:pointCount]
		} else {
			// Out-of-order or interleaved namespaces: sort the tiny nsRanges
			// table, scatter points directly into their sorted namespace
			// buckets in O(N), and sort only buckets that are not already
			// strictly sorted.
			slices.SortFunc(nsRanges, func(a, b prebuiltNSRange) int {
				return compareNamespace(a.ns, b.ns)
			})
			var writePosInline [40]uint32
			var bucketSortedInline [40]bool
			var prevPrefInline [40]uint64
			var prevOffInline [40]uint32
			var prevLenInline [40]uint32
			var writePos []uint32
			var bucketSorted []bool
			var prevPref []uint64
			var prevOff []uint32
			var prevLen []uint32
			if nsCount <= len(writePosInline) {
				writePos = writePosInline[:nsCount]
				bucketSorted = bucketSortedInline[:nsCount]
				prevPref = prevPrefInline[:nsCount]
				prevOff = prevOffInline[:nsCount]
				prevLen = prevLenInline[:nsCount]
			} else {
				writePos = make([]uint32, nsCount)
				bucketSorted = make([]bool, nsCount)
				prevPref = make([]uint64, nsCount)
				prevOff = make([]uint32, nsCount)
				prevLen = make([]uint32, nsCount)
			}
			var cursor uint32
			for i := 0; i < nsCount; i++ {
				cnt := nsRanges[i].end
				nsRanges[i].start = cursor
				nsRanges[i].end = cursor + cnt
				writePos[i] = cursor
				bucketSorted[i] = true
				cursor += cnt
			}
			findSortedNS := func(ns Namespace) uint32 {
				lo, hi := 0, nsCount
				for lo < hi {
					mid := lo + (hi-lo)/2
					c := compareNamespace(nsRanges[mid].ns, ns)
					if c < 0 {
						lo = mid + 1
					} else if c > 0 {
						hi = mid
					} else {
						return uint32(mid)
					}
				}
				return 0
			}
			var cachedNS Namespace
			var cachedNSIdx uint32
			hasCached := false
			for i := range native {
				e := &native[i]
				var nsIdx uint32
				if hasCached && e.Namespace == cachedNS {
					nsIdx = cachedNSIdx
				} else {
					cachedNS = e.Namespace
					cachedNSIdx = findSortedNS(cachedNS)
					hasCached = true
					nsIdx = cachedNSIdx
				}
				k := e.Key
				kl := len(k)
				kOff := uint32(off)
				var curPref uint64
				if kl != 0 {
					prebuiltCopyKeyBytes(arena, off, k)
					curPref = prebuiltBytesPrefix8(k)
					off += kl
				}
				pos := writePos[nsIdx]
				points[pos] = prebuiltPoint{
					nsIdx:  nsIdx,
					keyOff: kOff,
					keyLen: uint32(kl),
				}
				if bucketSorted[nsIdx] && pos > nsRanges[nsIdx].start {
					pPref := prevPref[nsIdx]
					if curPref <= pPref {
						if curPref < pPref {
							bucketSorted[nsIdx] = false
						} else {
							var prevStr, curStr string
							if prevLen[nsIdx] != 0 {
								prevStr = unsafe.String(&arena[prevOff[nsIdx]], prevLen[nsIdx])
							}
							if kl != 0 {
								curStr = unsafe.String(&arena[kOff], kl)
							}
							if prevStr >= curStr {
								bucketSorted[nsIdx] = false
							}
						}
					}
				}
				prevPref[nsIdx] = curPref
				prevOff[nsIdx] = kOff
				prevLen[nsIdx] = uint32(kl)
				writePos[nsIdx] = pos + 1
			}
			outOff := 0
			for b := 0; b < nsCount; b++ {
				s := int(nsRanges[b].start)
				e := int(nsRanges[b].end)
				bucket := points[s:e]
				if !bucketSorted[b] {
					bucket = sortAndDedupCompactBucket(bucket, arena)
				}
				if outOff != s {
					copy(points[outOff:], bucket)
				}
				nsRanges[b].start = uint32(outOff)
				nsRanges[b].end = uint32(outOff + len(bucket))
				outOff += len(bucket)
			}
			pointCount = outOff
			points = points[:pointCount]
		}

		if pooledPoints != nil {
			*pooledPoints = points
		}
		if pooledArena != nil {
			*pooledArena = arena
		}
		var pointNSKindMask uint8
		for i := range nsRanges {
			pointNSKindMask |= uint8(1) << nsRanges[i].ns.Kind
		}
		effBytes := uint64(cap(points)) * uint64(unsafe.Sizeof(prebuiltPoint{}))
		nsBytes := uint64(len(nsRanges)) * uint64(unsafe.Sizeof(prebuiltNSRange{}))
		hdrBytes := uint64(unsafe.Sizeof(PrebuiltEffects{}))
		pb := &PrebuiltEffects{
			compactPoints:   points,
			pooledPoints:    pooledPoints,
			pointsBucket:    ptsBucket,
			arena:           arena,
			pooledArena:     pooledArena,
			arenaBucket:     arenaBucket,
			nsRanges:        nsRanges,
			rawCount:        rawCount,
			pointCount:      pointCount,
			pointNSKindMask: pointNSKindMask,
			pointSingleNS:   len(nsRanges) == 1,
			pointFirstNS:    nsRanges[0].ns,
			keyBytes:        keyBytes,
			arenaBytes:      arenaBytes,
			effBytes:        effBytes,
			nsBytes:         nsBytes,
			wrapBytes:       wrapBytes,
			hdrBytes:        hdrBytes,
			charge:          rawCharge,
			rawCharge:       rawCharge,
		}
		pb.refs.Store(1)
		return pb, nil
	}

	namespaces := make([]Namespace, 0, nsCount)
	for i := 0; i < nsCount && i < len(uniqueNS); i++ {
		namespaces = append(namespaces, uniqueNS[i])
	}
	namespaces = append(namespaces, extraNS...)

	var arena []byte
	if keyBytes > 0 {
		arena = make([]byte, keyBytes)
	}
	off := 0
	own := func(key []byte) string {
		if len(key) == 0 {
			return ""
		}
		prebuiltCopyKeyBytes(arena, off, key)
		part := arena[off : off+len(key)]
		off += len(key)
		return unsafe.String(unsafe.SliceData(part), len(part))
	}
	var pooled *[]effect
	var effects []effect
	prevPooledLen := 0
	bucket, capSize, usePool := prebuiltEffectsPoolBucket(rawCount)
	if usePool {
		if v := prebuiltEffectsSlicePools[bucket].Get(); v != nil {
			pooled = v.(*[]effect)
			if cap(*pooled) == capSize {
				prevPooledLen = len(*pooled)
				effects = (*pooled)[:0]
			} else {
				effects = make([]effect, 0, capSize)
				*pooled = effects
			}
		} else {
			effects = make([]effect, 0, capSize)
			pooled = &effects
		}
	} else {
		effects = make([]effect, 0, rawCount)
	}
	strictSortedPoints := allPoints
	if allPoints {
		// Pooled slices returned from under-lock eviction may retain prior
		// entries, so overwrite every field of effects[i] in the fused pass.
		effects = effects[:rawCount]
		var prevNS Namespace
		var prevKey string
		for i := range native {
			e := &native[i]
			ns := e.Namespace
			var kStr string
			if kl := len(e.Key); kl != 0 {
				prebuiltCopyKeyBytes(arena, off, e.Key)
				part := arena[off : off+kl]
				off += kl
				kStr = unsafe.String(unsafe.SliceData(part), kl)
			}
			effects[i] = effect{namespace: ns, key: kStr}
			if strictSortedPoints && i > 0 {
				if prevNS == ns {
					if prevKey >= kStr {
						strictSortedPoints = false
					}
				} else if compareNamespace(prevNS, ns) > 0 {
					strictSortedPoints = false
				}
			}
			prevNS = ns
			prevKey = kStr
		}
	} else {
		for i := range native {
			e := &native[i]
			switch e.Kind {
			case PointEffect:
				effects = append(effects, effect{namespace: e.Namespace, key: own(e.Key)})
			case RangeEffect:
				if !batch.IsDeleteRangeNoop(e.Key, e.End) {
					effects = append(effects, effect{namespace: e.Namespace, key: own(e.Key), end: own(e.End), rangeEffect: true, endBounded: e.End != nil})
				}
			case BarrierEffect:
				effects = append(effects, effect{namespace: e.Namespace, barrier: true, barrierReason: barrierLogicalReplacement})
			case CapacityBarrierEffect:
				effects = append(effects, effect{namespace: e.Namespace, barrier: true, barrierReason: barrierEffectCapacity})
			}
		}
	}
	if !strictSortedPoints {
		slices.SortFunc(effects, func(a, b effect) int {
			ap, bp := !a.rangeEffect && !a.barrier, !b.rangeEffect && !b.barrier
			if ap != bp {
				if ap {
					return -1
				}
				return 1
			}
			if c := compareNamespace(a.namespace, b.namespace); c != 0 {
				return c
			}
			return strings.Compare(a.key, b.key)
		})
		out := effects[:0]
		for _, e := range effects {
			if e.rangeEffect || e.barrier || len(out) == 0 || out[len(out)-1].namespace != e.namespace || out[len(out)-1].key != e.key {
				out = append(out, e)
			}
		}
		clear(effects[len(out):])
		effects = out
	}
	if prevPooledLen > len(effects) {
		clear(effects[len(effects):prevPooledLen])
	}
	if len(effects) == 0 {
		if pooled != nil && usePool {
			*pooled = effects[:0]
			prebuiltEffectsSlicePools[bucket].Put(pooled)
		}
		return nil, nil
	}
	if pooled != nil {
		*pooled = effects
	}
	pointCount := len(effects)
	var pointNSKindMask uint8
	var pointSingleNS bool
	var pointFirstNS Namespace
	if allPoints {
		pointFirstNS = effects[0].namespace
		pointSingleNS = len(namespaces) == 1
		for _, ns := range namespaces {
			pointNSKindMask |= uint8(1) << ns.Kind
		}
	} else {
		for pointCount > 0 && (effects[pointCount-1].rangeEffect || effects[pointCount-1].barrier) {
			pointCount--
		}
		if pointCount > 0 {
			pointFirstNS = effects[0].namespace
			pointSingleNS = true
			for i := 0; i < pointCount; i++ {
				ns := effects[i].namespace
				pointNSKindMask |= uint8(1) << ns.Kind
				if pointSingleNS && ns != pointFirstNS {
					pointSingleNS = false
				}
			}
		}
	}
	effBytes := uint64(cap(effects)) * effSize
	nsBytes := uint64(len(namespaces)) * uint64(unsafe.Sizeof(Namespace{}))
	var wrapBytes uint64
	if usePool {
		wrapBytes = uint64(unsafe.Sizeof([]effect{}))
	}
	hdrBytes := uint64(unsafe.Sizeof(PrebuiltEffects{}))
	pb := &PrebuiltEffects{
		effects:         effects,
		pooled:          pooled,
		poolBucket:      bucket,
		namespaces:      namespaces,
		rawCount:        rawCount,
		pointCount:      pointCount,
		pointNSKindMask: pointNSKindMask,
		pointSingleNS:   pointSingleNS,
		pointFirstNS:    pointFirstNS,
		keyBytes:        keyBytes,
		arenaBytes:      keyBytes,
		effBytes:        effBytes,
		nsBytes:         nsBytes,
		wrapBytes:       wrapBytes,
		hdrBytes:        hdrBytes,
		charge:          rawCharge,
		rawCharge:       rawCharge,
	}
	pb.refs.Store(1)
	return pb, nil
}

type History struct {
	records                                      []mutation
	index                                        []latest
	staging                                      []effect
	mergeBuf                                     []effect
	bulkChunks                                   []bulkPointChunk
	pending                                      preparation
	nextToken                                    uint64
	head, count, logicalCount, points, ranges    int
	bulkHead, bulkCount, bulkPoints              int
	bulkMaxSeq                                   uint64
	pointsMaxSeq                                 uint64
	floor, barrierSeq, rangeSeq, bytes, maxBytes uint64
	seed                                         maphash.Seed
	lease                                        Lease
	admit                                        Admit
	barriers                                     BarrierStats
	shards                                       [latestShardCount]latestShard
	shardMask                                    uint32
	numShards                                    uint8
	shardShift                                   uint8
	nsInline                                     [16]nsEntry
	nsTable                                      []nsEntry
	nsIndex                                      []uint16
	nsLen                                        int
	nsCompactions                                uint64
}

func nsTableCap(n int) int {
	if n > latestNSMask {
		return latestNSMask
	}
	return n
}

func nsIndexCap(nsCap int) int {
	if nsCap <= len(History{}.nsInline) {
		return 0
	}
	capSize := 1
	for capSize < 2*nsCap {
		capSize <<= 1
	}
	return capSize
}

func nsTableAllocationSizes(n int) (tableBytes, indexBytes uint64) {
	nsCap := nsTableCap(n)
	if nsCap <= len(History{}.nsInline) {
		return 0, 0
	}
	return uint64(nsCap) * uint64(unsafe.Sizeof(nsEntry{})), uint64(nsIndexCap(nsCap)) * uint64(unsafe.Sizeof(uint16(0)))
}

// ControlAllocationSizes reports the same concrete original arrays that New
// admits before allocation. Finite callers use it to select a fitting ring
// after record layouts change; n must satisfy New's ring-size contract.
func ControlAllocationSizes(n int) [5]uint64 {
	bulkBytes := uint64(bulkChunkCapacity(n)) * uint64(unsafe.Sizeof(bulkPointChunk{}))
	nsTableBytes, nsIndexBytes := nsTableAllocationSizes(n)
	return [5]uint64{
		uint64(unsafe.Sizeof(History{})),
		uint64(n) * uint64(unsafe.Sizeof(mutation{})),
		uint64(2*n) * uint64(unsafe.Sizeof(latest{})),
		uint64(n) * uint64(unsafe.Sizeof(effect{})),
		2*uint64(unsafe.Sizeof(uintptr(0))) + bulkBytes + nsTableBytes + nsIndexBytes,
	}
}

func New(n int, maxBytes uint64, admit Admit) (*History, error) {
	if n < 8 || n&(n-1) != 0 || n > maxRingCapacity || maxBytes == 0 {
		panic("invalid finite transaction history limits")
	}
	var lease Lease
	var err error
	if admit != nil {
		s := ControlAllocationSizes(n)
		lease, err = admit(s[0], s[1], s[2], s[3], s[4])
		if err != nil {
			return nil, err
		}
	}
	var bulkChunks []bulkPointChunk
	if bulkCap := bulkChunkCapacity(n); bulkCap > 0 {
		bulkChunks = make([]bulkPointChunk, bulkCap)
	}
	h := &History{
		records:    make([]mutation, n),
		index:      make([]latest, 2*n),
		staging:    make([]effect, n),
		bulkChunks: bulkChunks,
		seed:       maphash.MakeSeed(),
		lease:      lease,
		admit:      admit,
		maxBytes:   maxBytes,
	}
	nsCap := nsTableCap(n)
	if nsCap <= len(h.nsInline) {
		h.nsTable = h.nsInline[:nsCap]
	} else {
		h.nsTable = make([]nsEntry, nsCap)
		h.nsIndex = make([]uint16, nsIndexCap(nsCap))
	}
	h.initLatestShards(n)
	return h, nil
}

//go:noinline
func allocPooledPrebuiltArena(keyBytes uint64, bucket int8, arenaCap int) ([]byte, *[]byte) {
	if v := prebuiltArenaPools[bucket].Get(); v != nil {
		ap := v.(*[]byte)
		if cap(*ap) == arenaCap {
			return (*ap)[:keyBytes], ap
		}
		buf := make([]byte, keyBytes, arenaCap)
		*ap = buf
		return buf, ap
	}
	buf := make([]byte, keyBytes, arenaCap)
	ap := new([]byte)
	*ap = buf
	return buf, ap
}

func putPooledPrebuiltArena(ap *[]byte, bucket int8) {
	if ap == nil {
		return
	}
	b := int(bucket)
	if b >= 0 && b < len(prebuiltArenaPools) {
		*ap = (*ap)[:0]
		prebuiltArenaPools[b].Put(ap)
	}
}

func (j *History) clearPending(closeLease bool) {
	if !j.pending.borrowed {
		clear(j.pending.effects)
	}
	lease := j.pending.lease
	pooledArena := j.pending.pooledArena
	arenaBucket := j.pending.arenaBucket
	j.pending = preparation{}
	if closeLease {
		if pooledArena != nil {
			putPooledPrebuiltArena(pooledArena, arenaBucket)
		}
		if lease != nil {
			lease.Close()
		}
	}
}
func (j *History) hashNamespace(namespace Namespace) uint64 {
	if namespace == (Namespace{}) {
		return 0
	}
	var identity [25]byte
	identity[0] = byte(namespace.Kind)
	binary.LittleEndian.PutUint64(identity[1:9], namespace.Collection)
	binary.LittleEndian.PutUint64(identity[9:17], namespace.Domain)
	binary.LittleEndian.PutUint64(identity[17:25], namespace.Interpretation)
	return maphash.Bytes(j.seed, identity[:])
}
func (j *History) hashKey(namespace Namespace, key string) uint64 {
	hash := maphash.String(j.seed, key)
	if namespace != (Namespace{}) {
		hash ^= j.hashNamespace(namespace)
	}
	return hash
}
func (j *History) namespaceForID(id uint16) Namespace {
	if id == 0 {
		return Namespace{}
	}
	return j.nsTable[id-1].ns
}

func (j *History) nsEntryForID(id uint16) nsEntry {
	if id == 0 {
		return nsEntry{}
	}
	return j.nsTable[id-1]
}

func (j *History) lookupNamespace(ns Namespace) (uint16, uint64, bool) {
	if ns == (Namespace{}) {
		return 0, 0, true
	}
	if j.nsIndex == nil || j.nsLen <= 8 {
		for i := 0; i < j.nsLen; i++ {
			if j.nsTable[i].ns == ns {
				return uint16(i + 1), j.nsTable[i].hash, true
			}
		}
		return 0, 0, false
	}
	hash := j.hashNamespace(ns)
	nsMask := uint64(len(j.nsIndex) - 1)
	slot := int(hash & nsMask)
	for {
		id := j.nsIndex[slot]
		if id == 0 {
			return 0, 0, false
		}
		ent := j.nsTable[id-1]
		if ent.hash == hash && ent.ns == ns {
			return id, ent.hash, true
		}
		slot = (slot + 1) & int(nsMask)
	}
}

func (j *History) compactNamespaces() {
	j.nsCompactions++
	oldLen := j.nsLen
	if oldLen == 0 {
		return
	}
	if j.nsIndex == nil {
		// Inline mode (n <= len(j.nsInline)): use a stack-allocated remap table
		// and compact j.nsTable (backed by j.nsInline[:n]) in place with zero
		// heap allocations.
		var remap [len(History{}.nsInline) + 1]uint16
		for i := range j.index {
			ent := &j.index[i]
			if ent.seq == 0 {
				continue
			}
			if oldID := ent.nsID(); oldID != 0 {
				remap[oldID] = 1
			}
		}
		newLen := 0
		for oldID := 1; oldID <= oldLen; oldID++ {
			if remap[oldID] != 0 {
				j.nsTable[newLen] = j.nsTable[oldID-1]
				newLen++
				remap[oldID] = uint16(newLen)
			}
		}
		clear(j.nsTable[newLen:oldLen])
		for i := range j.index {
			ent := &j.index[i]
			if ent.seq == 0 {
				continue
			}
			if oldID := ent.nsID(); oldID != 0 {
				newID := remap[oldID]
				ent.meta = (ent.meta &^ (uint64(latestNSMask) << latestNSShift)) | (uint64(newID) << latestNSShift)
			}
		}
		j.nsLen = newLen
		return
	}

	// Preallocated table mode (n > len(j.nsInline)): reuse j.nsIndex as a
	// zero-allocation remap table (len(j.nsIndex) >= 2*len(j.nsTable) > oldLen),
	// compact j.nsTable in place, rewrite j.index nsIDs, and rebuild j.nsIndex.
	clear(j.nsIndex)
	for i := range j.index {
		ent := &j.index[i]
		if ent.seq == 0 {
			continue
		}
		if oldID := ent.nsID(); oldID != 0 {
			j.nsIndex[oldID] = 1
		}
	}
	newLen := 0
	for oldID := 1; oldID <= oldLen; oldID++ {
		if j.nsIndex[oldID] != 0 {
			j.nsTable[newLen] = j.nsTable[oldID-1]
			newLen++
			j.nsIndex[oldID] = uint16(newLen)
		}
	}
	clear(j.nsTable[newLen:oldLen])
	for i := range j.index {
		ent := &j.index[i]
		if ent.seq == 0 {
			continue
		}
		if oldID := ent.nsID(); oldID != 0 {
			newID := j.nsIndex[oldID]
			ent.meta = (ent.meta &^ (uint64(latestNSMask) << latestNSShift)) | (uint64(newID) << latestNSShift)
		}
	}
	clear(j.nsIndex[:oldLen+1])
	j.nsLen = newLen
	nsMask := uint64(len(j.nsIndex) - 1)
	for i := 0; i < newLen; i++ {
		slot := int(j.nsTable[i].hash & nsMask)
		for j.nsIndex[slot] != 0 {
			slot = (slot + 1) & int(nsMask)
		}
		j.nsIndex[slot] = uint16(i + 1)
	}
}

func (j *History) internNamespace(ns Namespace) (uint16, uint64) {
	if ns == (Namespace{}) {
		return 0, 0
	}
	if id, hash, ok := j.lookupNamespace(ns); ok {
		return id, hash
	}
	nsCap := len(j.nsTable)
	if j.nsLen >= nsCap {
		j.compactNamespaces()
		// Keep bounded headroom when distinct live namespaces saturate the
		// 15-bit nsID space (rings with n > latestNSMask): retire oldest
		// history in chunks (advancing floor conservatively) and re-compact
		// so a nonzero namespace is never truncated to ID 0 and subsequent
		// installs do not thrash compaction.
		if nsCap == latestNSMask {
			targetMaxNS := latestNSMask - minFreeNSIDs
			if j.nsLen > targetMaxNS && j.count > 0 {
				evictChunk := len(j.records) / 16
				if evictChunk < minFreeNSIDs {
					evictChunk = minFreeNSIDs
				}
				for j.nsLen > targetMaxNS && j.count > 0 {
					remaining := evictChunk
					if remaining > j.count {
						remaining = j.count
					}
					for remaining > 0 && j.count > 0 {
						before := j.count
						if headSlot := j.records[j.head].indexSlot; headSlot == bulkIndexSlot || headSlot == bulkExternalSlot {
							j.evictBulkPointsHead()
						} else {
							j.evictRegularBatch(remaining)
						}
						remaining -= before - j.count
					}
					j.compactNamespaces()
				}
			}
		}
	}
	hash := j.hashNamespace(ns)
	j.nsTable[j.nsLen] = nsEntry{ns: ns, hash: hash}
	j.nsLen++
	id := uint16(j.nsLen)
	if j.nsIndex != nil {
		nsMask := uint64(len(j.nsIndex) - 1)
		slot := int(hash & nsMask)
		for j.nsIndex[slot] != 0 {
			slot = (slot + 1) & int(nsMask)
		}
		j.nsIndex[slot] = id
	}
	return id, hash
}

func (j *History) slot(key string) int { return j.slotIn(Namespace{}, key) }
func (j *History) slotIn(namespace Namespace, key string) int {
	index := j.index
	indexMask := uint32(len(index) - 1)
	nsID, nsHash, ok := j.lookupNamespace(namespace)
	if !ok {
		globalHome := uint32(j.hashKey(namespace, key)) & indexMask
		if index[globalHome].seq == 0 {
			return int(globalHome)
		}
		shardMask := j.shardMask
		base := globalHome &^ shardMask
		i := base | ((globalHome + 1) & shardMask)
		for index[i].seq != 0 {
			i = base | ((i + 1) & shardMask)
		}
		return int(i)
	}
	fullHash := maphash.String(j.seed, key) ^ nsHash
	globalHome := uint32(fullHash) & indexMask
	wantTagHomeNS := packLatestTagHomeNS(globalHome, fullHash, nsID)
	ent := &index[globalHome]
	if ent.seq == 0 || (ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == key) {
		return int(globalHome)
	}
	shardMask := j.shardMask
	base := globalHome &^ shardMask
	i := base | ((globalHome + 1) & shardMask)
	for {
		ent = &index[i]
		if ent.seq == 0 || (ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == key) {
			return int(i)
		}
		i = base | ((i + 1) & shardMask)
	}
}
func (j *History) lookupLatestSeq(namespace Namespace, key string) uint64 {
	nsID, nsHash, ok := j.lookupNamespace(namespace)
	if !ok {
		return 0
	}
	index := j.index
	indexMask := uint32(len(index) - 1)
	fullHash := maphash.String(j.seed, key) ^ nsHash
	globalHome := uint32(fullHash) & indexMask
	wantTagHomeNS := packLatestTagHomeNS(globalHome, fullHash, nsID)
	ent := &index[globalHome]
	if ent.seq == 0 {
		return 0
	}
	if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == key {
		return ent.seq
	}
	shardMask := j.shardMask
	base := globalHome &^ shardMask
	i := base | ((globalHome + 1) & shardMask)
	for {
		ent = &index[i]
		if ent.seq == 0 {
			return 0
		}
		if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == key {
			return ent.seq
		}
		i = base | ((i + 1) & shardMask)
	}
}
func (j *History) removeSlot(slot int) {
	shardMask := j.shardMask
	index := j.index
	base := uint32(slot) &^ shardMask
	shardIdx := base >> j.shardShift
	hole := uint32(slot) & shardMask
	j.shards[shardIdx].count--
	j.points--
	if j.points == 0 {
		j.pointsMaxSeq = 0
	}
	for k := (hole + 1) & shardMask; index[base+k].seq != 0; k = (k + 1) & shardMask {
		h := index[base+k].home() & shardMask
		if (hole-h)&shardMask < (k-h)&shardMask {
			index[base+hole] = index[base+k]
			j.records[index[base+hole].recordSlot()].indexSlot = int32(base + hole)
			hole = k
		}
	}
	index[base+hole] = latest{}
}

func (j *History) evictRegularBatch(target int) {
	recordLen := len(j.records)
	recordMask := recordLen - 1
	head := j.head
	if target > j.count {
		target = j.count
	}
	if target > batchEvictMax {
		target = batchEvictMax
	}
	if target <= 0 {
		return
	}
	var maxSeq uint64
	var totalReleaseBytes uint64
	var leases [batchEvictMax]Lease
	leaseCount := 0
	rangeCount := 0
	n := 0
	for n < target {
		rec := &j.records[(head+n)&recordMask]
		slot := rec.indexSlot
		if slot == bulkIndexSlot || slot == bulkExternalSlot {
			break
		}
		if rec.seq > maxSeq {
			maxSeq = rec.seq
		}
		if !rec.rangeEffect && !rec.barrier {
			if slot >= 0 {
				j.removeSlot(int(slot))
			}
		} else if rec.rangeEffect {
			rangeCount++
		}
		totalReleaseBytes += rec.releaseBytes
		if rec.lease != nil {
			leases[leaseCount] = rec.lease
			leaseCount++
		}
		n++
	}
	if n == 0 {
		return
	}
	if head+n <= recordLen {
		clear(j.records[head : head+n])
	} else {
		clear(j.records[head:])
		clear(j.records[:(head+n)&recordMask])
	}
	j.head = (head + n) & recordMask
	j.count -= n
	j.logicalCount -= n
	j.ranges -= rangeCount
	if maxSeq > j.floor {
		j.floor = maxSeq
	}
	if totalReleaseBytes != 0 {
		j.bytes -= totalReleaseBytes
	}
	// Release charged leases only after index entries, FIFO record aliases,
	// and accounting counters have been cleared (matching Evict's contract).
	for k := 0; k < leaseCount; k++ {
		leases[k].Close()
	}
}

func (j *History) evictForInstall(logicalNeeded, physicalNeeded int, bytesNeeded uint64, needBulkSlot bool) {
	if len(j.records) < batchEvictMinRing {
		for j.count > 0 && (j.logicalCount+logicalNeeded > len(j.records) || j.count+physicalNeeded > len(j.records) || j.bytes > j.maxBytes-bytesNeeded || (needBulkSlot && j.bulkCount >= len(j.bulkChunks))) {
			if headSlot := j.records[j.head].indexSlot; headSlot == bulkIndexSlot || headSlot == bulkExternalSlot {
				j.evictBulkPointsHead()
			} else {
				j.Evict()
			}
		}
		return
	}
	batchTarget := len(j.records) / 16
	if batchTarget > batchEvictMax {
		batchTarget = batchEvictMax
	}
	for j.count > 0 && (j.logicalCount+logicalNeeded > len(j.records) || j.count+physicalNeeded > len(j.records) || j.bytes > j.maxBytes-bytesNeeded || (needBulkSlot && j.bulkCount >= len(j.bulkChunks))) {
		if headSlot := j.records[j.head].indexSlot; headSlot == bulkIndexSlot || headSlot == bulkExternalSlot {
			j.evictBulkPointsHead()
		} else {
			j.evictRegularBatch(batchTarget)
		}
	}
}
func (j *History) Evict() {
	if j.records[j.head].indexSlot == bulkExternalSlot {
		j.evictBulkPointsHead()
		return
	}
	e := j.records[j.head]
	if e.seq > j.floor {
		j.floor = e.seq
	}
	if !e.rangeEffect && !e.barrier {
		if e.indexSlot >= 0 {
			j.removeSlot(int(e.indexSlot))
		} else if e.indexSlot == bulkIndexSlot {
			j.bulkPoints--
			if j.bulkCount > 0 {
				ch := &j.bulkChunks[j.bulkHead]
				ch.pointsCount--
				ch.startSlot = int32((int(ch.startSlot) + 1) & (len(j.records) - 1))
				if ch.pointsCount == 0 {
					putPooledPrebuiltArena(ch.pooledArena, ch.arenaBucket)
					*ch = bulkPointChunk{}
					j.bulkHead = (j.bulkHead + 1) & (len(j.bulkChunks) - 1)
					j.bulkCount--
					if j.bulkCount == 0 {
						j.bulkMaxSeq = 0
					}
				}
			}
		}
	}
	if e.rangeEffect {
		j.ranges--
	}
	j.records[j.head] = mutation{}
	j.head = (j.head + 1) & (len(j.records) - 1)
	j.count--
	j.logicalCount--
	// The final slot survives every earlier fragment of this command. Its
	// original key arena/lease is released only after index and ring aliases clear.
	if e.releaseBytes != 0 {
		j.bytes -= e.releaseBytes
	}
	if e.lease != nil {
		e.lease.Close()
	}
}

func (j *History) evictBulkPointsHead() {
	ch := j.bulkChunks[j.bulkHead]
	n := int(ch.pointsCount)
	if n <= 0 {
		j.Evict()
		return
	}
	if ch.seq > j.floor {
		j.floor = ch.seq
	}
	recordLen := len(j.records)
	recordMask := recordLen - 1
	start := j.head
	var releaseBytes uint64
	var lease Lease
	if ch.prebuilt != nil {
		releaseBytes = j.records[start].releaseBytes
		lease = j.records[start].lease
		j.records[start] = mutation{}
		j.head = (start + 1) & recordMask
		j.count--
		j.logicalCount -= n
		j.bulkPoints -= n
		ch.prebuilt.releaseRef(false)
	} else if ch.compactArena {
		lastSlot := (start + n - 1) & recordMask
		releaseBytes = j.records[lastSlot].releaseBytes
		lease = j.records[lastSlot].lease
		j.records[lastSlot].releaseBytes = 0
		j.records[lastSlot].lease = nil
		// Compact-arena bulk point slots store only scalar (namespace, seq,
		// chunkEnd, indexSlot, bulkSlot, keyOff/keyLen in inlineKey) with zero
		// pointers in j.records; dropping ch.arena releases all key backing in O(1).
		putPooledPrebuiltArena(ch.pooledArena, ch.arenaBucket)
		j.head = (start + n) & recordMask
		j.count -= n
		j.logicalCount -= n
		j.bulkPoints -= n
	} else {
		lastSlot := (start + n - 1) & recordMask
		releaseBytes = j.records[lastSlot].releaseBytes
		lease = j.records[lastSlot].lease
		if start+n <= recordLen {
			clear(j.records[start : start+n])
		} else {
			clear(j.records[start:])
			clear(j.records[:(start+n)&recordMask])
		}
		j.head = (start + n) & recordMask
		j.count -= n
		j.logicalCount -= n
		j.bulkPoints -= n
	}
	j.bulkChunks[j.bulkHead] = bulkPointChunk{}
	j.bulkHead = (j.bulkHead + 1) & (len(j.bulkChunks) - 1)
	j.bulkCount--
	if j.bulkCount == 0 {
		j.bulkMaxSeq = 0
	}
	if releaseBytes != 0 {
		j.bytes -= releaseBytes
	}
	if lease != nil {
		lease.Close()
	}
}

func preparationShape(capacity int, maxBytes uint64, entries []batch.Entry, ranges []batch.DeleteRange, barrier bool, native []Effect) (int, bool, barrierReason, uint64) {
	reason := barrierLogicalReplacement
	collapse := false
	// Arithmetic is checked against finite ring capacity before addition.
	n := len(entries)
	if len(ranges) > capacity || n > capacity-len(ranges) {
		collapse = true
	} else {
		n += len(ranges)
		if len(native) > capacity-n {
			collapse = true
		} else {
			n += len(native)
		}
	}
	if barrier {
		if n >= capacity {
			collapse = true
		} else {
			n++
		}
	}
	if collapse {
		reason = barrierEffectCapacity
	}
	keyBytes := uint64(0)
	addKey := func(key []byte) {
		if collapse {
			return
		}
		if uint64(len(key)) > maxBytes/2-keyBytes {
			collapse = true
			reason = barrierByteCapacity
			return
		}
		keyBytes += uint64(len(key))
	}
	for _, e := range entries {
		addKey(e.Key)
		if e.Type == batch.OpDeleteRange {
			addKey(e.Value)
		}
	}
	for _, r := range ranges {
		addKey(r.Start)
		addKey(r.End)
	}
	for _, e := range native {
		if e.Kind != BarrierEffect && e.Kind != CapacityBarrierEffect {
			addKey(e.Key)
			if e.Kind == RangeEffect {
				addKey(e.End)
			}
		}
	}
	if !collapse && uint64(n)*uint64(unsafe.Sizeof(effect{}))+keyBytes+256 > maxBytes {
		collapse = true
		reason = barrierByteCapacity
	}
	return n, collapse, reason, keyBytes
}
func preparationInline(collapse, barrier bool, entries []batch.Entry, ranges []batch.DeleteRange, native []Effect, keyBytes uint64) bool {
	return !collapse && !barrier && len(native) == 0 && len(entries) == 1 && len(ranges) == 0 && entries[0].Type != batch.OpDeleteRange && keyBytes <= uint64(len(mutation{}.inlineKey))
}

// PreparationAllocationSizes reports only not-yet-owned key arena backing.
// Collapsed barriers and inline singletons use the original admitted ring.
func PreparationAllocationSizes(capacity int, maxBytes uint64, entries []batch.Entry, ranges []batch.DeleteRange, barrier bool, native []Effect) [5]uint64 {
	n, collapse, _, keyBytes := preparationShape(capacity, maxBytes, entries, ranges, barrier, native)
	if collapse || keyBytes == 0 || preparationInline(collapse, barrier, entries, ranges, native, keyBytes) {
		return [5]uint64{}
	}
	if len(entries) == 0 && len(ranges) == 0 && !barrier && n >= bulkPointChunkThreshold && keyBytes <= uint64(^uint32(0)) {
		allPoints := true
		for i := range native {
			if native[i].Kind != PointEffect {
				allPoints = false
				break
			}
		}
		if allPoints {
			if _, arenaCap, usePool := prebuiltArenaPoolBucket(keyBytes); usePool {
				return [5]uint64{0, 0, uint64(arenaCap), uint64(unsafe.Sizeof([]byte{})), 0}
			}
		}
	}
	return [5]uint64{0, 0, keyBytes, 0, 0}
}

// PreparePrebuiltEffects reserves a pre-sorted, pre-copied native effect set
// built off-lock via BuildPrebuiltEffects without allocating arenas, copying
// keys, or sorting under writer exclusion. Overflow collapses to identical
// per-namespace barriers as PrepareEffects.
func (j *History) PreparePrebuiltEffects(prebuilt *PrebuiltEffects) (Prepared, error) {
	if j == nil || len(j.records) == 0 {
		return Prepared{}, errors.New("treedb: transaction history closed")
	}
	if j.pending.token != 0 {
		return Prepared{}, errors.New("treedb: transaction history preparation already pending")
	}
	if j.nextToken == ^uint64(0) {
		return Prepared{}, errors.New("treedb: transaction history preparation identity exhausted")
	}
	if prebuilt == nil || prebuilt.effectCount() == 0 {
		return Prepared{}, nil
	}
	collapse := false
	var reason barrierReason
	if prebuilt.rawCount > len(j.records) {
		collapse = true
		reason = barrierEffectCapacity
	} else if prebuilt.keyBytes > j.maxBytes/2 || prebuilt.rawCharge > j.maxBytes {
		collapse = true
		reason = barrierByteCapacity
	}
	if collapse {
		nsCount := len(prebuilt.namespaces)
		if prebuilt.nsRanges != nil {
			nsCount = len(prebuilt.nsRanges)
		}
		if nsCount > len(j.records) {
			return Prepared{}, ErrEffectCapacity
		}
		effects := j.staging[:0]
		if prebuilt.nsRanges != nil {
			for i := range prebuilt.nsRanges {
				effects = append(effects, effect{namespace: prebuilt.nsRanges[i].ns, barrier: true, barrierReason: reason})
			}
		} else {
			for _, ns := range prebuilt.namespaces {
				effects = append(effects, effect{namespace: ns, barrier: true, barrierReason: reason})
			}
			slices.SortFunc(effects, func(a, b effect) int {
				return compareNamespace(a.namespace, b.namespace)
			})
		}
		charge := uint64(len(effects))*uint64(unsafe.Sizeof(effect{})) + 256
		if charge > j.maxBytes {
			clear(effects)
			return Prepared{}, ErrEffectCapacity
		}
		j.pending = preparation{effects: effects, bytes: charge}
		j.nextToken++
		j.pending.token = j.nextToken
		return Prepared{history: j, token: j.nextToken}, nil
	}
	sizes := prebuilt.PreparationAllocationSizes(len(j.records), j.maxBytes)
	var lease Lease
	var err error
	if j.admit != nil && sizes != ([5]uint64{}) {
		lease, err = j.admit(sizes[0], sizes[1], sizes[2], sizes[3], sizes[4])
		if err != nil {
			return Prepared{}, err
		}
	}
	j.pending = preparation{
		effects:  prebuilt.effects,
		prebuilt: prebuilt,
		bytes:    prebuilt.charge,
		lease:    lease,
		borrowed: true,
	}
	j.nextToken++
	j.pending.token = j.nextToken
	return Prepared{history: j, token: j.nextToken}, nil
}

// Prepare preserves the raw-key API. Semantic participants use PrepareEffects
// so raw byte keys never carry catalog or collection identities.
func (j *History) Prepare(entries []batch.Entry, ranges []batch.DeleteRange, barrier bool) (Prepared, error) {
	return j.PrepareEffects(entries, ranges, barrier, nil)
}

// PrepareEffects reserves one command in the SAME FIFO and latest-key index.
// All backing is owned before Install. Overflow collapses only the affected
// namespaces to conservative barriers; it never turns semantic keys into raw
// entries or changes the history floor for an unaccepted command.
func (j *History) PrepareEffects(entries []batch.Entry, ranges []batch.DeleteRange, barrier bool, native []Effect) (Prepared, error) {
	if j == nil || len(j.records) == 0 {
		return Prepared{}, errors.New("treedb: transaction history closed")
	}
	if j.pending.token != 0 {
		return Prepared{}, errors.New("treedb: transaction history preparation already pending")
	}
	if j.nextToken == ^uint64(0) {
		return Prepared{}, errors.New("treedb: transaction history preparation identity exhausted")
	}
	if len(entries) == 1 && len(ranges) == 0 && !barrier && len(native) == 0 && entries[0].Type != batch.OpDeleteRange {
		key := entries[0].Key
		keyBytes := uint64(len(key))
		if keyBytes <= uint64(len(mutation{}.inlineKey)) && keyBytes <= j.maxBytes/2 {
			if charge := uint64(unsafe.Sizeof(effect{})) + keyBytes + 256; charge <= j.maxBytes {
				j.pending = preparation{effects: j.staging[:1], bytes: charge, inline: true}
				copy(j.pending.inlineKey[:], key)
				var owned string
				if len(key) != 0 {
					owned = unsafe.String(&j.pending.inlineKey[0], len(key))
				}
				j.staging[0] = effect{key: owned}
				j.nextToken++
				j.pending.token = j.nextToken
				return Prepared{history: j, token: j.nextToken}, nil
			}
		}
	}
	if len(entries) == 0 && len(ranges) == 0 && !barrier && len(native) > 0 {
		// Fast path for native-only batches (e.g. collection bulk inserts):
		// validate kinds, measure key bytes, and detect collapse in a single
		// pointer-indexed pass without copying 88-byte Effect structs by value.
		capacity := len(j.records)
		maxHalf := j.maxBytes / 2
		collapse := len(native) > capacity
		var keyBytes uint64
		allPoints := true
		for i := range native {
			e := &native[i]
			kind := e.Kind
			if kind < PointEffect || kind > CapacityBarrierEffect {
				return Prepared{}, ErrInvalidEffect
			}
			if kind == PointEffect {
				if !collapse {
					kl := uint64(len(e.Key))
					if kl > maxHalf-keyBytes {
						collapse = true
					} else {
						keyBytes += kl
					}
				}
			} else {
				allPoints = false
				if !collapse && kind == RangeEffect {
					kl := uint64(len(e.Key))
					if kl > maxHalf-keyBytes {
						collapse = true
					} else {
						keyBytes += kl
						el := uint64(len(e.End))
						if el > maxHalf-keyBytes {
							collapse = true
						} else {
							keyBytes += el
						}
					}
				}
			}
		}
		n := len(native)
		if !collapse && uint64(n)*uint64(unsafe.Sizeof(effect{}))+keyBytes+256 > j.maxBytes {
			collapse = true
		}
		if !collapse && allPoints {
			charge := uint64(n)*uint64(unsafe.Sizeof(effect{})) + keyBytes + 256
			if charge > j.maxBytes {
				return Prepared{}, ErrEffectCapacity
			}
			var arena []byte
			var pooledArena *[]byte
			arenaBucket := int8(-1)
			admitArenaBytes := keyBytes
			var admitWrapBytes uint64
			useArenaPool := false
			var arenaCap int
			if keyBytes > 0 && n >= bulkPointChunkThreshold && keyBytes <= uint64(^uint32(0)) {
				var bucket int
				bucket, arenaCap, useArenaPool = prebuiltArenaPoolBucket(keyBytes)
				if useArenaPool {
					arenaBucket = int8(bucket)
					admitArenaBytes = uint64(arenaCap)
					admitWrapBytes = uint64(unsafe.Sizeof([]byte{}))
				}
			}
			var lease Lease
			var err error
			if j.admit != nil && keyBytes != 0 {
				lease, err = j.admit(0, 0, admitArenaBytes, admitWrapBytes, 0)
				if err != nil {
					return Prepared{}, err
				}
			}
			if keyBytes > 0 {
				if useArenaPool {
					arena, pooledArena = allocPooledPrebuiltArena(keyBytes, arenaBucket, arenaCap)
				} else {
					arena = make([]byte, keyBytes)
				}
			}
			dst := j.staging[:n]
			off := 0
			strictSortedPoints := true
			firstNS := native[0].Namespace
			singleNS := true
			nsKindMask := uint8(0)
			var prevNS Namespace
			var prevKey string
			var prevPref8 uint64
			const maxNaturalEffectRuns = 32
			var (
				runEnds      [maxNaturalEffectRuns]int
				runCount     int
				runsOverflow bool
			)
			for i := range native {
				e := &native[i]
				k := e.Key
				kl := len(k)
				var owned string
				var curPref8 uint64
				if kl > 0 {
					prebuiltCopyKeyBytes(arena, off, k)
					owned = unsafe.String(&arena[off], kl)
					off += kl
					curPref8 = prebuiltBytesPrefix8(k)
				}
				ns := e.Namespace
				d := &dst[i]
				d.namespace = ns
				d.key = owned
				nsKindMask |= uint8(1) << ns.Kind
				if singleNS && ns != firstNS {
					singleNS = false
				}
				if i > 0 {
					var (
						dec bool
						eq  bool
					)
					if prevNS == ns {
						if curPref8 <= prevPref8 {
							if curPref8 < prevPref8 {
								dec = true
							} else if prevKey > owned {
								dec = true
							} else if prevKey == owned {
								eq = true
							}
						}
					} else if compareNamespace(prevNS, ns) > 0 {
						dec = true
					}
					if dec {
						strictSortedPoints = false
						if !runsOverflow {
							if runCount < maxNaturalEffectRuns {
								runEnds[runCount] = i
								runCount++
							} else {
								runsOverflow = true
							}
						}
					} else if eq {
						strictSortedPoints = false
					}
				}
				prevNS = ns
				prevKey = owned
				prevPref8 = curPref8
			}
			if !strictSortedPoints {
				if !runsOverflow {
					if runCount < maxNaturalEffectRuns {
						runEnds[runCount] = n
						runCount++
					} else {
						runsOverflow = true
					}
				}
				if !runsOverflow && runCount == 1 {
					dst = dedupSortedPointEffects(dst, dst)
				} else if !runsOverflow && runCount <= maxNaturalEffectRuns {
					dst = j.mergeSortedPointEffectRuns(dst, runEnds[:runCount], singleNS)
				} else {
					slices.SortFunc(dst, func(a, b effect) int {
						if a.namespace != b.namespace {
							if c := compareNamespace(a.namespace, b.namespace); c != 0 {
								return c
							}
						}
						return strings.Compare(a.key, b.key)
					})
					dst = dedupSortedPointEffects(dst, dst)
				}
				firstNS = dst[0].namespace
			}
			j.nextToken++
			j.pending = preparation{
				effects:         dst,
				arena:           arena,
				pooledArena:     pooledArena,
				arenaBucket:     arenaBucket,
				bytes:           charge,
				lease:           lease,
				token:           j.nextToken,
				allPoints:       true,
				pointNSKindMask: nsKindMask,
				pointSingleNS:   singleNS,
				pointFirstNS:    firstNS,
			}
			return Prepared{history: j, token: j.nextToken}, nil
		}
	}
	for i := range native {
		kind := native[i].Kind
		if kind < PointEffect || kind > CapacityBarrierEffect {
			return Prepared{}, ErrInvalidEffect
		}
	}
	n, collapse, reason, keyBytes := preparationShape(len(j.records), j.maxBytes, entries, ranges, barrier, native)
	effects := j.staging[:0]
	if collapse {
		addNamespace := func(ns Namespace) bool {
			for _, e := range effects {
				if e.namespace == ns {
					return true
				}
			}
			if len(effects) == len(j.records) {
				return false
			}
			effects = append(effects, effect{namespace: ns, barrier: true, barrierReason: reason})
			return true
		}
		if len(entries) != 0 || len(ranges) != 0 || barrier {
			addNamespace(Namespace{})
		}
		for _, e := range native {
			if !addNamespace(e.Namespace) {
				clear(effects)
				return Prepared{}, ErrEffectCapacity
			}
		}
		n = len(effects)
		keyBytes = 0
	}
	if n == 0 {
		return Prepared{}, nil
	}
	charge := uint64(n)*uint64(unsafe.Sizeof(effect{})) + keyBytes + 256
	if charge > j.maxBytes {
		clear(effects)
		return Prepared{}, ErrEffectCapacity
	}
	var lease Lease
	var err error
	inline := preparationInline(collapse, barrier, entries, ranges, native, keyBytes)
	if j.admit != nil && keyBytes != 0 && !inline {
		lease, err = j.admit(0, 0, keyBytes, 0, 0)
		if err != nil {
			clear(effects)
			return Prepared{}, err
		}
	}
	j.pending = preparation{effects: effects, bytes: charge, lease: lease, inline: inline}
	if !collapse {
		var arena []byte
		if inline {
			arena = j.pending.inlineKey[:keyBytes]
		} else {
			arena = make([]byte, keyBytes)
		}
		off := 0
		own := func(key []byte) string {
			copy(arena[off:], key)
			part := arena[off : off+len(key)]
			off += len(key)
			if len(part) == 0 {
				return ""
			}
			return unsafe.String(unsafe.SliceData(part), len(part))
		}
		if barrier {
			j.pending.effects = append(j.pending.effects, effect{barrier: true, barrierReason: barrierLogicalReplacement})
		}
		for _, e := range entries {
			if e.Type == batch.OpDeleteRange {
				if !batch.IsDeleteRangeNoop(e.Key, e.Value) {
					j.pending.effects = append(j.pending.effects, effect{key: own(e.Key), end: own(e.Value), rangeEffect: true, endBounded: e.Value != nil})
				}
			} else {
				j.pending.effects = append(j.pending.effects, effect{key: own(e.Key)})
			}
		}
		for _, r := range ranges {
			if !batch.IsDeleteRangeNoop(r.Start, r.End) {
				j.pending.effects = append(j.pending.effects, effect{key: own(r.Start), end: own(r.End), rangeEffect: true, endBounded: r.End != nil})
			}
		}
		for _, e := range native {
			switch e.Kind {
			case PointEffect:
				j.pending.effects = append(j.pending.effects, effect{namespace: e.Namespace, key: own(e.Key)})
			case RangeEffect:
				if !batch.IsDeleteRangeNoop(e.Key, e.End) {
					j.pending.effects = append(j.pending.effects, effect{namespace: e.Namespace, key: own(e.Key), end: own(e.End), rangeEffect: true, endBounded: e.End != nil})
				}
			case BarrierEffect:
				j.pending.effects = append(j.pending.effects, effect{namespace: e.Namespace, barrier: true, barrierReason: barrierLogicalReplacement})
			case CapacityBarrierEffect:
				j.pending.effects = append(j.pending.effects, effect{namespace: e.Namespace, barrier: true, barrierReason: barrierEffectCapacity})
			}
		}
	}
	// Points precede ranges/barriers for the existing chunk binary search. Within
	// points use the explicit namespace tuple and then canonical byte ordering.
	// Bulk native inserts already emit strictly sorted point effects; skip the
	// O(N log N) sort and deduplication pass when that holds.
	strictSortedPoints := true
	for i, e := range j.pending.effects {
		if e.rangeEffect || e.barrier {
			strictSortedPoints = false
			break
		}
		if i > 0 {
			prev := j.pending.effects[i-1]
			c := compareNamespace(prev.namespace, e.namespace)
			if c > 0 || (c == 0 && prev.key >= e.key) {
				strictSortedPoints = false
				break
			}
		}
	}
	if !strictSortedPoints {
		slices.SortFunc(j.pending.effects, func(a, b effect) int {
			ap, bp := !a.rangeEffect && !a.barrier, !b.rangeEffect && !b.barrier
			if ap != bp {
				if ap {
					return -1
				}
				return 1
			}
			if c := compareNamespace(a.namespace, b.namespace); c != 0 {
				return c
			}
			return strings.Compare(a.key, b.key)
		})
		out := j.pending.effects[:0]
		for _, e := range j.pending.effects {
			if e.rangeEffect || e.barrier || len(out) == 0 || out[len(out)-1].namespace != e.namespace || out[len(out)-1].key != e.key {
				out = append(out, e)
			}
		}
		clear(j.pending.effects[len(out):])
		j.pending.effects = out
	}
	if len(j.pending.effects) == 0 {
		j.clearPending(true)
		return Prepared{}, nil
	}
	j.nextToken++
	j.pending.token = j.nextToken
	return Prepared{history: j, token: j.nextToken}, nil
}

// Install consumes the capability once. A stale copied capability cannot
// publish or cancel a later reservation. Actual accepted callers retain their
// serialized live capability through this nonallocating installation.
func (j *History) Install(p Prepared, seq uint64) bool {
	if p.history != j || !p.Valid() {
		return false
	}
	if j.pending.inline {
		bytes := j.pending.bytes
		if j.count > 0 && (j.logicalCount+1 > len(j.records) || j.count+1 > len(j.records) || j.bytes > j.maxBytes-bytes) {
			j.evictForInstall(1, 1, bytes, false)
		}
		probeKey := j.staging[0].key
		index := j.index
		indexMask := uint32(len(index) - 1)
		shardMask := j.shardMask
		fullHash := maphash.String(j.seed, probeKey)
		globalHome := uint32(fullHash) & indexMask
		base := globalHome &^ shardMask
		shardIdx := base >> j.shardShift
		wantTagHomeNS := packLatestTagHomeNS(globalHome, fullHash, 0)
		i := globalHome
		var found bool
		for {
			ent := &index[i]
			if ent.seq == 0 {
				break
			}
			if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == probeKey {
				found = true
				break
			}
			i = base | ((i + 1) & shardMask)
		}
		if !found && j.shards[shardIdx].count >= shardMask {
			j.convertToSingleShard()
			shardMask = j.shardMask
			base = 0
			shardIdx = 0
			i = globalHome
			for index[i].seq != 0 {
				i = (i + 1) & shardMask
			}
		}
		recordMask := len(j.records) - 1
		slot := (j.head + j.count) & recordMask
		record := &j.records[slot]
		keyLen := len(probeKey)
		*record = mutation{
			seq:          seq,
			chunkEnd:     slot,
			releaseBytes: bytes,
			indexSlot:    -1,
		}
		var key string
		if keyLen != 0 {
			copy(record.inlineKey[:keyLen], j.pending.inlineKey[:keyLen])
			key = unsafe.String(&record.inlineKey[0], keyLen)
			record.key = key
		}
		j.count++
		j.logicalCount++
		j.bytes += bytes
		if !found {
			j.shards[shardIdx].count++
			j.points++
		} else {
			j.records[index[i].recordSlot()].indexSlot = -1
		}
		if seq > j.pointsMaxSeq {
			j.pointsMaxSeq = seq
		}
		index[i] = latest{
			key:  key,
			seq:  seq,
			meta: packLatestMeta(wantTagHomeNS, int32(slot)),
		}
		record.indexSlot = int32(i)
		j.staging[0] = effect{}
		j.pending = preparation{}
		return true
	}
	// Preparation owns all new backing before final validation, but cannot
	// expire another transaction or discard accepted evidence. Only an accepted
	// installation retires old records. Callers keep writer exclusion here and
	// invoke Install outside the view-install latch; lease release may lock.
	var pointCount int
	totalEffects := len(j.pending.effects)
	if j.pending.prebuilt != nil {
		pointCount = j.pending.prebuilt.pointCount
		totalEffects = j.pending.prebuilt.effectCount()
	} else if j.pending.allPoints {
		pointCount = totalEffects
	} else {
		pointCount = len(j.pending.effects)
		for pointCount > 0 && (j.pending.effects[pointCount-1].rangeEffect || j.pending.effects[pointCount-1].barrier) {
			pointCount--
		}
	}
	needBulkSlot := pointCount >= bulkPointChunkThreshold && len(j.bulkChunks) > 0
	externalBulk := j.pending.prebuilt != nil && needBulkSlot
	physicalNeeded := totalEffects
	if externalBulk {
		physicalNeeded = 1 + (totalEffects - pointCount)
	}
	if j.count > 0 && (j.logicalCount+totalEffects > len(j.records) || j.count+physicalNeeded > len(j.records) || j.bytes > j.maxBytes-j.pending.bytes || (needBulkSlot && j.bulkCount >= len(j.bulkChunks))) {
		j.evictForInstall(totalEffects, physicalNeeded, j.pending.bytes, needBulkSlot)
	}
	recordMask := len(j.records) - 1
	indexMask := uint32(len(j.index) - 1)
	end := (j.head + j.count + physicalNeeded - 1) & recordMask
	j.bytes += j.pending.bytes
	if externalBulk {
		// PrebuiltEffects already holds sorted, immutable point data and
		// precomputed namespace metadata from off-lock construction. Retaining a
		// reference in one ring slot + one bulkPointChunk installs and evicts
		// large native batches in O(1) time under writer exclusion.
		pb := j.pending.prebuilt
		pb.retainRef()
		slot := (j.head + j.count) & recordMask
		bulkSlot := (j.bulkHead + j.bulkCount) & (len(j.bulkChunks) - 1)
		j.records[slot] = mutation{seq: seq, chunkEnd: end, indexSlot: bulkExternalSlot, bulkSlot: int32(bulkSlot)}
		j.count++
		j.logicalCount += pointCount
		var external []effect
		if pb.compactPoints == nil {
			external = pb.effects[:pointCount]
		}
		j.bulkChunks[bulkSlot] = bulkPointChunk{
			seq:         seq,
			startSlot:   int32(slot),
			pointsCount: int32(pointCount),
			nsKindMask:  pb.pointNSKindMask,
			singleNS:    pb.pointSingleNS,
			ns:          pb.pointFirstNS,
			external:    external,
			prebuilt:    pb,
		}
		j.bulkCount++
		j.bulkPoints += pointCount
		j.bulkMaxSeq = seq
		if pb.compactPoints == nil {
			for _, e := range j.pending.effects[pointCount:] {
				slot := (j.head + j.count) & recordMask
				j.records[slot] = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
				j.count++
				j.logicalCount++
				if e.barrier {
					if e.namespace == (Namespace{}) {
						j.barrierSeq = seq
					}
					j.rangeSeq = seq
					switch e.barrierReason {
					case barrierEffectCapacity:
						j.barriers.EffectCapacity++
					case barrierByteCapacity:
						j.barriers.ByteCapacity++
					case barrierLogicalReplacement:
						j.barriers.LogicalReplacement++
					}
				} else if e.rangeEffect {
					j.ranges++
					j.rangeSeq = seq
				}
			}
		}
	} else if needBulkSlot && j.bulkCount < len(j.bulkChunks) {
		// PrepareEffects strictly sorts all point effects by (namespace, key)
		// before any ranges/barriers. Recording one sorted bulk chunk avoids
		// O(N) hash-table inserts on install and O(N) backward-shift deletes on
		// eviction while preserving exact point/range conflict detection via
		// O(log N) binary search over active chunks.
		// Note: externalBulk already handles j.pending.prebuilt != nil when
		// needBulkSlot is true, so j.pending.prebuilt is guaranteed nil here.
		chunkStart := (j.head + j.count) & recordMask
		bulkSlot := (j.bulkHead + j.bulkCount) & (len(j.bulkChunks) - 1)
		effects := j.pending.effects[:pointCount]
		recordLen := len(j.records)
		firstPart := recordLen - chunkStart
		if firstPart > pointCount {
			firstPart = pointCount
		}
		var firstNS Namespace
		var singleNS bool
		var nsKindMask uint8
		arena := j.pending.arena
		useCompactArena := j.pending.allPoints && uint64(len(arena)) <= uint64(^uint32(0))
		var (
			nsRanges    [4]bulkNSRange
			numNSRanges uint8
		)
		if useCompactArena {
			firstNS = j.pending.pointFirstNS
			singleNS = j.pending.pointSingleNS
			nsKindMask = j.pending.pointNSKindMask
			var arenaBase uintptr
			if len(arena) > 0 {
				arenaBase = uintptr(unsafe.Pointer(unsafe.SliceData(arena)))
			}
			bSlot := int32(bulkSlot)
			nsOverflow := false
			trackNS := func(idx int, ns Namespace, off, kl uint32) {
				if nsOverflow {
					return
				}
				if numNSRanges == 0 || nsRanges[numNSRanges-1].ns != ns {
					if int(numNSRanges) >= len(nsRanges) {
						nsOverflow = true
						numNSRanges = 0
						return
					}
					nsRanges[numNSRanges] = bulkNSRange{
						ns:     ns,
						start:  int32(idx),
						end:    int32(idx + 1),
						minOff: off,
						minLen: kl,
						maxOff: off,
						maxLen: kl,
					}
					numNSRanges++
				} else {
					nr := &nsRanges[numNSRanges-1]
					nr.end = int32(idx + 1)
					nr.maxOff = off
					nr.maxLen = kl
				}
			}
			recs1 := j.records[chunkStart : chunkStart+firstPart]
			src1 := effects[:firstPart]
			for i := range recs1 {
				rec := &recs1[i]
				e := &src1[i]
				rec.namespace = e.namespace
				rec.seq = seq
				rec.chunkEnd = end
				rec.indexSlot = bulkIndexSlot
				rec.bulkSlot = bSlot
				kl := uint32(len(e.key))
				var off uint32
				if kl > 0 {
					off = uint32(uintptr(unsafe.Pointer(unsafe.StringData(e.key))) - arenaBase)
				}
				binary.LittleEndian.PutUint32(rec.inlineKey[0:4], off)
				binary.LittleEndian.PutUint32(rec.inlineKey[4:8], kl)
				if !singleNS {
					trackNS(i, e.namespace, off, kl)
				}
			}
			if firstPart < pointCount {
				recs2 := j.records[:pointCount-firstPart]
				src2 := effects[firstPart:]
				for i := range recs2 {
					rec := &recs2[i]
					e := &src2[i]
					rec.namespace = e.namespace
					rec.seq = seq
					rec.chunkEnd = end
					rec.indexSlot = bulkIndexSlot
					rec.bulkSlot = bSlot
					kl := uint32(len(e.key))
					var off uint32
					if kl > 0 {
						off = uint32(uintptr(unsafe.Pointer(unsafe.StringData(e.key))) - arenaBase)
					}
					binary.LittleEndian.PutUint32(rec.inlineKey[0:4], off)
					binary.LittleEndian.PutUint32(rec.inlineKey[4:8], kl)
					if !singleNS {
						trackNS(firstPart+i, e.namespace, off, kl)
					}
				}
			}
			if singleNS && pointCount > 0 {
				firstRec := &j.records[chunkStart]
				lastRec := &j.records[(chunkStart+pointCount-1)&recordMask]
				nsRanges[0] = bulkNSRange{
					ns:     firstNS,
					start:  0,
					end:    int32(pointCount),
					minOff: binary.LittleEndian.Uint32(firstRec.inlineKey[0:4]),
					minLen: binary.LittleEndian.Uint32(firstRec.inlineKey[4:8]),
					maxOff: binary.LittleEndian.Uint32(lastRec.inlineKey[0:4]),
					maxLen: binary.LittleEndian.Uint32(lastRec.inlineKey[4:8]),
				}
				numNSRanges = 1
			}
		} else {
			firstNS = effects[0].namespace
			singleNS = true
			bSlot := int32(bulkSlot)
			recs1 := j.records[chunkStart : chunkStart+firstPart]
			src1 := effects[:firstPart]
			for i := range recs1 {
				rec := &recs1[i]
				e := &src1[i]
				rec.namespace = e.namespace
				rec.key = e.key
				rec.seq = seq
				rec.chunkEnd = end
				rec.indexSlot = bulkIndexSlot
				rec.bulkSlot = bSlot
				nsKindMask |= uint8(1) << e.namespace.Kind
				if singleNS && e.namespace != firstNS {
					singleNS = false
				}
			}
			if firstPart < pointCount {
				recs2 := j.records[:pointCount-firstPart]
				src2 := effects[firstPart:]
				for i := range recs2 {
					rec := &recs2[i]
					e := &src2[i]
					rec.namespace = e.namespace
					rec.key = e.key
					rec.seq = seq
					rec.chunkEnd = end
					rec.indexSlot = bulkIndexSlot
					rec.bulkSlot = bSlot
					nsKindMask |= uint8(1) << e.namespace.Kind
					if singleNS && e.namespace != firstNS {
						singleNS = false
					}
				}
			}
		}
		j.count += pointCount
		j.logicalCount += pointCount
		if useCompactArena {
			j.bulkChunks[bulkSlot] = bulkPointChunk{
				seq:          seq,
				startSlot:    int32(chunkStart),
				pointsCount:  int32(pointCount),
				nsKindMask:   nsKindMask,
				numNSRanges:  numNSRanges,
				singleNS:     singleNS,
				compactArena: true,
				arenaBucket:  j.pending.arenaBucket,
				ns:           firstNS,
				nsRanges:     nsRanges,
				arena:        arena,
				pooledArena:  j.pending.pooledArena,
			}
			j.pending.pooledArena = nil
		} else {
			j.pending.pooledArena = nil
			j.bulkChunks[bulkSlot] = bulkPointChunk{
				seq:         seq,
				startSlot:   int32(chunkStart),
				pointsCount: int32(pointCount),
				nsKindMask:  nsKindMask,
				singleNS:    singleNS,
				ns:          firstNS,
			}
		}
		j.bulkCount++
		j.bulkPoints += pointCount
		j.bulkMaxSeq = seq
		if pointCount < totalEffects {
			for _, e := range j.pending.effects[pointCount:] {
				slot := (j.head + j.count) & recordMask
				j.records[slot] = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
				j.count++
				j.logicalCount++
				if e.barrier {
					if e.namespace == (Namespace{}) {
						j.barrierSeq = seq
					}
					j.rangeSeq = seq
					switch e.barrierReason {
					case barrierEffectCapacity:
						j.barriers.EffectCapacity++
					case barrierByteCapacity:
						j.barriers.ByteCapacity++
					case barrierLogicalReplacement:
						j.barriers.LogicalReplacement++
					}
				} else if e.rangeEffect {
					j.ranges++
					j.rangeSeq = seq
				}
			}
		}
	} else {
		pb := j.pending.prebuilt
		compact := pb != nil && pb.compactPoints != nil
		if compact {
			pb.arenaLeaked.Store(true)
		}
		index := j.index
		shardMask := j.shardMask
		var cachedNS Namespace
		var cachedNSID uint16
		var cachedNSHash uint64
		hasCachedNS := false
		for idx := 0; idx < totalEffects; idx++ {
			var e effect
			if compact {
				e = pb.effectAt(idx)
			} else {
				e = j.pending.effects[idx]
			}
			if e.barrier || e.rangeEffect {
				slot := (j.head + j.count) & recordMask
				j.records[slot] = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
				j.count++
				j.logicalCount++
				if e.barrier {
					if e.namespace == (Namespace{}) {
						j.barrierSeq = seq
					}
					j.rangeSeq = seq
					switch e.barrierReason {
					case barrierEffectCapacity:
						j.barriers.EffectCapacity++
					case barrierByteCapacity:
						j.barriers.ByteCapacity++
					case barrierLogicalReplacement:
						j.barriers.LogicalReplacement++
					}
				} else {
					j.ranges++
					j.rangeSeq = seq
				}
				continue
			}
			if !hasCachedNS || e.namespace != cachedNS {
				cachedNS = e.namespace
				cachedNSID, cachedNSHash = j.internNamespace(e.namespace)
				hasCachedNS = true
			}
			fullHash := maphash.String(j.seed, e.key) ^ cachedNSHash
			globalHome := uint32(fullHash) & indexMask
			base := globalHome &^ shardMask
			shardIdx := base >> j.shardShift
			wantTagHomeNS := packLatestTagHomeNS(globalHome, fullHash, cachedNSID)
			i := globalHome
			var found bool
			for {
				ent := &index[i]
				if ent.seq == 0 {
					break
				}
				if ent.meta&latestTagHomeNSMask == wantTagHomeNS && ent.key == e.key {
					found = true
					break
				}
				i = base | ((i + 1) & shardMask)
			}
			if !found && j.shards[shardIdx].count >= shardMask {
				j.convertToSingleShard()
				shardMask = j.shardMask
				base = 0
				shardIdx = 0
				i = globalHome
				for index[i].seq != 0 {
					i = (i + 1) & shardMask
				}
			}
			slot := (j.head + j.count) & recordMask
			record := &j.records[slot]
			*record = mutation{effect: e, seq: seq, chunkEnd: end, indexSlot: -1}
			j.count++
			j.logicalCount++
			if !found {
				j.shards[shardIdx].count++
				j.points++
			} else {
				j.records[index[i].recordSlot()].indexSlot = -1
			}
			if seq > j.pointsMaxSeq {
				j.pointsMaxSeq = seq
			}
			index[i] = latest{
				key:  e.key,
				seq:  seq,
				meta: packLatestMeta(wantTagHomeNS, int32(slot)),
			}
			record.indexSlot = int32(i)
		}
	}
	j.records[end].releaseBytes = j.pending.bytes
	j.records[end].lease = j.pending.lease
	j.clearPending(false)
	return true
}
func (j *History) Check(start uint64) error {
	if j != nil && start < j.floor {
		return ErrTooOld
	}
	return nil
}

// BarrierConflict is called once per validation after Check has distinguished
// history expiry. Callers serialize it with accepted publication.
func (j *History) BarrierConflict(start uint64) bool {
	if j != nil && start >= j.floor && j.barrierSeq > start {
		j.barriers.Conflicts++
		return true
	}
	return false
}
func (j *History) BarrierStats() BarrierStats {
	if j == nil {
		return BarrierStats{}
	}
	s := j.barriers
	s.Active = j.barrierSeq > j.floor
	return s
}

// firstNewer searches logical FIFO order even when physical storage wraps.
// Old retained effects are irrelevant to validation of a newer opening view.
func (j *History) firstNewer(start uint64) int {
	mask := len(j.records) - 1
	lo, hi := 0, j.count
	for lo < hi {
		mid := lo + (hi-lo)/2
		if j.records[(j.head+mid)&mask].seq <= start {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// A command occupies one contiguous logical ring span. Its physical final slot
// is unique among retained commands: reusing it first evicts the old command.
// Prepare places sorted points before native ranges, so both boundaries can be
// found without inspecting a large unrelated point chunk entry by entry.
func (j *History) chunkBounds(begin int) (pointsEnd, end int) {
	mask := len(j.records) - 1
	endSlot := j.records[(j.head+begin)&mask].chunkEnd
	lo, hi := begin+1, j.count
	for lo < hi {
		mid := lo + (hi-lo)/2
		if j.records[(j.head+mid)&mask].chunkEnd == endSlot {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	end = lo
	lo, hi = begin, end
	for lo < hi {
		mid := lo + (hi-lo)/2
		e := &j.records[(j.head+mid)&mask]
		if !e.rangeEffect && !e.barrier {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, end
}
func (j *History) pointWrittenAfter(start uint64, namespace Namespace, key string) bool {
	if j.points > 0 && j.pointsMaxSeq > start && j.lookupLatestSeq(namespace, key) > start {
		return true
	}
	if j.bulkCount == 0 || j.bulkMaxSeq <= start {
		return false
	}
	nsBit := uint8(1) << namespace.Kind
	recordMask := len(j.records) - 1
	bulkMask := len(j.bulkChunks) - 1
	for idx := j.bulkCount - 1; idx >= 0; idx-- {
		ch := &j.bulkChunks[(j.bulkHead+idx)&bulkMask]
		if ch.seq <= start {
			break
		}
		if nsBit != 0 && ch.nsKindMask&nsBit == 0 {
			continue
		}
		if ch.singleNS && ch.ns != namespace {
			continue
		}
		if ch.prebuilt != nil && ch.prebuilt.compactPoints != nil {
			pb := ch.prebuilt
			var nr prebuiltNSRange
			if ch.singleNS {
				nr = pb.nsRanges[0]
			} else {
				var ok bool
				nr, ok = pb.findNSRange(namespace)
				if !ok {
					continue
				}
			}
			pts := pb.compactPoints[nr.start:nr.end]
			if len(pts) == 0 || key < pb.keyAt(pts[0]) || key > pb.keyAt(pts[len(pts)-1]) {
				continue
			}
			lo, hi := 0, len(pts)
			for lo < hi {
				mid := lo + (hi-lo)/2
				if pb.keyAt(pts[mid]) < key {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo < len(pts) && pb.keyAt(pts[lo]) == key {
				return true
			}
			continue
		}
		if ch.external != nil {
			effs := ch.external[:ch.pointsCount]
			lo, hi := 0, len(effs)
			for lo < hi {
				mid := lo + (hi-lo)/2
				e := &effs[mid]
				c := compareNamespace(e.namespace, namespace)
				if c < 0 || (c == 0 && e.key < key) {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo < len(effs) {
				e := &effs[lo]
				if e.namespace == namespace && e.key == key {
					return true
				}
			}
			continue
		}
		if ch.compactArena {
			base := int(ch.startSlot)
			if ch.numNSRanges > 0 {
				foundNR := false
				var nr bulkNSRange
				for rIdx := uint8(0); rIdx < ch.numNSRanges; rIdx++ {
					if ch.nsRanges[rIdx].ns == namespace {
						nr = ch.nsRanges[rIdx]
						foundNR = true
						break
					}
				}
				if !foundNR {
					continue
				}
				if key < ch.arenaKey(nr.minOff, nr.minLen) || key > ch.arenaKey(nr.maxOff, nr.maxLen) {
					continue
				}
				lo, hi := int(nr.start), int(nr.end)
				for lo < hi {
					mid := lo + (hi-lo)/2
					rec := &j.records[(base+mid)&recordMask]
					if ch.compactKeyAt(rec) < key {
						lo = mid + 1
					} else {
						hi = mid
					}
				}
				if lo < int(nr.end) {
					rec := &j.records[(base+lo)&recordMask]
					if ch.compactKeyAt(rec) == key {
						return true
					}
				}
				continue
			}
			lo, hi := 0, int(ch.pointsCount)
			for lo < hi {
				mid := lo + (hi-lo)/2
				rec := &j.records[(base+mid)&recordMask]
				c := compareNamespace(rec.namespace, namespace)
				if c < 0 || (c == 0 && ch.compactKeyAt(rec) < key) {
					lo = mid + 1
				} else {
					hi = mid
				}
			}
			if lo < int(ch.pointsCount) {
				rec := &j.records[(base+lo)&recordMask]
				if rec.namespace == namespace && ch.compactKeyAt(rec) == key {
					return true
				}
			}
			continue
		}
		lo, hi := 0, int(ch.pointsCount)
		base := int(ch.startSlot)
		for lo < hi {
			mid := lo + (hi-lo)/2
			rec := &j.records[(base+mid)&recordMask]
			c := compareNamespace(rec.namespace, namespace)
			if c < 0 || (c == 0 && rec.key < key) {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < int(ch.pointsCount) {
			rec := &j.records[(base+lo)&recordMask]
			if rec.namespace == namespace && rec.key == key {
				return true
			}
		}
	}
	return false
}

func unsafeStringView(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func (j *History) PointChanged(start uint64, key []byte) bool {
	return j.PointChangedIn(start, Namespace{}, key)
}
func (j *History) PointChangedIn(start uint64, namespace Namespace, key []byte) bool {
	if j == nil {
		return false
	}
	if start < j.floor || (namespace == (Namespace{}) && j.barrierSeq > start) {
		return true
	}
	keyView := unsafeStringView(key)
	if j.pointWrittenAfter(start, namespace, keyView) {
		return true
	}
	return j.pointCoveredByRangeStr(start, namespace, keyView)
}

func (j *History) pointCoveredByRange(start uint64, namespace Namespace, key []byte) bool {
	return j.pointCoveredByRangeStr(start, namespace, unsafeStringView(key))
}

func (j *History) pointCoveredByRangeStr(start uint64, namespace Namespace, key string) bool {
	if j.rangeSeq <= start {
		return false
	}
	mask := len(j.records) - 1
	for k := j.firstNewer(start); k < j.count; {
		pointsEnd, end := j.chunkBounds(k)
		for r := pointsEnd; r < end; r++ {
			e := &j.records[(j.head+r)&mask]
			if e.namespace == namespace && (e.barrier || e.rangeEffect && key >= e.key && (!e.endBounded || key < e.end)) {
				return true
			}
		}
		k = end
	}
	return false
}
func (j *History) RangeChanged(start uint64, lo, hi []byte) bool {
	return j.RangeChangedIn(start, Namespace{}, lo, hi)
}
func (j *History) RangeChangedIn(start uint64, namespace Namespace, lo, hi []byte) bool {
	if j == nil {
		return false
	}
	if start < j.floor || (namespace == (Namespace{}) && j.barrierSeq > start) {
		return true
	}
	if batch.IsDeleteRangeNoop(lo, hi) {
		return false
	}
	loView := unsafeStringView(lo)
	hiView := unsafeStringView(hi)
	mask := len(j.records) - 1
	nsBit := uint8(1) << namespace.Kind
	for k := j.firstNewer(start); k < j.count; {
		pointsEnd, end := j.chunkBounds(k)
		if k < pointsEnd && j.records[(j.head+k)&mask].indexSlot == bulkExternalSlot {
			ch := &j.bulkChunks[j.records[(j.head+k)&mask].bulkSlot]
			if (nsBit == 0 || ch.nsKindMask&nsBit != 0) && (!ch.singleNS || ch.ns == namespace) {
				if ch.prebuilt != nil && ch.prebuilt.compactPoints != nil {
					pb := ch.prebuilt
					var nr prebuiltNSRange
					ok := true
					if ch.singleNS {
						nr = pb.nsRanges[0]
					} else {
						nr, ok = pb.findNSRange(namespace)
					}
					if ok {
						pts := pb.compactPoints[nr.start:nr.end]
						lower, upper := 0, len(pts)
						for lower < upper {
							mid := lower + (upper-lower)/2
							if pb.keyAt(pts[mid]) < loView {
								lower = mid + 1
							} else {
								upper = mid
							}
						}
						if lower < len(pts) && (hi == nil || pb.keyAt(pts[lower]) < hiView) {
							return true
						}
					}
				} else {
					effs := ch.external[:ch.pointsCount]
					lower, upper := 0, len(effs)
					for lower < upper {
						mid := lower + (upper-lower)/2
						e := &effs[mid]
						c := compareNamespace(e.namespace, namespace)
						if c < 0 || c == 0 && e.key < loView {
							lower = mid + 1
						} else {
							upper = mid
						}
					}
					if lower < len(effs) {
						e := &effs[lower]
						if e.namespace == namespace && (hi == nil || e.key < hiView) {
							return true
						}
					}
				}
			}
		} else if k < pointsEnd && j.records[(j.head+k)&mask].indexSlot == bulkIndexSlot {
			ch := &j.bulkChunks[j.records[(j.head+k)&mask].bulkSlot]
			if (nsBit == 0 || ch.nsKindMask&nsBit != 0) && (!ch.singleNS || ch.ns == namespace) {
				lower, upper := k, pointsEnd
				if ch.compactArena {
					for lower < upper {
						mid := lower + (upper-lower)/2
						e := &j.records[(j.head+mid)&mask]
						c := compareNamespace(e.namespace, namespace)
						if c < 0 || c == 0 && ch.compactKeyAt(e) < loView {
							lower = mid + 1
						} else {
							upper = mid
						}
					}
					if lower < pointsEnd {
						e := &j.records[(j.head+lower)&mask]
						if e.namespace == namespace && (hi == nil || ch.compactKeyAt(e) < hiView) {
							return true
						}
					}
				} else {
					for lower < upper {
						mid := lower + (upper-lower)/2
						e := &j.records[(j.head+mid)&mask]
						c := compareNamespace(e.namespace, namespace)
						if c < 0 || c == 0 && e.key < loView {
							lower = mid + 1
						} else {
							upper = mid
						}
					}
					if lower < pointsEnd {
						e := &j.records[(j.head+lower)&mask]
						if e.namespace == namespace && (hi == nil || e.key < hiView) {
							return true
						}
					}
				}
			}
		} else {
			lower, upper := k, pointsEnd
			for lower < upper {
				mid := lower + (upper-lower)/2
				e := &j.records[(j.head+mid)&mask]
				c := compareNamespace(e.namespace, namespace)
				if c < 0 || c == 0 && e.key < loView {
					lower = mid + 1
				} else {
					upper = mid
				}
			}
			if lower < pointsEnd {
				e := &j.records[(j.head+lower)&mask]
				if e.namespace == namespace && (hi == nil || e.key < hiView) {
					return true
				}
			}
		}
		for r := pointsEnd; r < end; r++ {
			e := &j.records[(j.head+r)&mask]
			if e.namespace == namespace && (e.barrier || e.rangeEffect && (hi == nil || e.key < hiView) && (!e.endBounded || loView < e.end)) {
				return true
			}
		}
		k = end
	}
	return false
}
func (j *History) Counts() (points, ranges int, barrier bool) {
	if j == nil {
		return
	}
	return j.points + j.bulkPoints, j.ranges, j.barrierSeq > j.floor
}
func (j *History) State() (count int, bytes, floor uint64) {
	if j == nil {
		return
	}
	return j.logicalCount, j.bytes, j.floor
}
func dedupSortedPointEffects(dst, sorted []effect) []effect {
	n := len(sorted)
	out := dst[:0]
	for i := range sorted {
		e := &sorted[i]
		if len(out) == 0 || out[len(out)-1].namespace != e.namespace || out[len(out)-1].key != e.key {
			out = append(out, *e)
		}
	}
	for i := len(out); i < n; i++ {
		dst[i].key = ""
	}
	return out
}

const maxEffectMergeBufRetainCap = 24576

// mergeSortedPointEffectRuns merges 2..32 maximal non-decreasing runs in dst
// using bottom-up pairwise merge and returns dst[:outLen] deduplicated.
// Any retained scratch buffer is cleared before returning so effect.key strings
// never pin a previous wave's arena slice.
func (j *History) mergeSortedPointEffectRuns(dst []effect, runEnds []int, singleNS bool) []effect {
	n := len(dst)
	var buf []effect
	if cap(j.mergeBuf) >= n {
		buf = j.mergeBuf[:n]
	} else {
		buf = make([]effect, n)
		if cap(buf) <= maxEffectMergeBufRetainCap {
			j.mergeBuf = buf
		}
	}
	retainBuf := cap(j.mergeBuf) > 0 && unsafe.SliceData(j.mergeBuf) == unsafe.SliceData(buf)
	defer func() {
		if retainBuf {
			clear(buf)
		}
	}()

	var nextEnds [32]int
	curEnds := runEnds
	src := dst
	tmp := buf

	for len(curEnds) > 1 {
		outRuns := 0
		rStart := 0
		for r := 0; r < len(curEnds); r += 2 {
			rMid := curEnds[r]
			if r+1 >= len(curEnds) {
				copy(tmp[rStart:rMid], src[rStart:rMid])
				nextEnds[outRuns] = rMid
				outRuns++
				rStart = rMid
				continue
			}
			rEnd := curEnds[r+1]
			i, k, w := rStart, rMid, rStart
			if singleNS {
				for i < rMid && k < rEnd {
					if src[i].key <= src[k].key {
						tmp[w] = src[i]
						i++
					} else {
						tmp[w] = src[k]
						k++
					}
					w++
				}
			} else {
				for i < rMid && k < rEnd {
					a := src[i]
					b := src[k]
					takeA := false
					if a.namespace == b.namespace {
						takeA = a.key <= b.key
					} else {
						takeA = compareNamespace(a.namespace, b.namespace) < 0
					}
					if takeA {
						tmp[w] = a
						i++
					} else {
						tmp[w] = b
						k++
					}
					w++
				}
			}
			if i < rMid {
				copy(tmp[w:rEnd], src[i:rMid])
			} else if k < rEnd {
				copy(tmp[w:rEnd], src[k:rEnd])
			}
			nextEnds[outRuns] = rEnd
			outRuns++
			rStart = rEnd
		}
		src, tmp = tmp, src
		curEnds = nextEnds[:outRuns]
	}
	return dedupSortedPointEffects(dst, src)
}

func (j *History) Close() {
	if j == nil {
		return
	}
	if len(j.records) > 0 {
		recordMask := len(j.records) - 1
		for k := 0; k < j.count; k++ {
			rec := &j.records[(j.head+k)&recordMask]
			if rec.seq > j.floor {
				j.floor = rec.seq
			}
			lease := rec.lease
			*rec = mutation{}
			if lease != nil {
				lease.Close()
			}
		}
	}
	if len(j.bulkChunks) > 0 {
		bulkMask := len(j.bulkChunks) - 1
		for k := 0; k < j.bulkCount; k++ {
			ch := &j.bulkChunks[(j.bulkHead+k)&bulkMask]
			if ch.seq > j.floor {
				j.floor = ch.seq
			}
			ch.prebuilt.releaseRef(false)
			putPooledPrebuiltArena(ch.pooledArena, ch.arenaBucket)
		}
	}
	j.head = 0
	j.count = 0
	j.logicalCount = 0
	j.points = 0
	j.ranges = 0
	j.bytes = 0
	if j.pending.token != 0 {
		j.clearPending(true)
	}
	j.records = nil
	j.index = nil
	j.shards = [latestShardCount]latestShard{}
	j.numShards = 0
	j.shardShift = 0
	j.shardMask = 0
	j.staging = nil
	j.mergeBuf = nil
	j.bulkChunks = nil
	j.bulkHead = 0
	j.bulkCount = 0
	j.bulkPoints = 0
	j.bulkMaxSeq = 0
	j.pointsMaxSeq = 0
	j.nsLen = 0
	j.nsInline = [16]nsEntry{}
	j.nsTable = nil
	j.nsIndex = nil
	j.admit = nil
	if j.lease != nil {
		j.lease.Close()
		j.lease = nil
	}
}
