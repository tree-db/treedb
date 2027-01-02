package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

// ============================================================================
// 2-Phase L2-Partitioned Dict-Key COUNT(DISTINCT) (e.g. ClickBench Q13, Q22)
// ============================================================================
//
// For single string-key GROUP BY queries with COUNT(DISTINCT int64) and zero or
// more sibling scalar aggregates (COUNT(*)/COUNT/SUM/AVG/MIN/MAX), maintaining
// per-worker global bytesKeyTypedGroupTables duplicates high-cardinality string
// dictionaries up to W times across workers (L3-blowing random misses) and pays
// a heavy Phase-2a cross-worker string-table merge + remap pass.
//
// This lock-free 2-phase architecture eliminates per-worker global string tables
// and cross-worker string-table merges completely:
//   - Phase 1 (parallel per-batch dict-code coalescing + hash-disjoint scatter):
//       1. For each dictionary-encoded batch, groups active dictionary codes in
//          a pooled O(1)-reset generation-stamped array (`codeMap[dictCode]`),
//          storing the 1st distinct int64 value inline in `activeCodes` and
//          chaining additional distinct values in a flat pointer-free node slab
//          (with consecutive + L1 `dictPairCache` dedup). Zero string hashing or
//          global hash-table lookups happen in the row loop.
//       2. At batch end, hashes each active dictionary string ONCE (`xxh3.Hash`)
//          and appends one compact pointer-free record
//          `[hash][keyLen][numVals][keyBytes][sibAggs...][vals...]`
//          into one of `numParts` (default 256) hash-disjoint worker-private
//          flat byte buffers (`h >> partShift`). Under tight `MaxMemoryBytes`,
//          buffers compact in place to O(unique) memory.
//   - Phase 2 (parallel L2-resident per-partition aggregation + parallel Top-K):
//       1. Workers dynamically claim non-empty partitions largest-first via
//          `atomic.Int64`. Each partition owns ~1/256 of the unique strings
//          (L2-resident!) in a pooled 4-byte-bucket `dictDistinctPhase2Table`.
//       2. Lazy `firstVals[gi]` promotion skips `pairFlatSet` completely for
//          single-distinct-value groups (the majority of high-cardinality tail
//          keys), promoting to `pairFlatSet` only when a 2nd distinct value
//          arrives for a group.
//       3. Evaluates HAVING and optional bounded Top-K (ORDER BY + LIMIT)
//          directly on borrowed values per partition so rejected groups allocate
//          zero bytes, then hands surviving owned tuples to finalizeGroupedTuples.

const (
	dictDistinctDefaultParts             = 128  // default L2-resident partitions for <= 32 workers
	dictDistinctMaxParts                 = 1024 // upper partition cap for 192+ core hosts (5.33 parts/worker at 192c)
	dictDistinctMaxGroupsPerTbl          = 1 << 24
	dictDistinctNullKeyLen               = math.MaxUint32
	dictDistinctDictRefKeyFlag           = uint32(1) << 31 // marks 8-byte (refID<<32 | code) dictRef payload; low 31 bits hold byte length
	dictDistinctMaxInlineKeyLen          = dictDistinctDictRefKeyFlag - 1
	dictDistinctKeyArenaChunkTag         = math.MaxUint32
	dictDistinctStrUnset                 = math.MaxUint32
	dictDistinctPartCompactMin           = 8192
	dictDistinctPartCompactBytes         = 1 << 20
	maxPooledDictDistinctWorkerBytes     = 8 << 20
	maxPooledDictDistinctCodeMapBytes    = 16 << 20 // 16 MiB per-field cap for pointer-free codeMap slab (8B/slot -> up to 2M dict codes)
	maxPooledDictDistinctCodeHashBytes   = 16 << 20 // 16 MiB per-field cap for pointer-free codeHash slab (16B/slot -> up to 1M dict codes)
	maxPooledDictDistinctOtherFieldBytes = 8 << 20  // 8 MiB per-field cap for activeCodes/valNodes/activeAggs/activeAggStrArena
	dictDistinctTightAllocThreshold      = 65536    // above 64K entries, grow by +12.5% rounded to 4K instead of 2x power-of-2
	dictDistinctTopKMaxKeep              = 65536

	// Phase-2 skew sub-sharding thresholds (for numSib == 0 pure COUNT(DISTINCT)
	// queries such as ClickBench Q10 where a handful of hot keys dominate).
	dictDistinctSkewMinPartBytes     = 256 << 10
	dictDistinctSkewMinBytesPerShard = 128 << 10
	dictDistinctSkewMinVals          = 1024
	dictDistinctSkewMaxShards        = 64

	// Minimum MaxMemoryBytes required before Phase-1 spill to disk activates.
	// Smaller budgets fail closed with ErrMemoryLimitExceeded directly.
	dictDistinctMinSpillBudget = int64(32 << 10)
)

var dictDistinctPairSetPool sync.Pool // *pairFlatSet

// acquireDictDistinctPairSet returns a pooled pairFlatSet when its backing
// capacity fits within maxBudget (supporting memory-bounded queries such as
// DefaultMaxMemoryBytes = 64 MiB without re-allocating/growing on every query).
func acquireDictDistinctPairSet(maxBudget, maxMem int64, usedMem, peakMem *atomic.Int64, heldBytes *int64) *pairFlatSet {
	if pooled := dictDistinctPairSetPool.Get(); pooled != nil {
		s := pooled.(*pairFlatSet)
		tblBytes := int64(cap(s.tags)) + int64(cap(s.slots))*16
		if tblBytes > 0 && (maxBudget <= 0 || tblBytes <= maxBudget) {
			if pairHashChargeMem(usedMem, peakMem, maxMem, tblBytes) {
				*heldBytes = tblBytes
				return s
			}
		}
		dictDistinctPairSetPool.Put(s)
	}
	return &pairFlatSet{}
}

func releaseDictDistinctPairSet(s *pairFlatSet, usedMem *atomic.Int64, heldBytes *int64) {
	if *heldBytes > 0 {
		usedMem.Add(-*heldBytes)
		*heldBytes = 0
	}
	if s == nil {
		return
	}
	if cap(s.tags) >= 64 && cap(s.tags) <= pairL2MaxPoolSlots && cap(s.slots) >= cap(s.tags) {
		s.active = 0
		s.count = 0
		s.limit = 0
		dictDistinctPairSetPool.Put(s)
	}
}

// dictDistinctPartForceDisable is an internal test-only toggle used by A/B
// benchmarks and parity tests to compare the 2-phase L2-partitioned dict-key
// executor against the legacy per-worker bytesKeyTypedGroupTable path.
var (
	dictDistinctPartForceDisable           atomic.Bool
	dictDistinctPartExecHits               atomic.Int64
	dictDistinctPartLastNumParts           atomic.Int64
	dictDistinctPartLastInitWorkers        atomic.Int64
	dictDistinctPartSpillEvents            atomic.Int64
	dictDistinctPhase2SkewForceDisable     atomic.Bool
	dictDistinctPhase2SkewMinBytesOverride atomic.Int64
	dictDistinctPhase2SkewLastShardedParts atomic.Int64
	dictDistinctPhase2SkewLastMaxShards    atomic.Int64
	dictDistinctPhase2SkewOOMFallbacks     atomic.Int64
	dictDistinctPhase2SkewInjectShardOOM   atomic.Bool
	dictDistinctPhase2SpillInjectRetryOOM  atomic.Bool
	dictDistinctPhase2SpillOOMRetries      atomic.Int64
	dictDistinctPhase2SkewOnMerge          atomic.Pointer[func(partIdx, shard int)]
)

func hasSingleKeyEqConstPred(fastFilter []columnarFastPred, keySlot int) bool {
	for i := range fastFilter {
		if fastFilter[i].slotIdx == keySlot && fastFilter[i].kind == colPredDictEq {
			return true
		}
	}
	return false
}

func chooseDictDistinctParts(workers int, maxMem int64) (numParts int, partShift uint) {
	if workers < 1 {
		workers = 1
	}
	p1Workers := phase1ScatterWorkers(workers)
	numParts = phase2TargetParts(workers, dictDistinctDefaultParts, dictDistinctMaxParts)
	if maxMem > 0 {
		budget := maxMem / 4
		for numParts > 16 && int64(p1Workers)*int64(numParts) > budget/512 {
			numParts >>= 1
		}
		if int64(p1Workers)*int64(numParts) > budget/512 {
			numParts = 16
			if int64(p1Workers)*16 > budget/256 {
				numParts = 1
			}
		}
	}
	partShift = uint(64 - bits.TrailingZeros(uint(numParts)))
	return numParts, partShift
}

// ============================================================================
// Phase-1 Per-Batch Coalescing Scratch (pooled, pointer-free)
// ============================================================================

type dictDistinctCodeSlot struct {
	gen   uint32
	entry int32
}

type dictDistinctHashSlot struct {
	gen  uint32
	_    uint32
	hash uint64
}

type dictDistinctActiveCode struct {
	code     int32 // dictCode >= 0, or -1 for NULL group key
	valCount uint32
	headVal  int32 // index into valNodes (-1 when valCount <= 1)
	firstVal int64 // 1st distinct value inline
}

type dictDistinctValNode struct {
	val  int64
	next int32
}

type dictDistinctBatchScratch struct {
	codeMap           []dictDistinctCodeSlot
	codeMapGen        uint32
	codeHash          []dictDistinctHashSlot
	codeHashGen       uint32
	activeCodes       []dictDistinctActiveCode
	valNodes          []dictDistinctValNode
	activeAggs        []typedAggAccum
	activeAggStrArena []byte
	nullActiveIdx     int32
	dpc               *dictPairCache
	partDedup         *partPairDedupTable
	hasLastDictPart   bool
	lastDictPartGen   uint64
	lastDictPartID    uint64
	lastDictPartIdx   int
	lastDictLen       int
	hasCodeHashPart   bool
	codeHashPartGen   uint64
	codeHashPartID    uint64
	codeHashPartIdx   int
	codeHashPartLen   int
	selRows           []int
	lutScratch        []uint8
	lutScratch2       []uint8
	accounted         int64
}

var dictDistinctScratchPool sync.Pool // *dictDistinctBatchScratch

func dictDistinctSlabAllocCap(dictLen int) int {
	if dictLen <= dictDistinctTightAllocThreshold {
		allocCap := 64
		for allocCap < dictLen {
			allocCap <<= 1
		}
		return allocCap
	}
	// Above 65,536 entries, avoid 2x power-of-2 over-allocation (e.g. 262,145 ->
	// 524,288) that silently blew past pool caps. Grow by +12.5% rounded up to
	// a 4,096-entry boundary, clamped to the next power of 2 so exact or near
	// power-of-2 dictionaries (e.g. 131,072) never grow larger than before.
	pow2Cap := 1 << bits.Len(uint(dictLen-1))
	allocCap := dictLen + dictLen/8
	const roundMask = 4096 - 1
	allocCap = (allocCap + roundMask) &^ roundMask
	if allocCap < dictLen {
		allocCap = dictLen
	}
	if pow2Cap >= dictLen && allocCap > pow2Cap {
		allocCap = pow2Cap
	}
	return allocCap
}

func acquireDictDistinctScratch(maxBudget int64) *dictDistinctBatchScratch {
	if maxBudget <= 0 || maxBudget >= 2<<20 {
		if p := dictDistinctScratchPool.Get(); p != nil {
			s := p.(*dictDistinctBatchScratch)
			if maxBudget <= 0 || s.approxBytes() <= maxBudget {
				s.activeCodes = s.activeCodes[:0]
				s.valNodes = s.valNodes[:0]
				s.activeAggs = s.activeAggs[:0]
				s.activeAggStrArena = s.activeAggStrArena[:0]
				s.selRows = s.selRows[:0]
				s.nullActiveIdx = -1
				s.hasLastDictPart = false
				s.hasCodeHashPart = false
				s.accounted = 0
				return s
			}
			dictDistinctScratchPool.Put(s)
		}
	}
	return &dictDistinctBatchScratch{nullActiveIdx: -1}
}

func releaseDictDistinctScratch(s *dictDistinctBatchScratch) {
	if s == nil {
		return
	}
	if s.dpc != nil {
		releaseDictPairCache(s.dpc)
		s.dpc = nil
	}
	if s.partDedup != nil {
		releasePartPairDedupTable(s.partDedup)
		s.partDedup = nil
	}
	// Drop only individual fields that exceed their per-field retention cap
	// rather than discarding the entire scratch struct (avoiding the >262K
	// dictLen silent pool-eviction cliff).
	if int64(cap(s.codeMap))*8 > maxPooledDictDistinctCodeMapBytes {
		s.codeMap = nil
		s.codeMapGen = 0
	}
	if int64(cap(s.codeHash))*16 > maxPooledDictDistinctCodeHashBytes {
		s.codeHash = nil
		s.codeHashGen = 0
	}
	if int64(cap(s.activeCodes))*24 > maxPooledDictDistinctOtherFieldBytes {
		s.activeCodes = nil
	} else {
		s.activeCodes = s.activeCodes[:0]
	}
	if int64(cap(s.valNodes))*16 > maxPooledDictDistinctOtherFieldBytes {
		s.valNodes = nil
	} else {
		s.valNodes = s.valNodes[:0]
	}
	if int64(cap(s.activeAggs))*40 > maxPooledDictDistinctOtherFieldBytes {
		s.activeAggs = nil
	} else {
		s.activeAggs = s.activeAggs[:0]
	}
	if int64(cap(s.activeAggStrArena)) > maxPooledDictDistinctOtherFieldBytes {
		s.activeAggStrArena = nil
	} else {
		s.activeAggStrArena = s.activeAggStrArena[:0]
	}
	if int64(cap(s.selRows))*intElemBytes > maxPooledSelRowsBytes {
		s.selRows = nil
	} else {
		s.selRows = s.selRows[:0]
	}
	if int64(cap(s.lutScratch)) > maxPooledColumnarSlabBytes {
		s.lutScratch = nil
	} else {
		s.lutScratch = s.lutScratch[:0]
	}
	if int64(cap(s.lutScratch2)) > maxPooledColumnarSlabBytes {
		s.lutScratch2 = nil
	} else {
		s.lutScratch2 = s.lutScratch2[:0]
	}
	s.nullActiveIdx = -1
	s.hasLastDictPart = false
	s.hasCodeHashPart = false
	s.accounted = 0
	if s.approxBytes() > 0 || cap(s.selRows) > 0 || cap(s.lutScratch) > 0 || cap(s.lutScratch2) > 0 {
		dictDistinctScratchPool.Put(s)
	}
}

func (s *dictDistinctBatchScratch) approxBytes() int64 {
	total := int64(cap(s.codeMap))*8 +
		int64(cap(s.codeHash))*16 +
		int64(cap(s.activeCodes))*24 +
		int64(cap(s.valNodes))*16 +
		int64(cap(s.activeAggs))*40 +
		int64(cap(s.activeAggStrArena))
	if s.partDedup != nil {
		total += partPairDedupBytes
	}
	return total
}

func (s *dictDistinctBatchScratch) nextCodeMap(dictLen int, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if dictLen <= 0 {
		return false
	}
	if cap(s.codeMap) >= dictLen {
		s.codeMap = s.codeMap[:dictLen]
		s.codeMapGen++
		if s.codeMapGen == 0 {
			clear(s.codeMap[:cap(s.codeMap)])
			s.codeMapGen = 1
		}
		return true
	}
	allocCap := dictDistinctSlabAllocCap(dictLen)
	if maxMem > 0 && int64(allocCap)*8 > maxMem/4 {
		allocCap = dictLen
	}
	oldBytes := int64(cap(s.codeMap)) * 8
	newBytes := int64(allocCap) * 8
	if maxMem > 0 && newBytes > maxMem/4 {
		return false
	}
	delta := newBytes - oldBytes
	if delta > 0 && curMem != nil {
		if !tryReserveAtomicMem(curMem, peakMem, delta, maxMem) {
			return false
		}
		s.accounted += delta
	}
	s.codeMap = make([]dictDistinctCodeSlot, dictLen, allocCap)
	s.codeMapGen = 1
	return true
}

func (s *dictDistinctBatchScratch) ensureCodeHash(dictLen int, gen, partID uint64, partIdx int, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if dictLen <= 0 {
		return false
	}
	sameHashPart := s.hasCodeHashPart &&
		(gen != 0 || partID != 0) &&
		s.codeHashPartGen == gen &&
		s.codeHashPartID == partID &&
		s.codeHashPartIdx == partIdx &&
		s.codeHashPartLen == dictLen
	if sameHashPart && len(s.codeHash) == dictLen && s.codeHashGen != 0 {
		return true
	}
	if cap(s.codeHash) >= dictLen {
		s.codeHash = s.codeHash[:dictLen]
		s.codeHashGen++
		if s.codeHashGen == 0 {
			clear(s.codeHash[:cap(s.codeHash)])
			s.codeHashGen = 1
		}
		s.hasCodeHashPart = true
		s.codeHashPartGen = gen
		s.codeHashPartID = partID
		s.codeHashPartIdx = partIdx
		s.codeHashPartLen = dictLen
		return true
	}
	allocCap := dictDistinctSlabAllocCap(dictLen)
	if maxMem > 0 && int64(allocCap)*16 > maxMem/4 {
		allocCap = dictLen
	}
	if maxMem > 0 && int64(allocCap)*16 > maxMem/4 {
		return false
	}
	oldBytes := int64(cap(s.codeHash)) * 16
	newBytes := int64(allocCap) * 16
	delta := newBytes - oldBytes
	if delta > 0 && curMem != nil {
		if !tryReserveAtomicMem(curMem, peakMem, delta, maxMem) {
			return false
		}
		s.accounted += delta
	}
	s.codeHash = make([]dictDistinctHashSlot, dictLen, allocCap)
	s.codeHashGen = 1
	s.hasCodeHashPart = true
	s.codeHashPartGen = gen
	s.codeHashPartID = partID
	s.codeHashPartIdx = partIdx
	s.codeHashPartLen = dictLen
	return true
}

func (s *dictDistinctBatchScratch) appendZeroAggs(numSib int) {
	if numSib == 0 {
		return
	}
	need := len(s.activeAggs) + numSib
	if cap(s.activeAggs) >= need {
		oldLen := len(s.activeAggs)
		s.activeAggs = s.activeAggs[:need]
		clear(s.activeAggs[oldLen:need])
		return
	}
	newCap := max(cap(s.activeAggs)*2, need)
	grown := make([]typedAggAccum, need, newCap)
	copy(grown, s.activeAggs)
	s.activeAggs = grown
}

// ============================================================================
// Wire Format Helpers for Sibling Aggregates & Partition Staging Buffers
// ============================================================================
//
// Record wire format in dictDistinctPartBuf.buf (little-endian, packed):
//   [0..8)                    hash     uint64
//   [8..12)                   keyLen   uint32 (dictDistinctNullKeyLen for NULL key)
//   [12..16)                  numVals  uint32
//   [16 .. 16+kbLen)          keyBytes []byte (0 bytes when NULL key)
//   [.. + sibBytes)           sibAggs  compact encoded sibling aggregates (if numSib > 0)
//   [.. + numVals*8)          vals     [numVals]int64 (little-endian)

func dictDistinctSibEncodedBytes(
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	aggs []typedAggAccum,
) int {
	n := 0
	for si, sp := range specs {
		switch kinds[si] {
		case sibKindCountOnly:
			n += 8
		case sibKindInt64:
			if sp.op == AggSum || sp.op == AggAvg {
				n += 24
			} else {
				n += 16
			}
		case sibKindFloat64:
			n += 24
		case sibKindString:
			n += 4
			if aggs[si].count > 0 {
				_, slen := aggs[si].strRange()
				n += int(slen)
			}
		}
	}
	return n
}

func encodeDictDistinctSibAggs(
	dst []byte,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	aggs []typedAggAccum,
	srcArena []byte,
) int {
	off := 0
	for si, sp := range specs {
		acc := &aggs[si]
		switch kinds[si] {
		case sibKindCountOnly:
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(acc.count))
			off += 8
		case sibKindInt64:
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(acc.count))
			if sp.op == AggSum || sp.op == AggAvg {
				binary.LittleEndian.PutUint64(dst[off+8:off+16], acc.sumLo)
				binary.LittleEndian.PutUint64(dst[off+16:off+24], uint64(acc.sumHi))
				off += 24
			} else {
				binary.LittleEndian.PutUint64(dst[off+8:off+16], uint64(acc.ext))
				off += 16
			}
		case sibKindFloat64:
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(acc.count))
			if sp.op == AggSum || sp.op == AggAvg {
				binary.LittleEndian.PutUint64(dst[off+8:off+16], acc.sumLo)
				binary.LittleEndian.PutUint64(dst[off+16:off+24], uint64(acc.sumHi))
			} else {
				binary.LittleEndian.PutUint64(dst[off+8:off+16], uint64(acc.ext))
				var fl uint64
				if acc.hasNaN {
					fl = 1
				}
				binary.LittleEndian.PutUint64(dst[off+16:off+24], fl)
			}
			off += 24
		case sibKindString:
			if acc.count == 0 {
				binary.LittleEndian.PutUint32(dst[off:off+4], dictDistinctStrUnset)
				off += 4
			} else {
				sOff, sLen := acc.strRange()
				binary.LittleEndian.PutUint32(dst[off:off+4], sLen)
				off += 4
				if sLen > 0 {
					copy(dst[off:off+int(sLen)], srcArena[sOff:sOff+sLen])
					off += int(sLen)
				}
			}
		}
	}
	return off
}

type dictDistinctPartBuf struct {
	buf            []byte           // active write slab (len = used, cap = slab cap)
	curRecs        int              // records in active slab
	curKind        uint8            // pool tier of active slab
	curRaw         any              // pooled array pointer for active slab
	chunks         []dictPooledSlab // completed sealed slabs (zero memmove on growth)
	recCount       int              // total records across chunks + buf
	valCount       int              // total distinct-candidate values across chunks + buf
	totalBytes     int              // total used bytes across chunks + buf
	capBytes       int64            // total allocated capacity across chunks + buf
	accounted      int64
	compactedRecs  int
	compactedBytes int
}

func (pb *dictDistinctPartBuf) approxBytes() int64 {
	return pb.capBytes
}

func (pb *dictDistinctPartBuf) projectedBytesAfterAppend(recSize, nextCap int) int64 {
	if len(pb.buf)+recSize <= cap(pb.buf) {
		return pb.capBytes
	}
	if len(pb.buf) == 0 && cap(pb.buf) > 0 {
		return pb.capBytes - int64(cap(pb.buf)) + int64(nextCap)
	}
	return pb.capBytes + int64(nextCap)
}

//go:noinline
func (pb *dictDistinctPartBuf) sealAndAllocSlab(wantCap int) {
	if len(pb.buf) > 0 {
		pb.chunks = append(pb.chunks, dictPooledSlab{
			data: pb.buf,
			recs: pb.curRecs,
			kind: pb.curKind,
			raw:  pb.curRaw,
		})
	} else if cap(pb.buf) > 0 {
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
	}
	data, kind, raw := acquireDictSlab(wantCap)
	pb.buf = data
	pb.curRecs = 0
	pb.curKind = kind
	pb.curRaw = raw
	pb.capBytes += int64(cap(data))
}

func (pb *dictDistinctPartBuf) releaseOverflow(curMem *atomic.Int64) {
	var freed int64
	for i := range pb.chunks {
		freed += int64(cap(pb.chunks[i].data))
		releaseDictSlab(pb.chunks[i].kind, pb.chunks[i].raw)
		pb.chunks[i] = dictPooledSlab{}
	}
	pb.chunks = pb.chunks[:0]
	if cap(pb.buf) > dictSlabTier2Size {
		freed += int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nil
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
	} else {
		pb.buf = pb.buf[:0]
	}
	pb.capBytes = int64(cap(pb.buf))
	if freed > 0 && pb.accounted > pb.capBytes {
		diff := pb.accounted - pb.capBytes
		if curMem != nil {
			curMem.Add(-diff)
		}
		pb.accounted = pb.capBytes
	}
	pb.curRecs = 0
	pb.recCount = 0
	pb.valCount = 0
	pb.totalBytes = 0
	pb.compactedRecs = 0
	pb.compactedBytes = 0
}

func (pb *dictDistinctPartBuf) releaseAll(curMem *atomic.Int64) {
	for i := range pb.chunks {
		releaseDictSlab(pb.chunks[i].kind, pb.chunks[i].raw)
		pb.chunks[i] = dictPooledSlab{}
	}
	pb.chunks = pb.chunks[:0]
	if pb.curRaw != nil {
		releaseDictSlab(pb.curKind, pb.curRaw)
	}
	if pb.accounted > 0 && curMem != nil {
		curMem.Add(-pb.accounted)
	}
	pb.buf = nil
	pb.curRecs = 0
	pb.curKind = dictSlabKindNone
	pb.curRaw = nil
	pb.recCount = 0
	pb.valCount = 0
	pb.totalBytes = 0
	pb.capBytes = 0
	pb.accounted = 0
	pb.compactedRecs = 0
	pb.compactedBytes = 0
}

func (pb *dictDistinctPartBuf) shrinkToFit() {
	if pb.recCount == 0 || pb.totalBytes == 0 {
		// Preserve pb.accounted so callers reconcile curMem via nb < pb.accounted.
		acc := pb.accounted
		pb.releaseAll(nil)
		pb.accounted = acc
		return
	}
	if len(pb.buf) == 0 && cap(pb.buf) > 0 {
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nil
		pb.curRecs = 0
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
		return
	}
	if cap(pb.buf) > len(pb.buf)+64 {
		nb := make([]byte, len(pb.buf))
		copy(nb, pb.buf)
		pb.capBytes -= int64(cap(pb.buf))
		releaseDictSlab(pb.curKind, pb.curRaw)
		pb.buf = nb
		pb.curKind = dictSlabKindNone
		pb.curRaw = nil
		pb.capBytes += int64(cap(nb))
	}
}

// appendCoalescedNoSibInline writes a non-null, zero-sibling-agg record
// directly into pb.buf when len(pb.buf)+recSize <= cap(pb.buf).
func (pb *dictDistinctPartBuf) appendCoalescedNoSibInline(
	h uint64,
	keyBytes []byte,
	ac *dictDistinctActiveCode,
	valNodes []dictDistinctValNode,
	recSize int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]

	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
	vc := ac.valCount
	binary.LittleEndian.PutUint32(dst[12:16], vc)
	off := 16
	if len(keyBytes) > 0 {
		off += copyShortNonOverlapping(dst[off:], keyBytes)
	}
	if vc == 1 {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(ac.firstVal))
	} else if vc > 1 {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(ac.firstVal))
		off += 8
		for ni := ac.headVal; ni >= 0; {
			nd := valNodes[ni]
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(nd.val))
			off += 8
			ni = nd.next
		}
	}
	pb.curRecs++
	pb.recCount++
	pb.valCount += int(vc)
	pb.totalBytes += recSize
}

// appendCoalescedRefNoSibInline writes a zero-copy 8-byte dictRef record for a
// non-null, zero-sibling-agg key directly into pb.buf when room is verified.
func (pb *dictDistinctPartBuf) appendCoalescedRefNoSibInline(
	h uint64,
	refCode uint64,
	strLen uint32,
	ac *dictDistinctActiveCode,
	valNodes []dictDistinctValNode,
	recSize int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]

	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], dictDistinctDictRefKeyFlag|strLen)
	vc := ac.valCount
	binary.LittleEndian.PutUint32(dst[12:16], vc)
	binary.LittleEndian.PutUint64(dst[16:24], refCode)
	off := 24
	if vc == 1 {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(ac.firstVal))
	} else if vc > 1 {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(ac.firstVal))
		off += 8
		for ni := ac.headVal; ni >= 0; {
			nd := valNodes[ni]
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(nd.val))
			off += 8
			ni = nd.next
		}
	}
	pb.curRecs++
	pb.recCount++
	pb.valCount += int(vc)
	pb.totalBytes += recSize
}

func (pb *dictDistinctPartBuf) appendCoalescedRefFast(
	h uint64,
	refCode uint64,
	strLen uint32,
	ac *dictDistinctActiveCode,
	valNodes []dictDistinctValNode,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	aggs []typedAggAccum,
	aggStrArena []byte,
	recSize int,
	wantCap int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	if cap(pb.buf) < need {
		if wantCap < recSize {
			wantCap = max(recSize, dictSlabTier0Size)
		}
		pb.sealAndAllocSlab(wantCap)
		oldLen = 0
		need = recSize
	}
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]

	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], dictDistinctDictRefKeyFlag|strLen)
	binary.LittleEndian.PutUint32(dst[12:16], ac.valCount)
	binary.LittleEndian.PutUint64(dst[16:24], refCode)
	off := 24
	if len(specs) > 0 {
		off += encodeDictDistinctSibAggs(dst[off:], specs, kinds, aggs, aggStrArena)
	}
	if ac.valCount == 1 {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(ac.firstVal))
	} else if ac.valCount > 1 {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(ac.firstVal))
		off += 8
		for ni := ac.headVal; ni >= 0; {
			nd := valNodes[ni]
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(nd.val))
			off += 8
			ni = nd.next
		}
	}
	pb.curRecs++
	pb.recCount++
	pb.valCount += int(ac.valCount)
	pb.totalBytes += recSize
}

func (pb *dictDistinctPartBuf) appendSliceValsRefChunked(
	h uint64,
	refCode uint64,
	strLen uint32,
	vals []int64,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	aggs []typedAggAccum,
	aggStrArena []byte,
	recSize int,
	wantCap int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	if cap(pb.buf) < need {
		if wantCap < recSize {
			wantCap = max(recSize, dictSlabTier0Size)
		}
		pb.sealAndAllocSlab(wantCap)
		oldLen = 0
		need = recSize
	}
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]

	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], dictDistinctDictRefKeyFlag|strLen)
	binary.LittleEndian.PutUint32(dst[12:16], uint32(len(vals)))
	binary.LittleEndian.PutUint64(dst[16:24], refCode)
	off := 24
	if len(specs) > 0 {
		off += encodeDictDistinctSibAggs(dst[off:], specs, kinds, aggs, aggStrArena)
	}
	for _, v := range vals {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(v))
		off += 8
	}
	pb.curRecs++
	pb.recCount++
	pb.valCount += len(vals)
	pb.totalBytes += recSize
}

func (pb *dictDistinctPartBuf) appendCoalescedFast(
	h uint64,
	keyBytes []byte,
	isNullKey bool,
	ac *dictDistinctActiveCode,
	valNodes []dictDistinctValNode,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	aggs []typedAggAccum,
	aggStrArena []byte,
	recSize int,
	wantCap int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	if cap(pb.buf) < need {
		if wantCap < recSize {
			wantCap = max(recSize, dictSlabTier0Size)
		}
		pb.sealAndAllocSlab(wantCap)
		oldLen = 0
		need = recSize
	}
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]

	binary.LittleEndian.PutUint64(dst[0:8], h)
	off := 16
	if isNullKey {
		binary.LittleEndian.PutUint32(dst[8:12], dictDistinctNullKeyLen)
	} else {
		binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
	}
	binary.LittleEndian.PutUint32(dst[12:16], ac.valCount)
	if !isNullKey && len(keyBytes) > 0 {
		off += copyShortNonOverlapping(dst[off:], keyBytes)
	}
	if len(specs) > 0 {
		off += encodeDictDistinctSibAggs(dst[off:], specs, kinds, aggs, aggStrArena)
	}
	if ac.valCount == 1 {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(ac.firstVal))
	} else if ac.valCount > 1 {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(ac.firstVal))
		off += 8
		for ni := ac.headVal; ni >= 0; {
			nd := valNodes[ni]
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(nd.val))
			off += 8
			ni = nd.next
		}
	}
	pb.curRecs++
	pb.recCount++
	pb.valCount += int(ac.valCount)
	pb.totalBytes += recSize
}

func (pb *dictDistinctPartBuf) appendSliceValsFast(
	h uint64,
	keyBytes []byte,
	isNullKey bool,
	vals []int64,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	aggs []typedAggAccum,
	aggStrArena []byte,
	recSize int,
) {
	wantCap := 0
	if len(pb.buf)+recSize > cap(pb.buf) {
		wantCap = max(recSize, dictSlabTier0Size)
	}
	pb.appendSliceValsChunked(h, keyBytes, isNullKey, vals, specs, kinds, aggs, aggStrArena, recSize, wantCap)
}

func (pb *dictDistinctPartBuf) appendSliceValsChunked(
	h uint64,
	keyBytes []byte,
	isNullKey bool,
	vals []int64,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	aggs []typedAggAccum,
	aggStrArena []byte,
	recSize int,
	wantCap int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	if cap(pb.buf) < need {
		if wantCap < recSize {
			wantCap = max(recSize, dictSlabTier0Size)
		}
		pb.sealAndAllocSlab(wantCap)
		oldLen = 0
		need = recSize
	}
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]

	binary.LittleEndian.PutUint64(dst[0:8], h)
	off := 16
	if isNullKey {
		binary.LittleEndian.PutUint32(dst[8:12], dictDistinctNullKeyLen)
	} else {
		binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
	}
	binary.LittleEndian.PutUint32(dst[12:16], uint32(len(vals)))
	if !isNullKey && len(keyBytes) > 0 {
		off += copyShortNonOverlapping(dst[off:], keyBytes)
	}
	if len(specs) > 0 {
		off += encodeDictDistinctSibAggs(dst[off:], specs, kinds, aggs, aggStrArena)
	}
	for _, v := range vals {
		binary.LittleEndian.PutUint64(dst[off:off+8], uint64(v))
		off += 8
	}
	pb.curRecs++
	pb.recCount++
	pb.valCount += len(vals)
	pb.totalBytes += recSize
}

type dictDistinctWorkerParts struct {
	parts          []dictDistinctPartBuf
	cachedCapBytes int64
}

var (
	dictDistinctWorkerPartsPool      = new(sync.Pool) // *dictDistinctWorkerParts (<= 128-part default tier)
	dictDistinctWorkerPartsTierPools [maxPhase2PartTiers]sync.Pool
)

func dictDistinctWorkerPartsPoolFor(numParts int) *sync.Pool {
	if numParts <= dictDistinctDefaultParts {
		return dictDistinctWorkerPartsPool
	}
	if tier := partTierIndex(numParts); tier >= 0 {
		return &dictDistinctWorkerPartsTierPools[tier]
	}
	return nil
}

func newDictDistinctWorkerParts(numParts int) *dictDistinctWorkerParts {
	return &dictDistinctWorkerParts{
		parts: make([]dictDistinctPartBuf, numParts),
	}
}

func acquireDictDistinctWorkerParts(numParts, maxWarmSlabCap int, perWorkerMemCap int64) *dictDistinctWorkerParts {
	if pool := dictDistinctWorkerPartsPoolFor(numParts); pool != nil {
		if p := pool.Get(); p != nil {
			wp := p.(*dictDistinctWorkerParts)
			if len(wp.parts) < numParts {
				for i := range wp.parts {
					wp.parts[i].releaseAll(nil)
				}
				allocLen := numParts
				if allocLen < dictDistinctDefaultParts {
					allocLen = dictDistinctDefaultParts
				}
				wp.parts = make([]dictDistinctPartBuf, allocLen)
			}
			var sum int64
			for i := 0; i < numParts; i++ {
				pb := &wp.parts[i]
				pb.buf = pb.buf[:0]
				pb.curRecs = 0
				pb.recCount = 0
				pb.valCount = 0
				pb.totalBytes = 0
				pb.compactedRecs = 0
				pb.compactedBytes = 0
				pb.capBytes = int64(cap(pb.buf))
				if cap(pb.buf) > maxWarmSlabCap || (perWorkerMemCap > 0 && sum+pb.capBytes > perWorkerMemCap) {
					pb.releaseAll(nil)
					continue
				}
				pb.accounted = pb.capBytes
				sum += pb.capBytes
			}
			for i := numParts; i < len(wp.parts); i++ {
				wp.parts[i].releaseAll(nil)
			}
			wp.cachedCapBytes = sum
			return wp
		}
	}
	allocLen := numParts
	if allocLen < dictDistinctDefaultParts {
		allocLen = dictDistinctDefaultParts
	}
	return newDictDistinctWorkerParts(allocLen)
}

func releaseDictDistinctWorkerParts(wp *dictDistinctWorkerParts, numParts int, curMem *atomic.Int64) {
	if wp == nil {
		return
	}
	limit := numParts
	if limit > len(wp.parts) {
		limit = len(wp.parts)
	}
	var total int64
	for i := 0; i < limit; i++ {
		pb := &wp.parts[i]
		if pb.accounted > 0 {
			if curMem != nil {
				curMem.Add(-pb.accounted)
			}
			pb.accounted = 0
		}
		pb.releaseOverflow(nil)
		if total+pb.capBytes > maxPooledDictDistinctWorkerBytes {
			pb.releaseAll(nil)
			continue
		}
		total += pb.capBytes
	}
	for i := limit; i < len(wp.parts); i++ {
		pb := &wp.parts[i]
		if pb.accounted > 0 {
			if curMem != nil {
				curMem.Add(-pb.accounted)
			}
			pb.accounted = 0
		}
		pb.releaseAll(nil)
	}
	wp.cachedCapBytes = total
	if len(wp.parts) == dictDistinctDefaultParts {
		dictDistinctWorkerPartsPool.Put(wp)
	} else if len(wp.parts) > dictDistinctDefaultParts {
		if pool := dictDistinctWorkerPartsPoolFor(len(wp.parts)); pool != nil {
			pool.Put(wp)
		}
	}
}

// ============================================================================
// Phase-2 L2-Resident Partition Aggregation Table (4-byte buckets, pooled)
// ============================================================================

type dictDistinctKeyMeta struct {
	hash   uint64
	off    uint32
	length uint32 // dictDistinctNullKeyLen for NULL key
}

type dictDistinctPhase2Table struct {
	buckets        []uint32 // 0 = empty; (tag8<<24)|idx with tag8 = (h>>46)&0xFF (clamped 0->1)
	keys           []dictDistinctKeyMeta
	keyChunk       []uint32 // parallel to keys: chunkIdx for zeroCopyChunks, uint32(refCode>>32) for dictRef, or dictDistinctKeyArenaChunkTag for keyArena
	keyArena       []byte
	zeroCopyChunks [][]byte // immutable Phase-1 slabs alive for current partition/compaction
	dictRefs       []radixDictRef
	dictReg        *radixDictRefRegistry
	distinctCounts []int64
	firstVals      []int64
	aggs           []typedAggAccum
	aggStrArena    []byte
	numSib         int
	limit          int
	accounted      int64
}

var dictDistinctPhase2TablePool sync.Pool // *dictDistinctPhase2Table

func acquireDictDistinctPhase2Table(initCap, numSib int, maxBudget int64) *dictDistinctPhase2Table {
	if p := dictDistinctPhase2TablePool.Get(); p != nil {
		t := p.(*dictDistinctPhase2Table)
		if maxBudget <= 0 || t.approxBytes() <= maxBudget {
			t.numSib = numSib
			t.accounted = 0
			t.reset()
			return t
		}
		dictDistinctPhase2TablePool.Put(t)
	}
	return newDictDistinctPhase2Table(initCap, numSib)
}

func releaseDictDistinctPhase2Table(t *dictDistinctPhase2Table) {
	if t == nil || t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	clear(t.zeroCopyChunks)
	t.zeroCopyChunks = t.zeroCopyChunks[:0]
	t.dictRefs = nil
	t.dictReg = nil
	t.keys = t.keys[:0]
	t.keyChunk = t.keyChunk[:0]
	t.keyArena = t.keyArena[:0]
	t.distinctCounts = t.distinctCounts[:0]
	t.firstVals = t.firstVals[:0]
	t.aggs = t.aggs[:0]
	t.aggStrArena = t.aggStrArena[:0]
	t.accounted = 0
	dictDistinctPhase2TablePool.Put(t)
}

func newDictDistinctPhase2Table(initCap, numSib int) *dictDistinctPhase2Table {
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &dictDistinctPhase2Table{
		buckets: make([]uint32, c),
		numSib:  numSib,
		limit:   (c * 7) / 10,
	}
}

func (t *dictDistinctPhase2Table) approxBytes() int64 {
	return int64(len(t.buckets))*4 +
		int64(cap(t.keys))*16 +
		int64(cap(t.keyChunk))*4 +
		int64(cap(t.keyArena)) +
		int64(cap(t.distinctCounts))*8 +
		int64(cap(t.firstVals))*8 +
		int64(cap(t.aggs))*40 +
		int64(cap(t.aggStrArena))
}

func (t *dictDistinctPhase2Table) reset() {
	clear(t.buckets)
	clear(t.zeroCopyChunks)
	t.zeroCopyChunks = t.zeroCopyChunks[:0]
	t.keys = t.keys[:0]
	t.keyChunk = t.keyChunk[:0]
	t.keyArena = t.keyArena[:0]
	t.distinctCounts = t.distinctCounts[:0]
	t.firstVals = t.firstVals[:0]
	t.aggs = t.aggs[:0]
	t.aggStrArena = t.aggStrArena[:0]
}

// registerDictRefCharged atomically checks (arena, offsets) bounds and reserves
// any incremental pinned-dictionary memory against (curMem, peakMem, maxMem)
// under r.mu BEFORE mutating r.refs or r.byKey, preventing uncharged pin leaks
// or concurrent multi-worker double/skipped reservations.
func registerDictRefCharged(
	r *radixDictRefRegistry,
	arena []byte,
	offsets []uint32,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (uint32, bool) {
	if r == nil || len(offsets) < 2 {
		return 0, false
	}
	if int(offsets[len(offsets)-1]) > len(arena) {
		return 0, false
	}
	key := radixDictRefKey{
		offPtr:   unsafe.Pointer(unsafe.SliceData(offsets)),
		offLen:   len(offsets),
		arenaPtr: unsafe.Pointer(unsafe.SliceData(arena)),
		arenaLen: len(arena),
	}
	entryData := int64(len(arena)) + int64(len(offsets))*4
	const refElemBytes = int64(unsafe.Sizeof(radixDictRef{}))

	r.mu.Lock()
	if existing, ok := r.byKey[key]; ok {
		r.mu.Unlock()
		return existing, true
	}
	if len(r.refs) >= math.MaxUint32 {
		r.mu.Unlock()
		return 0, false
	}
	var prevPinned int64
	if len(r.refs) > 1 {
		prevPinned = r.pinnedData + int64(cap(r.refs))*refElemBytes
	}
	nextCap := cap(r.refs)
	needGrow := len(r.refs)+1 > nextCap
	if needGrow {
		nextCap *= 2
		if nextCap < 16 {
			nextCap = 16
		}
	}
	projected := r.pinnedData + entryData + int64(nextCap)*refElemBytes
	if r.maxPinBytes > 0 && projected > r.maxPinBytes {
		r.mu.Unlock()
		return 0, false
	}
	delta := projected - prevPinned
	if delta > 0 && maxMem > 0 && curMem != nil {
		if !tryReserveAtomicMem(curMem, peakMem, delta, maxMem) {
			r.mu.Unlock()
			return 0, false
		}
	} else if delta > 0 && maxMem == 0 && curMem != nil {
		tryReserveAtomicMem(curMem, peakMem, delta, 0)
	}
	if needGrow {
		grown := make([]radixDictRef, len(r.refs), nextCap)
		copy(grown, r.refs)
		r.refs = grown
	}
	id := uint32(len(r.refs))
	r.refs = append(r.refs, radixDictRef{
		arena:   arena,
		offsets: offsets,
	})
	r.byKey[key] = id
	r.pinnedData += entryData
	r.mu.Unlock()
	return id, true
}

func resolveDictRefRegistryLocked(r *radixDictRefRegistry, refCode uint64) []byte {
	refID := uint32(refCode >> 32)
	if r == nil || refID == 0 {
		return nil
	}
	code := uint32(refCode)
	r.mu.Lock()
	d := r.refs[refID]
	r.mu.Unlock()
	sStart := d.offsets[code]
	sEnd := d.offsets[code+1]
	if sStart == sEnd {
		return nil
	}
	return d.arena[sStart:sEnd]
}

func (t *dictDistinctPhase2Table) resolveRef(refCode uint64) []byte {
	if len(t.dictRefs) > 0 {
		return resolveRadixDictRef(t.dictRefs, refCode)
	}
	return resolveDictRefRegistryLocked(t.dictReg, refCode)
}

func (t *dictDistinctPhase2Table) keyByteLen(km dictDistinctKeyMeta) uint32 {
	return km.length &^ dictDistinctDictRefKeyFlag
}

func (t *dictDistinctPhase2Table) keyBytesAt(gi int, km dictDistinctKeyMeta) []byte {
	if km.length&dictDistinctDictRefKeyFlag != 0 {
		blen := km.length &^ dictDistinctDictRefKeyFlag
		if blen == 0 {
			return nil
		}
		refCode := (uint64(t.keyChunk[gi]) << 32) | uint64(km.off)
		return t.resolveRef(refCode)
	}
	if km.length == 0 {
		return nil
	}
	chunkTag := t.keyChunk[gi]
	if chunkTag == dictDistinctKeyArenaChunkTag {
		return t.keyArena[km.off : km.off+km.length]
	}
	return t.zeroCopyChunks[chunkTag][km.off : km.off+km.length]
}

func (t *dictDistinctPhase2Table) ensureEmptyCap(wantCap int) {
	if len(t.keys) != 0 || wantCap <= len(t.buckets) {
		return
	}
	c := len(t.buckets)
	if c < 64 {
		c = 64
	}
	for c < wantCap {
		c <<= 1
	}
	t.buckets = make([]uint32, c)
	t.limit = (c * 7) / 10
}

func (t *dictDistinctPhase2Table) ensureEmptyEntryCap(wantEntries int) {
	if len(t.keys) != 0 || wantEntries <= 0 {
		return
	}
	if cap(t.keys) < wantEntries {
		t.keys = make([]dictDistinctKeyMeta, 0, wantEntries)
	}
	if cap(t.keyChunk) < wantEntries {
		t.keyChunk = make([]uint32, 0, wantEntries)
	}
	// Phase-2 tables exclusively consume records via consumeChunkZeroCopy
	// (borrowing from zeroCopyChunks or dictRefs), so t.keyArena is never
	// populated in Phase 2 even when dictRefs is disabled under tight budgets.
	if cap(t.distinctCounts) < wantEntries {
		t.distinctCounts = make([]int64, 0, wantEntries)
	}
	if cap(t.firstVals) < wantEntries {
		t.firstVals = make([]int64, 0, wantEntries)
	}
	if t.numSib > 0 && cap(t.aggs) < wantEntries*t.numSib {
		t.aggs = make([]typedAggAccum, 0, wantEntries*t.numSib)
	}
}

func (t *dictDistinctPhase2Table) grow() {
	newCap := len(t.buckets) * 2
	newBuckets := make([]uint32, newCap)
	mask := uint64(newCap - 1)
	for i := range t.keys {
		h := t.keys[i].hash
		tagHi := uint32((h>>46)&0xFF) << 24
		if tagHi == 0 {
			tagHi = 1 << 24
		}
		pos := h & mask
		for newBuckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newBuckets[pos] = tagHi | uint32(i)
	}
	t.buckets = newBuckets
	t.limit = (newCap * 7) / 10
}

func (t *dictDistinctPhase2Table) projectedBytesAfterInsert(addKeyLen int) int64 {
	bLen := int64(len(t.buckets))
	if len(t.keys) >= t.limit {
		bLen *= 2
	}
	kCap := int64(cap(t.keys))
	if len(t.keys)+1 > cap(t.keys) {
		kCap = max(kCap*2, int64(len(t.keys)+1))
	}
	kcCap := int64(cap(t.keyChunk))
	if len(t.keyChunk)+1 > cap(t.keyChunk) {
		kcCap = max(kcCap*2, int64(len(t.keyChunk)+1))
	}
	kaCap := int64(cap(t.keyArena))
	if need := int64(len(t.keyArena)) + int64(addKeyLen); need > kaCap {
		kaCap = max(kaCap*2, need)
	}
	dcCap := int64(cap(t.distinctCounts))
	if len(t.distinctCounts)+1 > cap(t.distinctCounts) {
		dcCap = max(dcCap*2, int64(len(t.distinctCounts)+1))
	}
	fvCap := int64(cap(t.firstVals))
	if len(t.firstVals)+1 > cap(t.firstVals) {
		fvCap = max(fvCap*2, int64(len(t.firstVals)+1))
	}
	agCap := int64(cap(t.aggs))
	if t.numSib > 0 && len(t.aggs)+t.numSib > cap(t.aggs) {
		agCap = max(agCap*2, int64(len(t.aggs)+t.numSib))
	}
	return bLen*4 + kCap*16 + kcCap*4 + kaCap + dcCap*8 + fvCap*8 + agCap*40 + int64(cap(t.aggStrArena))
}

func (t *dictDistinctPhase2Table) projectedBytesAfterInsertZeroCopy() int64 {
	bLen := int64(len(t.buckets))
	if len(t.keys) >= t.limit {
		bLen *= 2
	}
	kCap := int64(cap(t.keys))
	if len(t.keys)+1 > cap(t.keys) {
		kCap = max(kCap*2, int64(len(t.keys)+1))
	}
	kcCap := int64(cap(t.keyChunk))
	if len(t.keyChunk)+1 > cap(t.keyChunk) {
		kcCap = max(kcCap*2, int64(len(t.keyChunk)+1))
	}
	dcCap := int64(cap(t.distinctCounts))
	if len(t.distinctCounts)+1 > cap(t.distinctCounts) {
		dcCap = max(dcCap*2, int64(len(t.distinctCounts)+1))
	}
	fvCap := int64(cap(t.firstVals))
	if len(t.firstVals)+1 > cap(t.firstVals) {
		fvCap = max(fvCap*2, int64(len(t.firstVals)+1))
	}
	agCap := int64(cap(t.aggs))
	if t.numSib > 0 && len(t.aggs)+t.numSib > cap(t.aggs) {
		agCap = max(agCap*2, int64(len(t.aggs)+t.numSib))
	}
	return bLen*4 + kCap*16 + kcCap*4 + int64(cap(t.keyArena)) + dcCap*8 + fvCap*8 + agCap*40 + int64(cap(t.aggStrArena))
}

func (t *dictDistinctPhase2Table) findOrInsertZeroCopy(
	chunkIdx uint32,
	b []byte,
	kStart uint32,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	tagHi := uint32((h>>46)&0xFF) << 24
	if tagHi == 0 {
		tagHi = 1 << 24
	}
	buckets := t.buckets
	keys := t.keys
	blen := uint32(len(b))
	mask := uint64(len(buckets) - 1)
	pos := h & mask
	for {
		e := buckets[pos]
		if e == 0 {
			break
		}
		if d := e ^ tagHi; d < (1 << 24) {
			idx := int(d)
			km := keys[idx]
			if km.hash == h && km.length != dictDistinctNullKeyLen && (km.length&^dictDistinctDictRefKeyFlag) == blen {
				if blen == 0 || dictEvalBytesEqualSameLen(t.keyBytesAt(idx, km), b) {
					return idx, false, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	if len(keys) >= dictDistinctMaxGroupsPerTbl {
		return -1, false, ErrMemoryLimitExceeded
	}
	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(t.keyChunk) >= cap(t.keyChunk) ||
		len(t.distinctCounts) >= cap(t.distinctCounts) ||
		len(t.firstVals) >= cap(t.firstVals) ||
		(t.numSib > 0 && len(t.aggs)+t.numSib > cap(t.aggs))

	if willGrow && maxMem > 0 && curMem != nil {
		proj := t.projectedBytesAfterInsertZeroCopy()
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return -1, false, ErrMemoryLimitExceeded
		}
	}

	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask = uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	t.keys = append(t.keys, dictDistinctKeyMeta{hash: h, off: kStart, length: blen})
	t.keyChunk = append(t.keyChunk, chunkIdx)
	t.appendGroupAux()

	if willGrow && curMem != nil {
		curBytes := t.approxBytes()
		if curBytes > t.accounted {
			if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				return -1, false, ErrMemoryLimitExceeded
			}
			t.accounted = curBytes
		}
	}
	return idx, true, nil
}

func (t *dictDistinctPhase2Table) findOrInsertDictRef(
	refCode uint64,
	strLen uint32,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	tagHi := uint32((h>>46)&0xFF) << 24
	if tagHi == 0 {
		tagHi = 1 << 24
	}
	buckets := t.buckets
	keys := t.keys
	keyChunk := t.keyChunk
	refLo := uint32(refCode)
	refHi := uint32(refCode >> 32)
	wantLenField := dictDistinctDictRefKeyFlag | strLen
	mask := uint64(len(buckets) - 1)
	pos := h & mask
	var resolved []byte
	resolvedReady := false
	for {
		e := buckets[pos]
		if e == 0 {
			break
		}
		if d := e ^ tagHi; d < (1 << 24) {
			idx := int(d)
			km := keys[idx]
			if km.hash == h && km.length != dictDistinctNullKeyLen {
				if km.length == wantLenField && km.off == refLo && keyChunk[idx] == refHi {
					return idx, false, nil
				}
				if (km.length &^ dictDistinctDictRefKeyFlag) == strLen {
					if strLen == 0 {
						return idx, false, nil
					}
					if !resolvedReady {
						resolved = t.resolveRef(refCode)
						resolvedReady = true
					}
					if dictEvalBytesEqualSameLen(t.keyBytesAt(idx, km), resolved) {
						return idx, false, nil
					}
				}
			}
		}
		pos = (pos + 1) & mask
	}

	if len(keys) >= dictDistinctMaxGroupsPerTbl {
		return -1, false, ErrMemoryLimitExceeded
	}
	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(t.keyChunk) >= cap(t.keyChunk) ||
		len(t.distinctCounts) >= cap(t.distinctCounts) ||
		len(t.firstVals) >= cap(t.firstVals) ||
		(t.numSib > 0 && len(t.aggs)+t.numSib > cap(t.aggs))

	if willGrow && maxMem > 0 && curMem != nil {
		proj := t.projectedBytesAfterInsertZeroCopy()
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return -1, false, ErrMemoryLimitExceeded
		}
	}

	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask = uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	t.keys = append(t.keys, dictDistinctKeyMeta{hash: h, off: refLo, length: wantLenField})
	t.keyChunk = append(t.keyChunk, refHi)
	t.appendGroupAux()

	if willGrow && curMem != nil {
		curBytes := t.approxBytes()
		if curBytes > t.accounted {
			if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				return -1, false, ErrMemoryLimitExceeded
			}
			t.accounted = curBytes
		}
	}
	return idx, true, nil
}

func (t *dictDistinctPhase2Table) appendGroupAux() {
	t.distinctCounts = append(t.distinctCounts, 0)
	t.firstVals = append(t.firstVals, 0)
	if t.numSib > 0 {
		oldLen := len(t.aggs)
		need := oldLen + t.numSib
		if cap(t.aggs) >= need {
			t.aggs = t.aggs[:need]
			clear(t.aggs[oldLen:need])
		} else {
			newCap := max(cap(t.aggs)*2, need)
			grown := make([]typedAggAccum, need, newCap)
			copy(grown, t.aggs)
			t.aggs = grown
		}
	}
}

func (t *dictDistinctPhase2Table) findOrInsert(
	b []byte,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	tagHi := uint32((h>>46)&0xFF) << 24
	if tagHi == 0 {
		tagHi = 1 << 24
	}
	buckets := t.buckets
	keys := t.keys
	keyArena := t.keyArena
	blen := uint32(len(b))
	mask := uint64(len(buckets) - 1)
	pos := h & mask
	for {
		e := buckets[pos]
		if e == 0 {
			break
		}
		if d := e ^ tagHi; d < (1 << 24) {
			idx := int(d)
			km := keys[idx]
			if km.hash == h && km.length != dictDistinctNullKeyLen && (km.length&^dictDistinctDictRefKeyFlag) == blen {
				if blen == 0 || dictEvalBytesEqualSameLen(t.keyBytesAt(idx, km), b) {
					return idx, false, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	if len(keys) >= dictDistinctMaxGroupsPerTbl || uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
		return -1, false, ErrMemoryLimitExceeded
	}
	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(t.keyChunk) >= cap(t.keyChunk) ||
		len(keyArena)+len(b) > cap(keyArena) ||
		len(t.distinctCounts) >= cap(t.distinctCounts) ||
		len(t.firstVals) >= cap(t.firstVals) ||
		(t.numSib > 0 && len(t.aggs)+t.numSib > cap(t.aggs))

	if willGrow && maxMem > 0 && curMem != nil {
		proj := t.projectedBytesAfterInsert(len(b))
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return -1, false, ErrMemoryLimitExceeded
		}
	}

	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask = uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, b...)
	t.keys = append(t.keys, dictDistinctKeyMeta{hash: h, off: off, length: blen})
	t.keyChunk = append(t.keyChunk, dictDistinctKeyArenaChunkTag)
	t.appendGroupAux()

	if willGrow && curMem != nil {
		curBytes := t.approxBytes()
		if curBytes > t.accounted {
			if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				return -1, false, ErrMemoryLimitExceeded
			}
			t.accounted = curBytes
		}
	}
	return idx, true, nil
}

func (t *dictDistinctPhase2Table) findOrInsertNull(
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	h := bytesKeyNullHash
	tagHi := uint32((h>>46)&0xFF) << 24
	if tagHi == 0 {
		tagHi = 1 << 24
	}
	buckets := t.buckets
	keys := t.keys
	mask := uint64(len(buckets) - 1)
	pos := h & mask
	for {
		e := buckets[pos]
		if e == 0 {
			break
		}
		if d := e ^ tagHi; d < (1 << 24) {
			idx := int(d)
			if keys[idx].length == dictDistinctNullKeyLen {
				return idx, false, nil
			}
		}
		pos = (pos + 1) & mask
	}

	if len(keys) >= dictDistinctMaxGroupsPerTbl {
		return -1, false, ErrMemoryLimitExceeded
	}
	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(t.keyChunk) >= cap(t.keyChunk) ||
		len(t.distinctCounts) >= cap(t.distinctCounts) ||
		len(t.firstVals) >= cap(t.firstVals) ||
		(t.numSib > 0 && len(t.aggs)+t.numSib > cap(t.aggs))

	if willGrow && maxMem > 0 && curMem != nil {
		proj := t.projectedBytesAfterInsertZeroCopy()
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return -1, false, ErrMemoryLimitExceeded
		}
	}

	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask = uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	t.keys = append(t.keys, dictDistinctKeyMeta{hash: h, off: 0, length: dictDistinctNullKeyLen})
	t.keyChunk = append(t.keyChunk, 0)
	t.appendGroupAux()

	if willGrow && curMem != nil {
		curBytes := t.approxBytes()
		if curBytes > t.accounted {
			if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				return -1, false, ErrMemoryLimitExceeded
			}
			t.accounted = curBytes
		}
	}
	return idx, true, nil
}

func (t *dictDistinctPhase2Table) updateAggStrExt(
	acc *typedAggAccum,
	op AggOp,
	sb []byte,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (bool, error) {
	if acc.count == 0 {
		if uint64(len(t.aggStrArena))+uint64(len(sb)) > math.MaxUint32 {
			return false, nil
		}
		willGrow := len(t.aggStrArena)+len(sb) > cap(t.aggStrArena)
		if willGrow && maxMem > 0 && curMem != nil {
			needCap := max(int64(cap(t.aggStrArena))*2, int64(len(t.aggStrArena)+len(sb)))
			proj := t.approxBytes() - int64(cap(t.aggStrArena)) + needCap
			if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
				return true, ErrMemoryLimitExceeded
			}
		}
		off := uint32(len(t.aggStrArena))
		t.aggStrArena = append(t.aggStrArena, sb...)
		acc.setStrRange(off, uint32(len(sb)))
		acc.count = 1
		if willGrow && curMem != nil {
			if curBytes := t.approxBytes(); curBytes > t.accounted {
				if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
					return true, ErrMemoryLimitExceeded
				}
				t.accounted = curBytes
			}
		}
		return true, nil
	}

	dOff, dLen := acc.strRange()
	cmp := bytes.Compare(sb, t.aggStrArena[dOff:dOff+dLen])
	if (op == AggMin && cmp >= 0) || (op == AggMax && cmp <= 0) {
		return true, nil
	}
	// In-place overwrite when replacement fits in existing arena span.
	if uint32(len(sb)) <= dLen {
		copy(t.aggStrArena[dOff:dOff+uint32(len(sb))], sb)
		acc.setStrRange(dOff, uint32(len(sb)))
		return true, nil
	}
	if uint64(len(t.aggStrArena))+uint64(len(sb)) > math.MaxUint32 {
		return false, nil
	}
	willGrow := len(t.aggStrArena)+len(sb) > cap(t.aggStrArena)
	if willGrow && maxMem > 0 && curMem != nil {
		needCap := max(int64(cap(t.aggStrArena))*2, int64(len(t.aggStrArena)+len(sb)))
		proj := t.approxBytes() - int64(cap(t.aggStrArena)) + needCap
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return true, ErrMemoryLimitExceeded
		}
	}
	off := uint32(len(t.aggStrArena))
	t.aggStrArena = append(t.aggStrArena, sb...)
	acc.setStrRange(off, uint32(len(sb)))
	if willGrow && curMem != nil {
		if curBytes := t.approxBytes(); curBytes > t.accounted {
			if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				return true, ErrMemoryLimitExceeded
			}
			t.accounted = curBytes
		}
	}
	return true, nil
}

// consumeFlatBuf streams packed Phase-1 records into t (resolving strings and
// merging sibling aggregates) and lazily promotes multi-value groups into set.
// Returns (safe, err) where safe=false requests fallback to the general path
// (e.g. float64 sum overflow).
func (t *dictDistinctPhase2Table) consumeFlatBuf(
	buf []byte,
	recCount int,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	sem NullSemantics,
	set *pairFlatSet,
	setReady *bool,
	setInitCap int,
	setHeld *int64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (bool, error) {
	numSib := len(specs)
	pos := 0
	for i := 0; i < recCount; i++ {
		h := binary.LittleEndian.Uint64(buf[pos : pos+8])
		kl := binary.LittleEndian.Uint32(buf[pos+8 : pos+12])
		numVals := int(binary.LittleEndian.Uint32(buf[pos+12 : pos+16]))
		pos += 16

		var (
			gi  int
			err error
		)
		if kl == dictDistinctNullKeyLen {
			gi, _, err = t.findOrInsertNull(maxMem, curMem, peakMem)
		} else if kl&dictDistinctDictRefKeyFlag != 0 {
			refCode := binary.LittleEndian.Uint64(buf[pos : pos+8])
			pos += 8
			gi, _, err = t.findOrInsertDictRef(refCode, kl&^dictDistinctDictRefKeyFlag, h, maxMem, curMem, peakMem)
		} else {
			kb := buf[pos : pos+int(kl)]
			pos += int(kl)
			gi, _, err = t.findOrInsert(kb, h, maxMem, curMem, peakMem)
		}
		if err != nil {
			return true, err
		}

		if numSib > 0 {
			base := gi * numSib
			dstAggs := t.aggs[base : base+numSib]
			for si, sp := range specs {
				dst := &dstAggs[si]
				switch kinds[si] {
				case sibKindCountOnly:
					dst.count += int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
					pos += 8
				case sibKindInt64:
					sc := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
					if sp.op == AggSum || sp.op == AggAvg {
						sLo := binary.LittleEndian.Uint64(buf[pos+8 : pos+16])
						sHi := int64(binary.LittleEndian.Uint64(buf[pos+16 : pos+24]))
						pos += 24
						if sc > 0 {
							prev := dst.sumLo
							dst.sumLo += sLo
							dst.sumHi += sHi
							if dst.sumLo < prev {
								dst.sumHi++
							}
							dst.count += sc
						}
					} else {
						ext := int64(binary.LittleEndian.Uint64(buf[pos+8 : pos+16]))
						pos += 16
						if sc > 0 {
							if dst.count == 0 || (sp.op == AggMin && ext < dst.ext) || (sp.op == AggMax && ext > dst.ext) {
								dst.ext = ext
							}
							dst.count += sc
						}
					}
				case sibKindFloat64:
					sc := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
					w1 := binary.LittleEndian.Uint64(buf[pos+8 : pos+16])
					w2 := binary.LittleEndian.Uint64(buf[pos+16 : pos+24])
					pos += 24
					if sc > 0 {
						var src typedAggAccum
						src.count = sc
						if sp.op == AggSum || sp.op == AggAvg {
							src.sumLo = w1
							src.sumHi = int64(w2)
						} else {
							src.ext = int64(w1)
							src.hasNaN = w2 != 0
						}
						safe, merr := mergeTypedAgg(dst, &src, sp.op, sibKindFloat64, nil, nil, sem, maxMem, curMem, peakMem)
						if merr != nil {
							return true, merr
						}
						if !safe {
							return false, nil
						}
					}
				case sibKindString:
					sl := binary.LittleEndian.Uint32(buf[pos : pos+4])
					pos += 4
					if sl != dictDistinctStrUnset {
						sb := buf[pos : pos+int(sl)]
						pos += int(sl)
						safe, uerr := t.updateAggStrExt(dst, sp.op, sb, maxMem, curMem, peakMem)
						if uerr != nil {
							return true, uerr
						}
						if !safe {
							return false, nil
						}
					}
				}
			}
		}

		if numVals > 0 {
			dc := t.distinctCounts[gi]
			fv := t.firstVals[gi]
			gid64 := int64(gi)
			for vi := 0; vi < numVals; vi++ {
				v := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
				pos += 8
				if dc == 0 {
					fv = v
					dc = 1
					continue
				}
				if v == fv {
					continue
				}
				if dc == 1 {
					if !*setReady {
						if err := set.resetFor(setInitCap, maxMem, curMem, peakMem, setHeld); err != nil {
							return true, err
						}
						*setReady = true
					}
					if _, err := set.insert(gid64, fv, maxMem, curMem, peakMem, setHeld); err != nil {
						return true, err
					}
					if _, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld); err != nil {
						return true, err
					}
					dc = 2
					continue
				}
				inserted, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld)
				if err != nil {
					return true, err
				}
				if inserted {
					dc++
				}
			}
			t.distinctCounts[gi] = dc
			t.firstVals[gi] = fv
		}
	}
	return true, nil
}

// consumeChunkZeroCopy streams packed Phase-1 records from zeroCopyChunks[chunkIdx]
// into t without copying group keys into keyArena, and includes a specialized
// fast path for zero sibling aggregates (e.g. COUNT(DISTINCT col) only).
func (t *dictDistinctPhase2Table) consumeChunkZeroCopy(
	chunkIdx uint32,
	buf []byte,
	recCount int,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	sem NullSemantics,
	set *pairFlatSet,
	setReady *bool,
	setInitCap int,
	setHeld *int64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (bool, error) {
	numSib := len(specs)
	if numSib == 0 {
		pos := 0
		for i := 0; i < recCount; i++ {
			h := binary.LittleEndian.Uint64(buf[pos : pos+8])
			kl := binary.LittleEndian.Uint32(buf[pos+8 : pos+12])
			numVals := int(binary.LittleEndian.Uint32(buf[pos+12 : pos+16]))
			pos += 16

			var (
				gi    int
				isNew bool
				err   error
			)
			if kl == dictDistinctNullKeyLen {
				gi, isNew, err = t.findOrInsertNull(maxMem, curMem, peakMem)
			} else if kl&dictDistinctDictRefKeyFlag != 0 {
				refCode := binary.LittleEndian.Uint64(buf[pos : pos+8])
				pos += 8
				gi, isNew, err = t.findOrInsertDictRef(refCode, kl&^dictDistinctDictRefKeyFlag, h, maxMem, curMem, peakMem)
			} else {
				kStart := pos
				kb := buf[kStart : kStart+int(kl)]
				pos = kStart + int(kl)
				gi, isNew, err = t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
			}
			if err != nil {
				return true, err
			}
			if numVals == 0 {
				continue
			}
			if isNew {
				if numVals == 1 {
					t.firstVals[gi] = int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
					t.distinctCounts[gi] = 1
					pos += 8
					continue
				}
				fv := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
				pos += 8
				dc := int64(1)
				gid64 := int64(gi)
				for vi := 1; vi < numVals; vi++ {
					v := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
					pos += 8
					if v == fv {
						continue
					}
					if dc == 1 {
						if !*setReady {
							if err := set.resetFor(setInitCap, maxMem, curMem, peakMem, setHeld); err != nil {
								return true, err
							}
							*setReady = true
						}
						if _, err := set.insert(gid64, fv, maxMem, curMem, peakMem, setHeld); err != nil {
							return true, err
						}
						if _, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld); err != nil {
							return true, err
						}
						dc = 2
						continue
					}
					inserted, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld)
					if err != nil {
						return true, err
					}
					if inserted {
						dc++
					}
				}
				t.distinctCounts[gi] = dc
				t.firstVals[gi] = fv
				continue
			}

			dc := t.distinctCounts[gi]
			fv := t.firstVals[gi]
			gid64 := int64(gi)
			for vi := 0; vi < numVals; vi++ {
				v := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
				pos += 8
				if dc == 0 {
					fv = v
					dc = 1
					continue
				}
				if v == fv {
					continue
				}
				if dc == 1 {
					if !*setReady {
						if err := set.resetFor(setInitCap, maxMem, curMem, peakMem, setHeld); err != nil {
							return true, err
						}
						*setReady = true
					}
					if _, err := set.insert(gid64, fv, maxMem, curMem, peakMem, setHeld); err != nil {
						return true, err
					}
					if _, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld); err != nil {
						return true, err
					}
					dc = 2
					continue
				}
				inserted, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld)
				if err != nil {
					return true, err
				}
				if inserted {
					dc++
				}
			}
			t.distinctCounts[gi] = dc
			t.firstVals[gi] = fv
		}
		return true, nil
	}

	pos := 0
	for i := 0; i < recCount; i++ {
		h := binary.LittleEndian.Uint64(buf[pos : pos+8])
		kl := binary.LittleEndian.Uint32(buf[pos+8 : pos+12])
		numVals := int(binary.LittleEndian.Uint32(buf[pos+12 : pos+16]))
		pos += 16

		var (
			gi  int
			err error
		)
		if kl == dictDistinctNullKeyLen {
			gi, _, err = t.findOrInsertNull(maxMem, curMem, peakMem)
		} else if kl&dictDistinctDictRefKeyFlag != 0 {
			refCode := binary.LittleEndian.Uint64(buf[pos : pos+8])
			pos += 8
			gi, _, err = t.findOrInsertDictRef(refCode, kl&^dictDistinctDictRefKeyFlag, h, maxMem, curMem, peakMem)
		} else {
			kStart := pos
			kb := buf[kStart : kStart+int(kl)]
			pos = kStart + int(kl)
			gi, _, err = t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
		}
		if err != nil {
			return true, err
		}

		base := gi * numSib
		dstAggs := t.aggs[base : base+numSib]
		for si, sp := range specs {
			dst := &dstAggs[si]
			switch kinds[si] {
			case sibKindCountOnly:
				dst.count += int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
				pos += 8
			case sibKindInt64:
				sc := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
				if sp.op == AggSum || sp.op == AggAvg {
					sLo := binary.LittleEndian.Uint64(buf[pos+8 : pos+16])
					sHi := int64(binary.LittleEndian.Uint64(buf[pos+16 : pos+24]))
					pos += 24
					if sc > 0 {
						prev := dst.sumLo
						dst.sumLo += sLo
						dst.sumHi += sHi
						if dst.sumLo < prev {
							dst.sumHi++
						}
						dst.count += sc
					}
				} else {
					ext := int64(binary.LittleEndian.Uint64(buf[pos+8 : pos+16]))
					pos += 16
					if sc > 0 {
						if dst.count == 0 || (sp.op == AggMin && ext < dst.ext) || (sp.op == AggMax && ext > dst.ext) {
							dst.ext = ext
						}
						dst.count += sc
					}
				}
			case sibKindFloat64:
				sc := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
				w1 := binary.LittleEndian.Uint64(buf[pos+8 : pos+16])
				w2 := binary.LittleEndian.Uint64(buf[pos+16 : pos+24])
				pos += 24
				if sc > 0 {
					var src typedAggAccum
					src.count = sc
					if sp.op == AggSum || sp.op == AggAvg {
						src.sumLo = w1
						src.sumHi = int64(w2)
					} else {
						src.ext = int64(w1)
						src.hasNaN = w2 != 0
					}
					safe, merr := mergeTypedAgg(dst, &src, sp.op, sibKindFloat64, nil, nil, sem, maxMem, curMem, peakMem)
					if merr != nil {
						return true, merr
					}
					if !safe {
						return false, nil
					}
				}
			case sibKindString:
				sl := binary.LittleEndian.Uint32(buf[pos : pos+4])
				pos += 4
				if sl != dictDistinctStrUnset {
					sb := buf[pos : pos+int(sl)]
					pos += int(sl)
					safe, uerr := t.updateAggStrExt(dst, sp.op, sb, maxMem, curMem, peakMem)
					if uerr != nil {
						return true, uerr
					}
					if !safe {
						return false, nil
					}
				}
			}
		}

		if numVals > 0 {
			dc := t.distinctCounts[gi]
			fv := t.firstVals[gi]
			gid64 := int64(gi)
			for vi := 0; vi < numVals; vi++ {
				v := int64(binary.LittleEndian.Uint64(buf[pos : pos+8]))
				pos += 8
				if dc == 0 {
					fv = v
					dc = 1
					continue
				}
				if v == fv {
					continue
				}
				if dc == 1 {
					if !*setReady {
						if err := set.resetFor(setInitCap, maxMem, curMem, peakMem, setHeld); err != nil {
							return true, err
						}
						*setReady = true
					}
					if _, err := set.insert(gid64, fv, maxMem, curMem, peakMem, setHeld); err != nil {
						return true, err
					}
					if _, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld); err != nil {
						return true, err
					}
					dc = 2
					continue
				}
				inserted, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld)
				if err != nil {
					return true, err
				}
				if inserted {
					dc++
				}
			}
			t.distinctCounts[gi] = dc
			t.firstVals[gi] = fv
		}
	}
	return true, nil
}

type dictDistinctPhase2Task struct {
	partIdx int
	hotIdx  int32 // -1 for normal S=1 partition; >= 0 index into hotParts
	shard   int32 // 0..S-1 when hotIdx >= 0
}

type dictDistinctHotPartState struct {
	partIdx   int
	numShards int
	remaining atomic.Int32
	oom       atomic.Bool
	shardTbls []*dictDistinctPhase2Table
}

// dictDistinctSkewParallelism caps the worker count used by the Phase-2 skew
// gate and shard planner to available CPU parallelism (min(workers, gomaxprocs))
// unless a test override is active, preventing explicit Workers > GOMAXPROCS
// (e.g. Workers=64 on GOMAXPROCS=1) from splitting hot partitions into
// pointless single-core rescans.
func dictDistinctSkewParallelism(workers, gomaxprocs int, hasOverride bool) int {
	if workers <= 1 {
		return workers
	}
	if !hasOverride && gomaxprocs > 0 && gomaxprocs < workers {
		return gomaxprocs
	}
	return workers
}

// chooseDictDistinctPhase2Shards selects power-of-2 value-hash sub-shard counts
// for skewed hot partitions when numSib == 0 and workers > 1, bounded by
// available memory headroom under maxMem.
func chooseDictDistinctPhase2Shards(
	nonEmptyParts []int,
	partRecCounts, partValCounts, partByteSizes []int,
	totalBytes int64,
	workers int,
	maxMem, curMemBytes int64,
	minSkewBytes int64,
	hasOverride bool,
) (partShards []int, totalTasks int, shardedParts int, maxShards int) {
	nonEmptyCount := len(nonEmptyParts)
	partShards = make([]int, nonEmptyCount)
	for i := range partShards {
		partShards[i] = 1
	}
	totalTasks = nonEmptyCount
	maxShards = 1
	if nonEmptyCount == 0 || workers <= 1 || totalBytes <= 0 {
		return partShards, totalTasks, 0, 1
	}

	maxCap := workers
	if maxCap > dictDistinctSkewMaxShards {
		maxCap = dictDistinctSkewMaxShards
	}
	if maxCap < 2 {
		return partShards, totalTasks, 0, 1
	}

	minBytesPerShard := int64(dictDistinctSkewMinBytesPerShard)
	if hasOverride && minSkewBytes < minBytesPerShard {
		minBytesPerShard = minSkewBytes
	}
	if minBytesPerShard < 1 {
		minBytesPerShard = 1
	}

	var remMem int64
	var remMemAvail int64
	var skewBudget int64
	if maxMem > 0 {
		remMem = maxMem - curMemBytes
		if remMem < 512<<10 {
			return partShards, totalTasks, 0, 1
		}
		remMemAvail = remMem
		skewBudget = remMem / 4
	}

	for idx, pi := range nonEmptyParts {
		pBytes := int64(partByteSizes[pi])
		if pBytes < minSkewBytes {
			// nonEmptyParts is sorted descending by partByteSizes.
			break
		}
		vals := partValCounts[pi]
		if !hasOverride && vals < dictDistinctSkewMinVals {
			continue
		}
		isHot := nonEmptyCount < workers || pBytes*int64(workers) > totalBytes*2
		if !isHot {
			continue
		}

		// Target proportional worker share for this partition.
		target := int((pBytes*int64(workers) + totalBytes - 1) / totalBytes)
		if target < 2 {
			if hasOverride && nonEmptyCount < workers {
				target = 2
			} else {
				continue
			}
		}
		if target > maxCap {
			target = maxCap
		}

		// Bound by minimum bytes per shard so small partitions do not over-shard.
		maxByBytes := int(pBytes / minBytesPerShard)
		if maxByBytes < 2 {
			if hasOverride {
				maxByBytes = 2
			} else {
				continue
			}
		}
		if target > maxByBytes {
			target = maxByBytes
		}

		// Choose nearest power of 2 within [2, min(maxCap, maxByBytes)].
		s := 1
		for s*2 <= target {
			s <<= 1
		}
		if s*2 <= maxCap && s*2 <= maxByBytes && target*4 >= s*6 {
			s <<= 1
		}
		if s < 2 {
			continue
		}

		if maxMem > 0 {
			// Account conservatively for concurrent peak shard memory:
			//   1. All S shard tables stay live until the finalizer merges them,
			//      and any key in the partition can appear in every shard (do not
			//      cap estKeys at 4,096).
			//   2. Up to min(S, workers) workers concurrently hold growing
			//      pairFlatSets for their shard's values.
			estKeys := partRecCounts[pi]
			if estKeys < 64 {
				estKeys = 64
			}
			if estKeys > dictDistinctMaxGroupsPerTbl {
				estKeys = dictDistinctMaxGroupsPerTbl
			}
			estTblPerShard := int64(pairHashCapForItems(estKeys))*4 + int64(estKeys)*36
			if estTblPerShard < 32<<10 {
				estTblPerShard = 32 << 10
			}
			baseSet := int64(pairHashCapForItems(max(vals, 64))) * 17
			var chosenExtra int64
			for s > 1 {
				conc := s
				if conc > workers {
					conc = workers
				}
				perShardVals := max((vals+s-1)/s, 64)
				shardSet := int64(pairHashCapForItems(perShardVals)) * 17
				concSetMem := int64(conc) * shardSet
				peakPartMem := int64(s)*estTblPerShard + concSetMem
				extraSetMem := concSetMem - baseSet
				if extraSetMem < 0 {
					extraSetMem = 0
				}
				extraMem := int64(s-1)*estTblPerShard + extraSetMem
				if peakPartMem <= (remMemAvail*3)/4 && extraMem <= skewBudget {
					chosenExtra = extraMem
					break
				}
				s >>= 1
			}
			if s < 2 {
				continue
			}
			skewBudget -= chosenExtra
			remMemAvail -= chosenExtra
			if remMemAvail < 0 {
				remMemAvail = 0
			}
		}

		partShards[idx] = s
		totalTasks += s - 1
		shardedParts++
		if s > maxShards {
			maxShards = s
		}
	}

	return partShards, totalTasks, shardedParts, maxShards
}

// consumeChunkZeroCopySharded streams packed Phase-1 records (numSib == 0)
// from zeroCopyChunks[chunkIdx] into t, inserting only distinct int64 values
// whose fmix64(uint64(v)) & shardMask == shardU64.
//
// Invariant for NULL/0-distinct correctness:
//   - shard == 0 ALWAYS registers every group key in the chunk (even when
//     numVals == 0 or no values match shard 0), so groups with only NULL
//     distinct values are preserved with distinctCount == 0.
//   - shard > 0 lazily registers a group key only upon seeing its first value
//     matching shardU64.
func (t *dictDistinctPhase2Table) consumeChunkZeroCopySharded(
	ctx context.Context,
	cancelPhase2 *atomic.Bool,
	chunkIdx uint32,
	buf []byte,
	recCount int,
	shardU64 uint64,
	shardMask uint64,
	set *pairFlatSet,
	setReady *bool,
	setInitCap int,
	setHeld *int64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	pos := 0
	if shardU64 == 0 {
		for i := 0; i < recCount; i++ {
			if i&1023 == 0 {
				if cancelPhase2.Load() {
					return nil
				}
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			h := binary.LittleEndian.Uint64(buf[pos : pos+8])
			kl := binary.LittleEndian.Uint32(buf[pos+8 : pos+12])
			numVals := int(binary.LittleEndian.Uint32(buf[pos+12 : pos+16]))
			pos += 16

			var (
				gi  int
				err error
			)
			if kl == dictDistinctNullKeyLen {
				gi, _, err = t.findOrInsertNull(maxMem, curMem, peakMem)
			} else if kl&dictDistinctDictRefKeyFlag != 0 {
				refCode := binary.LittleEndian.Uint64(buf[pos : pos+8])
				pos += 8
				gi, _, err = t.findOrInsertDictRef(refCode, kl&^dictDistinctDictRefKeyFlag, h, maxMem, curMem, peakMem)
			} else {
				kStart := pos
				kb := buf[kStart : kStart+int(kl)]
				pos = kStart + int(kl)
				gi, _, err = t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
			}
			if err != nil {
				return err
			}
			if numVals == 0 {
				continue
			}

			valEnd := pos + numVals*8
			valBuf := buf[pos:valEnd]
			pos = valEnd

			dc := t.distinctCounts[gi]
			fv := t.firstVals[gi]
			gid64 := int64(gi)
			vi := 0
			for len(valBuf) >= 8 {
				if vi&4095 == 4095 {
					if cancelPhase2.Load() {
						return nil
					}
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				v := int64(binary.LittleEndian.Uint64(valBuf))
				valBuf = valBuf[8:]
				vi++
				if (fmix64(uint64(v)) & shardMask) != 0 {
					continue
				}
				if dc == 0 {
					fv = v
					dc = 1
					continue
				}
				if v == fv {
					continue
				}
				if dc == 1 {
					if !*setReady {
						if err := set.resetFor(setInitCap, maxMem, curMem, peakMem, setHeld); err != nil {
							return err
						}
						*setReady = true
					}
					if _, err := set.insert(gid64, fv, maxMem, curMem, peakMem, setHeld); err != nil {
						return err
					}
					if _, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld); err != nil {
						return err
					}
					dc = 2
					continue
				}
				inserted, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld)
				if err != nil {
					return err
				}
				if inserted {
					dc++
				}
			}
			t.distinctCounts[gi] = dc
			t.firstVals[gi] = fv
		}
		return nil
	}

	// shardU64 > 0: lazily look up/insert the group key only if at least one
	// value in the record hashes to this sub-shard.
	for i := 0; i < recCount; i++ {
		if i&1023 == 0 {
			if cancelPhase2.Load() {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		h := binary.LittleEndian.Uint64(buf[pos : pos+8])
		kl := binary.LittleEndian.Uint32(buf[pos+8 : pos+12])
		numVals := int(binary.LittleEndian.Uint32(buf[pos+12 : pos+16]))
		pos += 16

		keyStart := pos
		if kl == dictDistinctNullKeyLen {
			// 0-byte key payload
		} else if kl&dictDistinctDictRefKeyFlag != 0 {
			pos += 8
		} else {
			pos += int(kl)
		}
		if numVals == 0 {
			continue
		}

		valEnd := pos + numVals*8
		valBuf := buf[pos:valEnd]
		pos = valEnd

		var firstMatch int64
		found := false
		vi := 0
		for len(valBuf) >= 8 {
			if vi&4095 == 4095 {
				if cancelPhase2.Load() {
					return nil
				}
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			v := int64(binary.LittleEndian.Uint64(valBuf))
			valBuf = valBuf[8:]
			vi++
			if (fmix64(uint64(v)) & shardMask) == shardU64 {
				firstMatch = v
				found = true
				break
			}
		}
		if !found {
			continue
		}

		var (
			gi  int
			err error
		)
		if kl == dictDistinctNullKeyLen {
			gi, _, err = t.findOrInsertNull(maxMem, curMem, peakMem)
		} else if kl&dictDistinctDictRefKeyFlag != 0 {
			refCode := binary.LittleEndian.Uint64(buf[keyStart : keyStart+8])
			gi, _, err = t.findOrInsertDictRef(refCode, kl&^dictDistinctDictRefKeyFlag, h, maxMem, curMem, peakMem)
		} else {
			kb := buf[keyStart : keyStart+int(kl)]
			gi, _, err = t.findOrInsertZeroCopy(chunkIdx, kb, uint32(keyStart), h, maxMem, curMem, peakMem)
		}
		if err != nil {
			return err
		}

		dc := t.distinctCounts[gi]
		fv := t.firstVals[gi]
		gid64 := int64(gi)

		if dc == 0 {
			fv = firstMatch
			dc = 1
		} else if firstMatch != fv {
			if dc == 1 {
				if !*setReady {
					if err := set.resetFor(setInitCap, maxMem, curMem, peakMem, setHeld); err != nil {
						return err
					}
					*setReady = true
				}
				if _, err := set.insert(gid64, fv, maxMem, curMem, peakMem, setHeld); err != nil {
					return err
				}
				if _, err := set.insert(gid64, firstMatch, maxMem, curMem, peakMem, setHeld); err != nil {
					return err
				}
				dc = 2
			} else {
				inserted, err := set.insert(gid64, firstMatch, maxMem, curMem, peakMem, setHeld)
				if err != nil {
					return err
				}
				if inserted {
					dc++
				}
			}
		}

		for len(valBuf) >= 8 {
			if vi&4095 == 4095 {
				if cancelPhase2.Load() {
					return nil
				}
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			v := int64(binary.LittleEndian.Uint64(valBuf))
			valBuf = valBuf[8:]
			vi++
			if (fmix64(uint64(v)) & shardMask) != shardU64 {
				continue
			}
			if v == fv {
				continue
			}
			if dc == 1 {
				if !*setReady {
					if err := set.resetFor(setInitCap, maxMem, curMem, peakMem, setHeld); err != nil {
						return err
					}
					*setReady = true
				}
				if _, err := set.insert(gid64, fv, maxMem, curMem, peakMem, setHeld); err != nil {
					return err
				}
				if _, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld); err != nil {
					return err
				}
				dc = 2
				continue
			}
			inserted, err := set.insert(gid64, v, maxMem, curMem, peakMem, setHeld)
			if err != nil {
				return err
			}
			if inserted {
				dc++
			}
		}
		t.distinctCounts[gi] = dc
		t.firstVals[gi] = fv
	}
	return nil
}

// mergeShardedDistinctCounts sums exact partial distinct counts from src
// (sub-shard s > 0) into t (sub-shard 0). Because shard 0 registers every
// group key in the partition, every key in src already exists in t; a
// defensive insert fallback prevents any miss.
func (t *dictDistinctPhase2Table) mergeShardedDistinctCounts(
	ctx context.Context,
	cancelPhase2 *atomic.Bool,
	src *dictDistinctPhase2Table,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if src == nil || len(src.keys) == 0 {
		return nil
	}
	if cancelPhase2 != nil && cancelPhase2.Load() {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	buckets := t.buckets
	keys := t.keys
	keyChunk := t.keyChunk
	mask := uint64(len(buckets) - 1)

	for si := range src.keys {
		if si&1023 == 0 {
			if cancelPhase2 != nil && cancelPhase2.Load() {
				return nil
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
		}
		addDC := src.distinctCounts[si]
		if addDC == 0 {
			continue
		}
		skm := src.keys[si]
		h := skm.hash
		tagHi := uint32((h>>46)&0xFF) << 24
		if tagHi == 0 {
			tagHi = 1 << 24
		}
		pos := h & mask
		dstIdx := -1

		if skm.length == dictDistinctNullKeyLen {
			for {
				e := buckets[pos]
				if e == 0 {
					break
				}
				if d := e ^ tagHi; d < (1 << 24) {
					idx := int(d)
					if keys[idx].length == dictDistinctNullKeyLen {
						dstIdx = idx
						break
					}
				}
				pos = (pos + 1) & mask
			}
			if dstIdx < 0 {
				var err error
				dstIdx, _, err = t.findOrInsertNull(maxMem, curMem, peakMem)
				if err != nil {
					return err
				}
				buckets = t.buckets
				keys = t.keys
				keyChunk = t.keyChunk
				mask = uint64(len(buckets) - 1)
			}
		} else if skm.length&dictDistinctDictRefKeyFlag != 0 {
			refLo := skm.off
			refHi := src.keyChunk[si]
			refCode := (uint64(refHi) << 32) | uint64(refLo)
			strLen := skm.length &^ dictDistinctDictRefKeyFlag
			wantLenField := skm.length
			var resolved []byte
			resolvedReady := false
			for {
				e := buckets[pos]
				if e == 0 {
					break
				}
				if d := e ^ tagHi; d < (1 << 24) {
					idx := int(d)
					dkm := keys[idx]
					if dkm.hash == h && dkm.length != dictDistinctNullKeyLen {
						if dkm.length == wantLenField && dkm.off == refLo && keyChunk[idx] == refHi {
							dstIdx = idx
							break
						}
						if (dkm.length &^ dictDistinctDictRefKeyFlag) == strLen {
							if strLen == 0 {
								dstIdx = idx
								break
							}
							if !resolvedReady {
								resolved = src.resolveRef(refCode)
								resolvedReady = true
							}
							if dictEvalBytesEqualSameLen(t.keyBytesAt(idx, dkm), resolved) {
								dstIdx = idx
								break
							}
						}
					}
				}
				pos = (pos + 1) & mask
			}
			if dstIdx < 0 {
				var err error
				dstIdx, _, err = t.findOrInsertDictRef(refCode, strLen, h, maxMem, curMem, peakMem)
				if err != nil {
					return err
				}
				buckets = t.buckets
				keys = t.keys
				keyChunk = t.keyChunk
				mask = uint64(len(buckets) - 1)
			}
		} else {
			blen := skm.length
			kb := src.keyBytesAt(si, skm)
			for {
				e := buckets[pos]
				if e == 0 {
					break
				}
				if d := e ^ tagHi; d < (1 << 24) {
					idx := int(d)
					dkm := keys[idx]
					if dkm.hash == h && dkm.length != dictDistinctNullKeyLen && (dkm.length&^dictDistinctDictRefKeyFlag) == blen {
						if blen == 0 || dictEvalBytesEqualSameLen(t.keyBytesAt(idx, dkm), kb) {
							dstIdx = idx
							break
						}
					}
				}
				pos = (pos + 1) & mask
			}
			if dstIdx < 0 {
				var err error
				dstIdx, _, err = t.findOrInsert(kb, h, maxMem, curMem, peakMem)
				if err != nil {
					return err
				}
				buckets = t.buckets
				keys = t.keys
				keyChunk = t.keyChunk
				mask = uint64(len(buckets) - 1)
			}
		}

		t.distinctCounts[dstIdx] += addDC
	}
	return nil
}

// compactInPlace deduplicates repeated keys, merges sibling aggregates, and
// deduplicates distinct (key, val) pairs inside pb using worker-private
// compTbl and compSet, writing compact records back into pb.
func (pb *dictDistinctPartBuf) compactInPlace(
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	sem NullSemantics,
	compTbl *dictDistinctPhase2Table,
	compSet *pairFlatSet,
	compSetHeld *int64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (bool, error) {
	return pb.compactInPlaceBounded(specs, kinds, sem, compTbl, compSet, compSetHeld, dictSlabTier0Size, dictSlabTier2Size, maxMem, curMem, peakMem)
}

func (pb *dictDistinctPartBuf) compactInPlaceBounded(
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	sem NullSemantics,
	compTbl *dictDistinctPhase2Table,
	compSet *pairFlatSet,
	compSetHeld *int64,
	minSlabCap, maxSlabCap int,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (bool, error) {
	if pb.recCount <= 1 || pb.recCount <= pb.compactedRecs {
		pb.compactedRecs = pb.recCount
		pb.compactedBytes = pb.totalBytes
		return true, nil
	}
	compTbl.reset()
	setReady := false
	setInitCap := pairHashCapForItems(min(max(pb.valCount, 64), 4096))
	if maxMem > 0 {
		avail := maxMem - curMem.Load() + *compSetHeld
		if avail < 64*17 {
			setInitCap = 64
		} else if int64(setInitCap)*17 > avail/2 {
			c := 64
			for c*2 <= setInitCap && int64(c*2)*17 <= avail/2 {
				c <<= 1
			}
			setInitCap = c
		}
	}
	if len(pb.chunks) == 0 {
		safe, err := compTbl.consumeFlatBuf(
			pb.buf, pb.recCount, specs, kinds, sem,
			compSet, &setReady, setInitCap, compSetHeld,
			maxMem, curMem, peakMem,
		)
		if err != nil || !safe {
			return safe, err
		}
	} else {
		for i := range pb.chunks {
			ch := &pb.chunks[i]
			if ch.recs == 0 {
				continue
			}
			cIdx := uint32(len(compTbl.zeroCopyChunks))
			compTbl.zeroCopyChunks = append(compTbl.zeroCopyChunks, ch.data)
			safe, err := compTbl.consumeChunkZeroCopy(
				cIdx, ch.data, ch.recs, specs, kinds, sem,
				compSet, &setReady, setInitCap, compSetHeld,
				maxMem, curMem, peakMem,
			)
			if err != nil || !safe {
				clear(compTbl.zeroCopyChunks)
				compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
				return safe, err
			}
		}
		if pb.curRecs > 0 {
			cIdx := uint32(len(compTbl.zeroCopyChunks))
			compTbl.zeroCopyChunks = append(compTbl.zeroCopyChunks, pb.buf)
			safe, err := compTbl.consumeChunkZeroCopy(
				cIdx, pb.buf, pb.curRecs, specs, kinds, sem,
				compSet, &setReady, setInitCap, compSetHeld,
				maxMem, curMem, peakMem,
			)
			if err != nil || !safe {
				clear(compTbl.zeroCopyChunks)
				compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
				return safe, err
			}
		}
	}

	nGroups := len(compTbl.keys)
	var csrOffs []int
	var csrVals []int64
	if setReady && compSet.count > 0 {
		csrBytes := int64(2*nGroups+1)*int64(bits.UintSize/8) + int64(compSet.count)*8
		if curMem != nil {
			if !tryReserveAtomicMem(curMem, peakMem, csrBytes, maxMem) {
				clear(compTbl.zeroCopyChunks)
				compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
				return true, ErrMemoryLimitExceeded
			}
			defer curMem.Add(-csrBytes)
		}
		csrOffs = make([]int, nGroups+1)
		tags := compSet.tags[:compSet.active]
		slots := compSet.slots[:compSet.active]
		for i, tg := range tags {
			if tg != 0 {
				csrOffs[int(slots[i].k)+1]++
			}
		}
		for gi := 1; gi <= nGroups; gi++ {
			csrOffs[gi] += csrOffs[gi-1]
		}
		csrVals = make([]int64, compSet.count)
		cur := make([]int, nGroups)
		copy(cur, csrOffs[:nGroups])
		for i, tg := range tags {
			if tg != 0 {
				kv := slots[i]
				g := int(kv.k)
				csrVals[cur[g]] = kv.v
				cur[g]++
			}
		}
	}

	// Preserve old slabs until compacted records are materialized, then release them.
	// Single-slab compaction (when compTbl owns all keys in keyArena) rewrites
	// directly in place into pb.buf[:0] with zero extra slab allocation.
	numSib := len(specs)
	var singleVal [1]int64
	if len(pb.chunks) == 0 && len(compTbl.zeroCopyChunks) == 0 {
		pb.buf = pb.buf[:0]
		pb.curRecs = 0
		pb.recCount = 0
		pb.valCount = 0
		pb.totalBytes = 0
		for gi := 0; gi < nGroups; gi++ {
			km := compTbl.keys[gi]
			isNull := km.length == dictDistinctNullKeyLen
			isRef := !isNull && (km.length&dictDistinctDictRefKeyFlag != 0)
			var aggs []typedAggAccum
			sibBytes := 0
			if numSib > 0 {
				aggs = compTbl.aggs[gi*numSib : (gi+1)*numSib]
				sibBytes = dictDistinctSibEncodedBytes(specs, kinds, aggs)
			}
			var vals []int64
			dc := compTbl.distinctCounts[gi]
			if dc == 1 {
				singleVal[0] = compTbl.firstVals[gi]
				vals = singleVal[:]
			} else if dc >= 2 && csrOffs != nil {
				vals = csrVals[csrOffs[gi]:csrOffs[gi+1]]
			}
			if isRef {
				recSize := 16 + 8 + sibBytes + len(vals)*8
				wantCap := 0
				if len(pb.buf)+recSize > cap(pb.buf) {
					var curVal int64
					if curMem != nil {
						curVal = curMem.Load()
					}
					wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
				}
				refCode := (uint64(compTbl.keyChunk[gi]) << 32) | uint64(km.off)
				pb.appendSliceValsRefChunked(km.hash, refCode, km.length&^dictDistinctDictRefKeyFlag, vals, specs, kinds, aggs, compTbl.aggStrArena, recSize, wantCap)
				continue
			}
			var kb []byte
			if !isNull {
				kb = compTbl.keyBytesAt(gi, km)
			}
			recSize := 16 + len(kb) + sibBytes + len(vals)*8
			wantCap := 0
			if len(pb.buf)+recSize > cap(pb.buf) {
				var curVal int64
				if curMem != nil {
					curVal = curMem.Load()
				}
				wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
			}
			pb.appendSliceValsChunked(km.hash, kb, isNull, vals, specs, kinds, aggs, compTbl.aggStrArena, recSize, wantCap)
		}
		pb.compactedRecs = pb.recCount
		pb.compactedBytes = pb.totalBytes
		return true, nil
	}

	oldChunks := pb.chunks
	oldCurKind := pb.curKind
	oldCurRaw := pb.curRaw
	oldAccounted := pb.accounted

	var fresh dictDistinctPartBuf
	var freshReserved int64
	rollbackFresh := func() {
		clear(compTbl.zeroCopyChunks)
		compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
		fresh.releaseAll(nil)
		if freshReserved > 0 && curMem != nil {
			curMem.Add(-freshReserved)
		}
	}
	for gi := 0; gi < nGroups; gi++ {
		km := compTbl.keys[gi]
		isNull := km.length == dictDistinctNullKeyLen
		isRef := !isNull && (km.length&dictDistinctDictRefKeyFlag != 0)
		var kb []byte
		keyBytesLen := 0
		if isRef {
			keyBytesLen = 8
		} else if !isNull {
			kb = compTbl.keyBytesAt(gi, km)
			keyBytesLen = len(kb)
		}
		var aggs []typedAggAccum
		sibBytes := 0
		if numSib > 0 {
			aggs = compTbl.aggs[gi*numSib : (gi+1)*numSib]
			sibBytes = dictDistinctSibEncodedBytes(specs, kinds, aggs)
		}
		var vals []int64
		dc := compTbl.distinctCounts[gi]
		if dc == 1 {
			singleVal[0] = compTbl.firstVals[gi]
			vals = singleVal[:]
		} else if dc >= 2 && csrOffs != nil {
			vals = csrVals[csrOffs[gi]:csrOffs[gi+1]]
		}
		recSize := 16 + keyBytesLen + sibBytes + len(vals)*8
		wantCap := 0
		if len(fresh.buf)+recSize > cap(fresh.buf) {
			var curVal int64
			if curMem != nil {
				curVal = curMem.Load()
			}
			wantCap = chooseNextDictSlabCap(len(fresh.chunks), cap(fresh.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
			if curMem != nil {
				if !tryReserveAtomicMem(curMem, peakMem, int64(wantCap), maxMem) {
					rollbackFresh()
					return true, ErrMemoryLimitExceeded
				}
				freshReserved += int64(wantCap)
			}
		}
		if isRef {
			refCode := (uint64(compTbl.keyChunk[gi]) << 32) | uint64(km.off)
			fresh.appendSliceValsRefChunked(km.hash, refCode, km.length&^dictDistinctDictRefKeyFlag, vals, specs, kinds, aggs, compTbl.aggStrArena, recSize, wantCap)
		} else {
			fresh.appendSliceValsChunked(km.hash, kb, isNull, vals, specs, kinds, aggs, compTbl.aggStrArena, recSize, wantCap)
		}
		if curMem != nil && fresh.capBytes != freshReserved {
			diff := fresh.capBytes - freshReserved
			if diff > 0 {
				if !tryReserveAtomicMem(curMem, peakMem, diff, maxMem) {
					rollbackFresh()
					return true, ErrMemoryLimitExceeded
				}
			} else {
				curMem.Add(diff)
			}
			freshReserved = fresh.capBytes
		}
	}
	clear(compTbl.zeroCopyChunks)
	compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]

	for i := range oldChunks {
		releaseDictSlab(oldChunks[i].kind, oldChunks[i].raw)
		oldChunks[i] = dictPooledSlab{}
	}
	if oldCurRaw != nil {
		releaseDictSlab(oldCurKind, oldCurRaw)
	}

	fresh.compactedRecs = fresh.recCount
	fresh.compactedBytes = fresh.totalBytes
	if curMem != nil {
		if oldAccounted > 0 {
			curMem.Add(-oldAccounted)
			fresh.accounted = freshReserved
		} else {
			if freshReserved > 0 {
				curMem.Add(-freshReserved)
			}
			fresh.accounted = 0
		}
	} else {
		fresh.accounted = oldAccounted
	}
	*pb = fresh
	return true, nil
}

func (t *dictDistinctPhase2Table) fillTupleBorrowed(
	gi int,
	p pairHashPlan,
	sibKinds []siblingAggKind,
	sem NullSemantics,
	exactIntSumString bool,
	dst []Value,
) {
	km := t.keys[gi]
	if km.length == dictDistinctNullKeyLen {
		dst[0] = NullValue()
	} else {
		dst[0] = StringBytesValue(t.keyBytesAt(gi, km))
	}
	dc := t.distinctCounts[gi]
	for _, ai := range p.distinctAggIdxs {
		dst[1+ai] = Int64Value(dc)
	}
	if len(p.siblingAggs) > 0 {
		base := gi * len(p.siblingAggs)
		for si, sp := range p.siblingAggs {
			dst[1+sp.aggIdx] = finalizeTypedAggValue(&t.aggs[base+si], sp.op, sibKinds[si], t.aggStrArena, sem, exactIntSumString, true)
		}
	}
}

// ============================================================================
// Main 2-Phase L2-Partitioned Dict-Key COUNT(DISTINCT) Executor
// ============================================================================

// dictDistinctPartWantPopulateDictHashes reports whether scan-wide DictHashes
// should be populated for execColumnarDictKeyPartitionedCountDistinct.
// When hasFastFilter is true, delegate to dictEvalPartWantPopulateDictHashes so
// any dict LIKE/NOT LIKE or non-key dict predicate disables scan-wide hashing
// of non-key dicts (such as Title/URL in Q22).
func dictDistinctPartWantPopulateDictHashes(hasFastFilter bool, keySlots []int, fastFilter []columnarFastPred) bool {
	if !hasFastFilter {
		return true
	}
	keySlot := -1
	if len(keySlots) == 1 {
		keySlot = keySlots[0]
	}
	return dictEvalPartWantPopulateDictHashes(false, keySlot, fastFilter)
}

// filterLazyDictDistinctZonePreds keeps non-LIKE zone predicates and LIKE
// predicates on PREWHERE columns while dropping non-PREWHERE positive LIKE
// (checked by PartDictFilter) and non-PREWHERE negated NOT LIKE (checked
// lazily per surviving row) so the zone pass never scans a wide NOT LIKE
// dictionary ahead of a zero-hit deferred positive LIKE.
func filterLazyDictDistinctZonePreds(preCols []string, zonePreds []collections.ColumnZonePredicate) []collections.ColumnZonePredicate {
	filteredZone := make([]collections.ColumnZonePredicate, 0, len(zonePreds))
	for _, zp := range zonePreds {
		inPreFilter := false
		for _, pc := range preCols {
			if pc == zp.Column {
				inPreFilter = true
				break
			}
		}
		if inPreFilter || zp.Op != collections.ColumnZoneOpLike {
			filteredZone = append(filteredZone, zp)
		}
	}
	return filteredZone
}

func (cp *CompiledPlan) execColumnarDictKeyPartitionedCountDistinct(
	ctx context.Context,
	p pairHashPlan,
	fastFilter []columnarFastPred,
	hasFastFilter bool,
	sameColDictFilter bool,
	zonePreds []collections.ColumnZonePredicate,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if isColumnarStringField(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, p.valSlot) {
		return cp.execColumnarDictKeyPartitionedCountDistinctString(
			ctx, p, fastFilter, hasFastFilter, sameColDictFilter, zonePreds, workers, maxMem, maxScan, stats,
		)
	}
	if workers < 1 {
		workers = 1
	}
	phase1Workers := phase1ScatterWorkers(workers)

	numParts, partShift := chooseDictDistinctParts(workers, maxMem)
	pressureWatermark := (maxMem * 3) / 4
	spillWatermark := (maxMem * 7) / 8
	tinyBudget := maxMem > 0 && maxMem < 1<<20
	allowSpill := maxMem >= dictDistinctMinSpillBudget
	if maxMem > 0 && allowSpill && phase1Workers > 1 {
		if maxByMem := int(maxMem / (384 << 10)); maxByMem < phase1Workers {
			phase1Workers = max(maxByMem, 1)
		}
	}

	var preFilter *columnarPreFilterSpec
	useLazyDictLike := hasFastFilter && !sameColDictFilter && !lazyDictLikeForceDisable.Load() && fastFilterHasCheapAndExpensiveDictLike(fastFilter)
	deferLikeFromPreFilter := useLazyDictLike && maxScan <= 0 && cp.allowsRawDictFilterCallbacks(ctx)
	if hasFastFilter {
		if deferLikeFromPreFilter {
			preFilter = buildColumnarPreFilterSpecWithLazyLike(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
		} else {
			preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
		}
	}
	if hasFastFilter && deferLikeFromPreFilter && len(zonePreds) > 0 && fastFilterHasDictPred(fastFilter) {
		filteredZone := filterLazyDictDistinctZonePreds(preFilter.preFilterColumns(), zonePreds)
		if len(filteredZone) != len(zonePreds) {
			zonePreds = filteredZone
			fastFilter = append([]columnarFastPred(nil), fastFilter...)
			bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
			if preFilter != nil {
				preFilter = buildColumnarPreFilterSpecWithLazyLike(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
			}
		}
	}
	var filterOnlyCols []bool
	if hasFastFilter && len(zonePreds) > 0 {
		filterOnlyCols = computePairHashFilterOnlyColumns(cp, p, fastFilter, zonePreds)
	}
	var (
		workerPartLUTs   []columnarPartLUTCache
		workerLazyCaches []columnarLazyDictLikeCache
		sameColCaches    []sameColDictFilterCache
		workerSelRows    [][]int
		selRowsBudget    int64
	)
	if maxMem > 0 {
		selRowsBudget = max(maxMem/int64(phase1Workers*8), 4096)
	}
	if hasFastFilter {
		workerPartLUTs = make([]columnarPartLUTCache, phase1Workers)
		workerSelRows = make([][]int, phase1Workers)
		defer func() {
			for i := range workerSelRows {
				if workerSelRows[i] != nil {
					releaseSelRowsSlab(workerSelRows[i])
					workerSelRows[i] = nil
				}
			}
		}()
		if useLazyDictLike {
			workerLazyCaches = make([]columnarLazyDictLikeCache, phase1Workers)
			defer func() {
				for i := range workerLazyCaches {
					workerLazyCaches[i].release()
				}
			}()
		}
		if sameColDictFilter {
			sameColCaches = make([]sameColDictFilterCache, phase1Workers)
		}
	}

	var (
		scanCount   atomic.Int64
		curMem      atomic.Int64
		peakMem     atomic.Int64
		fallbackHit atomic.Bool
		schemaReady atomic.Bool
		schemaMu    sync.Mutex

		// Immutable after schemaReady.Store(true).
		lockedKeyKinds []collections.ProjectedColumnKind
		lockedSibKinds []siblingAggKind

		workerParts      = make([]*dictDistinctWorkerParts, phase1Workers)
		workerScratches  = make([]*dictDistinctBatchScratch, phase1Workers)
		workerCompTbls   = make([]*dictDistinctPhase2Table, phase1Workers)
		workerCompSets   = make([]*pairFlatSet, phase1Workers)
		workerCompSetMem = make([]int64, phase1Workers)

		spillStoreMu     sync.Mutex
		spillStorePtr    atomic.Pointer[dictEvalSpillStore]
		spilledPartRecs  []atomic.Int64
		spilledPartVals  []atomic.Int64
		spilledPartBytes []atomic.Int64
		spillRequested   atomic.Bool
		workerMu         = make([]sync.Mutex, phase1Workers)
	)
	getOrCreateSpillStore := func() *dictEvalSpillStore {
		if s := spillStorePtr.Load(); s != nil {
			return s
		}
		spillStoreMu.Lock()
		defer spillStoreMu.Unlock()
		if s := spillStorePtr.Load(); s != nil {
			return s
		}
		spilledPartRecs = make([]atomic.Int64, numParts)
		spilledPartVals = make([]atomic.Int64, numParts)
		spilledPartBytes = make([]atomic.Int64, numParts)
		s := newDictEvalSpillStore(numParts, maxMem, &curMem, &peakMem, "")
		spillStorePtr.Store(s)
		return s
	}
	spillWorkerPart := func(wp *dictDistinctWorkerParts, pi int) (int64, error) {
		if wp == nil {
			return 0, nil
		}
		pb := &wp.parts[pi]
		if pb.recCount == 0 {
			return 0, nil
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		s := getOrCreateSpillStore()
		var recsSpilled, bytesSpilled int64
		for ci := range pb.chunks {
			ch := &pb.chunks[ci]
			if ch.recs > 0 && len(ch.data) > 0 {
				if err := s.AppendChunk(pi, ch.data, ch.recs); err != nil {
					return 0, err
				}
				recsSpilled += int64(ch.recs)
				bytesSpilled += int64(len(ch.data))
			}
		}
		if pb.curRecs > 0 && len(pb.buf) > 0 {
			if err := s.AppendChunk(pi, pb.buf, pb.curRecs); err != nil {
				return 0, err
			}
			recsSpilled += int64(pb.curRecs)
			bytesSpilled += int64(len(pb.buf))
		}
		if recsSpilled > 0 {
			spilledPartRecs[pi].Add(recsSpilled)
			spilledPartVals[pi].Add(int64(pb.valCount))
			spilledPartBytes[pi].Add(bytesSpilled)
			dictDistinctPartSpillEvents.Add(1)
		}
		freed := pb.accounted
		pb.releaseAll(&curMem)
		return freed, nil
	}
	spillWorkerParts := func(wp *dictDistinctWorkerParts) (int64, error) {
		if wp == nil {
			return 0, nil
		}
		var totalFreed int64
		for pi := 0; pi < numParts; pi++ {
			if wp.parts[pi].recCount == 0 {
				if wp.parts[pi].accounted > 0 || cap(wp.parts[pi].buf) > 0 || len(wp.parts[pi].chunks) > 0 {
					totalFreed += wp.parts[pi].accounted
					wp.parts[pi].releaseAll(&curMem)
				}
				continue
			}
			freed, err := spillWorkerPart(wp, pi)
			if err != nil {
				return totalFreed, err
			}
			totalFreed += freed
		}
		if s := spillStorePtr.Load(); s != nil && maxMem > 0 && curMem.Load() >= spillWatermark {
			if err := s.DropWriterBuffers(); err != nil {
				return totalFreed, err
			}
		}
		return totalFreed, nil
	}
	var releaseComp, releaseScratch func(w int)
	spillIdlePeersAndDrop := func(selfID int) error {
		if !allowSpill {
			return nil
		}
		spillRequested.Store(true)
		for other := 0; other < phase1Workers; other++ {
			if other == selfID {
				continue
			}
			if !workerMu[other].TryLock() {
				continue
			}
			_, serr := spillWorkerParts(workerParts[other])
			if releaseComp != nil {
				releaseComp(other)
			}
			if releaseScratch != nil {
				releaseScratch(other)
			}
			workerMu[other].Unlock()
			if serr != nil {
				return serr
			}
		}
		if s := spillStorePtr.Load(); s != nil {
			if derr := s.DropWriterBuffers(); derr != nil {
				return derr
			}
		}
		return nil
	}
	if preFilter != nil {
		preFilter.setMemoryBudget(&curMem, maxMem)
		defer preFilter.release()
	}
	for i := range workerPartLUTs {
		workerPartLUTs[i].setMemoryBudget(&curMem, maxMem)
	}
	if len(workerPartLUTs) > 0 {
		defer func() {
			for i := range workerPartLUTs {
				workerPartLUTs[i].release()
			}
		}()
	}
	for i := range sameColCaches {
		sameColCaches[i].setMemoryBudget(&curMem, maxMem)
	}
	if len(sameColCaches) > 0 {
		defer func() {
			for i := range sameColCaches {
				sameColCaches[i].release()
			}
		}()
	}
	for i := range workerLazyCaches {
		workerLazyCaches[i].setMemoryBudget(&curMem, &peakMem, maxMem)
	}
	numSib := len(p.siblingAggs)
	sem := cp.opts.NullSemantics
	minSlabCap, maxSlabCap := chooseDictSlabBounds(phase1Workers, numParts, maxMem)

	var dictReg *radixDictRefRegistry
	if !tinyBudget && !radixDictRefForceDisable.Load() {
		if maxMem == 0 {
			dictReg = newRadixDictRefRegistry(0)
		} else if maxMem >= 4<<20 {
			dictReg = newRadixDictRefRegistry(maxMem / 4)
		}
	}

	// A reduced slab layout grows from small buffers as partitions receive
	// rows. Oversized warm slabs for untouched partitions would compete with
	// batch scratch and partition growth before the scan can release them.
	maxWarmSlabCap := dictSlabTier2Size
	if minSlabCap < dictSlabTier0Size {
		maxWarmSlabCap = minSlabCap
	}
	perWorkerPoolCap := int64(0)
	if maxMem > 0 {
		perWorkerPoolCap = max((maxMem*5)/(int64(phase1Workers)*8), 1)
	}
	getWorkerParts := func(workerID int) *dictDistinctWorkerParts {
		if wp := workerParts[workerID]; wp != nil {
			return wp
		}
		var wp *dictDistinctWorkerParts
		if tinyBudget || (maxMem > 0 && maxMem <= 2<<20) {
			wp = newDictDistinctWorkerParts(numParts)
		} else {
			wp = acquireDictDistinctWorkerParts(numParts, maxWarmSlabCap, perWorkerPoolCap)
			if wp.cachedCapBytes > 0 {
				if !tryReserveAtomicMem(&curMem, &peakMem, wp.cachedCapBytes, maxMem) {
					releaseDictDistinctWorkerParts(wp, numParts, nil)
					wp = newDictDistinctWorkerParts(numParts)
				}
			}
		}
		workerParts[workerID] = wp
		return wp
	}

	releaseComp = func(w int) {
		if t := workerCompTbls[w]; t != nil {
			if t.accounted > 0 {
				curMem.Add(-t.accounted)
				t.accounted = 0
			}
			releaseDictDistinctPhase2Table(t)
			workerCompTbls[w] = nil
		}
		if s := workerCompSets[w]; s != nil {
			releaseDictDistinctPairSet(s, &curMem, &workerCompSetMem[w])
			workerCompSets[w] = nil
		}
	}

	releaseScratch = func(w int) {
		if sc := workerScratches[w]; sc != nil {
			if sc.accounted > 0 {
				curMem.Add(-sc.accounted)
				sc.accounted = 0
			}
			releaseDictDistinctScratch(sc)
			workerScratches[w] = nil
		}
	}

	defer func() {
		if s := spillStorePtr.Load(); s != nil {
			s.Close()
		}
		for w := 0; w < phase1Workers; w++ {
			releaseScratch(w)
			releaseComp(w)
			if wp := workerParts[w]; wp != nil {
				releaseDictDistinctWorkerParts(wp, numParts, &curMem)
				workerParts[w] = nil
			}
		}
	}()

	getComp := func(w int) (*dictDistinctPhase2Table, *pairFlatSet, error) {
		if workerCompTbls[w] != nil && workerCompSets[w] != nil {
			return workerCompTbls[w], workerCompSets[w], nil
		}
		var capBudget int64
		if maxMem > 0 {
			capBudget = max(maxMem/int64(phase1Workers*4), 1)
		}
		t := acquireDictDistinctPhase2Table(64, numSib, capBudget)
		initBytes := t.approxBytes()
		if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
			if initBytes > 256 {
				releaseDictDistinctPhase2Table(t)
				t = newDictDistinctPhase2Table(64, numSib)
				initBytes = t.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
					return nil, nil, ErrMemoryLimitExceeded
				}
			} else {
				return nil, nil, ErrMemoryLimitExceeded
			}
		}
		t.accounted = initBytes
		t.dictReg = dictReg
		workerCompTbls[w] = t
		setBudget := capBudget
		if maxMem > 0 {
			setBudget = max(capBudget-initBytes, 0)
			if setBudget == 0 {
				workerCompSets[w] = &pairFlatSet{}
				return t, workerCompSets[w], nil
			}
		}
		workerCompSets[w] = acquireDictDistinctPairSet(setBudget, maxMem, &curMem, &peakMem, &workerCompSetMem[w])
		return t, workerCompSets[w], nil
	}

	compactAllWorkerParts := func(w int, wp *dictDistinctWorkerParts, skipPart int) error {
		compTbl, compSet, err := getComp(w)
		if err != nil {
			for pi := 0; pi < numParts; pi++ {
				if pi == skipPart {
					continue
				}
				opb := &wp.parts[pi]
				opb.shrinkToFit()
				if nb := opb.approxBytes(); nb < opb.accounted {
					curMem.Add(nb - opb.accounted)
					opb.accounted = nb
				}
			}
			return nil
		}
		compactOne := func(pi int) error {
			opb := &wp.parts[pi]
			if opb.recCount > opb.compactedRecs {
				safe, cerr := opb.compactInPlaceBounded(
					p.siblingAggs, lockedSibKinds, sem,
					compTbl, compSet, &workerCompSetMem[w],
					minSlabCap, maxSlabCap,
					maxMem, &curMem, &peakMem,
				)
				if !safe {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				_ = cerr
			}
			opb.shrinkToFit()
			nb := opb.approxBytes()
			if nb < opb.accounted {
				curMem.Add(nb - opb.accounted)
				opb.accounted = nb
			} else if nb > opb.accounted {
				if !tryReserveAtomicMem(&curMem, &peakMem, nb-opb.accounted, maxMem) {
					return ErrMemoryLimitExceeded
				}
				opb.accounted = nb
			}
			return nil
		}
		for pi := 0; pi < numParts; pi++ {
			if pi == skipPart {
				continue
			}
			if err := compactOne(pi); err != nil {
				releaseComp(w)
				if allowSpill && errors.Is(err, ErrMemoryLimitExceeded) {
					_, serr := spillWorkerParts(wp)
					return serr
				}
				return err
			}
		}
		if skipPart >= 0 {
			if err := compactOne(skipPart); err != nil {
				releaseComp(w)
				if allowSpill && errors.Is(err, ErrMemoryLimitExceeded) {
					_, serr := spillWorkerParts(wp)
					return serr
				}
				return err
			}
		}
		releaseComp(w)
		return nil
	}

	ensurePartRoom := func(w int, wp *dictDistinctWorkerParts, partIdx int, recSize int) (*dictDistinctPartBuf, int, error) {
		pb := &wp.parts[partIdx]
		if len(pb.buf)+recSize <= cap(pb.buf) {
			return pb, 0, nil
		}

		uncompRecs := pb.recCount - pb.compactedRecs
		uncompBytes := pb.totalBytes - pb.compactedBytes
		underPressure := maxMem > 0 && (tinyBudget || curMem.Load() >= pressureWatermark)
		if uncompRecs >= max(dictDistinctPartCompactMin, pb.compactedRecs) ||
			uncompBytes >= max(dictDistinctPartCompactBytes, pb.compactedBytes) ||
			(underPressure && uncompRecs > 0) {
			if compTbl, compSet, err := getComp(w); err == nil {
				safe, _ := pb.compactInPlaceBounded(
					p.siblingAggs, lockedSibKinds, sem,
					compTbl, compSet, &workerCompSetMem[w],
					minSlabCap, maxSlabCap,
					maxMem, &curMem, &peakMem,
				)
				if !safe {
					fallbackHit.Store(true)
					return nil, 0, errUnnestEarlyStop
				}
				if underPressure {
					releaseComp(w)
				}
			}
			if len(pb.buf)+recSize <= cap(pb.buf) {
				return pb, 0, nil
			}
		}

		var curVal int64
		if maxMem > 0 {
			curVal = curMem.Load()
		}
		wantCap := chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)

		if maxMem > 0 {
			proj := pb.projectedBytesAfterAppend(recSize, wantCap)
			if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem {
				if err := compactAllWorkerParts(w, wp, partIdx); err != nil {
					return nil, 0, err
				}
				if len(pb.buf)+recSize <= cap(pb.buf) {
					return pb, 0, nil
				}
				curVal = curMem.Load()
				wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
				proj = pb.projectedBytesAfterAppend(recSize, wantCap)
				if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem {
					if allowSpill {
						if _, err := spillWorkerParts(wp); err != nil {
							return nil, 0, err
						}
						if err := spillIdlePeersAndDrop(w); err != nil {
							return nil, 0, err
						}
						curVal = curMem.Load()
						wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
						if wantCap < recSize {
							wantCap = recSize
						}
						proj = pb.projectedBytesAfterAppend(recSize, wantCap)
						if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem && wantCap > recSize {
							wantCap = recSize
							proj = pb.projectedBytesAfterAppend(recSize, wantCap)
						}
						if proj <= pb.accounted || curVal+(proj-pb.accounted) <= maxMem {
							return pb, wantCap, nil
						}
					}
					return nil, 0, ErrMemoryLimitExceeded
				}
			}
		}
		return pb, wantCap, nil
	}

	chargePartGrowth := func(w int, wp *dictDistinctWorkerParts, partIdx int, pb *dictDistinctPartBuf) error {
		curBytes := pb.approxBytes()
		if curBytes > pb.accounted {
			delta := curBytes - pb.accounted
			if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
				if err := compactAllWorkerParts(w, wp, partIdx); err != nil {
					if allowSpill && errors.Is(err, ErrMemoryLimitExceeded) {
						_, serr := spillWorkerParts(wp)
						return serr
					}
					return err
				}
				if allowSpill && maxMem > 0 && curMem.Load() >= spillWatermark {
					if _, serr := spillWorkerParts(wp); serr != nil {
						return serr
					}
				}
				return nil
			}
			pb.accounted = curBytes
		}
		return nil
	}

	var dictReqs map[string]collections.ProjectedDictRequirement
	if hasFastFilter {
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, nil, false)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
	}
	// Prefer zero-copy granule decoding: PreFilterGranule when preFilter is
	// active (skipping high-cardinality distinct-target columns on filtered-out
	// granules), ZeroCopyGranules when unfiltered or all columns are filter cols.
	usePreFilterGranule := preFilter != nil
	useZeroCopyGranules := preFilter == nil
	// Avoid scan-wide PopulateDictHashes when any dict LIKE/NOT LIKE or non-key
	// dict predicate is active, since it hashes every decoded dict column
	// (including non-key filter columns such as Title/URL in Q22). Surviving key
	// codes are hashed on demand via sc.ensureCodeHash / xxh3.Hash.
	populateDictHashes := wantPopulateDictHashes(dictDistinctPartWantPopulateDictHashes(hasFastFilter, p.keySlots, fastFilter) && len(dictReqs) == 0)
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       phase1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            populateDictHashes,
		DictRequirements:              dictReqs,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		ZeroCopyGranules:              useZeroCopyGranules,
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if usePreFilterGranule {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	}
	if deferLikeFromPreFilter {
		preCols := preFilter.preFilterColumns()
		scanOpts.PartDictFilter = func(workerID int, gen, partID uint64, partIdx int, lookup func(colName string) (collections.ProjectedColumnSlice, bool)) bool {
			return workerLazyCaches[workerID].evalPartDictLikePrefilter(cp.columnarFields, preCols, fastFilter, gen, partID, partIdx, lookup)
		}
		var granuleDictCols []string
		for i := range fastFilter {
			p := &fastFilter[i]
			if !isExpensiveDictLikePred(p) || p.negated || p.slotIdx < 0 || p.slotIdx >= len(cp.columnarFields) {
				continue
			}
			colName := cp.columnarFields[p.slotIdx]
			skip := false
			for _, pc := range preCols {
				if pc == colName {
					skip = true
					break
				}
			}
			if skip {
				continue
			}
			seen := false
			for _, existing := range granuleDictCols {
				if existing == colName {
					seen = true
					break
				}
			}
			if !seen {
				granuleDictCols = append(granuleDictCols, colName)
			}
		}
		if len(granuleDictCols) > 0 {
			scanOpts.GranuleDictColFilterCols = granuleDictCols
			scanOpts.GranuleDictColFilter = func(workerID int, gen, partID uint64, partIdx int, col *collections.ProjectedColumnSlice, visible []bool) bool {
				return workerLazyCaches[workerID].granuleMatchesCachedDictLike(cp.columnarFields, fastFilter, gen, partID, partIdx, col, visible)
			}
		}
	}

	// Phase 1: Parallel per-batch dict-code coalescing & hash-disjoint scatter.
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackHit.Load() {
			return errUnnestEarlyStop
		}
		if workerID < 0 || workerID >= phase1Workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if batch.Rows == 0 {
			return nil
		}
		if allowSpill {
			workerMu[workerID].Lock()
			defer func() {
				if spillRequested.Load() {
					if releaseComp != nil {
						releaseComp(workerID)
					}
					if releaseScratch != nil {
						releaseScratch(workerID)
					}
				}
				workerMu[workerID].Unlock()
			}()
			if spillRequested.Load() {
				if curMem.Load() < maxMem/2 {
					spillRequested.Store(false)
				} else if wp := workerParts[workerID]; wp != nil {
					if _, serr := spillWorkerParts(wp); serr != nil {
						return serr
					}
				}
			}
		}

		if !schemaReady.Load() {
			schemaMu.Lock()
			if !schemaReady.Load() && !fallbackHit.Load() {
				kk, sk, singleI64, ok := classifyDistinctBatchSchema(batch, p, sem)
				if !ok || singleI64 || len(kk) != 1 || kk[0] != collections.ProjectedColumnString {
					fallbackHit.Store(true)
					schemaMu.Unlock()
					return errUnnestEarlyStop
				}
				lockedKeyKinds = kk
				lockedSibKinds = sk
				schemaReady.Store(true)
			}
			schemaMu.Unlock()
			if fallbackHit.Load() {
				return errUnnestEarlyStop
			}
		}

		if !validateDistinctBatchSchema(batch, p, lockedKeyKinds, lockedSibKinds, sem) {
			fallbackHit.Store(true)
			return errUnnestEarlyStop
		}

		if preFilter == nil {
			visCount := columnarBatchVisibleRows(batch)
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}

		sc := workerScratches[workerID]
		useSameColDictPushdown := sameColDictFilter

		var (
			matched        []int
			lutScratch     []uint8
			lutScratch2    []uint8
			filterMode     dictKeyFilterMode
			filterLUT      []uint8
			filterCode     int64
			batchHasFilter bool
		)

		keyCol0 := &batch.Columns[p.keySlots[0]]
		if useSameColDictPushdown {
			if ((keyCol0.Valid != nil || keyCol0.Missing != nil) && sem != NullSemanticsSQL) || !isDictStringColumn(keyCol0, batch.Rows) {
				fallbackHit.Store(true)
				return errUnnestEarlyStop
			}
			if sc != nil {
				lutScratch = sc.lutScratch
				lutScratch2 = sc.lutScratch2
			}
			var ferr error
			filterMode, filterCode, _, filterLUT, ferr = resolveSameColDictFilter(
				&sameColCaches[workerID],
				preFilter,
				workerID,
				batch,
				keyCol0,
				fastFilter,
				sem,
				&lutScratch,
				&lutScratch2,
			)
			if ferr != nil {
				return ferr
			}
			if sc != nil {
				sc.lutScratch = lutScratch
				sc.lutScratch2 = lutScratch2
			} else {
				// No worker scratch state owns these buffers yet; refund on empty return.
				if filterMode == dictFilterEmpty {
					lutScratch = nil
					lutScratch2 = nil
					sameColCaches[workerID].release()
				}
			}
			if filterMode == dictFilterEmpty {
				return nil
			}
		} else if hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, sem) {
			batchHasFilter = true
			var selRows []int
			if sc != nil {
				if sc.selRows == nil && !tinyBudget {
					sc.selRows = acquireSelRowsSlab(selRowsBudget)
				}
				selRows = sc.selRows[:0]
			} else if workerSelRows != nil {
				if workerSelRows[workerID] == nil && !tinyBudget {
					workerSelRows[workerID] = acquireSelRowsSlab(selRowsBudget)
				}
				selRows = workerSelRows[workerID][:0]
			}
			if cachedLUTs, cachedOrder, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
				matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, cachedLUTs, cachedOrder, selRows)
				if sc != nil {
					sc.selRows = matched[:0]
				} else if workerSelRows != nil {
					workerSelRows[workerID] = matched[:0]
				}
				if len(matched) == 0 {
					return nil
				}
			} else if useLazyDictLike {
				if cachedLUTs, preToFull := preFilter.cachedLUTsForPart(workerID, batch); len(cachedLUTs) > 0 {
					workerLazyCaches[workerID].seedCachedLUTs(batch, fastFilter, cachedLUTs, preToFull)
				}
				var ok bool
				matched, ok = workerLazyCaches[workerID].evalFilter(batch, fastFilter, selRows, sem)
				if !ok {
					if err := workerLazyCaches[workerID].takeBudgetErr(); err != nil {
						return err
					}
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				if sc != nil {
					sc.selRows = matched[:0]
				} else if workerSelRows != nil {
					workerSelRows[workerID] = matched[:0]
				}
				if len(matched) == 0 {
					return nil
				}
			} else {
				var activeLUTs [][]uint8
				var activeOrder []int
				if cachedLUTs, cachedOrder, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
					activeLUTs = cachedLUTs
					activeOrder = cachedOrder
				} else {
					luts, order, allTrue, impossible, ok := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, sem)
					if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
						return err
					}
					if !ok {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
					if impossible {
						return nil
					}
					if allTrue {
						batchHasFilter = false
					} else {
						activeLUTs = luts
						activeOrder = order
					}
				}
				if batchHasFilter {
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, activeLUTs, activeOrder, selRows)
					if sc != nil {
						sc.selRows = matched[:0]
					} else if workerSelRows != nil {
						workerSelRows[workerID] = matched[:0]
					}
					if len(matched) == 0 {
						return nil
					}
				}
			}
		}

		if sc == nil {
			var scratchCap int64
			if maxMem > 0 {
				// Bound per-worker pooled scratch checkout so concurrent workers
				// never consume more than half the query budget on warm scratch
				// alone (leaving guaranteed headroom for warm worker partition
				// slabs, dictRef pins, and Phase-1 compaction under tight budgets
				// like 4 MiB). For generous budgets (>= 64 MiB), allow up to
				// min(maxMem/4, avail/2) so 300K+ pooled scratches remain
				// reachable across 16+ workers while still gated by
				// tryReserveAtomicMem.
				avail := maxMem - curMem.Load()
				if avail < 1 {
					avail = 1
				}
				perWorkerShare := max(maxMem/int64(phase1Workers*2), 1)
				if maxMem >= DefaultMaxMemoryBytes {
					scratchCap = max(min(maxMem/4, avail/2), 1)
				} else {
					scratchCap = min(perWorkerShare, max(avail/2, 1))
				}
			}
			sc = acquireDictDistinctScratch(scratchCap)
			if initB := sc.approxBytes(); initB > 0 {
				if !tryReserveAtomicMem(&curMem, &peakMem, initB, maxMem) {
					releaseDictDistinctScratch(sc)
					sc = &dictDistinctBatchScratch{nullActiveIdx: -1}
				} else {
					sc.accounted = initB
				}
			}
			sc.lutScratch = lutScratch
			sc.lutScratch2 = lutScratch2
			if matched != nil {
				if sc.selRows != nil {
					releaseSelRowsSlab(sc.selRows)
				}
				sc.selRows = matched[:0]
				if workerSelRows != nil {
					workerSelRows[workerID] = nil // ownership transferred to sc
				}
			}
			if maxMem <= 0 || maxMem >= 4<<20 {
				sc.dpc = acquireDictPairCache()
			}
			if !partPairDedupForceDisable.Load() && (maxMem <= 0 || int64(phase1Workers)*partPairDedupBytes <= maxMem/4) {
				if tryReserveAtomicMem(&curMem, &peakMem, partPairDedupBytes, maxMem) {
					sc.partDedup = acquirePartPairDedupTable()
					sc.accounted += partPairDedupBytes
				}
			}
			workerScratches[workerID] = sc
		}

		wp := getWorkerParts(workerID)
		vCol := &batch.Columns[p.valSlot]
		vs := vCol.Int64s
		valNullable := vCol.Valid != nil || vCol.Missing != nil
		keyNullable := keyCol0.Valid != nil || keyCol0.Missing != nil
		isDict := isDictStringColumn(keyCol0, batch.Rows)
		dictLen := 0
		if isDict {
			dictLen = dictColumnLen(keyCol0)
		}

		useCoalesce := false
		sameDictPart := false
		var dpc *dictPairCache
		var partDedup *partPairDedupTable
		if isDict && dictLen > 0 {
			sameDictPart = sc.hasLastDictPart &&
				(batch.Generation != 0 || batch.PartID != 0) &&
				batch.Generation == sc.lastDictPartGen &&
				batch.PartID == sc.lastDictPartID &&
				batch.PartIdx == sc.lastDictPartIdx &&
				dictLen == sc.lastDictLen
			if sc.dpc != nil {
				if !sameDictPart {
					sc.dpc.nextPart()
				}
				dpc = sc.dpc
			}
			if sc.partDedup != nil {
				if !sameDictPart {
					sc.partDedup.nextPart()
				}
				partDedup = sc.partDedup
			}
			sc.hasLastDictPart = true
			sc.lastDictPartGen = batch.Generation
			sc.lastDictPartID = batch.PartID
			sc.lastDictPartIdx = batch.PartIdx
			sc.lastDictLen = dictLen

			if sc.nextCodeMap(dictLen, maxMem, &curMem, &peakMem) {
				useCoalesce = true
			}
		}

		// =====================================================================
		// Path 1: Per-Batch Dict-Code Coalescing + Hash-Disjoint Scatter
		// =====================================================================
		if useCoalesce {
			dictCodesU32 := keyCol0.DictCodesU32
			hasU32 := len(dictCodesU32) == batch.Rows
			dictCodes := keyCol0.DictCodes
			uDict := uint64(dictLen)
			n := batch.Rows
			if hasU32 && len(vs) >= n {
				dictCodesU32 = dictCodesU32[:n]
				vs = vs[:n]
			} else if len(dictCodes) >= n && len(vs) >= n {
				dictCodes = dictCodes[:n]
				vs = vs[:n]
			}
			getCode := func(r int) int64 {
				if hasU32 {
					return int64(dictCodesU32[r])
				}
				return dictCodes[r]
			}
			vis := batch.Visible

			preHashes := keyCol0.DictHashes
			hasPreHashes := len(preHashes) >= dictLen
			if hasPreHashes {
				preHashes = preHashes[:dictLen]
			}

			// Optional per-part code->hash cache under ZeroCopyGranules so
			// repeated codes across granules of the same part never re-hash
			// when precomputed DictHashes are unavailable.
			useCodeHash := false
			var codeHash []dictDistinctHashSlot
			var codeHashGen uint32
			if !hasPreHashes && (useZeroCopyGranules || usePreFilterGranule) && batch.Granules == 1 && (batch.Generation != 0 || batch.PartID != 0) {
				if sc.ensureCodeHash(dictLen, batch.Generation, batch.PartID, batch.PartIdx, maxMem, &curMem, &peakMem) {
					useCodeHash = true
					codeHash = sc.codeHash
					codeHashGen = sc.codeHashGen
				}
			}

			dictBytes := keyCol0.DictBytes
			dictOffsets := keyCol0.DictOffsets
			dictArena := keyCol0.DictArena
			dictStrs := keyCol0.Dict
			hasFlat := len(dictOffsets) > 1
			if hasFlat && len(dictOffsets) >= dictLen+1 {
				dictOffsets = dictOffsets[:dictLen+1]
			}

			var batchRefBase uint64
			useBatchDictRef := false
			if dictReg != nil && hasFlat && keyCol0.DictImmutable && len(dictOffsets) == dictLen+1 {
				if refID, ok := registerDictRefCharged(dictReg, dictArena, dictOffsets, maxMem, &curMem, &peakMem); ok {
					batchRefBase = uint64(refID) << 32
					useBatchDictRef = true
				}
			}

			totalUnits := n
			if batchHasFilter && !useSameColDictPushdown {
				totalUnits = len(matched)
			}
			unitStep := totalUnits
			if allowSpill && maxMem > 0 && maxMem < 4<<20 && unitStep > 512 {
				unitStep = 512
			}
			if unitStep < 1 {
				unitStep = 1
			}

			for winStart := 0; winStart < totalUnits; winStart += unitStep {
				winEnd := min(winStart+unitStep, totalUnits)
				if winStart > 0 && !sc.nextCodeMap(dictLen, maxMem, &curMem, &peakMem) {
					return ErrMemoryLimitExceeded
				}

				sc.activeCodes = sc.activeCodes[:0]
				sc.valNodes = sc.valNodes[:0]
				sc.activeAggs = sc.activeAggs[:0]
				sc.activeAggStrArena = sc.activeAggStrArena[:0]
				sc.nullActiveIdx = -1

				codeMap := sc.codeMap
				curGen := sc.codeMapGen
				activeCodes := sc.activeCodes
				valNodes := sc.valNodes

				// Ultra-fast dense path: 0 sibling aggs, non-null val (e.g. Q13).
				if numSib == 0 && !valNullable {
					var (
						lastPairCode int64
						lastPairV    int64
						hasLastPair  bool
					)
					recordCodeVal := func(c int64, v int64) {
						if hasLastPair && c == lastPairCode && v == lastPairV {
							return
						}
						lastPairCode, lastPairV, hasLastPair = c, v, true
						if uint64(c) >= uDict {
							if partDedup != nil && !partDedup.disabled && partDedup.seenOrInsert(-1, v, pairHash(-1, v)) {
								return
							}
							if sc.nullActiveIdx < 0 {
								sc.nullActiveIdx = int32(len(activeCodes))
								activeCodes = append(activeCodes, dictDistinctActiveCode{
									code:     -1,
									valCount: 1,
									headVal:  -1,
									firstVal: v,
								})
							} else {
								ac := &activeCodes[sc.nullActiveIdx]
								if v == ac.firstVal || (ac.headVal >= 0 && valNodes[ac.headVal].val == v) {
									return
								}
								ni := int32(len(valNodes))
								valNodes = append(valNodes, dictDistinctValNode{val: v, next: ac.headVal})
								ac.headVal = ni
								ac.valCount++
							}
							return
						}
						if dpc != nil && uint64(c) <= math.MaxUint32 && dpc.seenOrRecord(uint32(c), v) {
							return
						}
						if partDedup != nil && !partDedup.disabled {
							h := uint64(c)*0x9e3779b97f4a7c15 ^ uint64(v)*0xbf58476d1ce4e5b9
							if partDedup.seenOrInsert(c, v, h^(h>>32)) {
								return
							}
						}
						slot := &codeMap[c]
						if slot.gen != curGen {
							ai := int32(len(activeCodes))
							slot.gen = curGen
							slot.entry = ai
							activeCodes = append(activeCodes, dictDistinctActiveCode{
								code:     int32(c),
								valCount: 1,
								headVal:  -1,
								firstVal: v,
							})
						} else {
							ac := &activeCodes[slot.entry]
							if v == ac.firstVal || (ac.headVal >= 0 && valNodes[ac.headVal].val == v) {
								return
							}
							ni := int32(len(valNodes))
							valNodes = append(valNodes, dictDistinctValNode{val: v, next: ac.headVal})
							ac.headVal = ni
							ac.valCount++
						}
					}

					useDPC := dpc != nil && uDict <= math.MaxUint32
					if useSameColDictPushdown && !keyNullable && vis == nil {
						switch filterMode {
						case dictFilterSingleExcl:
							excl := filterCode
							for start := winStart; start < winEnd; start += 4096 {
								end := min(start+4096, winEnd)
								for r := start; r < end; r++ {
									c := getCode(r)
									if c == excl || uint64(c) >= uDict {
										continue
									}
									v := vs[r]
									if hasLastPair && c == lastPairCode && v == lastPairV {
										continue
									}
									lastPairCode, lastPairV, hasLastPair = c, v, true
									if useDPC && dpc.seenOrRecord(uint32(c), v) {
										continue
									}
									if partDedup != nil && !partDedup.disabled {
										h := uint64(c)*0x9e3779b97f4a7c15 ^ uint64(v)*0xbf58476d1ce4e5b9
										if partDedup.seenOrInsert(c, v, h^(h>>32)) {
											continue
										}
									}
									slot := &codeMap[c]
									if slot.gen != curGen {
										ai := int32(len(activeCodes))
										slot.gen = curGen
										slot.entry = ai
										activeCodes = append(activeCodes, dictDistinctActiveCode{
											code:     int32(c),
											valCount: 1,
											headVal:  -1,
											firstVal: v,
										})
									} else {
										ac := &activeCodes[slot.entry]
										if v == ac.firstVal || (ac.headVal >= 0 && valNodes[ac.headVal].val == v) {
											continue
										}
										ni := int32(len(valNodes))
										valNodes = append(valNodes, dictDistinctValNode{val: v, next: ac.headVal})
										ac.headVal = ni
										ac.valCount++
									}
								}
								if err := ctx.Err(); err != nil {
									return err
								}
							}
						case dictFilterLUTMode:
							for start := winStart; start < winEnd; start += 4096 {
								end := min(start+4096, winEnd)
								for r := start; r < end; r++ {
									c := getCode(r)
									if uint64(c) >= uDict || filterLUT[c] == 0 {
										continue
									}
									v := vs[r]
									if hasLastPair && c == lastPairCode && v == lastPairV {
										continue
									}
									lastPairCode, lastPairV, hasLastPair = c, v, true
									if useDPC && dpc.seenOrRecord(uint32(c), v) {
										continue
									}
									if partDedup != nil && !partDedup.disabled {
										h := uint64(c)*0x9e3779b97f4a7c15 ^ uint64(v)*0xbf58476d1ce4e5b9
										if partDedup.seenOrInsert(c, v, h^(h>>32)) {
											continue
										}
									}
									slot := &codeMap[c]
									if slot.gen != curGen {
										ai := int32(len(activeCodes))
										slot.gen = curGen
										slot.entry = ai
										activeCodes = append(activeCodes, dictDistinctActiveCode{
											code:     int32(c),
											valCount: 1,
											headVal:  -1,
											firstVal: v,
										})
									} else {
										ac := &activeCodes[slot.entry]
										if v == ac.firstVal || (ac.headVal >= 0 && valNodes[ac.headVal].val == v) {
											continue
										}
										ni := int32(len(valNodes))
										valNodes = append(valNodes, dictDistinctValNode{val: v, next: ac.headVal})
										ac.headVal = ni
										ac.valCount++
									}
								}
								if err := ctx.Err(); err != nil {
									return err
								}
							}
						case dictFilterAll:
							for start := winStart; start < winEnd; start += 4096 {
								end := min(start+4096, winEnd)
								for r := start; r < end; r++ {
									c := getCode(r)
									if uint64(c) >= uDict {
										continue
									}
									v := vs[r]
									if hasLastPair && c == lastPairCode && v == lastPairV {
										continue
									}
									lastPairCode, lastPairV, hasLastPair = c, v, true
									if useDPC && dpc.seenOrRecord(uint32(c), v) {
										continue
									}
									if partDedup != nil && !partDedup.disabled {
										h := uint64(c)*0x9e3779b97f4a7c15 ^ uint64(v)*0xbf58476d1ce4e5b9
										if partDedup.seenOrInsert(c, v, h^(h>>32)) {
											continue
										}
									}
									slot := &codeMap[c]
									if slot.gen != curGen {
										ai := int32(len(activeCodes))
										slot.gen = curGen
										slot.entry = ai
										activeCodes = append(activeCodes, dictDistinctActiveCode{
											code:     int32(c),
											valCount: 1,
											headVal:  -1,
											firstVal: v,
										})
									} else {
										ac := &activeCodes[slot.entry]
										if v == ac.firstVal || (ac.headVal >= 0 && valNodes[ac.headVal].val == v) {
											continue
										}
										ni := int32(len(valNodes))
										valNodes = append(valNodes, dictDistinctValNode{val: v, next: ac.headVal})
										ac.headVal = ni
										ac.valCount++
									}
								}
								if err := ctx.Err(); err != nil {
									return err
								}
							}
						case dictFilterSingleIncl:
							incl := filterCode
							for start := winStart; start < winEnd; start += 4096 {
								end := min(start+4096, winEnd)
								for r := start; r < end; r++ {
									c := getCode(r)
									if c != incl {
										continue
									}
									recordCodeVal(c, vs[r])
								}
								if err := ctx.Err(); err != nil {
									return err
								}
							}
						}
					} else if !useSameColDictPushdown && !batchHasFilter && !keyNullable && vis == nil {
						for start := winStart; start < winEnd; start += 4096 {
							end := min(start+4096, winEnd)
							for r := start; r < end; r++ {
								recordCodeVal(getCode(r), vs[r])
							}
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					} else if useSameColDictPushdown {
						switch filterMode {
						case dictFilterSingleExcl:
							excl := filterCode
							for r := winStart; r < winEnd; r++ {
								if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
									continue
								}
								c := getCode(r)
								if c == excl || uint64(c) >= uDict {
									continue
								}
								recordCodeVal(c, vs[r])
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
							}
						case dictFilterSingleIncl:
							incl := filterCode
							for r := winStart; r < winEnd; r++ {
								if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
									continue
								}
								c := getCode(r)
								if c != incl {
									continue
								}
								recordCodeVal(c, vs[r])
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
							}
						case dictFilterAll:
							for r := winStart; r < winEnd; r++ {
								if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
									continue
								}
								c := getCode(r)
								if uint64(c) >= uDict {
									continue
								}
								recordCodeVal(c, vs[r])
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
							}
						default: // dictFilterLUTMode
							for r := winStart; r < winEnd; r++ {
								if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
									continue
								}
								c := getCode(r)
								if uint64(c) >= uDict || filterLUT[c] == 0 {
									continue
								}
								recordCodeVal(c, vs[r])
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
							}
						}
					} else if batchHasFilter {
						for i := winStart; i < winEnd; i++ {
							r := matched[i]
							if keyNullable && columnarRowIsNullOrMissing(keyCol0, r) {
								recordCodeVal(-1, vs[r])
							} else {
								recordCodeVal(getCode(r), vs[r])
							}
							if i&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
						}
					} else {
						for r := winStart; r < winEnd; r++ {
							if vis != nil && !vis[r] {
								continue
							}
							if keyNullable && columnarRowIsNullOrMissing(keyCol0, r) {
								recordCodeVal(-1, vs[r])
							} else {
								recordCodeVal(getCode(r), vs[r])
							}
							if r&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
						}
					}
				} else {
					// General coalescing path: supports sibling aggregates (e.g. Q22)
					// and/or nullable distinct values and/or nullable group keys.
					processRow := func(r int) error {
						var ai int32
						var rowCode uint64 = math.MaxUint64
						kNull := keyNullable && columnarRowIsNullOrMissing(keyCol0, r)
						if !kNull {
							c := getCode(r)
							if uint64(c) >= uDict {
								kNull = true
							} else {
								rowCode = uint64(c)
								slot := &codeMap[c]
								if slot.gen != curGen {
									ai = int32(len(activeCodes))
									slot.gen = curGen
									slot.entry = ai
									activeCodes = append(activeCodes, dictDistinctActiveCode{
										code:    int32(c),
										headVal: -1,
									})
									if numSib > 0 {
										sc.appendZeroAggs(numSib)
									}
								} else {
									ai = slot.entry
								}
							}
						}
						if kNull {
							if sc.nullActiveIdx < 0 {
								ai = int32(len(activeCodes))
								sc.nullActiveIdx = ai
								activeCodes = append(activeCodes, dictDistinctActiveCode{
									code:    -1,
									headVal: -1,
								})
								if numSib > 0 {
									sc.appendZeroAggs(numSib)
								}
							} else {
								ai = sc.nullActiveIdx
							}
						}
						if numSib > 0 {
							base := int(ai) * numSib
							oldArenaCap := cap(sc.activeAggStrArena)
							safe, uerr := updateTypedAggsRow(
								batch, p.siblingAggs, lockedSibKinds,
								sc.activeAggs[base:base+numSib], &sc.activeAggStrArena,
								r, sem, maxMem, &curMem, &peakMem,
							)
							if newArenaCap := cap(sc.activeAggStrArena); newArenaCap > oldArenaCap {
								sc.accounted += int64(newArenaCap - oldArenaCap)
							}
							if uerr != nil {
								return uerr
							}
							if !safe {
								fallbackHit.Store(true)
								return errUnnestEarlyStop
							}
						}
						if !(valNullable && columnarRowIsNullOrMissing(vCol, r)) {
							v := vs[r]
							if dpc != nil && rowCode < uDict && rowCode <= math.MaxUint32 {
								if dpc.seenOrRecord(uint32(rowCode), v) {
									return nil
								}
							}
							if partDedup != nil && !partDedup.disabled {
								dedupKey := int64(-1)
								if rowCode < uDict {
									dedupKey = int64(rowCode)
								}
								h := uint64(dedupKey)*0x9e3779b97f4a7c15 ^ uint64(v)*0xbf58476d1ce4e5b9
								if partDedup.seenOrInsert(dedupKey, v, h^(h>>32)) {
									return nil
								}
							}
							ac := &activeCodes[ai]
							if ac.valCount == 0 {
								ac.firstVal = v
								ac.valCount = 1
							} else if v != ac.firstVal && (ac.headVal < 0 || valNodes[ac.headVal].val != v) {
								ni := int32(len(valNodes))
								valNodes = append(valNodes, dictDistinctValNode{val: v, next: ac.headVal})
								ac.headVal = ni
								ac.valCount++
							}
						}
						return nil
					}

					if useSameColDictPushdown {
						switch filterMode {
						case dictFilterSingleExcl:
							excl := filterCode
							for r := winStart; r < winEnd; r++ {
								if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
									continue
								}
								c := getCode(r)
								if c == excl || uint64(c) >= uDict {
									continue
								}
								if err := processRow(r); err != nil {
									return err
								}
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
							}
						case dictFilterSingleIncl:
							incl := filterCode
							for r := winStart; r < winEnd; r++ {
								if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
									continue
								}
								if getCode(r) != incl {
									continue
								}
								if err := processRow(r); err != nil {
									return err
								}
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
							}
						case dictFilterAll:
							for r := winStart; r < winEnd; r++ {
								if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
									continue
								}
								if uint64(getCode(r)) >= uDict {
									continue
								}
								if err := processRow(r); err != nil {
									return err
								}
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
							}
						default: // dictFilterLUTMode
							for r := winStart; r < winEnd; r++ {
								if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
									continue
								}
								c := getCode(r)
								if uint64(c) >= uDict || filterLUT[c] == 0 {
									continue
								}
								if err := processRow(r); err != nil {
									return err
								}
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
							}
						}
					} else if batchHasFilter {
						for i := winStart; i < winEnd; i++ {
							r := matched[i]
							if err := processRow(r); err != nil {
								return err
							}
							if i&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
						}
					} else {
						for r := winStart; r < winEnd; r++ {
							if vis != nil && !vis[r] {
								continue
							}
							if err := processRow(r); err != nil {
								return err
							}
							if r&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
						}
					}
				}

				sc.activeCodes = activeCodes
				sc.valNodes = valNodes
				if curB := sc.approxBytes(); curB > sc.accounted {
					need := curB - sc.accounted
					if !tryReserveAtomicMem(&curMem, &peakMem, need, maxMem) {
						okReserved := false
						if allowSpill {
							for attempt := 0; attempt < 4 && !okReserved; attempt++ {
								if _, serr := spillWorkerParts(wp); serr != nil {
									return serr
								}
								if serr := spillIdlePeersAndDrop(workerID); serr != nil {
									return serr
								}
								if tryReserveAtomicMem(&curMem, &peakMem, need, maxMem) {
									okReserved = true
									break
								}
								runtime.Gosched()
							}
						}
						if !okReserved {
							return ErrMemoryLimitExceeded
						}
					}
					sc.accounted = curB
				}

				if len(activeCodes) == 0 {
					continue
				}

				for ai := range activeCodes {
					if ai&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					ac := &activeCodes[ai]
					var (
						kh        uint64
						kb        []byte
						refCode   uint64
						strLen    uint32
						isNullKey bool
						isRefKey  bool
					)
					if ac.code < 0 {
						isNullKey = true
						kh = bytesKeyNullHash
					} else {
						ci := int(ac.code)
						if hasFlat {
							sStart := dictOffsets[ci]
							sEnd := dictOffsets[ci+1]
							kb = dictArena[sStart:sEnd]
							strLen = sEnd - sStart
						} else if dictBytes != nil {
							kb = dictBytes[ci]
							strLen = uint32(len(kb))
						} else {
							kb = stringAsReadOnlyBytes(dictStrs[ci])
							strLen = uint32(len(kb))
						}
						if uint64(len(kb)) > uint64(dictDistinctMaxInlineKeyLen) {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
						if useBatchDictRef {
							isRefKey = true
							if strLen == 0 {
								refCode = radixDictRefEmptyPacked
							} else {
								refCode = batchRefBase | uint64(uint32(ci))
							}
						}
						if hasPreHashes {
							kh = preHashes[ci]
						} else if useCodeHash {
							hs := &codeHash[ci]
							if hs.gen == codeHashGen {
								kh = hs.hash
							} else {
								kh = xxh3.Hash(kb)
								hs.gen = codeHashGen
								hs.hash = kh
							}
						} else {
							kh = xxh3.Hash(kb)
						}
					}

					var aggs []typedAggAccum
					sibBytes := 0
					if numSib > 0 {
						aggs = sc.activeAggs[ai*numSib : (ai+1)*numSib]
						sibBytes = dictDistinctSibEncodedBytes(p.siblingAggs, lockedSibKinds, aggs)
					}
					keyRecBytes := len(kb)
					if isRefKey {
						keyRecBytes = 8
					} else if isNullKey {
						keyRecBytes = 0
					}
					recSize := 16 + keyRecBytes + sibBytes + int(ac.valCount)*8
					partIdx := int(kh >> partShift)
					pb := &wp.parts[partIdx]
					if len(pb.buf)+recSize <= cap(pb.buf) {
						if isRefKey {
							if numSib == 0 {
								pb.appendCoalescedRefNoSibInline(kh, refCode, strLen, ac, valNodes, recSize)
							} else {
								pb.appendCoalescedRefFast(kh, refCode, strLen, ac, valNodes, p.siblingAggs, lockedSibKinds, aggs, sc.activeAggStrArena, recSize, 0)
							}
						} else if numSib == 0 && !isNullKey {
							pb.appendCoalescedNoSibInline(kh, kb, ac, valNodes, recSize)
						} else {
							pb.appendCoalescedFast(kh, kb, isNullKey, ac, valNodes, p.siblingAggs, lockedSibKinds, aggs, sc.activeAggStrArena, recSize, 0)
						}
						continue
					}
					var wantCap int
					var err error
					pb, wantCap, err = ensurePartRoom(workerID, wp, partIdx, recSize)
					if err != nil {
						return err
					}
					if isRefKey {
						pb.appendCoalescedRefFast(kh, refCode, strLen, ac, valNodes, p.siblingAggs, lockedSibKinds, aggs, sc.activeAggStrArena, recSize, wantCap)
					} else {
						pb.appendCoalescedFast(kh, kb, isNullKey, ac, valNodes, p.siblingAggs, lockedSibKinds, aggs, sc.activeAggStrArena, recSize, wantCap)
					}
					if err := chargePartGrowth(workerID, wp, partIdx, pb); err != nil {
						return err
					}
				}
			}
			return nil
		}

		// =====================================================================
		// Path 2: Direct Row-Level Scatter (plain non-dict string column or
		// ultra-tight MaxMemoryBytes where codeMap cannot fit)
		// =====================================================================
		var rowAggs []typedAggAccum
		var rowAggStrArena []byte
		if numSib > 0 {
			rowAggs = make([]typedAggAccum, numSib)
			defer func() {
				if cap(rowAggStrArena) > 0 {
					curMem.Add(-int64(cap(rowAggStrArena)))
				}
			}()
		}
		var singleVal [1]int64
		scatterSingleRow := func(r int) error {
			var (
				kb        []byte
				kh        uint64
				isNullKey bool
			)
			if keyNullable && columnarRowIsNullOrMissing(keyCol0, r) {
				isNullKey = true
				kh = bytesKeyNullHash
			} else {
				var ok bool
				kb, ok = readColumnStringBytes(keyCol0, r)
				if !ok {
					isNullKey = true
					kh = bytesKeyNullHash
				} else {
					if uint64(len(kb)) > uint64(dictDistinctMaxInlineKeyLen) {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
					if len(keyCol0.DictHashes) > 0 && len(keyCol0.DictCodesU32) == batch.Rows {
						if code := keyCol0.DictCodesU32[r]; int(code) < len(keyCol0.DictHashes) {
							kh = keyCol0.DictHashes[code]
						} else {
							kh = xxh3.Hash(kb)
						}
					} else if len(keyCol0.DictHashes) > 0 && len(keyCol0.DictCodes) == batch.Rows {
						if code := keyCol0.DictCodes[r]; uint64(code) < uint64(len(keyCol0.DictHashes)) {
							kh = keyCol0.DictHashes[code]
						} else {
							kh = xxh3.Hash(kb)
						}
					} else {
						kh = xxh3.Hash(kb)
					}
				}
			}
			sibBytes := 0
			if numSib > 0 {
				clear(rowAggs)
				rowAggStrArena = rowAggStrArena[:0]
				safe, uerr := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, rowAggs, &rowAggStrArena, r, sem, maxMem, &curMem, &peakMem)
				if uerr != nil {
					return uerr
				}
				if !safe {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				sibBytes = dictDistinctSibEncodedBytes(p.siblingAggs, lockedSibKinds, rowAggs)
			}
			var vals []int64
			if !(valNullable && columnarRowIsNullOrMissing(vCol, r)) {
				singleVal[0] = vs[r]
				vals = singleVal[:]
			}
			recSize := 16 + len(kb) + sibBytes + len(vals)*8
			partIdx := int(kh >> partShift)
			pb, wantCap, err := ensurePartRoom(workerID, wp, partIdx, recSize)
			if err != nil {
				return err
			}
			pb.appendSliceValsChunked(kh, kb, isNullKey, vals, p.siblingAggs, lockedSibKinds, rowAggs, rowAggStrArena, recSize, wantCap)
			return chargePartGrowth(workerID, wp, partIdx, pb)
		}

		vis := batch.Visible
		if useSameColDictPushdown {
			dictCodesU32 := keyCol0.DictCodesU32
			hasU32Codes := len(dictCodesU32) == batch.Rows
			dictCodes := keyCol0.DictCodes
			uDict := uint64(dictLen)
			for r := 0; r < batch.Rows; r++ {
				if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
					continue
				}
				var c int64
				if hasU32Codes {
					c = int64(dictCodesU32[r])
				} else {
					c = dictCodes[r]
				}
				if uint64(c) >= uDict {
					continue
				}
				switch filterMode {
				case dictFilterSingleExcl:
					if c == filterCode {
						continue
					}
				case dictFilterSingleIncl:
					if c != filterCode {
						continue
					}
				case dictFilterLUTMode:
					if filterLUT[c] == 0 {
						continue
					}
				}
				if err := scatterSingleRow(r); err != nil {
					return err
				}
				if r&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		} else if batchHasFilter {
			for i, r := range matched {
				if err := scatterSingleRow(r); err != nil {
					return err
				}
				if i&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		} else {
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if err := scatterSingleRow(r); err != nil {
					return err
				}
				if r&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	if err != nil && !errors.Is(err, errUnnestEarlyStop) {
		return nil, true, err
	}
	if fallbackHit.Load() {
		if stats != nil {
			stats.RowsExamined = scanCount.Load()
		}
		return nil, false, nil
	}

	totalScanned := scanCount.Load()
	if maxScan > 0 && totalScanned > maxScan {
		return nil, true, ErrScanLimitExceeded
	}

	// Free Phase-1 per-batch scratches, compactors, and scan-only LUT caches
	// before Phase 2 budgeting starts.
	for w := 0; w < phase1Workers; w++ {
		releaseScratch(w)
		releaseComp(w)
	}
	for w := range workerPartLUTs {
		workerPartLUTs[w].release()
	}
	for w := range workerSelRows {
		if workerSelRows[w] != nil {
			releaseSelRowsSlab(workerSelRows[w])
			workerSelRows[w] = nil
		}
	}
	for w := range workerLazyCaches {
		workerLazyCaches[w].release()
	}
	for w := range sameColCaches {
		sameColCaches[w].release()
	}
	preFilter.release()
	if !schemaReady.Load() {
		dictDistinctPartExecHits.Add(1)
		dictDistinctPartLastNumParts.Store(int64(numParts))
		dictDistinctPartLastInitWorkers.Store(0)
		dictDistinctPhase2SkewLastShardedParts.Store(0)
		dictDistinctPhase2SkewLastMaxShards.Store(0)
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}

	// Compact/shrink Phase-1 buffers if actually under memory pressure.
	if maxMem > 0 && (tinyBudget || curMem.Load() > pressureWatermark) {
		for w := 0; w < phase1Workers; w++ {
			wp := workerParts[w]
			if wp == nil {
				continue
			}
			if err := compactAllWorkerParts(w, wp, -1); err != nil {
				if fallbackHit.Load() || errors.Is(err, errUnnestEarlyStop) {
					if stats != nil {
						stats.RowsExamined = totalScanned
					}
					return nil, false, nil
				}
				return nil, true, err
			}
		}
	}

	spillStore := spillStorePtr.Load()
	if spillStore != nil {
		// Flush remaining in-memory Phase-1 rows for every spilled partition
		// (so Phase 2 reads them cleanly from disk with no live pairSet state
		// populated before ForEachChunk reserves its read buffer), and flush
		// unspilled partitions too when Phase 2 needs RAM headroom.
		flushAll := maxMem > 0 && curMem.Load() > maxMem/2
		for w := 0; w < phase1Workers; w++ {
			wp := workerParts[w]
			if wp == nil {
				continue
			}
			for pi := 0; pi < numParts; pi++ {
				if wp.parts[pi].recCount > 0 && (flushAll || spillStore.HasSpilled(pi)) {
					if _, err := spillWorkerPart(wp, pi); err != nil {
						return nil, true, err
					}
				}
			}
		}
		if err := spillStore.SealForRead(); err != nil {
			return nil, true, err
		}
	}

	var initWorkers int64
	for w := 0; w < phase1Workers; w++ {
		if workerParts[w] != nil {
			initWorkers++
		}
	}

	// Identify non-empty partitions and schedule largest-first to eliminate
	// hot-key tail stragglers in Phase 2.
	var (
		nonEmptyStack [dictDistinctDefaultParts]int
		recCntStack   [dictDistinctDefaultParts]int
		valCntStack   [dictDistinctDefaultParts]int
		byteSzStack   [dictDistinctDefaultParts]int
		nonEmptyParts = nonEmptyStack[:]
		partRecCounts = recCntStack[:]
		partValCounts = valCntStack[:]
		partByteSizes = byteSzStack[:]
		nonEmptyCount int
	)
	if numParts > dictDistinctDefaultParts {
		buf := make([]int, numParts*4)
		nonEmptyParts = buf[:numParts]
		partRecCounts = buf[numParts : numParts*2]
		partValCounts = buf[numParts*2 : numParts*3]
		partByteSizes = buf[numParts*3 : numParts*4]
	}
	var totalBytes int64
	for pi := 0; pi < numParts; pi++ {
		recs, vals, bytesSum := 0, 0, 0
		for w := 0; w < phase1Workers; w++ {
			wp := workerParts[w]
			if wp == nil {
				continue
			}
			pb := &wp.parts[pi]
			recs += pb.recCount
			vals += pb.valCount
			bytesSum += pb.totalBytes
		}
		if spillStore != nil {
			recs += int(spilledPartRecs[pi].Load())
			vals += int(spilledPartVals[pi].Load())
			bytesSum += int(spilledPartBytes[pi].Load())
		}
		if recs > 0 {
			nonEmptyParts[nonEmptyCount] = pi
			partRecCounts[pi] = recs
			partValCounts[pi] = vals
			partByteSizes[pi] = bytesSum
			totalBytes += int64(bytesSum)
			nonEmptyCount++
		}
	}
	if nonEmptyCount == 0 {
		dictDistinctPartExecHits.Add(1)
		dictDistinctPartLastNumParts.Store(int64(numParts))
		dictDistinctPartLastInitWorkers.Store(initWorkers)
		dictDistinctPhase2SkewLastShardedParts.Store(0)
		dictDistinctPhase2SkewLastMaxShards.Store(0)
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}
	if nonEmptyCount <= dictDistinctDefaultParts {
		for i := 1; i < nonEmptyCount; i++ {
			pi := nonEmptyParts[i]
			bs := partByteSizes[pi]
			j := i - 1
			for j >= 0 && partByteSizes[nonEmptyParts[j]] < bs {
				nonEmptyParts[j+1] = nonEmptyParts[j]
				j--
			}
			nonEmptyParts[j+1] = pi
		}
	} else {
		sort.Slice(nonEmptyParts[:nonEmptyCount], func(i, j int) bool {
			return partByteSizes[nonEmptyParts[i]] > partByteSizes[nonEmptyParts[j]]
		})
	}

	// =========================================================================
	// Phase 2: Lock-Free Parallel L2-Resident Per-Partition Aggregation + Top-K
	// =========================================================================
	useSink := cp.canStreamGroupRowsNoDistinct()
	var (
		sinkMu   sync.Mutex
		sinkRows atomic.Int64
		sinkErr  error
	)
	emitToSink := func(tup []Value, rowArena *ByteArena) error {
		var vals []Value
		if len(cp.postProject) > 0 {
			vals = make([]Value, len(cp.postProject))
			for pi, pp := range cp.postProject {
				v, err := pp.expr.Eval(tup, RowMeta{}, rowArena, cp.opts.NullSemantics)
				rowArena.Reset()
				if err != nil {
					return err
				}
				vals[pi] = CloneValueOwned(v)
			}
		} else {
			vals = tup
		}
		sinkMu.Lock()
		if sinkErr != nil {
			err := sinkErr
			sinkMu.Unlock()
			return err
		}
		sinkRows.Add(1)
		err := cp.opts.GroupRowSink(Row{Columns: cp.outputCols, Values: vals})
		if err != nil {
			sinkErr = err
		}
		sinkMu.Unlock()
		return err
	}
	useTopK := false
	useUnorderedLimit := false
	keep := 0
	if !useSink && cp.plan.Limit > 0 && !cp.plan.Distinct {
		off := cp.plan.Offset
		if off < 0 {
			off = 0
		}
		if off <= math.MaxInt-cp.plan.Limit {
			k := off + cp.plan.Limit
			if k > 0 && k <= dictDistinctTopKMaxKeep {
				keep = k
				if len(cp.orderBy) > 0 {
					useTopK = true
				} else if cp.havingExpr == nil {
					useUnorderedLimit = true
				}
			}
		}
	}

	// Detect skewed hot partitions for pure COUNT(DISTINCT) (numSib == 0) and
	// fan out their read-only Phase-1 chunks across power-of-2 value-hash
	// sub-shards so idle workers collaborate on hot keys instead of stalling
	// behind a single partition straggler.
	var (
		phase2Tasks  []dictDistinctPhase2Task
		hotParts     []dictDistinctHotPartState
		shardedParts int
		maxShards    = 1
		totalTasks   = nonEmptyCount
	)
	if spillStore == nil && numSib == 0 && workers > 1 && !useUnorderedLimit && !tinyBudget && !dictDistinctPhase2SkewForceDisable.Load() {
		minSkewBytes := int64(dictDistinctSkewMinPartBytes)
		hasOverride := false
		if ov := dictDistinctPhase2SkewMinBytesOverride.Load(); ov > 0 {
			minSkewBytes = ov
			hasOverride = true
		}
		// Cap skew admission and shard count by available CPU parallelism
		// (min(workers, GOMAXPROCS)) unless a test override is active, without
		// altering the worker count used by other phases.
		skewWorkers := dictDistinctSkewParallelism(workers, runtime.GOMAXPROCS(0), hasOverride)
		// O(1) fast check against the largest partition (nonEmptyParts[0]) to
		// guarantee zero allocation on uniform high-cardinality workloads.
		pBytes0 := int64(partByteSizes[nonEmptyParts[0]])
		if skewWorkers > 1 && pBytes0 >= minSkewBytes && (nonEmptyCount < skewWorkers || pBytes0*int64(skewWorkers) > totalBytes*2) {
			var partShards []int
			partShards, totalTasks, shardedParts, maxShards = chooseDictDistinctPhase2Shards(
				nonEmptyParts[:nonEmptyCount],
				partRecCounts, partValCounts, partByteSizes,
				totalBytes, skewWorkers, maxMem, curMem.Load(),
				minSkewBytes, hasOverride,
			)
			if shardedParts > 0 {
				phase2Tasks = make([]dictDistinctPhase2Task, 0, totalTasks)
				hotParts = make([]dictDistinctHotPartState, 0, shardedParts)
				for idx := 0; idx < nonEmptyCount; idx++ {
					pi := nonEmptyParts[idx]
					s := partShards[idx]
					if s <= 1 {
						phase2Tasks = append(phase2Tasks, dictDistinctPhase2Task{
							partIdx: pi,
							hotIdx:  -1,
						})
						continue
					}
					hIdx := int32(len(hotParts))
					hotParts = append(hotParts, dictDistinctHotPartState{
						partIdx:   pi,
						numShards: s,
						shardTbls: make([]*dictDistinctPhase2Table, s),
					})
					hotParts[hIdx].remaining.Store(int32(s))
					for sh := 0; sh < s; sh++ {
						phase2Tasks = append(phase2Tasks, dictDistinctPhase2Task{
							partIdx: pi,
							hotIdx:  hIdx,
							shard:   int32(sh),
						})
					}
				}
			}
		}
	}

	phase2Workers := workers
	if spillStore != nil && maxMem > 0 && (tinyBudget || curMem.Load() > maxMem/2) {
		phase2Workers = 1
	}
	if totalTasks < phase2Workers {
		phase2Workers = totalTasks
	}
	if phase2Workers < 1 {
		phase2Workers = 1
	}

	p2PoolBudget := int64(0)
	if maxMem > 0 {
		rem := maxMem - curMem.Load()
		if rem > 0 {
			div := int64(phase2Workers * 2)
			if spillStore != nil {
				div = int64(phase2Workers * 4)
			}
			p2PoolBudget = max(rem/div, 1)
		} else {
			p2PoolBudget = 1
		}
	}

	// Fast int64 primary-key Top-K pre-filter: when HAVING is nil and
	// orderBy[0] is a direct non-null int64 count aggregate (COUNT(DISTINCT)
	// or COUNT(*)/COUNT(col)), a single integer compare against the current
	// heap threshold rejects >99.9% of groups without building tupScratch or
	// evaluating order-by expressions.
	const (
		topKFastNone uint8 = iota
		topKFastDistinct
		topKFastSibCount
	)
	var (
		topKFastKind   = topKFastNone
		topKFastSibIdx = -1
		topKFastDesc   = false
	)
	if useTopK && cp.havingExpr == nil && len(cp.orderBy) > 0 {
		ob0 := cp.orderBy[0]
		if ob0.expr != nil && ob0.expr.kind == ExprFieldRef && len(ob0.expr.subPath) == 0 && ob0.expr.slotIdx >= 1 {
			aggSlot := ob0.expr.slotIdx - 1
			for _, ai := range p.distinctAggIdxs {
				if ai == aggSlot {
					topKFastKind = topKFastDistinct
					topKFastDesc = ob0.desc
					break
				}
			}
			if topKFastKind == topKFastNone {
				for si, sp := range p.siblingAggs {
					if sp.aggIdx == aggSlot && lockedSibKinds[si] == sibKindCountOnly {
						topKFastKind = topKFastSibCount
						topKFastSibIdx = si
						topKFastDesc = ob0.desc
						break
					}
				}
			}
		}
	}

	tupleCols := 1 + len(cp.groupAggs)
	phase2DictRefs := dictReg.snapshot()
	var (
		nextIdx        atomic.Int64
		totalGroups    atomic.Int64
		cancelPhase2   atomic.Bool
		phase2Fallback atomic.Bool
		phase2ErrOnce  sync.Once
		phase2Err      error
		workerResults  = make([][][]Value, phase2Workers)
		workerHeaps    = make([][]dictEvalTopKItem, phase2Workers)
		retryMu        sync.Mutex
		retryParts     []int
	)
	setPhase2Err := func(e error) {
		if e != nil {
			phase2ErrOnce.Do(func() {
				phase2Err = e
				cancelPhase2.Store(true)
			})
		}
	}
	queueRetryPart := func(pi int) {
		retryMu.Lock()
		retryParts = append(retryParts, pi)
		retryMu.Unlock()
	}

	hasShardedTasks := len(phase2Tasks) > 0
	shardTblPoolBudget := int64(32 << 10)
	if p2PoolBudget > 0 && p2PoolBudget < shardTblPoolBudget {
		shardTblPoolBudget = p2PoolBudget
	}

	runPhase2Worker := func(pw int, retryList []int, initialHeap []dictEvalTopKItem) {
		workerPoolBudget := p2PoolBudget
		if retryList != nil && maxMem > 0 {
			rem := maxMem - curMem.Load()
			if rem > 0 {
				div := int64(2)
				if spillStore != nil {
					div = 4
				}
				workerPoolBudget = max(rem/div, 1)
			} else {
				workerPoolBudget = 1
			}
		}
		var (
			tbl        *dictDistinctPhase2Table
			setHeld    int64
			set        = acquireDictDistinctPairSet(workerPoolBudget, maxMem, &curMem, &peakMem, &setHeld)
			tupScratch = make([]Value, tupleCols)
			keyScratch []Value
			rowArena   ByteArena
			heapItems  []dictEvalTopKItem
			outTuples  [][]Value
			seqCounter int
		)
		if useTopK {
			keyScratch = make([]Value, len(cp.orderBy))
			if initialHeap != nil {
				heapItems = initialHeap
			} else {
				heapItems = make([]dictEvalTopKItem, 0, min(keep, 1024))
			}
		}
		defer func() {
			rowArena.Release()
			releaseDictDistinctPairSet(set, &curMem, &setHeld)
			if tbl != nil {
				if tbl.accounted > 0 {
					curMem.Add(-tbl.accounted)
					tbl.accounted = 0
				}
				releaseDictDistinctPhase2Table(tbl)
			}
		}()

		releaseWorkerSet := func() {
			if setHeld > 0 {
				releaseDictDistinctPairSet(set, &curMem, &setHeld)
				set = &pairFlatSet{}
			}
		}

		worse := func(i, j int) bool {
			return cp.compareTopKGroup(heapItems[i].keys, heapItems[i].seq, heapItems[j].keys, heapItems[j].seq) > 0
		}
		siftUp := func(i int) {
			for i > 0 {
				parent := (i - 1) / 2
				if !worse(i, parent) {
					break
				}
				heapItems[i], heapItems[parent] = heapItems[parent], heapItems[i]
				i = parent
			}
		}
		siftDown := func(i int) {
			hn := len(heapItems)
			for {
				l := 2*i + 1
				if l >= hn {
					break
				}
				best := l
				if r := l + 1; r < hn && worse(r, l) {
					best = r
				}
				if !worse(best, i) {
					break
				}
				heapItems[i], heapItems[best] = heapItems[best], heapItems[i]
				i = best
			}
		}

		releasePartitionSlabs := func(pi int, forceAll bool) {
			underPressure := forceAll || (maxMem > 0 && curMem.Load() > pressureWatermark)
			for w := 0; w < phase1Workers; w++ {
				wp := workerParts[w]
				if wp == nil {
					continue
				}
				pb := &wp.parts[pi]
				if underPressure {
					pb.releaseAll(&curMem)
				} else if len(pb.chunks) > 0 || cap(pb.buf) > dictSlabTier2Size {
					pb.releaseOverflow(&curMem)
				}
			}
		}

		harvestPartitionTable := func(srcTbl *dictDistinctPhase2Table, deferOOM bool) (ok bool, skippedUnordered bool, oomDeferred bool) {
			nGroups := len(srcTbl.keys)
			totalGroups.Add(int64(nGroups))
			if useUnorderedLimit && len(outTuples) >= keep {
				return true, true, false
			}

			var (
				prevOutLen  int
				addedOutMem int64
				partHeap    []dictEvalTopKItem
				partHeapMem int64
			)
			if deferOOM {
				if useTopK {
					partHeap = make([]dictEvalTopKItem, 0, min(keep, 64))
				} else {
					prevOutLen = len(outTuples)
				}
			}
			partWorse := func(i, j int) bool {
				return cp.compareTopKGroup(partHeap[i].keys, partHeap[i].seq, partHeap[j].keys, partHeap[j].seq) > 0
			}
			partSiftUp := func(i int) {
				for i > 0 {
					parent := (i - 1) / 2
					if !partWorse(i, parent) {
						break
					}
					partHeap[i], partHeap[parent] = partHeap[parent], partHeap[i]
					i = parent
				}
			}
			partSiftDown := func(i int) {
				hn := len(partHeap)
				for {
					l := 2*i + 1
					if l >= hn {
						break
					}
					best := l
					if r := l + 1; r < hn && partWorse(r, l) {
						best = r
					}
					if !partWorse(best, i) {
						break
					}
					partHeap[i], partHeap[best] = partHeap[best], partHeap[i]
					i = best
				}
			}
			rollbackDeferOOM := func() {
				if useTopK {
					if partHeapMem > 0 {
						curMem.Add(-partHeapMem)
					}
				} else {
					clear(outTuples[prevOutLen:])
					outTuples = outTuples[:prevOutLen]
					if addedOutMem > 0 {
						curMem.Add(-addedOutMem)
					}
				}
				totalGroups.Add(-int64(nGroups))
			}
			reserveHarvestMem := func(bytes int64) bool {
				if tryReserveAtomicMem(&curMem, &peakMem, bytes, maxMem) {
					return true
				}
				if setHeld > 0 {
					releaseWorkerSet()
					return tryReserveAtomicMem(&curMem, &peakMem, bytes, maxMem)
				}
				return false
			}

			for gi := 0; gi < nGroups; gi++ {
				if gi&1023 == 0 {
					if err := ctx.Err(); err != nil {
						if deferOOM {
							rollbackDeferOOM()
						}
						setPhase2Err(err)
						return false, false, false
					}
					if cancelPhase2.Load() {
						if deferOOM {
							rollbackDeferOOM()
						}
						return false, false, false
					}
				}
				if topKFastKind != topKFastNone {
					var cand int64
					if topKFastKind == topKFastDistinct {
						cand = srcTbl.distinctCounts[gi]
					} else {
						cand = srcTbl.aggs[gi*numSib+topKFastSibIdx].count
					}
					if len(heapItems) == keep {
						worst := heapItems[0].keys[0].I64
						if topKFastDesc {
							if cand < worst {
								continue
							}
						} else if cand > worst {
							continue
						}
					}
					if deferOOM && len(partHeap) == keep {
						worst := partHeap[0].keys[0].I64
						if topKFastDesc {
							if cand < worst {
								continue
							}
						} else if cand > worst {
							continue
						}
					}
				}
				srcTbl.fillTupleBorrowed(gi, p, lockedSibKinds, sem, cp.opts.ExactIntSumString, tupScratch)
				if cp.havingExpr != nil {
					pass, herr := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &rowArena, sem)
					if herr != nil {
						if deferOOM {
							rollbackDeferOOM()
						}
						setPhase2Err(herr)
						return false, false, false
					}
					rowArena.Reset()
					if !pass {
						continue
					}
				}

				if useTopK {
					for oi, ob := range cp.orderBy {
						v, oerr := ob.expr.Eval(tupScratch, RowMeta{}, &rowArena, sem)
						if oerr != nil {
							if deferOOM {
								rollbackDeferOOM()
							}
							setPhase2Err(oerr)
							return false, false, false
						}
						keyScratch[oi] = v
					}
					seqCounter++
					if deferOOM {
						if len(heapItems) == keep && cp.compareTopKGroup(keyScratch, seqCounter, heapItems[0].keys, heapItems[0].seq) >= 0 {
							rowArena.Reset()
							continue
						}
						if len(partHeap) < keep {
							ownedKeys := cloneTupleOwned(keyScratch)
							ownedTup := cloneTupleOwned(tupScratch)
							rowArena.Reset()
							entryBytes := tupleOwnedApproxBytes(ownedKeys) + tupleOwnedApproxBytes(ownedTup)
							if !reserveHarvestMem(entryBytes) {
								rollbackDeferOOM()
								return false, false, true
							}
							partHeapMem += entryBytes
							partHeap = append(partHeap, dictEvalTopKItem{
								seq:   seqCounter,
								keys:  ownedKeys,
								tuple: ownedTup,
							})
							partSiftUp(len(partHeap) - 1)
						} else if cp.compareTopKGroup(keyScratch, seqCounter, partHeap[0].keys, partHeap[0].seq) < 0 {
							oldBytes := tupleOwnedApproxBytes(partHeap[0].keys) + tupleOwnedApproxBytes(partHeap[0].tuple)
							cloneTupleOwnedInto(partHeap[0].keys, keyScratch)
							cloneTupleOwnedInto(partHeap[0].tuple, tupScratch)
							rowArena.Reset()
							newBytes := tupleOwnedApproxBytes(partHeap[0].keys) + tupleOwnedApproxBytes(partHeap[0].tuple)
							if delta := newBytes - oldBytes; delta > 0 {
								if !reserveHarvestMem(delta) {
									rollbackDeferOOM()
									return false, false, true
								}
								partHeapMem += delta
							} else if delta < 0 {
								curMem.Add(delta)
								partHeapMem += delta
							}
							partHeap[0].seq = seqCounter
							partSiftDown(0)
						} else {
							rowArena.Reset()
						}
						continue
					}
					if len(heapItems) < keep {
						ownedKeys := cloneTupleOwned(keyScratch)
						ownedTup := cloneTupleOwned(tupScratch)
						rowArena.Reset()
						entryBytes := tupleOwnedApproxBytes(ownedKeys) + tupleOwnedApproxBytes(ownedTup)
						if !reserveHarvestMem(entryBytes) {
							setPhase2Err(ErrMemoryLimitExceeded)
							return false, false, false
						}
						heapItems = append(heapItems, dictEvalTopKItem{
							seq:   seqCounter,
							keys:  ownedKeys,
							tuple: ownedTup,
						})
						siftUp(len(heapItems) - 1)
					} else if cp.compareTopKGroup(keyScratch, seqCounter, heapItems[0].keys, heapItems[0].seq) < 0 {
						oldBytes := tupleOwnedApproxBytes(heapItems[0].keys) + tupleOwnedApproxBytes(heapItems[0].tuple)
						cloneTupleOwnedInto(heapItems[0].keys, keyScratch)
						cloneTupleOwnedInto(heapItems[0].tuple, tupScratch)
						rowArena.Reset()
						newBytes := tupleOwnedApproxBytes(heapItems[0].keys) + tupleOwnedApproxBytes(heapItems[0].tuple)
						if delta := newBytes - oldBytes; delta > 0 {
							if !reserveHarvestMem(delta) {
								setPhase2Err(ErrMemoryLimitExceeded)
								return false, false, false
							}
						} else if delta < 0 {
							curMem.Add(delta)
						}
						heapItems[0].seq = seqCounter
						siftDown(0)
					} else {
						rowArena.Reset()
					}
					continue
				}

				if useUnorderedLimit && len(outTuples) >= keep {
					break
				}
				ownedTup := cloneTupleOwned(tupScratch)
				if useSink {
					if err := emitToSink(ownedTup, &rowArena); err != nil {
						setPhase2Err(err)
						return false, false, false
					}
					continue
				}
				if maxMem > 0 {
					entryBytes := tupleOwnedApproxBytes(ownedTup)
					if !reserveHarvestMem(entryBytes) {
						if deferOOM {
							rollbackDeferOOM()
							return false, false, true
						}
						setPhase2Err(ErrMemoryLimitExceeded)
						return false, false, false
					}
					addedOutMem += entryBytes
				}
				outTuples = append(outTuples, ownedTup)
			}

			if deferOOM && useTopK && len(partHeap) > 0 {
				// Merge already-accounted partHeap items into heapItems without
				// increasing curMem (displaced or rejected items release memory).
				for _, item := range partHeap {
					itemBytes := tupleOwnedApproxBytes(item.keys) + tupleOwnedApproxBytes(item.tuple)
					if len(heapItems) < keep {
						heapItems = append(heapItems, item)
						siftUp(len(heapItems) - 1)
					} else if cp.compareTopKGroup(item.keys, item.seq, heapItems[0].keys, heapItems[0].seq) < 0 {
						oldBytes := tupleOwnedApproxBytes(heapItems[0].keys) + tupleOwnedApproxBytes(heapItems[0].tuple)
						heapItems[0] = item
						siftDown(0)
						curMem.Add(-oldBytes)
					} else {
						curMem.Add(-itemBytes)
					}
				}
			}
			return true, false, false
		}

		runSinglePartition := func(pi int, deferOOM bool) bool {
			recs := partRecCounts[pi]
			vals := partValCounts[pi]

			if tbl == nil {
				if tinyBudget || (spillStore != nil && maxMem > 0 && maxMem <= 2<<20) {
					tbl = newDictDistinctPhase2Table(64, numSib)
				} else {
					tblBudget := workerPoolBudget
					if maxMem > 0 {
						tblBudget = max(workerPoolBudget-setHeld, 1)
					}
					tbl = acquireDictDistinctPhase2Table(64, numSib, tblBudget)
				}
				initBytes := tbl.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
					if initBytes > 256 {
						releaseDictDistinctPhase2Table(tbl)
						tbl = newDictDistinctPhase2Table(64, numSib)
						initBytes = tbl.approxBytes()
						if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
							tbl = nil
							if deferOOM {
								releaseWorkerSet()
								queueRetryPart(pi)
								return true
							}
							setPhase2Err(ErrMemoryLimitExceeded)
							return false
						}
					} else {
						releaseDictDistinctPhase2Table(tbl)
						tbl = nil
						if deferOOM {
							releaseWorkerSet()
							queueRetryPart(pi)
							return true
						}
						setPhase2Err(ErrMemoryLimitExceeded)
						return false
					}
				}
				tbl.accounted = initBytes
				tbl.dictRefs = phase2DictRefs
			} else {
				tbl.reset()
				tbl.dictRefs = phase2DictRefs
			}

			// Opportunistically pre-size buckets and entry slices for this partition
			// when budget permits to eliminate mid-partition rehashing & slice doubling.
			wantCap := pairHashCapForItems(recs)
			if wantCap > 131072 {
				wantCap = 131072
			}
			wantEntries := min(recs, (wantCap*7)/10)
			if wantCap > len(tbl.buckets) || wantEntries > cap(tbl.keys) {
				oldB := tbl.approxBytes()
				newBucketsLen := max(len(tbl.buckets), wantCap)
				newKeysCap := max(cap(tbl.keys), wantEntries)
				newKeyChunkCap := max(cap(tbl.keyChunk), wantEntries)
				newKeyArenaCap := cap(tbl.keyArena)
				newDcCap := max(cap(tbl.distinctCounts), wantEntries)
				newFvCap := max(cap(tbl.firstVals), wantEntries)
				newAgCap := cap(tbl.aggs)
				if numSib > 0 {
					newAgCap = max(newAgCap, wantEntries*numSib)
				}
				projB := int64(newBucketsLen)*4 + int64(newKeysCap)*16 + int64(newKeyChunkCap)*4 +
					int64(newKeyArenaCap) + int64(newDcCap)*8 + int64(newFvCap)*8 +
					int64(newAgCap)*40 + int64(cap(tbl.aggStrArena))
				extra := projB - oldB
				if extra <= 0 || maxMem == 0 || (curMem.Load()+extra <= pressureWatermark && tryReserveAtomicMem(&curMem, &peakMem, extra, maxMem)) {
					if wantCap > len(tbl.buckets) {
						tbl.ensureEmptyCap(wantCap)
					}
					tbl.ensureEmptyEntryCap(wantEntries)
					newBytes := tbl.approxBytes()
					if maxMem == 0 {
						if newBytes > tbl.accounted {
							tryReserveAtomicMem(&curMem, &peakMem, newBytes-tbl.accounted, 0)
							tbl.accounted = newBytes
						}
					} else {
						actual := tbl.accounted
						if extra > 0 {
							actual += extra
						}
						if newBytes > actual {
							if tryReserveAtomicMem(&curMem, &peakMem, newBytes-actual, maxMem) {
								tbl.accounted = newBytes
							} else {
								tbl.accounted = actual
							}
						} else if newBytes < actual {
							curMem.Add(newBytes - actual)
							tbl.accounted = newBytes
						} else {
							tbl.accounted = newBytes
						}
					}
				}
			}

			setReady := false
			setInitCap := pairHashCapForItems(min(max(vals, 64), pairL2MaxInitTable))
			if maxMem > 0 {
				avail := maxMem - curMem.Load() + setHeld
				if avail < 64*17 {
					setInitCap = 64
				} else if int64(setInitCap)*17 > avail/2 {
					c := 64
					for c*2 <= setInitCap && int64(c*2)*17 <= avail/2 {
						c <<= 1
					}
					setInitCap = c
				}
			}

			// Stream every worker's chunks for partition pi into tbl.
			// Unspilled partitions use zero-copy references into pooled Phase-1 slabs.
			// Spilled partitions copy keys into tbl.keyArena via consumeFlatBuf so
			// in-memory slabs can be released immediately before reading spill files.
			partSpilled := spillStore != nil && spillStore.HasSpilled(pi)
			if partSpilled {
				for w := 0; w < phase1Workers; w++ {
					wp := workerParts[w]
					if wp == nil {
						continue
					}
					pb := &wp.parts[pi]
					if pb.recCount == 0 {
						continue
					}
					for ci := range pb.chunks {
						ch := &pb.chunks[ci]
						if ch.recs == 0 {
							continue
						}
						if err := ctx.Err(); err != nil {
							setPhase2Err(err)
							return false
						}
						if cancelPhase2.Load() {
							return false
						}
						safe, cerr := tbl.consumeFlatBuf(
							ch.data, ch.recs, p.siblingAggs, lockedSibKinds, sem,
							set, &setReady, setInitCap, &setHeld,
							maxMem, &curMem, &peakMem,
						)
						if cerr != nil {
							setPhase2Err(cerr)
							return false
						}
						if !safe {
							phase2Fallback.Store(true)
							cancelPhase2.Store(true)
							return false
						}
					}
					if pb.curRecs > 0 {
						if err := ctx.Err(); err != nil {
							setPhase2Err(err)
							return false
						}
						if cancelPhase2.Load() {
							return false
						}
						safe, cerr := tbl.consumeFlatBuf(
							pb.buf, pb.curRecs, p.siblingAggs, lockedSibKinds, sem,
							set, &setReady, setInitCap, &setHeld,
							maxMem, &curMem, &peakMem,
						)
						if cerr != nil {
							setPhase2Err(cerr)
							return false
						}
						if !safe {
							phase2Fallback.Store(true)
							cancelPhase2.Store(true)
							return false
						}
					}
					pb.releaseAll(&curMem)
				}

				var spillScratch []byte
				enteredFn := false
				readSpill := func() error {
					return spillStore.ForEachChunk(ctx, pi, &spillScratch, func(chunk []byte, recs int) error {
						enteredFn = true
						if cancelPhase2.Load() {
							return errUnnestEarlyStop
						}
						if err := ctx.Err(); err != nil {
							return err
						}
						safe, cerr := tbl.consumeFlatBuf(
							chunk, recs, p.siblingAggs, lockedSibKinds, sem,
							set, &setReady, setInitCap, &setHeld,
							maxMem, &curMem, &peakMem,
						)
						if cerr != nil {
							return cerr
						}
						if !safe {
							phase2Fallback.Store(true)
							cancelPhase2.Store(true)
							return errUnnestEarlyStop
						}
						return nil
					})
				}
				rerr := readSpill()
				if !enteredFn && !setReady && errors.Is(rerr, ErrMemoryLimitExceeded) && (setHeld > 0 || (len(tbl.keys) == 0 && tbl.accounted > 1024)) {
					releaseWorkerSet()
					if len(tbl.keys) == 0 && tbl.accounted > 1024 {
						curMem.Add(-tbl.accounted)
						tbl.accounted = 0
						releaseDictDistinctPhase2Table(tbl)
						tbl = newDictDistinctPhase2Table(64, numSib)
						initB := tbl.approxBytes()
						if !tryReserveAtomicMem(&curMem, &peakMem, initB, maxMem) {
							tbl = nil
							if deferOOM {
								queueRetryPart(pi)
								return true
							}
							setPhase2Err(ErrMemoryLimitExceeded)
							return false
						}
						tbl.accounted = initB
						tbl.dictRefs = phase2DictRefs
					}
					rerr = readSpill()
				}
				if rerr == nil && deferOOM && dictDistinctPhase2SpillInjectRetryOOM.Swap(false) {
					rerr = ErrMemoryLimitExceeded
				}
				if rerr != nil {
					if errors.Is(rerr, errUnnestEarlyStop) {
						return false
					}
					if deferOOM && errors.Is(rerr, ErrMemoryLimitExceeded) {
						dictDistinctPhase2SpillOOMRetries.Add(1)
						clear(tbl.zeroCopyChunks)
						tbl.zeroCopyChunks = tbl.zeroCopyChunks[:0]
						if tbl.accounted > 0 {
							curMem.Add(-tbl.accounted)
							tbl.accounted = 0
						}
						releaseDictDistinctPhase2Table(tbl)
						tbl = nil
						releaseWorkerSet()
						queueRetryPart(pi)
						return true
					}
					setPhase2Err(rerr)
					return false
				}
			} else {
				for w := 0; w < phase1Workers; w++ {
					wp := workerParts[w]
					if wp == nil {
						continue
					}
					pb := &wp.parts[pi]
					if pb.recCount == 0 {
						continue
					}
					for ci := range pb.chunks {
						ch := &pb.chunks[ci]
						if ch.recs == 0 {
							continue
						}
						cIdx := uint32(len(tbl.zeroCopyChunks))
						tbl.zeroCopyChunks = append(tbl.zeroCopyChunks, ch.data)
						safe, cerr := tbl.consumeChunkZeroCopy(
							cIdx, ch.data, ch.recs, p.siblingAggs, lockedSibKinds, sem,
							set, &setReady, setInitCap, &setHeld,
							maxMem, &curMem, &peakMem,
						)
						if cerr != nil {
							if deferOOM && errors.Is(cerr, ErrMemoryLimitExceeded) {
								clear(tbl.zeroCopyChunks)
								tbl.zeroCopyChunks = tbl.zeroCopyChunks[:0]
								tbl.reset()
								releaseWorkerSet()
								queueRetryPart(pi)
								return true
							}
							setPhase2Err(cerr)
							return false
						}
						if !safe {
							phase2Fallback.Store(true)
							cancelPhase2.Store(true)
							return false
						}
					}
					if pb.curRecs > 0 {
						cIdx := uint32(len(tbl.zeroCopyChunks))
						tbl.zeroCopyChunks = append(tbl.zeroCopyChunks, pb.buf)
						safe, cerr := tbl.consumeChunkZeroCopy(
							cIdx, pb.buf, pb.curRecs, p.siblingAggs, lockedSibKinds, sem,
							set, &setReady, setInitCap, &setHeld,
							maxMem, &curMem, &peakMem,
						)
						if cerr != nil {
							if deferOOM && errors.Is(cerr, ErrMemoryLimitExceeded) {
								clear(tbl.zeroCopyChunks)
								tbl.zeroCopyChunks = tbl.zeroCopyChunks[:0]
								tbl.reset()
								releaseWorkerSet()
								queueRetryPart(pi)
								return true
							}
							setPhase2Err(cerr)
							return false
						}
						if !safe {
							phase2Fallback.Store(true)
							cancelPhase2.Store(true)
							return false
						}
					}
				}
			}

			ok, skippedUnordered, oomDeferred := harvestPartitionTable(tbl, deferOOM)
			if oomDeferred {
				clear(tbl.zeroCopyChunks)
				tbl.zeroCopyChunks = tbl.zeroCopyChunks[:0]
				if partSpilled {
					if tbl.accounted > 0 {
						curMem.Add(-tbl.accounted)
						tbl.accounted = 0
					}
					releaseDictDistinctPhase2Table(tbl)
					tbl = nil
				} else {
					tbl.reset()
				}
				releaseWorkerSet()
				queueRetryPart(pi)
				return true
			}
			if !ok {
				return false
			}
			clear(tbl.zeroCopyChunks)
			tbl.zeroCopyChunks = tbl.zeroCopyChunks[:0]
			if partSpilled {
				spillStore.ReleasePartition(pi)
			}
			releasePartitionSlabs(pi, skippedUnordered)
			return true
		}

		releaseStbl := func(t *dictDistinctPhase2Table) {
			if t == nil {
				return
			}
			if t.accounted > 0 {
				curMem.Add(-t.accounted)
				t.accounted = 0
			}
			releaseDictDistinctPhase2Table(t)
		}
		releaseHotShardTbls := func(hot *dictDistinctHotPartState) {
			for si, st := range hot.shardTbls {
				if st != nil {
					releaseStbl(st)
					hot.shardTbls[si] = nil
				}
			}
		}
		abortHotShardOOM := func(hot *dictDistinctHotPartState, localTbl *dictDistinctPhase2Table) {
			releaseStbl(localTbl)
			releaseWorkerSet()
			hot.oom.Store(true)
			if hot.remaining.Add(-1) == 0 {
				releaseHotShardTbls(hot)
				queueRetryPart(hot.partIdx)
			}
		}

		runHotShardTask := func(task dictDistinctPhase2Task) bool {
			hot := &hotParts[task.hotIdx]
			pi := hot.partIdx
			S := hot.numShards
			shardU64 := uint64(task.shard)
			shardMask := uint64(S - 1)

			if maxMem > 0 && hot.oom.Load() {
				abortHotShardOOM(hot, nil)
				return true
			}

			stbl := acquireDictDistinctPhase2Table(64, 0, shardTblPoolBudget)
			initBytes := stbl.approxBytes()
			if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
				if initBytes > 256 {
					releaseDictDistinctPhase2Table(stbl)
					stbl = newDictDistinctPhase2Table(64, 0)
					initBytes = stbl.approxBytes()
					if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
						if maxMem > 0 {
							abortHotShardOOM(hot, nil)
							return true
						}
						setPhase2Err(ErrMemoryLimitExceeded)
						return false
					}
				} else {
					releaseDictDistinctPhase2Table(stbl)
					if maxMem > 0 {
						abortHotShardOOM(hot, nil)
						return true
					}
					setPhase2Err(ErrMemoryLimitExceeded)
					return false
				}
			}
			stbl.accounted = initBytes
			stbl.dictRefs = phase2DictRefs

			vals := partValCounts[pi]
			shardVals := vals / S
			if shardVals < 64 {
				shardVals = 64
			}
			setReady := false
			setInitCap := pairHashCapForItems(min(shardVals, pairL2MaxInitTable))
			if maxMem > 0 {
				avail := maxMem - curMem.Load() + setHeld
				if avail < 64*17 {
					setInitCap = 64
				} else if int64(setInitCap)*17 > avail/2 {
					c := 64
					for c*2 <= setInitCap && int64(c*2)*17 <= avail/2 {
						c <<= 1
					}
					setInitCap = c
				}
			}

			for w := 0; w < phase1Workers; w++ {
				if cancelPhase2.Load() {
					releaseStbl(stbl)
					return false
				}
				if maxMem > 0 && hot.oom.Load() {
					abortHotShardOOM(hot, stbl)
					return true
				}
				wp := workerParts[w]
				if wp == nil {
					continue
				}
				pb := &wp.parts[pi]
				if pb.recCount == 0 {
					continue
				}
				for ci := range pb.chunks {
					ch := &pb.chunks[ci]
					if ch.recs == 0 {
						continue
					}
					if maxMem > 0 && hot.oom.Load() {
						abortHotShardOOM(hot, stbl)
						return true
					}
					cIdx := uint32(len(stbl.zeroCopyChunks))
					stbl.zeroCopyChunks = append(stbl.zeroCopyChunks, ch.data)
					if cerr := stbl.consumeChunkZeroCopySharded(
						ctx, &cancelPhase2,
						cIdx, ch.data, ch.recs, shardU64, shardMask,
						set, &setReady, setInitCap, &setHeld,
						maxMem, &curMem, &peakMem,
					); cerr != nil {
						if maxMem > 0 && errors.Is(cerr, ErrMemoryLimitExceeded) {
							abortHotShardOOM(hot, stbl)
							return true
						}
						releaseStbl(stbl)
						setPhase2Err(cerr)
						return false
					}
					if cancelPhase2.Load() {
						releaseStbl(stbl)
						return false
					}
				}
				if pb.curRecs > 0 {
					if maxMem > 0 && hot.oom.Load() {
						abortHotShardOOM(hot, stbl)
						return true
					}
					cIdx := uint32(len(stbl.zeroCopyChunks))
					stbl.zeroCopyChunks = append(stbl.zeroCopyChunks, pb.buf)
					if cerr := stbl.consumeChunkZeroCopySharded(
						ctx, &cancelPhase2,
						cIdx, pb.buf, pb.curRecs, shardU64, shardMask,
						set, &setReady, setInitCap, &setHeld,
						maxMem, &curMem, &peakMem,
					); cerr != nil {
						if maxMem > 0 && errors.Is(cerr, ErrMemoryLimitExceeded) {
							abortHotShardOOM(hot, stbl)
							return true
						}
						releaseStbl(stbl)
						setPhase2Err(cerr)
						return false
					}
					if cancelPhase2.Load() {
						releaseStbl(stbl)
						return false
					}
				}
			}

			if cancelPhase2.Load() {
				releaseStbl(stbl)
				return false
			}
			if maxMem > 0 && (hot.oom.Load() || (task.shard == 1 && dictDistinctPhase2SkewInjectShardOOM.Load() && dictDistinctPhase2SkewInjectShardOOM.Swap(false))) {
				abortHotShardOOM(hot, stbl)
				return true
			}

			// Publish completed sub-shard table; atomic decrement of remaining
			// synchronizes-with the finalizer worker when remaining hits 0.
			hot.shardTbls[task.shard] = stbl
			if hot.remaining.Add(-1) != 0 {
				return true
			}
			if maxMem > 0 && hot.oom.Load() {
				releaseHotShardTbls(hot)
				releaseWorkerSet()
				queueRetryPart(pi)
				return true
			}
			if cancelPhase2.Load() {
				return false
			}
			if err := ctx.Err(); err != nil {
				setPhase2Err(err)
				return false
			}

			// Finalizer: merge shards 1..S-1 into shard 0, releasing each
			// shard table promptly after merging, then harvest combined groups.
			dst := hot.shardTbls[0]
			for si := 1; si < S; si++ {
				if cancelPhase2.Load() {
					return false
				}
				if err := ctx.Err(); err != nil {
					setPhase2Err(err)
					return false
				}
				src := hot.shardTbls[si]
				if src != nil {
					if fn := dictDistinctPhase2SkewOnMerge.Load(); fn != nil {
						(*fn)(pi, si)
					}
					if merr := dst.mergeShardedDistinctCounts(ctx, &cancelPhase2, src, maxMem, &curMem, &peakMem); merr != nil {
						if maxMem > 0 && errors.Is(merr, ErrMemoryLimitExceeded) {
							hot.oom.Store(true)
							releaseHotShardTbls(hot)
							releaseWorkerSet()
							queueRetryPart(pi)
							return true
						}
						setPhase2Err(merr)
						return false
					}
					if cancelPhase2.Load() {
						return false
					}
					releaseStbl(src)
					hot.shardTbls[si] = nil
				}
			}
			if cancelPhase2.Load() {
				return false
			}
			if err := ctx.Err(); err != nil {
				setPhase2Err(err)
				return false
			}

			ok, skippedUnordered, oomDeferred := harvestPartitionTable(dst, maxMem > 0)
			if oomDeferred {
				hot.oom.Store(true)
				releaseHotShardTbls(hot)
				releaseWorkerSet()
				queueRetryPart(pi)
				return true
			}
			if !ok {
				return false
			}
			releaseStbl(dst)
			hot.shardTbls[0] = nil
			releasePartitionSlabs(pi, skippedUnordered)
			return true
		}

		if retryList != nil {
			for _, pi := range retryList {
				if cancelPhase2.Load() {
					return
				}
				if err := ctx.Err(); err != nil {
					setPhase2Err(err)
					return
				}
				if !runSinglePartition(pi, false) {
					return
				}
			}
		} else {
			deferOOM := hasShardedTasks && maxMem > 0
			deferSpillOOM := spillStore != nil && maxMem > 0 && phase2Workers > 1
			for {
				if cancelPhase2.Load() {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if !hasShardedTasks {
					if idx >= nonEmptyCount {
						break
					}
					if err := ctx.Err(); err != nil {
						setPhase2Err(err)
						return
					}
					if !runSinglePartition(nonEmptyParts[idx], deferSpillOOM) {
						return
					}
					continue
				}
				if idx >= len(phase2Tasks) {
					break
				}
				if err := ctx.Err(); err != nil {
					setPhase2Err(err)
					return
				}
				task := phase2Tasks[idx]
				if task.hotIdx < 0 {
					if !runSinglePartition(task.partIdx, deferOOM) {
						return
					}
				} else if !runHotShardTask(task) {
					return
				}
			}
		}

		if useTopK {
			if pw < len(workerHeaps) {
				workerHeaps[pw] = heapItems
			} else {
				res := make([][]Value, len(heapItems))
				for i := range heapItems {
					res[i] = heapItems[i].tuple
				}
				workerResults[pw] = res
			}
		} else {
			workerResults[pw] = outTuples
		}
	}

	if phase2Workers == 1 {
		runPhase2Worker(0, nil, nil)
	} else {
		var wg sync.WaitGroup
		wg.Add(phase2Workers - 1)
		for pw := 1; pw < phase2Workers; pw++ {
			go func(id int) {
				defer wg.Done()
				runPhase2Worker(id, nil, nil)
			}(pw)
		}
		runPhase2Worker(0, nil, nil)
		wg.Wait()
	}

	// Clean up any partial hot-partition shard tables left behind by early
	// cancellation or error after all Phase-2 workers have exited.
	for hi := range hotParts {
		hp := &hotParts[hi]
		for si, st := range hp.shardTbls {
			if st != nil {
				if st.accounted > 0 {
					curMem.Add(-st.accounted)
					st.accounted = 0
				}
				releaseDictDistinctPhase2Table(st)
				hp.shardTbls[si] = nil
			}
		}
	}

	if phase2Err == nil && !phase2Fallback.Load() && len(retryParts) > 0 {
		// All sharded Phase-2 workers have exited and released their shard tables
		// and pair sets. Merge completed workers' Top-K heaps into one global
		// cutoff heap (releasing discarded entry charges) before running the
		// OOM-deferred partitions sequentially unsharded (S=1).
		var mergedHeap []dictEvalTopKItem
		if useTopK {
			mergedHeap = make([]dictEvalTopKItem, 0, min(keep, 1024))
			mWorse := func(i, j int) bool {
				return cp.compareTopKGroup(mergedHeap[i].keys, mergedHeap[i].seq, mergedHeap[j].keys, mergedHeap[j].seq) > 0
			}
			mSiftUp := func(i int) {
				for i > 0 {
					parent := (i - 1) / 2
					if !mWorse(i, parent) {
						break
					}
					mergedHeap[i], mergedHeap[parent] = mergedHeap[parent], mergedHeap[i]
					i = parent
				}
			}
			mSiftDown := func(i int) {
				hn := len(mergedHeap)
				for {
					l := 2*i + 1
					if l >= hn {
						break
					}
					best := l
					if r := l + 1; r < hn && mWorse(r, l) {
						best = r
					}
					if !mWorse(best, i) {
						break
					}
					mergedHeap[i], mergedHeap[best] = mergedHeap[best], mergedHeap[i]
					i = best
				}
			}
			for pw := range workerHeaps {
				for _, item := range workerHeaps[pw] {
					itemBytes := tupleOwnedApproxBytes(item.keys) + tupleOwnedApproxBytes(item.tuple)
					if len(mergedHeap) < keep {
						mergedHeap = append(mergedHeap, item)
						mSiftUp(len(mergedHeap) - 1)
					} else if cp.compareTopKGroup(item.keys, item.seq, mergedHeap[0].keys, mergedHeap[0].seq) < 0 {
						oldBytes := tupleOwnedApproxBytes(mergedHeap[0].keys) + tupleOwnedApproxBytes(mergedHeap[0].tuple)
						mergedHeap[0] = item
						mSiftDown(0)
						curMem.Add(-oldBytes)
					} else {
						curMem.Add(-itemBytes)
					}
				}
				workerHeaps[pw] = nil
			}
		}
		dictDistinctPhase2SkewOOMFallbacks.Add(int64(len(retryParts)))
		retryWorkerID := len(workerResults)
		workerResults = append(workerResults, nil)
		runPhase2Worker(retryWorkerID, retryParts, mergedHeap)
	} else if useTopK {
		for pw := range workerHeaps {
			hi := workerHeaps[pw]
			if len(hi) == 0 {
				continue
			}
			res := make([][]Value, len(hi))
			for i := range hi {
				res[i] = hi[i].tuple
			}
			workerResults[pw] = res
			workerHeaps[pw] = nil
		}
	}

	if phase2Err != nil {
		return nil, true, phase2Err
	}
	if phase2Fallback.Load() {
		if delivered := sinkRows.Load(); delivered > 0 {
			return nil, true, fmt.Errorf("query: cannot fall back after GroupRowSink delivery (%d rows)", delivered)
		}
		return nil, false, nil
	}

	effectiveShardedParts := shardedParts
	effectiveMaxShards := maxShards
	if len(hotParts) > 0 {
		effectiveShardedParts = 0
		effectiveMaxShards = 1
		for hi := range hotParts {
			if !hotParts[hi].oom.Load() {
				effectiveShardedParts++
				if hotParts[hi].numShards > effectiveMaxShards {
					effectiveMaxShards = hotParts[hi].numShards
				}
			}
		}
	}

	totalOut := 0
	for pw := range workerResults {
		totalOut += len(workerResults[pw])
	}
	combined := make([][]Value, 0, totalOut)
	for pw := range workerResults {
		combined = append(combined, workerResults[pw]...)
	}

	dictDistinctPartExecHits.Add(1)
	dictDistinctPartLastNumParts.Store(int64(numParts))
	dictDistinctPartLastInitWorkers.Store(initWorkers)
	dictDistinctPhase2SkewLastShardedParts.Store(int64(effectiveShardedParts))
	dictDistinctPhase2SkewLastMaxShards.Store(int64(effectiveMaxShards))
	stats.RowsExamined = totalScanned
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = totalGroups.Load()
	stats.MemoryBytesUsed = peakMem.Load()
	if useSink || len(combined) == 0 {
		return nil, true, nil
	}
	rows, err := cp.finalizeGroupedTuples(ctx, combined, stats)
	return rows, true, err
}

// ============================================================================
// 2-Phase Value-Hash-Partitioned 128-bit String COUNT(DISTINCT) (e.g. JSONBench Q2)
// ============================================================================
//
// For single string-key GROUP BY queries with COUNT(DISTINCT string_col) and
// zero or more sibling scalar aggregates (e.g. COUNT(*), SUM, AVG, MIN, MAX):
//   - Phase 1 (parallel per-worker):
//       1. Maps active group-key dict codes to dense per-worker localGroupIDs
//          (O(1) generation-stamped array per part), accumulating sibling
//          aggregates directly into a pooled bytesKeyTypedGroupTable.
//       2. Deduplicates repeat (localGroupID, valCode) pairs within a part via
//          a 1-entry consecutive cache + fixed L1/L2 generation-stamped direct-
//          mapped cache before hashing or scattering.
//       3. Lazily hashes each active distinct-value dictionary entry ONCE per
//          part using 128-bit xxh3.Hash128 (hi, lo uint64) — never bare 64-bit
//          hashes — and scatters compact pointer-free 24-byte records
//          {localGroupID, hLo, hHi} into `numParts` value-hash partitions
//          (`hLo >> partShift`). Value-hash partitioning eliminates hot-key
//          skew completely (even on 15-group tables like JSONBench bluesky).
//   - Phase 1.5: Merges per-worker localGroups into globalGroups and builds
//     flat localGroupID -> globalGroupID remap tables, releasing Phase-1
//     scratches and local group tables before Phase 2.
//   - Phase 2 (parallel L2-resident): Workers claim value-hash partitions
//     largest-first, remap groupIDs, and deduplicate (globalGroupID, hLo, hHi)
//     in a pooled pointer-free 1-byte-tag flat hash set (`strDistinct128Set`),
//     summing disjoint per-partition distinct counts into globalDistinctCounts.
//   - Phase 3: Finalizes tuples via finalizeGroupedTuples (HAVING, ORDER BY,
//     LIMIT, OFFSET, PostProject).

const (
	strDistinctRecBytes              = 24 // unsafe.Sizeof(strDistinctRec{})
	strDistinctValHashSlotBytes      = 24 // unsafe.Sizeof(strDistinctValHashSlot{})
	strDistinctPairCacheSlots        = 4096
	strDistinctPairCacheMask         = strDistinctPairCacheSlots - 1
	strDistinctPairCacheBytes        = strDistinctPairCacheSlots * 16
	strDistinctMaxPooled128SetSlots  = 1 << 18 // 262,144 slots (~6.5 MiB)
	strDistinctMaxPooledValHashBytes = 16 << 20
	strDistinctMinChunkRecs          = 64
	strDistinctMaxChunkRecs          = 2048 // 48 KiB per pointer-free chunk
	strDistinctLocalCountMaxGroups   = 4096
)

var (
	dictDistinctStrPartExecHits    atomic.Int64
	dictDistinctStrPartSpillEvents atomic.Int64
	strDistinct128SetPool          sync.Pool // *strDistinct128Set
	strDistinctScratchPool         sync.Pool // *strDistinctBatchScratch
)

type strDistinctRec struct {
	groupID uint32
	_       uint32
	hLo     uint64
	hHi     uint64
}

type strDistinctValHashSlot struct {
	gen uint32
	_   uint32
	hLo uint64
	hHi uint64
}

type strDistinctPairCacheSlot struct {
	gen     uint32
	groupID uint32
	valCode uint32
	_       uint32
}

type strDistinct128Set struct {
	tags  []uint8
	slots []strDistinctRec
	count int
	limit int
}

func (s *strDistinct128Set) approxBytes() int64 {
	return int64(cap(s.tags)) + int64(cap(s.slots))*strDistinctRecBytes
}

func acquireStrDistinct128Set(initSlots int, maxBudget, maxMem int64, curMem, peakMem *atomic.Int64, heldBytes *int64) (*strDistinct128Set, error) {
	if initSlots < 64 {
		initSlots = 64
	}
	c := 64
	for c < initSlots {
		c <<= 1
	}
	if p := strDistinct128SetPool.Get(); p != nil {
		s := p.(*strDistinct128Set)
		b := s.approxBytes()
		if b > 0 && (maxBudget <= 0 || b <= maxBudget) && tryReserveAtomicMem(curMem, peakMem, b, maxMem) {
			clear(s.tags)
			s.count = 0
			*heldBytes = b
			return s, nil
		}
		strDistinct128SetPool.Put(s)
	}
	if maxBudget > 0 {
		for c > 64 && int64(c)*(1+strDistinctRecBytes) > maxBudget {
			c >>= 1
		}
	}
	need := int64(c) * (1 + strDistinctRecBytes)
	if !tryReserveAtomicMem(curMem, peakMem, need, maxMem) {
		return nil, ErrMemoryLimitExceeded
	}
	*heldBytes = need
	return &strDistinct128Set{
		tags:  make([]uint8, c),
		slots: make([]strDistinctRec, c),
		limit: (c * 7) / 10,
	}, nil
}

func releaseStrDistinct128Set(s *strDistinct128Set, curMem *atomic.Int64, heldBytes *int64) {
	if *heldBytes > 0 {
		curMem.Add(-*heldBytes)
		*heldBytes = 0
	}
	if s == nil {
		return
	}
	if len(s.tags) >= 64 && cap(s.tags) <= strDistinctMaxPooled128SetSlots && cap(s.slots) >= cap(s.tags) {
		s.count = 0
		strDistinct128SetPool.Put(s)
	}
}

func (s *strDistinct128Set) reset() {
	if s.count > 0 {
		clear(s.tags)
		s.count = 0
	}
}

func (s *strDistinct128Set) growCharged(maxMem int64, curMem, peakMem *atomic.Int64, heldBytes *int64) error {
	newCap := len(s.tags) * 2
	if newCap < 64 {
		newCap = 64
	}
	newBytes := int64(newCap) * (1 + strDistinctRecBytes)
	// Charge full new allocation peak (old + new coexist during rehash), then
	// refund old allocation once replaced.
	if !tryReserveAtomicMem(curMem, peakMem, newBytes, maxMem) {
		return ErrMemoryLimitExceeded
	}
	newTags := make([]uint8, newCap)
	newSlots := make([]strDistinctRec, newCap)
	mask := uint64(newCap - 1)
	oldTags := s.tags
	oldSlots := s.slots
	for i, tg := range oldTags {
		if tg == 0 {
			continue
		}
		sl := oldSlots[i]
		pos := (sl.hLo ^ uint64(sl.groupID)*0x9e3779b97f4a7c15) & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tg
		newSlots[pos] = sl
	}
	oldHeld := *heldBytes
	s.tags = newTags
	s.slots = newSlots
	s.limit = (newCap * 7) / 10
	*heldBytes = newBytes
	if oldHeld > 0 {
		curMem.Add(-oldHeld)
	}
	return nil
}

func (s *strDistinct128Set) insertCharged(gid uint32, hLo, hHi uint64, maxMem int64, curMem, peakMem *atomic.Int64, heldBytes *int64) (bool, error) {
	if len(s.tags) == 0 {
		if err := s.growCharged(maxMem, curMem, peakMem, heldBytes); err != nil {
			return false, err
		}
	}
	tag := uint8(hHi >> 56)
	if tag == 0 {
		tag = 1
	}
	tags := s.tags
	slots := s.slots
	mask := uint64(len(tags) - 1)
	pos := (hLo ^ uint64(gid)*0x9e3779b97f4a7c15) & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			sl := &slots[pos]
			if sl.hLo == hLo && sl.hHi == hHi && sl.groupID == gid {
				return false, nil
			}
		}
		pos = (pos + 1) & mask
	}
	if s.count >= s.limit {
		if err := s.growCharged(maxMem, curMem, peakMem, heldBytes); err != nil {
			return false, err
		}
		tags = s.tags
		slots = s.slots
		mask = uint64(len(tags) - 1)
		pos = (hLo ^ uint64(gid)*0x9e3779b97f4a7c15) & mask
		for tags[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}
	tags[pos] = tag
	slots[pos] = strDistinctRec{groupID: gid, hLo: hLo, hHi: hHi}
	s.count++
	return true, nil
}

type strDistinctBatchScratch struct {
	keyCodeMap    []dictDistinctCodeSlot
	keyCodeGen    uint32
	valHash       []strDistinctValHashSlot
	valHashGen    uint32
	pairCache     []strDistinctPairCacheSlot
	pairCacheGen  uint32
	hasLastPart   bool
	lastPartGen   uint64
	lastPartID    uint64
	lastPartIdx   int
	lastKeyIsDict bool
	lastValIsDict bool
	lastKeyDict   int
	lastValDict   int
	selRows       []int
	lutScratch    []uint8
	lutScratch2   []uint8
	accounted     int64
}

func (s *strDistinctBatchScratch) approxBytes() int64 {
	return int64(cap(s.keyCodeMap))*8 +
		int64(cap(s.valHash))*strDistinctValHashSlotBytes +
		int64(cap(s.pairCache))*16
}

func acquireStrDistinctScratch(maxBudget int64) *strDistinctBatchScratch {
	if maxBudget <= 0 || maxBudget >= 64<<10 {
		if p := strDistinctScratchPool.Get(); p != nil {
			s := p.(*strDistinctBatchScratch)
			if maxBudget <= 0 || s.approxBytes() <= maxBudget {
				s.hasLastPart = false
				s.selRows = s.selRows[:0]
				s.accounted = 0
				return s
			}
			strDistinctScratchPool.Put(s)
		}
	}
	return &strDistinctBatchScratch{}
}

func releaseStrDistinctScratch(s *strDistinctBatchScratch) {
	if s == nil {
		return
	}
	if int64(cap(s.keyCodeMap))*8 > maxPooledDictDistinctCodeMapBytes {
		s.keyCodeMap = nil
		s.keyCodeGen = 0
	}
	if int64(cap(s.valHash))*strDistinctValHashSlotBytes > strDistinctMaxPooledValHashBytes {
		s.valHash = nil
		s.valHashGen = 0
	}
	if int64(cap(s.selRows))*intElemBytes > maxPooledSelRowsBytes {
		s.selRows = nil
	} else {
		s.selRows = s.selRows[:0]
	}
	if int64(cap(s.lutScratch)) > maxPooledColumnarSlabBytes {
		s.lutScratch = nil
	} else {
		s.lutScratch = s.lutScratch[:0]
	}
	if int64(cap(s.lutScratch2)) > maxPooledColumnarSlabBytes {
		s.lutScratch2 = nil
	} else {
		s.lutScratch2 = s.lutScratch2[:0]
	}
	s.hasLastPart = false
	s.accounted = 0
	if s.approxBytes() > 0 || cap(s.selRows) > 0 || cap(s.lutScratch) > 0 || cap(s.lutScratch2) > 0 {
		strDistinctScratchPool.Put(s)
	}
}

func (s *strDistinctBatchScratch) ensureKeyCodeMap(dictLen int, resetGen bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if dictLen <= 0 {
		return false
	}
	if len(s.keyCodeMap) < dictLen {
		allocCap := dictDistinctSlabAllocCap(dictLen)
		newBytes := int64(allocCap) * 8
		oldBytes := int64(cap(s.keyCodeMap)) * 8
		delta := newBytes - oldBytes
		if delta > 0 && !tryReserveAtomicMem(curMem, peakMem, delta, maxMem) {
			return false
		}
		s.keyCodeMap = make([]dictDistinctCodeSlot, allocCap)
		s.keyCodeGen = 1
		if delta > 0 {
			s.accounted += delta
		}
		return true
	}
	if resetGen || s.keyCodeGen == 0 {
		s.keyCodeGen++
		if s.keyCodeGen == 0 {
			clear(s.keyCodeMap)
			s.keyCodeGen = 1
		}
	}
	return true
}

func (s *strDistinctBatchScratch) ensureValHash(dictLen int, resetGen bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if dictLen <= 0 {
		return false
	}
	if len(s.valHash) < dictLen {
		allocCap := dictDistinctSlabAllocCap(dictLen)
		newBytes := int64(allocCap) * strDistinctValHashSlotBytes
		oldBytes := int64(cap(s.valHash)) * strDistinctValHashSlotBytes
		delta := newBytes - oldBytes
		if maxMem > 0 && newBytes > maxMem/2 {
			return false
		}
		if delta > 0 && !tryReserveAtomicMem(curMem, peakMem, delta, maxMem) {
			return false
		}
		s.valHash = make([]strDistinctValHashSlot, allocCap)
		s.valHashGen = 1
		if delta > 0 {
			s.accounted += delta
		}
		return true
	}
	if resetGen || s.valHashGen == 0 {
		s.valHashGen++
		if s.valHashGen == 0 {
			clear(s.valHash)
			s.valHashGen = 1
		}
	}
	return true
}

func (s *strDistinctBatchScratch) ensurePairCache(resetGen bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if len(s.pairCache) == 0 {
		if maxMem > 0 && strDistinctPairCacheBytes > maxMem/4 {
			return false
		}
		if !tryReserveAtomicMem(curMem, peakMem, strDistinctPairCacheBytes, maxMem) {
			return false
		}
		s.pairCache = make([]strDistinctPairCacheSlot, strDistinctPairCacheSlots)
		s.pairCacheGen = 1
		s.accounted += strDistinctPairCacheBytes
		return true
	}
	if resetGen || s.pairCacheGen == 0 {
		s.pairCacheGen++
		if s.pairCacheGen == 0 {
			clear(s.pairCache)
			s.pairCacheGen = 1
		}
	}
	return true
}

type strDistinctPartBuf struct {
	chunks        [][]strDistinctRec
	buf           []strDistinctRec
	recCount      int
	compactedRecs int
	accounted     int64
}

func (pb *strDistinctPartBuf) approxBytes() int64 {
	total := int64(cap(pb.buf)) * strDistinctRecBytes
	for _, ch := range pb.chunks {
		total += int64(cap(ch)) * strDistinctRecBytes
	}
	return total
}

func (pb *strDistinctPartBuf) releaseAll(curMem *atomic.Int64) {
	pb.chunks = nil
	pb.buf = nil
	pb.recCount = 0
	pb.compactedRecs = 0
	if pb.accounted > 0 {
		if curMem != nil {
			curMem.Add(-pb.accounted)
		}
		pb.accounted = 0
	}
}

func (pb *strDistinctPartBuf) compactInPlace(
	compSet *strDistinct128Set,
	compSetHeld *int64,
	minRecs, maxRecs int,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if pb.recCount == 0 || pb.recCount <= pb.compactedRecs {
		return nil
	}
	compSet.reset()
	var dedup []strDistinctRec
	var dedupChunks [][]strDistinctRec
	var dedupAccounted int64

	appendUnique := func(rec strDistinctRec) error {
		inserted, err := compSet.insertCharged(rec.groupID, rec.hLo, rec.hHi, maxMem, curMem, peakMem, compSetHeld)
		if err != nil {
			return err
		}
		if !inserted {
			return nil
		}
		if len(dedup) == cap(dedup) {
			if len(dedup) > 0 {
				dedupChunks = append(dedupChunks, dedup)
			}
			want := minRecs
			if len(dedupChunks) > 0 {
				want = min(cap(dedup)*2, maxRecs)
			}
			if want < minRecs {
				want = minRecs
			}
			addB := int64(want) * strDistinctRecBytes
			if !tryReserveAtomicMem(curMem, peakMem, addB, maxMem) {
				return ErrMemoryLimitExceeded
			}
			dedup = make([]strDistinctRec, 0, want)
			dedupAccounted += addB
		}
		dedup = append(dedup, rec)
		return nil
	}

	rollback := func() {
		if dedupAccounted > 0 {
			curMem.Add(-dedupAccounted)
		}
	}

	for _, ch := range pb.chunks {
		for _, rec := range ch {
			if err := appendUnique(rec); err != nil {
				rollback()
				return err
			}
		}
	}
	for _, rec := range pb.buf {
		if err := appendUnique(rec); err != nil {
			rollback()
			return err
		}
	}

	oldAcc := pb.accounted
	pb.chunks = dedupChunks
	pb.buf = dedup
	pb.recCount = compSet.count
	pb.compactedRecs = compSet.count
	pb.accounted = dedupAccounted
	if oldAcc > 0 {
		curMem.Add(-oldAcc)
	}
	return nil
}

func ensureStrSpillTmpBuf(
	wantRecs int,
	tmp *[]byte,
	tmpHeld *int64,
	stackRec []byte,
	dropWriters func() error,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) ([]byte, int, error) {
	if wantRecs < 1 {
		wantRecs = 1
	}
	if maxMem <= 0 {
		need := wantRecs * strDistinctRecBytes
		if cap(*tmp) < need {
			*tmp = make([]byte, need)
		} else {
			*tmp = (*tmp)[:need]
		}
		return *tmp, wantRecs, nil
	}
	if int64(wantRecs)*strDistinctRecBytes <= *tmpHeld {
		*tmp = (*tmp)[:wantRecs*strDistinctRecBytes]
		return *tmp, wantRecs, nil
	}
	// Release old scratch charge before reserving a smaller or larger frame.
	if *tmpHeld > 0 {
		curMem.Add(-*tmpHeld)
		*tmpHeld = 0
		*tmp = nil
	}
	for _, recs := range []int{wantRecs, wantRecs / 2, 16, 4, 1} {
		if recs < 1 || recs > wantRecs {
			continue
		}
		need := int64(recs) * strDistinctRecBytes
		if tryReserveAtomicMem(curMem, peakMem, need, maxMem) {
			*tmpHeld = need
			*tmp = make([]byte, need)
			return *tmp, recs, nil
		}
	}
	if dropWriters != nil {
		if err := dropWriters(); err != nil {
			return nil, 0, err
		}
	}
	avail := maxMem - curMem.Load()
	recs := int(avail / strDistinctRecBytes)
	if recs > wantRecs {
		recs = wantRecs
	}
	if recs >= 1 {
		need := int64(recs) * strDistinctRecBytes
		if tryReserveAtomicMem(curMem, peakMem, need, maxMem) {
			*tmpHeld = need
			*tmp = make([]byte, need)
			return *tmp, recs, nil
		}
	}
	// Fall back to a zero-alloc 24-byte stack frame so spilling can always
	// make forward progress and free memory even at 100% budget.
	return stackRec[:strDistinctRecBytes], 1, nil
}

func dictColBytesAt(col *collections.ProjectedColumnSlice, code int64) ([]byte, bool) {
	if col.DictBytes != nil {
		if code < 0 || int(code) >= len(col.DictBytes) {
			return nil, false
		}
		return col.DictBytes[code], true
	}
	if len(col.DictOffsets) > 1 {
		if code < 0 || int(code)+1 >= len(col.DictOffsets) {
			return nil, false
		}
		return col.DictArena[col.DictOffsets[code]:col.DictOffsets[code+1]], true
	}
	if col.Dict != nil {
		if code < 0 || int(code) >= len(col.Dict) {
			return nil, false
		}
		s := col.Dict[code]
		return unsafe.Slice(unsafe.StringData(s), len(s)), true
	}
	return nil, false
}

func (cp *CompiledPlan) execColumnarDictKeyPartitionedCountDistinctString(
	ctx context.Context,
	p pairHashPlan,
	fastFilter []columnarFastPred,
	hasFastFilter bool,
	sameColDictFilter bool,
	zonePreds []collections.ColumnZonePredicate,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if workers < 1 {
		workers = 1
	}
	phase1Workers := phase1ScatterWorkers(workers)
	numParts, partShift := chooseDictDistinctParts(workers, maxMem)
	pressureWatermark := (maxMem * 3) / 4
	spillWatermark := (maxMem * 7) / 8
	tinyBudget := maxMem > 0 && maxMem < 1<<20
	allowSpill := maxMem >= dictDistinctMinSpillBudget
	if maxMem > 0 && allowSpill && phase1Workers > 1 {
		if maxByMem := int(maxMem / (384 << 10)); maxByMem < phase1Workers {
			phase1Workers = max(maxByMem, 1)
		}
	}
	spillChunkMaxRecs := strDistinctMaxChunkRecs
	if maxMem > 0 {
		if capByMem := int((maxMem / 32) / strDistinctRecBytes); capByMem < spillChunkMaxRecs {
			spillChunkMaxRecs = max(capByMem, 1)
		}
	}

	minRecs := strDistinctMinChunkRecs
	maxRecs := strDistinctMaxChunkRecs
	if tinyBudget {
		minRecs = 16
		maxRecs = 128
	} else if maxMem > 0 && maxMem < 16<<20 {
		minRecs = 32
		maxRecs = 512
	}

	var preFilter *columnarPreFilterSpec
	useLazyDictLike := hasFastFilter && !sameColDictFilter && !lazyDictLikeForceDisable.Load() && fastFilterHasCheapAndExpensiveDictLike(fastFilter)
	deferLikeFromPreFilter := useLazyDictLike && maxScan <= 0 && cp.allowsRawDictFilterCallbacks(ctx)
	if hasFastFilter {
		if deferLikeFromPreFilter {
			preFilter = buildColumnarPreFilterSpecWithLazyLike(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
		} else {
			preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
		}
	}
	if hasFastFilter && deferLikeFromPreFilter && len(zonePreds) > 0 && fastFilterHasDictPred(fastFilter) {
		filteredZone := filterLazyDictDistinctZonePreds(preFilter.preFilterColumns(), zonePreds)
		if len(filteredZone) != len(zonePreds) {
			zonePreds = filteredZone
			fastFilter = append([]columnarFastPred(nil), fastFilter...)
			bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
			if preFilter != nil {
				preFilter = buildColumnarPreFilterSpecWithLazyLike(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
			}
		}
	}
	var filterOnlyCols []bool
	if hasFastFilter && len(zonePreds) > 0 {
		filterOnlyCols = computePairHashFilterOnlyColumns(cp, p, fastFilter, zonePreds)
	}

	var (
		workerPartLUTs   []columnarPartLUTCache
		workerLazyCaches []columnarLazyDictLikeCache
		sameColCaches    []sameColDictFilterCache
		workerSelRows    [][]int
		selRowsBudget    int64
	)
	if maxMem > 0 {
		selRowsBudget = max(maxMem/int64(phase1Workers*8), 4096)
	}
	if hasFastFilter {
		workerPartLUTs = make([]columnarPartLUTCache, phase1Workers)
		workerSelRows = make([][]int, phase1Workers)
		defer func() {
			for i := range workerSelRows {
				if workerSelRows[i] != nil {
					releaseSelRowsSlab(workerSelRows[i])
					workerSelRows[i] = nil
				}
			}
		}()
		if useLazyDictLike {
			workerLazyCaches = make([]columnarLazyDictLikeCache, phase1Workers)
			defer func() {
				for i := range workerLazyCaches {
					workerLazyCaches[i].release()
				}
			}()
		}
		if sameColDictFilter {
			sameColCaches = make([]sameColDictFilterCache, phase1Workers)
		}
	}

	var (
		scanCount   atomic.Int64
		curMem      atomic.Int64
		peakMem     atomic.Int64
		fallbackHit atomic.Bool
		schemaReady atomic.Bool
		schemaMu    sync.Mutex

		lockedKeyKinds []collections.ProjectedColumnKind
		lockedSibKinds []siblingAggKind

		workerGroups         = make([]*bytesKeyTypedGroupTable, phase1Workers)
		workerGroupBytes     = make([]int64, phase1Workers)
		workerGroupAggStrCap = make([]int64, phase1Workers)
		workerScratches      = make([]*strDistinctBatchScratch, phase1Workers)
		workerParts          = make([][]strDistinctPartBuf, phase1Workers)
		workerCompSets       = make([]*strDistinct128Set, phase1Workers)
		workerCompSetHeld    = make([]int64, phase1Workers)

		spillStoreMu    sync.Mutex
		spillStorePtr   atomic.Pointer[dictEvalSpillStore]
		spilledPartRecs []atomic.Int64
		spillRequested  atomic.Bool
		workerMu        = make([]sync.Mutex, phase1Workers)
	)
	getOrCreateSpillStore := func() *dictEvalSpillStore {
		if s := spillStorePtr.Load(); s != nil {
			return s
		}
		spillStoreMu.Lock()
		defer spillStoreMu.Unlock()
		if s := spillStorePtr.Load(); s != nil {
			return s
		}
		spilledPartRecs = make([]atomic.Int64, numParts)
		s := newDictEvalSpillStore(numParts, maxMem, &curMem, &peakMem, "")
		spillStorePtr.Store(s)
		return s
	}
	spillStrPart := func(w int, pb *strDistinctPartBuf, pi int) error {
		if pb.recCount == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		s := getOrCreateSpillStore()
		var tmp []byte
		var tmpHeld int64
		var stackRec [strDistinctRecBytes]byte
		defer func() {
			if tmpHeld > 0 {
				curMem.Add(-tmpHeld)
				tmpHeld = 0
			}
			tmp = nil
		}()
		ensureTmp := func(wantRecs int) ([]byte, int, error) {
			return ensureStrSpillTmpBuf(wantRecs, &tmp, &tmpHeld, stackRec[:], s.DropWriterBuffers, maxMem, &curMem, &peakMem)
		}
		flushRecs := func(recs []strDistinctRec) error {
			for off := 0; off < len(recs); {
				rem := len(recs) - off
				if rem > spillChunkMaxRecs {
					rem = spillChunkMaxRecs
				}
				dst, gotRecs, terr := ensureTmp(rem)
				if terr != nil {
					return terr
				}
				if gotRecs > rem {
					gotRecs = rem
				}
				batch := recs[off : off+gotRecs]
				for i, rec := range batch {
					base := i * strDistinctRecBytes
					binary.LittleEndian.PutUint32(dst[base:base+4], uint32(w))
					binary.LittleEndian.PutUint32(dst[base+4:base+8], rec.groupID)
					binary.LittleEndian.PutUint64(dst[base+8:base+16], rec.hLo)
					binary.LittleEndian.PutUint64(dst[base+16:base+24], rec.hHi)
				}
				if err := s.AppendChunk(pi, dst[:len(batch)*strDistinctRecBytes], len(batch)); err != nil {
					return err
				}
				spilledPartRecs[pi].Add(int64(len(batch)))
				off += gotRecs
			}
			return nil
		}
		for _, ch := range pb.chunks {
			if len(ch) > 0 {
				if err := flushRecs(ch); err != nil {
					return err
				}
			}
		}
		if len(pb.buf) > 0 {
			if err := flushRecs(pb.buf); err != nil {
				return err
			}
		}
		dictDistinctStrPartSpillEvents.Add(1)
		pb.releaseAll(&curMem)
		return nil
	}
	spillAllStrWorkerParts := func(w int, wp []strDistinctPartBuf) error {
		if wp == nil {
			return nil
		}
		spilledAny := false
		for pi := 0; pi < numParts; pi++ {
			if wp[pi].recCount == 0 {
				continue
			}
			if err := spillStrPart(w, &wp[pi], pi); err != nil {
				return err
			}
			spilledAny = true
		}
		if s := spillStorePtr.Load(); s != nil && maxMem > 0 && curMem.Load() >= spillWatermark {
			if err := s.DropWriterBuffers(); err != nil {
				return err
			}
		}
		_ = spilledAny
		return nil
	}
	var releaseWorkerScratch func(w int)
	spillIdleStrPeersAndDrop := func(selfID int) error {
		if !allowSpill {
			return nil
		}
		spillRequested.Store(true)
		for other := 0; other < phase1Workers; other++ {
			if other == selfID {
				continue
			}
			if !workerMu[other].TryLock() {
				continue
			}
			serr := spillAllStrWorkerParts(other, workerParts[other])
			if releaseWorkerScratch != nil {
				releaseWorkerScratch(other)
			}
			workerMu[other].Unlock()
			if serr != nil {
				return serr
			}
		}
		if s := spillStorePtr.Load(); s != nil {
			if derr := s.DropWriterBuffers(); derr != nil {
				return derr
			}
		}
		return nil
	}
	if preFilter != nil {
		preFilter.setMemoryBudget(&curMem, maxMem)
		defer preFilter.release()
	}
	for i := range workerPartLUTs {
		workerPartLUTs[i].setMemoryBudget(&curMem, maxMem)
	}
	if len(workerPartLUTs) > 0 {
		defer func() {
			for i := range workerPartLUTs {
				workerPartLUTs[i].release()
			}
		}()
	}
	for i := range sameColCaches {
		sameColCaches[i].setMemoryBudget(&curMem, maxMem)
	}
	if len(sameColCaches) > 0 {
		defer func() {
			for i := range sameColCaches {
				sameColCaches[i].release()
			}
		}()
	}
	for i := range workerLazyCaches {
		workerLazyCaches[i].setMemoryBudget(&curMem, &peakMem, maxMem)
	}

	numSib := len(p.siblingAggs)
	singleCountStar := numSib == 1 && p.siblingAggs[0].op == AggCountStar
	sem := cp.opts.NullSemantics

	releaseWorkerScratch = func(w int) {
		if sc := workerScratches[w]; sc != nil {
			if sc.accounted > 0 {
				curMem.Add(-sc.accounted)
				sc.accounted = 0
			}
			releaseStrDistinctScratch(sc)
			workerScratches[w] = nil
		}
		if cs := workerCompSets[w]; cs != nil {
			releaseStrDistinct128Set(cs, &curMem, &workerCompSetHeld[w])
			workerCompSets[w] = nil
		}
	}
	releaseWorkerGroup := func(w int) {
		if g := workerGroups[w]; g != nil {
			if workerGroupBytes[w] > 0 {
				curMem.Add(-workerGroupBytes[w])
				workerGroupBytes[w] = 0
			}
			if workerGroupAggStrCap[w] > 0 {
				curMem.Add(-workerGroupAggStrCap[w])
				workerGroupAggStrCap[w] = 0
			}
			releaseBytesKeyTypedGroupTable(g)
			workerGroups[w] = nil
		}
	}
	releaseWorkerParts := func(w int) {
		if wp := workerParts[w]; wp != nil {
			for pi := range wp {
				wp[pi].releaseAll(&curMem)
			}
			workerParts[w] = nil
		}
	}
	defer func() {
		if s := spillStorePtr.Load(); s != nil {
			s.Close()
		}
		for w := 0; w < phase1Workers; w++ {
			releaseWorkerScratch(w)
			releaseWorkerGroup(w)
			releaseWorkerParts(w)
		}
	}()

	getWorkerCompSet := func(w int) (*strDistinct128Set, error) {
		if workerCompSets[w] != nil {
			return workerCompSets[w], nil
		}
		var capBudget int64
		if maxMem > 0 {
			capBudget = max(maxMem/int64(phase1Workers*4), 1)
		}
		s, err := acquireStrDistinct128Set(256, capBudget, maxMem, &curMem, &peakMem, &workerCompSetHeld[w])
		if err != nil {
			return nil, err
		}
		workerCompSets[w] = s
		return s, nil
	}

	compactWorkerParts := func(w int, skipPart int) error {
		wp := workerParts[w]
		if wp == nil {
			return nil
		}
		cs, err := getWorkerCompSet(w)
		if err != nil {
			return err
		}
		for pi := 0; pi < numParts; pi++ {
			if pi == skipPart {
				continue
			}
			if err := wp[pi].compactInPlace(cs, &workerCompSetHeld[w], minRecs, maxRecs, maxMem, &curMem, &peakMem); err != nil {
				releaseStrDistinct128Set(cs, &curMem, &workerCompSetHeld[w])
				workerCompSets[w] = nil
				return err
			}
		}
		if skipPart >= 0 {
			if err := wp[skipPart].compactInPlace(cs, &workerCompSetHeld[w], minRecs, maxRecs, maxMem, &curMem, &peakMem); err != nil {
				releaseStrDistinct128Set(cs, &curMem, &workerCompSetHeld[w])
				workerCompSets[w] = nil
				return err
			}
		}
		releaseStrDistinct128Set(cs, &curMem, &workerCompSetHeld[w])
		workerCompSets[w] = nil
		return nil
	}

	appendPartRec := func(w int, wp []strDistinctPartBuf, rec strDistinctRec) error {
		partIdx := int(rec.hLo >> partShift)
		pb := &wp[partIdx]
		if len(pb.buf) < cap(pb.buf) {
			pb.buf = append(pb.buf, rec)
			pb.recCount++
			return nil
		}
		uncomp := pb.recCount - pb.compactedRecs
		underPressure := maxMem > 0 && (tinyBudget || curMem.Load() >= pressureWatermark)
		if (uncomp >= max(dictDistinctPartCompactMin, pb.compactedRecs) && pb.recCount >= maxRecs) ||
			(underPressure && uncomp > 0) {
			if cs, cerr := getWorkerCompSet(w); cerr == nil {
				_ = pb.compactInPlace(cs, &workerCompSetHeld[w], minRecs, maxRecs, maxMem, &curMem, &peakMem)
				if underPressure {
					releaseStrDistinct128Set(cs, &curMem, &workerCompSetHeld[w])
					workerCompSets[w] = nil
				}
				if len(pb.buf) < cap(pb.buf) {
					pb.buf = append(pb.buf, rec)
					pb.recCount++
					return nil
				}
			}
		}
		wantCap := minRecs
		if cap(pb.buf) > 0 {
			wantCap = min(cap(pb.buf)*2, maxRecs)
		}
		if allowSpill && maxMem > 0 && curMem.Load() >= spillWatermark {
			if serr := spillAllStrWorkerParts(w, wp); serr != nil {
				return serr
			}
			if pb.recCount == 0 && cap(pb.buf) == 0 {
				wantCap = minRecs
			}
		}
		addBytes := int64(wantCap) * strDistinctRecBytes
		if !tryReserveAtomicMem(&curMem, &peakMem, addBytes, maxMem) {
			if err := compactWorkerParts(w, partIdx); err != nil {
				if allowSpill && errors.Is(err, ErrMemoryLimitExceeded) {
					if serr := spillAllStrWorkerParts(w, wp); serr != nil {
						return serr
					}
					if s := spillStorePtr.Load(); s != nil {
						if derr := s.DropWriterBuffers(); derr != nil {
							return derr
						}
					}
				} else {
					return err
				}
			}
			if len(pb.buf) < cap(pb.buf) {
				pb.buf = append(pb.buf, rec)
				pb.recCount++
				return nil
			}
			wantCap = minRecs
			addBytes = int64(wantCap) * strDistinctRecBytes
			if !tryReserveAtomicMem(&curMem, &peakMem, addBytes, maxMem) {
				if allowSpill {
					if serr := spillAllStrWorkerParts(w, wp); serr != nil {
						return serr
					}
					if serr := spillIdleStrPeersAndDrop(w); serr != nil {
						return serr
					}
					if !tryReserveAtomicMem(&curMem, &peakMem, addBytes, maxMem) {
						wantCap = 1
						addBytes = strDistinctRecBytes
						if !tryReserveAtomicMem(&curMem, &peakMem, addBytes, maxMem) {
							return ErrMemoryLimitExceeded
						}
					}
				} else {
					return ErrMemoryLimitExceeded
				}
			}
		}
		if len(pb.buf) > 0 {
			pb.chunks = append(pb.chunks, pb.buf)
		}
		pb.buf = make([]strDistinctRec, 1, wantCap)
		pb.buf[0] = rec
		pb.recCount++
		pb.accounted += addBytes
		return nil
	}

	var dictReqs map[string]collections.ProjectedDictRequirement
	if hasFastFilter {
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, nil, false)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
	}
	usePreFilterGranule := preFilter != nil
	useZeroCopyGranules := preFilter == nil
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       phase1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            false,
		DictRequirements:              dictReqs,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		ZeroCopyGranules:              useZeroCopyGranules,
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if usePreFilterGranule {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	}
	if deferLikeFromPreFilter {
		preCols := preFilter.preFilterColumns()
		scanOpts.PartDictFilter = func(workerID int, gen, partID uint64, partIdx int, lookup func(colName string) (collections.ProjectedColumnSlice, bool)) bool {
			return workerLazyCaches[workerID].evalPartDictLikePrefilter(cp.columnarFields, preCols, fastFilter, gen, partID, partIdx, lookup)
		}
		var granuleDictCols []string
		for i := range fastFilter {
			fp := &fastFilter[i]
			if !isExpensiveDictLikePred(fp) || fp.negated || fp.slotIdx < 0 || fp.slotIdx >= len(cp.columnarFields) {
				continue
			}
			colName := cp.columnarFields[fp.slotIdx]
			skip := false
			for _, pc := range preCols {
				if pc == colName {
					skip = true
					break
				}
			}
			if skip {
				continue
			}
			seen := false
			for _, existing := range granuleDictCols {
				if existing == colName {
					seen = true
					break
				}
			}
			if !seen {
				granuleDictCols = append(granuleDictCols, colName)
			}
		}
		if len(granuleDictCols) > 0 {
			scanOpts.GranuleDictColFilterCols = granuleDictCols
			scanOpts.GranuleDictColFilter = func(workerID int, gen, partID uint64, partIdx int, col *collections.ProjectedColumnSlice, visible []bool) bool {
				return workerLazyCaches[workerID].granuleMatchesCachedDictLike(cp.columnarFields, fastFilter, gen, partID, partIdx, col, visible)
			}
		}
	}

	// Phase 1: Parallel per-worker dict-code group lookup + lazy 128-bit val hashing + value-hash scatter.
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackHit.Load() {
			return errUnnestEarlyStop
		}
		if workerID < 0 || workerID >= phase1Workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if batch.Rows == 0 {
			return nil
		}
		if allowSpill {
			workerMu[workerID].Lock()
			defer func() {
				if spillRequested.Load() && releaseWorkerScratch != nil {
					releaseWorkerScratch(workerID)
				}
				workerMu[workerID].Unlock()
			}()
			if spillRequested.Load() {
				if curMem.Load() < maxMem/2 {
					spillRequested.Store(false)
				} else if wp := workerParts[workerID]; wp != nil {
					if serr := spillAllStrWorkerParts(workerID, wp); serr != nil {
						return serr
					}
				}
			}
		}

		if !schemaReady.Load() {
			schemaMu.Lock()
			if !schemaReady.Load() && !fallbackHit.Load() {
				kk, sk, vk, singleI64, ok := classifyDistinctBatchSchemaWithValKind(batch, p, sem, true)
				if !ok || singleI64 || len(kk) != 1 || kk[0] != collections.ProjectedColumnString || vk != collections.ProjectedColumnString {
					fallbackHit.Store(true)
					schemaMu.Unlock()
					return errUnnestEarlyStop
				}
				lockedKeyKinds = kk
				lockedSibKinds = sk
				schemaReady.Store(true)
			}
			schemaMu.Unlock()
			if fallbackHit.Load() {
				return errUnnestEarlyStop
			}
		}

		if !validateDistinctBatchSchemaWithValKind(batch, p, lockedKeyKinds, lockedSibKinds, collections.ProjectedColumnString, sem) {
			fallbackHit.Store(true)
			return errUnnestEarlyStop
		}

		if preFilter == nil {
			visCount := columnarBatchVisibleRows(batch)
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}

		sc := workerScratches[workerID]
		useSameColDictPushdown := sameColDictFilter

		var (
			matched        []int
			lutScratch     []uint8
			lutScratch2    []uint8
			filterMode     dictKeyFilterMode
			filterLUT      []uint8
			filterCode     int64
			batchHasFilter bool
		)

		keyCol0 := &batch.Columns[p.keySlots[0]]
		if useSameColDictPushdown {
			if ((keyCol0.Valid != nil || keyCol0.Missing != nil) && sem != NullSemanticsSQL) || !isDictStringColumn(keyCol0, batch.Rows) {
				fallbackHit.Store(true)
				return errUnnestEarlyStop
			}
			if sc != nil {
				lutScratch = sc.lutScratch
				lutScratch2 = sc.lutScratch2
			}
			var ferr error
			filterMode, filterCode, _, filterLUT, ferr = resolveSameColDictFilter(
				&sameColCaches[workerID],
				preFilter,
				workerID,
				batch,
				keyCol0,
				fastFilter,
				sem,
				&lutScratch,
				&lutScratch2,
			)
			if ferr != nil {
				return ferr
			}
			if sc != nil {
				sc.lutScratch = lutScratch
				sc.lutScratch2 = lutScratch2
			} else if filterMode == dictFilterEmpty {
				lutScratch = nil
				lutScratch2 = nil
				sameColCaches[workerID].release()
			}
			if filterMode == dictFilterEmpty {
				return nil
			}
		} else if hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, sem) {
			batchHasFilter = true
			var selRows []int
			if sc != nil {
				if sc.selRows == nil && !tinyBudget {
					sc.selRows = acquireSelRowsSlab(selRowsBudget)
				}
				selRows = sc.selRows[:0]
			} else if workerSelRows != nil {
				if workerSelRows[workerID] == nil && !tinyBudget {
					workerSelRows[workerID] = acquireSelRowsSlab(selRowsBudget)
				}
				selRows = workerSelRows[workerID][:0]
			}
			if cachedLUTs, cachedOrder, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
				matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, cachedLUTs, cachedOrder, selRows)
				if sc != nil {
					sc.selRows = matched[:0]
				} else if workerSelRows != nil {
					workerSelRows[workerID] = matched[:0]
				}
				if len(matched) == 0 {
					return nil
				}
			} else if useLazyDictLike {
				if cachedLUTs, preToFull := preFilter.cachedLUTsForPart(workerID, batch); len(cachedLUTs) > 0 {
					workerLazyCaches[workerID].seedCachedLUTs(batch, fastFilter, cachedLUTs, preToFull)
				}
				var ok bool
				matched, ok = workerLazyCaches[workerID].evalFilter(batch, fastFilter, selRows, sem)
				if !ok {
					if err := workerLazyCaches[workerID].takeBudgetErr(); err != nil {
						return err
					}
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				if sc != nil {
					sc.selRows = matched[:0]
				} else if workerSelRows != nil {
					workerSelRows[workerID] = matched[:0]
				}
				if len(matched) == 0 {
					return nil
				}
			} else {
				luts, order, allTrue, impossible, ok := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, sem)
				if err := workerPartLUTs[workerID].takeBudgetErr(); err != nil {
					return err
				}
				if !ok {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				if impossible {
					return nil
				}
				if allTrue {
					batchHasFilter = false
				} else {
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, selRows)
					if sc != nil {
						sc.selRows = matched[:0]
					} else if workerSelRows != nil {
						workerSelRows[workerID] = matched[:0]
					}
					if len(matched) == 0 {
						return nil
					}
				}
			}
		}

		// Lazily initialize worker state once the worker sees surviving rows.
		if sc == nil {
			var scratchCap int64
			if maxMem > 0 {
				avail := maxMem - curMem.Load()
				if avail < 1 {
					avail = 1
				}
				scratchCap = max(min(maxMem/4, avail/2), 1)
			}
			sc = acquireStrDistinctScratch(scratchCap)
			if initB := sc.approxBytes(); initB > 0 {
				if !tryReserveAtomicMem(&curMem, &peakMem, initB, maxMem) {
					releaseStrDistinctScratch(sc)
					sc = &strDistinctBatchScratch{}
				} else {
					sc.accounted = initB
				}
			}
			sc.lutScratch = lutScratch
			sc.lutScratch2 = lutScratch2
			if matched != nil {
				if sc.selRows != nil {
					releaseSelRowsSlab(sc.selRows)
				}
				sc.selRows = matched[:0]
				if workerSelRows != nil {
					workerSelRows[workerID] = nil
				}
			}
			workerScratches[workerID] = sc
		}
		lg := workerGroups[workerID]
		if lg == nil {
			var lgCap int64
			if maxMem > 0 {
				lgCap = max(maxMem/int64(phase1Workers*4), 1)
			}
			lg = acquireBytesKeyTypedGroupTable(64, numSib, lgCap)
			initB := lg.approxBytes()
			initAggStr := int64(cap(lg.aggStrArena))
			if !tryReserveAtomicMem(&curMem, &peakMem, initB+initAggStr, maxMem) {
				releaseBytesKeyTypedGroupTable(lg)
				lg = newBytesKeyTypedGroupTable(64, numSib)
				initB = lg.approxBytes()
				initAggStr = int64(cap(lg.aggStrArena))
				if !tryReserveAtomicMem(&curMem, &peakMem, initB+initAggStr, maxMem) {
					okReserved := false
					if allowSpill {
						for attempt := 0; attempt < 4 && !okReserved; attempt++ {
							if wp := workerParts[workerID]; wp != nil {
								if serr := spillAllStrWorkerParts(workerID, wp); serr != nil {
									return serr
								}
							}
							if serr := spillIdleStrPeersAndDrop(workerID); serr != nil {
								return serr
							}
							if tryReserveAtomicMem(&curMem, &peakMem, initB+initAggStr, maxMem) {
								okReserved = true
								break
							}
							runtime.Gosched()
						}
					}
					if !okReserved {
						return ErrMemoryLimitExceeded
					}
				}
			}
			workerGroups[workerID] = lg
			workerGroupBytes[workerID] = initB
			workerGroupAggStrCap[workerID] = initAggStr
		}
		wp := workerParts[workerID]
		if wp == nil {
			wp = make([]strDistinctPartBuf, numParts)
			workerParts[workerID] = wp
		}

		vCol := &batch.Columns[p.valSlot]
		keyNullable := keyCol0.Valid != nil || keyCol0.Missing != nil
		valNullable := vCol.Valid != nil || vCol.Missing != nil
		keyIsDict := isDictStringColumn(keyCol0, batch.Rows)
		valIsDict := isDictStringColumn(vCol, batch.Rows)
		keyDictLen := 0
		if keyIsDict {
			keyDictLen = dictColumnLen(keyCol0)
		}
		valDictLen := 0
		if valIsDict {
			valDictLen = dictColumnLen(vCol)
		}

		samePart := sc.hasLastPart &&
			(batch.Generation != 0 || batch.PartID != 0) &&
			batch.Generation == sc.lastPartGen &&
			batch.PartID == sc.lastPartID &&
			batch.PartIdx == sc.lastPartIdx &&
			keyIsDict == sc.lastKeyIsDict &&
			valIsDict == sc.lastValIsDict &&
			keyDictLen == sc.lastKeyDict &&
			valDictLen == sc.lastValDict
		sc.hasLastPart = true
		sc.lastPartGen = batch.Generation
		sc.lastPartID = batch.PartID
		sc.lastPartIdx = batch.PartIdx
		sc.lastKeyIsDict = keyIsDict
		sc.lastValIsDict = valIsDict
		sc.lastKeyDict = keyDictLen
		sc.lastValDict = valDictLen

		useKeyCodeMap := keyIsDict && keyDictLen > 0 && sc.ensureKeyCodeMap(keyDictLen, !samePart, maxMem, &curMem, &peakMem)
		useValHashCache := valIsDict && valDictLen > 0 && sc.ensureValHash(valDictLen, !samePart, maxMem, &curMem, &peakMem)
		usePairCache := !tinyBudget && valIsDict && valDictLen > 0 && sc.ensurePairCache(!samePart, maxMem, &curMem, &peakMem)

		keyCodeMap := sc.keyCodeMap
		keyCodeGen := sc.keyCodeGen
		valHash := sc.valHash
		valHashGen := sc.valHashGen
		pairCache := sc.pairCache
		pairCacheGen := sc.pairCacheGen

		keyCodesU32 := keyCol0.DictCodesU32
		keyHasU32 := len(keyCodesU32) == batch.Rows
		keyCodes := keyCol0.DictCodes
		valCodesU32 := vCol.DictCodesU32
		valHasU32 := len(valCodesU32) == batch.Rows
		valCodes := vCol.DictCodes
		uKeyDict := uint64(keyDictLen)
		uValDict := uint64(valDictLen)

		getKeyCode := func(r int) int64 {
			if keyHasU32 {
				return int64(keyCodesU32[r])
			}
			return keyCodes[r]
		}
		getValCode := func(r int) int64 {
			if valHasU32 {
				return int64(valCodesU32[r])
			}
			return valCodes[r]
		}

		chargeLocalGroups := func() error {
			curB := lg.approxBytes()
			if curB > workerGroupBytes[workerID] {
				delta := curB - workerGroupBytes[workerID]
				if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
					if err := compactWorkerParts(workerID, -1); err != nil {
						if allowSpill && errors.Is(err, ErrMemoryLimitExceeded) {
							if serr := spillAllStrWorkerParts(workerID, workerParts[workerID]); serr != nil {
								return serr
							}
						} else {
							return err
						}
					}
					if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
						okReserved := false
						if allowSpill {
							for attempt := 0; attempt < 4 && !okReserved; attempt++ {
								if serr := spillAllStrWorkerParts(workerID, workerParts[workerID]); serr != nil {
									return serr
								}
								if serr := spillIdleStrPeersAndDrop(workerID); serr != nil {
									return serr
								}
								if tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
									okReserved = true
									break
								}
								runtime.Gosched()
							}
						}
						if !okReserved {
							return ErrMemoryLimitExceeded
						}
					}
				}
				workerGroupBytes[workerID] = curB
			}
			return nil
		}

		resolveLocalGroup := func(r int) (int, error) {
			if keyNullable && ((keyCol0.Missing != nil && keyCol0.Missing[r]) || (keyCol0.Valid != nil && !keyCol0.Valid[r])) {
				gi, isNew := lg.findOrInsertNull()
				if isNew {
					if err := chargeLocalGroups(); err != nil {
						return -1, err
					}
				}
				return gi, nil
			}
			if keyIsDict {
				c := getKeyCode(r)
				if uint64(c) >= uKeyDict {
					gi, isNew := lg.findOrInsertNull()
					if isNew {
						if err := chargeLocalGroups(); err != nil {
							return -1, err
						}
					}
					return gi, nil
				}
				if useKeyCodeMap {
					sl := &keyCodeMap[c]
					if sl.gen == keyCodeGen {
						return int(sl.entry), nil
					}
					kb, ok := dictColBytesAt(keyCol0, c)
					if !ok {
						gi, isNew := lg.findOrInsertNull()
						if isNew {
							if err := chargeLocalGroups(); err != nil {
								return -1, err
							}
						}
						return gi, nil
					}
					h := xxh3.Hash(kb)
					gi, isNew, okIns := lg.findOrInsertBytes(kb, h)
					if !okIns {
						fallbackHit.Store(true)
						return -1, errUnnestEarlyStop
					}
					if isNew {
						if err := chargeLocalGroups(); err != nil {
							return -1, err
						}
					}
					sl.gen = keyCodeGen
					sl.entry = int32(gi)
					return gi, nil
				}
				kb, ok := dictColBytesAt(keyCol0, c)
				if !ok {
					gi, isNew := lg.findOrInsertNull()
					if isNew {
						if err := chargeLocalGroups(); err != nil {
							return -1, err
						}
					}
					return gi, nil
				}
				gi, isNew, okIns := lg.findOrInsertBytes(kb, xxh3.Hash(kb))
				if !okIns {
					fallbackHit.Store(true)
					return -1, errUnnestEarlyStop
				}
				if isNew {
					if err := chargeLocalGroups(); err != nil {
						return -1, err
					}
				}
				return gi, nil
			}
			s := keyCol0.Strings[r]
			kb := unsafe.Slice(unsafe.StringData(s), len(s))
			gi, isNew, okIns := lg.findOrInsertBytes(kb, xxh3.Hash(kb))
			if !okIns {
				fallbackHit.Store(true)
				return -1, errUnnestEarlyStop
			}
			if isNew {
				if err := chargeLocalGroups(); err != nil {
					return -1, err
				}
			}
			return gi, nil
		}

		var (
			lastPairLG      uint32
			lastPairValCode uint32
			hasLastPair     bool
		)

		processRow := func(r int) error {
			gi, gerr := resolveLocalGroup(r)
			if gerr != nil {
				return gerr
			}
			if singleCountStar {
				lg.aggs[gi].count++
			} else if numSib > 0 {
				oldAggStrCap := int64(cap(lg.aggStrArena))
				base := gi * numSib
				fits, uerr := updateTypedAggsRow(
					batch, p.siblingAggs, lockedSibKinds,
					lg.aggs[base:base+numSib], &lg.aggStrArena,
					r, sem, maxMem, &curMem, &peakMem,
				)
				if newCap := int64(cap(lg.aggStrArena)); newCap > oldAggStrCap {
					workerGroupAggStrCap[workerID] += newCap - oldAggStrCap
				}
				if uerr != nil {
					return uerr
				}
				if !fits {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
			}

			// COUNT(DISTINCT did) ignores NULL/missing values.
			if valNullable && ((vCol.Missing != nil && vCol.Missing[r]) || (vCol.Valid != nil && !vCol.Valid[r])) {
				return nil
			}

			lgU32 := uint32(gi)
			var hLo, hHi uint64
			if valIsDict {
				vc := getValCode(r)
				if uint64(vc) >= uValDict {
					return nil
				}
				vcU32 := uint32(vc)
				if hasLastPair && lgU32 == lastPairLG && vcU32 == lastPairValCode {
					return nil
				}
				lastPairLG = lgU32
				lastPairValCode = vcU32
				hasLastPair = true

				if usePairCache {
					pcIdx := (uint64(lgU32)*0x9e3779b97f4a7c15 ^ uint64(vcU32)*0xbf58476d1ce4e5b9) & strDistinctPairCacheMask
					pc := &pairCache[pcIdx]
					if pc.gen == pairCacheGen && pc.groupID == lgU32 && pc.valCode == vcU32 {
						return nil
					}
					pc.gen = pairCacheGen
					pc.groupID = lgU32
					pc.valCode = vcU32
				}

				if useValHashCache {
					vh := &valHash[vc]
					if vh.gen == valHashGen {
						hLo = vh.hLo
						hHi = vh.hHi
					} else {
						vb, ok := dictColBytesAt(vCol, vc)
						if !ok {
							return nil
						}
						h128 := xxh3.Hash128(vb)
						hLo = h128.Lo
						hHi = h128.Hi
						vh.gen = valHashGen
						vh.hLo = hLo
						vh.hHi = hHi
					}
				} else {
					vb, ok := dictColBytesAt(vCol, vc)
					if !ok {
						return nil
					}
					h128 := xxh3.Hash128(vb)
					hLo = h128.Lo
					hHi = h128.Hi
				}
			} else {
				h128 := xxh3.HashString128(vCol.Strings[r])
				hLo = h128.Lo
				hHi = h128.Hi
			}

			return appendPartRec(workerID, wp, strDistinctRec{
				groupID: lgU32,
				hLo:     hLo,
				hHi:     hHi,
			})
		}

		n := batch.Rows
		vis := batch.Visible
		if useSameColDictPushdown {
			switch filterMode {
			case dictFilterSingleExcl:
				excl := filterCode
				for r := 0; r < n; r++ {
					if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
						continue
					}
					c := getKeyCode(r)
					if c == excl || uint64(c) >= uKeyDict {
						continue
					}
					if err := processRow(r); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			case dictFilterSingleIncl:
				incl := filterCode
				for r := 0; r < n; r++ {
					if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
						continue
					}
					if getKeyCode(r) != incl {
						continue
					}
					if err := processRow(r); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			case dictFilterLUTMode:
				for r := 0; r < n; r++ {
					if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
						continue
					}
					c := getKeyCode(r)
					if uint64(c) >= uKeyDict || filterLUT[c] == 0 {
						continue
					}
					if err := processRow(r); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			case dictFilterAll:
				for r := 0; r < n; r++ {
					if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
						continue
					}
					if uint64(getKeyCode(r)) >= uKeyDict {
						continue
					}
					if err := processRow(r); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			}
		} else if batchHasFilter {
			for i, r := range matched {
				if err := processRow(r); err != nil {
					return err
				}
				if i&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		} else {
			for r := 0; r < n; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if err := processRow(r); err != nil {
					return err
				}
				if r&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		if fallbackHit.Load() && errors.Is(err, errUnnestEarlyStop) {
			if stats != nil {
				stats.RowsExamined = scanCount.Load()
			}
			return nil, false, nil
		}
		return nil, true, err
	}
	if fallbackHit.Load() {
		if stats != nil {
			stats.RowsExamined = scanCount.Load()
		}
		return nil, false, nil
	}

	// Count initialized workers and release all Phase-1 scratches & filter caches
	// before Phase 1.5 / Phase 2 so peak memory stays minimal.
	var initWorkers int64
	for w := 0; w < phase1Workers; w++ {
		if workerParts[w] != nil || workerGroups[w] != nil {
			initWorkers++
		}
		releaseWorkerScratch(w)
	}
	if preFilter != nil {
		preFilter.release()
	}
	for i := range workerPartLUTs {
		workerPartLUTs[i].release()
	}
	for i := range sameColCaches {
		sameColCaches[i].release()
	}
	for i := range workerLazyCaches {
		workerLazyCaches[i].release()
	}
	for i := range workerSelRows {
		if workerSelRows[i] != nil {
			releaseSelRowsSlab(workerSelRows[i])
			workerSelRows[i] = nil
		}
	}

	totalScanned := scanCount.Load()

	spillStore := spillStorePtr.Load()
	if spillStore != nil {
		flushAll := maxMem > 0 && curMem.Load() > maxMem/2
		for w := 0; w < phase1Workers; w++ {
			wp := workerParts[w]
			if wp == nil {
				continue
			}
			for pi := 0; pi < numParts; pi++ {
				if wp[pi].recCount > 0 && (flushAll || spillStore.HasSpilled(pi)) {
					if err := spillStrPart(w, &wp[pi], pi); err != nil {
						return nil, true, err
					}
				}
			}
		}
		if err := spillStore.SealForRead(); err != nil {
			return nil, true, err
		}
	}

	// =========================================================================
	// Phase 1.5: Merge Per-Worker localGroups -> globalGroups + Remap Tables
	// =========================================================================
	globalGroups := newBytesKeyTypedGroupTable(64, numSib)
	globalGroupsBytes := globalGroups.approxBytes()
	globalAggStrCap := int64(cap(globalGroups.aggStrArena))
	if !tryReserveAtomicMem(&curMem, &peakMem, globalGroupsBytes+globalAggStrCap, maxMem) {
		return nil, true, ErrMemoryLimitExceeded
	}
	defer func() {
		if globalGroupsBytes > 0 {
			curMem.Add(-globalGroupsBytes)
		}
		if globalAggStrCap > 0 {
			curMem.Add(-globalAggStrCap)
		}
	}()

	remap := make([][]uint32, phase1Workers)
	var remapBytes int64
	defer func() {
		if remapBytes > 0 {
			curMem.Add(-remapBytes)
		}
	}()

	for w := 0; w < phase1Workers; w++ {
		lg := workerGroups[w]
		if lg == nil || len(lg.keyHashes) == 0 {
			releaseWorkerGroup(w)
			continue
		}
		nLG := len(lg.keyHashes)
		rb := int64(nLG) * 4
		if !tryReserveAtomicMem(&curMem, &peakMem, rb, maxMem) {
			return nil, true, ErrMemoryLimitExceeded
		}
		remapW := make([]uint32, nLG)
		remap[w] = remapW
		remapBytes += rb

		for li := 0; li < nLG; li++ {
			kb, isNull := lg.keyBytes(li)
			var gi int
			var isNew bool
			if isNull {
				gi, isNew = globalGroups.findOrInsertNull()
			} else {
				var okIns bool
				gi, isNew, okIns = globalGroups.findOrInsertBytes(kb, lg.keyHashes[li])
				if !okIns {
					return nil, false, nil
				}
			}
			if isNew {
				curB := globalGroups.approxBytes()
				if curB > globalGroupsBytes {
					delta := curB - globalGroupsBytes
					if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
						return nil, true, ErrMemoryLimitExceeded
					}
					globalGroupsBytes = curB
				}
			}
			remapW[li] = uint32(gi)
			if singleCountStar {
				globalGroups.aggs[gi].count += lg.aggs[li].count
			} else if numSib > 0 {
				srcBase := li * numSib
				dstBase := gi * numSib
				for si, sp := range p.siblingAggs {
					oldCap := int64(cap(globalGroups.aggStrArena))
					fits, merr := mergeTypedAgg(
						&globalGroups.aggs[dstBase+si],
						&lg.aggs[srcBase+si],
						sp.op, lockedSibKinds[si],
						&globalGroups.aggStrArena, lg.aggStrArena,
						sem, maxMem, &curMem, &peakMem,
					)
					if newCap := int64(cap(globalGroups.aggStrArena)); newCap > oldCap {
						globalAggStrCap += newCap - oldCap
					}
					if merr != nil {
						return nil, true, merr
					}
					if !fits {
						return nil, false, nil
					}
				}
			}
		}
		releaseWorkerGroup(w)
	}

	numGlobalGroups := len(globalGroups.keyHashes)
	if numGlobalGroups == 0 {
		dictDistinctPartExecHits.Add(1)
		dictDistinctStrPartExecHits.Add(1)
		dictDistinctPartLastNumParts.Store(int64(numParts))
		dictDistinctPartLastInitWorkers.Store(initWorkers)
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}

	// =========================================================================
	// Phase 2: Lock-Free Parallel L2-Resident 128-bit Deduplication
	// =========================================================================
	nonEmptyParts := make([]int, 0, numParts)
	partRecCounts := make([]int, numParts)
	for pi := 0; pi < numParts; pi++ {
		recs := 0
		for w := 0; w < phase1Workers; w++ {
			if wp := workerParts[w]; wp != nil {
				recs += wp[pi].recCount
			}
		}
		if spillStore != nil {
			recs += int(spilledPartRecs[pi].Load())
		}
		if recs > 0 {
			nonEmptyParts = append(nonEmptyParts, pi)
			partRecCounts[pi] = recs
		}
	}
	if len(nonEmptyParts) > 1 {
		sort.Slice(nonEmptyParts, func(i, j int) bool {
			return partRecCounts[nonEmptyParts[i]] > partRecCounts[nonEmptyParts[j]]
		})
	}

	countsBytes := int64(numGlobalGroups) * 8
	if !tryReserveAtomicMem(&curMem, &peakMem, countsBytes, maxMem) {
		return nil, true, ErrMemoryLimitExceeded
	}
	globalDistinctCounts := make([]atomic.Int64, numGlobalGroups)
	defer curMem.Add(-countsBytes)

	if len(nonEmptyParts) > 0 {
		phase2Workers := workers
		if spillStore != nil && maxMem > 0 && (tinyBudget || curMem.Load() > maxMem/2) {
			phase2Workers = 1
		}
		if len(nonEmptyParts) < phase2Workers {
			phase2Workers = len(nonEmptyParts)
		}
		if phase2Workers < 1 {
			phase2Workers = 1
		}
		p2Budget := int64(0)
		if maxMem > 0 {
			rem := maxMem - curMem.Load()
			if rem > 0 {
				p2Budget = max(rem/int64(phase2Workers*2), 1)
			} else {
				p2Budget = 1
			}
		}

		var (
			nextPartIdx   atomic.Int64
			cancelPhase2  atomic.Bool
			phase2ErrOnce sync.Once
			phase2Err     error
		)
		setPhase2Err := func(e error) {
			if e != nil {
				phase2ErrOnce.Do(func() {
					phase2Err = e
					cancelPhase2.Store(true)
				})
			}
		}

		useLocalCounts := numGlobalGroups <= strDistinctLocalCountMaxGroups

		runP2 := func() {
			var setHeld int64
			set, serr := acquireStrDistinct128Set(256, p2Budget, maxMem, &curMem, &peakMem, &setHeld)
			if serr != nil {
				setPhase2Err(serr)
				return
			}
			defer func() {
				releaseStrDistinct128Set(set, &curMem, &setHeld)
			}()

			var (
				localCounts      []int64
				localCountsBytes int64
				workerLocal      bool
			)
			if useLocalCounts {
				wantLocalBytes := int64(numGlobalGroups) * 8
				if tryReserveAtomicMem(&curMem, &peakMem, wantLocalBytes, maxMem) {
					localCounts = make([]int64, numGlobalGroups)
					localCountsBytes = wantLocalBytes
					workerLocal = true
					defer func() {
						for gi, c := range localCounts {
							if c > 0 {
								globalDistinctCounts[gi].Add(c)
							}
						}
						curMem.Add(-localCountsBytes)
					}()
				}
			}

			for {
				if cancelPhase2.Load() {
					return
				}
				if err := ctx.Err(); err != nil {
					setPhase2Err(err)
					return
				}
				idx := int(nextPartIdx.Add(1) - 1)
				if idx >= len(nonEmptyParts) {
					return
				}
				pi := nonEmptyParts[idx]
				set.reset()

				for w := 0; w < phase1Workers; w++ {
					wp := workerParts[w]
					if wp == nil {
						continue
					}
					pb := &wp[pi]
					if pb.recCount == 0 {
						continue
					}
					remapW := remap[w]
					for _, ch := range pb.chunks {
						for i := range ch {
							rec := ch[i]
							gid := remapW[rec.groupID]
							inserted, ierr := set.insertCharged(gid, rec.hLo, rec.hHi, maxMem, &curMem, &peakMem, &setHeld)
							if ierr != nil {
								setPhase2Err(ierr)
								return
							}
							if inserted {
								if workerLocal {
									localCounts[gid]++
								} else {
									globalDistinctCounts[gid].Add(1)
								}
							}
						}
					}
					for i := range pb.buf {
						rec := pb.buf[i]
						gid := remapW[rec.groupID]
						inserted, ierr := set.insertCharged(gid, rec.hLo, rec.hHi, maxMem, &curMem, &peakMem, &setHeld)
						if ierr != nil {
							setPhase2Err(ierr)
							return
						}
						if inserted {
							if workerLocal {
								localCounts[gid]++
							} else {
								globalDistinctCounts[gid].Add(1)
							}
						}
					}
					pb.releaseAll(&curMem)
				}
				if spillStore != nil && spillStore.HasSpilled(pi) {
					var spillScratch []byte
					enteredFn := false
					readSpill := func() error {
						return spillStore.ForEachChunk(ctx, pi, &spillScratch, func(chunk []byte, recs int) error {
							enteredFn = true
							for off := 0; off+strDistinctRecBytes <= len(chunk); off += strDistinctRecBytes {
								wID := binary.LittleEndian.Uint32(chunk[off : off+4])
								localGID := binary.LittleEndian.Uint32(chunk[off+4 : off+8])
								hLo := binary.LittleEndian.Uint64(chunk[off+8 : off+16])
								hHi := binary.LittleEndian.Uint64(chunk[off+16 : off+24])
								gid := remap[wID][localGID]
								inserted, ierr := set.insertCharged(gid, hLo, hHi, maxMem, &curMem, &peakMem, &setHeld)
								if ierr != nil {
									return ierr
								}
								if inserted {
									if workerLocal {
										localCounts[gid]++
									} else {
										globalDistinctCounts[gid].Add(1)
									}
								}
							}
							return nil
						})
					}
					rerr := readSpill()
					if !enteredFn && set.count == 0 && errors.Is(rerr, ErrMemoryLimitExceeded) && setHeld > 0 {
						releaseStrDistinct128Set(set, &curMem, &setHeld)
						set = &strDistinct128Set{}
						rerr = readSpill()
					}
					if rerr != nil {
						setPhase2Err(rerr)
						return
					}
					spillStore.ReleasePartition(pi)
				}
			}
		}

		if phase2Workers == 1 {
			runP2()
		} else {
			var wg sync.WaitGroup
			wg.Add(phase2Workers)
			for pw := 0; pw < phase2Workers; pw++ {
				go func() {
					defer wg.Done()
					runP2()
				}()
			}
			wg.Wait()
		}
		if phase2Err != nil {
			return nil, true, phase2Err
		}
	}

	// =========================================================================
	// Phase 3: Materialize Surviving Tuples & Finalize (HAVING/ORDER BY/LIMIT)
	// =========================================================================
	emitGroups := numGlobalGroups
	if cp.plan.Limit > 0 && len(cp.orderBy) == 0 && cp.havingExpr == nil && !cp.plan.Distinct {
		off := cp.plan.Offset
		if off < 0 {
			off = 0
		}
		if off <= math.MaxInt-cp.plan.Limit {
			if keep := off + cp.plan.Limit; keep < emitGroups {
				emitGroups = keep
			}
		}
	}
	tupleCols := 1 + len(cp.groupAggs)
	exactIntSumStr := cp.opts.ExactIntSumString
	if cp.canStreamGroupRowsNoDistinct() {
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()
		for gi := 0; gi < emitGroups; gi++ {
			if gi&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, true, err
				}
			}
			tup := make([]Value, tupleCols)
			kb, isNull := globalGroups.keyBytes(gi)
			if isNull {
				tup[0] = NullValue()
			} else {
				tup[0] = StringBytesValue(bytes.Clone(kb))
			}
			if numSib > 0 {
				base := gi * numSib
				for si, sp := range p.siblingAggs {
					tup[1+sp.aggIdx] = finalizeTypedAggValue(
						&globalGroups.aggs[base+si],
						sp.op,
						lockedSibKinds[si],
						globalGroups.aggStrArena,
						sem,
						exactIntSumStr,
						false,
					)
				}
			}
			dc := Int64Value(globalDistinctCounts[gi].Load())
			for _, ai := range p.distinctAggIdxs {
				tup[1+ai] = dc
			}
			if cp.havingExpr != nil {
				ok, err := cp.havingExpr.EvalBool(tup, RowMeta{}, &scratch.RowArena, sem)
				scratch.RowArena.Reset()
				if err != nil {
					return nil, true, err
				}
				if !ok {
					continue
				}
			}
			if err := cp.emitSingleGroupRowToSink(tup, &scratch.RowArena); err != nil {
				return nil, true, err
			}
		}
		dictDistinctPartExecHits.Add(1)
		dictDistinctStrPartExecHits.Add(1)
		dictDistinctPartLastNumParts.Store(int64(numParts))
		dictDistinctPartLastInitWorkers.Store(initWorkers)
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = int64(numGlobalGroups)
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}
	estTupleBytes := int64(emitGroups) * (24 + int64(tupleCols)*int64(unsafe.Sizeof(Value{})))
	for gi := 0; gi < emitGroups; gi++ {
		if kb, isNull := globalGroups.keyBytes(gi); !isNull {
			estTupleBytes += int64(len(kb))
		}
	}
	if !tryReserveAtomicMem(&curMem, &peakMem, estTupleBytes, maxMem) {
		return nil, true, ErrMemoryLimitExceeded
	}
	defer curMem.Add(-estTupleBytes)

	tuples := make([][]Value, emitGroups)
	for gi := 0; gi < emitGroups; gi++ {
		tup := make([]Value, tupleCols)
		kb, isNull := globalGroups.keyBytes(gi)
		if isNull {
			tup[0] = NullValue()
		} else {
			tup[0] = StringBytesValue(bytes.Clone(kb))
		}
		if numSib > 0 {
			base := gi * numSib
			for si, sp := range p.siblingAggs {
				tup[1+sp.aggIdx] = finalizeTypedAggValue(
					&globalGroups.aggs[base+si],
					sp.op,
					lockedSibKinds[si],
					globalGroups.aggStrArena,
					sem,
					exactIntSumStr,
					false,
				)
			}
		}
		dc := Int64Value(globalDistinctCounts[gi].Load())
		for _, ai := range p.distinctAggIdxs {
			tup[1+ai] = dc
		}
		tuples[gi] = tup
	}

	dictDistinctPartExecHits.Add(1)
	dictDistinctStrPartExecHits.Add(1)
	dictDistinctPartLastNumParts.Store(int64(numParts))
	dictDistinctPartLastInitWorkers.Store(initWorkers)
	stats.RowsExamined = totalScanned
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = int64(numGlobalGroups)
	stats.MemoryBytesUsed = peakMem.Load()
	rows, err := cp.finalizeGroupedTuples(ctx, tuples, stats)
	return rows, true, err
}
