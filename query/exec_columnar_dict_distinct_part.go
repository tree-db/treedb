package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"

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
	dictDistinctMaxParts             = 128 // 128 L2-resident partitions (8 KiB L1d write streams/worker)
	dictDistinctMaxGroupsPerTbl      = 1 << 24
	dictDistinctNullKeyLen           = math.MaxUint32
	dictDistinctStrUnset             = math.MaxUint32
	dictDistinctPartCompactMin       = 8192
	dictDistinctPartCompactBytes     = 1 << 20
	maxPooledDictDistinctWorkerBytes = 8 << 20
	dictDistinctTopKMaxKeep          = 65536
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
var dictDistinctPartForceDisable atomic.Bool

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
	numParts = dictDistinctMaxParts
	if maxMem > 0 {
		budget := maxMem / 4
		for numParts > 16 && int64(workers)*int64(numParts)*512 > budget {
			numParts >>= 1
		}
		if int64(workers)*int64(numParts)*512 > budget {
			numParts = 16
			if int64(workers)*16*256 > budget {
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
	hasLastDictPart   bool
	lastDictPartGen   uint64
	lastDictPartID    uint64
	lastDictPartIdx   int
	lastDictLen       int
	selRows           []int
	lutScratch        []uint8
	lutScratch2       []uint8
	accounted         int64
}

var dictDistinctScratchPool sync.Pool // *dictDistinctBatchScratch

func acquireDictDistinctScratch(maxBudget int64) *dictDistinctBatchScratch {
	if maxBudget <= 0 || maxBudget >= 2<<20 {
		if p := dictDistinctScratchPool.Get(); p != nil {
			s := p.(*dictDistinctBatchScratch)
			if maxBudget <= 0 || s.approxBytes() <= maxBudget {
				s.activeCodes = s.activeCodes[:0]
				s.valNodes = s.valNodes[:0]
				s.activeAggs = s.activeAggs[:0]
				s.activeAggStrArena = s.activeAggStrArena[:0]
				s.nullActiveIdx = -1
				s.hasLastDictPart = false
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
	if s.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	s.activeCodes = s.activeCodes[:0]
	s.valNodes = s.valNodes[:0]
	s.activeAggs = s.activeAggs[:0]
	s.activeAggStrArena = s.activeAggStrArena[:0]
	s.selRows = s.selRows[:0]
	s.nullActiveIdx = -1
	s.hasLastDictPart = false
	s.accounted = 0
	dictDistinctScratchPool.Put(s)
}

func (s *dictDistinctBatchScratch) approxBytes() int64 {
	return int64(cap(s.codeMap))*8 +
		int64(cap(s.codeHash))*16 +
		int64(cap(s.activeCodes))*24 +
		int64(cap(s.valNodes))*16 +
		int64(cap(s.activeAggs))*40 +
		int64(cap(s.activeAggStrArena))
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
	allocCap := 64
	for allocCap < dictLen {
		allocCap <<= 1
	}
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

func (s *dictDistinctBatchScratch) ensureCodeHash(dictLen int, samePart bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if dictLen <= 0 {
		return false
	}
	if samePart && len(s.codeHash) == dictLen && s.codeHashGen != 0 {
		return true
	}
	if cap(s.codeHash) >= dictLen {
		s.codeHash = s.codeHash[:dictLen]
		s.codeHashGen++
		if s.codeHashGen == 0 {
			clear(s.codeHash[:cap(s.codeHash)])
			s.codeHashGen = 1
		}
		return true
	}
	allocCap := 64
	for allocCap < dictLen {
		allocCap <<= 1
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
	parts          [dictDistinctMaxParts]dictDistinctPartBuf
	cachedCapBytes int64
}

var dictDistinctWorkerPartsPool sync.Pool // *dictDistinctWorkerParts

func acquireDictDistinctWorkerParts(numParts int, perWorkerMemCap int64) *dictDistinctWorkerParts {
	if p := dictDistinctWorkerPartsPool.Get(); p != nil {
		wp := p.(*dictDistinctWorkerParts)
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
			if perWorkerMemCap > 0 && sum+pb.capBytes > perWorkerMemCap {
				pb.releaseAll(nil)
				continue
			}
			pb.accounted = pb.capBytes
			sum += pb.capBytes
		}
		for i := numParts; i < dictDistinctMaxParts; i++ {
			wp.parts[i].releaseAll(nil)
		}
		wp.cachedCapBytes = sum
		return wp
	}
	return &dictDistinctWorkerParts{}
}

func releaseDictDistinctWorkerParts(wp *dictDistinctWorkerParts, numParts int, curMem *atomic.Int64) {
	if wp == nil {
		return
	}
	var total int64
	for i := 0; i < numParts; i++ {
		pb := &wp.parts[i]
		if pb.accounted > 0 && curMem != nil {
			curMem.Add(-pb.accounted)
			pb.accounted = 0
		}
		pb.releaseOverflow(nil)
		if total+pb.capBytes > maxPooledDictDistinctWorkerBytes {
			pb.releaseAll(nil)
			continue
		}
		total += pb.capBytes
	}
	for i := numParts; i < dictDistinctMaxParts; i++ {
		wp.parts[i].releaseAll(nil)
	}
	wp.cachedCapBytes = total
	dictDistinctWorkerPartsPool.Put(wp)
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
	buckets        []uint32 // 0 = empty; (tag8<<24)|idx with tag8 = (h>>48)&0xFF (clamped 0->1)
	keys           []dictDistinctKeyMeta
	keyChunk       []uint32 // chunk index into zeroCopyChunks when zero-copy mode is active
	keyArena       []byte
	zeroCopyChunks [][]byte // immutable Phase-1 slabs alive for current partition/compaction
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

func (t *dictDistinctPhase2Table) keyBytesAt(gi int, km dictDistinctKeyMeta) []byte {
	return t.keyArena[km.off : km.off+km.length]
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
	if wantArena := min(wantEntries*24, 1<<20); cap(t.keyArena) < wantArena {
		t.keyArena = make([]byte, 0, wantArena)
	}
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
		tagHi := uint32((h>>48)&0xFF) << 24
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
	return bLen*4 + kCap*16 + int64(cap(t.keyChunk))*4 + kaCap + dcCap*8 + fvCap*8 + agCap*40 + int64(cap(t.aggStrArena))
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
	_ uint32,
	b []byte,
	_ uint32,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	return t.findOrInsert(b, h, maxMem, curMem, peakMem)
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
	tagHi := uint32((h>>48)&0xFF) << 24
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
			if km.hash == h && km.length == blen {
				if dictEvalBytesEqualSameLen(keyArena[km.off:km.off+blen], b) {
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
	tagHi := uint32((h>>48)&0xFF) << 24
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
		(len(t.zeroCopyChunks) > 0 && len(t.keyChunk) >= cap(t.keyChunk)) ||
		len(t.distinctCounts) >= cap(t.distinctCounts) ||
		len(t.firstVals) >= cap(t.firstVals) ||
		(t.numSib > 0 && len(t.aggs)+t.numSib > cap(t.aggs))

	if willGrow && maxMem > 0 && curMem != nil {
		var proj int64
		if len(t.zeroCopyChunks) > 0 {
			proj = t.projectedBytesAfterInsertZeroCopy()
		} else {
			proj = t.projectedBytesAfterInsert(0)
		}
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
	if len(t.zeroCopyChunks) > 0 {
		t.keyChunk = append(t.keyChunk, 0)
	}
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
			var kb []byte
			if !isNull {
				kb = compTbl.keyBytesAt(gi, km)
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
		var kb []byte
		if !isNull {
			kb = compTbl.keyBytesAt(gi, km)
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
		recSize := 16 + len(kb) + sibBytes + len(vals)*8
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
		fresh.appendSliceValsChunked(km.hash, kb, isNull, vals, specs, kinds, aggs, compTbl.aggStrArena, recSize, wantCap)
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
	if workers < 1 {
		workers = 1
	}

	numParts, partShift := chooseDictDistinctParts(workers, maxMem)
	pressureWatermark := (maxMem * 3) / 4
	tinyBudget := maxMem > 0 && maxMem < 1<<20

	type preFilterCache struct {
		valid       bool
		gen         uint64
		partID      uint64
		partIdx     int
		sameColDict bool
		dictLen     int
		filterMode  dictKeyFilterMode
		filterCode  int64
		filterHits  int
		sameColLUT  []uint8
		luts        [][]uint8
		order       []int
	}
	type workerFilterCache struct {
		valid      bool
		empty      bool
		gen        uint64
		partID     uint64
		partIdx    int
		dictLen    int
		filterMode dictKeyFilterMode
		filterCode int64
		filterHits int
		sameColLUT []uint8
		luts       [][]uint8
		order      []int
		selRows    []int
	}

	preFilterSpec := compilePairHashPreFilter(cp.columnarFields, fastFilter)
	var (
		preLutsScratch     [][][]uint8
		preOrderScratch    [][]int
		preFilterCaches    []preFilterCache
		workerFilterCaches []workerFilterCache
	)
	if preFilterSpec != nil {
		preLutsScratch = make([][][]uint8, workers)
		preOrderScratch = make([][]int, workers)
		preFilterCaches = make([]preFilterCache, workers)
	}
	if hasFastFilter {
		workerFilterCaches = make([]workerFilterCache, workers)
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

		workerParts      = make([]*dictDistinctWorkerParts, workers)
		workerScratches  = make([]*dictDistinctBatchScratch, workers)
		workerCompTbls   = make([]*dictDistinctPhase2Table, workers)
		workerCompSets   = make([]*pairFlatSet, workers)
		workerCompSetMem = make([]int64, workers)
	)
	numSib := len(p.siblingAggs)
	sem := cp.opts.NullSemantics
	minSlabCap, maxSlabCap := chooseDictSlabBounds(workers, numParts, maxMem)

	perWorkerPoolCap := int64(0)
	if maxMem > 0 {
		perWorkerPoolCap = max((maxMem*5)/(int64(workers)*8), 1)
	}
	for w := 0; w < workers; w++ {
		if tinyBudget {
			workerParts[w] = &dictDistinctWorkerParts{}
			continue
		}
		wp := acquireDictDistinctWorkerParts(numParts, perWorkerPoolCap)
		workerParts[w] = wp
		if wp.cachedCapBytes > 0 {
			if !tryReserveAtomicMem(&curMem, &peakMem, wp.cachedCapBytes, maxMem) {
				releaseDictDistinctWorkerParts(wp, numParts, nil)
				workerParts[w] = &dictDistinctWorkerParts{}
			}
		}
	}

	releaseComp := func(w int) {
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

	releaseScratch := func(w int) {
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
		for w := 0; w < workers; w++ {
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
			capBudget = max(maxMem/int64(workers*4), 1)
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
		workerCompTbls[w] = t
		workerCompSets[w] = acquireDictDistinctPairSet(capBudget, maxMem, &curMem, &peakMem, &workerCompSetMem[w])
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
				return err
			}
		}
		if skipPart >= 0 {
			if err := compactOne(skipPart); err != nil {
				releaseComp(w)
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
					return err
				}
				return nil
			}
			pb.accounted = curBytes
		}
		return nil
	}

	// Enable ZeroCopyGranules whenever PREWHERE is not active: per-worker part
	// caches preserve dict filter LUTs, dictPairCache, and codeHashCache across
	// all granules of the same part via (Generation, PartID, PartIdx).
	useZeroCopyGranules := preFilterSpec == nil
	scanOpts := collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		ZonePredicates:                zonePreds,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            wantPopulateDictHashes(true),
		ZeroCopyGranules:              useZeroCopyGranules,
	}
	if preFilterSpec != nil {
		scanOpts.PreFilterColumns = preFilterSpec.columns
		scanOpts.PreFilter = func(workerID int, preBatch *collections.ProjectedColumnBatch, keepGranules []bool) (bool, error) {
			if fallbackHit.Load() {
				return false, errUnnestEarlyStop
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if preBatch.Rows == 0 {
				clear(keepGranules)
				return false, nil
			}
			var lutsPtr *[][]uint8
			var orderPtr *[]int
			if workerID >= 0 && workerID < len(preLutsScratch) {
				lutsPtr = &preLutsScratch[workerID]
				orderPtr = &preOrderScratch[workerID]
				preFilterCaches[workerID].valid = false
			}
			anyMatch, fm, fc, fHits, scLUT, luts, order, ok := evalPairHashPreFilter(
				preBatch,
				preFilterSpec.preds,
				sameColDictFilter,
				keepGranules,
				lutsPtr,
				orderPtr,
				sem,
			)
			if !ok {
				fallbackHit.Store(true)
				return false, errUnnestEarlyStop
			}
			visCount := int64(preBatch.Rows)
			if preBatch.Visible != nil {
				visCount = 0
				for _, v := range preBatch.Visible {
					if v {
						visCount++
					}
				}
			}
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return false, ErrScanLimitExceeded
			}
			if anyMatch && workerID >= 0 && workerID < len(preFilterCaches) {
				if sameColDictFilter {
					col0 := &preBatch.Columns[0]
					dictLen := dictColumnLen(col0)
					if dictLen > 0 && len(scLUT) == dictLen {
						preFilterCaches[workerID] = preFilterCache{
							valid:       true,
							gen:         preBatch.Generation,
							partID:      preBatch.PartID,
							partIdx:     preBatch.PartIdx,
							sameColDict: true,
							dictLen:     dictLen,
							filterMode:  fm,
							filterCode:  fc,
							filterHits:  fHits,
							sameColLUT:  scLUT,
						}
					}
				} else {
					preFilterCaches[workerID] = preFilterCache{
						valid:       true,
						gen:         preBatch.Generation,
						partID:      preBatch.PartID,
						partIdx:     preBatch.PartIdx,
						sameColDict: false,
						luts:        luts,
						order:       order,
					}
				}
			}
			return anyMatch, nil
		}
	}

	// Phase 1: Parallel per-batch dict-code coalescing & hash-disjoint scatter.
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackHit.Load() {
			return errUnnestEarlyStop
		}
		if workerID < 0 || workerID >= workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if batch.Rows == 0 {
			return nil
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

		sc := workerScratches[workerID]
		useSameColDictPushdown := sameColDictFilter

		var (
			matched     []int
			lutScratch  []uint8
			lutScratch2 []uint8
			filterMode  dictKeyFilterMode
			filterLUT   []uint8
			filterCode  int64
			filterHits  int
		)

		keyCol0 := &batch.Columns[p.keySlots[0]]
		if useSameColDictPushdown {
			if ((keyCol0.Valid != nil || keyCol0.Missing != nil) && sem != NullSemanticsSQL) || !isDictStringColumn(keyCol0, batch.Rows) {
				fallbackHit.Store(true)
				return errUnnestEarlyStop
			}
		} else if hasFastFilter {
			var selRows []int
			if sc != nil {
				selRows = sc.selRows[:0]
			} else if workerFilterCaches != nil {
				selRows = workerFilterCaches[workerID].selRows[:0]
			}
			reusedFilterLUTs := false
			var activeLUTs [][]uint8
			var activeOrder []int
			if preFilterCaches != nil {
				pc := &preFilterCaches[workerID]
				if pc.valid && !pc.sameColDict &&
					pc.gen == batch.Generation && pc.partID == batch.PartID && pc.partIdx == batch.PartIdx &&
					len(pc.luts) == len(fastFilter) && len(pc.order) == len(fastFilter) {
					pc.valid = false
					if !validateDictFilterBatch(batch, fastFilter, sem) {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
					lensMatch := true
					for i := range fastFilter {
						if isDictPredKind(fastFilter[i].kind) {
							if len(pc.luts[i]) != dictColumnLen(&batch.Columns[fastFilter[i].slotIdx]) {
								lensMatch = false
								break
							}
						}
					}
					if lensMatch {
						activeLUTs = pc.luts
						activeOrder = pc.order
						reusedFilterLUTs = true
					}
				}
			}
			if !reusedFilterLUTs && workerFilterCaches != nil {
				fc := &workerFilterCaches[workerID]
				sameFilterPart := fc.valid &&
					(batch.Generation != 0 || batch.PartID != 0) &&
					fc.gen == batch.Generation && fc.partID == batch.PartID && fc.partIdx == batch.PartIdx
				if sameFilterPart {
					if !validateDictFilterBatch(batch, fastFilter, sem) {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
					if fc.empty {
						matched = selRows[:0]
						reusedFilterLUTs = true
					} else if len(fc.luts) == len(fastFilter) && len(fc.order) == len(fastFilter) {
						lensMatch := true
						for i := range fastFilter {
							if isDictPredKind(fastFilter[i].kind) {
								if len(fc.luts[i]) != dictColumnLen(&batch.Columns[fastFilter[i].slotIdx]) {
									lensMatch = false
									break
								}
							}
						}
						if lensMatch {
							activeLUTs = fc.luts
							activeOrder = fc.order
							reusedFilterLUTs = true
						}
					}
				}
			}
			if !reusedFilterLUTs {
				var lutsPtr *[][]uint8
				var orderPtr *[]int
				if workerFilterCaches != nil {
					lutsPtr = &workerFilterCaches[workerID].luts
					orderPtr = &workerFilterCaches[workerID].order
				}
				luts, order, _, impossible, ok := buildPairHashFilterLUTs(batch, fastFilter, lutsPtr, orderPtr, sem)
				if !ok {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				if workerFilterCaches != nil {
					fc := &workerFilterCaches[workerID]
					fc.valid = batch.Generation != 0 || batch.PartID != 0
					fc.empty = impossible
					fc.gen = batch.Generation
					fc.partID = batch.PartID
					fc.partIdx = batch.PartIdx
					fc.luts = luts
					fc.order = order
				}
				if !impossible {
					activeLUTs = luts
					activeOrder = order
				} else {
					matched = selRows[:0]
				}
			}
			if len(activeOrder) > 0 {
				matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, activeLUTs, activeOrder, selRows)
			}
			if sc != nil {
				sc.selRows = matched[:0]
			} else if workerFilterCaches != nil {
				workerFilterCaches[workerID].selRows = matched[:0]
			}
		}

		if preFilterSpec == nil {
			visCount := int64(batch.Rows)
			if batch.Visible != nil {
				visCount = 0
				for _, v := range batch.Visible {
					if v {
						visCount++
					}
				}
			}
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}
		if !useSameColDictPushdown && hasFastFilter && len(matched) == 0 {
			return nil
		}

		if useSameColDictPushdown {
			dictLen := dictColumnLen(keyCol0)
			if dictLen == 0 {
				return nil
			}
			reusedPreLUT := false
			if preFilterCaches != nil {
				pc := &preFilterCaches[workerID]
				if pc.valid && pc.sameColDict &&
					pc.gen == batch.Generation && pc.partID == batch.PartID && pc.partIdx == batch.PartIdx &&
					pc.dictLen == dictLen {
					filterHits = pc.filterHits
					filterMode = pc.filterMode
					filterCode = pc.filterCode
					filterLUT = pc.sameColLUT
					pc.valid = false
					reusedPreLUT = true
				}
			}
			if !reusedPreLUT && workerFilterCaches != nil {
				fc := &workerFilterCaches[workerID]
				if fc.valid &&
					(batch.Generation != 0 || batch.PartID != 0) &&
					fc.gen == batch.Generation && fc.partID == batch.PartID && fc.partIdx == batch.PartIdx &&
					fc.dictLen == dictLen {
					if fc.empty || fc.filterMode == dictFilterEmpty {
						return nil
					}
					filterHits = fc.filterHits
					filterMode = fc.filterMode
					filterCode = fc.filterCode
					filterLUT = fc.sameColLUT
					reusedPreLUT = true
				}
			}
			if !reusedPreLUT {
				if sc != nil {
					lutScratch = sc.lutScratch
					lutScratch2 = sc.lutScratch2
				}
				if cap(lutScratch) < dictLen {
					lutScratch = make([]uint8, dictLen)
				} else {
					lutScratch = lutScratch[:dictLen]
				}
				filterHits = buildDictPredLUT(keyCol0, &fastFilter[0], lutScratch)
				if sc != nil {
					sc.lutScratch = lutScratch
				}
				if filterHits == 0 {
					if workerFilterCaches != nil && (batch.Generation != 0 || batch.PartID != 0) {
						workerFilterCaches[workerID] = workerFilterCache{
							valid:      true,
							empty:      true,
							gen:        batch.Generation,
							partID:     batch.PartID,
							partIdx:    batch.PartIdx,
							dictLen:    dictLen,
							filterMode: dictFilterEmpty,
						}
					}
					return nil
				}
				for fi := 1; fi < len(fastFilter); fi++ {
					if cap(lutScratch2) < dictLen {
						lutScratch2 = make([]uint8, dictLen)
					} else {
						lutScratch2 = lutScratch2[:dictLen]
					}
					h2 := buildDictPredLUT(keyCol0, &fastFilter[fi], lutScratch2)
					if sc != nil {
						sc.lutScratch2 = lutScratch2
					}
					if h2 == 0 {
						if workerFilterCaches != nil && (batch.Generation != 0 || batch.PartID != 0) {
							workerFilterCaches[workerID] = workerFilterCache{
								valid:      true,
								empty:      true,
								gen:        batch.Generation,
								partID:     batch.PartID,
								partIdx:    batch.PartIdx,
								dictLen:    dictLen,
								filterMode: dictFilterEmpty,
							}
						}
						return nil
					}
					filterHits = 0
					for ci := 0; ci < dictLen; ci++ {
						if lutScratch[ci] != 0 && lutScratch2[ci] != 0 {
							filterHits++
						} else {
							lutScratch[ci] = 0
						}
					}
					if filterHits == 0 {
						if workerFilterCaches != nil && (batch.Generation != 0 || batch.PartID != 0) {
							workerFilterCaches[workerID] = workerFilterCache{
								valid:      true,
								empty:      true,
								gen:        batch.Generation,
								partID:     batch.PartID,
								partIdx:    batch.PartIdx,
								dictLen:    dictLen,
								filterMode: dictFilterEmpty,
							}
						}
						return nil
					}
				}
				filterLUT = lutScratch
				filterMode, filterCode = classifyDictFilterLUT(filterLUT, filterHits, dictLen)
				if filterMode == dictFilterEmpty {
					return nil
				}
				if workerFilterCaches != nil && (batch.Generation != 0 || batch.PartID != 0) {
					workerFilterCaches[workerID] = workerFilterCache{
						valid:      true,
						empty:      false,
						gen:        batch.Generation,
						partID:     batch.PartID,
						partIdx:    batch.PartIdx,
						dictLen:    dictLen,
						filterMode: filterMode,
						filterCode: filterCode,
						filterHits: filterHits,
						sameColLUT: filterLUT,
					}
				}
			}
		}

		if sc == nil {
			var scratchCap int64
			if maxMem > 0 {
				scratchCap = max(maxMem/int64(workers*2), 1)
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
				sc.selRows = matched[:0]
			}
			if maxMem <= 0 || maxMem >= 4<<20 {
				sc.dpc = acquireDictPairCache()
			}
			workerScratches[workerID] = sc
		}

		wp := workerParts[workerID]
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
			sc.activeCodes = sc.activeCodes[:0]
			sc.valNodes = sc.valNodes[:0]
			sc.activeAggs = sc.activeAggs[:0]
			sc.activeAggStrArena = sc.activeAggStrArena[:0]
			sc.nullActiveIdx = -1

			codeMap := sc.codeMap
			curGen := sc.codeMapGen
			activeCodes := sc.activeCodes
			valNodes := sc.valNodes
			dictCodes := keyCol0.DictCodes
			uDict := uint64(dictLen)
			n := batch.Rows
			if len(dictCodes) >= n && len(vs) >= n {
				dictCodes = dictCodes[:n]
				vs = vs[:n]
			}
			vis := batch.Visible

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
						for start := 0; start < n; start += 4096 {
							end := min(start+4096, n)
							for r := start; r < end; r++ {
								c := dictCodes[r]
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
						for start := 0; start < n; start += 4096 {
							end := min(start+4096, n)
							for r := start; r < end; r++ {
								c := dictCodes[r]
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
						for start := 0; start < n; start += 4096 {
							end := min(start+4096, n)
							for r := start; r < end; r++ {
								c := dictCodes[r]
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
						for start := 0; start < n; start += 4096 {
							end := min(start+4096, n)
							for r := start; r < end; r++ {
								c := dictCodes[r]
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
				} else if !useSameColDictPushdown && !hasFastFilter && !keyNullable && vis == nil {
					for start := 0; start < n; start += 4096 {
						end := min(start+4096, n)
						for r := start; r < end; r++ {
							recordCodeVal(dictCodes[r], vs[r])
						}
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				} else if useSameColDictPushdown {
					switch filterMode {
					case dictFilterSingleExcl:
						excl := filterCode
						for r := 0; r < n; r++ {
							if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
								continue
							}
							c := dictCodes[r]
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
						for r := 0; r < n; r++ {
							if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
								continue
							}
							c := dictCodes[r]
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
						for r := 0; r < n; r++ {
							if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
								continue
							}
							c := dictCodes[r]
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
						for r := 0; r < n; r++ {
							if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
								continue
							}
							c := dictCodes[r]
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
				} else if hasFastFilter {
					for i, r := range matched {
						if keyNullable && columnarRowIsNullOrMissing(keyCol0, r) {
							recordCodeVal(-1, vs[r])
						} else {
							recordCodeVal(dictCodes[r], vs[r])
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
						if keyNullable && columnarRowIsNullOrMissing(keyCol0, r) {
							recordCodeVal(-1, vs[r])
						} else {
							recordCodeVal(dictCodes[r], vs[r])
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
						c := dictCodes[r]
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
						for r := 0; r < n; r++ {
							if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
								continue
							}
							c := dictCodes[r]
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
						for r := 0; r < n; r++ {
							if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
								continue
							}
							if dictCodes[r] != incl {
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
							if uint64(dictCodes[r]) >= uDict {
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
						for r := 0; r < n; r++ {
							if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
								continue
							}
							c := dictCodes[r]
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
				} else if hasFastFilter {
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
			}

			sc.activeCodes = activeCodes
			sc.valNodes = valNodes
			if curB := sc.approxBytes(); curB > sc.accounted {
				if !tryReserveAtomicMem(&curMem, &peakMem, curB-sc.accounted, maxMem) {
					return ErrMemoryLimitExceeded
				}
				sc.accounted = curB
			}

			if len(activeCodes) == 0 {
				return nil
			}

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
			if !hasPreHashes && useZeroCopyGranules && batch.Granules == 1 && (batch.Generation != 0 || batch.PartID != 0) {
				if sc.ensureCodeHash(dictLen, sameDictPart, maxMem, &curMem, &peakMem) {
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
					isNullKey bool
				)
				if ac.code < 0 {
					isNullKey = true
					kh = bytesKeyNullHash
				} else {
					ci := int(ac.code)
					if hasFlat {
						kb = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
					} else if dictBytes != nil {
						kb = dictBytes[ci]
					} else {
						kb = stringAsReadOnlyBytes(dictStrs[ci])
					}
					if uint64(len(kb)) >= uint64(dictDistinctNullKeyLen) {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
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
				recSize := 16 + len(kb) + sibBytes + int(ac.valCount)*8
				partIdx := int(kh >> partShift)
				pb := &wp.parts[partIdx]
				if len(pb.buf)+recSize <= cap(pb.buf) {
					if numSib == 0 && !isNullKey {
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
				pb.appendCoalescedFast(kh, kb, isNullKey, ac, valNodes, p.siblingAggs, lockedSibKinds, aggs, sc.activeAggStrArena, recSize, wantCap)
				if err := chargePartGrowth(workerID, wp, partIdx, pb); err != nil {
					return err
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
					if uint64(len(kb)) >= uint64(dictDistinctNullKeyLen) {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
					if len(keyCol0.DictHashes) > 0 && len(keyCol0.DictCodes) == batch.Rows {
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
			dictCodes := keyCol0.DictCodes
			uDict := uint64(dictLen)
			for r := 0; r < batch.Rows; r++ {
				if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
					continue
				}
				c := dictCodes[r]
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
		} else if hasFastFilter {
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
		return nil, false, nil
	}

	totalScanned := scanCount.Load()
	if maxScan > 0 && totalScanned > maxScan {
		return nil, true, ErrScanLimitExceeded
	}

	// Free Phase-1 per-batch scratches & compactors before Phase 2 starts.
	for w := 0; w < workers; w++ {
		releaseScratch(w)
		releaseComp(w)
	}
	if !schemaReady.Load() {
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
		for w := 0; w < workers; w++ {
			if err := compactAllWorkerParts(w, workerParts[w], -1); err != nil {
				if fallbackHit.Load() || errors.Is(err, errUnnestEarlyStop) {
					return nil, false, nil
				}
				return nil, true, err
			}
		}
	}

	// Identify non-empty partitions and schedule largest-first to eliminate
	// hot-key tail stragglers in Phase 2.
	var (
		nonEmptyParts [dictDistinctMaxParts]int
		partRecCounts [dictDistinctMaxParts]int
		partValCounts [dictDistinctMaxParts]int
		partByteSizes [dictDistinctMaxParts]int
		nonEmptyCount int
	)
	for pi := 0; pi < numParts; pi++ {
		recs, vals, bytesSum := 0, 0, 0
		for w := 0; w < workers; w++ {
			pb := &workerParts[w].parts[pi]
			recs += pb.recCount
			vals += pb.valCount
			bytesSum += pb.totalBytes
		}
		if recs > 0 {
			nonEmptyParts[nonEmptyCount] = pi
			partRecCounts[pi] = recs
			partValCounts[pi] = vals
			partByteSizes[pi] = bytesSum
			nonEmptyCount++
		}
	}
	if nonEmptyCount == 0 {
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}
	// Insertion sort descending by partByteSizes (at most 256 partitions).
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

	// =========================================================================
	// Phase 2: Lock-Free Parallel L2-Resident Per-Partition Aggregation + Top-K
	// =========================================================================
	phase2Workers := workers
	if nonEmptyCount < phase2Workers {
		phase2Workers = nonEmptyCount
	}
	if phase2Workers < 1 {
		phase2Workers = 1
	}

	p2PoolBudget := int64(0)
	if maxMem > 0 {
		rem := maxMem - curMem.Load()
		if rem > 0 {
			p2PoolBudget = max(rem/int64(phase2Workers*2), 1)
		} else {
			p2PoolBudget = 1
		}
	}

	useTopK := false
	useUnorderedLimit := false
	keep := 0
	if cp.plan.Limit > 0 && !cp.plan.Distinct {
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
	var (
		nextIdx        atomic.Int64
		totalGroups    atomic.Int64
		cancelPhase2   atomic.Bool
		phase2Fallback atomic.Bool
		phase2ErrOnce  sync.Once
		phase2Err      error
		workerResults  = make([][][]Value, phase2Workers)
	)
	setPhase2Err := func(e error) {
		if e != nil {
			phase2ErrOnce.Do(func() {
				phase2Err = e
				cancelPhase2.Store(true)
			})
		}
	}

	runPhase2Worker := func(pw int) {
		var (
			tbl        *dictDistinctPhase2Table
			setHeld    int64
			set        = acquireDictDistinctPairSet(p2PoolBudget, maxMem, &curMem, &peakMem, &setHeld)
			tupScratch = make([]Value, tupleCols)
			keyScratch []Value
			rowArena   ByteArena
			heapItems  []dictEvalTopKItem
			outTuples  [][]Value
			seqCounter int
		)
		if useTopK {
			keyScratch = make([]Value, len(cp.orderBy))
			heapItems = make([]dictEvalTopKItem, 0, min(keep, 1024))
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

		for {
			if cancelPhase2.Load() {
				return
			}
			idx := int(nextIdx.Add(1) - 1)
			if idx >= nonEmptyCount {
				break
			}
			if err := ctx.Err(); err != nil {
				setPhase2Err(err)
				return
			}
			pi := nonEmptyParts[idx]
			recs := partRecCounts[pi]
			vals := partValCounts[pi]

			if tbl == nil {
				if tinyBudget {
					tbl = newDictDistinctPhase2Table(64, numSib)
				} else {
					tbl = acquireDictDistinctPhase2Table(64, numSib, p2PoolBudget)
				}
				initBytes := tbl.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
					if initBytes > 256 {
						releaseDictDistinctPhase2Table(tbl)
						tbl = newDictDistinctPhase2Table(64, numSib)
						initBytes = tbl.approxBytes()
						if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
							tbl = nil
							setPhase2Err(ErrMemoryLimitExceeded)
							return
						}
					} else {
						tbl = nil
						setPhase2Err(ErrMemoryLimitExceeded)
						return
					}
				}
				tbl.accounted = initBytes
			} else {
				tbl.reset()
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
				newKeyArenaCap := max(cap(tbl.keyArena), min(wantEntries*24, 1<<20))
				newDcCap := max(cap(tbl.distinctCounts), wantEntries)
				newFvCap := max(cap(tbl.firstVals), wantEntries)
				newAgCap := cap(tbl.aggs)
				if numSib > 0 {
					newAgCap = max(newAgCap, wantEntries*numSib)
				}
				projB := int64(newBucketsLen)*4 + int64(newKeysCap)*16 + int64(cap(tbl.keyChunk))*4 +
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

			// Stream every worker's chunked slabs for partition pi zero-copy into tbl.
			for w := 0; w < workers; w++ {
				pb := &workerParts[w].parts[pi]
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
						setPhase2Err(cerr)
						return
					}
					if !safe {
						phase2Fallback.Store(true)
						cancelPhase2.Store(true)
						return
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
						setPhase2Err(cerr)
						return
					}
					if !safe {
						phase2Fallback.Store(true)
						cancelPhase2.Store(true)
						return
					}
				}
			}

			// Harvest groups from this L2 partition immediately while hot in L2.
			nGroups := len(tbl.keys)
			totalGroups.Add(int64(nGroups))
			if useUnorderedLimit && len(outTuples) >= keep {
				clear(tbl.zeroCopyChunks)
				tbl.zeroCopyChunks = tbl.zeroCopyChunks[:0]
				for w := 0; w < workers; w++ {
					workerParts[w].parts[pi].releaseAll(&curMem)
				}
				continue
			}
			for gi := 0; gi < nGroups; gi++ {
				if gi&1023 == 0 {
					if err := ctx.Err(); err != nil {
						setPhase2Err(err)
						return
					}
					if cancelPhase2.Load() {
						return
					}
				}
				if topKFastKind != topKFastNone && len(heapItems) == keep {
					var cand int64
					if topKFastKind == topKFastDistinct {
						cand = tbl.distinctCounts[gi]
					} else {
						cand = tbl.aggs[gi*numSib+topKFastSibIdx].count
					}
					worst := heapItems[0].keys[0].I64
					if topKFastDesc {
						if cand < worst {
							continue
						}
					} else if cand > worst {
						continue
					}
				}
				tbl.fillTupleBorrowed(gi, p, lockedSibKinds, sem, cp.opts.ExactIntSumString, tupScratch)
				if cp.havingExpr != nil {
					ok, herr := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &rowArena, sem)
					if herr != nil {
						setPhase2Err(herr)
						return
					}
					rowArena.Reset()
					if !ok {
						continue
					}
				}

				if useTopK {
					for oi, ob := range cp.orderBy {
						v, oerr := ob.expr.Eval(tupScratch, RowMeta{}, &rowArena, sem)
						if oerr != nil {
							setPhase2Err(oerr)
							return
						}
						keyScratch[oi] = v
					}
					seqCounter++
					if len(heapItems) < keep {
						ownedKeys := cloneTupleOwned(keyScratch)
						ownedTup := cloneTupleOwned(tupScratch)
						rowArena.Reset()
						entryBytes := tupleOwnedApproxBytes(ownedKeys) + tupleOwnedApproxBytes(ownedTup)
						if !tryReserveAtomicMem(&curMem, &peakMem, entryBytes, maxMem) {
							setPhase2Err(ErrMemoryLimitExceeded)
							return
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
							if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
								setPhase2Err(ErrMemoryLimitExceeded)
								return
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
				if maxMem > 0 {
					entryBytes := tupleOwnedApproxBytes(ownedTup)
					if !tryReserveAtomicMem(&curMem, &peakMem, entryBytes, maxMem) {
						setPhase2Err(ErrMemoryLimitExceeded)
						return
					}
				}
				outTuples = append(outTuples, ownedTup)
			}

			// Release overflow Phase-1 slabs back to the pool; retain warm primary
			// slabs unless under memory pressure.
			clear(tbl.zeroCopyChunks)
			tbl.zeroCopyChunks = tbl.zeroCopyChunks[:0]
			underPressure := maxMem > 0 && curMem.Load() > pressureWatermark
			for w := 0; w < workers; w++ {
				pb := &workerParts[w].parts[pi]
				if underPressure {
					pb.releaseAll(&curMem)
				} else if len(pb.chunks) > 0 || cap(pb.buf) > dictSlabTier2Size {
					pb.releaseOverflow(&curMem)
				}
			}
		}

		if useTopK {
			res := make([][]Value, len(heapItems))
			for i := range heapItems {
				res[i] = heapItems[i].tuple
			}
			workerResults[pw] = res
		} else {
			workerResults[pw] = outTuples
		}
	}

	if phase2Workers == 1 {
		runPhase2Worker(0)
	} else {
		var wg sync.WaitGroup
		wg.Add(phase2Workers - 1)
		for pw := 1; pw < phase2Workers; pw++ {
			go func(id int) {
				defer wg.Done()
				runPhase2Worker(id)
			}(pw)
		}
		runPhase2Worker(0)
		wg.Wait()
	}

	if phase2Err != nil {
		return nil, true, phase2Err
	}
	if phase2Fallback.Load() {
		return nil, false, nil
	}

	totalOut := 0
	for pw := range workerResults {
		totalOut += len(workerResults[pw])
	}
	combined := make([][]Value, 0, totalOut)
	for pw := range workerResults {
		combined = append(combined, workerResults[pw]...)
	}

	stats.RowsExamined = totalScanned
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = totalGroups.Load()
	stats.MemoryBytesUsed = peakMem.Load()
	if len(combined) == 0 {
		return nil, true, nil
	}
	rows, err := cp.finalizeGroupedTuples(ctx, combined, stats)
	return rows, true, err
}
