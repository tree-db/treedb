package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
)

// ============================================================================
// 2-Phase L2-Partitioned Same-Column Dict-Eval GROUP BY (e.g. ClickBench Q28)
// ============================================================================
//
// For single-key dictionary-encoded GROUP BY queries whose aggregates all
// depend only on the group-key column or COUNT(*) — including transformed keys
// like `REGEXP_REPLACE(Referer, ...)` with `AVG(LENGTH(Referer))`, `COUNT(*)`,
// and `MIN(Referer)` — executing via per-worker arenaGroupTables duplicates
// the entire high-cardinality hash table W times across workers and pays heavy
// cross-worker merge, string-clone, and GC overhead.
//
// This lock-free 2-phase architecture eliminates that duplication:
//   - Phase 1 (parallel per-part scan):
//       1. Counts dictionary code frequencies in a tight sequential code loop
//          (with direct dict-LUT filtering when predicates only touch keySlot,
//          bypassing matched-row slice materialization).
//       2. For transformed keys (REGEXP_REPLACE), collapses active dict codes
//          in a pooled worker-private, pointer-free 4-byte-bucket local hash
//          table (`dictEvalLocalTable`), keeping MIN/MAX strings as zero-copy
//          dict code indices during the dictionary loop.
//       3. Scatters unique per-part output keys and compact partial aggregate
//          states into 64 hash-disjoint worker-private flat byte buffers
//          (`h >> 58`) — only 64 active write streams (4 KiB of L1d cache
//          lines, 0 GC pointers) — with in-place deduplication/compaction when
//          memory pressure approaches MaxMemoryBytes or buffers grow large.
//   - Phase 2 (parallel per-partition L2-resident aggregation):
//       1. Workers dynamically claim non-empty partitions 0..63 and stream all
//          workers' flat byte buffers sequentially into a pooled, pointer-free,
//          L2-resident 4-byte-bucket table (`dictEvalPhase2Table`) using
//          in-place overwrite for shorter MIN/MAX string replacements.
//       2. Evaluates HAVING and optional bounded Top-K (ORDER BY + LIMIT)
//          directly on borrowed values per partition so rejected groups allocate
//          zero bytes, then hands surviving owned tuples to finalizeGroupedTuples.

const (
	dictEvalDefaultParts     = 64                   // default L2-resident partitions for <= 32 workers (64 L1d write streams)
	dictEvalMaxParts         = 1024                 // upper partition cap for 256+ core hosts
	phase1ScatterMaxWorkers  = 48                   // cap Phase-1 scatter concurrency so p1Workers*numParts stays L3-resident while Phase 2 uses all cores
	maxPhase2PartTiers       = 11                   // power-of-2 pool tiers covering 1..1024 partitions
	dictEvalMaxGroupsPerTbl  = 1 << 24              // 24-bit group index in 4-byte packed bucket
	dictEvalStrUnset         = math.MaxUint32       // sentinel for NULL/unset string MIN/MAX
	dictEvalChunkPfxValid    = uint32(1 << 31)      // high bit in Phase-2 strChunk: m.pfx has been lazily loaded
	dictEvalLocalPfxValid    = int32(1 << 30)       // bit 30 in Phase-1 local strCodes: strPrefix has been lazily loaded
	dictEvalLocalCodeMask    = int32((1 << 30) - 1) // low 30 bits of Phase-1 local strCodes: dict code index
	dictEvalPartCompactMin   = 8192
	dictEvalPartCompactBytes = 1 << 20
	maxPooledDictEvalWorkerB = 8 << 20 // max retained primary-slab bytes per pooled workerParts
	dictEvalTopKMaxKeep      = 65536
)

// partTierIndex returns the power-of-2 pool tier index in [0, maxPhase2PartTiers)
// for a valid partition count in [1, 1024], or -1 otherwise.
func partTierIndex(numParts int) int {
	if numParts <= 0 || numParts > 1024 || numParts&(numParts-1) != 0 {
		return -1
	}
	return bits.TrailingZeros(uint(numParts))
}

// phase1ScatterWorkers caps Phase-1 scan/scatter concurrency on high-core hosts
// (e.g. 192 vCPU Graviton4) so the Phase-1 scatter matrix (p1Workers * numParts)
// stays L3/TLB-resident with larger zero-copy slabs and 4x smaller Phase-2
// fan-in, while Phase 2 still runs with up to min(workers, nonEmptyParts) cores.
func phase1ScatterWorkers(workers int) int {
	if workers < 1 {
		return 1
	}
	if workers > phase1ScatterMaxWorkers {
		return phase1ScatterMaxWorkers
	}
	return workers
}

// phase2TargetParts returns max(defaultParts, nextPow2(workers*2)) capped at
// maxParts, preserving defaultParts on <= 32-core hosts while providing >= 2
// partitions per Phase-2 core on 64–192+ core machines (e.g. 512 parts for
// 192 cores = 2.67 parts/core) without blowing out Phase-1 L1d/L3/TLB budgets.
func phase2TargetParts(workers, defaultParts, maxParts int) int {
	if workers < 1 {
		workers = 1
	}
	if workers >= maxParts/2 {
		return maxParts
	}
	target := workers * 2
	if target <= defaultParts {
		return defaultParts
	}
	return 1 << bits.Len(uint(target-1))
}

func chooseDictEvalParts(workers int, maxMem int64) (numParts int, partShift uint) {
	if workers < 1 {
		workers = 1
	}
	p1Workers := phase1ScatterWorkers(workers)
	numParts = phase2TargetParts(workers, dictEvalDefaultParts, dictEvalMaxParts)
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
// Shared Tiered Pooled Fixed-Size Byte Slabs (Zero Growth Memmove, 0 GC Scan)
// ============================================================================
//
// Partition staging buffers across dict-eval, dict-distinct, and global string
// COUNT(DISTINCT) append records into progressive fixed-size slabs
// (4 KiB -> 16 KiB -> 64 KiB) backed by sync.Pool of pointer-free byte arrays.
// When a slab fills up, it is sealed into a chunk list and a fresh pooled slab
// is attached — eliminating doubling reallocations and memmove copies.

const (
	dictSlabTier0Size = 4 << 10  // 4 KiB initial pooled slab
	dictSlabTier1Size = 16 << 10 // 16 KiB ramp-up pooled slab
	dictSlabTier2Size = 64 << 10 // 64 KiB steady-state pooled slab
)

const (
	dictSlabKindNone uint8 = 0 // unpooled (tight-budget small or oversized > 64 KiB)
	dictSlabKind4K   uint8 = 1
	dictSlabKind16K  uint8 = 2
	dictSlabKind64K  uint8 = 3
)

type dictPooledSlab struct {
	data []byte // len = used bytes, cap = allocated capacity
	recs int    // number of records stored in this slab
	kind uint8  // dictSlabKind*
	raw  any    // *[4096]byte | *[16384]byte | *[65536]byte (nil if unpooled)
}

var (
	dictSlabPool4K  = sync.Pool{New: func() any { return new([dictSlabTier0Size]byte) }}
	dictSlabPool16K = sync.Pool{New: func() any { return new([dictSlabTier1Size]byte) }}
	dictSlabPool64K = sync.Pool{New: func() any { return new([dictSlabTier2Size]byte) }}
)

func acquireDictSlab(wantCap int) (data []byte, kind uint8, raw any) {
	switch wantCap {
	case dictSlabTier0Size:
		p := dictSlabPool4K.Get().(*[dictSlabTier0Size]byte)
		return p[:0], dictSlabKind4K, p
	case dictSlabTier1Size:
		p := dictSlabPool16K.Get().(*[dictSlabTier1Size]byte)
		return p[:0], dictSlabKind16K, p
	case dictSlabTier2Size:
		p := dictSlabPool64K.Get().(*[dictSlabTier2Size]byte)
		return p[:0], dictSlabKind64K, p
	default:
		return make([]byte, 0, wantCap), dictSlabKindNone, nil
	}
}

func releaseDictSlab(kind uint8, raw any) {
	if raw == nil {
		return
	}
	switch kind {
	case dictSlabKind4K:
		dictSlabPool4K.Put(raw)
	case dictSlabKind16K:
		dictSlabPool16K.Put(raw)
	case dictSlabKind64K:
		dictSlabPool64K.Put(raw)
	}
}

// chooseDictSlabBounds returns (minSlabCap, maxSlabCap) for partition buffers
// given the worker count, partition count, and MaxMemoryBytes budget.
func chooseDictSlabBounds(workers, numParts int, maxMem int64) (minCap, maxCap int) {
	if maxMem <= 0 {
		return dictSlabTier0Size, dictSlabTier2Size
	}
	streams := int64(workers) * int64(numParts)
	if streams < 1 {
		streams = 1
	}
	if maxMem >= streams*dictSlabTier0Size*4 {
		return dictSlabTier0Size, dictSlabTier2Size
	}
	if maxMem >= streams*1024*2 {
		return 1024, dictSlabTier1Size
	}
	return 256, dictSlabTier0Size
}

// chooseNextDictSlabCap selects the next slab capacity for a partition buffer
// without ever doubling/copying prior bytes, while stepping down gracefully
// under tight MaxMemoryBytes headroom.
func chooseNextDictSlabCap(numSealed, curCap, recSize, minCap, maxCap int, maxMem, curMemVal int64) int {
	var want int
	switch {
	case curCap == 0 && numSealed == 0:
		want = minCap
	case curCap < dictSlabTier0Size:
		want = min(max(curCap*2, minCap), dictSlabTier0Size)
	case curCap < dictSlabTier1Size:
		want = dictSlabTier1Size
	default:
		want = dictSlabTier2Size
	}
	if want > maxCap {
		want = maxCap
	}
	if maxMem > 0 {
		avail := maxMem - curMemVal
		if avail <= 0 {
			want = recSize
		} else if int64(want) > avail {
			switch {
			case avail >= dictSlabTier1Size && maxCap >= dictSlabTier1Size:
				want = dictSlabTier1Size
			case avail >= dictSlabTier0Size && maxCap >= dictSlabTier0Size:
				want = dictSlabTier0Size
			default:
				want = max(recSize, min(int(avail), minCap))
			}
		}
	}
	if want < recSize {
		want = recSize
		if maxMem <= 0 || int64(dictSlabTier0Size) <= maxMem-curMemVal {
			if want <= dictSlabTier0Size {
				want = dictSlabTier0Size
			} else if want <= dictSlabTier1Size && (maxMem <= 0 || int64(dictSlabTier1Size) <= maxMem-curMemVal) {
				want = dictSlabTier1Size
			} else if want <= dictSlabTier2Size && (maxMem <= 0 || int64(dictSlabTier2Size) <= maxMem-curMemVal) {
				want = dictSlabTier2Size
			}
		}
	}
	return want
}

// copyShortNonOverlapping copies src into non-overlapping dst, inlining
// common 8..16 byte key copies to avoid runtime.memmove call overhead while
// staying small enough for the Go compiler to inline at call sites.
func copyShortNonOverlapping(dst, src []byte) int {
	n := len(src)
	if n >= 8 && n <= 16 {
		_ = dst[n-1]
		binary.LittleEndian.PutUint64(dst[0:8], binary.LittleEndian.Uint64(src[0:8]))
		binary.LittleEndian.PutUint64(dst[n-8:n], binary.LittleEndian.Uint64(src[n-8:n]))
		return n
	}
	return copy(dst, src)
}

type dictEvalScalarOp uint8

const (
	dictEvalScalarCount dictEvalScalarOp = iota // 1 int64 word: [count]
	dictEvalScalarSum                           // 3 int64 words: [count, sumLo, sumHi]
	dictEvalScalarAvg                           // 3 int64 words: [count, sumLo, sumHi]
	dictEvalScalarMin                           // 2 int64 words: [count, ext]
	dictEvalScalarMax                           // 2 int64 words: [count, ext]
)

type dictEvalScalarSpec struct {
	aggIdx  int
	op      dictEvalScalarOp
	wordOff int
	isStar  bool
}

type dictEvalStrExtSpec struct {
	aggIdx int
	strIdx int
	isMax  bool
}

type dictEvalLayoutFastKind uint8

const (
	dictEvalLayoutGeneric dictEvalLayoutFastKind = iota
	dictEvalLayoutCountOnly
	dictEvalLayoutSumAvgAndCount1Str
)

type dictEvalAggLayout struct {
	numAggs           int
	scalarStride      int
	numStrExt         int
	scalars           []dictEvalScalarSpec
	strExts           []dictEvalStrExtSpec
	sameKeyStrAggIdxs []int // for !isRegexp: MIN/MAX(keyCol) equals the group key itself
	fastKind          dictEvalLayoutFastKind
	fastSumOff        int  // word offset of [cnt, sumLo, sumHi] for dictEvalLayoutSumAvgAndCount1Str
	fastCntOff        int  // word offset of [cnt] for dictEvalLayoutSumAvgAndCount1Str
	fastStrIsMax      bool // isMax for strExts[0] in dictEvalLayoutSumAvgAndCount1Str
}

func buildDictEvalAggLayout(plan columnarDictEvalPlan) (dictEvalAggLayout, bool) {
	isDirectKey := plan.keyKind == dictEvalKeyField
	layout := dictEvalAggLayout{
		numAggs: len(plan.aggs),
		scalars: make([]dictEvalScalarSpec, 0, len(plan.aggs)),
		strExts: make([]dictEvalStrExtSpec, 0, 2),
	}
	wordOff := 0
	for ai, a := range plan.aggs {
		switch a.kind {
		case dictEvalAggCountStar:
			layout.scalars = append(layout.scalars, dictEvalScalarSpec{
				aggIdx:  ai,
				op:      dictEvalScalarCount,
				wordOff: wordOff,
				isStar:  true,
			})
			wordOff++
		case dictEvalAggSameDictField:
			switch a.op {
			case AggCount:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarCount,
					wordOff: wordOff,
				})
				wordOff++
			case AggMin:
				if isDirectKey {
					layout.sameKeyStrAggIdxs = append(layout.sameKeyStrAggIdxs, ai)
				} else {
					layout.strExts = append(layout.strExts, dictEvalStrExtSpec{
						aggIdx: ai,
						strIdx: len(layout.strExts),
						isMax:  false,
					})
				}
			case AggMax:
				if isDirectKey {
					layout.sameKeyStrAggIdxs = append(layout.sameKeyStrAggIdxs, ai)
				} else {
					layout.strExts = append(layout.strExts, dictEvalStrExtSpec{
						aggIdx: ai,
						strIdx: len(layout.strExts),
						isMax:  true,
					})
				}
			default:
				return dictEvalAggLayout{}, false
			}
		case dictEvalAggLength:
			switch a.op {
			case AggCount:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarCount,
					wordOff: wordOff,
				})
				wordOff++
			case AggSum:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarSum,
					wordOff: wordOff,
				})
				wordOff += 3
			case AggAvg:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarAvg,
					wordOff: wordOff,
				})
				wordOff += 3
			case AggMin:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarMin,
					wordOff: wordOff,
				})
				wordOff += 2
			case AggMax:
				layout.scalars = append(layout.scalars, dictEvalScalarSpec{
					aggIdx:  ai,
					op:      dictEvalScalarMax,
					wordOff: wordOff,
				})
				wordOff += 2
			default:
				return dictEvalAggLayout{}, false
			}
		default:
			return dictEvalAggLayout{}, false
		}
	}
	layout.scalarStride = wordOff
	layout.numStrExt = len(layout.strExts)
	if len(layout.scalars) == 1 && layout.scalars[0].op == dictEvalScalarCount && layout.numStrExt == 0 {
		layout.fastKind = dictEvalLayoutCountOnly
	} else if len(layout.scalars) == 2 && layout.scalarStride == 4 && layout.numStrExt == 1 {
		s0, s1 := layout.scalars[0], layout.scalars[1]
		if (s0.op == dictEvalScalarAvg || s0.op == dictEvalScalarSum) && s1.op == dictEvalScalarCount {
			layout.fastKind = dictEvalLayoutSumAvgAndCount1Str
			layout.fastSumOff = s0.wordOff
			layout.fastCntOff = s1.wordOff
			layout.fastStrIsMax = layout.strExts[0].isMax
		} else if s0.op == dictEvalScalarCount && (s1.op == dictEvalScalarAvg || s1.op == dictEvalScalarSum) {
			layout.fastKind = dictEvalLayoutSumAvgAndCount1Str
			layout.fastCntOff = s0.wordOff
			layout.fastSumOff = s1.wordOff
			layout.fastStrIsMax = layout.strExts[0].isMax
		}
	}
	return layout, true
}

func addDictEvalScalars(dst []int64, layout *dictEvalAggLayout, cnt, runeLen int64, isNew bool) {
	for _, s := range layout.scalars {
		off := s.wordOff
		switch s.op {
		case dictEvalScalarCount:
			if isNew {
				dst[off] = cnt
			} else {
				dst[off] += cnt
			}
		case dictEvalScalarSum, dictEvalScalarAvg:
			hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
			if isNew {
				dst[off] = cnt
				dst[off+1] = int64(lo)
				dst[off+2] = int64(hi)
			} else {
				dst[off] += cnt
				prev := uint64(dst[off+1])
				sumLo := prev + lo
				sumHi := dst[off+2] + int64(hi)
				if sumLo < prev {
					sumHi++
				}
				dst[off+1] = int64(sumLo)
				dst[off+2] = sumHi
			}
		case dictEvalScalarMin:
			if isNew || dst[off] == 0 || runeLen < dst[off+1] {
				dst[off+1] = runeLen
			}
			if isNew {
				dst[off] = cnt
			} else {
				dst[off] += cnt
			}
		case dictEvalScalarMax:
			if isNew || dst[off] == 0 || runeLen > dst[off+1] {
				dst[off+1] = runeLen
			}
			if isNew {
				dst[off] = cnt
			} else {
				dst[off] += cnt
			}
		}
	}
}

func mergeDictEvalScalars(dst, src []int64, layout *dictEvalAggLayout) {
	for _, s := range layout.scalars {
		off := s.wordOff
		sc := src[off]
		if sc == 0 {
			continue
		}
		switch s.op {
		case dictEvalScalarCount:
			dst[off] += sc
		case dictEvalScalarSum, dictEvalScalarAvg:
			dst[off] += sc
			prev := uint64(dst[off+1])
			sumLo := prev + uint64(src[off+1])
			sumHi := dst[off+2] + src[off+2]
			if sumLo < prev {
				sumHi++
			}
			dst[off+1] = int64(sumLo)
			dst[off+2] = sumHi
		case dictEvalScalarMin:
			if dst[off] == 0 || src[off+1] < dst[off+1] {
				dst[off+1] = src[off+1]
			}
			dst[off] += sc
		case dictEvalScalarMax:
			if dst[off] == 0 || src[off+1] > dst[off+1] {
				dst[off+1] = src[off+1]
			}
			dst[off] += sc
		}
	}
}

func mergeDictEvalScalarsBytes(dst []int64, srcBytes []byte, layout *dictEvalAggLayout) {
	for _, s := range layout.scalars {
		off := s.wordOff
		bo := off * 8
		sc := int64(binary.LittleEndian.Uint64(srcBytes[bo : bo+8]))
		if sc == 0 {
			continue
		}
		switch s.op {
		case dictEvalScalarCount:
			dst[off] += sc
		case dictEvalScalarSum, dictEvalScalarAvg:
			dst[off] += sc
			prev := uint64(dst[off+1])
			sLo := binary.LittleEndian.Uint64(srcBytes[bo+8 : bo+16])
			sHi := int64(binary.LittleEndian.Uint64(srcBytes[bo+16 : bo+24]))
			sumLo := prev + sLo
			sumHi := dst[off+2] + sHi
			if sumLo < prev {
				sumHi++
			}
			dst[off+1] = int64(sumLo)
			dst[off+2] = sumHi
		case dictEvalScalarMin:
			sv := int64(binary.LittleEndian.Uint64(srcBytes[bo+8 : bo+16]))
			if dst[off] == 0 || sv < dst[off+1] {
				dst[off+1] = sv
			}
			dst[off] += sc
		case dictEvalScalarMax:
			sv := int64(binary.LittleEndian.Uint64(srcBytes[bo+8 : bo+16]))
			if dst[off] == 0 || sv > dst[off+1] {
				dst[off+1] = sv
			}
			dst[off] += sc
		}
	}
}

func decodeDictEvalScalarsBytes(dst []int64, srcBytes []byte, stride int) {
	for i := 0; i < stride; i++ {
		dst[i] = int64(binary.LittleEndian.Uint64(srcBytes[i*8 : i*8+8]))
	}
}

func finalizeDictEvalScalar(words []int64, s dictEvalScalarSpec, semantics NullSemantics, exactIntSumString bool) Value {
	off := s.wordOff
	cnt := words[off]
	switch s.op {
	case dictEvalScalarCount:
		return Int64Value(cnt)
	case dictEvalScalarSum:
		if cnt == 0 {
			if semantics == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		lo := uint64(words[off+1])
		hi := words[off+2]
		loSigned := int64(lo)
		if (hi == 0 && loSigned >= 0) || (hi == -1 && loSigned < 0) {
			return Int64Value(loSigned)
		}
		sb := int128ToBigInt(lo, hi)
		if sb.IsInt64() {
			return Int64Value(sb.Int64())
		}
		if semantics != NullSemanticsMongo && sb.IsUint64() {
			return Uint64Value(sb.Uint64())
		}
		if exactIntSumString {
			return StringValue(sb.String())
		}
		f, _ := new(big.Float).SetInt(sb).Float64()
		return Float64Value(f)
	case dictEvalScalarAvg:
		if cnt == 0 {
			return NullValue()
		}
		lo := uint64(words[off+1])
		hi := words[off+2]
		loSigned := int64(lo)
		var sum float64
		if (hi == 0 && loSigned >= 0) || (hi == -1 && loSigned < 0) {
			sum = float64(loSigned)
		} else {
			sum, _ = new(big.Float).SetInt(int128ToBigInt(lo, hi)).Float64()
		}
		return Float64Value(sum / float64(cnt))
	case dictEvalScalarMin, dictEvalScalarMax:
		if cnt == 0 {
			return NullValue()
		}
		return Int64Value(words[off+1])
	default:
		return NullValue()
	}
}

func dictEvalBytesEqualSameLen(a, b []byte) bool {
	blen := len(b)
	if blen >= 8 {
		if binary.LittleEndian.Uint64(a[:8]) != binary.LittleEndian.Uint64(b[:8]) ||
			binary.LittleEndian.Uint64(a[blen-8:]) != binary.LittleEndian.Uint64(b[blen-8:]) {
			return false
		}
		if blen <= 16 {
			return true
		}
		if blen <= 24 {
			return binary.LittleEndian.Uint64(a[8:16]) == binary.LittleEndian.Uint64(b[8:16])
		}
		return bytes.Equal(a[8:blen-8], b[8:blen-8])
	}
	return fastBytesEqualSameLen(a, b)
}

// ============================================================================
// Phase-1 Local Per-Part Collapse Table (4-byte packed buckets, pooled)
// ============================================================================

type dictEvalLocalTable struct {
	buckets      []uint32 // 0 = empty; non-zero = (tag<<24) | idx
	keys         []sameDictKeyMeta
	keyArena     []byte
	scalars      []int64
	strCodes     []int32
	strPrefix    []uint64
	scalarStride int
	numStrExt    int
	limit        int
	accounted    int64
}

var dictEvalLocalTablePool sync.Pool // *dictEvalLocalTable

func acquireDictEvalLocalTable(initCap, scalarStride, numStrExt int, maxBudget int64) *dictEvalLocalTable {
	if p := dictEvalLocalTablePool.Get(); p != nil {
		t := p.(*dictEvalLocalTable)
		if maxBudget <= 0 || t.approxBytes() <= maxBudget {
			t.scalarStride = scalarStride
			t.numStrExt = numStrExt
			t.accounted = 0
			t.reset()
			return t
		}
		dictEvalLocalTablePool.Put(t)
	}
	return newDictEvalLocalTable(initCap, scalarStride, numStrExt, maxBudget)
}

func releaseDictEvalLocalTable(t *dictEvalLocalTable) {
	if t == nil || t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	t.keys = t.keys[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strCodes = t.strCodes[:0]
	t.strPrefix = t.strPrefix[:0]
	t.accounted = 0
	dictEvalLocalTablePool.Put(t)
}

func newDictEvalLocalTable(initCap, scalarStride, numStrExt int, maxBudget int64) *dictEvalLocalTable {
	c := 64
	for c < initCap {
		c <<= 1
	}
	if maxBudget > 0 {
		for c > 64 && int64(c)*4 > maxBudget/2 {
			c >>= 1
		}
	}
	limit := (c * 7) / 10
	t := &dictEvalLocalTable{
		buckets:      make([]uint32, c),
		scalarStride: scalarStride,
		numStrExt:    numStrExt,
		limit:        limit,
	}
	entryCap := limit
	if maxBudget > 0 {
		perEntry := int64(16 + scalarStride*8 + numStrExt*12 + 16)
		rem := maxBudget - int64(c)*4
		if rem <= 0 {
			entryCap = 0
		} else if maxE := int((rem / 2) / perEntry); maxE < entryCap {
			entryCap = maxE
		}
	}
	if entryCap > 0 {
		t.keys = make([]sameDictKeyMeta, 0, entryCap)
		t.keyArena = make([]byte, 0, min(entryCap*16, 256<<10))
		if scalarStride > 0 {
			t.scalars = make([]int64, 0, entryCap*scalarStride)
		}
		if numStrExt > 0 {
			t.strCodes = make([]int32, 0, entryCap*numStrExt)
			t.strPrefix = make([]uint64, 0, entryCap*numStrExt)
		}
	}
	return t
}

func (t *dictEvalLocalTable) approxBytes() int64 {
	return int64(len(t.buckets))*4 +
		int64(cap(t.keys))*16 +
		int64(cap(t.keyArena)) +
		int64(cap(t.scalars))*8 +
		int64(cap(t.strCodes))*4 +
		int64(cap(t.strPrefix))*8
}

func (t *dictEvalLocalTable) reset() {
	clear(t.buckets)
	t.keys = t.keys[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strCodes = t.strCodes[:0]
	t.strPrefix = t.strPrefix[:0]
}

func (t *dictEvalLocalTable) releaseMem(curMem *atomic.Int64) {
	if t == nil {
		return
	}
	if t.accounted > 0 && curMem != nil {
		curMem.Add(-t.accounted)
		t.accounted = 0
	}
}

func (t *dictEvalLocalTable) grow() {
	newCap := len(t.buckets) * 2
	newBuckets := make([]uint32, newCap)
	mask := uint64(newCap - 1)
	for i := range t.keys {
		h := t.keys[i].hash
		tagHi := uint32(h>>56) << 24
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

func (t *dictEvalLocalTable) projectedBytesAfterInsert(addLen int) int64 {
	bucketsLen := int64(len(t.buckets))
	if len(t.keys) >= t.limit {
		bucketsLen *= 2
	}
	keysCap := int64(cap(t.keys))
	if len(t.keys)+1 > cap(t.keys) {
		keysCap = max(keysCap*2, int64(len(t.keys)+1))
	}
	arenaCap := int64(cap(t.keyArena))
	needArena := int64(len(t.keyArena)) + int64(addLen)
	if needArena > arenaCap {
		arenaCap = max(arenaCap*2, needArena)
	}
	scCap := int64(cap(t.scalars))
	if t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars) {
		scCap = max(scCap*2, int64(len(t.scalars)+t.scalarStride))
	}
	codeCap := int64(cap(t.strCodes))
	pfxCap := int64(cap(t.strPrefix))
	if t.numStrExt > 0 {
		if len(t.strCodes)+t.numStrExt > cap(t.strCodes) {
			codeCap = max(codeCap*2, int64(len(t.strCodes)+t.numStrExt))
		}
		if len(t.strPrefix)+t.numStrExt > cap(t.strPrefix) {
			pfxCap = max(pfxCap*2, int64(len(t.strPrefix)+t.numStrExt))
		}
	}
	return bucketsLen*4 + keysCap*16 + arenaCap + scCap*8 + codeCap*4 + pfxCap*8
}

// findOrInsert returns (groupIdx, isNew, fits, err).
// Fast path (hit or in-capacity insert) stays small enough to inline and
// performs zero atomic ops and zero memory-projection overhead.
func (t *dictEvalLocalTable) findOrInsert(
	b []byte,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, bool, error) {
	tagHi := uint32(h>>56) << 24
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
					return idx, false, true, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	idx := len(keys)
	if idx < t.limit &&
		idx < cap(keys) &&
		len(keyArena)+len(b) <= cap(keyArena) &&
		(t.scalarStride == 0 || len(t.scalars)+t.scalarStride <= cap(t.scalars)) &&
		(t.numStrExt == 0 || (len(t.strCodes)+t.numStrExt <= cap(t.strCodes) && len(t.strPrefix)+t.numStrExt <= cap(t.strPrefix))) &&
		idx < dictEvalMaxGroupsPerTbl &&
		uint64(len(keyArena))+uint64(len(b)) <= math.MaxUint32 {
		buckets[pos] = tagHi | uint32(idx)
		off := uint32(len(keyArena))
		t.keyArena = append(keyArena, b...)
		t.keys = append(keys, sameDictKeyMeta{hash: h, off: off, length: blen})
		if t.scalarStride > 0 {
			t.scalars = t.scalars[:len(t.scalars)+t.scalarStride]
		}
		if t.numStrExt > 0 {
			t.strCodes = t.strCodes[:len(t.strCodes)+t.numStrExt]
			t.strPrefix = t.strPrefix[:len(t.strPrefix)+t.numStrExt]
		}
		return idx, true, true, nil
	}

	return t.insertSlow(b, h, tagHi, pos, maxMem, curMem, peakMem)
}

//go:noinline
func (t *dictEvalLocalTable) insertSlow(
	b []byte,
	h uint64,
	tagHi uint32,
	pos uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, bool, error) {
	keys := t.keys
	keyArena := t.keyArena
	blen := uint32(len(b))
	if len(keys) >= dictEvalMaxGroupsPerTbl || uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
		return -1, false, false, nil
	}

	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(keyArena)+len(b) > cap(keyArena) ||
		(t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars)) ||
		(t.numStrExt > 0 && (len(t.strCodes)+t.numStrExt > cap(t.strCodes) || len(t.strPrefix)+t.numStrExt > cap(t.strPrefix)))

	if willGrow && maxMem > 0 && curMem != nil {
		proj := t.projectedBytesAfterInsert(len(b))
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return -1, false, true, ErrMemoryLimitExceeded
		}
	}

	buckets := t.buckets
	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask := uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, b...)
	t.keys = append(t.keys, sameDictKeyMeta{hash: h, off: off, length: blen})
	if t.scalarStride > 0 {
		oldLen := len(t.scalars)
		need := oldLen + t.scalarStride
		if cap(t.scalars) >= need {
			t.scalars = t.scalars[:need]
		} else {
			newCap := max(cap(t.scalars)*2, need)
			grown := make([]int64, need, newCap)
			copy(grown, t.scalars)
			t.scalars = grown
		}
	}
	if t.numStrExt > 0 {
		oldLen := len(t.strCodes)
		need := oldLen + t.numStrExt
		if cap(t.strCodes) >= need {
			t.strCodes = t.strCodes[:need]
		} else {
			newCap := max(cap(t.strCodes)*2, need)
			grown := make([]int32, need, newCap)
			copy(grown, t.strCodes)
			t.strCodes = grown
		}
		if cap(t.strPrefix) >= need {
			t.strPrefix = t.strPrefix[:need]
		} else {
			newCap := max(cap(t.strPrefix)*2, need)
			grown := make([]uint64, need, newCap)
			copy(grown, t.strPrefix)
			t.strPrefix = grown
		}
	}

	if willGrow && curMem != nil {
		curBytes := t.approxBytes()
		if curBytes > t.accounted {
			if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				return -1, false, true, ErrMemoryLimitExceeded
			}
			t.accounted = curBytes
		}
	}
	return idx, true, true, nil
}

// ============================================================================
// Phase-1 Chunked Pooled Slab Partition Staging Buffers (Zero Growth Memmove)
// ============================================================================
//
// Record wire format in each dictEvalPartBuf slab (little-endian, packed):
//   [0..8)                           hash      uint64
//   [8..12)                          keyLen    uint32
//   [12 .. 12+stride*8)              scalars   [stride]int64
//   [12+stride*8 .. hdrSize)         strLens   [numStr]uint32 (dictEvalStrUnset=NULL)
//   [hdrSize .. hdrSize+keyLen)      keyBytes  []byte
//   [hdrSize+keyLen .. recEnd)       strBytes  concatenated non-unset strings

type dictEvalPartBuf struct {
	buf            []byte           // active write slab (len = used, cap = slab cap)
	curRecs        int              // records in active slab
	curKind        uint8            // pool tier of active slab
	curRaw         any              // pooled array pointer for active slab
	chunks         []dictPooledSlab // sealed completed slabs (never copied on growth)
	count          int              // total records across chunks + buf
	totalBytes     int              // total used bytes across chunks + buf
	capBytes       int64            // total allocated capacity across chunks + buf
	accounted      int64
	compactedCount int
	compactedBytes int
}

func (pb *dictEvalPartBuf) approxBytes() int64 {
	return pb.capBytes
}

func (pb *dictEvalPartBuf) projectedBytesAfterAppend(recSize, nextCap int) int64 {
	if len(pb.buf)+recSize <= cap(pb.buf) {
		return pb.capBytes
	}
	if len(pb.buf) == 0 && cap(pb.buf) > 0 {
		return pb.capBytes - int64(cap(pb.buf)) + int64(nextCap)
	}
	return pb.capBytes + int64(nextCap)
}

// sealAndAllocSlab seals the active slab (if non-empty) and attaches a fresh
// pooled slab of wantCap bytes with zero memmove of prior records.
//
//go:noinline
func (pb *dictEvalPartBuf) sealAndAllocSlab(wantCap int) {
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

func (pb *dictEvalPartBuf) releaseOverflow(curMem *atomic.Int64) {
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
	if freed > 0 {
		if pb.accounted > pb.capBytes {
			diff := pb.accounted - pb.capBytes
			if curMem != nil {
				curMem.Add(-diff)
			}
			pb.accounted = pb.capBytes
		}
	}
	pb.curRecs = 0
	pb.count = 0
	pb.totalBytes = 0
	pb.compactedCount = 0
	pb.compactedBytes = 0
}

func (pb *dictEvalPartBuf) releaseAll(curMem *atomic.Int64) {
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
	pb.count = 0
	pb.totalBytes = 0
	pb.capBytes = 0
	pb.accounted = 0
	pb.compactedCount = 0
	pb.compactedBytes = 0
}

func (pb *dictEvalPartBuf) shrinkToFit() {
	if pb.count == 0 || pb.totalBytes == 0 {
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

// appendRecord1StrInline writes a single-string-ext record directly into pb.buf
// when the caller has already verified len(pb.buf)+recSize <= cap(pb.buf).
func (pb *dictEvalPartBuf) appendRecord1StrInline(
	h uint64,
	keyBytes []byte,
	recScalars []int64,
	stride int,
	sb []byte,
	recSize int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]
	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
	off := 12
	switch stride {
	case 0:
	case 1:
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		off = 20
	case 4:
		_ = recScalars[3]
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		binary.LittleEndian.PutUint64(dst[20:28], uint64(recScalars[1]))
		binary.LittleEndian.PutUint64(dst[28:36], uint64(recScalars[2]))
		binary.LittleEndian.PutUint64(dst[36:44], uint64(recScalars[3]))
		off = 44
	default:
		for i := 0; i < stride; i++ {
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(recScalars[i]))
			off += 8
		}
	}
	if sb == nil {
		binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrUnset)
		off += 4
		copyShortNonOverlapping(dst[off:], keyBytes)
	} else {
		binary.LittleEndian.PutUint32(dst[off:off+4], uint32(len(sb)))
		off += 4
		off += copyShortNonOverlapping(dst[off:], keyBytes)
		if len(sb) > 0 {
			copy(dst[off:], sb)
		}
	}
	pb.curRecs++
	pb.count++
	pb.totalBytes += recSize
}

func (pb *dictEvalPartBuf) appendRecordFast(
	h uint64,
	keyBytes []byte,
	recScalars []int64,
	stride int,
	recStrs [][]byte,
	numStr int,
	recSize int,
	wantCap int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	if cap(pb.buf) < need {
		if wantCap < recSize {
			wantCap = recSize
		}
		pb.sealAndAllocSlab(wantCap)
		oldLen = 0
		need = recSize
	}
	pb.buf = pb.buf[:need]
	dst := pb.buf[oldLen:need]
	_ = dst[recSize-1]
	binary.LittleEndian.PutUint64(dst[0:8], h)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(len(keyBytes)))
	off := 12
	switch stride {
	case 0:
	case 1:
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		off = 20
	case 4:
		_ = recScalars[3]
		binary.LittleEndian.PutUint64(dst[12:20], uint64(recScalars[0]))
		binary.LittleEndian.PutUint64(dst[20:28], uint64(recScalars[1]))
		binary.LittleEndian.PutUint64(dst[28:36], uint64(recScalars[2]))
		binary.LittleEndian.PutUint64(dst[36:44], uint64(recScalars[3]))
		off = 44
	default:
		for i := 0; i < stride; i++ {
			binary.LittleEndian.PutUint64(dst[off:off+8], uint64(recScalars[i]))
			off += 8
		}
	}
	if numStr == 0 {
		copyShortNonOverlapping(dst[off:], keyBytes)
	} else if numStr == 1 {
		sb := recStrs[0]
		if sb == nil {
			binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrUnset)
			off += 4
			copyShortNonOverlapping(dst[off:], keyBytes)
		} else {
			binary.LittleEndian.PutUint32(dst[off:off+4], uint32(len(sb)))
			off += 4
			off += copyShortNonOverlapping(dst[off:], keyBytes)
			if len(sb) > 0 {
				copy(dst[off:], sb)
			}
		}
	} else {
		for si := 0; si < numStr; si++ {
			if recStrs[si] == nil {
				binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrUnset)
			} else {
				binary.LittleEndian.PutUint32(dst[off:off+4], uint32(len(recStrs[si])))
			}
			off += 4
		}
		off += copyShortNonOverlapping(dst[off:], keyBytes)
		for si := 0; si < numStr; si++ {
			if sb := recStrs[si]; len(sb) > 0 {
				off += copy(dst[off:], sb)
			}
		}
	}
	pb.curRecs++
	pb.count++
	pb.totalBytes += recSize
}

// compactInPlace deduplicates and aggregates duplicate keys inside pb using a
// worker-private dictEvalPhase2Table (reading existing chunks zero-copy), then
// serializes the compacted unique records into fresh pooled slabs and releases
// the old slabs so memory stays O(unique) under MaxMemoryBytes or many-part runs.
func (pb *dictEvalPartBuf) compactInPlace(
	layout *dictEvalAggLayout,
	compTbl *dictEvalPhase2Table,
	minSlabCap, maxSlabCap int,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if pb.count <= 1 || pb.count <= pb.compactedCount {
		pb.compactedCount = pb.count
		pb.compactedBytes = pb.totalBytes
		return nil
	}
	compTbl.reset()
	for i := range pb.chunks {
		ch := &pb.chunks[i]
		if ch.recs == 0 {
			continue
		}
		cIdx := uint32(len(compTbl.zeroCopyChunks))
		compTbl.zeroCopyChunks = append(compTbl.zeroCopyChunks, ch.data)
		if err := compTbl.consumeChunkZeroCopy(cIdx, ch.data, ch.recs, layout, maxMem, curMem, peakMem); err != nil {
			clear(compTbl.zeroCopyChunks)
			compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
			return err
		}
	}
	if pb.curRecs > 0 {
		cIdx := uint32(len(compTbl.zeroCopyChunks))
		compTbl.zeroCopyChunks = append(compTbl.zeroCopyChunks, pb.buf)
		if err := compTbl.consumeChunkZeroCopy(cIdx, pb.buf, pb.curRecs, layout, maxMem, curMem, peakMem); err != nil {
			clear(compTbl.zeroCopyChunks)
			compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
			return err
		}
	}

	// Preserve old slabs until compacted records are serialized (since compTbl
	// holds zero-copy slices into them), then release all old slabs cleanly.
	oldChunks := pb.chunks
	oldBuf := pb.buf
	oldCurKind := pb.curKind
	oldCurRaw := pb.curRaw
	oldAccounted := pb.accounted

	var fresh dictEvalPartBuf
	var freshReserved int64
	rollbackFresh := func() {
		clear(compTbl.zeroCopyChunks)
		compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]
		fresh.releaseAll(nil)
		if freshReserved > 0 && curMem != nil {
			curMem.Add(-freshReserved)
		}
	}
	stride := layout.scalarStride
	numStr := layout.numStrExt
	hdrSize := 12 + stride*8 + numStr*4

	var strScratchBuf [4][]byte
	var recStrs [][]byte
	if numStr <= len(strScratchBuf) {
		recStrs = strScratchBuf[:numStr]
	} else {
		recStrs = make([][]byte, numStr)
	}
	for gi := range compTbl.keys {
		km := compTbl.keys[gi]
		kb := compTbl.keyBytesAt(gi, km)
		recSize := hdrSize + len(kb)
		if numStr > 0 {
			base := gi * numStr
			for si := 0; si < numStr; si++ {
				m := compTbl.strMeta[base+si]
				if m.len == dictEvalStrUnset {
					recStrs[si] = nil
				} else if m.len == 0 {
					recStrs[si] = emptyNonNilBytes
				} else {
					recStrs[si] = compTbl.strBytesAt(base+si, m)
					recSize += int(m.len)
				}
			}
		}
		var sc []int64
		if stride > 0 {
			sc = compTbl.scalars[gi*stride : (gi+1)*stride]
		}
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
					return ErrMemoryLimitExceeded
				}
				freshReserved += int64(wantCap)
			}
		}
		fresh.appendRecordFast(km.hash, kb, sc, stride, recStrs, numStr, recSize, wantCap)
		if curMem != nil && fresh.capBytes != freshReserved {
			diff := fresh.capBytes - freshReserved
			if diff > 0 {
				if !tryReserveAtomicMem(curMem, peakMem, diff, maxMem) {
					rollbackFresh()
					return ErrMemoryLimitExceeded
				}
			} else {
				curMem.Add(diff)
			}
			freshReserved = fresh.capBytes
		}
	}
	clear(compTbl.zeroCopyChunks)
	compTbl.zeroCopyChunks = compTbl.zeroCopyChunks[:0]

	// Release old slabs now that compacted bytes are owned by fresh.
	for i := range oldChunks {
		releaseDictSlab(oldChunks[i].kind, oldChunks[i].raw)
		oldChunks[i] = dictPooledSlab{}
	}
	if oldCurRaw != nil {
		releaseDictSlab(oldCurKind, oldCurRaw)
	}
	_ = oldBuf

	fresh.compactedCount = fresh.count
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
	return nil
}

type dictEvalWorkerParts struct {
	parts          []dictEvalPartBuf
	cachedCapBytes int64
}

var (
	dictEvalWorkerPartsPool      sync.Pool // *dictEvalWorkerParts (64-part default tier)
	dictEvalWorkerPartsTierPools [maxPhase2PartTiers]sync.Pool
)

func dictEvalWorkerPartsPoolFor(numParts int) *sync.Pool {
	if numParts == dictEvalDefaultParts {
		return &dictEvalWorkerPartsPool
	}
	if tier := partTierIndex(numParts); tier >= 0 {
		return &dictEvalWorkerPartsTierPools[tier]
	}
	return nil
}

func newDictEvalWorkerParts(numParts int) *dictEvalWorkerParts {
	return &dictEvalWorkerParts{
		parts: make([]dictEvalPartBuf, numParts),
	}
}

func acquireDictEvalWorkerParts(numParts, maxWarmSlabCap int, perWorkerMemCap int64) *dictEvalWorkerParts {
	if pool := dictEvalWorkerPartsPoolFor(numParts); pool != nil {
		if p := pool.Get(); p != nil {
			wp := p.(*dictEvalWorkerParts)
			if len(wp.parts) < numParts {
				for i := range wp.parts {
					wp.parts[i].releaseAll(nil)
				}
				wp.parts = make([]dictEvalPartBuf, numParts)
			} else if len(wp.parts) > numParts {
				for i := numParts; i < len(wp.parts); i++ {
					wp.parts[i].releaseAll(nil)
				}
				wp.parts = wp.parts[:numParts]
			}
			var sum int64
			for i := 0; i < numParts; i++ {
				pb := &wp.parts[i]
				pb.buf = pb.buf[:0]
				pb.curRecs = 0
				pb.count = 0
				pb.totalBytes = 0
				pb.compactedCount = 0
				pb.compactedBytes = 0
				pb.capBytes = int64(cap(pb.buf))
				if cap(pb.buf) > maxWarmSlabCap || (perWorkerMemCap > 0 && sum+pb.capBytes > perWorkerMemCap) {
					pb.releaseAll(nil)
					continue
				}
				pb.accounted = pb.capBytes
				sum += pb.capBytes
			}
			wp.cachedCapBytes = sum
			return wp
		}
	}
	return newDictEvalWorkerParts(numParts)
}

func releaseDictEvalWorkerParts(wp *dictEvalWorkerParts, curMem *atomic.Int64) {
	if wp == nil {
		return
	}
	var total int64
	for i := range wp.parts {
		pb := &wp.parts[i]
		if pb.accounted > 0 {
			if curMem != nil {
				curMem.Add(-pb.accounted)
			}
			pb.accounted = 0
		}
		pb.releaseOverflow(nil)
		if total+pb.capBytes > maxPooledDictEvalWorkerB {
			pb.releaseAll(nil)
			continue
		}
		total += pb.capBytes
	}
	wp.cachedCapBytes = total
	if pool := dictEvalWorkerPartsPoolFor(len(wp.parts)); pool != nil {
		pool.Put(wp)
	}
}

// ============================================================================
// Phase-2 L2-Resident Partition Aggregation Table (4-byte buckets, pooled)
// ============================================================================

type dictEvalStrMeta struct {
	off uint32
	len uint32 // dictEvalStrUnset when unset/NULL
	pfx uint64 // bePrefix8 of winning string
}

type dictEvalPhase2Table struct {
	buckets        []uint32 // 0 = empty; (tag<<24)|idx with tag = (h>>46)&0xFF (clamped 0->1)
	keys           []sameDictKeyMeta
	keyChunk       []uint32 // chunk index into zeroCopyChunks when zero-copy mode is active
	keyArena       []byte
	scalars        []int64
	strMeta        []dictEvalStrMeta
	strChunk       []uint32 // chunk index into zeroCopyChunks for each strMeta slot
	strArena       []byte
	zeroCopyChunks [][]byte // immutable Phase-1 slabs alive for current partition/compaction
	scalarStride   int
	numStrExt      int
	limit          int
	accounted      int64
}

var dictEvalPhase2TablePool sync.Pool // *dictEvalPhase2Table

func acquireDictEvalPhase2Table(initCap, scalarStride, numStrExt int, maxBudget int64) *dictEvalPhase2Table {
	if p := dictEvalPhase2TablePool.Get(); p != nil {
		t := p.(*dictEvalPhase2Table)
		if maxBudget <= 0 || t.approxBytes() <= maxBudget {
			t.scalarStride = scalarStride
			t.numStrExt = numStrExt
			t.accounted = 0
			t.reset()
			return t
		}
		dictEvalPhase2TablePool.Put(t)
	}
	return newDictEvalPhase2Table(initCap, scalarStride, numStrExt)
}

func releaseDictEvalPhase2Table(t *dictEvalPhase2Table) {
	if t == nil || t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	clear(t.zeroCopyChunks)
	t.zeroCopyChunks = t.zeroCopyChunks[:0]
	t.keys = t.keys[:0]
	t.keyChunk = t.keyChunk[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strMeta = t.strMeta[:0]
	t.strChunk = t.strChunk[:0]
	t.strArena = t.strArena[:0]
	t.accounted = 0
	dictEvalPhase2TablePool.Put(t)
}

func newDictEvalPhase2Table(initCap, scalarStride, numStrExt int) *dictEvalPhase2Table {
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &dictEvalPhase2Table{
		buckets:      make([]uint32, c),
		scalarStride: scalarStride,
		numStrExt:    numStrExt,
		limit:        (c * 7) / 10,
	}
}

func (t *dictEvalPhase2Table) approxBytes() int64 {
	return int64(len(t.buckets))*4 +
		int64(cap(t.keys))*16 +
		int64(cap(t.keyChunk))*4 +
		int64(cap(t.keyArena)) +
		int64(cap(t.scalars))*8 +
		int64(cap(t.strMeta))*16 +
		int64(cap(t.strChunk))*4 +
		int64(cap(t.strArena))
}

func (t *dictEvalPhase2Table) reset() {
	clear(t.buckets)
	clear(t.zeroCopyChunks)
	t.zeroCopyChunks = t.zeroCopyChunks[:0]
	t.keys = t.keys[:0]
	t.keyChunk = t.keyChunk[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strMeta = t.strMeta[:0]
	t.strChunk = t.strChunk[:0]
	t.strArena = t.strArena[:0]
}

func (t *dictEvalPhase2Table) keyBytesAt(gi int, km sameDictKeyMeta) []byte {
	return t.keyArena[km.off : km.off+km.length]
}

func (t *dictEvalPhase2Table) strBytesAt(idx int, m dictEvalStrMeta) []byte {
	if len(t.zeroCopyChunks) > 0 {
		cIdx := t.strChunk[idx] &^ dictEvalChunkPfxValid
		return t.zeroCopyChunks[cIdx][m.off : m.off+m.len]
	}
	return t.strArena[m.off : m.off+m.len]
}

func (t *dictEvalPhase2Table) ensureEmptyCap(wantCap int) {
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

func (t *dictEvalPhase2Table) ensureEmptyEntryCap(wantEntries int) {
	if len(t.keys) != 0 || wantEntries <= 0 {
		return
	}
	if cap(t.keys) < wantEntries {
		t.keys = make([]sameDictKeyMeta, 0, wantEntries)
	}
	if wantArena := min(wantEntries*16, 1<<20); cap(t.keyArena) < wantArena {
		t.keyArena = make([]byte, 0, wantArena)
	}
	if t.scalarStride > 0 && cap(t.scalars) < wantEntries*t.scalarStride {
		t.scalars = make([]int64, 0, wantEntries*t.scalarStride)
	}
	if t.numStrExt > 0 {
		needStr := wantEntries * t.numStrExt
		if cap(t.strMeta) < needStr {
			t.strMeta = make([]dictEvalStrMeta, 0, needStr)
		}
		if cap(t.strChunk) < needStr {
			t.strChunk = make([]uint32, 0, needStr)
		}
	}
}

func (t *dictEvalPhase2Table) grow() {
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

func (t *dictEvalPhase2Table) projectedBytesAfterInsertZeroCopy(addKeyLen int) int64 {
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
	scCap := int64(cap(t.scalars))
	if t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars) {
		scCap = max(scCap*2, int64(len(t.scalars)+t.scalarStride))
	}
	smCap := int64(cap(t.strMeta))
	stcCap := int64(cap(t.strChunk))
	if t.numStrExt > 0 {
		if len(t.strMeta)+t.numStrExt > cap(t.strMeta) {
			smCap = max(smCap*2, int64(len(t.strMeta)+t.numStrExt))
		}
		if len(t.strChunk)+t.numStrExt > cap(t.strChunk) {
			stcCap = max(stcCap*2, int64(len(t.strChunk)+t.numStrExt))
		}
	}
	return bLen*4 + kCap*16 + int64(cap(t.keyChunk))*4 + kaCap + scCap*8 + smCap*16 + stcCap*4 + int64(cap(t.strArena))
}

func (t *dictEvalPhase2Table) findOrInsertZeroCopy(
	_ uint32,
	kb []byte,
	_ uint32,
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
	blen := uint32(len(kb))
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
				if dictEvalBytesEqualSameLen(keyArena[km.off:km.off+blen], kb) {
					return idx, false, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}

	idx := len(keys)
	if idx < t.limit &&
		idx < cap(keys) &&
		len(keyArena)+len(kb) <= cap(keyArena) &&
		(t.scalarStride == 0 || len(t.scalars)+t.scalarStride <= cap(t.scalars)) &&
		(t.numStrExt == 0 || (len(t.strMeta)+t.numStrExt <= cap(t.strMeta) && len(t.strChunk)+t.numStrExt <= cap(t.strChunk))) &&
		idx < dictEvalMaxGroupsPerTbl &&
		uint64(len(keyArena))+uint64(len(kb)) <= math.MaxUint32 {
		buckets[pos] = tagHi | uint32(idx)
		off := uint32(len(keyArena))
		t.keyArena = append(keyArena, kb...)
		t.keys = append(keys, sameDictKeyMeta{hash: h, off: off, length: blen})
		if t.scalarStride > 0 {
			t.scalars = t.scalars[:len(t.scalars)+t.scalarStride]
		}
		if t.numStrExt > 0 {
			oldLen := len(t.strMeta)
			need := oldLen + t.numStrExt
			t.strMeta = t.strMeta[:need]
			t.strChunk = t.strChunk[:need]
			for i := oldLen; i < need; i++ {
				t.strMeta[i].len = dictEvalStrUnset
			}
		}
		return idx, true, nil
	}

	return t.insertZeroCopySlow(kb, h, tagHi, pos, maxMem, curMem, peakMem)
}

//go:noinline
func (t *dictEvalPhase2Table) insertZeroCopySlow(
	kb []byte,
	h uint64,
	tagHi uint32,
	pos uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	keys := t.keys
	keyArena := t.keyArena
	blen := uint32(len(kb))
	if len(keys) >= dictEvalMaxGroupsPerTbl || uint64(len(keyArena))+uint64(len(kb)) > math.MaxUint32 {
		return -1, false, ErrMemoryLimitExceeded
	}
	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(keyArena)+len(kb) > cap(keyArena) ||
		(t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars)) ||
		(t.numStrExt > 0 && (len(t.strMeta)+t.numStrExt > cap(t.strMeta) || len(t.strChunk)+t.numStrExt > cap(t.strChunk)))

	if willGrow && maxMem > 0 && curMem != nil {
		proj := t.projectedBytesAfterInsertZeroCopy(len(kb))
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return -1, false, ErrMemoryLimitExceeded
		}
	}

	buckets := t.buckets
	if len(t.keys) >= t.limit {
		t.grow()
		buckets = t.buckets
		mask := uint64(len(buckets) - 1)
		pos = h & mask
		for buckets[pos] != 0 {
			pos = (pos + 1) & mask
		}
	}

	idx := len(t.keys)
	buckets[pos] = tagHi | uint32(idx)
	off := uint32(len(t.keyArena))
	t.keyArena = append(t.keyArena, kb...)
	t.keys = append(t.keys, sameDictKeyMeta{hash: h, off: off, length: blen})
	if t.scalarStride > 0 {
		oldLen := len(t.scalars)
		need := oldLen + t.scalarStride
		if cap(t.scalars) >= need {
			t.scalars = t.scalars[:need]
		} else {
			newCap := max(cap(t.scalars)*2, need)
			grown := make([]int64, need, newCap)
			copy(grown, t.scalars)
			t.scalars = grown
		}
	}
	if t.numStrExt > 0 {
		oldLen := len(t.strMeta)
		need := oldLen + t.numStrExt
		if cap(t.strMeta) >= need {
			t.strMeta = t.strMeta[:need]
		} else {
			newCap := max(cap(t.strMeta)*2, need)
			grown := make([]dictEvalStrMeta, need, newCap)
			copy(grown, t.strMeta)
			t.strMeta = grown
		}
		if cap(t.strChunk) >= need {
			t.strChunk = t.strChunk[:need]
		} else {
			newCap := max(cap(t.strChunk)*2, need)
			grown := make([]uint32, need, newCap)
			copy(grown, t.strChunk)
			t.strChunk = grown
		}
		for i := oldLen; i < need; i++ {
			t.strMeta[i].len = dictEvalStrUnset
		}
	}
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

func (t *dictEvalPhase2Table) updateStrExtZeroCopy(
	gi, si int,
	isMax bool,
	chunkIdx uint32,
	valOff uint32,
	val []byte,
) {
	slot := gi*t.numStrExt + si
	m := &t.strMeta[slot]
	if m.len == dictEvalStrUnset {
		// Lazy MIN/MAX: record chunk offset/length without dereferencing val's
		// payload bytes; prefix is loaded only if a second record hits this group.
		m.off = valOff
		m.len = uint32(len(val))
		t.strChunk[slot] = chunkIdx // dictEvalChunkPfxValid clear
		return
	}

	rawChunk := t.strChunk[slot]
	cIdx := rawChunk &^ dictEvalChunkPfxValid
	if (rawChunk & dictEvalChunkPfxValid) == 0 {
		m.pfx = bePrefix8(t.zeroCopyChunks[cIdx][m.off : m.off+m.len])
		t.strChunk[slot] = cIdx | dictEvalChunkPfxValid
	}
	pfx := bePrefix8(val)

	var better bool
	if !isMax {
		if pfx < m.pfx {
			better = true
		} else if pfx == m.pfx {
			better = compareBytesAfterPrefix8(val, t.zeroCopyChunks[cIdx][m.off:m.off+m.len]) < 0
		}
	} else {
		if pfx > m.pfx {
			better = true
		} else if pfx == m.pfx {
			better = compareBytesAfterPrefix8(val, t.zeroCopyChunks[cIdx][m.off:m.off+m.len]) > 0
		}
	}
	if better {
		m.off = valOff
		m.len = uint32(len(val))
		m.pfx = pfx
		t.strChunk[slot] = chunkIdx | dictEvalChunkPfxValid
	}
}

func (t *dictEvalPhase2Table) consumeChunkZeroCopy(
	chunkIdx uint32,
	buf []byte,
	count int,
	layout *dictEvalAggLayout,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	switch layout.fastKind {
	case dictEvalLayoutSumAvgAndCount1Str:
		// Specialized hot loop: stride==4 ([avg/sum(3), count(1)] in either order) + 1 string MIN/MAX.
		const (
			hdrSize = 12 + 4*8 + 4 // 48 bytes
		)
		sumOff := layout.fastSumOff
		cntOff := layout.fastCntOff
		sumByteOff := 12 + sumOff*8
		cntByteOff := 12 + cntOff*8
		isMax := layout.fastStrIsMax
		pos := 0
		for i := 0; i < count; i++ {
			rec := buf[pos:]
			h := binary.LittleEndian.Uint64(rec[0:8])
			kl := int(binary.LittleEndian.Uint32(rec[8:12]))
			sl := binary.LittleEndian.Uint32(rec[44:48])
			kStart := pos + hdrSize
			kb := buf[kStart : kStart+kl]
			sPos := kStart + kl

			gi, isNew, err := t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
			if err != nil {
				return err
			}
			base := gi * 4
			dst := t.scalars[base : base+4]
			_ = dst[3]
			if isNew {
				dst[0] = int64(binary.LittleEndian.Uint64(rec[12:20]))
				dst[1] = int64(binary.LittleEndian.Uint64(rec[20:28]))
				dst[2] = int64(binary.LittleEndian.Uint64(rec[28:36]))
				dst[3] = int64(binary.LittleEndian.Uint64(rec[36:44]))
			} else {
				sc := int64(binary.LittleEndian.Uint64(rec[sumByteOff : sumByteOff+8]))
				if sc != 0 {
					dst[sumOff] += sc
					prev := uint64(dst[sumOff+1])
					sLo := binary.LittleEndian.Uint64(rec[sumByteOff+8 : sumByteOff+16])
					sHi := int64(binary.LittleEndian.Uint64(rec[sumByteOff+16 : sumByteOff+24]))
					sumLo := prev + sLo
					sumHi := dst[sumOff+2] + sHi
					if sumLo < prev {
						sumHi++
					}
					dst[sumOff+1] = int64(sumLo)
					dst[sumOff+2] = sumHi
				}
				dst[cntOff] += int64(binary.LittleEndian.Uint64(rec[cntByteOff : cntByteOff+8]))
			}
			if sl != dictEvalStrUnset {
				if isNew {
					m := &t.strMeta[gi]
					m.off = uint32(sPos)
					m.len = sl
					t.strChunk[gi] = chunkIdx
				} else {
					sb := buf[sPos : sPos+int(sl)]
					t.updateStrExtZeroCopy(gi, 0, isMax, chunkIdx, uint32(sPos), sb)
				}
				sPos += int(sl)
			}
			pos = sPos
		}
		return nil

	case dictEvalLayoutCountOnly:
		const hdrSize = 20
		pos := 0
		for i := 0; i < count; i++ {
			rec := buf[pos:]
			h := binary.LittleEndian.Uint64(rec[0:8])
			kl := int(binary.LittleEndian.Uint32(rec[8:12]))
			sc := int64(binary.LittleEndian.Uint64(rec[12:20]))
			kStart := pos + hdrSize
			kb := buf[kStart : kStart+kl]
			gi, isNew, err := t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
			if err != nil {
				return err
			}
			if isNew {
				t.scalars[gi] = sc
			} else {
				t.scalars[gi] += sc
			}
			pos = kStart + kl
		}
		return nil
	}

	stride := layout.scalarStride
	numStr := layout.numStrExt
	scalarBytes := stride * 8
	strLenOff := 12 + scalarBytes
	hdrSize := strLenOff + numStr*4
	pos := 0
	for i := 0; i < count; i++ {
		h := binary.LittleEndian.Uint64(buf[pos : pos+8])
		kl := int(binary.LittleEndian.Uint32(buf[pos+8 : pos+12]))
		scSlice := buf[pos+12 : pos+strLenOff]
		slSlice := buf[pos+strLenOff : pos+hdrSize]
		kStart := pos + hdrSize
		kb := buf[kStart : kStart+kl]
		sPos := kStart + kl

		gi, isNew, err := t.findOrInsertZeroCopy(chunkIdx, kb, uint32(kStart), h, maxMem, curMem, peakMem)
		if err != nil {
			return err
		}
		if stride > 0 {
			dstSc := t.scalars[gi*stride : (gi+1)*stride]
			if isNew {
				decodeDictEvalScalarsBytes(dstSc, scSlice, stride)
			} else {
				mergeDictEvalScalarsBytes(dstSc, scSlice, layout)
			}
		}
		if numStr > 0 {
			for si, se := range layout.strExts {
				sl := binary.LittleEndian.Uint32(slSlice[si*4 : si*4+4])
				if sl == dictEvalStrUnset {
					continue
				}
				sb := buf[sPos : sPos+int(sl)]
				t.updateStrExtZeroCopy(gi, si, se.isMax, chunkIdx, uint32(sPos), sb)
				sPos += int(sl)
			}
		}
		pos = sPos
	}
	return nil
}

func (t *dictEvalPhase2Table) fillTupleBorrowed(
	gi int,
	layout *dictEvalAggLayout,
	semantics NullSemantics,
	exactIntSumString bool,
	dst []Value,
) {
	km := t.keys[gi]
	dst[0] = StringBytesValue(t.keyBytesAt(gi, km))
	if t.scalarStride > 0 {
		words := t.scalars[gi*t.scalarStride : (gi+1)*t.scalarStride]
		for _, s := range layout.scalars {
			dst[1+s.aggIdx] = finalizeDictEvalScalar(words, s, semantics, exactIntSumString)
		}
	}
	if t.numStrExt > 0 {
		base := gi * t.numStrExt
		for _, se := range layout.strExts {
			m := t.strMeta[base+se.strIdx]
			if m.len == dictEvalStrUnset {
				dst[1+se.aggIdx] = NullValue()
			} else {
				dst[1+se.aggIdx] = StringBytesValue(t.strBytesAt(base+se.strIdx, m))
			}
		}
	}
	for _, ai := range layout.sameKeyStrAggIdxs {
		dst[1+ai] = dst[0]
	}
}

func cloneTupleOwned(src []Value) []Value {
	out := make([]Value, len(src))
	for i, v := range src {
		out[i] = CloneValueOwned(v)
	}
	return out
}

func cloneTupleOwnedInto(dst, src []Value) {
	for i, v := range src {
		dst[i] = CloneValueOwned(v)
	}
}

type dictEvalTopKItem struct {
	seq   int
	keys  []Value
	tuple []Value
}

func tupleOwnedApproxBytes(tup []Value) int64 {
	b := int64(len(tup)) * valueElemSize
	for i := range tup {
		b += ValueApproxBytes(tup[i])
	}
	return b
}

// dictEvalPartForceDisable is an internal test-only switch used by A/B
// benchmarks and parity tests to compare the 2-phase partitioned executor
// against the legacy per-worker arenaGroupTable path.
var (
	dictEvalPartForceDisable    atomic.Bool
	dictEvalPartExecHits        atomic.Int64
	dictEvalPartLastNumParts    atomic.Int64
	dictEvalPartLastInitWorkers atomic.Int64
)

// tryExecColumnarDictEvalPartitioned executes same-column dictionary-eval
// GROUP BY queries (e.g., ClickBench Q28: REGEXP_REPLACE(Referer, ...) +
// AVG(LENGTH(Referer)) + COUNT(*) + MIN(Referer)) via lock-free 2-phase
// 64-way L2-partitioned parallel aggregation.
func (cp *CompiledPlan) tryExecColumnarDictEvalPartitioned(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if dictEvalPartForceDisable.Load() {
		return nil, false, nil
	}
	plan, ok := cp.compileColumnarDictEvalPlan()
	if !ok || !plan.sameColOnly {
		return nil, false, nil
	}
	for _, a := range plan.aggs {
		if a.kind == dictEvalAggLength && a.lenMode != dictEvalLenRunes {
			return nil, false, nil
		}
	}
	if plan.keyKind != dictEvalKeyRegexpReplace && plan.keyKind != dictEvalKeyField {
		return nil, false, nil
	}
	if plan.keySlot < 0 || plan.keySlot >= len(cp.columnarFields) {
		return nil, false, nil
	}
	layout, ok := buildDictEvalAggLayout(plan)
	if !ok {
		return nil, false, nil
	}

	var (
		fastFilter            []columnarFastPred
		hasFastFilter         bool
		sameColDictFilterOnly bool
		zonePreds             []collections.ColumnZonePredicate
	)
	if cp.filterExpr != nil {
		fastFilter, hasFastFilter = compileColumnarFastFilter(cp.filterExpr)
		if !hasFastFilter {
			return nil, false, nil
		}
		zonePreds = cp.extractColumnarZonePredicates()
		sameColDictFilterOnly = len(fastFilter) > 0
		for i := range fastFilter {
			if !isDictPredKind(fastFilter[i].kind) || fastFilter[i].slotIdx != plan.keySlot {
				sameColDictFilterOnly = false
				break
			}
		}
	}

	if workers < 1 {
		workers = 1
	}
	phase1Workers := phase1ScatterWorkers(workers)

	numParts, partShift := chooseDictEvalParts(workers, maxMem)
	isRegexp := plan.keyKind == dictEvalKeyRegexpReplace
	var fastCapture *anchoredPrefixCaptureRegexp
	if isRegexp && plan.keyExpr != nil {
		fastCapture = plan.keyExpr.fastAnchoredCapture
	}
	isFastCapture := fastCapture != nil
	stride := layout.scalarStride
	numStr := layout.numStrExt
	hdrSize := 12 + stride*8 + numStr*4

	// Memory pressure watermark: only run compaction/shrinking when memory
	// approaches maxMem (75% watermark) or under tiny budgets (< 1 MiB), so
	// steady-state pooled slabs stay warm with zero growth memmove.
	pressureWatermark := (maxMem * 3) / 4
	tinyBudget := maxMem > 0 && maxMem < 1<<20
	minSlabCap, maxSlabCap := chooseDictSlabBounds(phase1Workers, numParts, maxMem)

	var (
		scanCount                 atomic.Int64
		curMem                    atomic.Int64
		peakMem                   atomic.Int64
		totalNullRows             atomic.Int64
		fallbackNeeded            atomic.Bool
		workerParts               = make([]*dictEvalWorkerParts, phase1Workers)
		workerCompTbls            = make([]*dictEvalPhase2Table, phase1Workers)
		workerLocals              = make([]*dictEvalLocalTable, phase1Workers)
		workerCodeCounts          = make([][]int64, phase1Workers)
		workerCodeCountsDirtyLen  = make([]int, phase1Workers)
		workerCodeCountsZeroedCap = make([]int, phase1Workers)
		workerActiveCodes         = make([][]uint32, phase1Workers)
		workerSelRows             = make([][]int, phase1Workers)
		workerPartLUTs            = make([]columnarPartLUTCache, phase1Workers)
		workerRowArenas           = make([]ByteArena, phase1Workers)
	)

	maxWarmSlabCap := dictSlabTier2Size
	if minSlabCap < dictSlabTier0Size {
		maxWarmSlabCap = minSlabCap
	}
	perWorkerPoolCap := int64(0)
	if maxMem > 0 {
		perWorkerPoolCap = max(maxMem/(int64(phase1Workers)*2), 1)
	}
	for w := 0; w < phase1Workers; w++ {
		workerPartLUTs[w].setMemoryBudget(&curMem, maxMem)
	}
	getWorkerParts := func(workerID int) *dictEvalWorkerParts {
		if wp := workerParts[workerID]; wp != nil {
			return wp
		}
		var wp *dictEvalWorkerParts
		if tinyBudget {
			wp = newDictEvalWorkerParts(numParts)
		} else {
			wp = acquireDictEvalWorkerParts(numParts, maxWarmSlabCap, perWorkerPoolCap)
			if wp.cachedCapBytes > 0 {
				if !tryReserveAtomicMem(&curMem, &peakMem, wp.cachedCapBytes, maxMem) {
					releaseDictEvalWorkerParts(wp, nil)
					wp = newDictEvalWorkerParts(numParts)
				}
			}
		}
		workerParts[workerID] = wp
		return wp
	}
	defer func() {
		for w := range workerLocals {
			if workerLocals[w] != nil {
				workerLocals[w].releaseMem(&curMem)
				releaseDictEvalLocalTable(workerLocals[w])
				workerLocals[w] = nil
			}
		}
		for w := range workerCompTbls {
			if t := workerCompTbls[w]; t != nil {
				if t.accounted > 0 {
					curMem.Add(-t.accounted)
					t.accounted = 0
				}
				releaseDictEvalPhase2Table(t)
				workerCompTbls[w] = nil
			}
		}
		for w := range workerCodeCounts {
			if workerCodeCounts[w] != nil {
				releaseInt64Slab(workerCodeCounts[w])
				workerCodeCounts[w] = nil
			}
		}
		for w := range workerPartLUTs {
			workerPartLUTs[w].release()
		}
		for w := range workerParts {
			if wp := workerParts[w]; wp != nil {
				releaseDictEvalWorkerParts(wp, &curMem)
				workerParts[w] = nil
			}
		}
		for w := range workerRowArenas {
			workerRowArenas[w].Release()
		}
	}()

	getCompTbl := func(workerID int) (*dictEvalPhase2Table, error) {
		if t := workerCompTbls[workerID]; t != nil {
			return t, nil
		}
		var capBudget int64
		if maxMem > 0 {
			capBudget = max(maxMem/int64(phase1Workers*4), 1)
		}
		t := acquireDictEvalPhase2Table(64, stride, numStr, capBudget)
		initBytes := t.approxBytes()
		if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
			if initBytes > 256 {
				releaseDictEvalPhase2Table(t)
				t = newDictEvalPhase2Table(64, stride, numStr)
				initBytes = t.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
					return nil, ErrMemoryLimitExceeded
				}
			} else {
				return nil, ErrMemoryLimitExceeded
			}
		}
		t.accounted = initBytes
		workerCompTbls[workerID] = t
		return t, nil
	}

	releaseCompTbl := func(workerID int) {
		if t := workerCompTbls[workerID]; t != nil {
			if t.accounted > 0 {
				curMem.Add(-t.accounted)
				t.accounted = 0
			}
			releaseDictEvalPhase2Table(t)
			workerCompTbls[workerID] = nil
		}
	}

	compactAllWorkerParts := func(workerID int, wp *dictEvalWorkerParts, skipPart int) error {
		compTbl, err := getCompTbl(workerID)
		if err != nil {
			// Cannot allocate compactor: still shrink any over-provisioned tail slabs.
			for pi := range wp.parts {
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
		for pi := range wp.parts {
			if pi == skipPart {
				continue
			}
			opb := &wp.parts[pi]
			if opb.count > opb.compactedCount {
				_ = opb.compactInPlace(&layout, compTbl, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
			}
			opb.shrinkToFit()
			nb := opb.approxBytes()
			if nb < opb.accounted {
				curMem.Add(nb - opb.accounted)
				opb.accounted = nb
			} else if nb > opb.accounted {
				if !tryReserveAtomicMem(&curMem, &peakMem, nb-opb.accounted, maxMem) {
					releaseCompTbl(workerID)
					return ErrMemoryLimitExceeded
				}
				opb.accounted = nb
			}
		}
		if skipPart >= 0 {
			opb := &wp.parts[skipPart]
			if opb.count > opb.compactedCount {
				_ = opb.compactInPlace(&layout, compTbl, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
			}
			opb.shrinkToFit()
			nb := opb.approxBytes()
			if nb < opb.accounted {
				curMem.Add(nb - opb.accounted)
				opb.accounted = nb
			} else if nb > opb.accounted {
				if !tryReserveAtomicMem(&curMem, &peakMem, nb-opb.accounted, maxMem) {
					releaseCompTbl(workerID)
					return ErrMemoryLimitExceeded
				}
				opb.accounted = nb
			}
		}
		releaseCompTbl(workerID)
		return nil
	}

	scatterRecord := func(
		workerID int,
		wp *dictEvalWorkerParts,
		h uint64,
		keyBytes []byte,
		recScalars []int64,
		recStrs [][]byte,
	) error {
		if uint64(len(keyBytes)) > math.MaxUint32 {
			return ErrMemoryLimitExceeded
		}
		recSize := hdrSize + len(keyBytes)
		for si := 0; si < numStr; si++ {
			if sb := recStrs[si]; sb != nil {
				if uint64(len(sb)) >= dictEvalStrUnset {
					return ErrMemoryLimitExceeded
				}
				recSize += len(sb)
			}
		}
		partIdx := int(h >> partShift)
		pb := &wp.parts[partIdx]

		// Zero-alloc, zero-atomic fast path when active slab already has room.
		if len(pb.buf)+recSize <= cap(pb.buf) {
			pb.appendRecordFast(h, keyBytes, recScalars, stride, recStrs, numStr, recSize, 0)
			return nil
		}

		// Slow path: active slab is full. Compact first if large or under pressure.
		uncompItems := pb.count - pb.compactedCount
		uncompBytes := pb.totalBytes - pb.compactedBytes
		underPressure := maxMem > 0 && (tinyBudget || curMem.Load() >= pressureWatermark)
		if uncompItems >= max(dictEvalPartCompactMin, pb.compactedCount) ||
			uncompBytes >= max(dictEvalPartCompactBytes, pb.compactedBytes) ||
			(underPressure && uncompItems > 0) {
			if compTbl, err := getCompTbl(workerID); err == nil {
				_ = pb.compactInPlace(&layout, compTbl, minSlabCap, maxSlabCap, maxMem, &curMem, &peakMem)
				if underPressure {
					releaseCompTbl(workerID)
				}
			}
			if len(pb.buf)+recSize <= cap(pb.buf) {
				pb.appendRecordFast(h, keyBytes, recScalars, stride, recStrs, numStr, recSize, 0)
				return nil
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
				if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
					return err
				}
				if len(pb.buf)+recSize <= cap(pb.buf) {
					pb.appendRecordFast(h, keyBytes, recScalars, stride, recStrs, numStr, recSize, 0)
					return nil
				}
				curVal = curMem.Load()
				wantCap = chooseNextDictSlabCap(len(pb.chunks), cap(pb.buf), recSize, minSlabCap, maxSlabCap, maxMem, curVal)
				proj = pb.projectedBytesAfterAppend(recSize, wantCap)
				if proj > pb.accounted && curVal+(proj-pb.accounted) > maxMem {
					return ErrMemoryLimitExceeded
				}
			}
		}

		pb.appendRecordFast(h, keyBytes, recScalars, stride, recStrs, numStr, recSize, wantCap)
		curBytes := pb.approxBytes()
		if curBytes > pb.accounted {
			delta := curBytes - pb.accounted
			if !tryReserveAtomicMem(&curMem, &peakMem, delta, maxMem) {
				if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
					return err
				}
				return nil
			}
			pb.accounted = curBytes
		}
		return nil
	}

	// Phase 1: lock-free parallel columnar scan, local collapse & 64-way scatter.
	var dictReqs map[string]collections.ProjectedDictRequirement
	if hasFastFilter {
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, nil, false)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}
	var filterOnlyCols []bool
	if hasFastFilter && len(zonePreds) > 0 {
		nonFilterSlots := map[int]bool{plan.keySlot: true}
		for _, a := range cp.groupAggs {
			collectCompiledExprSlots(a.expr, nonFilterSlots)
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, fastFilter, zonePreds, cp.opts.NullSemantics, nonFilterSlots)
	}
	var preFilter *columnarPreFilterSpec
	preFilterIsSubset := false
	if hasFastFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
		// When fastFilter touches every projected column (e.g. WHERE intCol = X AND dictStr <> ''),
		// extract any non-dict (int64) conjuncts as a conservative PreFilterGranule so
		// filtered-out granules skip decoding the string payload and its dictionary.
		if preFilter == nil && !sameColDictFilterOnly && len(fastFilter) > 1 {
			intOnly := make([]columnarFastPred, 0, len(fastFilter))
			for _, p := range fastFilter {
				if !isDictPredKind(p.kind) {
					intOnly = append(intOnly, p)
				}
			}
			if len(intOnly) > 0 && len(intOnly) < len(fastFilter) {
				preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, intOnly, cp.opts.NullSemantics, phase1Workers, false)
				if preFilter != nil {
					preFilterIsSubset = true
				}
			}
		}
	}
	if preFilter != nil {
		preFilter.setMemoryBudget(&curMem, maxMem)
		defer preFilter.release()
	}
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       phase1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictRuneLens:          plan.hasLenAgg,
		PopulateDictHashes:            wantPopulateDictHashes(dictEvalPartWantPopulateDictHashes(isRegexp, plan.keySlot, fastFilter) && len(dictReqs) == 0),
		DictRequirements:              dictReqs,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if preFilter != nil {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	}
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackNeeded.Load() {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if workerID < 0 || workerID >= phase1Workers {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		if preFilter == nil {
			visCount := columnarBatchVisibleRows(batch)
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}
		if batch.Rows == 0 {
			return nil
		}
		if plan.keySlot >= len(batch.Columns) {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		keyCol := &batch.Columns[plan.keySlot]
		if !isDictStringColumn(keyCol, batch.Rows) {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		if keyCol.Missing != nil && cp.opts.NullSemantics != NullSemanticsSQL {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}
		dictLen := dictColumnLen(keyCol)
		if dictLen == 0 && !hasFastFilter {
			visCount := columnarBatchVisibleRows(batch)
			if visCount > 0 {
				totalNullRows.Add(visCount)
			}
			return nil
		}
		if maxMem > 0 && int64(dictLen)*8 > maxMem/2 {
			fallbackNeeded.Store(true)
			return collections.ErrColumnQueryPlanUnsupported
		}

		var (
			filtered     bool
			matched      []int
			keyFilterLUT []uint8
		)
		if hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, cp.opts.NullSemantics) {
			if sameColDictFilterOnly {
				if (keyCol.Valid != nil || keyCol.Missing != nil) && cp.opts.NullSemantics != NullSemanticsSQL {
					fallbackNeeded.Store(true)
					return collections.ErrColumnQueryPlanUnsupported
				}
				if dictLen == 0 {
					return nil
				}
				lut, lutErr := workerPartLUTs[workerID].ensureLUTBuf(0, dictLen)
				if lutErr != nil {
					return lutErr
				}
				if buildDictPredLUTWithBudget(keyCol, &fastFilter[0], lut, workerPartLUTs[workerID].curMem, workerPartLUTs[workerID].maxMem) == 0 {
					return nil
				}
				if len(fastFilter) > 1 {
					tmp, tmpErr := workerPartLUTs[workerID].ensureLUTBuf(1, dictLen)
					if tmpErr != nil {
						return tmpErr
					}
					for pi := 1; pi < len(fastFilter); pi++ {
						if buildDictPredLUTWithBudget(keyCol, &fastFilter[pi], tmp, workerPartLUTs[workerID].curMem, workerPartLUTs[workerID].maxMem) == 0 {
							return nil
						}
						anyHit := false
						for ci := 0; ci < dictLen; ci++ {
							v := lut[ci] & tmp[ci]
							lut[ci] = v
							if v != 0 {
								anyHit = true
							}
						}
						if !anyHit {
							return nil
						}
					}
				}
				keyFilterLUT = lut
			} else {
				selIn := workerSelRows[workerID][:0]
				if !preFilterIsSubset {
					if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
						matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, selIn)
						goto haveMatched
					}
				}
				{
					luts, order, allTrue, impossible, ok := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, cp.opts.NullSemantics)
					if budgetErr := workerPartLUTs[workerID].takeBudgetErr(); budgetErr != nil {
						return budgetErr
					}
					if !ok {
						fallbackNeeded.Store(true)
						return collections.ErrColumnQueryPlanUnsupported
					}
					if impossible {
						return nil
					}
					if allTrue || len(order) == 0 {
						goto doneFilter
					}
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, selIn)
				}
			haveMatched:
				workerSelRows[workerID] = matched[:0]
				if len(matched) == 0 {
					return nil
				}
				filtered = true
			doneFilter:
			}
		}

		// Count active dict codes into pooled worker-private int64 slice.
		// Maintain the strict invariant that workerCodeCounts[workerID][0:zeroedCap]
		// is zeroed whenever dirtyLen == 0:
		//  - If dirtyLen > 0, clear the FULL previously dirty extent [:dirtyLen]
		//    before shrinking or reusing the slab.
		//  - If dictLen > zeroedCap, clear the newly exposed tail [zeroedCap:dictLen].
		// On sparse granules (e.g. PreFilterGranule survivors or selective filters
		// where rowCount*4 < dictLen), track activeCodes so we iterate and clear
		// only touched codes in O(active) instead of O(dictLen).
		if cap(workerCodeCounts[workerID]) < dictLen {
			if workerCodeCounts[workerID] != nil {
				releaseInt64Slab(workerCodeCounts[workerID])
			}
			workerCodeCounts[workerID] = acquireInt64Slab(dictLen)
			workerCodeCountsDirtyLen[workerID] = 0
			workerCodeCountsZeroedCap[workerID] = dictLen
		} else {
			if dirtyLen := workerCodeCountsDirtyLen[workerID]; dirtyLen > 0 {
				clear(workerCodeCounts[workerID][:dirtyLen])
				workerCodeCountsDirtyLen[workerID] = 0
				if dirtyLen > workerCodeCountsZeroedCap[workerID] {
					workerCodeCountsZeroedCap[workerID] = dirtyLen
				}
			}
			workerCodeCounts[workerID] = workerCodeCounts[workerID][:dictLen]
			if zeroedCap := workerCodeCountsZeroedCap[workerID]; dictLen > zeroedCap {
				clear(workerCodeCounts[workerID][zeroedCap:dictLen])
				workerCodeCountsZeroedCap[workerID] = dictLen
			}
		}
		codeCounts := workerCodeCounts[workerID]
		rowCount := batch.Rows
		if filtered {
			rowCount = len(matched)
		}
		useSparse := dictLen >= 256 && rowCount*4 < dictLen
		var activeCodes []uint32
		if useSparse {
			activeCodes = workerActiveCodes[workerID][:0]
		}

		var nullRows int64
		if codesU32 := keyCol.DictCodesU32; len(codesU32) == batch.Rows {
			activeCodes, nullRows = countDictKeyPartCodes(codesU32, keyCol, batch.Rows, batch.Visible, filtered, matched, keyFilterLUT, useSparse, codeCounts, activeCodes)
		} else {
			activeCodes, nullRows = countDictKeyPartCodes(keyCol.DictCodes, keyCol, batch.Rows, batch.Visible, filtered, matched, keyFilterLUT, useSparse, codeCounts, activeCodes)
		}
		if useSparse {
			workerActiveCodes[workerID] = activeCodes[:0]
		}
		workerCodeCountsDirtyLen[workerID] = dictLen

		if nullRows > 0 {
			totalNullRows.Add(nullRows)
		}

		dictBytes := keyCol.DictBytes
		dictOffsets := keyCol.DictOffsets
		dictArena := keyCol.DictArena
		hasFlat := len(dictOffsets) > 1
		if hasFlat && len(dictOffsets) >= dictLen+1 {
			dictOffsets = dictOffsets[:dictLen+1]
		}
		dictRuneLens := keyCol.DictRuneLens
		hasRuneLens := plan.hasLenAgg && len(dictRuneLens) >= dictLen
		if hasRuneLens {
			dictRuneLens = dictRuneLens[:dictLen]
		}
		allASCII := plan.hasLenAgg && !hasRuneLens && keyCol.DictAllASCII
		validUTF8 := plan.hasLenAgg && !hasRuneLens && !allASCII && keyCol.DictValidUTF8

		wp := getWorkerParts(workerID)
		var strScratchBuf [4][]byte
		var recStrs [][]byte
		if numStr <= len(strScratchBuf) {
			recStrs = strScratchBuf[:numStr]
		} else {
			recStrs = make([][]byte, numStr)
		}
		var scalarScratchBuf [8]int64
		var recScalars []int64
		if stride <= len(scalarScratchBuf) {
			recScalars = scalarScratchBuf[:stride]
		} else {
			recScalars = make([]int64, stride)
		}

		if !isRegexp {
			preHashes := keyCol.DictHashes
			hasPreHashes := len(preHashes) >= dictLen
			if hasPreHashes {
				preHashes = preHashes[:dictLen]
			}
			emitDirectCode := func(ci int, cnt int64) error {
				if cnt == 0 || (keyFilterLUT != nil && keyFilterLUT[ci] == 0) {
					return nil
				}
				var rawBytes []byte
				if hasFlat {
					rawBytes = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
				} else if dictBytes != nil {
					rawBytes = dictBytes[ci]
				} else {
					rawBytes = stringAsReadOnlyBytes(keyCol.Dict[ci])
				}
				var runeLen int64
				if plan.hasLenAgg {
					if hasRuneLens {
						runeLen = int64(dictRuneLens[ci])
					} else if allASCII {
						runeLen = int64(len(rawBytes))
					} else if validUTF8 {
						runeLen = int64(dictRuneCountValidUTF8Bytes(rawBytes))
					} else {
						runeLen = int64(dictRuneCountBytes(rawBytes))
					}
				}
				if stride > 0 {
					addDictEvalScalars(recScalars, &layout, cnt, runeLen, true)
				}
				for si := 0; si < numStr; si++ {
					if len(rawBytes) == 0 {
						recStrs[si] = emptyNonNilBytes
					} else {
						recStrs[si] = rawBytes
					}
				}
				var kh uint64
				if hasPreHashes {
					kh = preHashes[ci]
				} else {
					kh = xxh3.Hash(rawBytes)
				}
				return scatterRecord(workerID, wp, kh, rawBytes, recScalars, recStrs)
			}
			if useSparse {
				for idx, ac := range activeCodes {
					ci := int(ac)
					cnt := codeCounts[ci]
					codeCounts[ci] = 0
					if idx&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					if err := emitDirectCode(ci, cnt); err != nil {
						return err
					}
				}
				workerCodeCountsDirtyLen[workerID] = 0
			} else {
				for ci, cnt := range codeCounts {
					if cnt == 0 {
						continue
					}
					if ci&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					if err := emitDirectCode(ci, cnt); err != nil {
						return err
					}
				}
			}
			return nil
		}

		// Transformed dict key (REGEXP_REPLACE): collapse per-part dict entries
		// in the worker's pooled 4-byte-bucket local table, then scatter unique
		// output keys + winning MIN/MAX strings into the 64 flat byte streams.
		local := workerLocals[workerID]
		if local == nil {
			initCap := min(dictLen, 16384)
			var localBudget int64
			if maxMem > 0 {
				localBudget = max(maxMem/int64(phase1Workers*2), 1)
			}
			if tinyBudget {
				local = newDictEvalLocalTable(initCap, stride, numStr, localBudget)
			} else {
				local = acquireDictEvalLocalTable(initCap, stride, numStr, localBudget)
			}
			initBytes := local.approxBytes()
			if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
				releaseDictEvalLocalTable(local)
				local = newDictEvalLocalTable(64, stride, numStr, localBudget)
				initBytes = local.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
					return ErrMemoryLimitExceeded
				}
			}
			local.accounted = initBytes
			workerLocals[workerID] = local
		} else {
			local.reset()
		}

		// Single vectorized '\n' check across the part's flat dictionary arena:
		// when (?s) is active or no entry contains '\n', ExtractNoNewline skips
		// per-string tail scanning entirely.
		dictNoNewline := false
		if isFastCapture {
			if fastCapture.dotMatchesNL {
				dictNoNewline = true
			} else if hasFlat && len(dictArena) > 0 && (!filtered || len(matched) >= batch.Rows/4) {
				dictNoNewline = keyCol.DictHasNoNewline()
			}
		}

		rowArena := &workerRowArenas[workerID]
		processRegexpCode := func(ci int, cnt int64) error {
			if cnt == 0 || (keyFilterLUT != nil && keyFilterLUT[ci] == 0) {
				return nil
			}
			var rawBytes []byte
			if hasFlat {
				rawBytes = dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
			} else if dictBytes != nil {
				rawBytes = dictBytes[ci]
			} else {
				rawBytes = stringAsReadOnlyBytes(keyCol.Dict[ci])
			}

			var keyBytes []byte
			if isFastCapture {
				var capBytes []byte
				var ok bool
				if dictNoNewline {
					capBytes, ok = fastCapture.ExtractNoNewline(rawBytes)
				} else {
					capBytes, ok = fastCapture.Extract(rawBytes)
				}
				if ok {
					keyBytes = capBytes
				} else {
					keyBytes = rawBytes
				}
			} else {
				out, err := replaceAllRegexpBounded(plan.keyExpr.re, plan.keyExpr.reMode, rawBytes, plan.keyExpr.replBytes, rowArena)
				if err != nil {
					rowArena.Reset()
					return err
				}
				keyBytes = out
			}

			var runeLen int64
			if plan.hasLenAgg {
				if hasRuneLens {
					runeLen = int64(dictRuneLens[ci])
				} else if allASCII {
					runeLen = int64(len(rawBytes))
				} else if validUTF8 {
					runeLen = int64(dictRuneCountValidUTF8Bytes(rawBytes))
				} else {
					runeLen = int64(dictRuneCountBytes(rawBytes))
				}
			}

			kh := xxh3.Hash(keyBytes)
			gi, isNew, fits, err := local.findOrInsert(keyBytes, kh, maxMem, &curMem, &peakMem)
			if err != nil {
				if !isFastCapture {
					rowArena.Reset()
				}
				return err
			}
			if !fits {
				if stride > 0 {
					addDictEvalScalars(recScalars, &layout, cnt, runeLen, true)
				}
				for si := 0; si < numStr; si++ {
					if len(rawBytes) == 0 {
						recStrs[si] = emptyNonNilBytes
					} else {
						recStrs[si] = rawBytes
					}
				}
				if err := scatterRecord(workerID, wp, kh, keyBytes, recScalars, recStrs); err != nil {
					if !isFastCapture {
						rowArena.Reset()
					}
					return err
				}
				if !isFastCapture {
					rowArena.Reset()
				}
				return nil
			}

			if stride > 0 {
				dstSc := local.scalars[gi*stride : (gi+1)*stride]
				if layout.fastKind == dictEvalLayoutSumAvgAndCount1Str {
					_ = dstSc[3]
					hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
					sOff := layout.fastSumOff
					cOff := layout.fastCntOff
					if isNew {
						dstSc[sOff] = cnt
						dstSc[sOff+1] = int64(lo)
						dstSc[sOff+2] = int64(hi)
						dstSc[cOff] = cnt
					} else {
						dstSc[sOff] += cnt
						prev := uint64(dstSc[sOff+1])
						sumLo := prev + lo
						sumHi := dstSc[sOff+2] + int64(hi)
						if sumLo < prev {
							sumHi++
						}
						dstSc[sOff+1] = int64(sumLo)
						dstSc[sOff+2] = sumHi
						dstSc[cOff] += cnt
					}
				} else {
					addDictEvalScalars(dstSc, &layout, cnt, runeLen, isNew)
				}
			}
			if numStr > 0 {
				sBase := gi * numStr
				if isNew {
					// Lazy MIN/MAX in Phase 1: record only dict code (bit 30 clear)
					// and defer bePrefix8 until a second code collides on this group.
					for si := 0; si < numStr; si++ {
						local.strCodes[sBase+si] = int32(ci)
					}
				} else {
					rawPfx := bePrefix8(rawBytes)
					for si, se := range layout.strExts {
						bestRaw := local.strCodes[sBase+si]
						best := bestRaw & dictEvalLocalCodeMask
						var bestPfx uint64
						var bestBytes []byte
						if (bestRaw & dictEvalLocalPfxValid) == 0 {
							if hasFlat {
								bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							} else if dictBytes != nil {
								bestBytes = dictBytes[best]
							} else {
								bestBytes = stringAsReadOnlyBytes(keyCol.Dict[best])
							}
							bestPfx = bePrefix8(bestBytes)
							local.strPrefix[sBase+si] = bestPfx
							local.strCodes[sBase+si] = best | dictEvalLocalPfxValid
						} else {
							bestPfx = local.strPrefix[sBase+si]
						}
						if !se.isMax {
							if rawPfx < bestPfx {
								local.strCodes[sBase+si] = int32(ci) | dictEvalLocalPfxValid
								local.strPrefix[sBase+si] = rawPfx
							} else if rawPfx == bestPfx {
								if bestBytes == nil {
									if hasFlat {
										bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
									} else if dictBytes != nil {
										bestBytes = dictBytes[best]
									} else {
										bestBytes = stringAsReadOnlyBytes(keyCol.Dict[best])
									}
								}
								if compareBytesAfterPrefix8(rawBytes, bestBytes) < 0 {
									local.strCodes[sBase+si] = int32(ci) | dictEvalLocalPfxValid
								}
							}
						} else {
							if rawPfx > bestPfx {
								local.strCodes[sBase+si] = int32(ci) | dictEvalLocalPfxValid
								local.strPrefix[sBase+si] = rawPfx
							} else if rawPfx == bestPfx {
								if bestBytes == nil {
									if hasFlat {
										bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
									} else if dictBytes != nil {
										bestBytes = dictBytes[best]
									} else {
										bestBytes = stringAsReadOnlyBytes(keyCol.Dict[best])
									}
								}
								if compareBytesAfterPrefix8(rawBytes, bestBytes) > 0 {
									local.strCodes[sBase+si] = int32(ci) | dictEvalLocalPfxValid
								}
							}
						}
					}
				}
			}
			if !isFastCapture {
				rowArena.Reset()
			}
			return nil
		}
		if useSparse {
			for idx, ac := range activeCodes {
				ci := int(ac)
				cnt := codeCounts[ci]
				codeCounts[ci] = 0
				if idx&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if err := processRegexpCode(ci, cnt); err != nil {
					return err
				}
			}
			workerCodeCountsDirtyLen[workerID] = 0
		} else if isFastCapture && hasFlat && numStr == 1 && layout.fastKind == dictEvalLayoutSumAvgAndCount1Str && (!plan.hasLenAgg || hasRuneLens || allASCII) {
			// Hoisted anchored-capture hot loop (both clean and newline-bearing
			// parts, and both rune-length-cached non-ASCII and byte-length-exact
			// ASCII dicts): eliminates per-code closure dispatch and adds a
			// 1-entry MRU key cache on sorted dictionaries, bypassing xxh3.Hash
			// and local hash-table probes on consecutive runs of one key.
			sOff := layout.fastSumOff
			cOff := layout.fastCntOff
			isMax := layout.fastStrIsMax
			hasLen := plan.hasLenAgg
			hasLUT := keyFilterLUT != nil
			noNL := dictNoNewline
			var lastKey []byte
			lastGI := -1
			for ci, cnt := range codeCounts {
				if cnt == 0 || (hasLUT && keyFilterLUT[ci] == 0) {
					continue
				}
				if ci&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				rawBytes := dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
				keyBytes := rawBytes
				if noNL {
					if capBytes, ok := fastCapture.ExtractNoNewline(rawBytes); ok {
						keyBytes = capBytes
					}
				} else if capBytes, ok := fastCapture.Extract(rawBytes); ok {
					keyBytes = capBytes
				}
				var runeLen int64
				if hasLen {
					if hasRuneLens {
						runeLen = int64(dictRuneLens[ci])
					} else {
						runeLen = int64(len(rawBytes))
					}
				}
				var (
					gi    int
					isNew bool
				)
				if lastGI >= 0 && len(keyBytes) == len(lastKey) && dictEvalBytesEqualSameLen(keyBytes, lastKey) {
					gi = lastGI
				} else {
					kh := xxh3.Hash(keyBytes)
					var fits bool
					var err error
					gi, isNew, fits, err = local.findOrInsert(keyBytes, kh, maxMem, &curMem, &peakMem)
					if err != nil {
						return err
					}
					if !fits {
						addDictEvalScalars(recScalars, &layout, cnt, runeLen, true)
						if len(rawBytes) == 0 {
							recStrs[0] = emptyNonNilBytes
						} else {
							recStrs[0] = rawBytes
						}
						if err := scatterRecord(workerID, wp, kh, keyBytes, recScalars, recStrs); err != nil {
							return err
						}
						lastGI = -1
						continue
					}
					lastKey = keyBytes
					lastGI = gi
				}
				dstSc := local.scalars[gi*4 : gi*4+4]
				_ = dstSc[3]
				hi, lo := bits.Mul64(uint64(runeLen), uint64(cnt))
				if isNew {
					dstSc[sOff] = cnt
					dstSc[sOff+1] = int64(lo)
					dstSc[sOff+2] = int64(hi)
					dstSc[cOff] = cnt
					local.strCodes[gi] = int32(ci)
				} else {
					dstSc[sOff] += cnt
					prev := uint64(dstSc[sOff+1])
					sumLo := prev + lo
					sumHi := dstSc[sOff+2] + int64(hi)
					if sumLo < prev {
						sumHi++
					}
					dstSc[sOff+1] = int64(sumLo)
					dstSc[sOff+2] = sumHi
					dstSc[cOff] += cnt

					rawPfx := bePrefix8(rawBytes)
					bestRaw := local.strCodes[gi]
					best := bestRaw & dictEvalLocalCodeMask
					var bestPfx uint64
					var bestBytes []byte
					if (bestRaw & dictEvalLocalPfxValid) == 0 {
						bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
						bestPfx = bePrefix8(bestBytes)
						local.strPrefix[gi] = bestPfx
						local.strCodes[gi] = best | dictEvalLocalPfxValid
					} else {
						bestPfx = local.strPrefix[gi]
					}
					if !isMax {
						if rawPfx < bestPfx {
							local.strCodes[gi] = int32(ci) | dictEvalLocalPfxValid
							local.strPrefix[gi] = rawPfx
						} else if rawPfx == bestPfx {
							if bestBytes == nil {
								bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							}
							if compareBytesAfterPrefix8(rawBytes, bestBytes) < 0 {
								local.strCodes[gi] = int32(ci) | dictEvalLocalPfxValid
							}
						}
					} else {
						if rawPfx > bestPfx {
							local.strCodes[gi] = int32(ci) | dictEvalLocalPfxValid
							local.strPrefix[gi] = rawPfx
						} else if rawPfx == bestPfx {
							if bestBytes == nil {
								bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
							}
							if compareBytesAfterPrefix8(rawBytes, bestBytes) > 0 {
								local.strCodes[gi] = int32(ci) | dictEvalLocalPfxValid
							}
						}
					}
				}
			}
		} else {
			for ci, cnt := range codeCounts {
				if cnt == 0 {
					continue
				}
				if ci&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if err := processRegexpCode(ci, cnt); err != nil {
					return err
				}
			}
		}

		// Scatter collapsed unique per-part keys into the worker's 64 flat streams.
		lKeys := local.keys
		lArena := local.keyArena
		lScalars := local.scalars
		lStrCodes := local.strCodes
		for gi := range lKeys {
			if gi&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			km := lKeys[gi]
			kb := lArena[km.off : km.off+km.length]
			var sc []int64
			if stride > 0 {
				sc = lScalars[gi*stride : (gi+1)*stride]
			}
			if numStr == 1 {
				bestRaw := lStrCodes[gi]
				var sb []byte
				if bestRaw >= 0 {
					best := bestRaw & dictEvalLocalCodeMask
					if hasFlat {
						sb = dictArena[dictOffsets[best]:dictOffsets[best+1]]
					} else if dictBytes != nil {
						sb = dictBytes[best]
					} else {
						sb = stringAsReadOnlyBytes(keyCol.Dict[best])
					}
					if len(sb) == 0 {
						sb = emptyNonNilBytes
					}
				}
				recSize := hdrSize + len(kb) + len(sb)
				pb := &wp.parts[km.hash>>partShift]
				if len(pb.buf)+recSize <= cap(pb.buf) && uint64(len(kb)) <= math.MaxUint32 && uint64(len(sb)) < dictEvalStrUnset {
					pb.appendRecord1StrInline(km.hash, kb, sc, stride, sb, recSize)
					continue
				}
				recStrs[0] = sb
			} else if numStr > 0 {
				sBase := gi * numStr
				for si := 0; si < numStr; si++ {
					bestRaw := lStrCodes[sBase+si]
					if bestRaw < 0 {
						recStrs[si] = nil
						continue
					}
					best := bestRaw & dictEvalLocalCodeMask
					var raw []byte
					if hasFlat {
						raw = dictArena[dictOffsets[best]:dictOffsets[best+1]]
					} else if dictBytes != nil {
						raw = dictBytes[best]
					} else {
						raw = stringAsReadOnlyBytes(keyCol.Dict[best])
					}
					if len(raw) == 0 {
						recStrs[si] = emptyNonNilBytes
					} else {
						recStrs[si] = raw
					}
				}
			}
			if err := scatterRecord(workerID, wp, km.hash, kb, sc, recStrs); err != nil {
				return err
			}
		}
		return nil
	})
	preFilter.release()
	for w := range workerPartLUTs {
		workerPartLUTs[w].release()
	}
	if err != nil {
		if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) || fallbackNeeded.Load() {
			return nil, false, nil
		}
		return nil, true, err
	}

	// Free Phase-1 local collapse tables & compactors before Phase 2 starts.
	for w := range workerLocals {
		if workerLocals[w] != nil {
			workerLocals[w].releaseMem(&curMem)
			releaseDictEvalLocalTable(workerLocals[w])
			workerLocals[w] = nil
		}
	}
	for w := range workerCompTbls {
		releaseCompTbl(w)
	}
	// Only compact/shrink Phase-1 buffers when actually under memory pressure.
	if maxMem > 0 && (tinyBudget || curMem.Load() > pressureWatermark) {
		for w := 0; w < phase1Workers; w++ {
			if wp := workerParts[w]; wp != nil {
				_ = compactAllWorkerParts(w, wp, -1)
			}
		}
	}

	var initWorkers int64
	for w := 0; w < phase1Workers; w++ {
		if workerParts[w] != nil {
			initWorkers++
		}
	}

	// Identify non-empty partitions for Phase 2 and schedule largest-first to
	// avoid stragglers across worker cores.
	var (
		nonEmptyStack  [dictEvalDefaultParts]int
		itemCntStack   [dictEvalDefaultParts]int
		byteSizeStack  [dictEvalDefaultParts]int
		nonEmptyParts  = nonEmptyStack[:]
		partItemCounts = itemCntStack[:]
		partByteSizes  = byteSizeStack[:]
	)
	if numParts > dictEvalDefaultParts {
		buf := make([]int, numParts*3)
		nonEmptyParts = buf[:numParts]
		partItemCounts = buf[numParts : numParts*2]
		partByteSizes = buf[numParts*2 : numParts*3]
	}
	nonEmptyCount := 0
	for p := 0; p < numParts; p++ {
		cnt, bs := 0, 0
		for w := 0; w < phase1Workers; w++ {
			wp := workerParts[w]
			if wp == nil {
				continue
			}
			pb := &wp.parts[p]
			cnt += pb.count
			bs += pb.totalBytes
		}
		if cnt > 0 {
			nonEmptyParts[nonEmptyCount] = p
			partItemCounts[p] = cnt
			partByteSizes[p] = bs
			nonEmptyCount++
		}
	}
	if nonEmptyCount <= dictEvalDefaultParts {
		for i := 1; i < nonEmptyCount; i++ {
			p := nonEmptyParts[i]
			bs := partByteSizes[p]
			j := i - 1
			for j >= 0 && partByteSizes[nonEmptyParts[j]] < bs {
				nonEmptyParts[j+1] = nonEmptyParts[j]
				j--
			}
			nonEmptyParts[j+1] = p
		}
	} else {
		sort.Slice(nonEmptyParts[:nonEmptyCount], func(i, j int) bool {
			return partByteSizes[nonEmptyParts[i]] > partByteSizes[nonEmptyParts[j]]
		})
	}

	// Fast HAVING pre-filter for simple `COUNT_agg <cmp> int64_const` predicates
	// (e.g. HAVING COUNT(*) > 10): rejects non-matching groups in 1 integer
	// comparison before materializing Value tuples or running EvalBool.
	var (
		hasFastHavingCount bool
		fastHavingWordOff  int
		fastHavingOp       BinaryOp
		fastHavingVal      int64
	)
	if cp.havingExpr != nil && cp.havingExpr.kind == ExprBinary && cp.havingExpr.left != nil && cp.havingExpr.right != nil {
		op := cp.havingExpr.binOp
		var fieldExpr, litExpr *CompiledExpr
		flipped := false
		if cp.havingExpr.left.kind == ExprFieldRef && len(cp.havingExpr.left.subPath) == 0 && cp.havingExpr.right.kind == ExprLiteral && cp.havingExpr.right.lit.Kind == KindInt64 {
			fieldExpr, litExpr = cp.havingExpr.left, cp.havingExpr.right
		} else if cp.havingExpr.right.kind == ExprFieldRef && len(cp.havingExpr.right.subPath) == 0 && cp.havingExpr.left.kind == ExprLiteral && cp.havingExpr.left.lit.Kind == KindInt64 {
			fieldExpr, litExpr = cp.havingExpr.right, cp.havingExpr.left
			flipped = true
		}
		if fieldExpr != nil && fieldExpr.slotIdx >= 1 {
			aggSlot := fieldExpr.slotIdx - 1
			for _, s := range layout.scalars {
				if s.aggIdx == aggSlot && s.op == dictEvalScalarCount {
					if flipped {
						switch op {
						case OpLt:
							op = OpGt
						case OpLte:
							op = OpGte
						case OpGt:
							op = OpLt
						case OpGte:
							op = OpLte
						}
					}
					switch op {
					case OpGt, OpGte, OpLt, OpLte, OpEq, OpNeq:
						hasFastHavingCount = true
						fastHavingWordOff = s.wordOff
						fastHavingOp = op
						fastHavingVal = litExpr.lit.I64
					}
					break
				}
			}
		}
	}

	nullCount := totalNullRows.Load()
	if nonEmptyCount == 0 && nullCount == 0 {
		dictEvalPartExecHits.Add(1)
		dictEvalPartLastNumParts.Store(int64(numParts))
		dictEvalPartLastInitWorkers.Store(initWorkers)
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}

	// Phase 2: lock-free parallel L2-resident per-partition aggregation + harvest.
	phase2Workers := workers
	if nonEmptyCount < phase2Workers {
		phase2Workers = nonEmptyCount
	}
	if phase2Workers < 0 {
		phase2Workers = 0
	}

	p2PoolBudget := int64(0)
	if maxMem > 0 && phase2Workers > 0 {
		rem := maxMem - curMem.Load()
		if rem > 0 {
			p2PoolBudget = max(rem/int64(phase2Workers*2), 1)
		} else {
			p2PoolBudget = 1
		}
	}

	useTopK := false
	keep := 0
	if len(cp.orderBy) > 0 && cp.plan.Limit > 0 && !cp.plan.Distinct {
		off := cp.plan.Offset
		if off < 0 {
			off = 0
		}
		if off <= math.MaxInt-cp.plan.Limit {
			k := off + cp.plan.Limit
			if k > 0 && k <= dictEvalTopKMaxKeep {
				useTopK = true
				keep = k
			}
		}
	}

	var (
		nextIdx       atomic.Int64
		totalGroups   atomic.Int64
		cancelPhase2  atomic.Bool
		phase2ErrOnce sync.Once
		phase2Err     error
		workerResults = make([][][]Value, phase2Workers)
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
			tbl        *dictEvalPhase2Table
			tupScratch = make([]Value, 1+layout.numAggs)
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
			if tbl != nil {
				if tbl.accounted > 0 {
					curMem.Add(-tbl.accounted)
					tbl.accounted = 0
				}
				releaseDictEvalPhase2Table(tbl)
			}
		}()

		worse := func(i, j int) bool {
			return cp.compareTopKGroup(heapItems[i].keys, heapItems[i].seq, heapItems[j].keys, heapItems[j].seq) > 0
		}
		siftUp := func(i int) {
			for i > 0 {
				p := (i - 1) / 2
				if !worse(i, p) {
					break
				}
				heapItems[i], heapItems[p] = heapItems[p], heapItems[i]
				i = p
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
			p := nonEmptyParts[idx]
			items := partItemCounts[p]

			if tbl == nil {
				if tinyBudget {
					tbl = newDictEvalPhase2Table(64, stride, numStr)
				} else {
					tbl = acquireDictEvalPhase2Table(64, stride, numStr, p2PoolBudget)
				}
				initBytes := tbl.approxBytes()
				if !tryReserveAtomicMem(&curMem, &peakMem, initBytes, maxMem) {
					if initBytes > 256 {
						releaseDictEvalPhase2Table(tbl)
						tbl = newDictEvalPhase2Table(64, stride, numStr)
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
			wantCap := pairHashCapForItems(items)
			if wantCap > 131072 {
				wantCap = 131072
			}
			wantEntries := min(items, (wantCap*7)/10)
			if wantCap > len(tbl.buckets) || wantEntries > cap(tbl.keys) {
				oldB := tbl.approxBytes()
				newBucketsLen := max(len(tbl.buckets), wantCap)
				newKeysCap := max(cap(tbl.keys), wantEntries)
				newKeyArenaCap := max(cap(tbl.keyArena), min(wantEntries*16, 1<<20))
				newScCap := cap(tbl.scalars)
				if stride > 0 {
					newScCap = max(newScCap, wantEntries*stride)
				}
				newSmCap := cap(tbl.strMeta)
				newStcCap := cap(tbl.strChunk)
				if numStr > 0 {
					newSmCap = max(newSmCap, wantEntries*numStr)
					newStcCap = max(newStcCap, wantEntries*numStr)
				}
				projB := int64(newBucketsLen)*4 + int64(newKeysCap)*16 + int64(cap(tbl.keyChunk))*4 +
					int64(newKeyArenaCap) + int64(newScCap)*8 + int64(newSmCap)*16 + int64(newStcCap)*4 + int64(cap(tbl.strArena))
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

			// Stream every worker's chunked slabs for partition p zero-copy into tbl.
			for w := 0; w < phase1Workers; w++ {
				wp := workerParts[w]
				if wp == nil {
					continue
				}
				pb := &wp.parts[p]
				if pb.count == 0 {
					continue
				}
				for ci := range pb.chunks {
					ch := &pb.chunks[ci]
					if ch.recs == 0 {
						continue
					}
					cIdx := uint32(len(tbl.zeroCopyChunks))
					tbl.zeroCopyChunks = append(tbl.zeroCopyChunks, ch.data)
					if err := tbl.consumeChunkZeroCopy(cIdx, ch.data, ch.recs, &layout, maxMem, &curMem, &peakMem); err != nil {
						setPhase2Err(err)
						return
					}
				}
				if pb.curRecs > 0 {
					cIdx := uint32(len(tbl.zeroCopyChunks))
					tbl.zeroCopyChunks = append(tbl.zeroCopyChunks, pb.buf)
					if err := tbl.consumeChunkZeroCopy(cIdx, pb.buf, pb.curRecs, &layout, maxMem, &curMem, &peakMem); err != nil {
						setPhase2Err(err)
						return
					}
				}
			}

			// Harvest groups from this L2 partition immediately while zero-copy chunks are live.
			nGroups := len(tbl.keys)
			totalGroups.Add(int64(nGroups))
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
				if hasFastHavingCount {
					cnt := tbl.scalars[gi*stride+fastHavingWordOff]
					var pass bool
					switch fastHavingOp {
					case OpGt:
						pass = cnt > fastHavingVal
					case OpGte:
						pass = cnt >= fastHavingVal
					case OpLt:
						pass = cnt < fastHavingVal
					case OpLte:
						pass = cnt <= fastHavingVal
					case OpEq:
						pass = cnt == fastHavingVal
					case OpNeq:
						pass = cnt != fastHavingVal
					}
					if !pass {
						continue
					}
				}
				tbl.fillTupleBorrowed(gi, &layout, cp.opts.NullSemantics, cp.opts.ExactIntSumString, tupScratch)
				if cp.havingExpr != nil && !hasFastHavingCount {
					ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &rowArena, cp.opts.NullSemantics)
					if err != nil {
						setPhase2Err(err)
						return
					}
					rowArena.Reset()
					if !ok {
						continue
					}
				}

				if useTopK {
					for oi, ob := range cp.orderBy {
						v, err := ob.expr.Eval(tupScratch, RowMeta{}, &rowArena, cp.opts.NullSemantics)
						if err != nil {
							setPhase2Err(err)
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
			for w := 0; w < phase1Workers; w++ {
				wp := workerParts[w]
				if wp == nil {
					continue
				}
				pb := &wp.parts[p]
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
	} else if phase2Workers > 1 {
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

	totalOut := 0
	for pw := range workerResults {
		totalOut += len(workerResults[pw])
	}
	if nullCount > 0 {
		totalOut++
	}
	combined := make([][]Value, 0, totalOut)
	for pw := range workerResults {
		combined = append(combined, workerResults[pw]...)
	}

	if nullCount > 0 {
		totalGroups.Add(1)
		nullTup := make([]Value, 1+layout.numAggs)
		nullTup[0] = NullValue()
		for _, s := range layout.scalars {
			if s.isStar {
				nullTup[1+s.aggIdx] = Int64Value(nullCount)
			} else {
				var zeroWords [3]int64
				nullTup[1+s.aggIdx] = finalizeDictEvalScalar(zeroWords[:], dictEvalScalarSpec{
					aggIdx:  s.aggIdx,
					op:      s.op,
					wordOff: 0,
				}, cp.opts.NullSemantics, cp.opts.ExactIntSumString)
			}
		}
		for _, se := range layout.strExts {
			nullTup[1+se.aggIdx] = NullValue()
		}
		for _, ai := range layout.sameKeyStrAggIdxs {
			nullTup[1+ai] = NullValue()
		}
		combined = append(combined, nullTup)
	}

	dictEvalPartExecHits.Add(1)
	dictEvalPartLastNumParts.Store(int64(numParts))
	dictEvalPartLastInitWorkers.Store(initWorkers)
	stats.RowsExamined = scanCount.Load()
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

var emptyNonNilBytes = []byte{}

// dictEvalPartWantPopulateDictHashes reports whether scan-wide DictHashes
// should be populated for tryExecColumnarDictEvalPartitioned.
// ColumnarBatchScanOptions.PopulateDictHashes hashes every decoded dict column
// (including non-key LIKE/NOT LIKE filter columns such as URL/Title), so we
// disable it when keys are regexp-transformed, when any dict substring filter
// (LIKE / NOT LIKE) is present, or when any dict predicate targets a non-key
// column. Surviving key codes are hashed on demand via xxh3.Hash.
func dictEvalPartWantPopulateDictHashes(isRegexp bool, keySlot int, fastFilter []columnarFastPred) bool {
	if isRegexp {
		return false
	}
	for i := range fastFilter {
		k := fastFilter[i].kind
		if k == colPredDictLike || k == colPredDictMultiLike || (isDictPredKind(k) && fastFilter[i].slotIdx != keySlot) {
			return false
		}
	}
	return true
}

func countDictKeyPartCodes[C ~int64 | ~uint32](
	codes []C,
	keyCol *collections.ProjectedColumnSlice,
	batchRows int,
	vis []bool,
	filtered bool,
	matched []int,
	keyFilterLUT []uint8,
	useSparse bool,
	codeCounts []int64,
	activeCodes []uint32,
) ([]uint32, int64) {
	uDict := uint64(len(codeCounts))
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var nullRows int64
	if filtered {
		if useSparse {
			if !keyNullable {
				for _, r := range matched {
					if c := codes[r]; uint64(c) < uDict {
						if codeCounts[c] == 0 {
							activeCodes = append(activeCodes, uint32(c))
						}
						codeCounts[c]++
					} else {
						nullRows++
					}
				}
			} else {
				for _, r := range matched {
					if columnarRowIsNullOrMissing(keyCol, r) {
						nullRows++
						continue
					}
					if c := codes[r]; uint64(c) < uDict {
						if codeCounts[c] == 0 {
							activeCodes = append(activeCodes, uint32(c))
						}
						codeCounts[c]++
					} else {
						nullRows++
					}
				}
			}
		} else if !keyNullable {
			for _, r := range matched {
				if c := codes[r]; uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		} else {
			for _, r := range matched {
				if columnarRowIsNullOrMissing(keyCol, r) {
					nullRows++
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		}
	} else if keyFilterLUT != nil {
		if useSparse && !keyNullable && vis == nil {
			for _, c := range codes {
				if uint64(c) < uDict {
					if codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				}
			}
		} else if !keyNullable && vis == nil {
			for _, c := range codes {
				if uint64(c) < uDict {
					codeCounts[c]++
				}
			}
		} else if !keyNullable {
			for r := 0; r < batchRows; r++ {
				if !vis[r] {
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					if useSparse && codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				}
			}
		} else {
			for r := 0; r < batchRows; r++ {
				if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(keyCol, r) {
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					if useSparse && codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				}
			}
		}
	} else {
		if useSparse && !keyNullable && vis == nil {
			for _, c := range codes {
				if uint64(c) < uDict {
					if codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		} else if !keyNullable && vis == nil {
			for _, c := range codes {
				if uint64(c) < uDict {
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		} else {
			for r := 0; r < batchRows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
					nullRows++
					continue
				}
				if c := codes[r]; uint64(c) < uDict {
					if useSparse && codeCounts[c] == 0 {
						activeCodes = append(activeCodes, uint32(c))
					}
					codeCounts[c]++
				} else {
					nullRows++
				}
			}
		}
	}
	return activeCodes, nullRows
}
