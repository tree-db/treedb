package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"math/bits"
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
	dictEvalPartBits         = 6
	dictEvalPartCount        = 1 << dictEvalPartBits // 64 L2-resident partitions (64 L1d write streams)
	dictEvalPartShift        = 64 - dictEvalPartBits // top 6 bits: h >> 58
	dictEvalMaxGroupsPerTbl  = 1 << 24               // 24-bit group index in 4-byte packed bucket
	dictEvalStrUnset         = math.MaxUint32        // sentinel for NULL/unset string MIN/MAX
	dictEvalPartCompactMin   = 8192
	dictEvalPartCompactBytes = 1 << 20
	maxPooledDictEvalPartBuf = 512 << 10
	dictEvalTopKMaxKeep      = 65536
)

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

type dictEvalAggLayout struct {
	numAggs      int
	scalarStride int
	numStrExt    int
	scalars      []dictEvalScalarSpec
	strExts      []dictEvalStrExtSpec
}

func buildDictEvalAggLayout(plan columnarDictEvalPlan) (dictEvalAggLayout, bool) {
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
				layout.strExts = append(layout.strExts, dictEvalStrExtSpec{
					aggIdx: ai,
					strIdx: len(layout.strExts),
					isMax:  false,
				})
			case AggMax:
				layout.strExts = append(layout.strExts, dictEvalStrExtSpec{
					aggIdx: ai,
					strIdx: len(layout.strExts),
					isMax:  true,
				})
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
// Fast path (when slices already have capacity) performs zero atomic ops and
// zero memory-projection overhead.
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
// Phase-1 Flat Byte-Stream Partition Staging Buffers (1 slice/partition, 0 GC)
// ============================================================================
//
// Record wire format in dictEvalPartBuf.buf (little-endian, packed):
//   [0..8)                           hash      uint64
//   [8..12)                          keyLen    uint32
//   [12 .. 12+stride*8)              scalars   [stride]int64
//   [12+stride*8 .. hdrSize)         strLens   [numStr]uint32 (dictEvalStrUnset=NULL)
//   [hdrSize .. hdrSize+keyLen)      keyBytes  []byte
//   [hdrSize+keyLen .. recEnd)       strBytes  concatenated non-unset strings

type dictEvalPartBuf struct {
	buf            []byte
	count          int
	accounted      int64
	compactedCount int
	compactedBytes int
}

func (pb *dictEvalPartBuf) approxBytes() int64 {
	return int64(cap(pb.buf))
}

func (pb *dictEvalPartBuf) projectedBytesAfterAppend(recSize int) int64 {
	need := int64(len(pb.buf)) + int64(recSize)
	c := int64(cap(pb.buf))
	if need <= c {
		return c
	}
	return max(c*2, need)
}

func (pb *dictEvalPartBuf) shrinkToFit() {
	if pb.count == 0 || len(pb.buf) == 0 {
		pb.buf = nil
		pb.count = 0
		return
	}
	if cap(pb.buf) > len(pb.buf)+64 {
		nb := make([]byte, len(pb.buf))
		copy(nb, pb.buf)
		pb.buf = nb
	}
}

//go:noinline
func (pb *dictEvalPartBuf) growBuf(need int) {
	newCap := max(cap(pb.buf)*2, max(need, 1024))
	grown := make([]byte, len(pb.buf), newCap)
	copy(grown, pb.buf)
	pb.buf = grown
}

func (pb *dictEvalPartBuf) appendRecordFast(
	h uint64,
	keyBytes []byte,
	recScalars []int64,
	stride int,
	recStrs [][]byte,
	numStr int,
	recSize int,
) {
	oldLen := len(pb.buf)
	need := oldLen + recSize
	if cap(pb.buf) < need {
		pb.growBuf(need)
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
	if numStr == 1 {
		sb := recStrs[0]
		if sb == nil {
			binary.LittleEndian.PutUint32(dst[off:off+4], dictEvalStrUnset)
			off += 4
			copy(dst[off:], keyBytes)
		} else {
			binary.LittleEndian.PutUint32(dst[off:off+4], uint32(len(sb)))
			off += 4
			off += copy(dst[off:], keyBytes)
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
		off += copy(dst[off:], keyBytes)
		for si := 0; si < numStr; si++ {
			if sb := recStrs[si]; len(sb) > 0 {
				off += copy(dst[off:], sb)
			}
		}
	}
	pb.count++
}

// compactInPlace deduplicates and aggregates duplicate keys inside pb using a
// worker-private dictEvalPhase2Table, writing the compacted unique records back
// into pb.buf so memory stays O(unique) under MaxMemoryBytes or many-part runs.
func (pb *dictEvalPartBuf) compactInPlace(
	layout *dictEvalAggLayout,
	compTbl *dictEvalPhase2Table,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if pb.count <= 1 || pb.count <= pb.compactedCount {
		pb.compactedCount = pb.count
		pb.compactedBytes = len(pb.buf)
		return nil
	}
	compTbl.reset()
	if err := compTbl.consumeFlatBuf(pb.buf, pb.count, layout, maxMem, curMem, peakMem); err != nil {
		return err
	}
	// Serialize compacted unique groups back into pb.buf.
	stride := layout.scalarStride
	numStr := layout.numStrExt
	hdrSize := 12 + stride*8 + numStr*4
	pb.buf = pb.buf[:0]
	pb.count = 0

	var strScratchBuf [4][]byte
	var recStrs [][]byte
	if numStr <= len(strScratchBuf) {
		recStrs = strScratchBuf[:numStr]
	} else {
		recStrs = make([][]byte, numStr)
	}
	for gi := range compTbl.keys {
		km := compTbl.keys[gi]
		kb := compTbl.keyArena[km.off : km.off+km.length]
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
					recStrs[si] = compTbl.strArena[m.off : m.off+m.len]
					recSize += int(m.len)
				}
			}
		}
		var sc []int64
		if stride > 0 {
			sc = compTbl.scalars[gi*stride : (gi+1)*stride]
		}
		pb.appendRecordFast(km.hash, kb, sc, stride, recStrs, numStr, recSize)
	}
	pb.compactedCount = pb.count
	pb.compactedBytes = len(pb.buf)
	return nil
}

type dictEvalWorkerParts struct {
	parts          [dictEvalPartCount]dictEvalPartBuf
	cachedCapBytes int64
}

var dictEvalWorkerPartsPool sync.Pool // *dictEvalWorkerParts

func acquireDictEvalWorkerParts(perWorkerMemCap int64) *dictEvalWorkerParts {
	if p := dictEvalWorkerPartsPool.Get(); p != nil {
		wp := p.(*dictEvalWorkerParts)
		if perWorkerMemCap <= 0 || wp.cachedCapBytes <= perWorkerMemCap {
			var sum int64
			for i := range wp.parts {
				pb := &wp.parts[i]
				pb.buf = pb.buf[:0]
				pb.count = 0
				pb.compactedCount = 0
				pb.compactedBytes = 0
				pb.accounted = pb.approxBytes()
				sum += pb.accounted
			}
			wp.cachedCapBytes = sum
			return wp
		}
		dictEvalWorkerPartsPool.Put(wp)
	}
	return &dictEvalWorkerParts{}
}

func releaseDictEvalWorkerParts(wp *dictEvalWorkerParts) {
	if wp == nil {
		return
	}
	var total int64
	for i := range wp.parts {
		pb := &wp.parts[i]
		pb.buf = pb.buf[:0]
		pb.count = 0
		pb.compactedCount = 0
		pb.compactedBytes = 0
		pb.accounted = 0
		b := pb.approxBytes()
		if b > maxPooledDictEvalPartBuf {
			*pb = dictEvalPartBuf{}
			continue
		}
		total += b
	}
	if total > maxPooledColumnarSlabBytes {
		return
	}
	wp.cachedCapBytes = total
	dictEvalWorkerPartsPool.Put(wp)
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
	buckets      []uint32 // 0 = empty; (tag<<24)|idx with tag = (h>>50)&0xFF (clamped 0->1)
	keys         []sameDictKeyMeta
	keyArena     []byte
	scalars      []int64
	strMeta      []dictEvalStrMeta
	strArena     []byte
	scalarStride int
	numStrExt    int
	limit        int
	accounted    int64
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
	t.keys = t.keys[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strMeta = t.strMeta[:0]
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
		int64(cap(t.keyArena)) +
		int64(cap(t.scalars))*8 +
		int64(cap(t.strMeta))*16 +
		int64(cap(t.strArena))
}

func (t *dictEvalPhase2Table) reset() {
	clear(t.buckets)
	t.keys = t.keys[:0]
	t.keyArena = t.keyArena[:0]
	t.scalars = t.scalars[:0]
	t.strMeta = t.strMeta[:0]
	t.strArena = t.strArena[:0]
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

func (t *dictEvalPhase2Table) grow() {
	newCap := len(t.buckets) * 2
	newBuckets := make([]uint32, newCap)
	mask := uint64(newCap - 1)
	for i := range t.keys {
		h := t.keys[i].hash
		tagHi := uint32((h>>50)&0xFF) << 24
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

func (t *dictEvalPhase2Table) projectedBytesAfterInsert(addKeyLen int) int64 {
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
	if t.numStrExt > 0 && len(t.strMeta)+t.numStrExt > cap(t.strMeta) {
		smCap = max(smCap*2, int64(len(t.strMeta)+t.numStrExt))
	}
	return bLen*4 + kCap*16 + kaCap + scCap*8 + smCap*16 + int64(cap(t.strArena))
}

func (t *dictEvalPhase2Table) findOrInsert(
	b []byte,
	h uint64,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) (int, bool, error) {
	tagHi := uint32((h>>50)&0xFF) << 24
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

	if len(keys) >= dictEvalMaxGroupsPerTbl || uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
		return -1, false, ErrMemoryLimitExceeded
	}
	willGrow := len(keys) >= t.limit ||
		len(keys) >= cap(keys) ||
		len(keyArena)+len(b) > cap(keyArena) ||
		(t.scalarStride > 0 && len(t.scalars)+t.scalarStride > cap(t.scalars)) ||
		(t.numStrExt > 0 && len(t.strMeta)+t.numStrExt > cap(t.strMeta))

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

func (t *dictEvalPhase2Table) updateStrExt(
	gi, si int,
	isMax bool,
	val []byte,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	m := &t.strMeta[gi*t.numStrExt+si]
	pfx := bePrefix8(val)
	if m.len == dictEvalStrUnset {
		if uint64(len(t.strArena))+uint64(len(val)) > math.MaxUint32 {
			return ErrMemoryLimitExceeded
		}
		willGrow := len(t.strArena)+len(val) > cap(t.strArena)
		if willGrow && maxMem > 0 && curMem != nil {
			needCap := max(int64(cap(t.strArena))*2, int64(len(t.strArena)+len(val)))
			proj := t.approxBytes() - int64(cap(t.strArena)) + needCap
			if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
				return ErrMemoryLimitExceeded
			}
		}
		off := uint32(len(t.strArena))
		t.strArena = append(t.strArena, val...)
		m.off = off
		m.len = uint32(len(val))
		m.pfx = pfx
		if willGrow && curMem != nil {
			if curBytes := t.approxBytes(); curBytes > t.accounted {
				if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
					return ErrMemoryLimitExceeded
				}
				t.accounted = curBytes
			}
		}
		return nil
	}

	var better bool
	if !isMax {
		if pfx < m.pfx {
			better = true
		} else if pfx == m.pfx {
			better = compareBytesAfterPrefix8(val, t.strArena[m.off:m.off+m.len]) < 0
		}
	} else {
		if pfx > m.pfx {
			better = true
		} else if pfx == m.pfx {
			better = compareBytesAfterPrefix8(val, t.strArena[m.off:m.off+m.len]) > 0
		}
	}
	if !better {
		return nil
	}

	// In-place overwrite whenever the winning replacement fits inside the
	// existing slice span — avoids arena growth on repeated MIN/MAX updates.
	if uint32(len(val)) <= m.len {
		copy(t.strArena[m.off:m.off+uint32(len(val))], val)
		m.len = uint32(len(val))
		m.pfx = pfx
		return nil
	}
	if uint64(len(t.strArena))+uint64(len(val)) > math.MaxUint32 {
		return ErrMemoryLimitExceeded
	}
	willGrow := len(t.strArena)+len(val) > cap(t.strArena)
	if willGrow && maxMem > 0 && curMem != nil {
		needCap := max(int64(cap(t.strArena))*2, int64(len(t.strArena)+len(val)))
		proj := t.approxBytes() - int64(cap(t.strArena)) + needCap
		if proj > t.accounted && curMem.Load()+(proj-t.accounted) > maxMem {
			return ErrMemoryLimitExceeded
		}
	}
	off := uint32(len(t.strArena))
	t.strArena = append(t.strArena, val...)
	m.off = off
	m.len = uint32(len(val))
	m.pfx = pfx
	if willGrow && curMem != nil {
		if curBytes := t.approxBytes(); curBytes > t.accounted {
			if !tryReserveAtomicMem(curMem, peakMem, curBytes-t.accounted, maxMem) {
				return ErrMemoryLimitExceeded
			}
			t.accounted = curBytes
		}
	}
	return nil
}

func (t *dictEvalPhase2Table) consumeFlatBuf(
	buf []byte,
	count int,
	layout *dictEvalAggLayout,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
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

		gi, isNew, err := t.findOrInsert(kb, h, maxMem, curMem, peakMem)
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
				sPos += int(sl)
				if err := t.updateStrExt(gi, si, se.isMax, sb, maxMem, curMem, peakMem); err != nil {
					return err
				}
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
	dst[0] = StringBytesValue(t.keyArena[km.off : km.off+km.length])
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
				dst[1+se.aggIdx] = StringBytesValue(t.strArena[m.off : m.off+m.len])
			}
		}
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
var dictEvalPartForceDisable atomic.Bool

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

	isRegexp := plan.keyKind == dictEvalKeyRegexpReplace
	isFastURLHost := isRegexp && plan.keyExpr.fastURLHostExtract
	stride := layout.scalarStride
	numStr := layout.numStrExt
	hdrSize := 12 + stride*8 + numStr*4

	// Memory pressure watermark: only run compaction/shrinking when memory
	// approaches maxMem (75% watermark) or under tiny budgets (< 1 MiB), so
	// steady-state pooled buffers stay warm with near-zero allocations.
	pressureWatermark := (maxMem * 3) / 4
	tinyBudget := maxMem > 0 && maxMem < 1<<20

	var (
		scanCount        atomic.Int64
		curMem           atomic.Int64
		peakMem          atomic.Int64
		totalNullRows    atomic.Int64
		fallbackNeeded   atomic.Bool
		workerParts      = make([]*dictEvalWorkerParts, workers)
		workerCompTbls   = make([]*dictEvalPhase2Table, workers)
		workerLocals     = make([]*dictEvalLocalTable, workers)
		workerCodeCounts = make([][]int64, workers)
		workerSelRows    = make([][]int, workers)
		workerLutScratch = make([][]uint8, workers)
		workerLutTmp     = make([][]uint8, workers)
		workerRowArenas  = make([]ByteArena, workers)
	)

	perWorkerPoolCap := int64(0)
	if maxMem > 0 {
		perWorkerPoolCap = max(maxMem/(int64(workers)*2), 1)
	}
	for w := 0; w < workers; w++ {
		if tinyBudget {
			workerParts[w] = &dictEvalWorkerParts{}
			continue
		}
		wp := acquireDictEvalWorkerParts(perWorkerPoolCap)
		workerParts[w] = wp
		if wp.cachedCapBytes > 0 {
			if !tryReserveAtomicMem(&curMem, &peakMem, wp.cachedCapBytes, maxMem) {
				releaseDictEvalWorkerParts(wp)
				workerParts[w] = &dictEvalWorkerParts{}
			}
		}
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
		for w := range workerLutScratch {
			if workerLutScratch[w] != nil {
				releaseUint8Slab(workerLutScratch[w])
				workerLutScratch[w] = nil
			}
		}
		for w := range workerLutTmp {
			if workerLutTmp[w] != nil {
				releaseUint8Slab(workerLutTmp[w])
				workerLutTmp[w] = nil
			}
		}
		for w := range workerParts {
			releaseDictEvalWorkerParts(workerParts[w])
			workerParts[w] = nil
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
			capBudget = max(maxMem/int64(workers*4), 1)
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
			// Cannot allocate compactor: still shrink any over-provisioned buffers.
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
				_ = opb.compactInPlace(&layout, compTbl, maxMem, &curMem, &peakMem)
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
				_ = opb.compactInPlace(&layout, compTbl, maxMem, &curMem, &peakMem)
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
		partIdx := int(h >> dictEvalPartShift)
		pb := &wp.parts[partIdx]

		// Zero-alloc, zero-atomic fast path when pooled buffer already has room.
		if len(pb.buf)+recSize <= cap(pb.buf) {
			pb.appendRecordFast(h, keyBytes, recScalars, stride, recStrs, numStr, recSize)
			return nil
		}

		// Slow path: buffer needs to grow. Compact first if large or under pressure.
		uncompItems := pb.count - pb.compactedCount
		uncompBytes := len(pb.buf) - pb.compactedBytes
		underPressure := maxMem > 0 && (tinyBudget || curMem.Load() >= pressureWatermark)
		if uncompItems >= max(dictEvalPartCompactMin, pb.compactedCount) ||
			uncompBytes >= max(dictEvalPartCompactBytes, pb.compactedBytes) ||
			(underPressure && uncompItems > 0) {
			if compTbl, err := getCompTbl(workerID); err == nil {
				_ = pb.compactInPlace(&layout, compTbl, maxMem, &curMem, &peakMem)
				if underPressure {
					releaseCompTbl(workerID)
				}
			}
			if len(pb.buf)+recSize <= cap(pb.buf) {
				pb.appendRecordFast(h, keyBytes, recScalars, stride, recStrs, numStr, recSize)
				return nil
			}
		}

		if maxMem > 0 {
			proj := pb.projectedBytesAfterAppend(recSize)
			if proj > pb.accounted && curMem.Load()+(proj-pb.accounted) > maxMem {
				if err := compactAllWorkerParts(workerID, wp, partIdx); err != nil {
					return err
				}
				if len(pb.buf)+recSize <= cap(pb.buf) {
					pb.appendRecordFast(h, keyBytes, recScalars, stride, recStrs, numStr, recSize)
					return nil
				}
				proj = pb.projectedBytesAfterAppend(recSize)
				if proj > pb.accounted && curMem.Load()+(proj-pb.accounted) > maxMem {
					return ErrMemoryLimitExceeded
				}
			}
		}

		pb.appendRecordFast(h, keyBytes, recScalars, stride, recStrs, numStr, recSize)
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
	if hasFastFilter {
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
	if hasFastFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, workers, false)
	}
	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, collections.ColumnarBatchScanOptions{
		Workers:                       workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictRuneLens:          plan.hasLenAgg,
		PreFilterColumns:              preFilter.preFilterColumns(),
		PreFilter:                     preFilter.makePreFilterFn(ctx, &scanCount, maxScan, nil),
	}, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackNeeded.Load() {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if workerID < 0 || workerID >= workers {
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
				if cap(workerLutScratch[workerID]) < dictLen {
					if workerLutScratch[workerID] != nil {
						releaseUint8Slab(workerLutScratch[workerID])
					}
					workerLutScratch[workerID] = acquireUint8Slab(dictLen)
				} else {
					workerLutScratch[workerID] = workerLutScratch[workerID][:dictLen]
				}
				lut := workerLutScratch[workerID]
				if buildDictPredLUT(keyCol, &fastFilter[0], lut) == 0 {
					return nil
				}
				if len(fastFilter) > 1 {
					if cap(workerLutTmp[workerID]) < dictLen {
						if workerLutTmp[workerID] != nil {
							releaseUint8Slab(workerLutTmp[workerID])
						}
						workerLutTmp[workerID] = acquireUint8Slab(dictLen)
					} else {
						workerLutTmp[workerID] = workerLutTmp[workerID][:dictLen]
					}
					tmp := workerLutTmp[workerID]
					for pi := 1; pi < len(fastFilter); pi++ {
						if buildDictPredLUT(keyCol, &fastFilter[pi], tmp) == 0 {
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
				if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, selIn)
				} else {
					var ok bool
					matched, ok = evalColumnarDictFilterMask(batch, fastFilter, selIn, &workerLutScratch[workerID], cp.opts.NullSemantics)
					if !ok {
						fallbackNeeded.Store(true)
						return collections.ErrColumnQueryPlanUnsupported
					}
				}
				workerSelRows[workerID] = matched[:0]
				if len(matched) == 0 {
					return nil
				}
				filtered = true
			}
		}

		// Count active dict codes into pooled worker-private int64 slice.
		if cap(workerCodeCounts[workerID]) < dictLen {
			if workerCodeCounts[workerID] != nil {
				releaseInt64Slab(workerCodeCounts[workerID])
			}
			workerCodeCounts[workerID] = acquireInt64Slab(dictLen)
		} else {
			workerCodeCounts[workerID] = workerCodeCounts[workerID][:dictLen]
			clear(workerCodeCounts[workerID])
		}
		codeCounts := workerCodeCounts[workerID]
		codes := keyCol.DictCodes
		uDict := uint64(dictLen)
		keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
		var nullRows int64

		if filtered {
			if !keyNullable {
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
			vis := batch.Visible
			if !keyNullable && vis == nil {
				for _, c := range codes {
					if uint64(c) < uDict {
						codeCounts[c]++
					}
				}
			} else if !keyNullable {
				for r := 0; r < batch.Rows; r++ {
					if !vis[r] {
						continue
					}
					if c := codes[r]; uint64(c) < uDict {
						codeCounts[c]++
					}
				}
			} else {
				for r := 0; r < batch.Rows; r++ {
					if (vis != nil && !vis[r]) || columnarRowIsNullOrMissing(keyCol, r) {
						continue
					}
					if c := codes[r]; uint64(c) < uDict {
						codeCounts[c]++
					}
				}
			}
		} else {
			vis := batch.Visible
			if !keyNullable && vis == nil {
				for _, c := range codes {
					if uint64(c) < uDict {
						codeCounts[c]++
					} else {
						nullRows++
					}
				}
			} else {
				for r := 0; r < batch.Rows; r++ {
					if vis != nil && !vis[r] {
						continue
					}
					if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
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
		}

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

		wp := workerParts[workerID]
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
			for ci, cnt := range codeCounts {
				if cnt == 0 || (keyFilterLUT != nil && keyFilterLUT[ci] == 0) {
					continue
				}
				if ci&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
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
				kh := xxh3.Hash(rawBytes)
				if err := scatterRecord(workerID, wp, kh, rawBytes, recScalars, recStrs); err != nil {
					return err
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
				localBudget = max(maxMem/int64(workers*2), 1)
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

		rowArena := &workerRowArenas[workerID]
		for ci, cnt := range codeCounts {
			if cnt == 0 || (keyFilterLUT != nil && keyFilterLUT[ci] == 0) {
				continue
			}
			if ci&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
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
			if isFastURLHost {
				if host, ok := extractURLHostBytes(rawBytes); ok {
					keyBytes = host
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
				if !isFastURLHost {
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
					if !isFastURLHost {
						rowArena.Reset()
					}
					return err
				}
				if !isFastURLHost {
					rowArena.Reset()
				}
				continue
			}

			if stride > 0 {
				addDictEvalScalars(local.scalars[gi*stride:(gi+1)*stride], &layout, cnt, runeLen, isNew)
			}
			if numStr > 0 {
				rawPfx := bePrefix8(rawBytes)
				sBase := gi * numStr
				if isNew {
					for si := 0; si < numStr; si++ {
						local.strCodes[sBase+si] = int32(ci)
						local.strPrefix[sBase+si] = rawPfx
					}
				} else {
					for si, se := range layout.strExts {
						best := local.strCodes[sBase+si]
						bestPfx := local.strPrefix[sBase+si]
						if !se.isMax {
							if rawPfx < bestPfx {
								local.strCodes[sBase+si] = int32(ci)
								local.strPrefix[sBase+si] = rawPfx
							} else if rawPfx == bestPfx {
								var bestBytes []byte
								if hasFlat {
									bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
								} else if dictBytes != nil {
									bestBytes = dictBytes[best]
								} else {
									bestBytes = stringAsReadOnlyBytes(keyCol.Dict[best])
								}
								if compareBytesAfterPrefix8(rawBytes, bestBytes) < 0 {
									local.strCodes[sBase+si] = int32(ci)
								}
							}
						} else {
							if rawPfx > bestPfx {
								local.strCodes[sBase+si] = int32(ci)
								local.strPrefix[sBase+si] = rawPfx
							} else if rawPfx == bestPfx {
								var bestBytes []byte
								if hasFlat {
									bestBytes = dictArena[dictOffsets[best]:dictOffsets[best+1]]
								} else if dictBytes != nil {
									bestBytes = dictBytes[best]
								} else {
									bestBytes = stringAsReadOnlyBytes(keyCol.Dict[best])
								}
								if compareBytesAfterPrefix8(rawBytes, bestBytes) > 0 {
									local.strCodes[sBase+si] = int32(ci)
								}
							}
						}
					}
				}
			}
			if !isFastURLHost {
				rowArena.Reset()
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
				best := lStrCodes[gi]
				var sb []byte
				if best >= 0 {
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
				recStrs[0] = sb
				recSize := hdrSize + len(kb) + len(sb)
				pb := &wp.parts[km.hash>>dictEvalPartShift]
				if len(pb.buf)+recSize <= cap(pb.buf) && uint64(len(kb)) <= math.MaxUint32 && uint64(len(sb)) < dictEvalStrUnset {
					pb.appendRecordFast(km.hash, kb, sc, stride, recStrs, 1, recSize)
					continue
				}
			} else if numStr > 0 {
				sBase := gi * numStr
				for si := 0; si < numStr; si++ {
					best := lStrCodes[sBase+si]
					if best < 0 {
						recStrs[si] = nil
						continue
					}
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
		for w := 0; w < workers; w++ {
			_ = compactAllWorkerParts(w, workerParts[w], -1)
		}
	}

	// Identify non-empty partitions for Phase 2.
	var nonEmptyParts [dictEvalPartCount]int
	var partItemCounts [dictEvalPartCount]int
	nonEmptyCount := 0
	for p := 0; p < dictEvalPartCount; p++ {
		cnt := 0
		for w := 0; w < workers; w++ {
			cnt += workerParts[w].parts[p].count
		}
		if cnt > 0 {
			nonEmptyParts[nonEmptyCount] = p
			partItemCounts[p] = cnt
			nonEmptyCount++
		}
	}

	nullCount := totalNullRows.Load()
	if nonEmptyCount == 0 && nullCount == 0 {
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

			// Opportunistically pre-size buckets for this partition when budget permits.
			wantCap := pairHashCapForItems(items)
			if wantCap > 65536 {
				wantCap = 65536
			}
			if wantCap > len(tbl.buckets) {
				extra := int64(wantCap-len(tbl.buckets)) * 4
				if maxMem == 0 || (curMem.Load()+extra <= pressureWatermark && tryReserveAtomicMem(&curMem, &peakMem, extra, maxMem)) {
					tbl.ensureEmptyCap(wantCap)
					newBytes := tbl.approxBytes()
					if maxMem == 0 {
						if newBytes > tbl.accounted {
							tryReserveAtomicMem(&curMem, &peakMem, newBytes-tbl.accounted, 0)
							tbl.accounted = newBytes
						}
					} else {
						actual := tbl.accounted + extra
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

			// Stream every worker's flat byte buffer for partition p sequentially.
			for w := 0; w < workers; w++ {
				pb := &workerParts[w].parts[p]
				if pb.count == 0 {
					continue
				}
				if err := tbl.consumeFlatBuf(pb.buf, pb.count, &layout, maxMem, &curMem, &peakMem); err != nil {
					setPhase2Err(err)
					return
				}
				// Reclaim Phase-1 buffer only if oversized or under actual memory pressure.
				if pb.accounted > 0 && (pb.approxBytes() > maxPooledDictEvalPartBuf || (maxMem > 0 && curMem.Load() > pressureWatermark)) {
					curMem.Add(-pb.accounted)
					*pb = dictEvalPartBuf{}
				}
			}

			// Harvest groups from this L2 partition immediately.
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
				tbl.fillTupleBorrowed(gi, &layout, cp.opts.NullSemantics, cp.opts.ExactIntSumString, tupScratch)
				if cp.havingExpr != nil {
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
		combined = append(combined, nullTup)
	}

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
