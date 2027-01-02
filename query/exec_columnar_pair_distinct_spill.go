package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/zeebo/xxh3"
	"treedb.dev/collections"
	"treedb.dev/internal/queryspill"
)

const (
	// pairDistinctMinSpillBudgetBytes enforces fail-closed behavior for tiny
	// memory budgets (< 32 KiB) that cannot safely hold spill framing and a
	// minimal partition hash table.
	pairDistinctMinSpillBudgetBytes int64  = 32 << 10
	pairDistinctSpillDefaultParts          = 64
	pairDistinctSpillMaxOpenWriters        = 64
	pairDistinctSpillSubParts              = 16
	pairDistinctSpillSubTightParts         = 8
	pairDistinctSpillMaxDepth              = 5
	pairDistinctSpillNullKeyHash    uint64 = 0x9e3779b97f4a7c15
	pairDistinctSpillNullValHash    uint64 = 0xbf58476d1ce4e5b9

	// Wire flags for a spilled pair-distinct record.
	pairDistRecFlagKeyNull uint8 = 1 << 0
	pairDistRecFlagValNull uint8 = 1 << 1
	pairDistRecFlagValStr  uint8 = 1 << 2
	pairDistRecFlagHasSib  uint8 = 1 << 3
	pairDistRecFlagValOnly uint8 = 1 << 4
)

type pairDistinctSpillTelemetry struct {
	spilledBytes        int64
	spilledChunks       int64
	recursiveSplits     int64
	valSubSplits        int64
	partitionsProcessed int64
	rowsEmitted         int64
	sinkRows            int64
	peakMemBytes        int64
}

type pairDistinctSpillTestHooks struct {
	onSpillDir func(dir string)
	onComplete func(stats pairDistinctSpillTelemetry)
}

var pairDistinctSpillHooks atomic.Pointer[pairDistinctSpillTestHooks]

func mixPairDistHash(h uint64, depth int) uint64 {
	x := h ^ (uint64(depth)*0x9e3779b97f4a7c15 + 0x517cc1b727220a95)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

func newPairDistinctSpillStore(numParts, maxOpenWriters int, maxMem int64, curMem, peakMem *atomic.Int64, parentDir string) *queryspill.Store {
	return queryspill.NewWithMaxOpen(
		numParts,
		maxOpenWriters,
		maxMem,
		curMem,
		peakMem,
		parentDir,
		queryspill.WithErrMemoryLimit(ErrMemoryLimitExceeded),
		queryspill.WithTempDirPrefix("treedb-pairdist-spill-*"),
		queryspill.WithOnSpillDir(func(dir string) {
			if hooks := pairDistinctSpillHooks.Load(); hooks != nil && hooks.onSpillDir != nil {
				hooks.onSpillDir(dir)
			}
		}),
	)
}

func choosePairDistinctSpillLayout(workers int, maxMem int64) (p1Workers, numParts int, partBufCap int) {
	if workers < 1 {
		workers = 1
	}
	p1Workers = phase1ScatterWorkers(workers)
	numParts = pairDistinctSpillDefaultParts
	if maxMem > 0 {
		// Keep worker count bounded on very tight budgets so each worker gets
		// usable staging buffers without failing open before reading rows.
		maxW := int(maxMem / (64 << 10))
		if maxW < 1 {
			maxW = 1
		}
		if p1Workers > maxW {
			p1Workers = maxW
		}
		switch {
		case maxMem < 128<<10:
			numParts = 8
		case maxMem < 512<<10:
			numParts = 16
		case maxMem < 2<<20:
			numParts = 32
		default:
			numParts = pairDistinctSpillDefaultParts
		}
		// Keep chunk sizes well below maxMem/8 so queryspill ForEachChunk can
		// always reserve readerBuf + maxChunkBytes during Phase 2.
		perBuf := maxMem / (int64(p1Workers) * int64(numParts) * 4)
		if perBuf > maxMem/8 {
			perBuf = maxMem / 8
		}
		if perBuf > 32<<10 {
			perBuf = 32 << 10
		}
		if perBuf < 1024 {
			perBuf = 1024
		}
		partBufCap = int(perBuf)
		return p1Workers, numParts, partBufCap
	}
	return p1Workers, numParts, 32 << 10
}

type pairDistMemTracker struct {
	cur    *atomic.Int64
	peak   *atomic.Int64
	maxMem int64
}

func (m *pairDistMemTracker) reserve(delta int64) bool {
	if delta <= 0 {
		return true
	}
	return queryspill.TryReserveAtomicMem(m.cur, m.peak, delta, m.maxMem)
}

func (m *pairDistMemTracker) release(delta int64) {
	if delta > 0 && m.cur != nil {
		m.cur.Add(-delta)
	}
}

// pairDistSpillSchema describes the immutable column shape locked from the
// first non-empty batch.
type pairDistSpillSchema struct {
	keyKinds    []collections.ProjectedColumnKind
	sibKinds    []siblingAggKind
	valKind     collections.ProjectedColumnKind
	singleIntK  bool
	singleStrK  bool
	valIsStr    bool
	numSib      int
	siblingAggs []distinctSiblingAggSpec
	sem         NullSemantics
	exactIntSum bool
}

func (s *pairDistSpillSchema) encodeSibAggs(dst []byte, aggs []typedAggAccum, strArena []byte) ([]byte, error) {
	for si, sp := range s.siblingAggs {
		a := &aggs[si]
		switch s.sibKinds[si] {
		case sibKindCountOnly:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(a.count))
		case sibKindInt64:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(a.count))
			switch sp.op {
			case AggSum, AggAvg:
				dst = binary.LittleEndian.AppendUint64(dst, a.sumLo)
				dst = binary.LittleEndian.AppendUint64(dst, uint64(a.sumHi))
			default:
				dst = binary.LittleEndian.AppendUint64(dst, uint64(a.ext))
			}
		case sibKindFloat64:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(a.count))
			switch sp.op {
			case AggSum, AggAvg:
				dst = binary.LittleEndian.AppendUint64(dst, a.sumLo)
				dst = binary.LittleEndian.AppendUint64(dst, uint64(a.sumHi))
			default:
				dst = binary.LittleEndian.AppendUint64(dst, uint64(a.ext))
				if a.hasNaN {
					dst = append(dst, 1)
				} else {
					dst = append(dst, 0)
				}
			}
		case sibKindString:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(a.count))
			if a.count > 0 {
				off, ln := a.strRange()
				if uint64(off)+uint64(ln) > uint64(len(strArena)) {
					return nil, errors.New("query: corrupt sibling string agg offset")
				}
				dst = binary.LittleEndian.AppendUint32(dst, ln)
				dst = append(dst, strArena[off:off+ln]...)
			}
		default:
			return nil, collections.ErrColumnQueryPlanUnsupported
		}
	}
	return dst, nil
}

type pairDistDecodedRec struct {
	keyHash  uint64
	flags    uint8
	keyBytes []byte
	valInt64 int64
	valBytes []byte
	sibRaw   []byte // slice covering encoded sibling partials
	nextOff  int
}

func (s *pairDistSpillSchema) decodeRecord(chunk []byte, off int) (pairDistDecodedRec, error) {
	var rec pairDistDecodedRec
	n := len(chunk)
	if n-off < 9 {
		return rec, fmt.Errorf("query: truncated pair-distinct spill record header (%d bytes left)", n-off)
	}
	rec.keyHash = binary.LittleEndian.Uint64(chunk[off : off+8])
	rec.flags = chunk[off+8]
	pos := off + 9

	valOnly := (rec.flags & pairDistRecFlagValOnly) != 0
	keyNull := (rec.flags & pairDistRecFlagKeyNull) != 0
	valNull := (rec.flags & pairDistRecFlagValNull) != 0
	valStr := (rec.flags & pairDistRecFlagValStr) != 0
	hasSib := (rec.flags & pairDistRecFlagHasSib) != 0

	if !valOnly && !keyNull {
		if n-pos < 4 {
			return rec, errors.New("query: truncated pair-distinct spill key length")
		}
		kLen := int(binary.LittleEndian.Uint32(chunk[pos : pos+4]))
		pos += 4
		if kLen < 0 || n-pos < kLen {
			return rec, errors.New("query: truncated pair-distinct spill key bytes")
		}
		rec.keyBytes = chunk[pos : pos+kLen]
		pos += kLen
	}
	if !valNull {
		if valStr {
			if n-pos < 4 {
				return rec, errors.New("query: truncated pair-distinct spill val length")
			}
			vLen := int(binary.LittleEndian.Uint32(chunk[pos : pos+4]))
			pos += 4
			if vLen < 0 || n-pos < vLen {
				return rec, errors.New("query: truncated pair-distinct spill val bytes")
			}
			rec.valBytes = chunk[pos : pos+vLen]
			pos += vLen
		} else {
			if n-pos < 8 {
				return rec, errors.New("query: truncated pair-distinct spill int64 val")
			}
			rec.valInt64 = int64(binary.LittleEndian.Uint64(chunk[pos : pos+8]))
			pos += 8
		}
	}
	if hasSib && s.numSib > 0 {
		sibStart := pos
		for si, sp := range s.siblingAggs {
			switch s.sibKinds[si] {
			case sibKindCountOnly:
				if n-pos < 8 {
					return rec, errors.New("query: truncated pair-distinct count sib")
				}
				pos += 8
			case sibKindInt64:
				need := 16
				if sp.op == AggSum || sp.op == AggAvg {
					need = 24
				}
				if n-pos < need {
					return rec, errors.New("query: truncated pair-distinct int64 sib")
				}
				pos += need
			case sibKindFloat64:
				need := 17
				if sp.op == AggSum || sp.op == AggAvg {
					need = 24
				}
				if n-pos < need {
					return rec, errors.New("query: truncated pair-distinct float64 sib")
				}
				pos += need
			case sibKindString:
				if n-pos < 8 {
					return rec, errors.New("query: truncated pair-distinct str sib count")
				}
				cnt := int64(binary.LittleEndian.Uint64(chunk[pos : pos+8]))
				pos += 8
				if cnt > 0 {
					if n-pos < 4 {
						return rec, errors.New("query: truncated pair-distinct str sib len")
					}
					sl := int(binary.LittleEndian.Uint32(chunk[pos : pos+4]))
					pos += 4
					if sl < 0 || n-pos < sl {
						return rec, errors.New("query: truncated pair-distinct str sib bytes")
					}
					pos += sl
				}
			default:
				return rec, collections.ErrColumnQueryPlanUnsupported
			}
		}
		rec.sibRaw = chunk[sibStart:pos]
	}
	rec.nextOff = pos
	return rec, nil
}

func (s *pairDistSpillSchema) mergeSibRaw(
	sibRaw []byte,
	dstAggs []typedAggAccum,
	dstArena *[]byte,
	mem pairDistMemTracker,
) (bool, error) {
	if s.numSib == 0 || len(sibRaw) == 0 {
		return true, nil
	}
	pos := 0
	for si, sp := range s.siblingAggs {
		var src typedAggAccum
		var srcArena []byte
		switch s.sibKinds[si] {
		case sibKindCountOnly:
			src.count = int64(binary.LittleEndian.Uint64(sibRaw[pos : pos+8]))
			pos += 8
		case sibKindInt64:
			src.count = int64(binary.LittleEndian.Uint64(sibRaw[pos : pos+8]))
			pos += 8
			if sp.op == AggSum || sp.op == AggAvg {
				src.sumLo = binary.LittleEndian.Uint64(sibRaw[pos : pos+8])
				src.sumHi = int64(binary.LittleEndian.Uint64(sibRaw[pos+8 : pos+16]))
				pos += 16
			} else {
				src.ext = int64(binary.LittleEndian.Uint64(sibRaw[pos : pos+8]))
				pos += 8
			}
		case sibKindFloat64:
			src.count = int64(binary.LittleEndian.Uint64(sibRaw[pos : pos+8]))
			pos += 8
			if sp.op == AggSum || sp.op == AggAvg {
				src.sumLo = binary.LittleEndian.Uint64(sibRaw[pos : pos+8])
				src.sumHi = int64(binary.LittleEndian.Uint64(sibRaw[pos+8 : pos+16]))
				pos += 16
			} else {
				src.ext = int64(binary.LittleEndian.Uint64(sibRaw[pos : pos+8]))
				src.hasNaN = sibRaw[pos+8] != 0
				pos += 9
			}
		case sibKindString:
			src.count = int64(binary.LittleEndian.Uint64(sibRaw[pos : pos+8]))
			pos += 8
			if src.count > 0 {
				sl := binary.LittleEndian.Uint32(sibRaw[pos : pos+4])
				pos += 4
				srcArena = sibRaw[pos : pos+int(sl)]
				src.setStrRange(0, sl)
				pos += int(sl)
			}
		}
		if src.count == 0 {
			continue
		}
		safe, err := mergeTypedAgg(
			&dstAggs[si],
			&src,
			sp.op,
			s.sibKinds[si],
			dstArena,
			srcArena,
			s.sem,
			mem.maxMem,
			mem.cur,
			mem.peak,
		)
		if err != nil || !safe {
			return safe, err
		}
	}
	return true, nil
}

// pairDistBytesSet is an open-addressed set storing (gid, valHash, off, len)
// entries backed by a single flat byte arena for string distinct dedup.
type pairDistBytesSlot struct {
	gid     int32 // -1 = empty
	vLen    uint32
	vOff    uint32
	valHash uint64
}

type pairDistBytesSet struct {
	slots    []pairDistBytesSlot
	arena    []byte
	count    int
	limit    int
	slotMem  int64
	arenaMem int64
}

func (bs *pairDistBytesSet) release(mem pairDistMemTracker) {
	mem.release(bs.slotMem + bs.arenaMem)
	bs.slots = nil
	bs.arena = nil
	bs.count = 0
	bs.limit = 0
	bs.slotMem = 0
	bs.arenaMem = 0
}

func (bs *pairDistBytesSet) ensureInit(initCap int, mem pairDistMemTracker) error {
	if len(bs.slots) > 0 {
		return nil
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	need := int64(c) * 24
	if !mem.reserve(need) {
		return ErrMemoryLimitExceeded
	}
	bs.slots = make([]pairDistBytesSlot, c)
	for i := range bs.slots {
		bs.slots[i].gid = -1
	}
	bs.slotMem = need
	bs.limit = (c * 7) / 10
	return nil
}

func (bs *pairDistBytesSet) grow(mem pairDistMemTracker) error {
	newCap := len(bs.slots) * 2
	if newCap < 64 {
		newCap = 64
	}
	need := int64(newCap) * 24
	if !mem.reserve(need) {
		return ErrMemoryLimitExceeded
	}
	ns := make([]pairDistBytesSlot, newCap)
	for i := range ns {
		ns[i].gid = -1
	}
	mask := uint64(newCap - 1)
	for _, sl := range bs.slots {
		if sl.gid < 0 {
			continue
		}
		h := pairHash(int64(sl.gid), int64(sl.valHash))
		pos := h & mask
		for ns[pos].gid >= 0 {
			pos = (pos + 1) & mask
		}
		ns[pos] = sl
	}
	mem.release(bs.slotMem)
	bs.slots = ns
	bs.slotMem = need
	bs.limit = (newCap * 7) / 10
	return nil
}

func (bs *pairDistBytesSet) insert(gid int32, val []byte, valHash uint64, mem pairDistMemTracker) (bool, error) {
	if err := bs.ensureInit(64, mem); err != nil {
		return false, err
	}
	if bs.count >= bs.limit {
		if err := bs.grow(mem); err != nil {
			return false, err
		}
	}
	mask := uint64(len(bs.slots) - 1)
	pos := pairHash(int64(gid), int64(valHash)) & mask
	for {
		sl := &bs.slots[pos]
		if sl.gid < 0 {
			if uint64(len(bs.arena))+uint64(len(val)) > math.MaxUint32 {
				return false, ErrMemoryLimitExceeded
			}
			newLen := len(bs.arena) + len(val)
			if newLen > cap(bs.arena) {
				newCap := cap(bs.arena) * 2
				if newCap < 256 {
					newCap = 256
				}
				if newCap < newLen {
					newCap = newLen
				}
				delta := int64(newCap - cap(bs.arena))
				if !mem.reserve(delta) {
					return false, ErrMemoryLimitExceeded
				}
				na := make([]byte, len(bs.arena), newCap)
				copy(na, bs.arena)
				bs.arena = na
				bs.arenaMem = int64(newCap)
			}
			off := uint32(len(bs.arena))
			bs.arena = append(bs.arena, val...)
			*sl = pairDistBytesSlot{
				gid:     gid,
				vLen:    uint32(len(val)),
				vOff:    off,
				valHash: valHash,
			}
			bs.count++
			return true, nil
		}
		if sl.gid == gid && sl.valHash == valHash && int(sl.vLen) == len(val) &&
			bytes.Equal(bs.arena[sl.vOff:sl.vOff+sl.vLen], val) {
			return false, nil
		}
		pos = (pos + 1) & mask
	}
}

// pairDistPartTable aggregates one hash partition of spilled records in bounded
// memory with exact byte accounting.
type pairDistPartTable struct {
	schema pairDistSpillSchema
	mem    pairDistMemTracker

	// Group hash table: open-addressed slot indices (-1 = empty).
	buckets   []int32
	bucketMem int64
	// Parallel per-group metadata.
	keyHashes []uint64
	keyFlags  []uint8 // pairDistRecFlagKeyNull when null
	keyOffs   []uint32
	keyLens   []uint32
	distinctC []int64
	// First-value fast path (avoids hash set for single-distinct groups).
	firstKind []uint8 // 0=none, 1=inline firstI64/firstStr, 2=promoted to set
	firstI64  []int64
	firstSOff []uint32
	firstSLen []uint32
	metaMem   int64

	keyArena    []byte
	keyArenaMem int64

	aggs        []typedAggAccum
	aggMem      int64
	aggStrArena []byte

	i64Set    pairFlatSet
	i64SetMem int64
	strSet    pairDistBytesSet
}

func (t *pairDistPartTable) release() {
	t.mem.release(t.bucketMem + t.metaMem + t.keyArenaMem + t.aggMem + int64(cap(t.aggStrArena)) + t.i64SetMem)
	t.buckets = nil
	t.bucketMem = 0
	t.keyHashes = nil
	t.keyFlags = nil
	t.keyOffs = nil
	t.keyLens = nil
	t.distinctC = nil
	t.firstKind = nil
	t.firstI64 = nil
	t.firstSOff = nil
	t.firstSLen = nil
	t.metaMem = 0
	t.keyArena = nil
	t.keyArenaMem = 0
	t.aggs = nil
	t.aggMem = 0
	t.aggStrArena = nil
	t.i64Set.tags = nil
	t.i64Set.slots = nil
	t.i64Set.active = 0
	t.i64Set.count = 0
	t.i64Set.limit = 0
	t.i64SetMem = 0
	t.strSet.release(t.mem)
}

func (t *pairDistPartTable) ensureBuckets() error {
	if len(t.buckets) > 0 {
		return nil
	}
	c := 64
	need := int64(c) * 4
	if !t.mem.reserve(need) {
		return ErrMemoryLimitExceeded
	}
	t.buckets = make([]int32, c)
	for i := range t.buckets {
		t.buckets[i] = -1
	}
	t.bucketMem = need
	return nil
}

func (t *pairDistPartTable) growBuckets() error {
	newCap := len(t.buckets) * 2
	if newCap < 64 {
		newCap = 64
	}
	need := int64(newCap) * 4
	if !t.mem.reserve(need) {
		return ErrMemoryLimitExceeded
	}
	nb := make([]int32, newCap)
	for i := range nb {
		nb[i] = -1
	}
	mask := uint64(newCap - 1)
	for gi, kh := range t.keyHashes {
		pos := kh & mask
		for nb[pos] >= 0 {
			pos = (pos + 1) & mask
		}
		nb[pos] = int32(gi)
	}
	t.mem.release(t.bucketMem)
	t.buckets = nb
	t.bucketMem = need
	return nil
}

func (t *pairDistPartTable) appendArenaBytes(dst *[]byte, memTracked *int64, b []byte) (uint32, uint32, error) {
	if len(b) == 0 {
		return 0, 0, nil
	}
	if uint64(len(*dst))+uint64(len(b)) > math.MaxUint32 {
		return 0, 0, ErrMemoryLimitExceeded
	}
	newLen := len(*dst) + len(b)
	if newLen > cap(*dst) {
		newCap := cap(*dst) * 2
		if newCap < 128 {
			newCap = 128
		}
		if newCap < newLen {
			newCap = newLen
		}
		delta := int64(newCap - cap(*dst))
		if !t.mem.reserve(delta) {
			return 0, 0, ErrMemoryLimitExceeded
		}
		na := make([]byte, len(*dst), newCap)
		copy(na, *dst)
		*dst = na
		*memTracked = int64(newCap)
	}
	off := uint32(len(*dst))
	*dst = append(*dst, b...)
	return off, uint32(len(b)), nil
}

func (t *pairDistPartTable) groupBytes(gi int) ([]byte, bool) {
	if (t.keyFlags[gi] & pairDistRecFlagKeyNull) != 0 {
		return nil, true
	}
	off := t.keyOffs[gi]
	ln := t.keyLens[gi]
	return t.keyArena[off : off+ln], false
}

func (t *pairDistPartTable) findOrInsertGroup(keyHash uint64, keyNull bool, keyBytes []byte) (int, error) {
	if err := t.ensureBuckets(); err != nil {
		return 0, err
	}
	mask := uint64(len(t.buckets) - 1)
	pos := keyHash & mask
	for {
		gi := t.buckets[pos]
		if gi < 0 {
			break
		}
		if t.keyHashes[gi] == keyHash {
			gNull := (t.keyFlags[gi] & pairDistRecFlagKeyNull) != 0
			if keyNull && gNull {
				return int(gi), nil
			}
			if !keyNull && !gNull {
				off := t.keyOffs[gi]
				ln := t.keyLens[gi]
				if int(ln) == len(keyBytes) && bytes.Equal(t.keyArena[off:off+ln], keyBytes) {
					return int(gi), nil
				}
			}
		}
		pos = (pos + 1) & mask
	}
	if len(t.keyHashes)*10 >= len(t.buckets)*7 {
		if err := t.growBuckets(); err != nil {
			return 0, err
		}
		mask = uint64(len(t.buckets) - 1)
		pos = keyHash & mask
		for t.buckets[pos] >= 0 {
			pos = (pos + 1) & mask
		}
	}

	// Reserve per-group metadata delta (~58 bytes/group for int64 val, +8B for str).
	const baseEntryBytes = 8 + 1 + 4 + 4 + 8 + 1 + 8 + 4 + 4
	if !t.mem.reserve(baseEntryBytes) {
		return 0, ErrMemoryLimitExceeded
	}
	t.metaMem += baseEntryBytes

	var kOff, kLen uint32
	var kf uint8
	if keyNull {
		kf = pairDistRecFlagKeyNull
	} else {
		var err error
		kOff, kLen, err = t.appendArenaBytes(&t.keyArena, &t.keyArenaMem, keyBytes)
		if err != nil {
			return 0, err
		}
	}

	gi := len(t.keyHashes)
	if gi >= math.MaxInt32 {
		return 0, ErrMemoryLimitExceeded
	}
	if t.schema.numSib > 0 {
		sibBytes := int64(t.schema.numSib) * 40
		if !t.mem.reserve(sibBytes) {
			return 0, ErrMemoryLimitExceeded
		}
		t.aggMem += sibBytes
		for i := 0; i < t.schema.numSib; i++ {
			t.aggs = append(t.aggs, typedAggAccum{})
		}
	}
	t.keyHashes = append(t.keyHashes, keyHash)
	t.keyFlags = append(t.keyFlags, kf)
	t.keyOffs = append(t.keyOffs, kOff)
	t.keyLens = append(t.keyLens, kLen)
	t.distinctC = append(t.distinctC, 0)
	t.firstKind = append(t.firstKind, 0)
	t.firstI64 = append(t.firstI64, 0)
	t.firstSOff = append(t.firstSOff, 0)
	t.firstSLen = append(t.firstSLen, 0)
	t.buckets[pos] = int32(gi)
	return gi, nil
}

func (t *pairDistPartTable) addIntVal(gi int, v int64) error {
	switch t.firstKind[gi] {
	case 0:
		t.firstKind[gi] = 1
		t.firstI64[gi] = v
		t.distinctC[gi] = 1
		return nil
	case 1:
		if t.firstI64[gi] == v {
			return nil
		}
		if t.i64Set.active == 0 {
			if err := t.i64Set.resetFor(64, t.mem.maxMem, t.mem.cur, t.mem.peak, &t.i64SetMem); err != nil {
				return err
			}
		}
		if _, err := t.i64Set.insert(int64(gi), t.firstI64[gi], t.mem.maxMem, t.mem.cur, t.mem.peak, &t.i64SetMem); err != nil {
			return err
		}
		t.firstKind[gi] = 2
		inserted, err := t.i64Set.insert(int64(gi), v, t.mem.maxMem, t.mem.cur, t.mem.peak, &t.i64SetMem)
		if err != nil {
			return err
		}
		if inserted {
			t.distinctC[gi]++
		}
		return nil
	default:
		inserted, err := t.i64Set.insert(int64(gi), v, t.mem.maxMem, t.mem.cur, t.mem.peak, &t.i64SetMem)
		if err != nil {
			return err
		}
		if inserted {
			t.distinctC[gi]++
		}
		return nil
	}
}

func (t *pairDistPartTable) addStrVal(gi int, val []byte) error {
	vh := xxh3.Hash(val)
	if t.firstKind[gi] == 0 {
		inserted, err := t.strSet.insert(int32(gi), val, vh, t.mem)
		if err != nil {
			return err
		}
		t.firstKind[gi] = 2
		if inserted {
			t.distinctC[gi]++
		}
		return nil
	}
	inserted, err := t.strSet.insert(int32(gi), val, vh, t.mem)
	if err != nil {
		return err
	}
	if inserted {
		t.distinctC[gi]++
	}
	return nil
}

func (t *pairDistPartTable) fillTuple(gi int, dst []Value, numKeys int, p pairHashPlan, borrowed bool) {
	kb, isNull := t.groupBytes(gi)
	switch {
	case t.schema.singleIntK:
		if isNull {
			dst[0] = NullValue()
		} else {
			dst[0] = Int64Value(int64(binary.LittleEndian.Uint64(kb)))
		}
	case t.schema.singleStrK:
		if isNull {
			dst[0] = NullValue()
		} else if borrowed {
			dst[0] = StringBytesValue(kb)
		} else {
			cp := make([]byte, len(kb))
			copy(cp, kb)
			dst[0] = StringBytesValue(cp)
		}
	default:
		decodeMultiKeyValues(kb, dst[:numKeys], numKeys, borrowed)
	}
	dc := t.distinctC[gi]
	for _, ai := range p.distinctAggIdxs {
		dst[numKeys+ai] = Int64Value(dc)
	}
	if t.schema.numSib > 0 {
		base := gi * t.schema.numSib
		for si, sp := range p.siblingAggs {
			dst[numKeys+sp.aggIdx] = finalizeTypedAggValue(&t.aggs[base+si], sp.op, t.schema.sibKinds[si], t.aggStrArena, t.schema.sem, t.schema.exactIntSum, borrowed)
		}
	}
}

type pairDistSpillEmitter struct {
	cp           *CompiledPlan
	p            pairHashPlan
	schema       pairDistSpillSchema
	mem          pairDistMemTracker
	numKeys      int
	tupleCols    int
	useSink      bool
	useTopK      bool
	useDirectLim bool
	offset       int
	limit        int
	keep         int
	skipped      int
	groupSeq     int
	stop         bool
	scratch      *ExecutorScratch
	tupScratch   []Value
	keyScratch   []Value
	topK         []pairDistTopKEntry
	topKMem      int64
	tuples       [][]Value
	tupleMem     int64
	rowsEmitted  int64
	sinkRows     int64
	exactIntSum  bool
}

type pairDistTopKEntry struct {
	entryIdx int
	keys     []Value
	vals     []Value
	bytes    int64
}

func (e *pairDistSpillEmitter) worse(i, j int) bool {
	return e.cp.compareTopKGroup(e.topK[i].keys, e.topK[i].entryIdx, e.topK[j].keys, e.topK[j].entryIdx) > 0
}

func (e *pairDistSpillEmitter) siftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !e.worse(i, p) {
			break
		}
		e.topK[i], e.topK[p] = e.topK[p], e.topK[i]
		i = p
	}
}

func (e *pairDistSpillEmitter) siftDown(i int) {
	hn := len(e.topK)
	for {
		l := 2*i + 1
		if l >= hn {
			break
		}
		best := l
		if r := l + 1; r < hn && e.worse(r, l) {
			best = r
		}
		if !e.worse(best, i) {
			break
		}
		e.topK[i], e.topK[best] = e.topK[best], e.topK[i]
		i = best
	}
}

func (e *pairDistSpillEmitter) release() {
	e.mem.release(e.topKMem + e.tupleMem)
	e.topKMem = 0
	e.tupleMem = 0
	if e.scratch != nil {
		e.scratch.Release()
		e.scratch = nil
	}
}

func (e *pairDistSpillEmitter) emitGroup(fillBorrowed func([]Value), materializeOwned func() []Value) error {
	if e.stop {
		return nil
	}
	seq := e.groupSeq
	e.groupSeq++

	if e.cp.havingExpr != nil {
		fillBorrowed(e.tupScratch)
		ok, err := e.cp.havingExpr.EvalBool(e.tupScratch, RowMeta{}, &e.scratch.RowArena, e.schema.sem)
		e.scratch.RowArena.Reset()
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
	}

	if e.useDirectLim {
		if e.skipped < e.offset {
			e.skipped++
			return nil
		}
		if len(e.tuples) >= e.limit {
			return nil
		}
		owned := materializeOwned()
		rowBytes := tupleApproxBytes(owned)
		if !e.mem.reserve(rowBytes) {
			return ErrMemoryLimitExceeded
		}
		e.tupleMem += rowBytes
		e.tuples = append(e.tuples, owned)
		e.rowsEmitted++
		if e.cp.havingExpr == nil && len(e.tuples) >= e.limit {
			e.stop = true
		}
		return nil
	}

	if e.useSink {
		var vals []Value
		if len(e.cp.postProject) > 0 {
			fillBorrowed(e.tupScratch)
			vals = make([]Value, len(e.cp.postProject))
			for pi, pp := range e.cp.postProject {
				v, err := pp.expr.Eval(e.tupScratch, RowMeta{}, &e.scratch.RowArena, e.schema.sem)
				if err != nil {
					e.scratch.RowArena.Reset()
					return err
				}
				vals[pi] = CloneValueOwned(v)
				e.scratch.RowArena.Reset()
			}
		} else {
			vals = materializeOwned()
		}
		e.rowsEmitted++
		e.sinkRows++
		return e.cp.opts.GroupRowSink(Row{Columns: e.cp.outputCols, Values: vals})
	}

	if e.useTopK {
		fillBorrowed(e.tupScratch)
		for oi, ob := range e.cp.orderBy {
			v, err := ob.expr.Eval(e.tupScratch, RowMeta{}, &e.scratch.RowArena, e.schema.sem)
			if err != nil {
				e.scratch.RowArena.Reset()
				return err
			}
			e.keyScratch[oi] = v
		}
		if len(e.topK) < e.keep {
			keys := make([]Value, len(e.cp.orderBy))
			var entryBytes int64
			for oi := range keys {
				keys[oi] = CloneValueOwned(e.keyScratch[oi])
				entryBytes += ValueApproxBytes(keys[oi])
			}
			e.scratch.RowArena.Reset()
			vals := materializeOwned()
			entryBytes += tupleApproxBytes(vals)
			if !e.mem.reserve(entryBytes) {
				return ErrMemoryLimitExceeded
			}
			e.topKMem += entryBytes
			e.topK = append(e.topK, pairDistTopKEntry{entryIdx: seq, keys: keys, vals: vals, bytes: entryBytes})
			e.siftUp(len(e.topK) - 1)
			return nil
		}
		if e.cp.compareTopKGroup(e.keyScratch, seq, e.topK[0].keys, e.topK[0].entryIdx) < 0 {
			keys := make([]Value, len(e.cp.orderBy))
			var newBytes int64
			for oi := range keys {
				keys[oi] = CloneValueOwned(e.keyScratch[oi])
				newBytes += ValueApproxBytes(keys[oi])
			}
			e.scratch.RowArena.Reset()
			vals := materializeOwned()
			newBytes += tupleApproxBytes(vals)
			delta := newBytes - e.topK[0].bytes
			if delta > 0 && !e.mem.reserve(delta) {
				return ErrMemoryLimitExceeded
			}
			if delta < 0 {
				e.mem.release(-delta)
			}
			e.topKMem += delta
			e.topK[0] = pairDistTopKEntry{entryIdx: seq, keys: keys, vals: vals, bytes: newBytes}
			e.siftDown(0)
			return nil
		}
		e.scratch.RowArena.Reset()
		return nil
	}

	owned := materializeOwned()
	rowBytes := tupleApproxBytes(owned)
	if !e.mem.reserve(rowBytes) {
		return ErrMemoryLimitExceeded
	}
	e.tupleMem += rowBytes
	e.tuples = append(e.tuples, owned)
	e.rowsEmitted++
	return nil
}

func (e *pairDistSpillEmitter) finalize(ctx context.Context, stats *ExecutionStats) ([]Row, error) {
	if e.useSink {
		// GroupRowSink received all rows with zero retained QueryResult.Rows.
		return nil, nil
	}
	if e.useDirectLim {
		if len(e.tuples) == 0 {
			return nil, nil
		}
		return e.cp.emitGroupedRows(ctx, e.tuples, stats)
	}
	if e.useTopK {
		if len(e.topK) == 0 {
			return nil, nil
		}
		sort.Slice(e.topK, func(i, j int) bool {
			return e.cp.compareTopKGroup(e.topK[i].keys, e.topK[i].entryIdx, e.topK[j].keys, e.topK[j].entryIdx) < 0
		})
		if e.offset >= len(e.topK) {
			return nil, nil
		}
		h := e.topK[e.offset:]
		if len(h) > e.limit {
			h = h[:e.limit]
		}
		selected := make([][]Value, len(h))
		for i, item := range h {
			selected[i] = item.vals
		}
		e.rowsEmitted = int64(len(selected))
		return e.cp.emitGroupedRows(ctx, selected, stats)
	}
	if len(e.tuples) == 0 {
		return nil, nil
	}
	// Release emitter tuple accounting before finalizeGroupedTuples charges output []Row.
	// Clear havingExpr on a shallow plan copy because emitGroup already evaluated HAVING.
	e.mem.release(e.tupleMem)
	e.tupleMem = 0
	cpNoHaving := *e.cp
	cpNoHaving.havingExpr = nil
	return cpNoHaving.finalizeGroupedTuples(ctx, e.tuples, stats)
}

func tupleApproxBytes(vals []Value) int64 {
	// ValueApproxBytes already includes valueElemSize per element.
	var b int64
	for i := range vals {
		b += ValueApproxBytes(vals[i])
	}
	return b
}

// execColumnarPairDistinctSpill executes GROUP BY key... COUNT(DISTINCT val)
// with optional sibling aggregates using external hash-partitioned disk spill
// backed by internal/queryspill.Store.
func (cp *CompiledPlan) execColumnarPairDistinctSpill(
	ctx context.Context,
	p pairHashPlan,
	fastFilter []columnarFastPred,
	hasFastFilter bool,
	sameColDictFilter bool,
	zonePreds []collections.ColumnZonePredicate,
	dictReqs map[string]collections.ProjectedDictRequirement,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	return cp.execColumnarPairDistinctSpillWithPriorScan(
		ctx, p, fastFilter, hasFastFilter, sameColDictFilter, zonePreds, dictReqs, workers, maxMem, maxScan, 0, stats,
	)
}

func (cp *CompiledPlan) execColumnarPairDistinctSpillWithPriorScan(
	ctx context.Context,
	p pairHashPlan,
	fastFilter []columnarFastPred,
	hasFastFilter bool,
	sameColDictFilter bool,
	zonePreds []collections.ColumnZonePredicate,
	dictReqs map[string]collections.ProjectedDictRequirement,
	workers int,
	maxMem int64,
	maxScan int64,
	priorScanned int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if priorScanned < 0 {
		priorScanned = 0
	}
	if stats != nil && priorScanned > stats.RowsExamined {
		stats.RowsExamined = priorScanned
	}
	if maxScan > 0 && priorScanned > maxScan {
		return nil, true, ErrScanLimitExceeded
	}
	if maxMem > 0 && maxMem < pairDistinctMinSpillBudgetBytes {
		return nil, true, ErrMemoryLimitExceeded
	}
	p1Workers, numParts, partBufCap := choosePairDistinctSpillLayout(workers, maxMem)
	partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
	sem := cp.opts.NullSemantics

	var (
		usedMem atomic.Int64
		peakMem atomic.Int64
		mem     = pairDistMemTracker{cur: &usedMem, peak: &peakMem, maxMem: maxMem}
		tel     pairDistinctSpillTelemetry
	)

	spillStore := newPairDistinctSpillStore(numParts, pairDistinctSpillMaxOpenWriters, maxMem, &usedMem, &peakMem, "")
	defer spillStore.Close()

	type spillWorker struct {
		bufs        [][]byte
		recs        []int
		bufMem      []int64
		keyBuf      []byte
		keyBufMem   int64
		aggBuf      []typedAggAccum
		aggArena    []byte
		aggArenaMem int64
		selRows     []int
		selRowsMem  int64
		lut1        []uint8
		lut2        []uint8
	}
	const pairDistIntElemBytes = int64(4 << (^uint(0) >> 63))
	wsList := make([]*spillWorker, p1Workers)
	releaseWorker := func(w *spillWorker) {
		if w == nil {
			return
		}
		for pi := range w.bufs {
			mem.release(w.bufMem[pi])
			w.bufMem[pi] = 0
			w.bufs[pi] = nil
			w.recs[pi] = 0
		}
		if w.keyBufMem > 0 {
			mem.release(w.keyBufMem)
			w.keyBufMem = 0
		}
		if w.aggArenaMem > 0 {
			mem.release(w.aggArenaMem)
			w.aggArenaMem = 0
		}
		if w.selRowsMem > 0 {
			mem.release(w.selRowsMem)
			w.selRowsMem = 0
		}
		if w.selRows != nil {
			releaseSelRowsSlab(w.selRows)
			w.selRows = nil
		}
		w.lut1 = nil
		w.lut2 = nil
		w.keyBuf = nil
		w.aggBuf = nil
		w.aggArena = nil
	}
	defer func() {
		for i, w := range wsList {
			releaseWorker(w)
			wsList[i] = nil
		}
	}()

	var (
		scanCount   atomic.Int64
		schemaReady atomic.Bool
		schemaMu    sync.Mutex
		fallbackHit atomic.Bool
		schema      pairDistSpillSchema
	)
	scanCount.Store(priorScanned)

	flushWorkerPart := func(w *spillWorker, pi int) error {
		if w.recs[pi] == 0 || len(w.bufs[pi]) == 0 {
			return nil
		}
		err := spillStore.AppendChunk(pi, w.bufs[pi], w.recs[pi])
		w.bufs[pi] = w.bufs[pi][:0]
		w.recs[pi] = 0
		if err != nil {
			return err
		}
		return nil
	}
	flushWorkerLargest := func(w *spillWorker) error {
		bestPI := -1
		bestLen := 0
		for pi, b := range w.bufs {
			if w.recs[pi] > 0 && len(b) > bestLen {
				bestLen = len(b)
				bestPI = pi
			}
		}
		if bestPI < 0 {
			return nil
		}
		return flushWorkerPart(w, bestPI)
	}
	appendRec := func(w *spillWorker, pi int, rec []byte) error {
		if len(rec) > partBufCap {
			if err := flushWorkerPart(w, pi); err != nil {
				return err
			}
			// Oversized single record streams directly to spillStore.
			if maxMem > 0 && int64(len(rec)) > maxMem/2 {
				return ErrMemoryLimitExceeded
			}
			return spillStore.AppendChunk(pi, rec, 1)
		}
		if w.recs[pi] > 0 && len(w.bufs[pi])+len(rec) > partBufCap {
			if err := flushWorkerPart(w, pi); err != nil {
				return err
			}
		}
		need := len(w.bufs[pi]) + len(rec)
		if need > cap(w.bufs[pi]) {
			newCap := cap(w.bufs[pi]) * 2
			if newCap < 256 {
				newCap = 256
			}
			if newCap > partBufCap {
				newCap = partBufCap
			}
			if newCap < need {
				newCap = need
			}
			delta := int64(newCap - cap(w.bufs[pi]))
			if !mem.reserve(delta) {
				if err := flushWorkerLargest(w); err != nil {
					return err
				}
				if err := spillStore.DropWriterBuffers(); err != nil {
					return err
				}
				if !mem.reserve(delta) {
					return spillStore.AppendChunk(pi, rec, 1)
				}
			}
			nb := make([]byte, len(w.bufs[pi]), newCap)
			copy(nb, w.bufs[pi])
			w.bufs[pi] = nb
			w.bufMem[pi] = int64(newCap)
		}
		w.bufs[pi] = append(w.bufs[pi], rec...)
		w.recs[pi]++
		return nil
	}

	var filterOnlyCols []bool
	if hasFastFilter && len(zonePreds) > 0 {
		filterOnlyCols = computePairHashFilterOnlyColumns(cp, p, fastFilter, zonePreds)
	}
	var preFilter *columnarPreFilterSpec
	if hasFastFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, sem, p1Workers, false)
		preFilter.setMemoryBudget(&usedMem, maxMem)
		defer preFilter.release()
	}
	var (
		workerPartLUTs []columnarPartLUTCache
		sameColCaches  []sameColDictFilterCache
		selRowsBudget  int64
	)
	if maxMem > 0 {
		selRowsBudget = max(maxMem/int64(p1Workers*8), 4096)
	}
	if hasFastFilter {
		workerPartLUTs = make([]columnarPartLUTCache, p1Workers)
		for i := range workerPartLUTs {
			workerPartLUTs[i].setMemoryBudget(&usedMem, maxMem)
		}
		defer func() {
			for i := range workerPartLUTs {
				workerPartLUTs[i].release()
			}
		}()
		if sameColDictFilter {
			sameColCaches = make([]sameColDictFilterCache, p1Workers)
			for i := range sameColCaches {
				sameColCaches[i].setMemoryBudget(&usedMem, maxMem)
			}
			defer func() {
				for i := range sameColCaches {
					sameColCaches[i].release()
				}
			}()
		}
	}

	usePreFilterGranule := preFilter != nil
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       p1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		DictRequirements:              dictReqs,
		ZeroCopyGranules:              preFilter == nil,
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if usePreFilterGranule {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	}

	var recScratchMu sync.Pool

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if fallbackHit.Load() {
			return errUnnestEarlyStop
		}
		if workerID < 0 || workerID >= p1Workers {
			return collections.ErrColumnQueryPlanUnsupported
		}
		if batch.Rows == 0 {
			return nil
		}
		if !schemaReady.Load() {
			schemaMu.Lock()
			if !schemaReady.Load() && !fallbackHit.Load() {
				kk, sk, vk, singleI64, ok := classifyDistinctBatchSchemaWithValKind(batch, p, sem, true)
				if !ok {
					fallbackHit.Store(true)
					schemaMu.Unlock()
					return errUnnestEarlyStop
				}
				schema = pairDistSpillSchema{
					keyKinds:    kk,
					sibKinds:    sk,
					valKind:     vk,
					singleIntK:  singleI64,
					singleStrK:  len(p.keySlots) == 1 && kk[0] == collections.ProjectedColumnString,
					valIsStr:    vk == collections.ProjectedColumnString,
					numSib:      len(p.siblingAggs),
					siblingAggs: p.siblingAggs,
					sem:         sem,
					exactIntSum: cp.opts.ExactIntSumString,
				}
				schemaReady.Store(true)
			}
			schemaMu.Unlock()
			if fallbackHit.Load() {
				return errUnnestEarlyStop
			}
		}
		if !validateDistinctBatchSchemaWithValKind(batch, p, schema.keyKinds, schema.sibKinds, schema.valKind, sem) {
			fallbackHit.Store(true)
			return errUnnestEarlyStop
		}
		if preFilter == nil {
			if n := scanCount.Add(columnarBatchVisibleRows(batch)); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}

		w := wsList[workerID]
		if w == nil {
			w = &spillWorker{
				bufs:   make([][]byte, numParts),
				recs:   make([]int, numParts),
				bufMem: make([]int64, numParts),
			}
			if schema.numSib > 0 {
				w.aggBuf = make([]typedAggAccum, schema.numSib)
			}
			wsList[workerID] = w
		}

		var (
			matched        []int
			activeLUTs     [][]uint8
			activeOrder    []int
			directRowFilt  bool
			filterMode     dictKeyFilterMode
			filterLUT      []uint8
			filterCode     int64
			batchHasFilter bool
		)
		useSameCol := sameColDictFilter && schema.singleStrK
		if useSameCol {
			keyCol0 := &batch.Columns[p.keySlots[0]]
			if ((keyCol0.Valid != nil || keyCol0.Missing != nil) && sem != NullSemanticsSQL) || !isDictStringColumn(keyCol0, batch.Rows) {
				fallbackHit.Store(true)
				return errUnnestEarlyStop
			}
			var ferr error
			filterMode, filterCode, _, filterLUT, ferr = resolveSameColDictFilter(
				&sameColCaches[workerID], preFilter, workerID, batch, keyCol0, fastFilter, sem, &w.lut1, &w.lut2,
			)
			if ferr != nil {
				return ferr
			}
			if filterMode == dictFilterEmpty {
				return nil
			}
		} else if hasFastFilter && !allColumnarFastPredsAlwaysTrue(batch, fastFilter, sem) {
			batchHasFilter = true
			if w.selRows == nil && (maxMem <= 0 || maxMem >= 1<<20) {
				w.selRows = acquireSelRowsSlab(selRowsBudget)
			}
			if cLUTs, cOrder, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
				activeLUTs = cLUTs
				activeOrder = cOrder
			} else {
				luts, order, allTrue, impossible, ok := workerPartLUTs[workerID].evalActiveLUTs(batch, fastFilter, sem)
				if bErr := workerPartLUTs[workerID].takeBudgetErr(); bErr != nil {
					return bErr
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
				if maxMem > 0 && maxMem < 1<<20 {
					// Avoid allocating an unbudgeted full-batch matched []int slice
					// under tiny (< 1 MiB) budgets; evaluate active predicates per row.
					directRowFilt = true
				} else {
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, activeLUTs, activeOrder, w.selRows[:0])
					newCapBytes := int64(cap(matched)) * pairDistIntElemBytes
					if delta := newCapBytes - w.selRowsMem; delta > 0 {
						if !mem.reserve(delta) {
							w.selRows = matched[:0]
							return ErrMemoryLimitExceeded
						}
						w.selRowsMem = newCapBytes
					} else if newCapBytes < w.selRowsMem {
						mem.release(w.selRowsMem - newCapBytes)
						w.selRowsMem = newCapBytes
					}
					w.selRows = matched[:0]
					if len(matched) == 0 {
						return nil
					}
				}
			}
		}

		vCol := &batch.Columns[p.valSlot]
		valNullable := vCol.Valid != nil || vCol.Missing != nil
		var kCol0 *collections.ProjectedColumnSlice
		if schema.singleIntK || schema.singleStrK {
			kCol0 = &batch.Columns[p.keySlots[0]]
		}
		key0Nullable := kCol0 != nil && (kCol0.Valid != nil || kCol0.Missing != nil)

		var (
			recBuf    []byte
			recBufMem int64
		)
		if pb := recScratchMu.Get(); pb != nil {
			recBuf = (*pb.(*[]byte))[:0]
			if cb := int64(cap(recBuf)); cb > 0 && mem.reserve(cb) {
				recBufMem = cb
			} else {
				recBuf = nil
			}
		}
		defer func() {
			mem.release(recBufMem)
			if cap(recBuf) <= 64<<10 && recBuf != nil {
				b := recBuf[:0]
				recScratchMu.Put(&b)
			}
		}()

		emitRow := func(r int) error {
			var (
				keyNull  bool
				keyHash  uint64
				keyBytes []byte
			)
			switch {
			case schema.singleIntK:
				if key0Nullable && columnarRowIsNullOrMissing(kCol0, r) {
					keyNull = true
					keyHash = pairDistinctSpillNullKeyHash
				} else {
					var ktmp [8]byte
					binary.LittleEndian.PutUint64(ktmp[:], uint64(kCol0.Int64s[r]))
					if cap(w.keyBuf) < 8 {
						if delta := int64(8) - w.keyBufMem; delta > 0 {
							if !mem.reserve(delta) {
								return ErrMemoryLimitExceeded
							}
							w.keyBufMem = 8
						}
						w.keyBuf = make([]byte, 8)
					}
					w.keyBuf = w.keyBuf[:8]
					copy(w.keyBuf, ktmp[:])
					keyBytes = w.keyBuf
					keyHash = xxh3.Hash(keyBytes)
				}
			case schema.singleStrK:
				if key0Nullable && columnarRowIsNullOrMissing(kCol0, r) {
					keyNull = true
					keyHash = pairDistinctSpillNullKeyHash
				} else {
					b, ok := readColumnStringBytes(kCol0, r)
					if !ok {
						keyNull = true
						keyHash = pairDistinctSpillNullKeyHash
					} else {
						keyBytes = b
						keyHash = xxh3.Hash(b)
					}
				}
			default:
				// Pre-compute encoded multi-key byte size before copying into w.keyBuf.
				needKey := int64(0)
				for ki, slot := range p.keySlots {
					col := &batch.Columns[slot]
					if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
						needKey++
						continue
					}
					switch schema.keyKinds[ki] {
					case collections.ProjectedColumnInt64:
						needKey += 9
					case collections.ProjectedColumnString:
						b, ok := readColumnStringBytes(col, r)
						if !ok {
							needKey++
						} else {
							needKey += 5 + int64(len(b))
						}
					case collections.ProjectedColumnBool:
						needKey += 2
					default:
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
				}
				if uint64(needKey) > math.MaxUint32 || (maxMem > 0 && needKey > maxMem/2) {
					return ErrMemoryLimitExceeded
				}
				if needKey > w.keyBufMem {
					if !mem.reserve(needKey - w.keyBufMem) {
						return ErrMemoryLimitExceeded
					}
					w.keyBuf = make([]byte, 0, int(needKey))
					w.keyBufMem = needKey
				}
				var ok bool
				w.keyBuf, ok = encodeMultiKeyRow(w.keyBuf, batch, p.keySlots, schema.keyKinds, r)
				if !ok {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				keyBytes = w.keyBuf
				keyHash = xxh3.Hash(keyBytes)
			}

			var (
				valNull  bool
				valI64   int64
				valBytes []byte
			)
			if schema.valIsStr {
				if valNullable && columnarRowIsNullOrMissing(vCol, r) {
					valNull = true
				} else {
					b, ok := readColumnStringBytes(vCol, r)
					if !ok {
						valNull = true
					} else {
						valBytes = b
					}
				}
			} else {
				if valNullable && columnarRowIsNullOrMissing(vCol, r) {
					valNull = true
				} else {
					valI64 = vCol.Int64s[r]
				}
			}

			// Compute exact record size and required string-agg arena capacity
			// from borrowed column values BEFORE copying into w.aggArena or recBuf.
			estRec := uint64(9)
			if !keyNull {
				if uint64(len(keyBytes)) > math.MaxUint32 {
					return ErrMemoryLimitExceeded
				}
				estRec += 4 + uint64(len(keyBytes))
			}
			if !valNull {
				if schema.valIsStr {
					if uint64(len(valBytes)) > math.MaxUint32 {
						return ErrMemoryLimitExceeded
					}
					estRec += 4 + uint64(len(valBytes))
				} else {
					estRec += 8
				}
			}
			var needAggArena uint64
			for si, sp := range p.siblingAggs {
				if sp.op == AggCountStar {
					estRec += 8
					continue
				}
				col := &batch.Columns[sp.colSlot]
				isNull := (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r])
				switch schema.sibKinds[si] {
				case sibKindCountOnly:
					estRec += 8
				case sibKindInt64:
					if sp.op == AggSum || sp.op == AggAvg {
						estRec += 24
					} else {
						estRec += 16
					}
				case sibKindFloat64:
					if sp.op == AggSum || sp.op == AggAvg {
						estRec += 24
					} else {
						estRec += 17
					}
				case sibKindString:
					estRec += 8
					if !isNull {
						sb, ok := readColumnStringBytes(col, r)
						if ok {
							if uint64(len(sb)) > math.MaxUint32 {
								return ErrMemoryLimitExceeded
							}
							estRec += 4 + uint64(len(sb))
							needAggArena += uint64(len(sb))
						}
					}
				}
			}
			if estRec > math.MaxUint32 || needAggArena > math.MaxUint32 {
				return ErrMemoryLimitExceeded
			}
			if maxMem > 0 && (int64(estRec) > maxMem/2 || int64(needAggArena) > maxMem/2) {
				return ErrMemoryLimitExceeded
			}
			if int64(needAggArena) > w.aggArenaMem {
				delta := int64(needAggArena) - w.aggArenaMem
				if !mem.reserve(delta) {
					return ErrMemoryLimitExceeded
				}
				w.aggArena = make([]byte, 0, int(needAggArena))
				w.aggArenaMem = int64(needAggArena)
			}
			if int64(estRec) > recBufMem {
				delta := int64(estRec) - recBufMem
				if !mem.reserve(delta) {
					return ErrMemoryLimitExceeded
				}
				recBuf = make([]byte, 0, int(estRec))
				recBufMem = int64(estRec)
			}

			if schema.numSib > 0 {
				for si := range w.aggBuf {
					w.aggBuf[si] = typedAggAccum{}
				}
				w.aggArena = w.aggArena[:0]
				safe, uerr := updateTypedAggsRow(batch, p.siblingAggs, schema.sibKinds, w.aggBuf, &w.aggArena, r, sem, 0, nil, nil)
				if uerr != nil {
					return uerr
				}
				if !safe {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
			}

			var flags uint8
			if keyNull {
				flags |= pairDistRecFlagKeyNull
			}
			if valNull {
				flags |= pairDistRecFlagValNull
			} else if schema.valIsStr {
				flags |= pairDistRecFlagValStr
			}
			if schema.numSib > 0 {
				flags |= pairDistRecFlagHasSib
			}

			recBuf = recBuf[:0]
			recBuf = binary.LittleEndian.AppendUint64(recBuf, keyHash)
			recBuf = append(recBuf, flags)
			if !keyNull {
				recBuf = binary.LittleEndian.AppendUint32(recBuf, uint32(len(keyBytes)))
				recBuf = append(recBuf, keyBytes...)
			}
			if !valNull {
				if schema.valIsStr {
					recBuf = binary.LittleEndian.AppendUint32(recBuf, uint32(len(valBytes)))
					recBuf = append(recBuf, valBytes...)
				} else {
					recBuf = binary.LittleEndian.AppendUint64(recBuf, uint64(valI64))
				}
			}
			if schema.numSib > 0 {
				var eErr error
				recBuf, eErr = schema.encodeSibAggs(recBuf, w.aggBuf, w.aggArena)
				if eErr != nil {
					return eErr
				}
			}

			pi := int(keyHash >> partShift)
			return appendRec(w, pi, recBuf)
		}

		if useSameCol {
			uDict := uint64(dictColumnLen(kCol0))
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if (vis != nil && !vis[r]) || (key0Nullable && columnarRowIsNullOrMissing(kCol0, r)) {
					continue
				}
				c, ok := colDictCodeAt(kCol0, r)
				if !ok {
					continue
				}
				switch filterMode {
				case dictFilterSingleExcl:
					if c == filterCode || uint64(c) >= uDict {
						continue
					}
				case dictFilterSingleIncl:
					if c != filterCode {
						continue
					}
				case dictFilterAll:
					if uint64(c) >= uDict {
						continue
					}
				default:
					if uint64(c) >= uDict || filterLUT[c] == 0 {
						continue
					}
				}
				if err := emitRow(r); err != nil {
					return err
				}
				if r&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		} else if directRowFilt {
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				match := true
				for _, fi := range activeOrder {
					var lut []uint8
					if fi < len(activeLUTs) {
						lut = activeLUTs[fi]
					}
					if !rowMatchesColumnarFastPred(batch, &fastFilter[fi], lut, r) {
						match = false
						break
					}
				}
				if !match {
					continue
				}
				if err := emitRow(r); err != nil {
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
				if err := emitRow(r); err != nil {
					return err
				}
				if i&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		} else {
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				if err := emitRow(r); err != nil {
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
		if stats != nil {
			stats.RowsExamined = scanCount.Load()
		}
		return nil, true, err
	}
	if fallbackHit.Load() {
		if stats != nil {
			stats.RowsExamined = scanCount.Load()
		}
		return nil, false, nil
	}

	// Flush all worker staging buffers into spillStore and release Phase-1 RAM.
	for _, w := range wsList {
		if w == nil {
			continue
		}
		for pi := 0; pi < numParts; pi++ {
			if err := flushWorkerPart(w, pi); err != nil {
				return nil, true, err
			}
		}
		releaseWorker(w)
	}
	for i := range workerPartLUTs {
		workerPartLUTs[i].release()
	}
	for i := range sameColCaches {
		sameColCaches[i].release()
	}
	if preFilter != nil {
		preFilter.release()
	}
	if err := spillStore.DropWriterBuffers(); err != nil {
		return nil, true, err
	}
	if err := spillStore.SealForRead(); err != nil {
		if stats != nil {
			stats.RowsExamined = scanCount.Load()
		}
		return nil, true, err
	}

	totalScanned := scanCount.Load()
	if stats != nil {
		stats.RowsExamined = totalScanned
	}
	if maxScan > 0 && totalScanned > maxScan {
		return nil, true, ErrScanLimitExceeded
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

	numKeys := len(cp.groupKeys)
	tupleCols := numKeys + len(cp.groupAggs)
	offset := cp.plan.Offset
	if offset < 0 {
		offset = 0
	}
	emitter := &pairDistSpillEmitter{
		cp:          cp,
		p:           p,
		schema:      schema,
		mem:         mem,
		numKeys:     numKeys,
		tupleCols:   tupleCols,
		offset:      offset,
		limit:       cp.plan.Limit,
		exactIntSum: cp.opts.ExactIntSumString,
		scratch:     AcquireExecutorScratch(maxMem),
		tupScratch:  make([]Value, tupleCols),
	}
	defer emitter.release()

	switch {
	case !cp.plan.Distinct && len(cp.orderBy) == 0 && cp.plan.Limit == 0 && cp.plan.Offset == 0 && cp.opts.GroupRowSink != nil:
		emitter.useSink = true
	case !cp.plan.Distinct && len(cp.orderBy) > 0 && cp.plan.Limit > 0:
		emitter.useTopK = true
		emitter.keep = offset + cp.plan.Limit
		if emitter.keep < cp.plan.Limit { // overflow guard
			emitter.keep = math.MaxInt
		}
		emitter.keyScratch = make([]Value, len(cp.orderBy))
	case !cp.plan.Distinct && len(cp.orderBy) == 0 && cp.plan.Limit > 0:
		emitter.useDirectLim = true
	}

	var totalGroups int64
	var readScratch []byte

	// processHotKeyValPart deduplicates a single hot group key's non-null distinct
	// values partitioned by valHash into child store sub-partitions.
	var countValOnlyPart func(store *queryspill.Store, pi int, depth int) (int64, error)
	countValOnlyPart = func(store *queryspill.Store, pi int, depth int) (int64, error) {
		if !store.HasSpilled(pi) || store.PartitionRecCount(pi) == 0 {
			store.ReleasePartition(pi)
			return 0, nil
		}
		var (
			i64Set    pairFlatSet
			i64Mem    int64
			strSet    pairDistBytesSet
			distinctC int64
		)
		streamErr := store.ForEachChunk(ctx, pi, &readScratch, func(chunk []byte, _ int) error {
			pos := 0
			for pos < len(chunk) {
				rec, err := schema.decodeRecord(chunk, pos)
				if err != nil {
					return err
				}
				pos = rec.nextOff
				if (rec.flags & pairDistRecFlagValNull) != 0 {
					continue
				}
				if schema.valIsStr {
					inserted, err := strSet.insert(0, rec.valBytes, rec.keyHash, mem)
					if err != nil {
						return err
					}
					if inserted {
						distinctC++
					}
				} else {
					if i64Set.active == 0 {
						if err := i64Set.resetFor(64, maxMem, &usedMem, &peakMem, &i64Mem); err != nil {
							return err
						}
					}
					inserted, err := i64Set.insert(0, rec.valInt64, maxMem, &usedMem, &peakMem, &i64Mem)
					if err != nil {
						return err
					}
					if inserted {
						distinctC++
					}
				}
			}
			return nil
		})
		mem.release(i64Mem)
		i64Set.tags = nil
		i64Set.slots = nil
		strSet.release(mem)

		if streamErr == nil {
			store.ReleasePartition(pi)
			return distinctC, nil
		}
		if !errors.Is(streamErr, ErrMemoryLimitExceeded) || depth >= pairDistinctSpillMaxDepth {
			return 0, streamErr
		}

		// Recursively sub-partition distinct values by re-mixed valHash.
		subParts := pairDistinctSpillSubParts
		if maxMem > 0 && maxMem < 256<<10 {
			subParts = pairDistinctSpillSubTightParts
		}
		subShift := uint(64 - bits.TrailingZeros(uint(subParts)))
		child := newPairDistinctSpillStore(subParts, subParts, maxMem, &usedMem, &peakMem, store.Dir())
		defer child.Close()
		tel.valSubSplits++

		var (
			encBuf    []byte
			encBufMem int64
		)
		defer func() { mem.release(encBufMem) }()
		err := store.ForEachChunk(ctx, pi, &readScratch, func(chunk []byte, _ int) error {
			pos := 0
			for pos < len(chunk) {
				rec, err := schema.decodeRecord(chunk, pos)
				if err != nil {
					return err
				}
				pos = rec.nextOff
				if (rec.flags & pairDistRecFlagValNull) != 0 {
					continue
				}
				vh := mixPairDistHash(rec.keyHash, depth+1)
				subIdx := int(vh >> subShift)
				encBuf = encBuf[:0]
				encBuf = binary.LittleEndian.AppendUint64(encBuf, vh)
				flags := pairDistRecFlagValOnly
				if schema.valIsStr {
					flags |= pairDistRecFlagValStr
				}
				encBuf = append(encBuf, flags)
				if schema.valIsStr {
					encBuf = binary.LittleEndian.AppendUint32(encBuf, uint32(len(rec.valBytes)))
					encBuf = append(encBuf, rec.valBytes...)
				} else {
					encBuf = binary.LittleEndian.AppendUint64(encBuf, uint64(rec.valInt64))
				}
				if nc := int64(cap(encBuf)); nc > encBufMem {
					if !mem.reserve(nc - encBufMem) {
						return ErrMemoryLimitExceeded
					}
					encBufMem = nc
				}
				if err := child.AppendChunk(subIdx, encBuf, 1); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
		store.ReleasePartition(pi)
		if err := child.DropWriterBuffers(); err != nil {
			return 0, err
		}
		if err := child.SealForRead(); err != nil {
			return 0, err
		}
		var sum int64
		for si := 0; si < subParts; si++ {
			c, err := countValOnlyPart(child, si, depth+1)
			if err != nil {
				return 0, err
			}
			sum += c
		}
		return sum, nil
	}

	var processPartition func(store *queryspill.Store, pi int, depth int) error
	processPartition = func(store *queryspill.Store, pi int, depth int) error {
		if emitter.stop {
			store.ReleasePartition(pi)
			return nil
		}
		if !store.HasSpilled(pi) || store.PartitionRecCount(pi) == 0 {
			store.ReleasePartition(pi)
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		tbl := pairDistPartTable{schema: schema, mem: mem}
		streamErr := store.ForEachChunk(ctx, pi, &readScratch, func(chunk []byte, _ int) error {
			pos := 0
			for pos < len(chunk) {
				rec, err := schema.decodeRecord(chunk, pos)
				if err != nil {
					return err
				}
				pos = rec.nextOff
				keyNull := (rec.flags & pairDistRecFlagKeyNull) != 0
				gi, err := tbl.findOrInsertGroup(rec.keyHash, keyNull, rec.keyBytes)
				if err != nil {
					return err
				}
				if schema.numSib > 0 {
					base := gi * schema.numSib
					safe, err := schema.mergeSibRaw(rec.sibRaw, tbl.aggs[base:base+schema.numSib], &tbl.aggStrArena, mem)
					if err != nil {
						return err
					}
					if !safe {
						return collections.ErrColumnQueryPlanUnsupported
					}
				}
				if (rec.flags & pairDistRecFlagValNull) == 0 {
					if schema.valIsStr {
						if err := tbl.addStrVal(gi, rec.valBytes); err != nil {
							return err
						}
					} else {
						if err := tbl.addIntVal(gi, rec.valInt64); err != nil {
							return err
						}
					}
				}
			}
			return nil
		})

		if streamErr == nil {
			tel.partitionsProcessed++
			nGroups := len(tbl.keyHashes)
			totalGroups += int64(nGroups)
			var emitErr error
			for gi := 0; gi < nGroups && !emitter.stop; gi++ {
				if gi&1023 == 0 {
					if err := ctx.Err(); err != nil {
						emitErr = err
						break
					}
				}
				gIdx := gi
				if err := emitter.emitGroup(
					func(dst []Value) { tbl.fillTuple(gIdx, dst, numKeys, p, true) },
					func() []Value {
						row := make([]Value, tupleCols)
						tbl.fillTuple(gIdx, row, numKeys, p, false)
						return row
					},
				); err != nil {
					emitErr = err
					break
				}
			}
			tbl.release()
			store.ReleasePartition(pi)
			return emitErr
		}
		tbl.release()

		if !errors.Is(streamErr, ErrMemoryLimitExceeded) || depth >= pairDistinctSpillMaxDepth {
			return streamErr
		}

		// Recursive sub-partitioning: re-hash by keyHash; if all records share
		// one single hot group key, switch to value-hash sub-partitioning!
		subParts := pairDistinctSpillSubParts
		if maxMem > 0 && maxMem < 256<<10 {
			subParts = pairDistinctSpillSubTightParts
		}
		subShift := uint(64 - bits.TrailingZeros(uint(subParts)))
		child := newPairDistinctSpillStore(subParts, subParts, maxMem, &usedMem, &peakMem, store.Dir())
		defer child.Close()
		tel.recursiveSplits++

		var (
			hasFirst    bool
			firstNull   bool
			firstKey    []byte
			firstKeyMem int64
			multiKey    bool
			singleAggs  []typedAggAccum
			singleStr   []byte
			encBuf      []byte
			encBufMem   int64
		)
		defer func() {
			if cap(singleStr) > 0 {
				mem.release(int64(cap(singleStr)))
				singleStr = nil
			}
			mem.release(firstKeyMem + encBufMem)
			firstKeyMem = 0
			encBufMem = 0
		}()
		if schema.numSib > 0 {
			singleAggs = make([]typedAggAccum, schema.numSib)
		}

		err := store.ForEachChunk(ctx, pi, &readScratch, func(chunk []byte, _ int) error {
			pos := 0
			for pos < len(chunk) {
				rec, err := schema.decodeRecord(chunk, pos)
				if err != nil {
					return err
				}
				pos = rec.nextOff
				keyNull := (rec.flags & pairDistRecFlagKeyNull) != 0
				if !hasFirst {
					hasFirst = true
					firstNull = keyNull
					if !keyNull {
						firstKey = append(firstKey[:0], rec.keyBytes...)
						if nc := int64(cap(firstKey)); nc > firstKeyMem {
							if !mem.reserve(nc - firstKeyMem) {
								return ErrMemoryLimitExceeded
							}
							firstKeyMem = nc
						}
					}
				} else if !multiKey {
					if keyNull != firstNull || (!keyNull && !bytes.Equal(firstKey, rec.keyBytes)) {
						multiKey = true
					}
				}
				if !multiKey && schema.numSib > 0 {
					safe, err := schema.mergeSibRaw(rec.sibRaw, singleAggs, &singleStr, mem)
					if err != nil {
						return err
					}
					if !safe {
						return collections.ErrColumnQueryPlanUnsupported
					}
				}
				nkHash := mixPairDistHash(rec.keyHash, depth+1)
				subIdx := int(nkHash >> subShift)
				encBuf = encBuf[:0]
				encBuf = binary.LittleEndian.AppendUint64(encBuf, nkHash)
				encBuf = append(encBuf, rec.flags)
				if !keyNull {
					encBuf = binary.LittleEndian.AppendUint32(encBuf, uint32(len(rec.keyBytes)))
					encBuf = append(encBuf, rec.keyBytes...)
				}
				if (rec.flags & pairDistRecFlagValNull) == 0 {
					if schema.valIsStr {
						encBuf = binary.LittleEndian.AppendUint32(encBuf, uint32(len(rec.valBytes)))
						encBuf = append(encBuf, rec.valBytes...)
					} else {
						encBuf = binary.LittleEndian.AppendUint64(encBuf, uint64(rec.valInt64))
					}
				}
				if (rec.flags&pairDistRecFlagHasSib) != 0 && len(rec.sibRaw) > 0 {
					encBuf = append(encBuf, rec.sibRaw...)
				}
				if nc := int64(cap(encBuf)); nc > encBufMem {
					if !mem.reserve(nc - encBufMem) {
						return ErrMemoryLimitExceeded
					}
					encBufMem = nc
				}
				if err := child.AppendChunk(subIdx, encBuf, 1); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		store.ReleasePartition(pi)
		if err := child.DropWriterBuffers(); err != nil {
			return err
		}
		if err := child.SealForRead(); err != nil {
			return err
		}

		if !multiKey && hasFirst {
			// Single hot group key! Stream values into a valHash-partitioned store.
			valChild := newPairDistinctSpillStore(subParts, subParts, maxMem, &usedMem, &peakMem, child.Dir())
			defer valChild.Close()
			tel.valSubSplits++

			for si := 0; si < subParts; si++ {
				if !child.HasSpilled(si) {
					continue
				}
				err := child.ForEachChunk(ctx, si, &readScratch, func(chunk []byte, _ int) error {
					pos := 0
					for pos < len(chunk) {
						rec, err := schema.decodeRecord(chunk, pos)
						if err != nil {
							return err
						}
						pos = rec.nextOff
						if (rec.flags & pairDistRecFlagValNull) != 0 {
							continue
						}
						var vh uint64
						if schema.valIsStr {
							vh = xxh3.Hash(rec.valBytes)
						} else {
							var vtmp [8]byte
							binary.LittleEndian.PutUint64(vtmp[:], uint64(rec.valInt64))
							vh = xxh3.Hash(vtmp[:])
						}
						vIdx := int(vh >> subShift)
						encBuf = encBuf[:0]
						encBuf = binary.LittleEndian.AppendUint64(encBuf, vh)
						flags := pairDistRecFlagValOnly
						if schema.valIsStr {
							flags |= pairDistRecFlagValStr
						}
						encBuf = append(encBuf, flags)
						if schema.valIsStr {
							encBuf = binary.LittleEndian.AppendUint32(encBuf, uint32(len(rec.valBytes)))
							encBuf = append(encBuf, rec.valBytes...)
						} else {
							encBuf = binary.LittleEndian.AppendUint64(encBuf, uint64(rec.valInt64))
						}
						if nc := int64(cap(encBuf)); nc > encBufMem {
							if !mem.reserve(nc - encBufMem) {
								return ErrMemoryLimitExceeded
							}
							encBufMem = nc
						}
						if err := valChild.AppendChunk(vIdx, encBuf, 1); err != nil {
							return err
						}
					}
					return nil
				})
				child.ReleasePartition(si)
				if err != nil {
					return err
				}
			}
			if err := valChild.DropWriterBuffers(); err != nil {
				return err
			}
			if err := valChild.SealForRead(); err != nil {
				return err
			}
			var distinctCnt int64
			for vi := 0; vi < subParts; vi++ {
				c, err := countValOnlyPart(valChild, vi, depth+1)
				if err != nil {
					return err
				}
				distinctCnt += c
			}
			totalGroups++
			fillHot := func(dst []Value, borrowed bool) {
				switch {
				case schema.singleIntK:
					if firstNull {
						dst[0] = NullValue()
					} else {
						dst[0] = Int64Value(int64(binary.LittleEndian.Uint64(firstKey)))
					}
				case schema.singleStrK:
					if firstNull {
						dst[0] = NullValue()
					} else if borrowed {
						dst[0] = StringBytesValue(firstKey)
					} else {
						cp := make([]byte, len(firstKey))
						copy(cp, firstKey)
						dst[0] = StringBytesValue(cp)
					}
				default:
					decodeMultiKeyValues(firstKey, dst[:numKeys], numKeys, borrowed)
				}
				for _, ai := range p.distinctAggIdxs {
					dst[numKeys+ai] = Int64Value(distinctCnt)
				}
				for si, sp := range p.siblingAggs {
					dst[numKeys+sp.aggIdx] = finalizeTypedAggValue(&singleAggs[si], sp.op, schema.sibKinds[si], singleStr, sem, cp.opts.ExactIntSumString, borrowed)
				}
			}
			return emitter.emitGroup(
				func(dst []Value) { fillHot(dst, true) },
				func() []Value {
					row := make([]Value, tupleCols)
					fillHot(row, false)
					return row
				},
			)
		}

		for si := 0; si < subParts; si++ {
			if err := processPartition(child, si, depth+1); err != nil {
				return err
			}
		}
		return nil
	}

	for pi := 0; pi < numParts; pi++ {
		if err := processPartition(spillStore, pi, 0); err != nil {
			if errors.Is(err, collections.ErrColumnQueryPlanUnsupported) {
				if emitter.sinkRows > 0 {
					return nil, true, fmt.Errorf("query: cannot fall back after GroupRowSink delivery (%d rows): %v", emitter.sinkRows, err)
				}
				if maxScan > 0 && scanCount.Load() > 0 {
					return nil, true, fmt.Errorf("query: cannot fall back after scanning %d rows with MaxScanDocs=%d: %v", scanCount.Load(), maxScan, err)
				}
				return nil, false, nil
			}
			return nil, true, err
		}
	}

	rows, err := emitter.finalize(ctx, stats)
	if err != nil {
		return nil, true, err
	}

	tel.spilledBytes = spillStore.SpilledBytes()
	tel.spilledChunks = spillStore.SpilledChunks()
	tel.rowsEmitted = emitter.rowsEmitted
	tel.sinkRows = emitter.sinkRows
	tel.peakMemBytes = peakMem.Load()

	stats.RowsExamined = totalScanned
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = totalGroups
	if peak := peakMem.Load(); peak > stats.MemoryBytesUsed {
		stats.MemoryBytesUsed = peak
	}

	if hooks := pairDistinctSpillHooks.Load(); hooks != nil && hooks.onComplete != nil {
		hooks.onComplete(tel)
	}
	return rows, true, nil
}
