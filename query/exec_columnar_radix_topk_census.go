package query

import (
	"container/heap"
	"context"
	"encoding/binary"
	"math"
	"sync"
	"sync/atomic"
	"unsafe"
)

const (
	// radixCensusKeyMask preserves bits 0..55 (56-bit xxh3 hash payload) and
	// bit 56 (isNull) while clearing bit 63 (radixDictRefFlag) and unused bits
	// 57..62 so dictRef (24 B) and inline (20+len) records share one exact key.
	radixCensusKeyMask uint64 = 0x01FFFFFFFFFFFFFF

	radixTopKCensusMaxKeep = 1024
)

// Test/benchmark kill-switch (unexported).
var radixTopKCensusForceDisable atomic.Bool

// radixFlatK64Slot is a 16-byte direct-addressed hash slot for Phase-2a
// pure-integer key census. count == 0 marks an empty slot.
type radixFlatK64Slot struct {
	key   uint64
	count uint64
}

type radixPartCensusTable struct {
	slots    []radixFlatK64Slot
	mask     uint64
	growAt   int
	count    int
	overflow bool
}

var radixPartCensusTablePool = sync.Pool{
	New: func() any {
		return &radixPartCensusTable{}
	},
}

func acquireRadixPartCensusTable(estRows int, budget int64) *radixPartCensusTable {
	t := radixPartCensusTablePool.Get().(*radixPartCensusTable)
	t.reset(estRows, budget)
	return t
}

func releaseRadixPartCensusTable(t *radixPartCensusTable) {
	if t == nil {
		return
	}
	// Avoid retaining excessively large census tables in the pool.
	if cap(t.slots) > 1<<20 {
		t.slots = nil
	}
	radixPartCensusTablePool.Put(t)
}

func (t *radixPartCensusTable) reset(estRows int, budget int64) {
	t.count = 0
	t.overflow = false
	want := 64
	if estRows > 0 {
		target := (estRows * 10) / 6
		if target < 64 {
			target = 64
		}
		// Next power of two.
		for want < target && want < (1<<24) {
			want <<= 1
		}
	}
	if budget > 0 {
		maxSlots := int(budget / 16)
		if maxSlots < 64 {
			t.overflow = true
			return
		}
		capPow2 := 1
		for capPow2<<1 <= maxSlots {
			capPow2 <<= 1
		}
		if want > capPow2 {
			want = capPow2
		}
	}
	if cap(t.slots) >= want {
		t.slots = t.slots[:want]
		clear(t.slots)
	} else {
		t.slots = make([]radixFlatK64Slot, want)
	}
	t.mask = uint64(want - 1)
	t.growAt = (want * 6) / 10
}

func (t *radixPartCensusTable) grow(budget int64) bool {
	newLen := len(t.slots) * 2
	if newLen <= len(t.slots) || (budget > 0 && int64(newLen)*16 > budget) {
		t.overflow = true
		return false
	}
	old := t.slots
	ns := make([]radixFlatK64Slot, newLen)
	nm := uint64(newLen - 1)
	for i := range old {
		if old[i].count == 0 {
			continue
		}
		s := old[i].key & nm
		for ns[s].count != 0 {
			s = (s + 1) & nm
		}
		ns[s] = old[i]
	}
	t.slots = ns
	t.mask = nm
	t.growAt = (newLen * 6) / 10
	return true
}

func (t *radixPartCensusTable) add(key uint64, cnt uint64, budget int64) bool {
	if cnt == 0 {
		return true
	}
	mask := t.mask
	s := key & mask
	slots := t.slots
	for {
		c := slots[s].count
		if c == 0 {
			if t.count >= t.growAt {
				if !t.grow(budget) {
					return false
				}
				return t.add(key, cnt, budget)
			}
			t.slots[s].key = key
			t.slots[s].count = cnt
			t.count++
			return true
		}
		if slots[s].key == key {
			slots[s].count = c + cnt
			return true
		}
		s = (s + 1) & mask
	}
}

func (t *radixPartCensusTable) consumeChunk(ctx context.Context, chunk []byte, budget int64) error {
	if t.overflow || len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	rowIter := 0
	for pos < n {
		// Fast 8-lane unrolled loop over contiguous 24B dictRef records (zero DictArena touches).
		for pos+8*24 <= n && t.count+8 < t.growAt {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			var hdrs [8]uint64
			var cnts [8]int64
			allRef := uint64(radixDictRefFlag) << 56
			for k := 0; k < 8; k++ {
				rec := (*[24]byte)(unsafe.Add(chunkBase, uintptr(pos+k*24)))
				h := binary.LittleEndian.Uint64(rec[0:8])
				hdrs[k] = h
				cnts[k] = int64(binary.LittleEndian.Uint64(rec[16:24]))
				allRef &= h
			}
			if uint8(allRef>>56)&radixDictRefFlag == 0 {
				break
			}
			rowIter += 8
			mask := t.mask
			slots := t.slots
			count := t.count
			for k := 0; k < 8; k++ {
				if cnts[k] <= 0 {
					continue
				}
				key := hdrs[k] & radixCensusKeyMask
				ucnt := uint64(cnts[k])
				s := key & mask
				for {
					c := slots[s].count
					if c == 0 {
						slots[s].key = key
						slots[s].count = ucnt
						count++
						break
					}
					if slots[s].key == key {
						slots[s].count = c + ucnt
						break
					}
					s = (s + 1) & mask
				}
			}
			t.count = count
			pos += 8 * 24
		}
		if pos >= n {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rowIter++
		_ = chunk[pos+7]
		hdr := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos))))[:])
		hdrFlags := uint8(hdr >> 56)
		var rowCnt int64
		if hdrFlags&radixDictRefFlag != 0 {
			_ = chunk[pos+23]
			rec := (*[24]byte)(unsafe.Add(chunkBase, uintptr(pos)))
			rowCnt = int64(binary.LittleEndian.Uint64(rec[16:24]))
			pos += 24
		} else {
			_ = chunk[pos+19]
			rec := (*[20]byte)(unsafe.Add(chunkBase, uintptr(pos)))
			rowCnt = int64(binary.LittleEndian.Uint64(rec[8:16]))
			strLen := int(binary.LittleEndian.Uint32(rec[16:20]))
			pos += 20 + strLen
		}
		if rowCnt > 0 {
			if !t.add(hdr&radixCensusKeyMask, uint64(rowCnt), budget) {
				return nil
			}
		}
	}
	return nil
}

type radixCensusCand struct {
	partIdx    int
	key        uint64
	upper      int64
	isSentinel bool
}

type radixCensusMaxHeap []radixCensusCand

func (h radixCensusMaxHeap) Len() int { return len(h) }
func (h radixCensusMaxHeap) Less(i, j int) bool {
	if h[i].upper != h[j].upper {
		return h[i].upper > h[j].upper
	}
	if h[i].isSentinel != h[j].isSentinel {
		return h[i].isSentinel
	}
	if h[i].partIdx != h[j].partIdx {
		return h[i].partIdx < h[j].partIdx
	}
	return h[i].key < h[j].key
}
func (h radixCensusMaxHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *radixCensusMaxHeap) Push(x any)   { *h = append(*h, x.(radixCensusCand)) }
func (h *radixCensusMaxHeap) Pop() any {
	old := *h
	n := len(old)
	it := old[n-1]
	*h = old[:n-1]
	return it
}

func clampU64ToI64(v uint64) int64 {
	if v > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(v)
}

// extractTopK returns up to keep highest-count keys in partIdx plus the exact
// upper bound (nextUpper) over all non-retained keys in partIdx.
func (t *radixPartCensusTable) extractTopK(partIdx, keep int) (cands []radixCensusCand, nextUpper int64) {
	if t.overflow {
		return []radixCensusCand{{partIdx: partIdx, upper: math.MaxInt64, isSentinel: true}}, math.MaxInt64
	}
	if t.count == 0 || keep <= 0 {
		return nil, 0
	}
	slots := t.slots
	topLen := min(keep, t.count)
	// Keep compact (key, cnt) min-heap in uint64 to avoid per-slot MaxInt64
	// clamping and closure overhead. On the hot loop (len(top) == keep), a
	// single unsigned compare `c <= nextU` skips empty slots (c == 0) and all
	// below-bound keys together.
	var stackTop [16]radixFlatK64Slot
	var top []radixFlatK64Slot
	if topLen <= len(stackTop) {
		top = stackTop[:0]
	} else {
		top = make([]radixFlatK64Slot, 0, topLen)
	}
	i := 0
	for ; i < len(slots) && len(top) < keep; i++ {
		c := slots[i].count
		if c == 0 {
			continue
		}
		top = append(top, radixFlatK64Slot{key: slots[i].key, count: c})
		idx := len(top) - 1
		for idx > 0 {
			p := (idx - 1) >> 1
			if top[idx].count >= top[p].count {
				break
			}
			top[idx], top[p] = top[p], top[idx]
			idx = p
		}
	}
	var nextU uint64
	if len(top) == keep {
		minTop := top[0].count
		n := len(top)
		for ; i < len(slots); i++ {
			c := slots[i].count
			if c <= nextU {
				continue
			}
			if c > minTop {
				if minTop > nextU {
					nextU = minTop
				}
				top[0] = radixFlatK64Slot{key: slots[i].key, count: c}
				idx := 0
				for {
					l := (idx << 1) + 1
					if l >= n {
						break
					}
					best := l
					if r := l + 1; r < n && top[r].count < top[l].count {
						best = r
					}
					if top[idx].count <= top[best].count {
						break
					}
					top[idx], top[best] = top[best], top[idx]
					idx = best
				}
				minTop = top[0].count
			} else {
				nextU = c
			}
		}
	}
	out := make([]radixCensusCand, len(top))
	for j, it := range top {
		out[j] = radixCensusCand{
			partIdx: partIdx,
			key:     it.key,
			upper:   clampU64ToI64(it.count),
		}
	}
	return out, clampU64ToI64(nextU)
}

// canUseDictPreAggTopKCensus reports whether the query is eligible for the
// exact Phase-2a/2b certified 8-byte key-census Top-K path (ClickBench Q33/Q34
// shape: GROUP BY URL ORDER BY COUNT(*) DESC LIMIT K).
func (cp *CompiledPlan) canUseDictPreAggTopKCensus(plan *radixGroupByPlan, mode radixOutputMode, keep int) bool {
	if radixTopKCensusForceDisable.Load() {
		return false
	}
	if h := radixTestHooks.Load(); h != nil && h.forceL2SubParts > 0 {
		return false
	}
	if plan == nil || !plan.dictPreAggStr || len(plan.origKeyRole) != 1 || mode != radixOutTopK || keep <= 0 || keep > radixTopKCensusMaxKeep {
		return false
	}
	if cp.havingExpr != nil || len(cp.orderBy) == 0 {
		return false
	}
	ob0 := cp.orderBy[0]
	if !ob0.desc || ob0.expr == nil || ob0.expr.kind != ExprFieldRef || ob0.expr.slotIdx != len(plan.origKeyRole) {
		return false
	}
	for _, ob := range cp.orderBy {
		if !isInfallibleRadixExpr(ob.expr) {
			return false
		}
	}
	return true
}

type radixCensusExactKey struct {
	isNull bool
	s      string
}

func (cp *CompiledPlan) verifyCensusKeysInPartition(
	ctx context.Context,
	store *radixSpillStore,
	dictRefs []radixDictRef,
	partIdx int,
	wantKeys []uint64,
	chunkScratch *[]byte,
	scratch *ExecutorScratch,
) ([]radixTopKItem, error) {
	if len(wantKeys) == 0 {
		return nil, nil
	}
	wantSet := make(map[uint64]struct{}, len(wantKeys))
	for _, k := range wantKeys {
		wantSet[k] = struct{}{}
	}
	exact := make(map[radixCensusExactKey]int64, len(wantKeys))
	err := store.ForEachChunk(partIdx, chunkScratch, func(chunk []byte) error {
		pos := 0
		n := len(chunk)
		if n == 0 {
			return nil
		}
		chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
		rowIter := 0
		for pos < n {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			_ = chunk[pos+7]
			hdr := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos))))[:])
			hdrFlags := uint8(hdr >> 56)
			ck := hdr & radixCensusKeyMask
			if hdrFlags&radixDictRefFlag != 0 {
				_ = chunk[pos+23]
				rec := (*[24]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				pos += 24
				if _, ok := wantSet[ck]; !ok {
					continue
				}
				rowCnt := int64(binary.LittleEndian.Uint64(rec[16:24]))
				if rowCnt <= 0 {
					continue
				}
				refCode := binary.LittleEndian.Uint64(rec[8:16])
				raw := resolveRadixDictRef(dictRefs, refCode)
				exact[radixCensusExactKey{s: string(raw)}] += rowCnt
			} else {
				_ = chunk[pos+19]
				rec := (*[20]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				strLen := int(binary.LittleEndian.Uint32(rec[16:20]))
				sStart := pos + 20
				sEnd := sStart + strLen
				pos = sEnd
				if _, ok := wantSet[ck]; !ok {
					continue
				}
				rowCnt := int64(binary.LittleEndian.Uint64(rec[8:16]))
				if rowCnt <= 0 {
					continue
				}
				if hdrFlags&1 != 0 {
					exact[radixCensusExactKey{isNull: true}] += rowCnt
				} else {
					exact[radixCensusExactKey{s: string(chunk[sStart:sEnd])}] += rowCnt
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	partSeq := int64(partIdx) << uint(4*radixMaxRecursiveDepth)
	emptyMeta := RowMeta{}
	items := make([]radixTopKItem, 0, len(exact))
	entryIdx := 0
	for k, cnt := range exact {
		var keyVal Value
		if k.isNull {
			keyVal = NullValue()
		} else {
			keyVal = StringValue(k.s)
		}
		row := []Value{keyVal, Int64Value(cnt)}
		orderKeys := make([]Value, len(cp.orderBy))
		for oi, ob := range cp.orderBy {
			v, evalErr := ob.expr.Eval(row, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
			if evalErr != nil {
				return nil, evalErr
			}
			orderKeys[oi] = v
		}
		memBytes := tupleOwnedBytes(row) + tupleOwnedBytes(orderKeys)
		items = append(items, radixTopKItem{
			orderKeys: orderKeys,
			row:       row,
			partSeq:   partSeq,
			entryIdx:  entryIdx,
			memBytes:  memBytes,
		})
		entryIdx++
	}
	return items, nil
}

// execDictPreAggTopKCensus executes exact Phase-2a (pure-integer 8-byte key
// census, zero DictArena reads) + Phase-2b (certified max-heap verification)
// for eligible dictPreAggStr Top-K queries.
func (t *radixPartCensusTable) memBytes() int64 {
	if t == nil {
		return 0
	}
	return int64(cap(t.slots)) * 16
}

func (cp *CompiledPlan) execDictPreAggTopKCensus(
	ctx context.Context,
	store *radixSpillStore,
	pinnedDictMem int64,
	dictRefs []radixDictRef,
	activeParts int,
	p2Workers int,
	partBudget int64,
	keep int,
	collector *radixPhase2Collector,
	aggregatePartition func(
		wCtx context.Context,
		st *radixSpillStore,
		partIdx int,
		partSeq int64,
		depth int,
		seed uint64,
		budget int64,
		reusableTbl **radixPartTable,
		l2Split **radixL2SubSplitter,
		chunkScratch *[]byte,
		scratch *ExecutorScratch,
	) error,
) error {
	defer func() {
		for p := 0; p < activeParts; p++ {
			store.ReleasePartition(p)
		}
	}()

	type partCensusOut struct {
		cands     []radixCensusCand
		nextUpper int64
		distinct  int64
	}
	outs := make([]partCensusOut, activeParts)

	p2Ctx, cancelP2 := context.WithCancel(ctx)
	defer cancelP2()
	var (
		nextPart atomic.Int64
		p2Err    error
		errOnce  sync.Once
		wg       sync.WaitGroup
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				p2Err = e
				cancelP2()
			})
		}
	}

	for wi := 0; wi < p2Workers; wi++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var chunkScratch []byte
			var tbl *radixPartCensusTable
			var accountedHT int64
			updateHTMem := func(next int64) {
				if delta := next - accountedHT; delta != 0 {
					collector.activeHTMem.Add(delta)
					accountedHT = next
					if delta > 0 {
						collector.observePeakMem(store.LiveMemBytes() + pinnedDictMem)
					}
				}
			}
			defer func() {
				updateHTMem(0)
				if tbl != nil {
					releaseRadixPartCensusTable(tbl)
				}
			}()
			for {
				p := int(nextPart.Add(1) - 1)
				if p >= activeParts {
					return
				}
				rc := store.PartitionRowCount(p)
				if rc == 0 {
					continue
				}
				if tbl == nil {
					tbl = acquireRadixPartCensusTable(int(rc), partBudget)
				} else {
					tbl.reset(int(rc), partBudget)
				}
				updateHTMem(tbl.memBytes())
				err := store.ForEachChunk(p, &chunkScratch, func(ch []byte) error {
					return tbl.consumeChunk(p2Ctx, ch, partBudget)
				})
				updateHTMem(tbl.memBytes())
				if err != nil {
					setErr(err)
					return
				}
				cands, nextUpper := tbl.extractTopK(p, keep)
				outs[p] = partCensusOut{
					cands:     cands,
					nextUpper: nextUpper,
					distinct:  int64(tbl.count),
				}
			}
		}()
	}
	wg.Wait()
	if p2Err != nil {
		return p2Err
	}

	// Phase 2b: Certified max-heap verification.
	var totalDistinct int64
	candHeap := make(radixCensusMaxHeap, 0, activeParts*min(keep, 4))
	for p := 0; p < activeParts; p++ {
		o := outs[p]
		totalDistinct += o.distinct
		for _, c := range o.cands {
			candHeap = append(candHeap, c)
		}
		if o.nextUpper > 0 && (len(o.cands) == 0 || !o.cands[0].isSentinel) {
			candHeap = append(candHeap, radixCensusCand{
				partIdx:    p,
				upper:      o.nextUpper,
				isSentinel: true,
			})
		}
	}
	heap.Init(&candHeap)
	collector.totalGroups.Store(totalDistinct)

	scratch := AcquireExecutorScratch(collector.maxMem)
	defer scratch.Release()
	var chunkScratch []byte
	var reusableTbl *radixPartTable
	var l2Split *radixL2SubSplitter
	defer func() {
		if reusableTbl != nil {
			releaseRadixPartTable(reusableTbl)
		}
		if l2Split != nil {
			releaseRadixL2SubSplitter(l2Split)
		}
	}()

	sentineled := make([]bool, activeParts)
	verifiedPart := make([]bool, activeParts)
	for len(candHeap) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		x := heap.Pop(&candHeap).(radixCensusCand)
		// Strict `<` guarantees every candidate tied at exactHeap.minCount is
		// verified and passed to collector.compareTopK (preserving secondary
		// ORDER BY and NULLS LAST/FIRST).
		if len(collector.topKHeap) >= keep && len(collector.topKHeap[0].orderKeys) > 0 {
			exactMin := collector.topKHeap[0].orderKeys[0].I64
			if x.upper < exactMin {
				break
			}
		}
		if sentineled[x.partIdx] {
			continue
		}
		if x.isSentinel {
			sentineled[x.partIdx] = true
			// Replace this partition's census group count with the exact count
			// harvested by aggregatePartition below.
			collector.totalGroups.Add(-outs[x.partIdx].distinct)
			// Strip any earlier individually verified candidates from this
			// partition BEFORE running full exact harvest so duplicates from a
			// 56-bit hash collision can never evict valid groups from topKHeap.
			partSeq := int64(x.partIdx) << uint(4*radixMaxRecursiveDepth)
			kept := make([]radixTopKItem, 0, len(collector.topKHeap))
			for _, it := range collector.topKHeap {
				if it.partSeq != partSeq {
					kept = append(kept, it)
				}
			}
			if len(kept) != len(collector.topKHeap) {
				collector.topKHeap = collector.topKHeap[:0]
				collector.topKMem = 0
				collector.globalBound.Store(nil)
				for _, it := range kept {
					if err := collector.pushGlobalTopKLocked(it); err != nil {
						return err
					}
				}
			}
			if err := aggregatePartition(ctx, store, x.partIdx, partSeq, 0, 0, partBudget, &reusableTbl, &l2Split, &chunkScratch, scratch); err != nil {
				return err
			}
			continue
		}
		if verifiedPart[x.partIdx] {
			continue
		}
		verifiedPart[x.partIdx] = true
		// Batch every non-sentinel candidate in this partition into one scan
		// so a partition supplying many winners is never rescanned up to K times.
		wantKeys := make([]uint64, 0, len(outs[x.partIdx].cands))
		for _, c := range outs[x.partIdx].cands {
			if !c.isSentinel {
				wantKeys = append(wantKeys, c.key)
			}
		}
		items, err := cp.verifyCensusKeysInPartition(ctx, store, dictRefs, x.partIdx, wantKeys, &chunkScratch, scratch)
		if err != nil {
			return err
		}
		for _, it := range items {
			if err := collector.pushGlobalTopKLocked(it); err != nil {
				return err
			}
		}
	}
	return nil
}
