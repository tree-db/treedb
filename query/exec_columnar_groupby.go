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

// Bounded pointer-free slab pools for per-part columnar aggregation workspaces.
// Every pooled slice contains zero Go pointers, avoiding GC mark/scan overhead
// while keeping per-part heap churn near zero across thousands of parts.
const (
	maxPooledColumnarSlabBytes = 8 << 20 // 8 MiB cap per pooled slab
	maxPooledSelRowsBytes      = 1 << 20 // 1 MiB cap per pooled []int selection slab
	intElemBytes               = bits.UintSize / 8
)

var (
	columnarUint32SlabPool      sync.Pool // *[]uint32
	columnarActiveCodesSlabPool sync.Pool // *[]uint32 (isolated from dict rune-length cache slabs)
	columnarInt64SlabPool       sync.Pool // *[]int64
	columnarUint8SlabPool       sync.Pool // *[]uint8
	columnarSelRowsPool         sync.Pool // *[]int
	columnarFastIntAggSlabPool  sync.Pool // *[]fastIntAggAccum
	columnarInt64TagTablePool   sync.Pool // *int64TagGroupTable
)

func acquireUint32Slab(n int) []uint32 {
	if n <= 0 {
		return nil
	}
	if p := columnarUint32SlabPool.Get(); p != nil {
		s := *p.(*[]uint32)
		if cap(s) >= n {
			s = s[:n]
			clear(s)
			return s
		}
		// Keep the smaller slab in the pool if it's still useful.
		if cap(s) > 0 && int64(cap(s))*4 <= maxPooledColumnarSlabBytes {
			columnarUint32SlabPool.Put(p)
		}
	}
	return make([]uint32, n)
}

// acquireActiveCodesSlab returns a zero-length []uint32 backed by the dedicated
// columnarActiveCodesSlabPool (isolated from columnarUint32SlabPool so large
// active-code slabs never pollute small rune-length cache checkouts) with
// capacity >= wantCap (bounded by maxBytes when maxBytes > 0), skipping element
// zeroing for append-only callers.
func acquireActiveCodesSlab(wantCap int, maxBytes int64) []uint32 {
	if wantCap <= 0 {
		return nil
	}
	if maxBytes > 0 {
		if maxCap := int(maxBytes / 4); maxCap < wantCap {
			wantCap = maxCap
		}
		if wantCap <= 0 {
			return nil
		}
	}
	if p := columnarActiveCodesSlabPool.Get(); p != nil {
		s := *p.(*[]uint32)
		slabBytes := int64(cap(s)) * 4
		if cap(s) >= wantCap && (maxBytes <= 0 || slabBytes <= maxBytes) {
			return s[:0]
		}
		if cap(s) > 0 && slabBytes <= maxPooledColumnarSlabBytes {
			columnarActiveCodesSlabPool.Put(p)
		}
	}
	return make([]uint32, 0, wantCap)
}

func releaseActiveCodesSlab(s []uint32) {
	if cap(s) == 0 || int64(cap(s))*4 > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarActiveCodesSlabPool.Put(&s)
}

func releaseUint32Slab(s []uint32) {
	if cap(s) == 0 || int64(cap(s))*4 > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarUint32SlabPool.Put(&s)
}

func acquireSelRowsSlab(maxBytes int64) []int {
	if p := columnarSelRowsPool.Get(); p != nil {
		s := *p.(*[]int)
		slabBytes := int64(cap(s)) * intElemBytes
		if maxBytes <= 0 || slabBytes <= maxBytes {
			return s[:0]
		}
		if cap(s) > 0 && slabBytes <= maxPooledSelRowsBytes {
			columnarSelRowsPool.Put(p)
		}
	}
	return nil
}

func releaseSelRowsSlab(s []int) {
	if cap(s) == 0 || int64(cap(s))*intElemBytes > maxPooledSelRowsBytes {
		return
	}
	s = s[:0]
	columnarSelRowsPool.Put(&s)
}

func acquireInt64Slab(n int) []int64 {
	if n <= 0 {
		return nil
	}
	if p := columnarInt64SlabPool.Get(); p != nil {
		s := *p.(*[]int64)
		if cap(s) >= n {
			s = s[:n]
			clear(s)
			return s
		}
		if cap(s) > 0 && cap(s)*8 <= maxPooledColumnarSlabBytes {
			columnarInt64SlabPool.Put(p)
		}
	}
	return make([]int64, n)
}

func releaseInt64Slab(s []int64) {
	if cap(s) == 0 || cap(s)*8 > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarInt64SlabPool.Put(&s)
}

func acquireUint8Slab(n int) []uint8 {
	if n <= 0 {
		return nil
	}
	if p := columnarUint8SlabPool.Get(); p != nil {
		s := *p.(*[]uint8)
		if cap(s) >= n {
			s = s[:n]
			clear(s)
			return s
		}
		if cap(s) > 0 && cap(s) <= maxPooledColumnarSlabBytes {
			columnarUint8SlabPool.Put(p)
		}
	}
	return make([]uint8, n)
}

func releaseUint8Slab(s []uint8) {
	if cap(s) == 0 || cap(s) > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarUint8SlabPool.Put(&s)
}

func acquireFastIntAggSlab(n int) []fastIntAggAccum {
	if n <= 0 {
		return nil
	}
	if p := columnarFastIntAggSlabPool.Get(); p != nil {
		s := *p.(*[]fastIntAggAccum)
		if cap(s) >= n {
			s = s[:n]
			clear(s)
			return s
		}
		if cap(s) > 0 && cap(s)*32 <= maxPooledColumnarSlabBytes {
			columnarFastIntAggSlabPool.Put(p)
		}
	}
	return make([]fastIntAggAccum, n)
}

func releaseFastIntAggSlab(s []fastIntAggAccum) {
	if cap(s) == 0 || cap(s)*32 > maxPooledColumnarSlabBytes {
		return
	}
	s = s[:0]
	columnarFastIntAggSlabPool.Put(&s)
}

func acquireInt64TagGroupTable(initCap int, numAggs int) *int64TagGroupTable {
	return acquireInt64TagGroupTableBounded(initCap, numAggs, 0)
}

func acquireInt64TagGroupTableBounded(initCap int, numAggs int, maxBytes int64) *int64TagGroupTable {
	if p := columnarInt64TagTablePool.Get(); p != nil {
		t := p.(*int64TagGroupTable)
		if maxBytes > 0 && t.approxBytes() > maxBytes {
			columnarInt64TagTablePool.Put(t)
		} else {
			clear(t.tags)
			t.keys = t.keys[:0]
			t.aggs = t.aggs[:0]
			t.numAggs = numAggs
			return t
		}
	}
	if maxBytes > 0 {
		perEntry := int64(5*2 + 8 + numAggs*32)
		if perEntry < 18 {
			perEntry = 18
		}
		if maxCap := int(maxBytes / perEntry); maxCap < initCap {
			initCap = maxCap
		}
	}
	return newInt64TagGroupTable(initCap, numAggs)
}

func releaseInt64TagGroupTable(t *int64TagGroupTable) {
	if t == nil || t.approxBytes() > maxPooledColumnarSlabBytes {
		return
	}
	t.keys = t.keys[:0]
	t.aggs = t.aggs[:0]
	columnarInt64TagTablePool.Put(t)
}

// fmix64 is MurmurHash3's 64-bit finalizer, used for tag-filtered open
// addressing and skew-resistant pair-hash partitioning.
func fmix64(k uint64) uint64 {
	k ^= k >> 33
	k *= 0xff51afd7ed558ccd
	k ^= k >> 33
	k *= 0xc4ceb9fe1a85ec53
	k ^= k >> 33
	return k
}

// pairHash computes an order-sensitive 64-bit hash for (k, v) pairs so k == v
// never cancels to a constant.
func pairHash(k, v int64) uint64 {
	return fmix64(fmix64(uint64(k)) ^ (fmix64(uint64(v))*0x9e3779b97f4a7c15 + 0x517cc1b727220a95))
}

// fastIntAggSpec describes a simple columnar aggregate that can accumulate
// directly over an int64 column slice without tuple materialization.
type fastIntAggSpec struct {
	op      AggOp
	colSlot int // -1 for AggCountStar
}

// fastIntAggAccum is a 32-byte pointer-free accumulator supporting exact
// 128-bit sums, counts, min, and max without per-row allocations.
type fastIntAggAccum struct {
	count int64
	sumLo uint64
	sumHi int64
	ext   int64 // min or max
}

func (a *fastIntAggAccum) addInt(v int64) {
	a.count++
	uv := uint64(v)
	prev := a.sumLo
	a.sumLo += uv
	if a.sumLo < prev {
		a.sumHi++
	}
	if v < 0 {
		a.sumHi--
	}
}

func (a *fastIntAggAccum) mergeInt(o *fastIntAggAccum, op AggOp) {
	if o.count == 0 {
		return
	}
	switch op {
	case AggCountStar, AggCount:
		a.count += o.count
	case AggSum, AggAvg:
		prev := a.sumLo
		a.sumLo += o.sumLo
		a.sumHi += o.sumHi
		if a.sumLo < prev {
			a.sumHi++
		}
		a.count += o.count
	case AggMin:
		if a.count == 0 || o.ext < a.ext {
			a.ext = o.ext
		}
		a.count += o.count
	case AggMax:
		if a.count == 0 || o.ext > a.ext {
			a.ext = o.ext
		}
		a.count += o.count
	}
}

func (a *fastIntAggAccum) applyToArenaState(tbl *arenaGroupTable, st *aggState, op AggOp) error {
	if a.count == 0 {
		return nil
	}
	switch op {
	case AggCountStar, AggCount:
		st.count += a.count
	case AggAvg:
		loSigned := int64(a.sumLo)
		var delta float64
		if (a.sumHi == 0 && loSigned >= 0) || (a.sumHi == -1 && loSigned < 0) {
			delta = float64(loSigned)
		} else {
			delta, _ = new(big.Float).SetInt(int128ToBigInt(a.sumLo, a.sumHi)).Float64()
		}
		if st.hasFloat() {
			st.setSumFloat(st.sumFloat() + delta)
		} else {
			st.setSumFloat(float64(st.sumInt()) + delta)
			st.setHasFloat()
		}
		st.count += a.count
	case AggSum:
		// Check if 128-bit sum fits in signed int64.
		loSigned := int64(a.sumLo)
		fitsI64 := (a.sumHi == 0 && loSigned >= 0) || (a.sumHi == -1 && loSigned < 0)
		if fitsI64 && st.extraIdx < 0 && !st.hasFloat() {
			cur := st.sumInt()
			if !((loSigned > 0 && cur > math.MaxInt64-loSigned) || (loSigned < 0 && cur < math.MinInt64-loSigned)) {
				st.setSumInt(cur + loSigned)
				st.count += a.count
				return nil
			}
		}
		// Exact big.Int fallback for int64 overflow.
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		if extra.sumBig == nil {
			extra.sumBig = big.NewInt(st.sumInt())
		}
		delta := int128ToBigInt(a.sumLo, a.sumHi)
		extra.sumBig.Add(extra.sumBig, delta)
		if extra.sumBig.IsInt64() {
			st.setSumInt(extra.sumBig.Int64())
			extra.sumBig = nil
		}
		st.count += a.count
	case AggMin:
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		v := Int64Value(a.ext)
		if !st.hasVal() {
			extra.val = v
			st.setHasVal()
		} else if cmp, ok := CompareValues(v, extra.val, tbl.semantics); ok && cmp < 0 {
			extra.val = v
		}
		st.count += a.count
	case AggMax:
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		v := Int64Value(a.ext)
		if !st.hasVal() {
			extra.val = v
			st.setHasVal()
		} else if cmp, ok := CompareValues(v, extra.val, tbl.semantics); ok && cmp > 0 {
			extra.val = v
		}
		st.count += a.count
	}
	return nil
}

func int128ToBigInt(lo uint64, hi int64) *big.Int {
	b := big.NewInt(hi)
	b.Lsh(b, 64)
	var loBig big.Int
	loBig.SetUint64(lo)
	return b.Add(b, &loBig)
}

// compileFastSingleKeyGroupBy inspects cp to see if it is a single-key
// field-ref GROUP BY with simple scalar aggregates on direct int64 fields
// (COUNT(*)/COUNT/SUM/AVG/MIN/MAX).
func (cp *CompiledPlan) compileFastSingleKeyGroupBy() (keySlot int, aggs []fastIntAggSpec, ok bool) {
	if len(cp.groupKeys) != 1 || len(cp.preProject) != 0 {
		return -1, nil, false
	}
	ke := cp.groupKeys[0].expr
	if ke == nil || ke.kind != ExprFieldRef || ke.slotIdx < 0 || len(ke.subPath) != 0 {
		return -1, nil, false
	}
	keySlot = ke.slotIdx
	aggs = make([]fastIntAggSpec, len(cp.groupAggs))
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			aggs[i] = fastIntAggSpec{op: AggCountStar, colSlot: -1}
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			if a.expr == nil || a.expr.kind != ExprFieldRef || a.expr.slotIdx < 0 || len(a.expr.subPath) != 0 {
				return -1, nil, false
			}
			aggs[i] = fastIntAggSpec{op: a.op, colSlot: a.expr.slotIdx}
		default:
			return -1, nil, false
		}
	}
	return keySlot, aggs, true
}

func fastIntAggColumnsReady(batch *collections.ProjectedColumnBatch, aggs []fastIntAggSpec) bool {
	n := batch.Rows
	for _, a := range aggs {
		if a.colSlot < 0 {
			continue
		}
		if a.colSlot >= len(batch.Columns) {
			return false
		}
		c := &batch.Columns[a.colSlot]
		if c.Kind != collections.ProjectedColumnInt64 || len(c.Int64s) != n {
			return false
		}
	}
	return true
}

func updateFastIntAggsRow(batch *collections.ProjectedColumnBatch, aggs []fastIntAggSpec, dst []fastIntAggAccum, r int) {
	for ai, a := range aggs {
		acc := &dst[ai]
		if a.op == AggCountStar {
			acc.count++
			continue
		}
		col := &batch.Columns[a.colSlot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			continue
		}
		switch a.op {
		case AggCount:
			acc.count++
		case AggSum, AggAvg:
			acc.addInt(col.Int64s[r])
		case AggMin:
			v := col.Int64s[r]
			if acc.count == 0 || v < acc.ext {
				acc.ext = v
			}
			acc.count++
		case AggMax:
			v := col.Int64s[r]
			if acc.count == 0 || v > acc.ext {
				acc.ext = v
			}
			acc.count++
		}
	}
}

// accumulateDictKeyPart performs O(1) dictionary-code direct-indexed
// aggregation over a single typedcolumn part (zero per-row hashing or string
// comparisons), then merges only active dictionary entries into tbl.
func accumulateDictKeyPart(
	batch *collections.ProjectedColumnBatch,
	keySlot int,
	aggs []fastIntAggSpec,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if keySlot < 0 || keySlot >= len(batch.Columns) {
		return false, nil
	}
	keyCol := &batch.Columns[keySlot]
	if !isDictStringColumn(keyCol, batch.Rows) {
		return false, nil
	}
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	if !fastIntAggColumnsReady(batch, aggs) {
		return accumulateDictKeyFloatPart(batch, keySlot, aggs, filtered, matched, tbl, scratch)
	}
	if filtered && len(matched) == 0 {
		return true, nil
	}

	dictLen := dictColumnLen(keyCol)
	numAggs := len(aggs)
	// Decline the part-local direct-indexed array if its workspace would
	// exceed half the query memory budget so selective queries can still run.
	if tbl.maxMemBytes > 0 && int64(dictLen)*(int64(numAggs)*32+1) > tbl.maxMemBytes/2 {
		return false, nil
	}
	codes := keyCol.DictCodes
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil

	// Specialized zero-closure single-aggregate hot paths when key and
	// visibility are dense (non-null key, no visibility bitmap).
	if numAggs == 1 && !keyNullable && batch.Visible == nil {
		a0 := aggs[0]
		uDict := uint32(dictLen)
		if a0.op == AggCountStar {
			counts := acquireInt64Slab(dictLen)
			defer releaseInt64Slab(counts)
			if filtered {
				for _, r := range matched {
					if c := uint32(codes[r]); c < uDict {
						counts[c]++
					}
				}
			} else {
				for _, c := range codes {
					if uc := uint32(c); uc < uDict {
						counts[uc]++
					}
				}
			}
			preHashes := keyCol.DictHashes
			hasPreHashes := len(preHashes) >= dictLen
			if hasPreHashes {
				preHashes = preHashes[:dictLen]
			}
			for ci, cnt := range counts {
				if cnt == 0 {
					continue
				}
				scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
				var entryIdx int
				var err error
				if hasPreHashes {
					entryIdx, err = tbl.findOrCreateGroupWithHash(preHashes[ci]^0x9e3779b97f4a7c15, scratch.GroupKeys)
				} else {
					entryIdx, err = tbl.findOrCreateGroup(scratch.GroupKeys)
				}
				if err != nil {
					return true, err
				}
				tbl.aggs[entryIdx].count += cnt
			}
			return true, nil
		}
		col := &batch.Columns[a0.colSlot]
		if col.Valid == nil && col.Missing == nil {
			vals := col.Int64s
			partAggs := acquireFastIntAggSlab(dictLen)
			defer releaseFastIntAggSlab(partAggs)
			switch a0.op {
			case AggCount:
				if filtered {
					for _, r := range matched {
						if c := uint32(codes[r]); c < uDict {
							partAggs[c].count++
						}
					}
				} else {
					for _, c := range codes {
						if uc := uint32(c); uc < uDict {
							partAggs[uc].count++
						}
					}
				}
			case AggSum, AggAvg:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						prev := acc.sumLo
						acc.sumLo += uint64(v)
						if v < 0 {
							acc.sumHi--
						}
						if acc.sumLo < prev {
							acc.sumHi++
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						prev := acc.sumLo
						acc.sumLo += uint64(v)
						if v < 0 {
							acc.sumHi--
						}
						if acc.sumLo < prev {
							acc.sumHi++
						}
						acc.count++
					}
				}
			case AggMax:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						if acc.count == 0 || v > acc.ext {
							acc.ext = v
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						if acc.count == 0 || v > acc.ext {
							acc.ext = v
						}
						acc.count++
					}
				}
			case AggMin:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						if acc.count == 0 || v < acc.ext {
							acc.ext = v
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						if acc.count == 0 || v < acc.ext {
							acc.ext = v
						}
						acc.count++
					}
				}
			}
			preHashes := keyCol.DictHashes
			hasPreHashes := len(preHashes) >= dictLen
			if hasPreHashes {
				preHashes = preHashes[:dictLen]
			}
			for ci := range partAggs {
				if partAggs[ci].count == 0 {
					continue
				}
				scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
				var entryIdx int
				var err error
				if hasPreHashes {
					entryIdx, err = tbl.findOrCreateGroupWithHash(preHashes[ci]^0x9e3779b97f4a7c15, scratch.GroupKeys)
				} else {
					entryIdx, err = tbl.findOrCreateGroup(scratch.GroupKeys)
				}
				if err != nil {
					return true, err
				}
				if err := partAggs[ci].applyToArenaState(tbl, &tbl.aggs[entryIdx], a0.op); err != nil {
					return true, err
				}
			}
			return true, nil
		}
	}

	active := acquireUint8Slab(dictLen)
	defer releaseUint8Slab(active)
	partAggs := acquireFastIntAggSlab(dictLen * numAggs)
	defer releaseFastIntAggSlab(partAggs)
	var hasNullKey bool
	var nullAggs []fastIntAggAccum

	updateRow := func(r int) {
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateFastIntAggsRow(batch, aggs, nullAggs, r)
			return
		}
		c := codes[r]
		if c < 0 || int(c) >= dictLen {
			return
		}
		ci := int(c)
		active[ci] = 1
		base := ci * numAggs
		updateFastIntAggsRow(batch, aggs, partAggs[base:base+numAggs], r)
	}

	if filtered {
		for _, r := range matched {
			updateRow(r)
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			updateRow(r)
		}
	}

	// Merge active dictionary entries into worker's arenaGroupTable.
	preHashes := keyCol.DictHashes
	hasPreHashes := len(preHashes) >= dictLen
	if hasPreHashes {
		preHashes = preHashes[:dictLen]
	}
	for ci := 0; ci < dictLen; ci++ {
		if active[ci] == 0 {
			continue
		}
		scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
		var entryIdx int
		var err error
		if hasPreHashes {
			entryIdx, err = tbl.findOrCreateGroupWithHash(preHashes[ci]^0x9e3779b97f4a7c15, scratch.GroupKeys)
		} else {
			entryIdx, err = tbl.findOrCreateGroup(scratch.GroupKeys)
		}
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		pBase := ci * numAggs
		for ai, a := range aggs {
			if err := partAggs[pBase+ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

// int64TagGroupTable is a compact L1/L2-friendly open-addressed hash table
// with a 1-byte fingerprint tag array (0 = empty, 1..255 = occupied), modeled
// after Rayforce's table-stack group-by engine.
type int64TagGroupTable struct {
	tags    []uint8
	slotIdx []int32
	keys    []int64
	aggs    []fastIntAggAccum
	numAggs int
	limit   int
}

func newInt64TagGroupTable(initCap int, numAggs int) *int64TagGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	// Round up to power of two.
	c := 64
	for c < initCap {
		c <<= 1
	}
	limit := (c * 7) / 10
	var aggs []fastIntAggAccum
	if numAggs > 0 {
		aggs = make([]fastIntAggAccum, 0, limit*numAggs)
	}
	return &int64TagGroupTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		keys:    make([]int64, 0, limit),
		aggs:    aggs,
		numAggs: numAggs,
		limit:   limit,
	}
}

func (t *int64TagGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(cap(t.keys))*8 + int64(cap(t.aggs))*32
}

func (t *int64TagGroupTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, k := range t.keys {
		h := fmix64(uint64(k))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *int64TagGroupTable) findOrInsert(k int64) int {
	if len(t.keys) >= t.limit {
		t.grow()
	}
	h := fmix64(uint64(k))
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keys := t.keys
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			idx := len(keys)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keys = append(keys, k)
			need := len(t.aggs) + t.numAggs
			if cap(t.aggs) >= need {
				oldLen := len(t.aggs)
				t.aggs = t.aggs[:need]
				clear(t.aggs[oldLen:need])
			} else {
				newCap := cap(t.aggs) * 2
				if newCap < need {
					newCap = need
				}
				grown := make([]fastIntAggAccum, need, newCap)
				copy(grown, t.aggs)
				t.aggs = grown
			}
			return idx
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if keys[idx] == k {
				return idx
			}
		}
		pos = (pos + 1) & mask
	}
}

// accumulateInt64KeyPart runs tag-filtered open-addressing aggregation over a
// single int64 key column batch and merges into tbl.
func accumulateInt64KeyPart(
	batch *collections.ProjectedColumnBatch,
	keySlot int,
	aggs []fastIntAggSpec,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if keySlot < 0 || keySlot >= len(batch.Columns) {
		return false, nil
	}
	keyCol := &batch.Columns[keySlot]
	if keyCol.Kind != collections.ProjectedColumnInt64 || len(keyCol.Int64s) != batch.Rows {
		return false, nil
	}
	if keyCol.Missing != nil && tbl.semantics != NullSemanticsSQL {
		return false, nil
	}
	if !fastIntAggColumnsReady(batch, aggs) {
		return false, nil
	}
	if filtered && len(matched) == 0 {
		return true, nil
	}

	numAggs := len(aggs)
	local := acquireInt64TagGroupTable(256, numAggs)
	defer releaseInt64TagGroupTable(local)
	if tbl.maxMemBytes > 0 {
		if err := tbl.checkMemory(local.approxBytes()); err != nil {
			return false, nil
		}
	}
	keys := keyCol.Int64s
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	var hasNullKey bool
	var nullAggs []fastIntAggAccum

	updateRow := func(r int) error {
		if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
			if !hasNullKey {
				hasNullKey = true
				nullAggs = make([]fastIntAggAccum, numAggs)
			}
			updateFastIntAggsRow(batch, aggs, nullAggs, r)
			return nil
		}
		prevLen := len(local.keys)
		gi := local.findOrInsert(keys[r])
		if tbl.maxMemBytes > 0 && len(local.keys) > prevLen && (len(local.keys)&63 == 0 || len(local.keys) == 1) {
			if err := tbl.checkMemory(local.approxBytes()); err != nil {
				return err
			}
		}
		base := gi * numAggs
		updateFastIntAggsRow(batch, aggs, local.aggs[base:base+numAggs], r)
		return nil
	}

	if filtered {
		for _, r := range matched {
			if err := updateRow(r); err != nil {
				return true, err
			}
		}
	} else {
		vis := batch.Visible
		for r := 0; r < batch.Rows; r++ {
			if vis != nil && !vis[r] {
				continue
			}
			if err := updateRow(r); err != nil {
				return true, err
			}
		}
	}

	for i, k := range local.keys {
		scratch.GroupKeys[0] = Int64Value(k)
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		lBase := i * numAggs
		for ai, a := range aggs {
			if err := local.aggs[lBase+ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		aggBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[aggBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}

// ============================================================================
// Pair-Hash Partitioned Fused COUNT(DISTINCT v) GROUP BY k (Rayforce cdfuse)
// ============================================================================

const pairHashPartitions = 16

const (
	pairSeenCacheSize = 2048
	pairSeenCacheMask = pairSeenCacheSize - 1
)

// pairSeenCache is a small fixed-size direct-mapped cache of (k, v) pairs
// already known to be present in a worker's pairHashSet partitions. Entries
// are populated only after insertion into the exact set, so a cache hit is
// guaranteed to be a duplicate (zero false positives) and avoids random DRAM
// probes into large per-partition hash tables on repeated pairs.
type pairSeenCache struct {
	valid [pairSeenCacheSize]uint8
	pairs [pairSeenCacheSize]pairHashKV
}

// dictCodeCacheEntry caches the worker-local group ID and canonical string
// hash for a per-part dictionary code under a generation stamp, avoiding both
// repeated xxh3 hashing and random keyHashes[gid] loads in hot row loops.
// When gid == dictCodeRejected (-2) and gen matches the active part generation,
// the dictionary code is known to fail the same-column dictionary filter,
// combining filter evaluation and group-ID resolution into one array lookup.
type dictCodeCacheEntry struct {
	gen  uint32
	gid  int32
	hash uint64
}

const dictCodeRejected int32 = -2

type dictKeyFilterMode uint8

const (
	dictFilterNone dictKeyFilterMode = iota
	dictFilterAll
	dictFilterSingleExcl
	dictFilterSingleIncl
	dictFilterLUTMode
	dictFilterEmpty
)

type pairHashKV struct {
	k int64
	v int64
}

// pairHashPartIdx selects the partition index using bits 48..51 of h so it is
// completely independent of both the bucket index (low bits) and the 8-bit tag
// (bits 56..63), preventing 16x probe clustering inside each partition's table.
func pairHashPartIdx(h uint64) uint64 {
	return (h >> 48) & (pairHashPartitions - 1)
}

// keyMergeShardIdx selects the key merge shard using bits 48..51 of h so it is
// completely independent of both bucket index (low bits) and tag (bits 56..63).
func keyMergeShardIdx(h uint64) int {
	return int((h >> 48) & (keyMergeShards - 1))
}

// fastBytesEqualSameLen compares two byte slices that are already known to have
// the same length, using inline word-wise comparisons for short keys (<= 32 bytes)
// to avoid runtime.memequal call overhead on hot group-table probes.
func fastBytesEqualSameLen(a, b []byte) bool {
	n := len(a)
	if n == 0 {
		return true
	}
	if n <= 32 {
		_ = a[n-1]
		_ = b[n-1]
		if n >= 16 {
			if binary.LittleEndian.Uint64(a[:8]) != binary.LittleEndian.Uint64(b[:8]) ||
				binary.LittleEndian.Uint64(a[8:16]) != binary.LittleEndian.Uint64(b[8:16]) {
				return false
			}
			if n == 16 {
				return true
			}
			return binary.LittleEndian.Uint64(a[n-16:n-8]) == binary.LittleEndian.Uint64(b[n-16:n-8]) &&
				binary.LittleEndian.Uint64(a[n-8:]) == binary.LittleEndian.Uint64(b[n-8:])
		}
		if n >= 8 {
			return binary.LittleEndian.Uint64(a[:8]) == binary.LittleEndian.Uint64(b[:8]) &&
				binary.LittleEndian.Uint64(a[n-8:]) == binary.LittleEndian.Uint64(b[n-8:])
		}
		if n >= 4 {
			return binary.LittleEndian.Uint32(a[:4]) == binary.LittleEndian.Uint32(b[:4]) &&
				binary.LittleEndian.Uint32(a[n-4:]) == binary.LittleEndian.Uint32(b[n-4:])
		}
		if n >= 2 {
			return binary.LittleEndian.Uint16(a[:2]) == binary.LittleEndian.Uint16(b[:2]) &&
				a[n-1] == b[n-1]
		}
		return a[0] == b[0]
	}
	return bytes.Equal(a, b)
}

// pairHashSet is an exact open-addressed set of (k, v) int64 pairs using a
// 1-byte fingerprint tag array for L1/L2 cache efficiency and pre-sized dense
// pair storage to avoid repeated growslice/memmove reallocations.
type pairHashSet struct {
	tags    []uint8
	slotIdx []int32
	pairs   []pairHashKV
	limit   int
}

func pairHashCapForItems(n int) int {
	// Maintain <= 70% load factor: c * 7 / 10 >= n => c >= ceil(n * 10 / 7).
	need := (n*10 + 6) / 7
	if need < 64 {
		need = 64
	}
	c := 64
	for c < need {
		c <<= 1
	}
	return c
}

func newPairHashSet(initCap int) *pairHashSet {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	limit := (c * 7) / 10
	return &pairHashSet{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		pairs:   make([]pairHashKV, 0, limit),
		limit:   limit,
	}
}

func (s *pairHashSet) len() int {
	return len(s.pairs)
}

func (s *pairHashSet) approxBytes() int64 {
	return int64(len(s.tags))*5 + int64(cap(s.pairs))*16
}

func (s *pairHashSet) growTo(newCap int) {
	if newCap <= len(s.tags) {
		return
	}
	c := len(s.tags)
	if c < 64 {
		c = 64
	}
	for c < newCap {
		c <<= 1
	}
	limit := (c * 7) / 10
	newTags := make([]uint8, c)
	newSlot := make([]int32, c)
	mask := uint64(c - 1)
	for i, p := range s.pairs {
		h := pairHash(p.k, p.v)
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	if cap(s.pairs) < limit {
		grown := make([]pairHashKV, len(s.pairs), limit)
		copy(grown, s.pairs)
		s.pairs = grown
	}
	s.tags = newTags
	s.slotIdx = newSlot
	s.limit = limit
}

func (s *pairHashSet) grow() {
	s.growTo(len(s.tags) * 2)
}

func (s *pairHashSet) insertWithHash(k, v int64, h uint64) bool {
	tag := uint8(h>>56) | 1
	tags := s.tags
	slotIdx := s.slotIdx
	pairs := s.pairs
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			if len(pairs) >= s.limit {
				s.grow()
				tags = s.tags
				slotIdx = s.slotIdx
				pairs = s.pairs
				mask = uint64(len(tags) - 1)
				pos = h & mask
				for tags[pos] != 0 {
					pos = (pos + 1) & mask
				}
			}
			idx := len(pairs)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			s.pairs = append(pairs, pairHashKV{k: k, v: v})
			return true
		}
		if tg == tag {
			p := pairs[slotIdx[pos]]
			if p.k == k && p.v == v {
				return false
			}
		}
		pos = (pos + 1) & mask
	}
}

// int64OpenSet is a compact, pointer-free open-addressed set of int64 values
// with a 1-byte fingerprint tag array.
type int64OpenSet struct {
	tags    []uint8
	slotIdx []int32
	vals    []int64
}

func newInt64OpenSet(initCap int) *int64OpenSet {
	if initCap < 16 {
		initCap = 16
	}
	c := 16
	for c < initCap {
		c <<= 1
	}
	return &int64OpenSet{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
	}
}

func (s *int64OpenSet) approxBytes() int64 {
	return int64(len(s.tags))*5 + int64(cap(s.vals))*8
}

func (s *int64OpenSet) grow() {
	newCap := len(s.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, v := range s.vals {
		h := fmix64(uint64(v))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	s.tags = newTags
	s.slotIdx = newSlot
}

func (s *int64OpenSet) insert(v int64) bool {
	if (len(s.vals)+1)*10 >= len(s.tags)*7 {
		s.grow()
	}
	h := fmix64(uint64(v))
	tag := uint8(h>>56) | 1
	mask := uint64(len(s.tags) - 1)
	pos := h & mask
	for {
		tg := s.tags[pos]
		if tg == 0 {
			idx := len(s.vals)
			s.tags[pos] = tag
			s.slotIdx[pos] = int32(idx)
			s.vals = append(s.vals, v)
			return true
		}
		if tg == tag && s.vals[s.slotIdx[pos]] == v {
			return false
		}
		pos = (pos + 1) & mask
	}
}

// int32CountTable is a compact, pointer-free open-addressed int32 -> int64
// counter used during parallel distinct partition tallying.
type int32CountTable struct {
	tags    []uint8
	slotIdx []int32
	keys    []int32
	counts  []int64
	limit   int
}

var int32CountTablePool sync.Pool // *int32CountTable

func newInt32CountTable(initCap int) *int32CountTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	limit := (c * 7) / 10
	return &int32CountTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		keys:    make([]int32, 0, limit),
		counts:  make([]int64, 0, limit),
		limit:   limit,
	}
}

func acquireInt32CountTable(initCap int, maxBytes int64) *int32CountTable {
	if maxBytes <= 0 {
		if p := int32CountTablePool.Get(); p != nil {
			t := p.(*int32CountTable)
			t.reset()
			return t
		}
	}
	return newInt32CountTable(initCap)
}

func releaseInt32CountTable(t *int32CountTable) {
	if t == nil || t.approxBytes() > 1<<20 {
		return
	}
	t.keys = t.keys[:0]
	t.counts = t.counts[:0]
	int32CountTablePool.Put(t)
}

func (t *int32CountTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(cap(t.keys))*4 + int64(cap(t.counts))*8
}

func (t *int32CountTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, k := range t.keys {
		h := fmix64(uint64(uint32(k)))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *int32CountTable) reset() {
	clear(t.tags)
	t.keys = t.keys[:0]
	t.counts = t.counts[:0]
}

func (t *int32CountTable) inc(k int32) {
	if len(t.keys) >= t.limit {
		t.grow()
	}
	h := fmix64(uint64(uint32(k)))
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keys := t.keys
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			idx := len(keys)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keys = append(keys, k)
			t.counts = append(t.counts, 1)
			return
		}
		if tg == tag {
			idx := slotIdx[pos]
			if keys[idx] == k {
				t.counts[idx]++
				return
			}
		}
		pos = (pos + 1) & mask
	}
}

// int64CountTable is a flat, pointer-free open-addressed int64 -> int64
// counter replacing Go map[int64]int64 in pair-hash distinct partition merges.
type int64CountTable struct {
	tags    []uint8
	slotIdx []int32
	keys    []int64
	counts  []int64
	limit   int
}

const maxPooledInt64CountTableBytes = 4 << 20 // 4 MiB cap

var int64CountTablePool sync.Pool // *int64CountTable

func newInt64CountTable(initCap int) *int64CountTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &int64CountTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		limit:   (c * 7) / 10,
	}
}

func acquireInt64CountTable(initCap int, maxBytes int64) *int64CountTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	if maxBytes > 0 {
		for c > 64 && int64(c)*5 > maxBytes {
			c >>= 1
		}
	}
	if p := int64CountTablePool.Get(); p != nil {
		t := p.(*int64CountTable)
		if maxBytes > 0 && t.approxBytes() > maxBytes {
			int64CountTablePool.Put(t)
		} else {
			if len(t.tags) < c {
				needTagBytes := int64(c) * 5
				if maxBytes <= 0 || t.approxBytes()-int64(len(t.tags))*5+needTagBytes <= maxBytes {
					t.tags = make([]uint8, c)
					t.slotIdx = make([]int32, c)
					t.limit = (c * 7) / 10
				} else {
					clear(t.tags)
				}
			} else {
				clear(t.tags)
			}
			t.keys = t.keys[:0]
			t.counts = t.counts[:0]
			return t
		}
	}
	return newInt64CountTable(c)
}

func releaseInt64CountTable(t *int64CountTable) {
	if t == nil || t.approxBytes() > maxPooledInt64CountTableBytes {
		return
	}
	t.keys = t.keys[:0]
	t.counts = t.counts[:0]
	int64CountTablePool.Put(t)
}

func (t *int64CountTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(cap(t.keys))*8 + int64(cap(t.counts))*8
}

func (t *int64CountTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, k := range t.keys {
		h := fmix64(uint64(k))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *int64CountTable) inc(k int64) {
	if len(t.keys) >= t.limit {
		t.grow()
	}
	h := fmix64(uint64(k))
	tag := uint8(h>>56) | 1
	tags := t.tags
	slotIdx := t.slotIdx
	keys := t.keys
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			idx := len(keys)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keys = append(keys, k)
			t.counts = append(t.counts, 1)
			return
		}
		if tg == tag {
			idx := slotIdx[pos]
			if keys[idx] == k {
				t.counts[idx]++
				return
			}
		}
		pos = (pos + 1) & mask
	}
}

type siblingAggKind uint8

const (
	sibKindUnset siblingAggKind = iota
	sibKindCountOnly
	sibKindInt64
	sibKindFloat64
	sibKindString
)

type distinctSiblingAggSpec struct {
	aggIdx   int
	op       AggOp
	colSlot  int // -1 for AggCountStar
	castMode cb1b14AggCastMode
}

// typedAggAccum is a pointer-free 40-byte scalar aggregate accumulator
// supporting COUNT(*), COUNT(col), SUM/AVG/MIN/MAX over int64/float64, and
// MIN/MAX over string columns (storing arena offset/len in sumLo).
type typedAggAccum struct {
	count  int64
	sumLo  uint64
	sumHi  int64
	ext    int64
	hasNaN bool
}

func (a *typedAggAccum) addInt(v int64) {
	a.count++
	uv := uint64(v)
	prev := a.sumLo
	a.sumLo += uv
	if a.sumLo < prev {
		a.sumHi++
	}
	if v < 0 {
		a.sumHi--
	}
}

func (a *typedAggAccum) floatSum() float64     { return math.Float64frombits(a.sumLo) }
func (a *typedAggAccum) setFloatSum(v float64) { a.sumLo = math.Float64bits(v) }
func (a *typedAggAccum) floatAbsSum() float64  { return math.Float64frombits(uint64(a.sumHi)) }
func (a *typedAggAccum) setFloatAbsSum(v float64) {
	a.sumHi = int64(math.Float64bits(v))
}
func (a *typedAggAccum) floatExt() float64     { return math.Float64frombits(uint64(a.ext)) }
func (a *typedAggAccum) setFloatExt(v float64) { a.ext = int64(math.Float64bits(v)) }
func (a *typedAggAccum) strRange() (uint32, uint32) {
	return uint32(a.sumLo >> 32), uint32(a.sumLo)
}
func (a *typedAggAccum) setStrRange(off, length uint32) {
	a.sumLo = (uint64(off) << 32) | uint64(length)
}

func checkFloatTypedAggSafe(acc *typedAggAccum, existing float64, hasExisting bool) bool {
	if acc.count == 0 {
		return true
	}
	absSum := acc.floatAbsSum()
	sum := acc.floatSum()
	if math.IsInf(absSum, 0) || math.IsNaN(absSum) || absSum > maxSafeFloatPartSum {
		return false
	}
	if math.IsInf(sum, 0) || math.IsNaN(sum) {
		return false
	}
	if hasExisting {
		if math.IsInf(existing, 0) || math.IsNaN(existing) {
			return false
		}
		absExisting := math.Abs(existing)
		if absExisting > maxSafeFloatPartSum || absExisting+absSum > maxSafeFloatPartSum {
			return false
		}
	}
	return true
}

func readColumnStringBytes(col *collections.ProjectedColumnSlice, r int) ([]byte, bool) {
	if col.DictBytes != nil {
		var c int64
		if len(col.DictCodesU32) > r {
			c = int64(col.DictCodesU32[r])
		} else {
			c = col.DictCodes[r]
		}
		if c < 0 || int(c) >= len(col.DictBytes) {
			return nil, false
		}
		return col.DictBytes[c], true
	}
	if len(col.DictOffsets) > 1 {
		var c int64
		if len(col.DictCodesU32) > r {
			c = int64(col.DictCodesU32[r])
		} else {
			c = col.DictCodes[r]
		}
		if c < 0 || int(c)+1 >= len(col.DictOffsets) {
			return nil, false
		}
		return col.DictArena[col.DictOffsets[c]:col.DictOffsets[c+1]], true
	}
	if col.Dict != nil {
		var c int64
		if len(col.DictCodesU32) > r {
			c = int64(col.DictCodesU32[r])
		} else {
			c = col.DictCodes[r]
		}
		if c < 0 || int(c) >= len(col.Dict) {
			return nil, false
		}
		return []byte(col.Dict[c]), true
	}
	if r < 0 || r >= len(col.Strings) {
		return nil, false
	}
	return []byte(col.Strings[r]), true
}

func appendArenaStr(arena *[]byte, b []byte, maxMem int64, usedMem *atomic.Int64, peakMem *atomic.Int64) (uint32, uint32, bool, error) {
	off := uint64(len(*arena))
	blen := uint64(len(b))
	if off+blen > math.MaxUint32 {
		return 0, 0, false, nil
	}
	need := int(off + blen)
	oldCap := cap(*arena)
	if need <= oldCap {
		*arena = append(*arena, b...)
		return uint32(off), uint32(blen), true, nil
	}
	targetCap := max(oldCap*2, 64)
	if targetCap < need {
		targetCap = need
	}
	if maxMem > 0 && usedMem != nil && targetCap > need {
		avail := maxMem - usedMem.Load() + int64(oldCap)
		if avail >= int64(need) && avail < int64(targetCap) {
			targetCap = int(avail)
		}
	}
	delta := int64(targetCap - oldCap)
	if usedMem != nil && !pairHashChargeMem(usedMem, peakMem, maxMem, delta) {
		return 0, 0, true, ErrMemoryLimitExceeded
	}
	grown := make([]byte, need, targetCap)
	copy(grown, *arena)
	copy(grown[int(off):], b)
	if actualDelta := int64(cap(grown) - oldCap); usedMem != nil && actualDelta != delta {
		cur := usedMem.Add(actualDelta - delta)
		if peakMem != nil && actualDelta > delta {
			updateAtomicMax(peakMem, cur)
		}
	}
	*arena = grown
	return uint32(off), uint32(blen), true, nil
}

func updateTypedAggsRow(
	batch *collections.ProjectedColumnBatch,
	specs []distinctSiblingAggSpec,
	kinds []siblingAggKind,
	dst []typedAggAccum,
	strArena *[]byte,
	r int,
	sem NullSemantics,
	maxMem int64,
	usedMem *atomic.Int64,
	peakMem *atomic.Int64,
) (bool, error) {
	for si, sp := range specs {
		acc := &dst[si]
		if sp.op == AggCountStar {
			acc.count++
			continue
		}
		col := &batch.Columns[sp.colSlot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			continue
		}
		switch kinds[si] {
		case sibKindCountOnly:
			acc.count++
		case sibKindInt64:
			v := col.Int64s[r]
			switch sp.op {
			case AggSum, AggAvg:
				acc.addInt(v)
			case AggMin:
				if acc.count == 0 || v < acc.ext {
					acc.ext = v
				}
				acc.count++
			case AggMax:
				if acc.count == 0 || v > acc.ext {
					acc.ext = v
				}
				acc.count++
			}
		case sibKindFloat64:
			var v float64
			switch sp.castMode {
			case cb1b14AggCastIntToFloat64:
				v = float64(col.Int64s[r])
			case cb1b14AggCastIntToFloat32:
				v = float64(float32(col.Int64s[r]))
			default:
				v = col.Float64s[r]
			}
			switch sp.op {
			case AggSum, AggAvg:
				if v == v || sem == NullSemanticsMongo {
					acc.setFloatSum(acc.floatSum() + v)
					acc.setFloatAbsSum(acc.floatAbsSum() + math.Abs(v))
					acc.count++
				}
			case AggMin:
				if acc.count == 0 {
					acc.setFloatExt(v)
					acc.hasNaN = v != v
				} else if !acc.hasNaN && v == v {
					if v < acc.floatExt() {
						acc.setFloatExt(v)
					}
				} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.floatExt()), sem); ok && cmp < 0 {
					acc.setFloatExt(v)
					acc.hasNaN = v != v
				}
				acc.count++
			case AggMax:
				if acc.count == 0 {
					acc.setFloatExt(v)
					acc.hasNaN = v != v
				} else if !acc.hasNaN && v == v {
					if v > acc.floatExt() {
						acc.setFloatExt(v)
					}
				} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.floatExt()), sem); ok && cmp > 0 {
					acc.setFloatExt(v)
					acc.hasNaN = v != v
				}
				acc.count++
			}
		case sibKindString:
			b, ok := readColumnStringBytes(col, r)
			if !ok {
				continue
			}
			if acc.count == 0 {
				off, blen, fits, err := appendArenaStr(strArena, b, maxMem, usedMem, peakMem)
				if err != nil || !fits {
					return fits, err
				}
				acc.setStrRange(off, blen)
				acc.count = 1
			} else {
				off, blen := acc.strRange()
				cur := (*strArena)[off : off+blen]
				cmp := bytes.Compare(b, cur)
				if (sp.op == AggMin && cmp < 0) || (sp.op == AggMax && cmp > 0) {
					nOff, nLen, fits, err := appendArenaStr(strArena, b, maxMem, usedMem, peakMem)
					if err != nil || !fits {
						return fits, err
					}
					acc.setStrRange(nOff, nLen)
				}
				acc.count++
			}
		default:
			return false, nil
		}
	}
	return true, nil
}

func mergeTypedAgg(
	dst *typedAggAccum,
	src *typedAggAccum,
	op AggOp,
	kind siblingAggKind,
	dstArena *[]byte,
	srcArena []byte,
	sem NullSemantics,
	maxMem int64,
	usedMem *atomic.Int64,
	peakMem *atomic.Int64,
) (bool, error) {
	if src.count == 0 {
		return true, nil
	}
	switch kind {
	case sibKindCountOnly:
		dst.count += src.count
		return true, nil
	case sibKindInt64:
		switch op {
		case AggSum, AggAvg:
			prev := dst.sumLo
			dst.sumLo += src.sumLo
			dst.sumHi += src.sumHi
			if dst.sumLo < prev {
				dst.sumHi++
			}
			dst.count += src.count
		case AggMin:
			if dst.count == 0 || src.ext < dst.ext {
				dst.ext = src.ext
			}
			dst.count += src.count
		case AggMax:
			if dst.count == 0 || src.ext > dst.ext {
				dst.ext = src.ext
			}
			dst.count += src.count
		}
		return true, nil
	case sibKindFloat64:
		switch op {
		case AggSum, AggAvg:
			if !checkFloatTypedAggSafe(src, dst.floatSum(), dst.count > 0) {
				return false, nil
			}
			if dst.count > 0 && !checkFloatTypedAggSafe(dst, 0, false) {
				return false, nil
			}
			dst.setFloatSum(dst.floatSum() + src.floatSum())
			dst.setFloatAbsSum(dst.floatAbsSum() + src.floatAbsSum())
			dst.count += src.count
			if !checkFloatTypedAggSafe(dst, 0, false) {
				return false, nil
			}
		case AggMin:
			sv := src.floatExt()
			if dst.count == 0 {
				dst.setFloatExt(sv)
				dst.hasNaN = src.hasNaN
			} else if !dst.hasNaN && !src.hasNaN {
				if sv < dst.floatExt() {
					dst.setFloatExt(sv)
				}
			} else if cmp, ok := CompareValues(Float64Value(sv), Float64Value(dst.floatExt()), sem); ok && cmp < 0 {
				dst.setFloatExt(sv)
				dst.hasNaN = src.hasNaN
			}
			dst.count += src.count
		case AggMax:
			sv := src.floatExt()
			if dst.count == 0 {
				dst.setFloatExt(sv)
				dst.hasNaN = src.hasNaN
			} else if !dst.hasNaN && !src.hasNaN {
				if sv > dst.floatExt() {
					dst.setFloatExt(sv)
				}
			} else if cmp, ok := CompareValues(Float64Value(sv), Float64Value(dst.floatExt()), sem); ok && cmp > 0 {
				dst.setFloatExt(sv)
				dst.hasNaN = src.hasNaN
			}
			dst.count += src.count
		}
		return true, nil
	case sibKindString:
		sOff, sLen := src.strRange()
		sb := srcArena[sOff : sOff+sLen]
		if dst.count == 0 {
			nOff, nLen, fits, err := appendArenaStr(dstArena, sb, maxMem, usedMem, peakMem)
			if err != nil || !fits {
				return fits, err
			}
			dst.setStrRange(nOff, nLen)
			dst.count = src.count
		} else {
			dOff, dLen := dst.strRange()
			db := (*dstArena)[dOff : dOff+dLen]
			cmp := bytes.Compare(sb, db)
			if (op == AggMin && cmp < 0) || (op == AggMax && cmp > 0) {
				nOff, nLen, fits, err := appendArenaStr(dstArena, sb, maxMem, usedMem, peakMem)
				if err != nil || !fits {
					return fits, err
				}
				dst.setStrRange(nOff, nLen)
			}
			dst.count += src.count
		}
		return true, nil
	default:
		return false, nil
	}
}

func finalizeTypedAggValue(
	acc *typedAggAccum,
	op AggOp,
	kind siblingAggKind,
	arena []byte,
	sem NullSemantics,
	exactIntSumString bool,
	borrowed bool,
) Value {
	switch op {
	case AggCountStar, AggCount:
		return Int64Value(acc.count)
	case AggSum:
		if acc.count == 0 {
			if sem == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		if kind == sibKindFloat64 {
			return Float64Value(acc.floatSum())
		}
		loSigned := int64(acc.sumLo)
		if (acc.sumHi == 0 && loSigned >= 0) || (acc.sumHi == -1 && loSigned < 0) {
			return Int64Value(loSigned)
		}
		sb := int128ToBigInt(acc.sumLo, acc.sumHi)
		if sb.IsInt64() {
			return Int64Value(sb.Int64())
		}
		if sem != NullSemanticsMongo && sb.IsUint64() {
			return Uint64Value(sb.Uint64())
		}
		if exactIntSumString {
			return StringValue(sb.String())
		}
		f, _ := new(big.Float).SetInt(sb).Float64()
		return Float64Value(f)
	case AggAvg:
		if acc.count == 0 {
			return NullValue()
		}
		if kind == sibKindFloat64 {
			return Float64Value(acc.floatSum() / float64(acc.count))
		}
		loSigned := int64(acc.sumLo)
		var sumF float64
		if (acc.sumHi == 0 && loSigned >= 0) || (acc.sumHi == -1 && loSigned < 0) {
			sumF = float64(loSigned)
		} else {
			sumF, _ = new(big.Float).SetInt(int128ToBigInt(acc.sumLo, acc.sumHi)).Float64()
		}
		return Float64Value(sumF / float64(acc.count))
	case AggMin, AggMax:
		if acc.count == 0 {
			return NullValue()
		}
		switch kind {
		case sibKindInt64:
			return Int64Value(acc.ext)
		case sibKindFloat64:
			return Float64Value(acc.floatExt())
		case sibKindString:
			off, blen := acc.strRange()
			if blen == 0 {
				return Value{Kind: KindString}
			}
			b := arena[off : off+blen]
			if borrowed {
				return StringBytesValue(b)
			}
			cp := make([]byte, len(b))
			copy(cp, b)
			return StringBytesValue(cp)
		}
	}
	return NullValue()
}

// int64TypedGroupTable is a pointer-free open-addressed hash table mapping
// int64 group keys to flat typedAggAccum slices.
type int64TypedGroupTable struct {
	tags     []uint8
	slotIdx  []int32
	keys     []int64
	aggs     []typedAggAccum
	strArena []byte
	numAggs  int
}

const maxPooledInt64TypedGroupTableBytes = 4 << 20 // 4 MiB cap

var int64TypedGroupTablePool sync.Pool // *int64TypedGroupTable

func newInt64TypedGroupTable(initCap int, numAggs int) *int64TypedGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	return &int64TypedGroupTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		numAggs: numAggs,
	}
}

func acquireInt64TypedGroupTable(initCap int, numAggs int, maxBytes int64) *int64TypedGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	if maxBytes > 0 {
		for c > 64 && int64(c)*5 > maxBytes {
			c >>= 1
		}
	}
	if p := int64TypedGroupTablePool.Get(); p != nil {
		t := p.(*int64TypedGroupTable)
		if maxBytes > 0 && t.approxBytes() > maxBytes {
			int64TypedGroupTablePool.Put(t)
		} else {
			if len(t.tags) < c {
				needTagBytes := int64(c) * 5
				if maxBytes <= 0 || t.approxBytes()-int64(len(t.tags))*5+needTagBytes <= maxBytes {
					t.tags = make([]uint8, c)
					t.slotIdx = make([]int32, c)
				} else {
					clear(t.tags)
				}
			} else {
				clear(t.tags)
			}
			t.keys = t.keys[:0]
			t.aggs = t.aggs[:0]
			t.strArena = nil
			t.numAggs = numAggs
			return t
		}
	}
	return newInt64TypedGroupTable(c, numAggs)
}

func releaseInt64TypedGroupTable(t *int64TypedGroupTable) {
	if t == nil || t.approxBytes() > maxPooledInt64TypedGroupTableBytes {
		return
	}
	t.keys = t.keys[:0]
	t.aggs = t.aggs[:0]
	// Drop strArena so no string backing storage is retained across queries and
	// appendArenaStr memory accounting always starts from cap == 0.
	t.strArena = nil
	t.numAggs = 0
	int64TypedGroupTablePool.Put(t)
}

func (t *int64TypedGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 + int64(cap(t.keys))*8 + int64(cap(t.aggs))*40
}

func (t *int64TypedGroupTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, k := range t.keys {
		h := fmix64(uint64(k))
		tag := uint8(h>>56) | 1
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
}

func (t *int64TypedGroupTable) projectedBytesAfterInsert() int64 {
	tagsLen := int64(len(t.tags))
	if (len(t.keys)+1)*10 >= len(t.tags)*7 {
		tagsLen *= 2
	}
	keysCap := int64(cap(t.keys))
	if len(t.keys)+1 > cap(t.keys) {
		keysCap = max(keysCap*2, max(int64(len(t.keys)+1), 8))
	}
	aggsCap := int64(cap(t.aggs))
	if t.numAggs > 0 && len(t.aggs)+t.numAggs > cap(t.aggs) {
		aggsCap = max(aggsCap*2, int64(len(t.aggs)+t.numAggs))
	}
	return tagsLen*5 + keysCap*8 + aggsCap*40
}

func (t *int64TypedGroupTable) findOrInsertCharged(
	k int64,
	accounted *int64,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) (int, bool, error) {
	h := fmix64(uint64(k))
	tag := uint8(h>>56) | 1
	mask := uint64(len(t.tags) - 1)
	pos := h & mask
	for {
		tg := t.tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			idx := int(t.slotIdx[pos])
			if t.keys[idx] == k {
				return idx, false, nil
			}
		}
		pos = (pos + 1) & mask
	}
	var reserved int64
	if accounted != nil && usedMem != nil {
		if proj := t.projectedBytesAfterInsert(); proj > *accounted {
			reserved = proj - *accounted
			if !pairHashChargeMem(usedMem, peakMem, maxMem, reserved) {
				return -1, false, ErrMemoryLimitExceeded
			}
			*accounted = proj
		}
	}
	idx, inserted := t.findOrInsert(k)
	if accounted != nil && usedMem != nil {
		actual := t.approxBytes()
		if diff := actual - *accounted; diff != 0 {
			cur := usedMem.Add(diff)
			if diff > 0 && peakMem != nil {
				updateAtomicMax(peakMem, cur)
			}
			*accounted = actual
			if maxMem > 0 && cur > maxMem {
				return -1, false, ErrMemoryLimitExceeded
			}
		}
	}
	return idx, inserted, nil
}

func (t *int64TypedGroupTable) findOrInsert(k int64) (int, bool) {
	if (len(t.keys)+1)*10 >= len(t.tags)*7 {
		t.grow()
	}
	h := fmix64(uint64(k))
	tag := uint8(h>>56) | 1
	mask := uint64(len(t.tags) - 1)
	pos := h & mask
	for {
		tg := t.tags[pos]
		if tg == 0 {
			idx := len(t.keys)
			t.tags[pos] = tag
			t.slotIdx[pos] = int32(idx)
			t.keys = append(t.keys, k)
			for i := 0; i < t.numAggs; i++ {
				t.aggs = append(t.aggs, typedAggAccum{})
			}
			return idx, true
		}
		if tg == tag {
			idx := int(t.slotIdx[pos])
			if t.keys[idx] == k {
				return idx, false
			}
		}
		pos = (pos + 1) & mask
	}
}

const (
	bytesKeyNullSentinel = uint32(math.MaxUint32)
	bytesKeyNullHash     = uint64(0x9e3779b97f4a7c15)
	keyMergeShards       = 16
)

// bytesKeyTypedGroupTable is a flat, pointer-free open-addressed hash table
// storing string or canonical multi-key group keys in a contiguous byte arena
// alongside flat typedAggAccum sibling aggregate slots.
type bytesKeyTypedGroupTable struct {
	tags        []uint8
	slotIdx     []int32
	keyHashes   []uint64
	keySpan     []uint64 // low 32 = arena offset, high 32 = length (bytesKeyNullSentinel for NULL)
	keyArena    []byte
	aggs        []typedAggAccum
	aggStrArena []byte
	numAggs     int
	limit       int
}

const (
	bytesKeyNullSpan            uint64 = uint64(bytesKeyNullSentinel) << 32
	maxPooledBytesKeyTableBytes        = 16 << 20
	bytesKeySmallPoolMaxSlots          = 4096
)

var (
	bytesKeyTypedGroupTablePool      sync.Pool // *bytesKeyTypedGroupTable (<= 4096 slots, e.g. Phase-2a shards)
	bytesKeyTypedGroupTableLargePool sync.Pool // *bytesKeyTypedGroupTable (> 4096 slots, e.g. Phase-1 worker tables)
)

func newBytesKeyTypedGroupTable(initCap int, numAggs int) *bytesKeyTypedGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	limit := (c * 7) / 10
	arenaCap := min(limit*16, 1<<20)
	var aggs []typedAggAccum
	if numAggs > 0 {
		aggs = make([]typedAggAccum, 0, limit*numAggs)
	}
	return &bytesKeyTypedGroupTable{
		tags:      make([]uint8, c),
		slotIdx:   make([]int32, c),
		keyHashes: make([]uint64, 0, limit),
		keySpan:   make([]uint64, 0, limit),
		keyArena:  make([]byte, 0, arenaCap),
		aggs:      aggs,
		numAggs:   numAggs,
		limit:     limit,
	}
}

func acquireBytesKeyTypedGroupTable(initCap int, numAggs int, maxBytes int64) *bytesKeyTypedGroupTable {
	if initCap < 64 {
		initCap = 64
	}
	c := 64
	for c < initCap {
		c <<= 1
	}
	if maxBytes > 0 {
		for c > 64 && int64(c)*5 > maxBytes {
			c >>= 1
		}
	}
	pool := &bytesKeyTypedGroupTablePool
	if c > bytesKeySmallPoolMaxSlots {
		pool = &bytesKeyTypedGroupTableLargePool
	}
	if p := pool.Get(); p != nil {
		t := p.(*bytesKeyTypedGroupTable)
		if maxBytes > 0 && t.approxBytes() > maxBytes {
			// Oversized for tight budget; return to pool and allocate right-sized.
			pool.Put(t)
		} else {
			if len(t.tags) < c {
				needTagBytes := int64(c) * 5
				if maxBytes <= 0 || t.approxBytes()-int64(len(t.tags))*5+needTagBytes <= maxBytes {
					t.tags = make([]uint8, c)
					t.slotIdx = make([]int32, c)
					t.limit = (c * 7) / 10
				} else {
					clear(t.tags)
				}
			} else {
				clear(t.tags)
			}
			t.keyHashes = t.keyHashes[:0]
			t.keySpan = t.keySpan[:0]
			t.keyArena = t.keyArena[:0]
			t.aggs = t.aggs[:0]
			t.aggStrArena = t.aggStrArena[:0]
			t.numAggs = numAggs
			return t
		}
	}
	limit := (c * 7) / 10
	entryCap := limit
	arenaCap := min(entryCap*24, 2<<20)
	if maxBytes > 0 {
		tagBytes := int64(c) * 5
		rem := maxBytes - tagBytes
		if rem <= 0 {
			entryCap = 0
			arenaCap = 0
		} else {
			perEntry := int64(16 + numAggs*40)
			if maxEntries := int((rem / 2) / perEntry); maxEntries < entryCap {
				entryCap = maxEntries
			}
			remAfterEntries := rem - int64(entryCap)*perEntry
			if remAfterEntries < int64(arenaCap) {
				if remAfterEntries > 0 {
					arenaCap = int(remAfterEntries)
				} else {
					arenaCap = 0
				}
			}
		}
	}
	t := &bytesKeyTypedGroupTable{
		tags:    make([]uint8, c),
		slotIdx: make([]int32, c),
		numAggs: numAggs,
		limit:   limit,
	}
	if entryCap > 0 {
		t.keyHashes = make([]uint64, 0, entryCap)
		t.keySpan = make([]uint64, 0, entryCap)
		if numAggs > 0 {
			t.aggs = make([]typedAggAccum, 0, entryCap*numAggs)
		}
	}
	if arenaCap > 0 {
		t.keyArena = make([]byte, 0, arenaCap)
	}
	return t
}

func releaseBytesKeyTypedGroupTable(t *bytesKeyTypedGroupTable) {
	if t == nil || t.approxBytes() > maxPooledBytesKeyTableBytes || cap(t.aggStrArena) > 1<<20 {
		return
	}
	t.keyHashes = t.keyHashes[:0]
	t.keySpan = t.keySpan[:0]
	t.keyArena = t.keyArena[:0]
	t.aggs = t.aggs[:0]
	t.aggStrArena = t.aggStrArena[:0]
	if len(t.tags) > bytesKeySmallPoolMaxSlots {
		bytesKeyTypedGroupTableLargePool.Put(t)
	} else {
		bytesKeyTypedGroupTablePool.Put(t)
	}
}

func (t *bytesKeyTypedGroupTable) approxBytes() int64 {
	return int64(len(t.tags))*5 +
		int64(cap(t.keyHashes))*8 +
		int64(cap(t.keySpan))*8 +
		int64(cap(t.keyArena)) +
		int64(cap(t.aggs))*40
}

func bytesKeyTag(h uint64) uint8 {
	t := uint8(h >> 56)
	if t == 0 {
		return 1
	}
	return t
}

func (t *bytesKeyTypedGroupTable) grow() {
	newCap := len(t.tags) * 2
	newTags := make([]uint8, newCap)
	newSlot := make([]int32, newCap)
	mask := uint64(newCap - 1)
	for i, h := range t.keyHashes {
		tag := bytesKeyTag(h)
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tag
		newSlot[pos] = int32(i)
	}
	t.tags = newTags
	t.slotIdx = newSlot
	t.limit = (newCap * 7) / 10
}

func (t *bytesKeyTypedGroupTable) appendZeroAggs() {
	if t.numAggs == 0 {
		return
	}
	need := len(t.aggs) + t.numAggs
	if cap(t.aggs) >= need {
		oldLen := len(t.aggs)
		t.aggs = t.aggs[:need]
		clear(t.aggs[oldLen:need])
		return
	}
	newCap := cap(t.aggs) * 2
	if newCap < need {
		newCap = need
	}
	grown := make([]typedAggAccum, need, newCap)
	copy(grown, t.aggs)
	t.aggs = grown
}

func (t *bytesKeyTypedGroupTable) keyBytes(idx int) ([]byte, bool) {
	span := t.keySpan[idx]
	l := uint32(span >> 32)
	if l == bytesKeyNullSentinel {
		return nil, true
	}
	off := uint32(span)
	return t.keyArena[off : off+l], false
}

func (t *bytesKeyTypedGroupTable) projectedBytesAfterInsert(addLen int) int64 {
	tagsLen := int64(len(t.tags))
	if len(t.keyHashes) >= t.limit {
		tagsLen *= 2
	}
	keysCap := int64(cap(t.keyHashes))
	if len(t.keyHashes)+1 > cap(t.keyHashes) {
		keysCap = max(keysCap*2, max(int64(len(t.keyHashes)+1), 8))
	}
	spansCap := int64(cap(t.keySpan))
	if len(t.keySpan)+1 > cap(t.keySpan) {
		spansCap = max(spansCap*2, max(int64(len(t.keySpan)+1), 8))
	}
	arenaCap := int64(cap(t.keyArena))
	if addLen > 0 && len(t.keyArena)+addLen > cap(t.keyArena) {
		arenaCap = max(arenaCap*2, max(int64(len(t.keyArena)+addLen), 64))
	}
	aggsCap := int64(cap(t.aggs))
	if t.numAggs > 0 && len(t.aggs)+t.numAggs > cap(t.aggs) {
		aggsCap = max(aggsCap*2, int64(len(t.aggs)+t.numAggs))
	}
	return tagsLen*5 + keysCap*8 + spansCap*8 + arenaCap + aggsCap*40
}

func (t *bytesKeyTypedGroupTable) findOrInsertBytesCharged(
	b []byte,
	h uint64,
	accounted *int64,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) (int, bool, bool, error) {
	tag := bytesKeyTag(h)
	tags := t.tags
	slotIdx := t.slotIdx
	keySpan := t.keySpan
	keyArena := t.keyArena
	blen := uint32(len(b))
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			span := keySpan[idx]
			if uint32(span>>32) == blen {
				off := uint32(span)
				if fastBytesEqualSameLen(keyArena[off:off+blen], b) {
					return idx, false, true, nil
				}
			}
		}
		pos = (pos + 1) & mask
	}
	if uint64(len(b)) >= uint64(bytesKeyNullSentinel) || uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
		return -1, false, false, nil
	}
	if accounted != nil && usedMem != nil {
		if proj := t.projectedBytesAfterInsert(len(b)); proj > *accounted {
			if !pairHashChargeMem(usedMem, peakMem, maxMem, proj-*accounted) {
				return -1, false, true, ErrMemoryLimitExceeded
			}
			*accounted = proj
		}
	}
	idx, inserted, fits := t.findOrInsertBytes(b, h)
	if accounted != nil && usedMem != nil {
		actual := t.approxBytes()
		if diff := actual - *accounted; diff != 0 {
			cur := usedMem.Add(diff)
			if diff > 0 && peakMem != nil {
				updateAtomicMax(peakMem, cur)
			}
			*accounted = actual
			if maxMem > 0 && cur > maxMem {
				return -1, false, true, ErrMemoryLimitExceeded
			}
		}
	}
	return idx, inserted, fits, nil
}

func (t *bytesKeyTypedGroupTable) findOrInsertNullCharged(
	accounted *int64,
	maxMem int64,
	usedMem, peakMem *atomic.Int64,
) (int, bool, error) {
	h := bytesKeyNullHash
	tag := bytesKeyTag(h)
	tags := t.tags
	slotIdx := t.slotIdx
	keySpan := t.keySpan
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			break
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if uint32(keySpan[idx]>>32) == bytesKeyNullSentinel {
				return idx, false, nil
			}
		}
		pos = (pos + 1) & mask
	}
	if accounted != nil && usedMem != nil {
		if proj := t.projectedBytesAfterInsert(0); proj > *accounted {
			if !pairHashChargeMem(usedMem, peakMem, maxMem, proj-*accounted) {
				return -1, false, ErrMemoryLimitExceeded
			}
			*accounted = proj
		}
	}
	idx, inserted := t.findOrInsertNull()
	if accounted != nil && usedMem != nil {
		actual := t.approxBytes()
		if diff := actual - *accounted; diff != 0 {
			cur := usedMem.Add(diff)
			if diff > 0 && peakMem != nil {
				updateAtomicMax(peakMem, cur)
			}
			*accounted = actual
			if maxMem > 0 && cur > maxMem {
				return -1, false, ErrMemoryLimitExceeded
			}
		}
	}
	return idx, inserted, nil
}

func encodedMultiKeyRowLen(
	batch *collections.ProjectedColumnBatch,
	keySlots []int,
	keyKinds []collections.ProjectedColumnKind,
	r int,
) (int, bool) {
	total := 0
	for ki, slot := range keySlots {
		col := &batch.Columns[slot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			total++
			continue
		}
		switch keyKinds[ki] {
		case collections.ProjectedColumnInt64:
			total += 9
		case collections.ProjectedColumnString:
			b, ok := readColumnStringBytes(col, r)
			if !ok {
				total++
				continue
			}
			total += 5 + len(b)
		case collections.ProjectedColumnBool:
			total += 2
		default:
			return 0, false
		}
	}
	return total, true
}

func (t *bytesKeyTypedGroupTable) findOrInsertBytes(b []byte, h uint64) (int, bool, bool) {
	tag := bytesKeyTag(h)
	tags := t.tags
	slotIdx := t.slotIdx
	keyHashes := t.keyHashes
	keySpan := t.keySpan
	keyArena := t.keyArena
	blen := uint32(len(b))
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			if uint64(len(b)) >= uint64(bytesKeyNullSentinel) || uint64(len(keyArena))+uint64(len(b)) > math.MaxUint32 {
				return -1, false, false
			}
			if len(keyHashes) >= t.limit {
				t.grow()
				tags = t.tags
				slotIdx = t.slotIdx
				mask = uint64(len(tags) - 1)
				pos = h & mask
				for tags[pos] != 0 {
					pos = (pos + 1) & mask
				}
			}
			idx := len(keyHashes)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keyHashes = append(keyHashes, h)
			off := uint32(len(keyArena))
			t.keyArena = append(keyArena, b...)
			t.keySpan = append(keySpan, uint64(off)|(uint64(blen)<<32))
			t.appendZeroAggs()
			return idx, true, true
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			span := keySpan[idx]
			if uint32(span>>32) == blen {
				off := uint32(span)
				if fastBytesEqualSameLen(keyArena[off:off+blen], b) {
					return idx, false, true
				}
			}
		}
		pos = (pos + 1) & mask
	}
}

func (t *bytesKeyTypedGroupTable) findOrInsertNull() (int, bool) {
	if len(t.keyHashes) >= t.limit {
		t.grow()
	}
	h := bytesKeyNullHash
	tag := bytesKeyTag(h)
	tags := t.tags
	slotIdx := t.slotIdx
	keySpan := t.keySpan
	mask := uint64(len(tags) - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			idx := len(t.keyHashes)
			tags[pos] = tag
			slotIdx[pos] = int32(idx)
			t.keyHashes = append(t.keyHashes, h)
			t.keySpan = append(keySpan, bytesKeyNullSpan)
			t.appendZeroAggs()
			return idx, true
		}
		if tg == tag {
			idx := int(slotIdx[pos])
			if uint32(keySpan[idx]>>32) == bytesKeyNullSentinel {
				return idx, false
			}
		}
		pos = (pos + 1) & mask
	}
}

func encodeMultiKeyRow(
	dst []byte,
	batch *collections.ProjectedColumnBatch,
	keySlots []int,
	keyKinds []collections.ProjectedColumnKind,
	r int,
) ([]byte, bool) {
	dst = dst[:0]
	for ki, slot := range keySlots {
		col := &batch.Columns[slot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			dst = append(dst, 0x00)
			continue
		}
		switch keyKinds[ki] {
		case collections.ProjectedColumnInt64:
			dst = append(dst, 0x01)
			dst = binary.LittleEndian.AppendUint64(dst, uint64(col.Int64s[r]))
		case collections.ProjectedColumnString:
			b, ok := readColumnStringBytes(col, r)
			if !ok {
				dst = append(dst, 0x00)
				continue
			}
			dst = append(dst, 0x02)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)))
			dst = append(dst, b...)
		case collections.ProjectedColumnBool:
			dst = append(dst, 0x03)
			if col.Bools[r] {
				dst = append(dst, 1)
			} else {
				dst = append(dst, 0)
			}
		default:
			return nil, false
		}
	}
	return dst, true
}

func decodeMultiKeyValues(raw []byte, dst []Value, keyCount int, borrowed bool) {
	pos := 0
	for ki := 0; ki < keyCount; ki++ {
		if pos >= len(raw) {
			dst[ki] = NullValue()
			continue
		}
		tag := raw[pos]
		pos++
		switch tag {
		case 0x00:
			dst[ki] = NullValue()
		case 0x01:
			v := int64(binary.LittleEndian.Uint64(raw[pos : pos+8]))
			pos += 8
			dst[ki] = Int64Value(v)
		case 0x02:
			blen := int(binary.LittleEndian.Uint32(raw[pos : pos+4]))
			pos += 4
			if blen == 0 {
				dst[ki] = Value{Kind: KindString}
				continue
			}
			b := raw[pos : pos+blen]
			pos += blen
			if borrowed {
				dst[ki] = StringBytesValue(b)
			} else {
				cp := make([]byte, blen)
				copy(cp, b)
				dst[ki] = StringBytesValue(cp)
			}
		case 0x03:
			b := raw[pos] != 0
			pos++
			dst[ki] = BoolValue(b)
		default:
			dst[ki] = NullValue()
		}
	}
}

func updateAtomicMax(dst *atomic.Int64, v int64) {
	for {
		cur := dst.Load()
		if v <= cur {
			return
		}
		if dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

// pairHashPlan describes a GROUP BY <direct key cols...> query whose
// aggregates are COUNT(DISTINCT <int64_val>) (for one distinct value column)
// plus zero or more sibling scalar aggregates (COUNT(*), COUNT, SUM, AVG, MIN, MAX).
type pairHashPlan struct {
	keySlots        []int
	valSlot         int
	distinctAggIdxs []int
	siblingAggs     []distinctSiblingAggSpec
}

func (cp *CompiledPlan) compilePairHashCountDistinct() (pairHashPlan, bool) {
	if len(cp.groupKeys) == 0 || len(cp.groupKeys) > 4 || len(cp.preProject) != 0 || len(cp.groupAggs) == 0 {
		return pairHashPlan{}, false
	}
	keySlots := make([]int, len(cp.groupKeys))
	for i, gk := range cp.groupKeys {
		ke := gk.expr
		if ke == nil || ke.kind != ExprFieldRef || ke.slotIdx < 0 || len(ke.subPath) != 0 {
			return pairHashPlan{}, false
		}
		keySlots[i] = ke.slotIdx
	}
	p := pairHashPlan{keySlots: keySlots, valSlot: -1}
	var cachedLayout *collections.CachedTypedStorageLayout
	colTypeAt := func(slot int) (collections.ColumnStoreValueType, bool) {
		if cp.col == nil || slot < 0 || slot >= len(cp.columnarFields) {
			return "", false
		}
		if cachedLayout == nil {
			var lerr error
			cachedLayout, lerr = cp.col.CachedTypedStorageLayout()
			if lerr != nil || cachedLayout == nil || !cachedLayout.Layout.Enabled {
				return "", false
			}
		}
		f, ok := cachedLayout.FieldByNameOrPath(cp.columnarFields[slot])
		if !ok && slot < len(cp.projectedFields) {
			f, ok = cachedLayout.FieldByNameOrPath(cp.projectedFields[slot])
		}
		if !ok || f.Owner != collections.TypedStorageOwnerColumnPart {
			return "", false
		}
		return f.ValueType, true
	}
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			p.siblingAggs = append(p.siblingAggs, distinctSiblingAggSpec{
				aggIdx:  i,
				op:      AggCountStar,
				colSlot: -1,
			})
		case AggCount, AggSum, AggAvg, AggMin, AggMax:
			if a.expr != nil && a.expr.kind == ExprFieldRef && a.expr.slotIdx >= 0 && len(a.expr.subPath) == 0 {
				p.siblingAggs = append(p.siblingAggs, distinctSiblingAggSpec{
					aggIdx:  i,
					op:      a.op,
					colSlot: a.expr.slotIdx,
				})
				continue
			}
			if cSlot, cMode, isFltOut, cok := unwrapCB1B14NumericAggCast(a.expr, len(cp.columnarFields), colTypeAt, cp.opts.NullSemantics); cok {
				if (cp.opts.MaxScanDocs > 0 || (cp.canStreamGroupRowsNoDistinct() && cMode == cb1b14AggCastIdentity)) && isFltOut && (a.op == AggSum || a.op == AggAvg) {
					return pairHashPlan{}, false
				}
				p.siblingAggs = append(p.siblingAggs, distinctSiblingAggSpec{
					aggIdx:   i,
					op:       a.op,
					colSlot:  cSlot,
					castMode: cMode,
				})
				continue
			}
			return pairHashPlan{}, false
		case AggCountDistinct:
			if a.expr == nil || a.expr.kind != ExprFieldRef || a.expr.slotIdx < 0 || len(a.expr.subPath) != 0 {
				return pairHashPlan{}, false
			}
			if p.valSlot < 0 {
				p.valSlot = a.expr.slotIdx
			} else if p.valSlot != a.expr.slotIdx {
				return pairHashPlan{}, false
			}
			p.distinctAggIdxs = append(p.distinctAggIdxs, i)
		default:
			return pairHashPlan{}, false
		}
	}
	if len(p.distinctAggIdxs) == 0 {
		return pairHashPlan{}, false
	}
	return p, true
}

func classifyDistinctBatchSchema(
	batch *collections.ProjectedColumnBatch,
	p pairHashPlan,
	sem NullSemantics,
) (keyKinds []collections.ProjectedColumnKind, sibKinds []siblingAggKind, int64SingleMode bool, ok bool) {
	kk, sk, _, singleI64, ok := classifyDistinctBatchSchemaWithValKind(batch, p, sem, false)
	return kk, sk, singleI64, ok
}

func classifyDistinctBatchSchemaWithValKind(
	batch *collections.ProjectedColumnBatch,
	p pairHashPlan,
	sem NullSemantics,
	allowStringVal bool,
) (keyKinds []collections.ProjectedColumnKind, sibKinds []siblingAggKind, valKind collections.ProjectedColumnKind, int64SingleMode bool, ok bool) {
	n := batch.Rows
	if p.valSlot >= len(batch.Columns) {
		return nil, nil, 0, false, false
	}
	vCol := &batch.Columns[p.valSlot]
	switch vCol.Kind {
	case collections.ProjectedColumnInt64:
		if len(vCol.Int64s) != n {
			return nil, nil, 0, false, false
		}
	case collections.ProjectedColumnString:
		if !allowStringVal {
			return nil, nil, 0, false, false
		}
		if vCol.DictBytes != nil || len(vCol.DictOffsets) > 1 || vCol.Dict != nil {
			if len(vCol.DictCodes) != n && len(vCol.DictCodesU32) != n {
				return nil, nil, 0, false, false
			}
		} else if len(vCol.Strings) != n {
			return nil, nil, 0, false, false
		}
	default:
		return nil, nil, 0, false, false
	}
	valKind = vCol.Kind

	keyKinds = make([]collections.ProjectedColumnKind, len(p.keySlots))
	for ki, slot := range p.keySlots {
		if slot >= len(batch.Columns) {
			return nil, nil, 0, false, false
		}
		kc := &batch.Columns[slot]
		if kc.Missing != nil && sem != NullSemanticsSQL {
			return nil, nil, 0, false, false
		}
		switch kc.Kind {
		case collections.ProjectedColumnInt64:
			if len(kc.Int64s) != n {
				return nil, nil, 0, false, false
			}
		case collections.ProjectedColumnString:
			if kc.DictBytes != nil || len(kc.DictOffsets) > 1 || kc.Dict != nil {
				if len(kc.DictCodes) != n && len(kc.DictCodesU32) != n {
					return nil, nil, 0, false, false
				}
			} else if len(kc.Strings) != n {
				return nil, nil, 0, false, false
			}
		case collections.ProjectedColumnBool:
			if len(p.keySlots) == 1 || len(kc.Bools) != n {
				return nil, nil, 0, false, false
			}
		default:
			return nil, nil, 0, false, false
		}
		keyKinds[ki] = kc.Kind
	}

	sibKinds = make([]siblingAggKind, len(p.siblingAggs))
	for si, sp := range p.siblingAggs {
		if sp.op == AggCountStar {
			sibKinds[si] = sibKindCountOnly
			continue
		}
		if sp.colSlot >= len(batch.Columns) {
			return nil, nil, 0, false, false
		}
		sc := &batch.Columns[sp.colSlot]
		if sp.op == AggCount {
			sibKinds[si] = sibKindCountOnly
			continue
		}
		if sp.castMode != cb1b14AggCastIdentity {
			if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
				return nil, nil, 0, false, false
			}
			sibKinds[si] = sibKindFloat64
			continue
		}
		switch sc.Kind {
		case collections.ProjectedColumnInt64:
			if len(sc.Int64s) != n {
				return nil, nil, 0, false, false
			}
			sibKinds[si] = sibKindInt64
		case collections.ProjectedColumnFloat64:
			if len(sc.Float64s) != n {
				return nil, nil, 0, false, false
			}
			sibKinds[si] = sibKindFloat64
		case collections.ProjectedColumnString:
			if sp.op != AggMin && sp.op != AggMax {
				return nil, nil, 0, false, false
			}
			if sc.DictBytes != nil || len(sc.DictOffsets) > 1 || sc.Dict != nil {
				if len(sc.DictCodes) != n && len(sc.DictCodesU32) != n {
					return nil, nil, 0, false, false
				}
			} else if len(sc.Strings) != n {
				return nil, nil, 0, false, false
			}
			sibKinds[si] = sibKindString
		default:
			return nil, nil, 0, false, false
		}
	}

	int64SingleMode = len(p.keySlots) == 1 && keyKinds[0] == collections.ProjectedColumnInt64
	return keyKinds, sibKinds, valKind, int64SingleMode, true
}

func validateDistinctBatchSchema(
	batch *collections.ProjectedColumnBatch,
	p pairHashPlan,
	keyKinds []collections.ProjectedColumnKind,
	sibKinds []siblingAggKind,
	sem NullSemantics,
) bool {
	return validateDistinctBatchSchemaWithValKind(batch, p, keyKinds, sibKinds, collections.ProjectedColumnInt64, sem)
}

func validateDistinctBatchSchemaWithValKind(
	batch *collections.ProjectedColumnBatch,
	p pairHashPlan,
	keyKinds []collections.ProjectedColumnKind,
	sibKinds []siblingAggKind,
	valKind collections.ProjectedColumnKind,
	sem NullSemantics,
) bool {
	n := batch.Rows
	if p.valSlot >= len(batch.Columns) {
		return false
	}
	vCol := &batch.Columns[p.valSlot]
	if vCol.Kind != valKind {
		return false
	}
	switch valKind {
	case collections.ProjectedColumnInt64:
		if len(vCol.Int64s) != n {
			return false
		}
	case collections.ProjectedColumnString:
		if vCol.DictBytes != nil || len(vCol.DictOffsets) > 1 || vCol.Dict != nil {
			if len(vCol.DictCodes) != n && len(vCol.DictCodesU32) != n {
				return false
			}
		} else if len(vCol.Strings) != n {
			return false
		}
	default:
		return false
	}
	for ki, slot := range p.keySlots {
		if slot >= len(batch.Columns) {
			return false
		}
		kc := &batch.Columns[slot]
		if kc.Kind != keyKinds[ki] {
			return false
		}
		if kc.Missing != nil && sem != NullSemanticsSQL {
			return false
		}
		switch kc.Kind {
		case collections.ProjectedColumnInt64:
			if len(kc.Int64s) != n {
				return false
			}
		case collections.ProjectedColumnString:
			if kc.DictBytes != nil || len(kc.DictOffsets) > 1 || kc.Dict != nil {
				if len(kc.DictCodes) != n && len(kc.DictCodesU32) != n {
					return false
				}
			} else if len(kc.Strings) != n {
				return false
			}
		case collections.ProjectedColumnBool:
			if len(kc.Bools) != n {
				return false
			}
		default:
			return false
		}
	}
	for si, sp := range p.siblingAggs {
		if sp.op == AggCountStar {
			continue
		}
		if sp.colSlot >= len(batch.Columns) {
			return false
		}
		sc := &batch.Columns[sp.colSlot]
		switch sibKinds[si] {
		case sibKindCountOnly:
			// Any column kind works for COUNT(col).
		case sibKindInt64:
			if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
				return false
			}
		case sibKindFloat64:
			if sp.castMode != cb1b14AggCastIdentity {
				if sc.Kind != collections.ProjectedColumnInt64 || len(sc.Int64s) != n {
					return false
				}
			} else if sc.Kind != collections.ProjectedColumnFloat64 || len(sc.Float64s) != n {
				return false
			}
		case sibKindString:
			if sc.Kind != collections.ProjectedColumnString {
				return false
			}
			if sc.DictBytes != nil || len(sc.DictOffsets) > 1 || sc.Dict != nil {
				if len(sc.DictCodes) != n && len(sc.DictCodesU32) != n {
					return false
				}
			} else if len(sc.Strings) != n {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// finalizeTypedDistinctGroups mirrors finalizeGroupedTable without rebuilding
// an intermediate arenaGroupTable, avoiding copying millions of string keys
// on high-cardinality GROUP BY ... ORDER BY ... LIMIT queries (e.g. Q13).
func (cp *CompiledPlan) finalizeTypedDistinctGroups(
	ctx context.Context,
	totalGroups int,
	tupleCols int,
	fillBorrowed func(idx int, dst []Value),
	materializeOwned func(idx int) []Value,
	maxMem int64,
	stats *ExecutionStats,
) ([]Row, error) {
	if totalGroups == 0 {
		return nil, nil
	}
	if cp.canStreamGroupRows() {
		return cp.streamGroupedEntriesToSink(ctx, totalGroups, tupleCols, fillBorrowed, materializeOwned, maxMem, stats)
	}
	if cp.plan.Distinct || cp.plan.Limit <= 0 {
		tuples := make([][]Value, totalGroups)
		for i := 0; i < totalGroups; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			tuples[i] = materializeOwned(i)
		}
		return cp.finalizeGroupedTuples(ctx, tuples, stats)
	}

	offset := cp.plan.Offset
	if offset < 0 {
		offset = 0
	}
	if cp.havingExpr == nil && offset >= totalGroups {
		return nil, nil
	}
	keep := totalGroups
	if offset < totalGroups && cp.plan.Limit < totalGroups-offset {
		keep = offset + cp.plan.Limit
	}

	// Fast path A: no ORDER BY, no HAVING, LIMIT < totalGroups.
	if len(cp.orderBy) == 0 && cp.havingExpr == nil && keep < totalGroups {
		selected := make([][]Value, 0, keep-offset)
		for i := offset; i < keep; i++ {
			selected = append(selected, materializeOwned(i))
		}
		return cp.emitGroupedRows(ctx, selected, stats)
	}

	// Fast path B: ORDER BY + LIMIT where keep is much smaller than totalGroups.
	if len(cp.orderBy) > 0 && keep > 0 && keep < totalGroups/4 {
		scratch := AcquireExecutorScratch(maxMem)
		defer scratch.Release()

		tupScratch := make([]Value, tupleCols)
		keyScratch := make([]Value, len(cp.orderBy))
		h := make([]topKGroupEntry, 0, keep)

		worse := func(i, j int) bool {
			return cp.compareTopKGroup(h[i].keys, h[i].entryIdx, h[j].keys, h[j].entryIdx) > 0
		}
		siftUp := func(i int) {
			for i > 0 {
				p := (i - 1) / 2
				if !worse(i, p) {
					break
				}
				h[i], h[p] = h[p], h[i]
				i = p
			}
		}
		siftDown := func(i int) {
			hn := len(h)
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
				h[i], h[best] = h[best], h[i]
				i = best
			}
		}

		var heapMem int64
		for i := 0; i < totalGroups; i++ {
			if i&1023 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			fillBorrowed(i, tupScratch)
			if cp.havingExpr != nil {
				ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				scratch.RowArena.Reset()
				if !ok {
					continue
				}
			}
			for oi, ob := range cp.orderBy {
				v, err := ob.expr.Eval(tupScratch, RowMeta{}, &scratch.RowArena, cp.opts.NullSemantics)
				if err != nil {
					return nil, err
				}
				keyScratch[oi] = v
			}

			if len(h) < keep {
				owned := make([]Value, len(cp.orderBy))
				var entryBytes int64
				for oi := range owned {
					owned[oi] = CloneValueOwned(keyScratch[oi])
					entryBytes += ValueApproxBytes(owned[oi])
				}
				scratch.RowArena.Reset()
				heapMem += entryBytes
				if maxMem > 0 && heapMem > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
				h = append(h, topKGroupEntry{entryIdx: i, keys: owned})
				siftUp(len(h) - 1)
				continue
			}

			if cp.compareTopKGroup(keyScratch, i, h[0].keys, h[0].entryIdx) < 0 {
				owned := h[0].keys
				var oldBytes, newBytes int64
				for oi := range owned {
					oldBytes += ValueApproxBytes(owned[oi])
					owned[oi] = CloneValueOwned(keyScratch[oi])
					newBytes += ValueApproxBytes(owned[oi])
				}
				scratch.RowArena.Reset()
				heapMem += newBytes - oldBytes
				if maxMem > 0 && heapMem > maxMem {
					return nil, ErrMemoryLimitExceeded
				}
				h[0] = topKGroupEntry{entryIdx: i, keys: owned}
				siftDown(0)
			} else {
				scratch.RowArena.Reset()
			}
		}

		sort.Slice(h, func(i, j int) bool {
			return cp.compareTopKGroup(h[i].keys, h[i].entryIdx, h[j].keys, h[j].entryIdx) < 0
		})
		if offset >= len(h) {
			return nil, nil
		}
		h = h[offset:]
		if len(h) > cp.plan.Limit {
			h = h[:cp.plan.Limit]
		}
		selected := make([][]Value, len(h))
		for i, item := range h {
			selected[i] = materializeOwned(item.entryIdx)
		}
		return cp.emitGroupedRows(ctx, selected, stats)
	}

	tuples := make([][]Value, totalGroups)
	for i := 0; i < totalGroups; i++ {
		if i&1023 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		tuples[i] = materializeOwned(i)
	}
	return cp.finalizeGroupedTuples(ctx, tuples, stats)
}

// ============================================================================
// Lock-Free 2-Phase L2-Partitioned Pair-Hash COUNT(DISTINCT) & PREWHERE
// ============================================================================

const (
	pairL2DefaultParts = 512  // default L2-resident partitions for <= 128 workers
	pairL2MaxParts     = 1024 // upper partition cap for > 128 workers (5.33 parts/worker at 192c)
	pairL2DefaultStage = 32   // 512 * 32 * 16B = 256 KiB per worker (L2-resident)
	pairL2DefaultChunk = 512  // 512 * 16B = 8 KiB per chunk (pointer-free, L1-friendly)
	pairL2MaxInitTable = 65536
	pairL2MaxPoolSlots = 131072 // <= 2.2 MiB pooled per Phase-2 worker

	dictPairCacheSize = 2048 // 2048 * 16B = 32 KiB per worker (L1d-resident)
	dictPairCacheMask = dictPairCacheSize - 1
)

type pairHashChunk struct {
	vals []pairHashKV
	next *pairHashChunk
}

// dictPairCache is a per-part L1-resident generation-stamped direct-mapped
// cache of (dictCode, int64) pairs already observed within the current part.
// On dictionary-encoded string group keys, repeated (dictCode, val) pairs hit
// this cache in O(1) without touching string bytes, xxh3, or global tables.
type dictPairCacheEntry struct {
	gen  uint32
	code uint32
	val  int64
}

type dictPairCache struct {
	gen     uint32
	entries [dictPairCacheSize]dictPairCacheEntry
}

func (c *dictPairCache) nextPart() {
	c.gen++
	if c.gen == 0 {
		clear(c.entries[:])
		c.gen = 1
	}
}

func (c *dictPairCache) seenOrRecord(code uint32, val int64) bool {
	h := uint64(code)*0x9e3779b97f4a7c15 ^ uint64(val)*0xbf58476d1ce4e5b9
	idx := (h ^ (h >> 32)) & dictPairCacheMask
	ent := &c.entries[idx]
	if ent.gen == c.gen && ent.code == code && ent.val == val {
		return true
	}
	ent.gen = c.gen
	ent.code = code
	ent.val = val
	return false
}

const (
	partPairDedupCap        = 8192 // L2-resident open-addressed table (160 KiB)
	partPairDedupMask       = partPairDedupCap - 1
	partPairDedupMaxEntries = 4096                  // 50% max load factor (~1.5 avg probe)
	partPairDedupBytes      = partPairDedupCap * 20 // 4B gen + 16B pairHashKV = 160 KiB
)

// partPairDedupForceDisable is an internal test-only toggle used by A/B
// benchmarks and parity tests to compare low-cardinality per-part pre-dedup
// against direct scatter + pairSeenCache.
var (
	partPairDedupForceDisable atomic.Bool
	pairHashL2ExecHits        atomic.Int64
	pairHashL2LastNumParts    atomic.Int64
)

// partPairDedupTable is a pooled, generation-stamped L2-resident open-addressed
// hash set for exact per-part pre-deduplication of (k, v) pairs before global
// scatter/merge. On low-cardinality parts (where unique pairs are small
// relative to row count), it eliminates 100% of intra-part duplicates across
// all granules of the part, cutting global chunk allocations and Phase-2 hash
// table traffic. On high-cardinality parts, an adaptive unique-ratio probe
// check disables it after 512..1024 non-consecutive probes so high-cardinality
// scans pay near-zero overhead.
type partPairDedupTable struct {
	gen      uint32
	count    uint32
	probes   uint32
	disabled bool
	gens     [partPairDedupCap]uint32
	pairs    [partPairDedupCap]pairHashKV
}

func (t *partPairDedupTable) nextPart() {
	t.gen++
	if t.gen == 0 {
		clear(t.gens[:])
		t.gen = 1
	}
	t.count = 0
	t.probes = 0
	t.disabled = false
}

func (t *partPairDedupTable) seenOrInsert(k, v int64, h uint64) bool {
	gen := t.gen
	pos := h & partPairDedupMask
	for {
		if t.gens[pos] != gen {
			t.gens[pos] = gen
			t.pairs[pos] = pairHashKV{k: k, v: v}
			t.count++
			t.probes++
			if t.count >= partPairDedupMaxEntries ||
				(t.probes == 2048 && t.count > 1536) ||
				(t.probes == 4096 && t.count > 2560) {
				t.disabled = true
			}
			return false
		}
		if t.pairs[pos].k == k && t.pairs[pos].v == v {
			t.probes++
			return true
		}
		pos = (pos + 1) & partPairDedupMask
	}
}

// pairL2WorkerMeta pools the per-worker partition pointer/counter slices
// (chunkPtrs, stageLen, partCounts) keyed by numParts so high-core queries
// avoid allocating up to 393K GC-scanned *pairHashChunk pointers per query.
type pairL2WorkerMeta struct {
	numParts   int
	chunkPtrs  []*pairHashChunk // len == numParts*2: heads = [:numParts], cur = [numParts:]
	stageLen   []uint16         // len == numParts
	partCounts []int            // len == numParts
}

var (
	pairL2WorkerMetaPool64   sync.Pool // *pairL2WorkerMeta (numParts == 64)
	pairL2WorkerMetaPool128  sync.Pool // *pairL2WorkerMeta (numParts == 128)
	pairL2WorkerMetaPool256  sync.Pool // *pairL2WorkerMeta (numParts == 256)
	pairL2WorkerMetaPool512  sync.Pool // *pairL2WorkerMeta (numParts == 512)
	pairL2WorkerMetaPool1024 sync.Pool // *pairL2WorkerMeta (numParts == 1024)
)

func pairL2WorkerMetaPoolFor(numParts int) *sync.Pool {
	switch numParts {
	case 64:
		return &pairL2WorkerMetaPool64
	case 128:
		return &pairL2WorkerMetaPool128
	case 256:
		return &pairL2WorkerMetaPool256
	case pairL2DefaultParts:
		return &pairL2WorkerMetaPool512
	case pairL2MaxParts:
		return &pairL2WorkerMetaPool1024
	default:
		return nil
	}
}

func acquirePairL2WorkerMeta(numParts int) *pairL2WorkerMeta {
	if pool := pairL2WorkerMetaPoolFor(numParts); pool != nil {
		if p := pool.Get(); p != nil {
			m := p.(*pairL2WorkerMeta)
			if m.numParts == numParts &&
				len(m.chunkPtrs) == numParts*2 &&
				len(m.stageLen) == numParts &&
				len(m.partCounts) == numParts {
				return m
			}
		}
	}
	return &pairL2WorkerMeta{
		numParts:   numParts,
		chunkPtrs:  make([]*pairHashChunk, numParts*2),
		stageLen:   make([]uint16, numParts),
		partCounts: make([]int, numParts),
	}
}

func releasePairL2WorkerMeta(m *pairL2WorkerMeta) {
	if m == nil {
		return
	}
	// Strictly clear chunkPtrs before returning to pool so zero *pairHashChunk
	// pointers are retained for GC, and zero stageLen/partCounts for O(1) reuse.
	clear(m.chunkPtrs)
	clear(m.stageLen)
	clear(m.partCounts)
	if pool := pairL2WorkerMetaPoolFor(m.numParts); pool != nil {
		pool.Put(m)
	}
}

var (
	pairL2StagePool = sync.Pool{
		New: func() any {
			buf := make([]pairHashKV, pairL2DefaultParts*pairL2DefaultStage)
			return &buf
		},
	}
	pairL2StagePool1024 = sync.Pool{
		New: func() any {
			buf := make([]pairHashKV, pairL2MaxParts*pairL2DefaultStage)
			return &buf
		},
	}
	pairL2ChunkPool = sync.Pool{
		New: func() any {
			return &pairHashChunk{vals: make([]pairHashKV, 0, pairL2DefaultChunk)}
		},
	}
	pairFlatSetPool   sync.Pool // *pairFlatSet
	pairSeenCachePool sync.Pool // *pairSeenCache
	dictPairCachePool sync.Pool // *dictPairCache
	dictCodeCachePool sync.Pool // *dictCodeCache
	partPairDedupPool sync.Pool // *partPairDedupTable
)

func acquirePartPairDedupTable() *partPairDedupTable {
	if p := partPairDedupPool.Get(); p != nil {
		t := p.(*partPairDedupTable)
		t.nextPart()
		return t
	}
	return &partPairDedupTable{gen: 1}
}

func releasePartPairDedupTable(t *partPairDedupTable) {
	if t == nil {
		return
	}
	partPairDedupPool.Put(t)
}

// dictCodeCache holds a reusable generation-stamped per-part dictionary code
// lookup table mapping dictCode -> (localGID, keyHash) or dictCodeRejected.
// Pooling preserves gen across queries so reuse is O(1) with zero memclr.
type dictCodeCache struct {
	gen     uint32
	entries []dictCodeCacheEntry
}

func (c *dictCodeCache) nextPart(needLen int) {
	c.entries = c.entries[:needLen]
	c.gen++
	if c.gen == 0 {
		clear(c.entries[:cap(c.entries)])
		c.gen = 1
	}
}

func acquireDictCodeCache(needLen int, maxBytes int64) *dictCodeCache {
	if needLen <= 0 {
		return nil
	}
	if maxBytes > 0 && int64(needLen)*16 > maxBytes {
		return nil
	}
	if p := dictCodeCachePool.Get(); p != nil {
		c := p.(*dictCodeCache)
		capBytes := int64(cap(c.entries)) * 16
		if maxBytes > 0 && capBytes > maxBytes {
			// Oversized pooled buffer for tight budget; return and allocate right-sized.
			dictCodeCachePool.Put(c)
		} else if cap(c.entries) >= needLen {
			c.nextPart(needLen)
			return c
		} else {
			dictCodeCachePool.Put(c)
		}
	}
	allocCap := 64
	for allocCap < needLen {
		allocCap <<= 1
	}
	if maxBytes > 0 && int64(allocCap)*16 > maxBytes {
		allocCap = needLen
	}
	return &dictCodeCache{
		gen:     1,
		entries: make([]dictCodeCacheEntry, needLen, allocCap),
	}
}

func releaseDictCodeCache(c *dictCodeCache) {
	if c == nil || cap(c.entries) == 0 || int64(cap(c.entries))*16 > maxPooledColumnarSlabBytes {
		return
	}
	c.entries = c.entries[:0]
	dictCodeCachePool.Put(c)
}

func acquirePairHashChunk(chunkCap int) *pairHashChunk {
	if chunkCap == pairL2DefaultChunk {
		c := pairL2ChunkPool.Get().(*pairHashChunk)
		c.vals = c.vals[:0]
		c.next = nil
		return c
	}
	return &pairHashChunk{vals: make([]pairHashKV, 0, chunkCap)}
}

func releasePairHashChunk(c *pairHashChunk) {
	if c == nil {
		return
	}
	c.next = nil
	if cap(c.vals) == pairL2DefaultChunk {
		c.vals = c.vals[:0]
		pairL2ChunkPool.Put(c)
	}
}

func acquirePairSeenCache() *pairSeenCache {
	if p := pairSeenCachePool.Get(); p != nil {
		c := p.(*pairSeenCache)
		clear(c.valid[:])
		return c
	}
	return &pairSeenCache{}
}

func releasePairSeenCache(c *pairSeenCache) {
	if c == nil {
		return
	}
	pairSeenCachePool.Put(c)
}

func acquireDictPairCache() *dictPairCache {
	if p := dictPairCachePool.Get(); p != nil {
		c := p.(*dictPairCache)
		c.nextPart()
		return c
	}
	return &dictPairCache{gen: 1}
}

func releaseDictPairCache(c *dictPairCache) {
	if c == nil {
		return
	}
	dictPairCachePool.Put(c)
}

func pairHashChargeMem(usedMem, peakMem *atomic.Int64, maxMem, delta int64) bool {
	if delta < 0 {
		usedMem.Add(delta)
		return true
	}
	return tryReserveAtomicMem(usedMem, peakMem, delta, maxMem)
}

// pairFlatTag derives an 8-bit non-zero fingerprint tag from bits 46..53 of h,
// disjoint from both the top-10 partition bits (54..63) and low bucket bits.
func pairFlatTag(h uint64) uint8 {
	t := uint8(h >> 46)
	if t == 0 {
		return 1
	}
	return t
}

// pairFlatSet is a zero-indirection, pointer-free L2-resident open-addressed
// set of (k, v) int64 pairs storing tags and slots directly without slotIdx
// indirection. Backing slices are reused across partitions via resetFor.
type pairFlatSet struct {
	tags   []uint8
	slots  []pairHashKV
	active int
	count  int
	limit  int
}

func (s *pairFlatSet) resetFor(needCap int, maxMem int64, usedMem, peakMem *atomic.Int64, heldBytes *int64) error {
	if needCap < 64 {
		needCap = 64
	}
	c := 64
	for c < needCap {
		c <<= 1
	}
	if cap(s.tags) >= c && cap(s.slots) >= c {
		s.tags = s.tags[:c]
		clear(s.tags)
		s.slots = s.slots[:c]
		s.active = c
		s.count = 0
		s.limit = (c * 7) / 10
		return nil
	}
	if *heldBytes > 0 {
		usedMem.Add(-*heldBytes)
		*heldBytes = 0
	}
	s.tags = nil
	s.slots = nil
	newBytes := int64(c) * 17
	if !pairHashChargeMem(usedMem, peakMem, maxMem, newBytes) {
		return ErrMemoryLimitExceeded
	}
	s.tags = make([]uint8, c)
	s.slots = make([]pairHashKV, c)
	*heldBytes = newBytes
	s.active = c
	s.count = 0
	s.limit = (c * 7) / 10
	return nil
}

func (s *pairFlatSet) grow(maxMem int64, usedMem, peakMem *atomic.Int64, heldBytes *int64) error {
	newCap := s.active * 2
	if newCap < 64 {
		newCap = 64
	}
	newBytes := int64(newCap) * 17
	if !pairHashChargeMem(usedMem, peakMem, maxMem, newBytes) {
		return ErrMemoryLimitExceeded
	}
	newTags := make([]uint8, newCap)
	newSlots := make([]pairHashKV, newCap)
	mask := uint64(newCap - 1)
	oldTags := s.tags[:s.active]
	oldSlots := s.slots[:s.active]
	for i, tg := range oldTags {
		if tg == 0 {
			continue
		}
		kv := oldSlots[i]
		h := pairHash(kv.k, kv.v)
		pos := h & mask
		for newTags[pos] != 0 {
			pos = (pos + 1) & mask
		}
		newTags[pos] = tg
		newSlots[pos] = kv
	}
	if *heldBytes > 0 {
		usedMem.Add(-*heldBytes)
	}
	s.tags = newTags
	s.slots = newSlots
	s.active = newCap
	s.limit = (newCap * 7) / 10
	*heldBytes = newBytes
	return nil
}

func (s *pairFlatSet) insert(k, v int64, maxMem int64, usedMem, peakMem *atomic.Int64, heldBytes *int64) (bool, error) {
	h := pairHash(k, v)
	tag := pairFlatTag(h)
	tags := s.tags
	slots := s.slots
	mask := uint64(s.active - 1)
	pos := h & mask
	for {
		tg := tags[pos]
		if tg == 0 {
			if s.count >= s.limit {
				if err := s.grow(maxMem, usedMem, peakMem, heldBytes); err != nil {
					return false, err
				}
				tags = s.tags
				slots = s.slots
				mask = uint64(s.active - 1)
				pos = h & mask
				for tags[pos] != 0 {
					pos = (pos + 1) & mask
				}
			}
			tags[pos] = tag
			slots[pos] = pairHashKV{k: k, v: v}
			s.count++
			return true, nil
		}
		if tg == tag {
			p := slots[pos]
			if p.k == k && p.v == v {
				return false, nil
			}
		}
		pos = (pos + 1) & mask
	}
}

func acquirePairFlatSet(maxMem int64, usedMem, peakMem *atomic.Int64, heldBytes *int64) *pairFlatSet {
	// Skip variable-capacity pooled tables for memory-bounded queries so a
	// prior high-cardinality query cannot pin an oversized buffer against a
	// tighter MaxMemoryBytes budget.
	if maxMem <= 0 {
		if pooled := pairFlatSetPool.Get(); pooled != nil {
			s := pooled.(*pairFlatSet)
			tblBytes := int64(cap(s.tags)) + int64(cap(s.slots))*16
			if tblBytes > 0 && pairHashChargeMem(usedMem, peakMem, maxMem, tblBytes) {
				*heldBytes = tblBytes
				return s
			}
			pairFlatSetPool.Put(s)
		}
	}
	return &pairFlatSet{}
}

func releasePairFlatSet(s *pairFlatSet, usedMem *atomic.Int64, heldBytes *int64) {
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
		pairFlatSetPool.Put(s)
	}
}

func choosePairL2Layout(workers int, maxMem int64) (numParts, stageCap, chunkCap int) {
	if workers < 1 {
		workers = 1
	}
	p1Workers := phase1ScatterWorkers(workers)
	numParts = phase2TargetParts(workers, pairL2DefaultParts, pairL2MaxParts)
	stageCap = pairL2DefaultStage
	chunkCap = pairL2DefaultChunk
	if maxMem > 0 {
		stageBudget := maxMem / 4
		for numParts > 16 && int64(p1Workers)*int64(numParts) > stageBudget/(8*16) {
			numParts >>= 1
		}
		if int64(p1Workers)*int64(numParts) > stageBudget/(8*16) {
			numParts = 16
			if int64(p1Workers)*16 > stageBudget/(4*16) {
				numParts = 1
			}
		}
		for stageCap > 4 && int64(p1Workers)*int64(numParts)*int64(stageCap) > stageBudget/16 {
			stageCap >>= 1
		}
		chunkBudget := maxMem / 2
		for chunkCap > stageCap && int64(p1Workers)*int64(numParts)*int64(chunkCap) > chunkBudget/16 {
			chunkCap >>= 1
		}
		if chunkCap < stageCap {
			chunkCap = stageCap
		}
	}
	return numParts, stageCap, chunkCap
}

// computePairHashFilterOnlyColumns returns a FilterOnlyColumns mask for
// pair-hash and dict-key partitioned COUNT(DISTINCT) scans, marking columns
// used strictly by fastFilter with bound zone predicates (never read as group
// keys, distinct values, or sibling aggregate inputs).
func computePairHashFilterOnlyColumns(
	cp *CompiledPlan,
	p pairHashPlan,
	fastFilter []columnarFastPred,
	zonePreds []collections.ColumnZonePredicate,
) []bool {
	if len(fastFilter) == 0 || len(zonePreds) == 0 {
		return nil
	}
	nonFilterSlots := make(map[int]bool, len(cp.columnarFields))
	for _, pp := range cp.preProject {
		collectCompiledExprSlots(pp.expr, nonFilterSlots)
	}
	for _, gk := range cp.groupKeys {
		collectCompiledExprSlots(gk.expr, nonFilterSlots)
	}
	for _, a := range cp.groupAggs {
		collectCompiledExprSlots(a.expr, nonFilterSlots)
	}
	for _, ks := range p.keySlots {
		if ks >= 0 {
			nonFilterSlots[ks] = true
		}
	}
	if p.valSlot >= 0 {
		nonFilterSlots[p.valSlot] = true
	}
	for _, sa := range p.siblingAggs {
		if sa.colSlot >= 0 {
			nonFilterSlots[sa.colSlot] = true
		}
	}
	return computeColumnarFilterOnlyColumns(
		cp.col.MetaView(),
		cp.projectedFields,
		cp.columnarFields,
		fastFilter,
		zonePreds,
		cp.opts.NullSemantics,
		nonFilterSlots,
	)
}

// sameColDictFilterCache caches classified same-column dictionary filter state
// across zero-copy granules of the same part (keyed by part identity, dictLen,
// and AlwaysTrueZoneMask).
type sameColDictFilterCache struct {
	valid          bool
	empty          bool
	gen            uint64
	partID         uint64
	partIdx        int
	dictLen        int
	alwaysTrueMask uint64
	filterMode     dictKeyFilterMode
	filterCode     int64
	filterHits     int
	sameColLUT     []uint8
	curMem         *atomic.Int64
	maxMem         int64
	scratch1Acc    int64
	scratch2Acc    int64
}

func (c *sameColDictFilterCache) setMemoryBudget(cur *atomic.Int64, maxMem int64) {
	c.curMem = cur
	c.maxMem = maxMem
}

func (c *sameColDictFilterCache) release() {
	if c.curMem != nil {
		if total := c.scratch1Acc + c.scratch2Acc; total > 0 {
			c.curMem.Add(-total)
		}
	}
	c.scratch1Acc = 0
	c.scratch2Acc = 0
	c.sameColLUT = nil
	c.valid = false
}

func (c *sameColDictFilterCache) ensureScratch(slot int, buf *[]uint8, want int) error {
	if want <= 0 {
		*buf = (*buf)[:0]
		return nil
	}
	if c != nil && c.curMem != nil && c.maxMem > 0 {
		acc := &c.scratch1Acc
		if slot == 2 {
			acc = &c.scratch2Acc
		}
		need := int64(want)
		if delta := need - *acc; delta > 0 {
			for {
				cur := c.curMem.Load()
				if cur+delta > c.maxMem {
					return ErrMemoryLimitExceeded
				}
				if c.curMem.CompareAndSwap(cur, cur+delta) {
					*acc = need
					break
				}
			}
		}
	} else if c != nil && c.curMem != nil {
		acc := &c.scratch1Acc
		if slot == 2 {
			acc = &c.scratch2Acc
		}
		need := int64(want)
		if delta := need - *acc; delta > 0 {
			c.curMem.Add(delta)
			*acc = need
		}
	}
	if cap(*buf) < want {
		*buf = make([]uint8, want)
	} else {
		*buf = (*buf)[:want]
	}
	return nil
}

func classifyDictFilterLUT(lut []uint8, hits, dictLen int) (dictKeyFilterMode, int64) {
	switch {
	case hits <= 0:
		return dictFilterEmpty, 0
	case hits == dictLen:
		return dictFilterAll, 0
	case hits == 1:
		for ci, b := range lut {
			if b != 0 {
				return dictFilterSingleIncl, int64(ci)
			}
		}
		return dictFilterEmpty, 0
	case hits == dictLen-1:
		for ci, b := range lut {
			if b == 0 {
				return dictFilterSingleExcl, int64(ci)
			}
		}
		return dictFilterAll, 0
	default:
		return dictFilterLUTMode, 0
	}
}

// resolveSameColDictFilter resolves a same-column dictionary filter for batch,
// reusing per-part LUTs from PreFilterGranule or sameColDictFilterCache and
// skipping predicates guaranteed always-true on batch.
func resolveSameColDictFilter(
	cache *sameColDictFilterCache,
	preFilter *columnarPreFilterSpec,
	workerID int,
	batch *collections.ProjectedColumnBatch,
	keyCol0 *collections.ProjectedColumnSlice,
	fastFilter []columnarFastPred,
	sem NullSemantics,
	lutScratch *[]uint8,
	lutScratch2 *[]uint8,
) (filterMode dictKeyFilterMode, filterCode int64, filterHits int, filterLUT []uint8, err error) {
	dictLen := dictColumnLen(keyCol0)
	if dictLen == 0 {
		return dictFilterEmpty, 0, 0, nil, nil
	}
	if allColumnarFastPredsAlwaysTrue(batch, fastFilter, sem) {
		return dictFilterAll, 0, dictLen, nil, nil
	}
	canCache := cache != nil && (batch.Generation != 0 || batch.PartID != 0) && len(batch.AlwaysTrueZonePreds) == 0
	if canCache && cache.valid &&
		cache.gen == batch.Generation && cache.partID == batch.PartID && cache.partIdx == batch.PartIdx &&
		cache.dictLen == dictLen && cache.alwaysTrueMask == batch.AlwaysTrueZoneMask {
		if cache.empty || cache.filterMode == dictFilterEmpty {
			return dictFilterEmpty, 0, 0, nil, nil
		}
		return cache.filterMode, cache.filterCode, cache.filterHits, cache.sameColLUT, nil
	}

	borrowedFromPreFilter := false
	if cachedLuts, cachedOrder, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
		if len(cachedOrder) == 1 {
			predIdx := cachedOrder[0]
			lut := cachedLuts[predIdx]
			hits, ok := preFilter.cachedLUTHits(workerID, predIdx)
			if !ok {
				hits = 0
				for _, b := range lut {
					if b != 0 {
						hits++
					}
				}
			}
			filterLUT = lut
			filterHits = hits
			borrowedFromPreFilter = true
		} else {
			if err := cache.ensureScratch(1, lutScratch, dictLen); err != nil {
				return dictFilterEmpty, 0, 0, nil, err
			}
			dst := *lutScratch
			copy(dst, cachedLuts[cachedOrder[0]])
			for oi := 1; oi < len(cachedOrder); oi++ {
				other := cachedLuts[cachedOrder[oi]]
				filterHits = 0
				for ci := 0; ci < dictLen; ci++ {
					if dst[ci] != 0 && other[ci] != 0 {
						filterHits++
					} else {
						dst[ci] = 0
					}
				}
				if filterHits == 0 {
					break
				}
			}
			filterLUT = dst
		}
	} else {
		built := false
		for fi := range fastFilter {
			if fastPredAlwaysTrue(batch, &fastFilter[fi], sem) {
				continue
			}
			if !built {
				if err := cache.ensureScratch(1, lutScratch, dictLen); err != nil {
					return dictFilterEmpty, 0, 0, nil, err
				}
				filterHits = buildDictPredLUT(keyCol0, &fastFilter[fi], *lutScratch)
				built = true
				if filterHits == 0 {
					break
				}
			} else {
				if err := cache.ensureScratch(2, lutScratch2, dictLen); err != nil {
					return dictFilterEmpty, 0, 0, nil, err
				}
				h2 := buildDictPredLUT(keyCol0, &fastFilter[fi], *lutScratch2)
				if h2 == 0 {
					filterHits = 0
					break
				}
				dst := *lutScratch
				src2 := *lutScratch2
				filterHits = 0
				for ci := 0; ci < dictLen; ci++ {
					if dst[ci] != 0 && src2[ci] != 0 {
						filterHits++
					} else {
						dst[ci] = 0
					}
				}
				if filterHits == 0 {
					break
				}
			}
		}
		if !built {
			return dictFilterAll, 0, dictLen, nil, nil
		}
		filterLUT = *lutScratch
	}

	if filterHits == 0 {
		filterMode = dictFilterEmpty
	} else {
		filterMode, filterCode = classifyDictFilterLUT(filterLUT, filterHits, dictLen)
	}
	// Never retain a borrowed PREWHERE LUT slice across callbacks: a subsequent
	// PREWHERE budget retry drops and refunds worker LUT buffers before the next
	// scan callback runs. Scalar modes (empty/all/single) do not need the slice.
	if borrowedFromPreFilter && filterMode == dictFilterLUTMode {
		canCache = false
	}
	if canCache {
		cachedLUT := filterLUT
		if borrowedFromPreFilter {
			cachedLUT = nil
		}
		curMem := cache.curMem
		maxMem := cache.maxMem
		acc1 := cache.scratch1Acc
		acc2 := cache.scratch2Acc
		*cache = sameColDictFilterCache{
			valid:          true,
			empty:          filterMode == dictFilterEmpty,
			gen:            batch.Generation,
			partID:         batch.PartID,
			partIdx:        batch.PartIdx,
			dictLen:        dictLen,
			alwaysTrueMask: batch.AlwaysTrueZoneMask,
			filterMode:     filterMode,
			filterCode:     filterCode,
			filterHits:     filterHits,
			sameColLUT:     cachedLUT,
			curMem:         curMem,
			maxMem:         maxMem,
			scratch1Acc:    acc1,
			scratch2Acc:    acc2,
		}
	} else if cache != nil {
		cache.valid = false
		cache.sameColLUT = nil
	}
	return filterMode, filterCode, filterHits, filterLUT, nil
}

// execColumnarPairHashCountDistinct executes a lock-free 2-phase L2-partitioned
// skew-resistant COUNT(DISTINCT int64) GROUP BY k... (with optional sibling
// scalar aggregates COUNT(*)/COUNT/SUM/AVG/MIN/MAX across int64, float64, and
// string columns, and both integer and string/dict/multi-column group keys)
// over typedcolumn parts, wiring PREWHERE pre-filtering when fastFilter
// references a strict subset of cp.columnarFields.
// Returns (rows, true, nil) on success, or (nil, false, nil) to fall back to
// the general columnar group-by path when column types/expressions don't match.
func (cp *CompiledPlan) execColumnarPairHashCountDistinct(
	ctx context.Context,
	p pairHashPlan,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	if workers < 1 {
		workers = 1
	}
	zonePreds := cp.extractColumnarZonePredicates()
	fastFilter, hasFastFilter := compileColumnarFastFilter(cp.filterExpr)
	if cp.filterExpr != nil && !hasFastFilter {
		return nil, false, nil
	}
	var dictReqs map[string]collections.ProjectedDictRequirement
	if hasFastFilter {
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, nil, false)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}

	// Check whether the entire filter consists solely of dictionary string
	// predicates on the single group-key column. When true (e.g., col <> '',
	// col != const, col = const, col IN (...), col LIKE ...), we evaluate the
	// predicate(s) once per dictionary code into a reusable LUT and filter
	// directly in the row loop without materializing matched []int.
	sameColDictFilter := false
	if hasFastFilter && len(p.keySlots) == 1 {
		keySlot0 := p.keySlots[0]
		sameColDictFilter = true
		for i := range fastFilter {
			fp := &fastFilter[i]
			if fp.slotIdx != keySlot0 ||
				(fp.kind != colPredDictEq && fp.kind != colPredDictNeq &&
					fp.kind != colPredDictIn && fp.kind != colPredDictLike &&
					fp.kind != colPredDictMultiLike) {
				sameColDictFilter = false
				break
			}
		}
	}

	// 2-Phase L2-partitioned dict-key COUNT(DISTINCT) fast path: eliminates
	// per-worker global string hash tables and cross-worker string-table merges
	// for single string-key queries (e.g. ClickBench Q13/Q22 with int64 distinct
	// values, and JSONBench Q2 with string distinct values such as `did`).
	// For int64 distinct values, single-value `k = c` predicates stay on the
	// 512-way pair-hash path; for string distinct values, value-hash partitioning
	// keeps full parallelism even under `k = c`.
	isValStr := isColumnarStringField(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, p.valSlot)
	if !dictDistinctPartForceDisable.Load() &&
		len(p.keySlots) == 1 &&
		isColumnarStringField(cp.col.MetaView(), cp.projectedFields, cp.columnarFields, p.keySlots[0]) &&
		(isValStr || !hasSingleKeyEqConstPred(fastFilter, p.keySlots[0])) {
		return cp.execColumnarDictKeyPartitionedCountDistinct(
			ctx, p, fastFilter, hasFastFilter, sameColDictFilter, zonePreds, workers, maxMem, maxScan, stats,
		)
	}
	if isValStr {
		return cp.execColumnarPairDistinctSpill(
			ctx, p, fastFilter, hasFastFilter, sameColDictFilter, zonePreds, dictReqs, workers, maxMem, maxScan, stats,
		)
	}
	canSpill := maxMem >= pairDistinctMinSpillBudgetBytes

	phase1Workers := phase1ScatterWorkers(workers)
	numParts, stageCap, chunkCap := choosePairL2Layout(workers, maxMem)
	partShift := uint(64 - bits.TrailingZeros(uint(numParts)))
	stageShift := uint(bits.TrailingZeros(uint(stageCap)))

	type workerDistinctState struct {
		// Lock-free Phase-1 partitioned scatter buffers & chunks.
		meta               *pairL2WorkerMeta
		stage              []pairHashKV
		stagePoolPtr       *[]pairHashKV
		stageBytes         int64
		stageLen           []uint16
		heads              []*pairHashChunk
		cur                []*pairHashChunk
		partCounts         []int
		uncompactedBytes   int64
		compactor          pairFlatSet
		compactorMem       int64
		seenCache          *pairSeenCache
		seenCacheBytes     int64
		dictPairCache      *dictPairCache
		dictPairCacheBytes int64
		partDedup          *partPairDedupTable
		partDedupBytes     int64
		hasLastPart        bool
		lastPartGen        uint64
		lastPartID         uint64
		lastPartIdx        int

		// Mode A (single int64 key):
		intTable        *int64TypedGroupTable
		intTableBytes   int64
		seenNullValKeys *int64OpenSet
		seenNullBytes   int64
		hasNullKey      bool
		nullKeyAggs     []typedAggAccum
		nullKeyStrArena []byte
		nullKeyDistinct *int64OpenSet
		nullDistBytes   int64

		// Mode B (string/dict or multi-column key):
		keys                   *bytesKeyTypedGroupTable
		keysBytes              int64
		codeCache              *dictCodeCache
		codeCacheBytes         int64
		codeCacheFilterStamped bool
		codeCacheFilterPreds   bool
		codeCacheFilterMask    uint64
		hasLastDictPart        bool
		lastDictPartGen        uint64
		lastDictPartID         uint64
		lastDictPartIdx        int
		lastDictLen            int
		multiKeyBuf            []byte
		selRows                []int
		lutScratch             []uint8
		lutScratch2            []uint8
	}

	workerStates := make([]*workerDistinctState, phase1Workers)
	var (
		scanCount   atomic.Int64
		usedMem     atomic.Int64
		peakMem     atomic.Int64
		fallbackHit atomic.Bool
		schemaReady atomic.Bool
		schemaMu    sync.Mutex

		// Immutable after schemaReady.Store(true).
		lockedKeyKinds  []collections.ProjectedColumnKind
		lockedSibKinds  []siblingAggKind
		int64SingleMode bool
	)
	numSib := len(p.siblingAggs)
	sem := cp.opts.NullSemantics

	addMem := func(delta int64) error {
		if delta == 0 {
			return nil
		}
		if !pairHashChargeMem(&usedMem, &peakMem, maxMem, delta) {
			return ErrMemoryLimitExceeded
		}
		return nil
	}

	releaseWorkerStage := func(ws *workerDistinctState) {
		if ws == nil {
			return
		}
		if ws.stagePoolPtr != nil {
			switch len(*ws.stagePoolPtr) {
			case pairL2DefaultParts * pairL2DefaultStage:
				pairL2StagePool.Put(ws.stagePoolPtr)
			case pairL2MaxParts * pairL2DefaultStage:
				pairL2StagePool1024.Put(ws.stagePoolPtr)
			}
			ws.stagePoolPtr = nil
		}
		ws.stage = nil
		if ws.stageBytes > 0 {
			usedMem.Add(-ws.stageBytes)
			ws.stageBytes = 0
		}
	}

	releaseWorkerCaches := func(ws *workerDistinctState) {
		if ws == nil {
			return
		}
		if ws.seenCache != nil {
			releasePairSeenCache(ws.seenCache)
			ws.seenCache = nil
		}
		if ws.seenCacheBytes > 0 {
			usedMem.Add(-ws.seenCacheBytes)
			ws.seenCacheBytes = 0
		}
		if ws.dictPairCache != nil {
			releaseDictPairCache(ws.dictPairCache)
			ws.dictPairCache = nil
		}
		if ws.dictPairCacheBytes > 0 {
			usedMem.Add(-ws.dictPairCacheBytes)
			ws.dictPairCacheBytes = 0
		}
		if ws.partDedup != nil {
			releasePartPairDedupTable(ws.partDedup)
			ws.partDedup = nil
		}
		if ws.partDedupBytes > 0 {
			usedMem.Add(-ws.partDedupBytes)
			ws.partDedupBytes = 0
		}
		if ws.codeCache != nil {
			releaseDictCodeCache(ws.codeCache)
			ws.codeCache = nil
		}
		if ws.codeCacheBytes > 0 {
			usedMem.Add(-ws.codeCacheBytes)
			ws.codeCacheBytes = 0
		}
	}

	releaseWorkerAll := func(ws *workerDistinctState) {
		if ws == nil {
			return
		}
		releaseWorkerStage(ws)
		releaseWorkerCaches(ws)
		if ws.intTable != nil {
			if ws.intTableBytes > 0 {
				usedMem.Add(-ws.intTableBytes)
				ws.intTableBytes = 0
			}
			if strCap := int64(cap(ws.intTable.strArena)); strCap > 0 {
				usedMem.Add(-strCap)
			}
			releaseInt64TypedGroupTable(ws.intTable)
			ws.intTable = nil
		}
		if ws.seenNullBytes > 0 {
			usedMem.Add(-ws.seenNullBytes)
			ws.seenNullBytes = 0
		}
		if ws.nullDistBytes > 0 {
			usedMem.Add(-ws.nullDistBytes)
			ws.nullDistBytes = 0
		}
		if strCap := int64(cap(ws.nullKeyStrArena)); strCap > 0 {
			usedMem.Add(-strCap)
			ws.nullKeyStrArena = nil
		}
		if ws.keys != nil {
			if ws.keysBytes > 0 {
				usedMem.Add(-ws.keysBytes)
				ws.keysBytes = 0
			}
			if strCap := int64(cap(ws.keys.aggStrArena)); strCap > 0 {
				usedMem.Add(-strCap)
			}
			releaseBytesKeyTypedGroupTable(ws.keys)
			ws.keys = nil
		}
		if ws.selRows != nil {
			releaseSelRowsSlab(ws.selRows)
			ws.selRows = nil
		}
		if ws.compactorMem > 0 {
			usedMem.Add(-ws.compactorMem)
			ws.compactorMem = 0
			ws.compactor.tags = nil
			ws.compactor.slots = nil
		}
		for pi := 0; pi < numParts; pi++ {
			for ch := ws.heads[pi]; ch != nil; {
				next := ch.next
				usedMem.Add(-int64(cap(ch.vals)) * 16)
				releasePairHashChunk(ch)
				ch = next
			}
			ws.heads[pi] = nil
			if ws.cur[pi] != nil {
				usedMem.Add(-int64(cap(ws.cur[pi].vals)) * 16)
				releasePairHashChunk(ws.cur[pi])
				ws.cur[pi] = nil
			}
		}
		if ws.meta != nil {
			ws.heads = nil
			ws.cur = nil
			ws.stageLen = nil
			ws.partCounts = nil
			releasePairL2WorkerMeta(ws.meta)
			ws.meta = nil
		}
	}

	defer func() {
		for _, ws := range workerStates {
			releaseWorkerAll(ws)
		}
	}()

	// compactWorker deduplicates a worker's own buffered chunks per partition in
	// place when raw buffered memory approaches maxMem (e.g., duplicate-heavy
	// streams under tight budgets), keeping Phase 1 completely lock-free.
	compactWorker := func(ws *workerDistinctState) error {
		for pi := 0; pi < numParts; pi++ {
			total := ws.partCounts[pi]
			if total <= 1 {
				continue
			}
			initCap := pairHashCapForItems(min(total, pairL2MaxInitTable))
			if maxMem > 0 {
				avail := maxMem - usedMem.Load() + ws.compactorMem
				if avail < 64*17 {
					initCap = 64
				} else if int64(initCap)*17 > avail/2 {
					c := 64
					for c*2 <= initCap && int64(c*2)*17 <= avail/2 {
						c <<= 1
					}
					initCap = c
				}
			}
			if err := ws.compactor.resetFor(initCap, maxMem, &usedMem, &peakMem, &ws.compactorMem); err != nil {
				return err
			}
			for ch := ws.heads[pi]; ch != nil; ch = ch.next {
				for _, kv := range ch.vals {
					if _, err := ws.compactor.insert(kv.k, kv.v, maxMem, &usedMem, &peakMem, &ws.compactorMem); err != nil {
						return err
					}
				}
			}
			if ws.cur[pi] != nil {
				for _, kv := range ws.cur[pi].vals {
					if _, err := ws.compactor.insert(kv.k, kv.v, maxMem, &usedMem, &peakMem, &ws.compactorMem); err != nil {
						return err
					}
				}
			}

			availList := ws.heads[pi]
			if ws.cur[pi] != nil {
				ws.cur[pi].next = availList
				availList = ws.cur[pi]
			}
			ws.heads[pi] = nil
			ws.cur[pi] = nil
			ws.partCounts[pi] = ws.compactor.count

			dst := availList
			availList = dst.next
			dst.next = nil
			dst.vals = dst.vals[:0]
			tags := ws.compactor.tags[:ws.compactor.active]
			slots := ws.compactor.slots[:ws.compactor.active]
			for idx, tg := range tags {
				if tg == 0 {
					continue
				}
				if len(dst.vals) == cap(dst.vals) {
					dst.next = ws.heads[pi]
					ws.heads[pi] = dst
					dst = availList
					availList = dst.next
					dst.next = nil
					dst.vals = dst.vals[:0]
				}
				dst.vals = append(dst.vals, slots[idx])
			}
			if len(dst.vals) < cap(dst.vals) {
				ws.cur[pi] = dst
			} else {
				dst.next = ws.heads[pi]
				ws.heads[pi] = dst
			}
			for ch := availList; ch != nil; {
				next := ch.next
				usedMem.Add(-int64(cap(ch.vals)) * 16)
				releasePairHashChunk(ch)
				ch = next
			}
		}
		if ws.compactorMem > 0 {
			usedMem.Add(-ws.compactorMem)
			ws.compactorMem = 0
			ws.compactor.tags = nil
			ws.compactor.slots = nil
		}
		ws.uncompactedBytes = 0
		return nil
	}

	compactTrigger := int64(0)
	workerCompactThreshold := int64(0)
	if maxMem > 0 {
		compactTrigger = maxMem / 2
		workerCompactThreshold = max(int64(chunkCap)*16*2, maxMem/(int64(phase1Workers)*4))
	}

	flushStageToChunk := func(ws *workerDistinctState, pi uint64, src []pairHashKV) error {
		if len(src) == 0 {
			return nil
		}
		cur := ws.cur[pi]
		for len(src) > 0 {
			if cur == nil {
				needBytes := int64(chunkCap) * 16
				if maxMem > 0 && ws.uncompactedBytes >= workerCompactThreshold && usedMem.Load()+needBytes > compactTrigger {
					if err := compactWorker(ws); err != nil {
						return err
					}
					cur = ws.cur[pi]
					if cur != nil && len(cur.vals) < cap(cur.vals) {
						continue
					}
				}
				if !pairHashChargeMem(&usedMem, &peakMem, maxMem, needBytes) {
					if maxMem > 0 && ws.uncompactedBytes > 0 {
						if err := compactWorker(ws); err != nil {
							return err
						}
						cur = ws.cur[pi]
						if cur != nil && len(cur.vals) < cap(cur.vals) {
							continue
						}
						if !pairHashChargeMem(&usedMem, &peakMem, maxMem, needBytes) {
							return ErrMemoryLimitExceeded
						}
					} else {
						return ErrMemoryLimitExceeded
					}
				}
				cur = acquirePairHashChunk(chunkCap)
				ws.cur[pi] = cur
				ws.uncompactedBytes += needBytes
			}
			avail := cap(cur.vals) - len(cur.vals)
			take := len(src)
			if take > avail {
				take = avail
			}
			cur.vals = append(cur.vals, src[:take]...)
			ws.partCounts[pi] += take
			src = src[take:]
			if len(cur.vals) == cap(cur.vals) {
				cur.next = ws.heads[pi]
				ws.heads[pi] = cur
				ws.cur[pi] = nil
				cur = nil
			}
		}
		return nil
	}

	scatterPair := func(ws *workerDistinctState, pi uint64, k, v int64) error {
		n := ws.stageLen[pi]
		base := int(pi) << stageShift
		ws.stage[base+int(n)] = pairHashKV{k: k, v: v}
		n++
		if int(n) == stageCap {
			if err := flushStageToChunk(ws, pi, ws.stage[base:base+stageCap]); err != nil {
				return err
			}
			n = 0
		}
		ws.stageLen[pi] = n
		return nil
	}

	var filterOnlyCols []bool
	if hasFastFilter && len(zonePreds) > 0 {
		filterOnlyCols = computePairHashFilterOnlyColumns(cp, p, fastFilter, zonePreds)
	}
	var preFilter *columnarPreFilterSpec
	if hasFastFilter {
		preFilter = buildColumnarPreFilterSpec(cp.columnarFields, cp.filterExpr, fastFilter, sem, phase1Workers, false)
		preFilter.setMemoryBudget(&usedMem, maxMem)
		defer preFilter.release()
	}
	var (
		workerPartLUTs []columnarPartLUTCache
		sameColCaches  []sameColDictFilterCache
		workerSelRows  [][]int
		selRowsBudget  int64
	)
	tinyBudget := maxMem > 0 && maxMem < 1<<20
	if maxMem > 0 {
		selRowsBudget = max(maxMem/int64(phase1Workers*8), 4096)
	}
	if hasFastFilter {
		workerPartLUTs = make([]columnarPartLUTCache, phase1Workers)
		for i := range workerPartLUTs {
			workerPartLUTs[i].setMemoryBudget(&usedMem, maxMem)
		}
		defer func() {
			for i := range workerPartLUTs {
				workerPartLUTs[i].release()
			}
		}()
		workerSelRows = make([][]int, phase1Workers)
		defer func() {
			for i := range workerSelRows {
				if workerSelRows[i] != nil {
					releaseSelRowsSlab(workerSelRows[i])
					workerSelRows[i] = nil
				}
			}
		}()
		if sameColDictFilter {
			sameColCaches = make([]sameColDictFilterCache, phase1Workers)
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

	// Prefer zero-copy granule decoding: PreFilterGranule when preFilter is
	// active (skipping high-cardinality distinct-target columns on filtered-out
	// granules), ZeroCopyGranules when unfiltered or all columns are filter cols.
	usePreFilterGranule := preFilter != nil
	useZeroCopyGranules := preFilter == nil
	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       phase1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		DictRequirements:              dictReqs,
		ZeroCopyGranules:              useZeroCopyGranules,
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if usePreFilterGranule {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	}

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

		if !schemaReady.Load() {
			schemaMu.Lock()
			if !schemaReady.Load() && !fallbackHit.Load() {
				kk, sk, singleI64, ok := classifyDistinctBatchSchema(batch, p, sem)
				if !ok {
					fallbackHit.Store(true)
					schemaMu.Unlock()
					return errUnnestEarlyStop
				}
				lockedKeyKinds = kk
				lockedSibKinds = sk
				int64SingleMode = singleI64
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

		ws := workerStates[workerID]
		useSameColDictPushdown := sameColDictFilter && !int64SingleMode && lockedKeyKinds[0] == collections.ProjectedColumnString

		var (
			matched        []int
			lutScratch     []uint8
			lutScratch2    []uint8
			filterMode     dictKeyFilterMode
			filterLUT      []uint8
			filterCode     int64 // exclCode for dictFilterSingleExcl, inclCode for dictFilterSingleIncl
			filterHits     int
			batchHasFilter bool
		)

		if useSameColDictPushdown {
			keyCol0 := &batch.Columns[p.keySlots[0]]
			if ((keyCol0.Valid != nil || keyCol0.Missing != nil) && sem != NullSemanticsSQL) || !isDictStringColumn(keyCol0, batch.Rows) {
				fallbackHit.Store(true)
				return errUnnestEarlyStop
			}
			if ws != nil {
				lutScratch = ws.lutScratch
				lutScratch2 = ws.lutScratch2
			}
			var ferr error
			filterMode, filterCode, filterHits, filterLUT, ferr = resolveSameColDictFilter(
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
			if ws != nil {
				ws.lutScratch = lutScratch
				ws.lutScratch2 = lutScratch2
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
			if ws != nil {
				if ws.selRows == nil && !tinyBudget {
					ws.selRows = acquireSelRowsSlab(selRowsBudget)
				}
				selRows = ws.selRows[:0]
			} else if workerSelRows != nil {
				if workerSelRows[workerID] == nil && !tinyBudget {
					workerSelRows[workerID] = acquireSelRowsSlab(selRowsBudget)
				}
				selRows = workerSelRows[workerID][:0]
			}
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
				if ws != nil {
					ws.selRows = matched[:0]
				} else if workerSelRows != nil {
					workerSelRows[workerID] = matched[:0]
				}
				if len(matched) == 0 {
					return nil
				}
			}
		}

		if ws == nil {
			meta := acquirePairL2WorkerMeta(numParts)
			ws = &workerDistinctState{
				meta:        meta,
				stageLen:    meta.stageLen,
				heads:       meta.chunkPtrs[:numParts],
				cur:         meta.chunkPtrs[numParts:],
				partCounts:  meta.partCounts,
				lutScratch:  lutScratch,
				lutScratch2: lutScratch2,
			}
			if matched != nil {
				ws.selRows = matched[:0]
				if workerSelRows != nil {
					workerSelRows[workerID] = nil // ownership transferred to ws
				}
			}
			workerStates[workerID] = ws

			stageBytes := int64(numParts*stageCap) * 16
			if err := addMem(stageBytes); err != nil {
				return err
			}
			if stageCap == pairL2DefaultStage {
				switch numParts {
				case pairL2DefaultParts:
					ptr := pairL2StagePool.Get().(*[]pairHashKV)
					ws.stagePoolPtr = ptr
					ws.stage = *ptr
				case pairL2MaxParts:
					ptr := pairL2StagePool1024.Get().(*[]pairHashKV)
					ws.stagePoolPtr = ptr
					ws.stage = *ptr
				default:
					ws.stage = make([]pairHashKV, numParts*stageCap)
				}
			} else {
				ws.stage = make([]pairHashKV, numParts*stageCap)
			}
			ws.stageBytes = stageBytes

			if maxMem <= 0 || maxMem >= 4<<20 {
				const seenCacheCost = int64(pairSeenCacheSize * 17)
				if pairHashChargeMem(&usedMem, &peakMem, maxMem, seenCacheCost) {
					ws.seenCache = acquirePairSeenCache()
					ws.seenCacheBytes = seenCacheCost
				}
				if !int64SingleMode && len(p.keySlots) == 1 && lockedKeyKinds[0] == collections.ProjectedColumnString {
					const dictPairCacheCost = int64(8 + dictPairCacheSize*16)
					if pairHashChargeMem(&usedMem, &peakMem, maxMem, dictPairCacheCost) {
						ws.dictPairCache = acquireDictPairCache()
						ws.dictPairCacheBytes = dictPairCacheCost
					}
				}
			}
			if !partPairDedupForceDisable.Load() && (maxMem <= 0 || int64(phase1Workers)*partPairDedupBytes <= maxMem/4) {
				if pairHashChargeMem(&usedMem, &peakMem, maxMem, partPairDedupBytes) {
					ws.partDedup = acquirePartPairDedupTable()
					ws.partDedupBytes = partPairDedupBytes
				}
			}
			if int64SingleMode {
				if numSib > 0 {
					var intTableBudget int64
					if maxMem > 0 {
						avail := maxMem - usedMem.Load()
						if avail < 1 {
							avail = 1
						}
						intTableBudget = max(avail/int64(max(phase1Workers*4, 4)), 1)
					}
					ws.intTable = acquireInt64TypedGroupTable(64, numSib, intTableBudget)
					ws.intTableBytes = ws.intTable.approxBytes()
					if err := addMem(ws.intTableBytes); err != nil {
						releaseInt64TypedGroupTable(ws.intTable)
						ws.intTable = nil
						ws.intTableBytes = 0
						return err
					}
				}
			} else {
				initKeyCap := 64
				if len(p.keySlots) == 1 && lockedKeyKinds[0] == collections.ProjectedColumnString && filterMode != dictFilterSingleIncl {
					if dl := dictColumnLen(&batch.Columns[p.keySlots[0]]); dl > 64 {
						cand := min(pairHashCapForItems(dl), 1<<17)
						if maxMem <= 0 || int64(cand)*24 <= maxMem/int64(phase1Workers*8) {
							initKeyCap = cand
						}
					}
				}
				var keyBudget int64
				if maxMem > 0 {
					avail := maxMem - usedMem.Load()
					if avail < 1 {
						avail = 1
					}
					keyBudget = avail / int64(max(phase1Workers*2, 2))
					if keyBudget < 1 {
						keyBudget = 1
					}
				}
				ws.keys = acquireBytesKeyTypedGroupTable(initKeyCap, numSib, keyBudget)
				ws.keysBytes = ws.keys.approxBytes()
				if err := addMem(ws.keysBytes); err != nil {
					releaseBytesKeyTypedGroupTable(ws.keys)
					ws.keys = nil
					ws.keysBytes = 0
					return err
				}
			}
		}

		vCol := &batch.Columns[p.valSlot]
		vs := vCol.Int64s
		valNullable := vCol.Valid != nil || vCol.Missing != nil
		sc := ws.seenCache
		partDedup := ws.partDedup
		if partDedup != nil {
			samePart := ws.hasLastPart &&
				(batch.Generation != 0 || batch.PartID != 0) &&
				batch.Generation == ws.lastPartGen &&
				batch.PartID == ws.lastPartID &&
				batch.PartIdx == ws.lastPartIdx
			if !samePart {
				partDedup.nextPart()
			}
			ws.hasLastPart = true
			ws.lastPartGen = batch.Generation
			ws.lastPartID = batch.PartID
			ws.lastPartIdx = batch.PartIdx
		}

		if int64SingleMode {
			kCol := &batch.Columns[p.keySlots[0]]
			ks := kCol.Int64s
			keyNullable := kCol.Valid != nil || kCol.Missing != nil

			// Ultra-fast dense path: 0 sibling aggs, non-null key & val.
			if numSib == 0 && !keyNullable && !valNullable {
				n := batch.Rows
				if len(ks) >= n && len(vs) >= n {
					ks = ks[:n]
					vs = vs[:n]
				}
				var lastK, lastV int64
				hasLast := false
				stage := ws.stage
				stageLen := ws.stageLen
				if batchHasFilter {
					for i, r := range matched {
						k := ks[r]
						v := vs[r]
						if hasLast && k == lastK && v == lastV {
							if i&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							continue
						}
						lastK, lastV, hasLast = k, v, true
						h := pairHash(k, v)
						if partDedup != nil && !partDedup.disabled {
							if partDedup.seenOrInsert(k, v, h) {
								if i&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								continue
							}
						} else if sc != nil {
							ci := h & pairSeenCacheMask
							if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
								if i&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								continue
							}
							sc.valid[ci] = 1
							sc.pairs[ci] = pairHashKV{k: k, v: v}
						}
						pi := h >> partShift
						sn := stageLen[pi]
						base := int(pi) << stageShift
						stage[base+int(sn)] = pairHashKV{k: k, v: v}
						sn++
						if int(sn) == stageCap {
							if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
								return err
							}
							sn = 0
						}
						stageLen[pi] = sn
						if i&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				} else {
					vis := batch.Visible
					for r := 0; r < n; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						k := ks[r]
						v := vs[r]
						if hasLast && k == lastK && v == lastV {
							if r&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							continue
						}
						lastK, lastV, hasLast = k, v, true
						h := pairHash(k, v)
						if partDedup != nil && !partDedup.disabled {
							if partDedup.seenOrInsert(k, v, h) {
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								continue
							}
						} else if sc != nil {
							ci := h & pairSeenCacheMask
							if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								continue
							}
							sc.valid[ci] = 1
							sc.pairs[ci] = pairHashKV{k: k, v: v}
						}
						pi := h >> partShift
						sn := stageLen[pi]
						base := int(pi) << stageShift
						stage[base+int(sn)] = pairHashKV{k: k, v: v}
						sn++
						if int(sn) == stageCap {
							if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
								return err
							}
							sn = 0
						}
						stageLen[pi] = sn
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				}
				return nil
			}

			// Dense Mode A with sibling aggs, non-null key & val (e.g. Q9):
			// 256-slot direct-mapped stack L1 key->gi cache + hoisted typed sibling
			// slices + deduplication of repeated (k, v) pairs before lock-free L2 scatter.
			if numSib > 0 && !keyNullable && !valNullable {
				n := batch.Rows
				if len(ks) >= n && len(vs) >= n {
					ks = ks[:n]
					vs = vs[:n]
				}
				type l1KeyGISlot struct {
					k       int64
					giPlus1 int32
				}
				var l1GI [256]l1KeyGISlot
				var (
					lastK    int64
					lastGI   int
					lastV    int64
					hasLastK bool
					hasLastP bool
				)
				intTable := ws.intTable
				lookupGI := func(k int64) (int, error) {
					if hasLastK && k == lastK {
						return lastGI, nil
					}
					hasLastP = false
					slotIdx := uint8((uint64(k) * 0x9e3779b97f4a7c15) >> 56)
					if s := l1GI[slotIdx]; s.giPlus1 != 0 && s.k == k {
						gi := int(s.giPlus1 - 1)
						lastK, lastGI, hasLastK = k, gi, true
						return gi, nil
					}
					gi, inserted := intTable.findOrInsert(k)
					if inserted && (len(intTable.keys)&63 == 0 || len(intTable.keys) == 1) {
						nb := intTable.approxBytes()
						if nb > ws.intTableBytes {
							if err := addMem(nb - ws.intTableBytes); err != nil {
								return 0, err
							}
							ws.intTableBytes = nb
						}
					}
					if gi < math.MaxInt32 {
						l1GI[slotIdx] = l1KeyGISlot{k: k, giPlus1: int32(gi + 1)}
					}
					lastK, lastGI, hasLastK = k, gi, true
					return gi, nil
				}

				// Check whether all sibling aggregates are dense non-null int64 / count
				// columns so we can hoist their []int64 slices outside the row loop.
				type hoistedIntSib struct {
					vals []int64
					op   AggOp
				}
				var hoistedStack [8]hoistedIntSib
				var hoisted []hoistedIntSib
				allDenseIntSib := true
				if numSib <= len(hoistedStack) {
					hoisted = hoistedStack[:numSib]
				} else {
					hoisted = make([]hoistedIntSib, numSib)
				}
				for si, sp := range p.siblingAggs {
					if sp.op == AggCountStar {
						hoisted[si] = hoistedIntSib{op: AggCountStar}
						continue
					}
					col := &batch.Columns[sp.colSlot]
					if col.Missing != nil || col.Valid != nil {
						allDenseIntSib = false
						break
					}
					switch lockedSibKinds[si] {
					case sibKindCountOnly:
						hoisted[si] = hoistedIntSib{op: AggCountStar}
					case sibKindInt64:
						if len(col.Int64s) < n {
							allDenseIntSib = false
							break
						}
						hoisted[si] = hoistedIntSib{vals: col.Int64s[:n], op: sp.op}
					default:
						allDenseIntSib = false
					}
					if !allDenseIntSib {
						break
					}
				}

				// Specialize Q9's exact 3-sibling shape: 1 COUNT(*) + 2 int64 SUM/AVG
				// in any slot order, unfiltered & all rows visible.
				cSlot, s0Slot, s1Slot := -1, -1, -1
				if allDenseIntSib && numSib == 3 && !batchHasFilter && batch.Visible == nil {
					for si := 0; si < 3; si++ {
						switch hoisted[si].op {
						case AggCountStar:
							if cSlot < 0 {
								cSlot = si
							}
						case AggSum, AggAvg:
							if s0Slot < 0 {
								s0Slot = si
							} else if s1Slot < 0 {
								s1Slot = si
							}
						}
					}
				}

				if cSlot >= 0 && s0Slot >= 0 && s1Slot >= 0 {
					s0Vals := hoisted[s0Slot].vals
					s1Vals := hoisted[s1Slot].vals
					stage := ws.stage
					stageLen := ws.stageLen
					for r := 0; r < n; r++ {
						k := ks[r]
						var gi int
						if hasLastK && k == lastK {
							gi = lastGI
						} else {
							var err error
							gi, err = lookupGI(k)
							if err != nil {
								return err
							}
						}
						base := gi * 3
						dst := intTable.aggs[base : base+3]
						dst[cSlot].count++
						dst[s0Slot].addInt(s0Vals[r])
						dst[s1Slot].addInt(s1Vals[r])

						v := vs[r]
						if hasLastP && v == lastV {
							if r&1023 == 1023 {
								if err := ctx.Err(); err != nil {
									return err
								}
							}
							continue
						}
						lastV, hasLastP = v, true
						h := pairHash(k, v)
						if partDedup != nil && !partDedup.disabled {
							if partDedup.seenOrInsert(k, v, h) {
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								continue
							}
						} else if sc != nil {
							ci := h & pairSeenCacheMask
							if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
								if r&1023 == 1023 {
									if err := ctx.Err(); err != nil {
										return err
									}
								}
								continue
							}
							sc.valid[ci] = 1
							sc.pairs[ci] = pairHashKV{k: k, v: v}
						}
						pi := h >> partShift
						sn := stageLen[pi]
						sBase := int(pi) << stageShift
						stage[sBase+int(sn)] = pairHashKV{k: k, v: v}
						sn++
						if int(sn) == stageCap {
							if err := flushStageToChunk(ws, pi, stage[sBase:sBase+stageCap]); err != nil {
								return err
							}
							sn = 0
						}
						stageLen[pi] = sn
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
					if nb := intTable.approxBytes(); nb > ws.intTableBytes {
						if err := addMem(nb - ws.intTableBytes); err != nil {
							return err
						}
						ws.intTableBytes = nb
					}
					return nil
				}

				runRow := func(r int) error {
					k := ks[r]
					gi, err := lookupGI(k)
					if err != nil {
						return err
					}
					base := gi * numSib
					if allDenseIntSib {
						dst := intTable.aggs[base : base+numSib]
						for si := range hoisted {
							acc := &dst[si]
							hSpec := &hoisted[si]
							switch hSpec.op {
							case AggCountStar:
								acc.count++
							case AggSum, AggAvg:
								acc.addInt(hSpec.vals[r])
							case AggMin:
								val := hSpec.vals[r]
								if acc.count == 0 || val < acc.ext {
									acc.ext = val
								}
								acc.count++
							case AggMax:
								val := hSpec.vals[r]
								if acc.count == 0 || val > acc.ext {
									acc.ext = val
								}
								acc.count++
							}
						}
					} else {
						safe, uerr := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, intTable.aggs[base:base+numSib], &intTable.strArena, r, sem, maxMem, &usedMem, &peakMem)
						if uerr != nil {
							return uerr
						}
						if !safe {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
					}
					v := vs[r]
					if hasLastP && v == lastV {
						return nil
					}
					lastV, hasLastP = v, true
					h := pairHash(k, v)
					if partDedup != nil && !partDedup.disabled {
						if partDedup.seenOrInsert(k, v, h) {
							return nil
						}
					} else if sc != nil {
						ci := h & pairSeenCacheMask
						if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
							return nil
						}
						sc.valid[ci] = 1
						sc.pairs[ci] = pairHashKV{k: k, v: v}
					}
					return scatterPair(ws, h>>partShift, k, v)
				}
				if batchHasFilter {
					for i, r := range matched {
						if err := runRow(r); err != nil {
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
					for r := 0; r < n; r++ {
						if vis != nil && !vis[r] {
							continue
						}
						if err := runRow(r); err != nil {
							return err
						}
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				}
				if nb := intTable.approxBytes(); nb > ws.intTableBytes {
					if err := addMem(nb - ws.intTableBytes); err != nil {
						return err
					}
					ws.intTableBytes = nb
				}
				return nil
			}

			// General Mode A: 1 int64 key with sibling aggs and/or nullable key/val.
			processRowA := func(r int) error {
				kNull := keyNullable && columnarRowIsNullOrMissing(kCol, r)
				vNull := valNullable && columnarRowIsNullOrMissing(vCol, r)
				if kNull {
					if !ws.hasNullKey {
						ws.hasNullKey = true
						if numSib > 0 {
							ws.nullKeyAggs = make([]typedAggAccum, numSib)
						}
					}
					if numSib > 0 {
						safe, err := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.nullKeyAggs, &ws.nullKeyStrArena, r, sem, maxMem, &usedMem, &peakMem)
						if err != nil {
							return err
						}
						if !safe {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
					}
					if !vNull {
						if ws.nullKeyDistinct == nil {
							ws.nullKeyDistinct = newInt64OpenSet(16)
							ws.nullDistBytes = ws.nullKeyDistinct.approxBytes()
							if err := addMem(ws.nullDistBytes); err != nil {
								return err
							}
						}
						if ws.nullKeyDistinct.insert(vs[r]) {
							nb := ws.nullKeyDistinct.approxBytes()
							if nb > ws.nullDistBytes {
								if err := addMem(nb - ws.nullDistBytes); err != nil {
									return err
								}
								ws.nullDistBytes = nb
							}
						}
					}
					return nil
				}

				k := ks[r]
				if numSib > 0 {
					gi, inserted := ws.intTable.findOrInsert(k)
					if inserted && (len(ws.intTable.keys)&63 == 0 || len(ws.intTable.keys) == 1) {
						nb := ws.intTable.approxBytes()
						if nb > ws.intTableBytes {
							if err := addMem(nb - ws.intTableBytes); err != nil {
								return err
							}
							ws.intTableBytes = nb
						}
					}
					base := gi * numSib
					safe, err := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.intTable.aggs[base:base+numSib], &ws.intTable.strArena, r, sem, maxMem, &usedMem, &peakMem)
					if err != nil {
						return err
					}
					if !safe {
						fallbackHit.Store(true)
						return errUnnestEarlyStop
					}
				} else if vNull {
					if ws.seenNullValKeys == nil {
						ws.seenNullValKeys = newInt64OpenSet(16)
						ws.seenNullBytes = ws.seenNullValKeys.approxBytes()
						if err := addMem(ws.seenNullBytes); err != nil {
							return err
						}
					}
					if ws.seenNullValKeys.insert(k) {
						nb := ws.seenNullValKeys.approxBytes()
						if nb > ws.seenNullBytes {
							if err := addMem(nb - ws.seenNullBytes); err != nil {
								return err
							}
							ws.seenNullBytes = nb
						}
					}
				}
				if !vNull {
					v := vs[r]
					h := pairHash(k, v)
					if partDedup != nil && !partDedup.disabled {
						if partDedup.seenOrInsert(k, v, h) {
							return nil
						}
					} else if sc != nil {
						ci := h & pairSeenCacheMask
						if sc.valid[ci] != 0 && sc.pairs[ci].k == k && sc.pairs[ci].v == v {
							return nil
						}
						sc.valid[ci] = 1
						sc.pairs[ci] = pairHashKV{k: k, v: v}
					}
					return scatterPair(ws, h>>partShift, k, v)
				}
				return nil
			}

			if batchHasFilter {
				for i, r := range matched {
					if err := processRowA(r); err != nil {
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
					if err := processRowA(r); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			}
			if ws.intTable != nil {
				if nb := ws.intTable.approxBytes(); nb > ws.intTableBytes {
					if err := addMem(nb - ws.intTableBytes); err != nil {
						return err
					}
					ws.intTableBytes = nb
				}
			}
			return nil
		}

		// Mode B: single string/dict key or multi-column key.
		isSingleStr := len(p.keySlots) == 1 && lockedKeyKinds[0] == collections.ProjectedColumnString

		// Optional pooled generation-stamped dict-code -> (localGID, keyHash)
		// cache for single dict string key. Reusing an already-allocated cache
		// is O(1) (bump gen), and across granules of the same part under
		// ZeroCopyGranules all resolved IDs and stamped filter rejections stay
		// valid with zero re-hashing or re-probing.
		var useDictLUT bool
		var useCombinedLUT bool
		var sameDictPart bool
		var dictCodes []int64
		var dictLen int
		var keyNullable bool
		var keyCol0 *collections.ProjectedColumnSlice
		var dpc *dictPairCache
		if isSingleStr {
			keyCol0 = &batch.Columns[p.keySlots[0]]
			keyNullable = keyCol0.Valid != nil || keyCol0.Missing != nil
			if isDictStringColumn(keyCol0, batch.Rows) {
				dictCodes = keyCol0.DictCodes
				dictLen = dictColumnLen(keyCol0)
				sameDictPart = ws.hasLastDictPart &&
					(batch.Generation != 0 || batch.PartID != 0) &&
					batch.Generation == ws.lastDictPartGen &&
					batch.PartID == ws.lastDictPartID &&
					batch.PartIdx == ws.lastDictPartIdx &&
					dictLen == ws.lastDictLen
				if !sameDictPart {
					ws.codeCacheFilterStamped = false
					ws.codeCacheFilterPreds = false
					ws.codeCacheFilterMask = 0
				}
				if ws.dictPairCache != nil {
					if !sameDictPart {
						ws.dictPairCache.nextPart()
					}
					dpc = ws.dictPairCache
				}
				estRows := batch.Rows
				if !useSameColDictPushdown && batchHasFilter {
					estRows = len(matched)
				}
				if dictLen > 0 && filterMode != dictFilterSingleIncl {
					if sameDictPart && ws.codeCache != nil && len(ws.codeCache.entries) == dictLen && ws.codeCache.gen != 0 {
						useDictLUT = true
					} else if ws.codeCache != nil && cap(ws.codeCache.entries) >= dictLen {
						ws.codeCache.nextPart(dictLen)
						useDictLUT = true
					} else {
						var codeBudget int64
						if maxMem > 0 {
							codeBudget = maxMem / 8
							avail := maxMem - usedMem.Load() + ws.codeCacheBytes
							if avail/2 < codeBudget {
								codeBudget = avail / 2
							}
						}
						worthAlloc := dictLen <= 65536 ||
							estRows*8 >= dictLen ||
							(estRows >= 256 && dictLen <= 262144) ||
							((useZeroCopyGranules || usePreFilterGranule) && batch.Granules == 1 && dictLen <= 262144)
						if worthAlloc && (maxMem <= 0 || int64(dictLen)*16 <= codeBudget) {
							if ws.codeCache != nil {
								releaseDictCodeCache(ws.codeCache)
								ws.codeCache = nil
							}
							if ws.codeCacheBytes > 0 {
								usedMem.Add(-ws.codeCacheBytes)
								ws.codeCacheBytes = 0
							}
							if cand := acquireDictCodeCache(dictLen, codeBudget); cand != nil {
								candBytes := int64(cap(cand.entries)) * 16
								if pairHashChargeMem(&usedMem, &peakMem, maxMem, candBytes) {
									ws.codeCache = cand
									ws.codeCacheBytes = candBytes
									useDictLUT = true
								} else {
									releaseDictCodeCache(cand)
								}
							}
						}
					}
				}
				ws.hasLastDictPart = true
				ws.lastDictPartGen = batch.Generation
				ws.lastDictPartID = batch.PartID
				ws.lastDictPartIdx = batch.PartIdx
				ws.lastDictLen = dictLen
				if useSameColDictPushdown && filterMode == dictFilterLUTMode && useDictLUT && filterLUT != nil && len(filterLUT) >= dictLen && (dictLen <= 16384 || filterHits*4 >= dictLen) {
					useCombinedLUT = true
					hasZonePredSlice := len(batch.AlwaysTrueZonePreds) > 0
					needRestamp := !sameDictPart || !ws.codeCacheFilterStamped ||
						ws.codeCacheFilterPreds || hasZonePredSlice ||
						ws.codeCacheFilterMask != batch.AlwaysTrueZoneMask
					if needRestamp {
						if sameDictPart && ws.codeCacheFilterStamped {
							ws.codeCache.nextPart(dictLen)
						}
						entries := ws.codeCache.entries
						cg := ws.codeCache.gen
						for ci := 0; ci < dictLen; ci++ {
							if filterLUT[ci] == 0 {
								entries[ci].gen = cg
								entries[ci].gid = dictCodeRejected
							}
						}
						ws.codeCacheFilterStamped = true
						ws.codeCacheFilterPreds = hasZonePredSlice
						ws.codeCacheFilterMask = batch.AlwaysTrueZoneMask
					}
				} else if sameDictPart && ws.codeCacheFilterStamped && useDictLUT {
					// Prior granule stamped dictCodeRejected into ws.codeCache;
					// bump generation so non-combined modes never read stale rejections.
					ws.codeCache.nextPart(dictLen)
					ws.codeCacheFilterStamped = false
					ws.codeCacheFilterPreds = false
					ws.codeCacheFilterMask = 0
				}
			}
		}

		// Fast inline path for single dict-encoded string key with 0 sibling aggs
		// and non-null distinct value (e.g. Q13: GROUP BY SearchPhrase, COUNT(DISTINCT UserID)
		// WHERE SearchPhrase <> ''). Avoids closure indirections, computes pairHash
		// once per non-deduped row for both pairSeenCache and L2 partition index,
		// inlines stage scatter, and combines filter + group-ID lookup into a single
		// codeCache array load when useCombinedLUT is active.
		if isSingleStr && numSib == 0 && !valNullable && (useDictLUT || filterMode == dictFilterSingleIncl) && (!keyNullable || useSameColDictPushdown) {
			n := batch.Rows
			uDict := uint64(dictLen)
			var codeEntries []dictCodeCacheEntry
			var curGen uint32
			if useDictLUT {
				codeEntries = ws.codeCache.entries
				curGen = ws.codeCache.gen
			}
			keysTbl := ws.keys
			stage := ws.stage
			stageLen := ws.stageLen
			dictBytes := keyCol0.DictBytes
			dictOffsets := keyCol0.DictOffsets
			dictArena := keyCol0.DictArena
			dictStrs := keyCol0.Dict
			if len(dictCodes) >= n && len(vs) >= n {
				dictCodes = dictCodes[:n]
				vs = vs[:n]
			}
			var (
				lastPairCode   int64
				lastPairV      int64
				hasLastPair    bool
				lastResCode    int64
				lastResGID     int
				lastResKH      uint64
				hasLastRes     bool
				singleResolved bool
				singleGID      int
				singleKH       uint64
			)
			dictSliceAt := func(ci int) []byte {
				if dictBytes != nil {
					return dictBytes[ci]
				}
				if len(dictOffsets) > 1 {
					return dictArena[dictOffsets[ci]:dictOffsets[ci+1]]
				}
				return []byte(dictStrs[ci])
			}
			resolveCodeSlow := func(c int64) (int, uint64, error) {
				var gid int
				var kh uint64
				var inserted bool
				if uint64(c) >= uDict {
					gid, inserted = keysTbl.findOrInsertNull()
					kh = keysTbl.keyHashes[gid]
				} else {
					b := dictSliceAt(int(c))
					kh = xxh3.Hash(b)
					var fits bool
					gid, inserted, fits = keysTbl.findOrInsertBytes(b, kh)
					if !fits {
						fallbackHit.Store(true)
						return 0, 0, errUnnestEarlyStop
					}
					ent := &codeEntries[c]
					ent.gen = curGen
					ent.gid = int32(gid)
					ent.hash = kh
				}
				if inserted && (len(keysTbl.keyHashes)&63 == 0 || len(keysTbl.keyHashes) == 1) {
					if nb := keysTbl.approxBytes(); nb > ws.keysBytes {
						if err := addMem(nb - ws.keysBytes); err != nil {
							return 0, 0, err
						}
						ws.keysBytes = nb
					}
				}
				return gid, kh, nil
			}

			vis := batch.Visible
			if useSameColDictPushdown && !keyNullable && vis == nil {
				switch filterMode {
				case dictFilterSingleExcl:
					excl := filterCode
					for start := 0; start < n; start += 4096 {
						end := start + 4096
						if end > n {
							end = n
						}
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
							if (partDedup == nil || partDedup.disabled) && dpc != nil && uint64(c) <= math.MaxUint32 && dpc.seenOrRecord(uint32(c), v) {
								continue
							}
							var gid int
							var kh uint64
							if hasLastRes && c == lastResCode {
								gid = lastResGID
								kh = lastResKH
							} else {
								ent := &codeEntries[c]
								if ent.gen == curGen {
									gid = int(ent.gid)
									kh = ent.hash
								} else {
									var err error
									gid, kh, err = resolveCodeSlow(c)
									if err != nil {
										return err
									}
								}
								lastResCode, lastResGID, lastResKH, hasLastRes = c, gid, kh, true
							}
							gid64 := int64(gid)
							ph := pairHash(int64(kh), v)
							if partDedup != nil && !partDedup.disabled {
								if partDedup.seenOrInsert(gid64, v, ph) {
									continue
								}
							} else if sc != nil {
								ci := ph & pairSeenCacheMask
								if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
									continue
								}
								sc.valid[ci] = 1
								sc.pairs[ci] = pairHashKV{k: gid64, v: v}
							}
							pi := ph >> partShift
							sn := stageLen[pi]
							base := int(pi) << stageShift
							stage[base+int(sn)] = pairHashKV{k: gid64, v: v}
							sn++
							if int(sn) == stageCap {
								if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
									return err
								}
								sn = 0
							}
							stageLen[pi] = sn
						}
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				case dictFilterLUTMode:
					if useCombinedLUT {
						for start := 0; start < n; start += 4096 {
							end := start + 4096
							if end > n {
								end = n
							}
							for r := start; r < end; r++ {
								c := dictCodes[r]
								if uint64(c) >= uDict {
									continue
								}
								var gid int
								var kh uint64
								if hasLastRes && c == lastResCode {
									if lastResGID < 0 {
										continue
									}
									gid = lastResGID
									kh = lastResKH
								} else {
									ent := &codeEntries[c]
									if ent.gen == curGen {
										if ent.gid < 0 {
											lastResCode, lastResGID, hasLastRes = c, int(dictCodeRejected), true
											continue
										}
										gid = int(ent.gid)
										kh = ent.hash
									} else {
										var err error
										gid, kh, err = resolveCodeSlow(c)
										if err != nil {
											return err
										}
									}
									lastResCode, lastResGID, lastResKH, hasLastRes = c, gid, kh, true
								}
								v := vs[r]
								if hasLastPair && c == lastPairCode && v == lastPairV {
									continue
								}
								lastPairCode, lastPairV, hasLastPair = c, v, true
								if (partDedup == nil || partDedup.disabled) && dpc != nil && uint64(c) <= math.MaxUint32 && dpc.seenOrRecord(uint32(c), v) {
									continue
								}
								gid64 := int64(gid)
								ph := pairHash(int64(kh), v)
								if partDedup != nil && !partDedup.disabled {
									if partDedup.seenOrInsert(gid64, v, ph) {
										continue
									}
								} else if sc != nil {
									ci := ph & pairSeenCacheMask
									if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
										continue
									}
									sc.valid[ci] = 1
									sc.pairs[ci] = pairHashKV{k: gid64, v: v}
								}
								pi := ph >> partShift
								sn := stageLen[pi]
								base := int(pi) << stageShift
								stage[base+int(sn)] = pairHashKV{k: gid64, v: v}
								sn++
								if int(sn) == stageCap {
									if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
										return err
									}
									sn = 0
								}
								stageLen[pi] = sn
							}
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					} else {
						for start := 0; start < n; start += 4096 {
							end := start + 4096
							if end > n {
								end = n
							}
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
								if (partDedup == nil || partDedup.disabled) && dpc != nil && uint64(c) <= math.MaxUint32 && dpc.seenOrRecord(uint32(c), v) {
									continue
								}
								var gid int
								var kh uint64
								if hasLastRes && c == lastResCode {
									gid = lastResGID
									kh = lastResKH
								} else {
									ent := &codeEntries[c]
									if ent.gen == curGen {
										gid = int(ent.gid)
										kh = ent.hash
									} else {
										var err error
										gid, kh, err = resolveCodeSlow(c)
										if err != nil {
											return err
										}
									}
									lastResCode, lastResGID, lastResKH, hasLastRes = c, gid, kh, true
								}
								gid64 := int64(gid)
								ph := pairHash(int64(kh), v)
								if partDedup != nil && !partDedup.disabled {
									if partDedup.seenOrInsert(gid64, v, ph) {
										continue
									}
								} else if sc != nil {
									ci := ph & pairSeenCacheMask
									if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
										continue
									}
									sc.valid[ci] = 1
									sc.pairs[ci] = pairHashKV{k: gid64, v: v}
								}
								pi := ph >> partShift
								sn := stageLen[pi]
								base := int(pi) << stageShift
								stage[base+int(sn)] = pairHashKV{k: gid64, v: v}
								sn++
								if int(sn) == stageCap {
									if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
										return err
									}
									sn = 0
								}
								stageLen[pi] = sn
							}
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				case dictFilterAll:
					for start := 0; start < n; start += 4096 {
						end := start + 4096
						if end > n {
							end = n
						}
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
							if (partDedup == nil || partDedup.disabled) && dpc != nil && uint64(c) <= math.MaxUint32 && dpc.seenOrRecord(uint32(c), v) {
								continue
							}
							var gid int
							var kh uint64
							if hasLastRes && c == lastResCode {
								gid = lastResGID
								kh = lastResKH
							} else {
								ent := &codeEntries[c]
								if ent.gen == curGen {
									gid = int(ent.gid)
									kh = ent.hash
								} else {
									var err error
									gid, kh, err = resolveCodeSlow(c)
									if err != nil {
										return err
									}
								}
								lastResCode, lastResGID, lastResKH, hasLastRes = c, gid, kh, true
							}
							gid64 := int64(gid)
							ph := pairHash(int64(kh), v)
							if partDedup != nil && !partDedup.disabled {
								if partDedup.seenOrInsert(gid64, v, ph) {
									continue
								}
							} else if sc != nil {
								ci := ph & pairSeenCacheMask
								if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
									continue
								}
								sc.valid[ci] = 1
								sc.pairs[ci] = pairHashKV{k: gid64, v: v}
							}
							pi := ph >> partShift
							sn := stageLen[pi]
							base := int(pi) << stageShift
							stage[base+int(sn)] = pairHashKV{k: gid64, v: v}
							sn++
							if int(sn) == stageCap {
								if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
									return err
								}
								sn = 0
							}
							stageLen[pi] = sn
						}
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				case dictFilterSingleIncl:
					incl := filterCode
					for start := 0; start < n; start += 4096 {
						end := start + 4096
						if end > n {
							end = n
						}
						for r := start; r < end; r++ {
							c := dictCodes[r]
							if c != incl {
								continue
							}
							v := vs[r]
							if hasLastPair && v == lastPairV {
								continue
							}
							lastPairCode, lastPairV, hasLastPair = c, v, true
							if (partDedup == nil || partDedup.disabled) && dpc != nil && uint64(c) <= math.MaxUint32 && dpc.seenOrRecord(uint32(c), v) {
								continue
							}
							if !singleResolved {
								b := dictSliceAt(int(c))
								singleKH = xxh3.Hash(b)
								var inserted, fits bool
								singleGID, inserted, fits = keysTbl.findOrInsertBytes(b, singleKH)
								if !fits {
									fallbackHit.Store(true)
									return errUnnestEarlyStop
								}
								singleResolved = true
								if inserted && (len(keysTbl.keyHashes)&63 == 0 || len(keysTbl.keyHashes) == 1) {
									if nb := keysTbl.approxBytes(); nb > ws.keysBytes {
										if err := addMem(nb - ws.keysBytes); err != nil {
											return err
										}
										ws.keysBytes = nb
									}
								}
							}
							gid64 := int64(singleGID)
							ph := pairHash(int64(singleKH), v)
							if partDedup != nil && !partDedup.disabled {
								if partDedup.seenOrInsert(gid64, v, ph) {
									continue
								}
							} else if sc != nil {
								ci := ph & pairSeenCacheMask
								if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
									continue
								}
								sc.valid[ci] = 1
								sc.pairs[ci] = pairHashKV{k: gid64, v: v}
							}
							pi := ph >> partShift
							sn := stageLen[pi]
							base := int(pi) << stageShift
							stage[base+int(sn)] = pairHashKV{k: gid64, v: v}
							sn++
							if int(sn) == stageCap {
								if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
									return err
								}
								sn = 0
							}
							stageLen[pi] = sn
						}
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			} else if !useSameColDictPushdown && !batchHasFilter && vis == nil {
				for start := 0; start < n; start += 4096 {
					end := start + 4096
					if end > n {
						end = n
					}
					for r := start; r < end; r++ {
						c := dictCodes[r]
						v := vs[r]
						if hasLastPair && c == lastPairCode && v == lastPairV {
							continue
						}
						lastPairCode, lastPairV, hasLastPair = c, v, true
						if (partDedup == nil || partDedup.disabled) && dpc != nil && uint64(c) < uDict && uint64(c) <= math.MaxUint32 && dpc.seenOrRecord(uint32(c), v) {
							continue
						}
						var gid int
						var kh uint64
						if hasLastRes && c == lastResCode {
							gid = lastResGID
							kh = lastResKH
						} else if uint64(c) < uDict {
							ent := &codeEntries[c]
							if ent.gen == curGen {
								gid = int(ent.gid)
								kh = ent.hash
							} else {
								var err error
								gid, kh, err = resolveCodeSlow(c)
								if err != nil {
									return err
								}
							}
							lastResCode, lastResGID, lastResKH, hasLastRes = c, gid, kh, true
						} else {
							var err error
							gid, kh, err = resolveCodeSlow(c)
							if err != nil {
								return err
							}
							lastResCode, lastResGID, lastResKH, hasLastRes = c, gid, kh, true
						}
						gid64 := int64(gid)
						ph := pairHash(int64(kh), v)
						if partDedup != nil && !partDedup.disabled {
							if partDedup.seenOrInsert(gid64, v, ph) {
								continue
							}
						} else if sc != nil {
							ci := ph & pairSeenCacheMask
							if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
								continue
							}
							sc.valid[ci] = 1
							sc.pairs[ci] = pairHashKV{k: gid64, v: v}
						}
						pi := ph >> partShift
						sn := stageLen[pi]
						base := int(pi) << stageShift
						stage[base+int(sn)] = pairHashKV{k: gid64, v: v}
						sn++
						if int(sn) == stageCap {
							if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
								return err
							}
							sn = 0
						}
						stageLen[pi] = sn
					}
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			} else {
				insertDictRow := func(c int64, v int64) error {
					if hasLastPair && c == lastPairCode && v == lastPairV {
						return nil
					}
					lastPairCode, lastPairV, hasLastPair = c, v, true

					if (partDedup == nil || partDedup.disabled) && dpc != nil && uint64(c) < uDict && uint64(c) <= math.MaxUint32 {
						if dpc.seenOrRecord(uint32(c), v) {
							return nil
						}
					}

					var gid int
					var kh uint64
					if filterMode == dictFilterSingleIncl {
						if !singleResolved {
							b := dictSliceAt(int(c))
							singleKH = xxh3.Hash(b)
							var inserted, fits bool
							singleGID, inserted, fits = keysTbl.findOrInsertBytes(b, singleKH)
							if !fits {
								fallbackHit.Store(true)
								return errUnnestEarlyStop
							}
							singleResolved = true
							if inserted && (len(keysTbl.keyHashes)&63 == 0 || len(keysTbl.keyHashes) == 1) {
								if nb := keysTbl.approxBytes(); nb > ws.keysBytes {
									if err := addMem(nb - ws.keysBytes); err != nil {
										return err
									}
									ws.keysBytes = nb
								}
							}
						}
						gid = singleGID
						kh = singleKH
					} else if hasLastRes && c == lastResCode {
						gid = lastResGID
						kh = lastResKH
					} else if uint64(c) >= uDict {
						var err error
						gid, kh, err = resolveCodeSlow(c)
						if err != nil {
							return err
						}
						lastResCode, lastResGID, lastResKH, hasLastRes = c, gid, kh, true
					} else {
						ent := &codeEntries[c]
						if ent.gen == curGen {
							gid = int(ent.gid)
							kh = ent.hash
						} else {
							var err error
							gid, kh, err = resolveCodeSlow(c)
							if err != nil {
								return err
							}
						}
						lastResCode, lastResGID, lastResKH, hasLastRes = c, gid, kh, true
					}
					gid64 := int64(gid)
					ph := pairHash(int64(kh), v)
					if partDedup != nil && !partDedup.disabled {
						if partDedup.seenOrInsert(gid64, v, ph) {
							return nil
						}
					} else if sc != nil {
						ci := ph & pairSeenCacheMask
						if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
							return nil
						}
						sc.valid[ci] = 1
						sc.pairs[ci] = pairHashKV{k: gid64, v: v}
					}
					pi := ph >> partShift
					sn := stageLen[pi]
					base := int(pi) << stageShift
					stage[base+int(sn)] = pairHashKV{k: gid64, v: v}
					sn++
					if int(sn) == stageCap {
						if err := flushStageToChunk(ws, pi, stage[base:base+stageCap]); err != nil {
							return err
						}
						sn = 0
					}
					stageLen[pi] = sn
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
							if err := insertDictRow(c, vs[r]); err != nil {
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
							c := dictCodes[r]
							if c != incl {
								continue
							}
							if err := insertDictRow(c, vs[r]); err != nil {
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
							c := dictCodes[r]
							if uint64(c) >= uDict {
								continue
							}
							if err := insertDictRow(c, vs[r]); err != nil {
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
							if err := insertDictRow(c, vs[r]); err != nil {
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
						if err := insertDictRow(dictCodes[r], vs[r]); err != nil {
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
						if err := insertDictRow(dictCodes[r], vs[r]); err != nil {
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
			if nb := ws.keys.approxBytes(); nb > ws.keysBytes {
				if err := addMem(nb - ws.keysBytes); err != nil {
					return err
				}
				ws.keysBytes = nb
			}
			return nil
		}

		var (
			singleResolved bool
			singleGID      int
			singleKH       uint64
			codeEntriesB   []dictCodeCacheEntry
			curGenB        uint32
			lastResCodeB   int64
			lastResGIDB    int
			lastResKHB     uint64
			hasLastResB    bool
		)
		if useDictLUT {
			codeEntriesB = ws.codeCache.entries
			curGenB = ws.codeCache.gen
		}
		uDict := uint64(dictLen)
		stageB := ws.stage
		stageLenB := ws.stageLen
		processRowB := func(r int) error {
			var gid int
			var kh uint64
			var inserted bool
			var rowDictCode uint64 = math.MaxUint64
			if isSingleStr {
				if keyNullable && columnarRowIsNullOrMissing(keyCol0, r) {
					gid, inserted = ws.keys.findOrInsertNull()
					kh = ws.keys.keyHashes[gid]
				} else if filterMode == dictFilterSingleIncl {
					rowDictCode = uint64(filterCode)
					if !singleResolved {
						b := dictColumnBytesAt(keyCol0, int(filterCode))
						kh = xxh3.Hash(b)
						var fits bool
						gid, inserted, fits = ws.keys.findOrInsertBytes(b, kh)
						if !fits {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
						singleGID = gid
						singleKH = kh
						singleResolved = true
					} else {
						gid = singleGID
						kh = singleKH
					}
				} else if useDictLUT {
					c := dictCodes[r]
					if uint64(c) >= uDict {
						gid, inserted = ws.keys.findOrInsertNull()
						kh = ws.keys.keyHashes[gid]
					} else {
						rowDictCode = uint64(c)
						if hasLastResB && c == lastResCodeB {
							gid = lastResGIDB
							kh = lastResKHB
						} else {
							ent := &codeEntriesB[c]
							if ent.gen == curGenB {
								gid = int(ent.gid)
								kh = ent.hash
							} else {
								b := dictColumnBytesAt(keyCol0, int(c))
								kh = xxh3.Hash(b)
								var fits bool
								gid, inserted, fits = ws.keys.findOrInsertBytes(b, kh)
								if !fits {
									fallbackHit.Store(true)
									return errUnnestEarlyStop
								}
								ent.gen = curGenB
								ent.gid = int32(gid)
								ent.hash = kh
							}
							lastResCodeB, lastResGIDB, lastResKHB, hasLastResB = c, gid, kh, true
						}
					}
				} else {
					b, ok := readColumnStringBytes(keyCol0, r)
					if !ok {
						gid, inserted = ws.keys.findOrInsertNull()
						kh = ws.keys.keyHashes[gid]
					} else {
						kh = xxh3.Hash(b)
						var fits bool
						gid, inserted, fits = ws.keys.findOrInsertBytes(b, kh)
						if !fits {
							fallbackHit.Store(true)
							return errUnnestEarlyStop
						}
					}
				}
			} else {
				var ok bool
				ws.multiKeyBuf, ok = encodeMultiKeyRow(ws.multiKeyBuf, batch, p.keySlots, lockedKeyKinds, r)
				if !ok {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
				kh = xxh3.Hash(ws.multiKeyBuf)
				var fits bool
				gid, inserted, fits = ws.keys.findOrInsertBytes(ws.multiKeyBuf, kh)
				if !fits {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
			}

			if inserted && (len(ws.keys.keyHashes)&63 == 0 || len(ws.keys.keyHashes) == 1) {
				if nb := ws.keys.approxBytes(); nb > ws.keysBytes {
					if err := addMem(nb - ws.keysBytes); err != nil {
						return err
					}
					ws.keysBytes = nb
				}
			}

			if numSib > 0 {
				base := gid * numSib
				safe, err := updateTypedAggsRow(batch, p.siblingAggs, lockedSibKinds, ws.keys.aggs[base:base+numSib], &ws.keys.aggStrArena, r, sem, maxMem, &usedMem, &peakMem)
				if err != nil {
					return err
				}
				if !safe {
					fallbackHit.Store(true)
					return errUnnestEarlyStop
				}
			}

			if !(valNullable && columnarRowIsNullOrMissing(vCol, r)) {
				v := vs[r]
				if (partDedup == nil || partDedup.disabled) && dpc != nil && rowDictCode < uDict && rowDictCode <= math.MaxUint32 {
					if dpc.seenOrRecord(uint32(rowDictCode), v) {
						return nil
					}
				}
				gid64 := int64(gid)
				ph := pairHash(int64(kh), v)
				if partDedup != nil && !partDedup.disabled {
					if partDedup.seenOrInsert(gid64, v, ph) {
						return nil
					}
				} else if sc != nil {
					ci := ph & pairSeenCacheMask
					if sc.valid[ci] != 0 && sc.pairs[ci].k == gid64 && sc.pairs[ci].v == v {
						return nil
					}
					sc.valid[ci] = 1
					sc.pairs[ci] = pairHashKV{k: gid64, v: v}
				}
				pi := ph >> partShift
				sn := stageLenB[pi]
				base := int(pi) << stageShift
				stageB[base+int(sn)] = pairHashKV{k: gid64, v: v}
				sn++
				if int(sn) == stageCap {
					if err := flushStageToChunk(ws, pi, stageB[base:base+stageCap]); err != nil {
						return err
					}
					sn = 0
				}
				stageLenB[pi] = sn
			}
			return nil
		}

		if useSameColDictPushdown {
			vis := batch.Visible
			switch filterMode {
			case dictFilterSingleExcl:
				excl := filterCode
				for r := 0; r < batch.Rows; r++ {
					if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
						continue
					}
					c := dictCodes[r]
					if c == excl || uint64(c) >= uDict {
						continue
					}
					if err := processRowB(r); err != nil {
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
				for r := 0; r < batch.Rows; r++ {
					if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
						continue
					}
					if dictCodes[r] != incl {
						continue
					}
					if err := processRowB(r); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			case dictFilterAll:
				for r := 0; r < batch.Rows; r++ {
					if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
						continue
					}
					if uint64(dictCodes[r]) >= uDict {
						continue
					}
					if err := processRowB(r); err != nil {
						return err
					}
					if r&1023 == 1023 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
				}
			default: // dictFilterLUTMode
				if useCombinedLUT {
					for r := 0; r < batch.Rows; r++ {
						if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
							continue
						}
						c := dictCodes[r]
						if uint64(c) >= uDict {
							continue
						}
						ent := &codeEntriesB[c]
						if ent.gen == curGenB && ent.gid < 0 {
							continue
						}
						if err := processRowB(r); err != nil {
							return err
						}
						if r&1023 == 1023 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
					}
				} else {
					for r := 0; r < batch.Rows; r++ {
						if (vis != nil && !vis[r]) || (keyNullable && columnarRowIsNullOrMissing(keyCol0, r)) {
							continue
						}
						c := dictCodes[r]
						if uint64(c) >= uDict || filterLUT[c] == 0 {
							continue
						}
						if err := processRowB(r); err != nil {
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
		} else if batchHasFilter {
			for i, r := range matched {
				if err := processRowB(r); err != nil {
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
				if err := processRowB(r); err != nil {
					return err
				}
				if r&1023 == 1023 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
			}
		}
		if nb := ws.keys.approxBytes(); nb > ws.keysBytes {
			if err := addMem(nb - ws.keysBytes); err != nil {
				return err
			}
			ws.keysBytes = nb
		}
		return nil
	})
	if err != nil && !errors.Is(err, errUnnestEarlyStop) {
		if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
			for i, ws := range workerStates {
				releaseWorkerAll(ws)
				workerStates[i] = nil
			}
			for i := range workerPartLUTs {
				workerPartLUTs[i].release()
			}
			for i := range workerSelRows {
				if workerSelRows[i] != nil {
					releaseSelRowsSlab(workerSelRows[i])
					workerSelRows[i] = nil
				}
			}
			for i := range sameColCaches {
				sameColCaches[i].release()
			}
			preFilter.release()
			return cp.execColumnarPairDistinctSpillWithPriorScan(
				ctx, p, fastFilter, hasFastFilter, sameColDictFilter, zonePreds, dictReqs, workers, maxMem, maxScan, scanCount.Load(), stats,
			)
		}
		return nil, true, err
	}
	if fallbackHit.Load() {
		if stats != nil {
			stats.RowsExamined = scanCount.Load()
		}
		return nil, false, nil
	}
	for _, ws := range workerStates {
		if ws != nil {
			ws.lutScratch = nil
			ws.lutScratch2 = nil
			if ws.selRows != nil {
				releaseSelRowsSlab(ws.selRows)
				ws.selRows = nil
			}
		}
	}
	for i := range workerPartLUTs {
		workerPartLUTs[i].release()
	}
	for i := range workerSelRows {
		if workerSelRows[i] != nil {
			releaseSelRowsSlab(workerSelRows[i])
			workerSelRows[i] = nil
		}
	}
	for i := range sameColCaches {
		sameColCaches[i].release()
	}
	preFilter.release()

	totalScanned := scanCount.Load()
	if maxScan > 0 && totalScanned > maxScan {
		return nil, true, ErrScanLimitExceeded
	}
	if !schemaReady.Load() {
		pairHashL2ExecHits.Add(1)
		pairHashL2LastNumParts.Store(int64(numParts))
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}

	// Move active partial chunks onto heads, release L1 caches, and tally
	// per-partition counts including tail entries still resident in ws.stage
	// (read zero-copy by Phase 2 without allocating tail chunks).
	var (
		partTotalsStack   [pairL2DefaultParts]int
		nonEmptyPartStack [pairL2DefaultParts]int
		partTotals        = partTotalsStack[:]
		nonEmptyPartIDs   = nonEmptyPartStack[:]
		totalPairs        int64
	)
	if numParts > pairL2DefaultParts {
		buf := make([]int, numParts*2)
		partTotals = buf[:numParts]
		nonEmptyPartIDs = buf[numParts:]
	} else {
		partTotals = partTotals[:numParts]
		nonEmptyPartIDs = nonEmptyPartIDs[:numParts]
	}

	var activeP1Stack [phase1ScatterMaxWorkers]*workerDistinctState
	activeP1 := activeP1Stack[:0]
	for _, ws := range workerStates {
		if ws != nil {
			activeP1 = append(activeP1, ws)
		}
	}
	flushWorkerState := func(ws *workerDistinctState) {
		releaseWorkerCaches(ws)
		for pi := 0; pi < numParts; pi++ {
			if ws.cur[pi] != nil {
				if len(ws.cur[pi].vals) > 0 {
					ws.cur[pi].next = ws.heads[pi]
					ws.heads[pi] = ws.cur[pi]
				} else {
					usedMem.Add(-int64(cap(ws.cur[pi].vals)) * 16)
					releasePairHashChunk(ws.cur[pi])
				}
				ws.cur[pi] = nil
			}
		}
	}
	if len(activeP1) >= 8 && numParts >= 64 {
		var flushWG sync.WaitGroup
		flushWG.Add(len(activeP1) - 1)
		for i := 1; i < len(activeP1); i++ {
			ws := activeP1[i]
			go func() {
				defer flushWG.Done()
				flushWorkerState(ws)
			}()
		}
		flushWorkerState(activeP1[0])
		flushWG.Wait()
	} else {
		for _, ws := range activeP1 {
			flushWorkerState(ws)
		}
	}
	for _, ws := range activeP1 {
		for pi := 0; pi < numParts; pi++ {
			cnt := ws.partCounts[pi] + int(ws.stageLen[pi])
			partTotals[pi] += cnt
			totalPairs += int64(cnt)
		}
	}
	nonEmptyCount := 0
	for pi := 0; pi < numParts; pi++ {
		if partTotals[pi] > 0 {
			nonEmptyPartIDs[nonEmptyCount] = pi
			nonEmptyCount++
		}
	}
	if totalPairs == 0 {
		for _, ws := range activeP1 {
			releaseWorkerStage(ws)
		}
	}

	releaseAllForSpill := func() ([]Row, bool, error) {
		for i, ws := range workerStates {
			releaseWorkerAll(ws)
			workerStates[i] = nil
		}
		return cp.execColumnarPairDistinctSpillWithPriorScan(
			ctx, p, fastFilter, hasFastFilter, sameColDictFilter, zonePreds, dictReqs, workers, maxMem, maxScan, scanCount.Load(), stats,
		)
	}

	numKeys := len(cp.groupKeys)
	numAggs := len(cp.groupAggs)
	tupleCols := numKeys + numAggs

	partWorkers := workers
	if partWorkers > nonEmptyCount {
		partWorkers = nonEmptyCount
	}
	if partWorkers < 1 {
		partWorkers = 1
	}

	// =========================================================================
	// Phase 2 & Finalize: Mode A (single int64 key: Q8, Q9)
	// =========================================================================
	if int64SingleMode {
		workerCounts := make([]*int64CountTable, partWorkers)
		workerCountMem := make([]int64, partWorkers)
		defer func() {
			for i, kc := range workerCounts {
				if kc != nil {
					usedMem.Add(-workerCountMem[i])
					releaseInt64CountTable(kc)
					workerCounts[i] = nil
					workerCountMem[i] = 0
				}
			}
		}()
		if totalPairs > 0 {
			var (
				nextPart atomic.Int64
				mergeErr atomic.Pointer[error]
				wg       sync.WaitGroup
			)
			recordErr := func(e error) {
				if e != nil {
					mergeErr.CompareAndSwap(nil, &e)
				}
			}
			releasePartChunksA := func(pi int) {
				for _, ws := range activeP1 {
					for ws.heads[pi] != nil {
						ch := ws.heads[pi]
						ws.heads[pi] = ch.next
						ch.next = nil
						usedMem.Add(-int64(cap(ch.vals)) * 16)
						releasePairHashChunk(ch)
					}
				}
			}

			for w := 0; w < partWorkers; w++ {
				wg.Add(1)
				go func(slot int) {
					defer wg.Done()
					var heldBytes int64
					set := acquirePairFlatSet(maxMem, &usedMem, &peakMem, &heldBytes)
					defer releasePairFlatSet(set, &usedMem, &heldBytes)

					var localCounts *int64CountTable
					var localCountBytes int64
					ensureLocalCounts := func() error {
						if localCounts != nil {
							return nil
						}
						var countBudget int64
						if maxMem > 0 {
							avail := maxMem - usedMem.Load()
							if avail < 1 {
								avail = 1
							}
							countBudget = max(avail/int64(max(partWorkers*4, 4)), 1)
						}
						localCounts = acquireInt64CountTable(256, countBudget)
						localCountBytes = localCounts.approxBytes()
						if err := addMem(localCountBytes); err != nil {
							releaseInt64CountTable(localCounts)
							localCounts = nil
							localCountBytes = 0
							return err
						}
						return nil
					}
					syncLocalCountMem := func() error {
						if localCounts == nil {
							return nil
						}
						if nb := localCounts.approxBytes(); nb > localCountBytes {
							if err := addMem(nb - localCountBytes); err != nil {
								return err
							}
							localCountBytes = nb
						}
						return nil
					}

					for {
						if mergeErr.Load() != nil {
							break
						}
						if err := ctx.Err(); err != nil {
							recordErr(err)
							break
						}
						idx := int(nextPart.Add(1) - 1)
						if idx >= nonEmptyCount {
							break
						}
						pi := nonEmptyPartIDs[idx]
						n := partTotals[pi]
						if err := ensureLocalCounts(); err != nil {
							recordErr(err)
							break
						}
						if n == 1 {
							for _, ws := range activeP1 {
								if ws.heads[pi] != nil {
									ch := ws.heads[pi]
									ws.heads[pi] = ch.next
									ch.next = nil
									if len(ch.vals) > 0 {
										localCounts.inc(ch.vals[0].k)
									}
									usedMem.Add(-int64(cap(ch.vals)) * 16)
									releasePairHashChunk(ch)
								}
								if sn := int(ws.stageLen[pi]); sn > 0 {
									base := pi << stageShift
									localCounts.inc(ws.stage[base].k)
									ws.stageLen[pi] = 0
								}
							}
							continue
						}

						initCap := pairHashCapForItems(min(n, pairL2MaxInitTable))
						if maxMem > 0 {
							avail := maxMem - usedMem.Load() + heldBytes
							if avail < 64*17 {
								initCap = 64
							} else if int64(initCap)*17 > avail/2 {
								c := 64
								for c*2 <= initCap && int64(c*2)*17 <= avail/2 {
									c <<= 1
								}
								initCap = c
							}
						}
						if err := set.resetFor(initCap, maxMem, &usedMem, &peakMem, &heldBytes); err != nil {
							recordErr(err)
							break
						}
						for _, ws := range activeP1 {
							for ws.heads[pi] != nil {
								ch := ws.heads[pi]
								ws.heads[pi] = ch.next
								ch.next = nil
								var insertErr error
								for _, kv := range ch.vals {
									inserted, err := set.insert(kv.k, kv.v, maxMem, &usedMem, &peakMem, &heldBytes)
									if err != nil {
										insertErr = err
										break
									}
									if inserted {
										localCounts.inc(kv.k)
									}
								}
								usedMem.Add(-int64(cap(ch.vals)) * 16)
								releasePairHashChunk(ch)
								if insertErr != nil {
									releasePartChunksA(pi)
									recordErr(insertErr)
									goto doneWorkerA
								}
							}
							if sn := int(ws.stageLen[pi]); sn > 0 {
								base := pi << stageShift
								tail := ws.stage[base : base+sn]
								for _, kv := range tail {
									inserted, err := set.insert(kv.k, kv.v, maxMem, &usedMem, &peakMem, &heldBytes)
									if err != nil {
										releasePartChunksA(pi)
										recordErr(err)
										goto doneWorkerA
									}
									if inserted {
										localCounts.inc(kv.k)
									}
								}
								ws.stageLen[pi] = 0
							}
						}
						if err := syncLocalCountMem(); err != nil {
							recordErr(err)
							break
						}
					}
				doneWorkerA:
					if localCounts != nil {
						workerCounts[slot] = localCounts
						workerCountMem[slot] = localCountBytes
					}
				}(w)
			}
			wg.Wait()
			for _, ws := range activeP1 {
				releaseWorkerStage(ws)
			}
			if me := mergeErr.Load(); me != nil {
				for i, kc := range workerCounts {
					if kc != nil {
						usedMem.Add(-workerCountMem[i])
						releaseInt64CountTable(kc)
						workerCounts[i] = nil
						workerCountMem[i] = 0
					}
				}
				if errors.Is(*me, ErrMemoryLimitExceeded) && canSpill {
					return releaseAllForSpill()
				}
				return nil, true, *me
			}
		}

		// Merge sibling aggregate tables & distinct counts into one global table.
		estGlobalKeys := 128
		for _, ws := range workerStates {
			if ws != nil && ws.intTable != nil && len(ws.intTable.keys) > estGlobalKeys {
				estGlobalKeys = len(ws.intTable.keys)
			}
		}
		for _, kc := range workerCounts {
			if kc != nil && len(kc.keys) > estGlobalKeys {
				estGlobalKeys = len(kc.keys)
			}
		}
		if estGlobalKeys > 1<<20 {
			estGlobalKeys = 1 << 20
		}
		var globalBudget int64
		hasStringSib := false
		for si := range p.siblingAggs {
			if lockedSibKinds[si] == sibKindString {
				hasStringSib = true
				break
			}
		}
		var globalTable *int64TypedGroupTable
		var globalTableBytes int64
		if maxMem > 0 && hasStringSib {
			// For budgeted string sibling merges, start from a fresh table and
			// preserve the original post-source-refund charge ordering so
			// destination strArena growth never sees an extra upfront charge.
			globalTable = newInt64TypedGroupTable(estGlobalKeys, numSib)
		} else {
			if maxMem > 0 {
				c := 64
				for c < estGlobalKeys {
					c <<= 1
				}
				freshWant := int64(c)*5 + int64(estGlobalKeys)*int64(8+numSib*40)
				avail := maxMem - usedMem.Load()
				if avail < 1 {
					avail = 1
				}
				globalBudget = min(freshWant, max(avail/4, 1))
				if globalBudget < 1 {
					globalBudget = 1
				}
			}
			globalTable = acquireInt64TypedGroupTable(estGlobalKeys, numSib, globalBudget)
			globalTableBytes = globalTable.approxBytes()
			if err := addMem(globalTableBytes); err != nil {
				releaseInt64TypedGroupTable(globalTable)
				globalTable = nil
				globalTableBytes = 0
				if globalBudget > 0 {
					globalTable = newInt64TypedGroupTable(estGlobalKeys, numSib)
					globalTableBytes = globalTable.approxBytes()
					if err2 := addMem(globalTableBytes); err2 != nil {
						releaseInt64TypedGroupTable(globalTable)
						globalTable = nil
						globalTableBytes = 0
						if errors.Is(err2, ErrMemoryLimitExceeded) && canSpill {
							return releaseAllForSpill()
						}
						return nil, true, err2
					}
				} else {
					if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
						return releaseAllForSpill()
					}
					return nil, true, err
				}
			}
		}
		releaseGlobalA := func() {
			if globalTable != nil {
				if globalTableBytes > 0 {
					usedMem.Add(-globalTableBytes)
					globalTableBytes = 0
				}
				if strCap := int64(cap(globalTable.strArena)); strCap > 0 {
					usedMem.Add(-strCap)
				}
				releaseInt64TypedGroupTable(globalTable)
				globalTable = nil
			}
		}
		defer releaseGlobalA()
		if numSib > 0 {
			for _, ws := range workerStates {
				if ws == nil || ws.intTable == nil || len(ws.intTable.keys) == 0 {
					continue
				}
				src := ws.intTable
				for i, k := range src.keys {
					gi, _ := globalTable.findOrInsert(k)
					dBase := gi * numSib
					sBase := i * numSib
					for si, sp := range p.siblingAggs {
						safe, err := mergeTypedAgg(
							&globalTable.aggs[dBase+si],
							&src.aggs[sBase+si],
							sp.op,
							lockedSibKinds[si],
							&globalTable.strArena,
							src.strArena,
							sem,
							maxMem,
							&usedMem,
							&peakMem,
						)
						if err != nil {
							if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
								releaseGlobalA()
								return releaseAllForSpill()
							}
							return nil, true, err
						}
						if !safe {
							return nil, false, nil
						}
					}
				}
				srcStrCap := int64(cap(src.strArena))
				ws.intTable = nil
				usedMem.Add(-(ws.intTableBytes + srcStrCap))
				ws.intTableBytes = 0
				releaseInt64TypedGroupTable(src)
				if nb := globalTable.approxBytes(); nb > globalTableBytes {
					if err := addMem(nb - globalTableBytes); err != nil {
						if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
							releaseGlobalA()
							return releaseAllForSpill()
						}
						return nil, true, err
					}
					globalTableBytes = nb
				}
			}
		}

		// Ensure any key seen in workerCounts or seenNullValKeys exists in
		// globalTable, and accumulate exact distinct counts per global group.
		var distinctCounts []int64
		ensureDistinctLen := func(n int) {
			if len(distinctCounts) < n {
				oldLen := len(distinctCounts)
				distinctCounts = append(distinctCounts, make([]int64, n-oldLen)...)
			}
		}
		ensureDistinctLen(len(globalTable.keys))

		for wi, kc := range workerCounts {
			if kc == nil {
				continue
			}
			for i, k := range kc.keys {
				gi, inserted := globalTable.findOrInsert(k)
				if inserted {
					ensureDistinctLen(len(globalTable.keys))
					if len(globalTable.keys)&255 == 0 {
						if nb := globalTable.approxBytes(); nb > globalTableBytes {
							if err := addMem(nb - globalTableBytes); err != nil {
								if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
									releaseGlobalA()
									return releaseAllForSpill()
								}
								return nil, true, err
							}
							globalTableBytes = nb
						}
					}
				}
				distinctCounts[gi] += kc.counts[i]
			}
			usedMem.Add(-workerCountMem[wi])
			releaseInt64CountTable(kc)
			workerCounts[wi] = nil
			workerCountMem[wi] = 0
		}
		for _, ws := range workerStates {
			if ws == nil || ws.seenNullValKeys == nil {
				continue
			}
			for _, k := range ws.seenNullValKeys.vals {
				_, inserted := globalTable.findOrInsert(k)
				if inserted {
					ensureDistinctLen(len(globalTable.keys))
				}
			}
		}
		if nb := globalTable.approxBytes(); nb > globalTableBytes {
			if err := addMem(nb - globalTableBytes); err != nil {
				if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
					releaseGlobalA()
					return releaseAllForSpill()
				}
				return nil, true, err
			}
			globalTableBytes = nb
		}

		// Merge optional NULL group key.
		var (
			hasNullGroup    bool
			nullAggs        []typedAggAccum
			nullStrArena    []byte
			nullDistinctSet *int64OpenSet
			nullDistinctCnt int64
		)
		defer func() {
			if strCap := int64(cap(nullStrArena)); strCap > 0 {
				usedMem.Add(-strCap)
				nullStrArena = nil
			}
		}()
		for _, ws := range workerStates {
			if ws == nil || !ws.hasNullKey {
				continue
			}
			if !hasNullGroup {
				hasNullGroup = true
				if numSib > 0 {
					nullAggs = make([]typedAggAccum, numSib)
				}
			}
			for si, sp := range p.siblingAggs {
				safe, err := mergeTypedAgg(
					&nullAggs[si],
					&ws.nullKeyAggs[si],
					sp.op,
					lockedSibKinds[si],
					&nullStrArena,
					ws.nullKeyStrArena,
					sem,
					maxMem,
					&usedMem,
					&peakMem,
				)
				if err != nil {
					if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
						releaseGlobalA()
						return releaseAllForSpill()
					}
					return nil, true, err
				}
				if !safe {
					return nil, false, nil
				}
			}
			if ws.nullKeyDistinct != nil && len(ws.nullKeyDistinct.vals) > 0 {
				if nullDistinctSet == nil {
					nullDistinctSet = ws.nullKeyDistinct
					ws.nullKeyDistinct = nil
				} else {
					for _, v := range ws.nullKeyDistinct.vals {
						nullDistinctSet.insert(v)
					}
					ws.nullKeyDistinct = nil
				}
			}
		}
		if nullDistinctSet != nil {
			nullDistinctCnt = int64(len(nullDistinctSet.vals))
		}

		// Final float safety check for single-worker paths that skipped mergeTypedAgg.
		if numSib > 0 {
			for si, sp := range p.siblingAggs {
				if lockedSibKinds[si] == sibKindFloat64 && (sp.op == AggSum || sp.op == AggAvg) {
					for gi := range globalTable.keys {
						if !checkFloatTypedAggSafe(&globalTable.aggs[gi*numSib+si], 0, false) {
							return nil, false, nil
						}
					}
					if hasNullGroup && !checkFloatTypedAggSafe(&nullAggs[si], 0, false) {
						return nil, false, nil
					}
				}
			}
		}

		nonNullGroups := len(globalTable.keys)
		totalGroups := nonNullGroups
		if hasNullGroup {
			totalGroups++
		}
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = int64(totalGroups)
		stats.MemoryBytesUsed = peakMem.Load()

		fillGroupA := func(idx int, dst []Value, borrowed bool) {
			if idx < nonNullGroups {
				dst[0] = Int64Value(globalTable.keys[idx])
				dc := distinctCounts[idx]
				for _, ai := range p.distinctAggIdxs {
					dst[1+ai] = Int64Value(dc)
				}
				if numSib > 0 {
					base := idx * numSib
					for si, sp := range p.siblingAggs {
						dst[1+sp.aggIdx] = finalizeTypedAggValue(&globalTable.aggs[base+si], sp.op, lockedSibKinds[si], globalTable.strArena, sem, cp.opts.ExactIntSumString, borrowed)
					}
				}
				return
			}
			dst[0] = NullValue()
			for _, ai := range p.distinctAggIdxs {
				dst[1+ai] = Int64Value(nullDistinctCnt)
			}
			for si, sp := range p.siblingAggs {
				dst[1+sp.aggIdx] = finalizeTypedAggValue(&nullAggs[si], sp.op, lockedSibKinds[si], nullStrArena, sem, cp.opts.ExactIntSumString, borrowed)
			}
		}

		pairHashL2ExecHits.Add(1)
		pairHashL2LastNumParts.Store(int64(numParts))
		var sinkInvokedA atomic.Bool
		finalizeCP := cp
		if cp.opts.GroupRowSink != nil {
			origSink := cp.opts.GroupRowSink
			cpCopy := *cp
			cpCopy.opts.GroupRowSink = func(r Row) error {
				sinkInvokedA.Store(true)
				return origSink(r)
			}
			finalizeCP = &cpCopy
		}
		rows, err := finalizeCP.finalizeTypedDistinctGroups(
			ctx,
			totalGroups,
			tupleCols,
			func(idx int, dst []Value) { fillGroupA(idx, dst, true) },
			func(idx int) []Value {
				row := make([]Value, tupleCols)
				fillGroupA(idx, row, false)
				return row
			},
			maxMem,
			stats,
		)
		if !sinkInvokedA.Load() && errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
			if globalTable != nil {
				if globalTableBytes > 0 {
					usedMem.Add(-globalTableBytes)
				}
				if strCap := int64(cap(globalTable.strArena)); strCap > 0 {
					usedMem.Add(-strCap)
				}
				releaseInt64TypedGroupTable(globalTable)
				globalTable = nil
			}
			return releaseAllForSpill()
		}
		return rows, true, err
	}

	// =========================================================================
	// Phase 2 & Finalize: Mode B (string/dict key or multi-column key)
	// =========================================================================
	var activeWorkers []int
	for wi, ws := range workerStates {
		if ws != nil && ws.keys != nil && len(ws.keys.keyHashes) > 0 {
			activeWorkers = append(activeWorkers, wi)
		}
	}
	if len(activeWorkers) == 0 {
		pairHashL2ExecHits.Add(1)
		pairHashL2LastNumParts.Store(int64(numParts))
		stats.RowsExamined = totalScanned
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}

	var (
		shardTbls    []*bytesKeyTypedGroupTable
		shardOffsets []int
		remap        [][]int32 // remap[wi][localGID] = globalGID (nil when len(activeWorkers) == 1)
		totalGroups  int
	)
	defer func() {
		for i, st := range shardTbls {
			if st != nil {
				releaseBytesKeyTypedGroupTable(st)
				shardTbls[i] = nil
			}
		}
	}()

	if len(activeWorkers) == 1 {
		wi := activeWorkers[0]
		ws := workerStates[wi]
		// Validate single-worker float sums before finalizing.
		if numSib > 0 {
			for si, sp := range p.siblingAggs {
				if lockedSibKinds[si] == sibKindFloat64 && (sp.op == AggSum || sp.op == AggAvg) {
					for gi := range ws.keys.keyHashes {
						if !checkFloatTypedAggSafe(&ws.keys.aggs[gi*numSib+si], 0, false) {
							return nil, false, nil
						}
					}
				}
			}
		}
		shardTbls = []*bytesKeyTypedGroupTable{ws.keys}
		ws.keys = nil
		totalGroups = len(shardTbls[0].keyHashes)
		shardOffsets = []int{0, totalGroups}
	} else {
		// Phase 2a: Adaptive L2-resident sharded merge of worker key tables &
		// sibling aggregates using single-pass CSR bucketing and lock-free
		// atomic.Int64 shard claiming.
		remap = make([][]int32, len(workerStates))
		var totalWorkerKeys int
		for _, wi := range activeWorkers {
			n := len(workerStates[wi].keys.keyHashes)
			totalWorkerKeys += n
			if err := addMem(int64(n) * 4); err != nil {
				if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
					return releaseAllForSpill()
				}
				return nil, true, err
			}
			remap[wi] = make([]int32, n)
		}

		numKeyShards := keyMergeShards // 16
		if maxMem <= 0 || maxMem >= 4<<20 {
			switch {
			case totalWorkerKeys >= 131072:
				numKeyShards = 256
			case totalWorkerKeys >= 16384:
				numKeyShards = 64
			}
		}
		keyShardMask := uint64(numKeyShards - 1)

		// Pre-bucket each worker's local key indices by shard in one sequential
		// pass so Phase 2a never re-scans all worker keys numKeyShards times.
		var (
			useCSR   bool
			csrOffs  [][]int
			csrIdx   [][]int32
			csrBytes int64
		)
		if totalWorkerKeys > 0 {
			needCSR := int64(totalWorkerKeys)*4 + int64(len(activeWorkers)*(numKeyShards+1))*8
			if maxMem <= 0 || usedMem.Load()+needCSR <= maxMem/2 {
				if pairHashChargeMem(&usedMem, &peakMem, maxMem, needCSR) {
					useCSR = true
					csrBytes = needCSR
					csrOffs = make([][]int, len(workerStates))
					csrIdx = make([][]int32, len(workerStates))
					var bwg sync.WaitGroup
					for _, wi := range activeWorkers {
						bwg.Add(1)
						go func(workerIdx int) {
							defer bwg.Done()
							hashes := workerStates[workerIdx].keys.keyHashes
							offs := make([]int, numKeyShards+1)
							for _, h := range hashes {
								offs[int((h>>48)&keyShardMask)+1]++
							}
							for s := 1; s <= numKeyShards; s++ {
								offs[s] += offs[s-1]
							}
							idx := make([]int32, len(hashes))
							cur := make([]int, numKeyShards)
							copy(cur, offs[:numKeyShards])
							for li, h := range hashes {
								s := int((h >> 48) & keyShardMask)
								idx[cur[s]] = int32(li)
								cur[s]++
							}
							csrOffs[workerIdx] = offs
							csrIdx[workerIdx] = idx
						}(wi)
					}
					bwg.Wait()
				}
			}
		}

		shardTbls = make([]*bytesKeyTypedGroupTable, numKeyShards)
		var (
			nextShard     atomic.Int64
			wg            sync.WaitGroup
			mergeErr      atomic.Pointer[error]
			mergeFallback atomic.Bool
		)
		mergeWorkers := workers
		if mergeWorkers > numKeyShards {
			mergeWorkers = numKeyShards
		}
		if mergeWorkers < 1 {
			mergeWorkers = 1
		}

		for w := 0; w < mergeWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					if mergeErr.Load() != nil || mergeFallback.Load() {
						return
					}
					if err := ctx.Err(); err != nil {
						mergeErr.CompareAndSwap(nil, &err)
						return
					}
					s := int(nextShard.Add(1) - 1)
					if s >= numKeyShards {
						return
					}
					estShardCap := 64
					var shardBudget int64
					if maxMem > 0 {
						avail := maxMem - usedMem.Load()
						if avail < 1 {
							avail = 1
						}
						shardBudget = avail / int64(max(numKeyShards*2, 2))
						if shardBudget < 1 {
							shardBudget = 1
						}
					}
					if useCSR {
						var shardIn int
						for _, wi := range activeWorkers {
							shardIn += csrOffs[wi][s+1] - csrOffs[wi][s]
						}
						if shardIn > 0 {
							estShardCap = pairHashCapForItems(min(shardIn, 1<<18))
						}
					} else {
						estShardCap = max(64, min((totalWorkerKeys/numKeyShards)*2, 1<<18))
					}
					if shardBudget > 0 {
						estEntryBytes := int64(42 + numSib*40)
						maxEntries := int(shardBudget / estEntryBytes)
						if maxEntries < 64 {
							estShardCap = 64
						} else if estShardCap > maxEntries {
							estShardCap = pairHashCapForItems(maxEntries)
						}
					}

					dst := acquireBytesKeyTypedGroupTable(estShardCap, numSib, shardBudget)
					dstBytes := dst.approxBytes()
					if err := addMem(dstBytes); err != nil {
						releaseBytesKeyTypedGroupTable(dst)
						mergeErr.CompareAndSwap(nil, &err)
						return
					}

					insertLocalKey := func(src *bytesKeyTypedGroupTable, rm []int32, li int, h uint64) bool {
						var gi int
						if kb, isNull := src.keyBytes(li); isNull {
							gi, _ = dst.findOrInsertNull()
						} else {
							var fits bool
							gi, _, fits = dst.findOrInsertBytes(kb, h)
							if !fits {
								mergeFallback.Store(true)
								return false
							}
						}
						rm[li] = int32(gi)
						if numSib > 0 {
							dBase := gi * numSib
							sBase := li * numSib
							for si, sp := range p.siblingAggs {
								safe, err := mergeTypedAgg(
									&dst.aggs[dBase+si],
									&src.aggs[sBase+si],
									sp.op,
									lockedSibKinds[si],
									&dst.aggStrArena,
									src.aggStrArena,
									sem,
									maxMem,
									&usedMem,
									&peakMem,
								)
								if err != nil {
									mergeErr.CompareAndSwap(nil, &err)
									return false
								}
								if !safe {
									mergeFallback.Store(true)
									return false
								}
							}
						}
						if len(dst.keyHashes)&255 == 0 {
							if nb := dst.approxBytes(); nb > dstBytes {
								if err := addMem(nb - dstBytes); err != nil {
									mergeErr.CompareAndSwap(nil, &err)
									return false
								}
								dstBytes = nb
							}
						}
						return true
					}

					for _, wi := range activeWorkers {
						src := workerStates[wi].keys
						rm := remap[wi]
						if useCSR {
							start := csrOffs[wi][s]
							end := csrOffs[wi][s+1]
							idxs := csrIdx[wi][start:end]
							for _, li32 := range idxs {
								li := int(li32)
								if !insertLocalKey(src, rm, li, src.keyHashes[li]) {
									return
								}
							}
						} else {
							for li, h := range src.keyHashes {
								if int((h>>48)&keyShardMask) != s {
									continue
								}
								if !insertLocalKey(src, rm, li, h) {
									return
								}
							}
						}
					}
					if nb := dst.approxBytes(); nb > dstBytes {
						if err := addMem(nb - dstBytes); err != nil {
							releaseBytesKeyTypedGroupTable(dst)
							mergeErr.CompareAndSwap(nil, &err)
							return
						}
					}
					shardTbls[s] = dst
				}
			}()
		}
		wg.Wait()
		if useCSR {
			usedMem.Add(-csrBytes)
			csrOffs = nil
			csrIdx = nil
		}
		if me := mergeErr.Load(); me != nil {
			for i, st := range shardTbls {
				if st != nil {
					releaseBytesKeyTypedGroupTable(st)
					shardTbls[i] = nil
				}
			}
			if errors.Is(*me, ErrMemoryLimitExceeded) && canSpill {
				return releaseAllForSpill()
			}
			return nil, true, *me
		}
		if mergeFallback.Load() {
			return nil, false, nil
		}

		// Compute global group offsets and finalize worker localGID -> globalGID remap.
		shardOffsets = make([]int, numKeyShards+1)
		for s := 0; s < numKeyShards; s++ {
			shardOffsets[s+1] = shardOffsets[s] + len(shardTbls[s].keyHashes)
		}
		totalGroups = shardOffsets[numKeyShards]
		finalizeRemapWorker := func(wi int) {
			ws := workerStates[wi]
			rm := remap[wi]
			for li, h := range ws.keys.keyHashes {
				rm[li] += int32(shardOffsets[int((h>>48)&keyShardMask)])
			}
			srcAggStrCap := int64(cap(ws.keys.aggStrArena))
			releaseBytesKeyTypedGroupTable(ws.keys)
			ws.keys = nil
			usedMem.Add(-(ws.keysBytes + srcAggStrCap))
			ws.keysBytes = 0
		}
		if len(activeWorkers) >= 4 && totalWorkerKeys >= 65536 {
			var rwg sync.WaitGroup
			rwg.Add(len(activeWorkers) - 1)
			for i := 1; i < len(activeWorkers); i++ {
				wi := activeWorkers[i]
				go func() {
					defer rwg.Done()
					finalizeRemapWorker(wi)
				}()
			}
			finalizeRemapWorker(activeWorkers[0])
			rwg.Wait()
		} else {
			for _, wi := range activeWorkers {
				finalizeRemapWorker(wi)
			}
		}
	}

	// Phase 2b: Lock-free parallel L2-resident distinct merge over canonical
	// pair-hash partitions claimed via atomic.Int64.
	if err := addMem(int64(totalGroups) * 8); err != nil {
		for i, st := range shardTbls {
			if st != nil {
				releaseBytesKeyTypedGroupTable(st)
				shardTbls[i] = nil
			}
		}
		if errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
			return releaseAllForSpill()
		}
		return nil, true, err
	}
	globalDistinctCounts := make([]atomic.Int64, totalGroups)
	if totalPairs > 0 {
		var (
			nextPart atomic.Int64
			wg       sync.WaitGroup
			mergeErr atomic.Pointer[error]
		)
		recordErr := func(e error) {
			if e != nil {
				mergeErr.CompareAndSwap(nil, &e)
			}
		}
		releasePartChunksB := func(pi int) {
			for _, wi := range activeWorkers {
				ws := workerStates[wi]
				for ws.heads[pi] != nil {
					ch := ws.heads[pi]
					ws.heads[pi] = ch.next
					ch.next = nil
					usedMem.Add(-int64(cap(ch.vals)) * 16)
					releasePairHashChunk(ch)
				}
			}
		}

		useDenseLocal := totalGroups <= 65536 && totalPairs <= math.MaxUint32 &&
			(maxMem <= 0 || int64(totalGroups)*4*int64(partWorkers) <= maxMem/8)

		for w := 0; w < partWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var heldBytes int64
				set := acquirePairFlatSet(maxMem, &usedMem, &peakMem, &heldBytes)
				defer releasePairFlatSet(set, &usedMem, &heldBytes)

				var (
					localDense    []uint32
					localCnt      *int32CountTable
					localCntBytes int64
				)
				if useDenseLocal {
					denseBytes := int64(totalGroups) * 4
					if err := addMem(denseBytes); err != nil {
						recordErr(err)
						return
					}
					localCntBytes = denseBytes
					if maxMem <= 0 {
						localDense = acquireUint32Slab(totalGroups)
					} else {
						localDense = make([]uint32, totalGroups)
					}
				} else {
					initCntCap := min(totalGroups, 4096)
					if maxMem > 0 {
						initCntCap = min(totalGroups, 64)
					}
					localCnt = acquireInt32CountTable(initCntCap, maxMem)
					localCntBytes = localCnt.approxBytes()
					if err := addMem(localCntBytes); err != nil {
						releaseInt32CountTable(localCnt)
						localCnt = nil
						recordErr(err)
						return
					}
				}
				defer func() {
					if localDense != nil {
						releaseUint32Slab(localDense)
						localDense = nil
					}
					if localCnt != nil {
						releaseInt32CountTable(localCnt)
						localCnt = nil
					}
					if localCntBytes > 0 {
						usedMem.Add(-localCntBytes)
					}
				}()
				flushLocal := func() {
					if useDenseLocal {
						for ggid, cnt := range localDense {
							if cnt != 0 {
								globalDistinctCounts[ggid].Add(int64(cnt))
								localDense[ggid] = 0
							}
						}
						return
					}
					for i, ggid := range localCnt.keys {
						globalDistinctCounts[ggid].Add(localCnt.counts[i])
					}
					localCnt.reset()
				}
				incGroup := func(ggid int32) {
					if useDenseLocal {
						localDense[ggid]++
					} else {
						localCnt.inc(ggid)
					}
				}

				for {
					if mergeErr.Load() != nil {
						return
					}
					if err := ctx.Err(); err != nil {
						recordErr(err)
						return
					}
					idx := int(nextPart.Add(1) - 1)
					if idx >= nonEmptyCount {
						break
					}
					pi := nonEmptyPartIDs[idx]
					n := partTotals[pi]
					if n == 1 {
						for _, wi := range activeWorkers {
							ws := workerStates[wi]
							if ws.heads[pi] != nil {
								ch := ws.heads[pi]
								ws.heads[pi] = ch.next
								ch.next = nil
								if len(ch.vals) > 0 {
									if remap == nil {
										incGroup(int32(ch.vals[0].k))
									} else {
										incGroup(remap[wi][ch.vals[0].k])
									}
								}
								usedMem.Add(-int64(cap(ch.vals)) * 16)
								releasePairHashChunk(ch)
							}
							if sn := int(ws.stageLen[pi]); sn > 0 {
								base := pi << stageShift
								k0 := ws.stage[base].k
								if remap == nil {
									incGroup(int32(k0))
								} else {
									incGroup(remap[wi][k0])
								}
								ws.stageLen[pi] = 0
							}
						}
						continue
					}

					initCap := pairHashCapForItems(min(n, pairL2MaxInitTable))
					if maxMem > 0 {
						avail := maxMem - usedMem.Load() + heldBytes
						if avail < 64*17 {
							initCap = 64
						} else if int64(initCap)*17 > avail/2 {
							c := 64
							for c*2 <= initCap && int64(c*2)*17 <= avail/2 {
								c <<= 1
							}
							initCap = c
						}
					}
					if err := set.resetFor(initCap, maxMem, &usedMem, &peakMem, &heldBytes); err != nil {
						recordErr(err)
						return
					}
					for _, wi := range activeWorkers {
						ws := workerStates[wi]
						if remap == nil {
							for ws.heads[pi] != nil {
								ch := ws.heads[pi]
								ws.heads[pi] = ch.next
								ch.next = nil
								var insertErr error
								for _, kv := range ch.vals {
									inserted, err := set.insert(kv.k, kv.v, maxMem, &usedMem, &peakMem, &heldBytes)
									if err != nil {
										insertErr = err
										break
									}
									if inserted {
										incGroup(int32(kv.k))
									}
								}
								usedMem.Add(-int64(cap(ch.vals)) * 16)
								releasePairHashChunk(ch)
								if insertErr != nil {
									releasePartChunksB(pi)
									recordErr(insertErr)
									return
								}
							}
							if sn := int(ws.stageLen[pi]); sn > 0 {
								base := pi << stageShift
								tail := ws.stage[base : base+sn]
								for _, kv := range tail {
									inserted, err := set.insert(kv.k, kv.v, maxMem, &usedMem, &peakMem, &heldBytes)
									if err != nil {
										releasePartChunksB(pi)
										recordErr(err)
										return
									}
									if inserted {
										incGroup(int32(kv.k))
									}
								}
								ws.stageLen[pi] = 0
							}
						} else {
							rm := remap[wi]
							for ws.heads[pi] != nil {
								ch := ws.heads[pi]
								ws.heads[pi] = ch.next
								ch.next = nil
								var insertErr error
								for _, kv := range ch.vals {
									ggid := rm[kv.k]
									inserted, err := set.insert(int64(ggid), kv.v, maxMem, &usedMem, &peakMem, &heldBytes)
									if err != nil {
										insertErr = err
										break
									}
									if inserted {
										incGroup(ggid)
									}
								}
								usedMem.Add(-int64(cap(ch.vals)) * 16)
								releasePairHashChunk(ch)
								if insertErr != nil {
									releasePartChunksB(pi)
									recordErr(insertErr)
									return
								}
							}
							if sn := int(ws.stageLen[pi]); sn > 0 {
								base := pi << stageShift
								tail := ws.stage[base : base+sn]
								for _, kv := range tail {
									ggid := rm[kv.k]
									inserted, err := set.insert(int64(ggid), kv.v, maxMem, &usedMem, &peakMem, &heldBytes)
									if err != nil {
										releasePartChunksB(pi)
										recordErr(err)
										return
									}
									if inserted {
										incGroup(ggid)
									}
								}
								ws.stageLen[pi] = 0
							}
						}
					}
					if !useDenseLocal {
						if nb := localCnt.approxBytes(); nb > localCntBytes {
							if err := addMem(nb - localCntBytes); err != nil {
								recordErr(err)
								return
							}
							localCntBytes = nb
						}
						if len(localCnt.keys) >= 8192 {
							flushLocal()
						}
					}
				}
				flushLocal()
			}()
		}
		wg.Wait()
		for _, ws := range workerStates {
			releaseWorkerStage(ws)
		}
		if me := mergeErr.Load(); me != nil {
			for i, st := range shardTbls {
				if st != nil {
					releaseBytesKeyTypedGroupTable(st)
					shardTbls[i] = nil
				}
			}
			if errors.Is(*me, ErrMemoryLimitExceeded) && canSpill {
				return releaseAllForSpill()
			}
			return nil, true, *me
		}
		if remap != nil {
			var remapBytes int64
			for _, wi := range activeWorkers {
				remapBytes += int64(len(remap[wi])) * 4
				remap[wi] = nil
			}
			usedMem.Add(-remapBytes)
			remap = nil
		}
	}

	isSingleStr := len(p.keySlots) == 1 && lockedKeyKinds[0] == collections.ProjectedColumnString
	findShard := func(idx int) (int, int) {
		lo, hi := 0, len(shardTbls)-1
		for lo < hi {
			mid := (lo + hi) / 2
			if idx >= shardOffsets[mid+1] {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		return lo, idx - shardOffsets[lo]
	}

	fillGroupB := func(idx int, dst []Value, borrowed bool) {
		s, li := findShard(idx)
		tbl := shardTbls[s]
		kb, isNull := tbl.keyBytes(li)
		if isSingleStr {
			if isNull {
				dst[0] = NullValue()
			} else if borrowed {
				dst[0] = StringBytesValue(kb)
			} else {
				cp := make([]byte, len(kb))
				copy(cp, kb)
				dst[0] = StringBytesValue(cp)
			}
		} else {
			decodeMultiKeyValues(kb, dst[:numKeys], numKeys, borrowed)
		}
		dc := globalDistinctCounts[idx].Load()
		for _, ai := range p.distinctAggIdxs {
			dst[numKeys+ai] = Int64Value(dc)
		}
		if numSib > 0 {
			base := li * numSib
			for si, sp := range p.siblingAggs {
				dst[numKeys+sp.aggIdx] = finalizeTypedAggValue(&tbl.aggs[base+si], sp.op, lockedSibKinds[si], tbl.aggStrArena, sem, cp.opts.ExactIntSumString, borrowed)
			}
		}
	}

	stats.RowsExamined = totalScanned
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	pairHashL2ExecHits.Add(1)
	pairHashL2LastNumParts.Store(int64(numParts))
	stats.GroupsCreated = int64(totalGroups)
	stats.MemoryBytesUsed = peakMem.Load()

	var sinkInvokedB atomic.Bool
	finalizeCP := cp
	if cp.opts.GroupRowSink != nil {
		origSink := cp.opts.GroupRowSink
		cpCopy := *cp
		cpCopy.opts.GroupRowSink = func(r Row) error {
			sinkInvokedB.Store(true)
			return origSink(r)
		}
		finalizeCP = &cpCopy
	}
	rows, err := finalizeCP.finalizeTypedDistinctGroups(
		ctx,
		totalGroups,
		tupleCols,
		func(idx int, dst []Value) { fillGroupB(idx, dst, true) },
		func(idx int) []Value {
			row := make([]Value, tupleCols)
			fillGroupB(idx, row, false)
			return row
		},
		maxMem,
		stats,
	)
	if !sinkInvokedB.Load() && errors.Is(err, ErrMemoryLimitExceeded) && canSpill {
		for i, st := range shardTbls {
			if st != nil {
				releaseBytesKeyTypedGroupTable(st)
				shardTbls[i] = nil
			}
		}
		return releaseAllForSpill()
	}
	return rows, true, err
}

const maxSafeFloatPartSum = math.MaxFloat64 / 2

type fastFloatAggAccum struct {
	count  int64
	sum    float64
	absSum float64
	ext    float64
	hasNaN bool
	seen   bool
}

func fastFloatSumSafe(acc *fastFloatAggAccum, existing float64, hasExisting bool) bool {
	if acc.count == 0 {
		return true
	}
	if math.IsInf(acc.absSum, 0) || math.IsNaN(acc.absSum) || acc.absSum > maxSafeFloatPartSum {
		return false
	}
	if math.IsInf(acc.sum, 0) || math.IsNaN(acc.sum) {
		return false
	}
	if hasExisting {
		if math.IsInf(existing, 0) || math.IsNaN(existing) {
			return false
		}
		absExisting := math.Abs(existing)
		if absExisting > maxSafeFloatPartSum || absExisting+acc.absSum > maxSafeFloatPartSum {
			return false
		}
	}
	return true
}

func fastFloatAggColumnsReady(batch *collections.ProjectedColumnBatch, aggs []fastIntAggSpec) bool {
	n := batch.Rows
	hasFloat := false
	for _, a := range aggs {
		if a.colSlot < 0 {
			continue
		}
		if a.colSlot >= len(batch.Columns) {
			return false
		}
		c := &batch.Columns[a.colSlot]
		if c.Kind == collections.ProjectedColumnFloat64 && len(c.Float64s) == n {
			hasFloat = true
			continue
		}
		return false
	}
	return hasFloat
}

func (a *fastFloatAggAccum) applyToArenaState(tbl *arenaGroupTable, st *aggState, op AggOp) error {
	if a.count == 0 {
		return nil
	}
	switch op {
	case AggCountStar, AggCount:
		st.count += a.count
	case AggSum, AggAvg:
		if !st.hasFloat() {
			if st.extraIdx >= 0 && tbl.aggExtras[st.extraIdx].sumBig != nil {
				sf, _ := new(big.Float).SetInt(tbl.aggExtras[st.extraIdx].sumBig).Float64()
				tbl.aggExtras[st.extraIdx].sumBig = nil
				st.setSumFloat(sf)
			} else {
				st.setSumFloat(float64(st.sumInt()))
			}
			st.setHasFloat()
		}
		st.setSumFloat(st.sumFloat() + a.sum)
		st.count += a.count
	case AggMin:
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		v := Float64Value(a.ext)
		if !st.hasVal() {
			extra.val = v
			st.setHasVal()
		} else if cmp, ok := CompareValues(v, extra.val, tbl.semantics); ok && cmp < 0 {
			extra.val = v
		}
		st.count += a.count
	case AggMax:
		extra, err := tbl.ensureAggExtra(st)
		if err != nil {
			return err
		}
		v := Float64Value(a.ext)
		if !st.hasVal() {
			extra.val = v
			st.setHasVal()
		} else if cmp, ok := CompareValues(v, extra.val, tbl.semantics); ok && cmp > 0 {
			extra.val = v
		}
		st.count += a.count
	}
	return nil
}

func updateFastFloatAggsRow(batch *collections.ProjectedColumnBatch, aggs []fastIntAggSpec, dst []fastFloatAggAccum, r int, sem NullSemantics) {
	for ai, a := range aggs {
		acc := &dst[ai]
		if a.op == AggCountStar {
			acc.count++
			continue
		}
		col := &batch.Columns[a.colSlot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			continue
		}
		v := col.Float64s[r]
		switch a.op {
		case AggCount:
			acc.count++
		case AggSum, AggAvg:
			if v == v || sem == NullSemanticsMongo {
				acc.sum += v
				acc.absSum += math.Abs(v)
				acc.count++
			}
		case AggMin:
			if acc.count == 0 {
				acc.ext = v
				acc.hasNaN = v != v
			} else if !acc.hasNaN && v == v {
				if v < acc.ext {
					acc.ext = v
				}
			} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
				acc.ext = v
				acc.hasNaN = v != v
			}
			acc.count++
		case AggMax:
			if acc.count == 0 {
				acc.ext = v
				acc.hasNaN = v != v
			} else if !acc.hasNaN && v == v {
				if v > acc.ext {
					acc.ext = v
				}
			} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
				acc.ext = v
				acc.hasNaN = v != v
			}
			acc.count++
		}
	}
}

func accumulateDictKeyFloatPart(
	batch *collections.ProjectedColumnBatch,
	keySlot int,
	aggs []fastIntAggSpec,
	filtered bool,
	matched []int,
	tbl *arenaGroupTable,
	scratch *ExecutorScratch,
) (bool, error) {
	if !fastFloatAggColumnsReady(batch, aggs) {
		return false, nil
	}
	keyCol := &batch.Columns[keySlot]
	if filtered && len(matched) == 0 {
		return true, nil
	}
	dictLen := dictColumnLen(keyCol)
	numAggs := len(aggs)
	if dictLen == 0 || numAggs == 0 {
		return false, nil
	}
	if tbl.maxMemBytes > 0 && int64(dictLen)*(int64(numAggs)*32+1) > tbl.maxMemBytes/2 {
		return false, nil
	}
	codes := keyCol.DictCodes
	keyNullable := keyCol.Valid != nil || keyCol.Missing != nil
	sem := tbl.semantics

	if numAggs == 1 && !keyNullable && batch.Visible == nil {
		a0 := aggs[0]
		col := &batch.Columns[a0.colSlot]
		if col.Valid == nil && col.Missing == nil {
			vals := col.Float64s
			uDict := uint32(dictLen)
			partAggs := make([]fastFloatAggAccum, dictLen)
			switch a0.op {
			case AggCount:
				if filtered {
					for _, r := range matched {
						if c := uint32(codes[r]); c < uDict {
							partAggs[c].count++
							partAggs[c].seen = true
						}
					}
				} else {
					for _, c := range codes {
						if uc := uint32(c); uc < uDict {
							partAggs[uc].count++
							partAggs[uc].seen = true
						}
					}
				}
			case AggSum, AggAvg:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						acc.seen = true
						v := vals[r]
						if v == v || sem == NullSemanticsMongo {
							acc.sum += v
							acc.absSum += math.Abs(v)
							acc.count++
						}
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						acc.seen = true
						v := vals[r]
						if v == v || sem == NullSemanticsMongo {
							acc.sum += v
							acc.absSum += math.Abs(v)
							acc.count++
						}
					}
				}
			case AggMax:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v > acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v > acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				}
			case AggMin:
				if filtered {
					for _, r := range matched {
						c := uint32(codes[r])
						if c >= uDict {
							continue
						}
						acc := &partAggs[c]
						v := vals[r]
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v < acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				} else {
					for r, c := range codes {
						uc := uint32(c)
						if uc >= uDict {
							continue
						}
						acc := &partAggs[uc]
						v := vals[r]
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v < acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				}
			}
			if a0.op == AggSum || a0.op == AggAvg {
				hasExisting := len(tbl.entries) > 0
				for ci := range partAggs {
					if partAggs[ci].count == 0 {
						continue
					}
					var existing float64
					var found bool
					if hasExisting {
						scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
						if idx := tbl.findGroup(scratch.GroupKeys); idx >= 0 {
							existing = tbl.currentSumFloat(&tbl.aggs[idx])
							found = true
						}
					}
					if !fastFloatSumSafe(&partAggs[ci], existing, found) {
						return false, nil
					}
				}
			}
			preHashes := keyCol.DictHashes
			hasPreHashes := len(preHashes) >= dictLen
			if hasPreHashes {
				preHashes = preHashes[:dictLen]
			}
			for ci := range partAggs {
				if !partAggs[ci].seen && partAggs[ci].count == 0 {
					continue
				}
				scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
				var entryIdx int
				var err error
				if hasPreHashes {
					entryIdx, err = tbl.findOrCreateGroupWithHash(preHashes[ci]^0x9e3779b97f4a7c15, scratch.GroupKeys)
				} else {
					entryIdx, err = tbl.findOrCreateGroup(scratch.GroupKeys)
				}
				if err != nil {
					return true, err
				}
				if err := partAggs[ci].applyToArenaState(tbl, &tbl.aggs[entryIdx], a0.op); err != nil {
					return true, err
				}
			}
			return true, nil
		}
	}

	active := make([]uint8, dictLen)
	partAggs := make([]fastFloatAggAccum, dictLen*numAggs)
	var hasNullKey bool
	var nullAggs []fastFloatAggAccum

	// Dense zero-closure hot path when group key, visibility, and all agg columns are non-null.
	allDenseCols := !keyNullable && batch.Visible == nil
	if allDenseCols {
		for _, a := range aggs {
			if a.colSlot >= 0 {
				col := &batch.Columns[a.colSlot]
				if col.Valid != nil || col.Missing != nil {
					allDenseCols = false
					break
				}
			}
		}
	}

	if allDenseCols {
		uDict := uint32(dictLen)
		if !filtered {
			for r, c := range codes {
				uc := uint32(c)
				if uc >= uDict {
					continue
				}
				active[uc] = 1
				dst := partAggs[int(uc)*numAggs:]
				for ai, a := range aggs {
					acc := &dst[ai]
					if a.op == AggCountStar {
						acc.count++
						acc.seen = true
						continue
					}
					v := batch.Columns[a.colSlot].Float64s[r]
					acc.seen = true
					switch a.op {
					case AggCount:
						acc.count++
					case AggSum, AggAvg:
						if v == v || sem == NullSemanticsMongo {
							acc.sum += v
							acc.absSum += math.Abs(v)
							acc.count++
						}
					case AggMin:
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v < acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					case AggMax:
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v > acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				}
			}
		} else {
			for _, r := range matched {
				uc := uint32(codes[r])
				if uc >= uDict {
					continue
				}
				active[uc] = 1
				dst := partAggs[int(uc)*numAggs:]
				for ai, a := range aggs {
					acc := &dst[ai]
					if a.op == AggCountStar {
						acc.count++
						acc.seen = true
						continue
					}
					v := batch.Columns[a.colSlot].Float64s[r]
					acc.seen = true
					switch a.op {
					case AggCount:
						acc.count++
					case AggSum, AggAvg:
						if v == v || sem == NullSemanticsMongo {
							acc.sum += v
							acc.absSum += math.Abs(v)
							acc.count++
						}
					case AggMin:
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v < acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp < 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					case AggMax:
						if acc.count == 0 {
							acc.ext = v
							acc.hasNaN = v != v
						} else if !acc.hasNaN && v == v {
							if v > acc.ext {
								acc.ext = v
							}
						} else if cmp, ok := CompareValues(Float64Value(v), Float64Value(acc.ext), sem); ok && cmp > 0 {
							acc.ext = v
							acc.hasNaN = v != v
						}
						acc.count++
					}
				}
			}
		}
	} else {
		updateRow := func(r int) {
			if keyNullable && columnarRowIsNullOrMissing(keyCol, r) {
				if !hasNullKey {
					hasNullKey = true
					nullAggs = make([]fastFloatAggAccum, numAggs)
				}
				updateFastFloatAggsRow(batch, aggs, nullAggs, r, sem)
				return
			}
			c := codes[r]
			if c < 0 || int(c) >= dictLen {
				return
			}
			ci := int(c)
			active[ci] = 1
			base := ci * numAggs
			updateFastFloatAggsRow(batch, aggs, partAggs[base:base+numAggs], r, sem)
		}

		if filtered {
			for _, r := range matched {
				updateRow(r)
			}
		} else {
			vis := batch.Visible
			for r := 0; r < batch.Rows; r++ {
				if vis != nil && !vis[r] {
					continue
				}
				updateRow(r)
			}
		}
	}

	hasSumAgg := false
	for _, a := range aggs {
		if a.op == AggSum || a.op == AggAvg {
			hasSumAgg = true
			break
		}
	}
	if hasSumAgg {
		hasExisting := len(tbl.entries) > 0
		for ci := 0; ci < dictLen; ci++ {
			if active[ci] == 0 {
				continue
			}
			existingIdx := -1
			if hasExisting {
				scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
				existingIdx = tbl.findGroup(scratch.GroupKeys)
			}
			base := ci * numAggs
			for ai, a := range aggs {
				if a.op != AggSum && a.op != AggAvg {
					continue
				}
				var existing float64
				if existingIdx >= 0 {
					existing = tbl.currentSumFloat(&tbl.aggs[existingIdx*numAggs+ai])
				}
				if !fastFloatSumSafe(&partAggs[base+ai], existing, existingIdx >= 0) {
					return false, nil
				}
			}
		}
		if hasNullKey {
			existingIdx := -1
			if hasExisting {
				scratch.GroupKeys[0] = NullValue()
				existingIdx = tbl.findGroup(scratch.GroupKeys)
			}
			for ai, a := range aggs {
				if a.op != AggSum && a.op != AggAvg {
					continue
				}
				var existing float64
				if existingIdx >= 0 {
					existing = tbl.currentSumFloat(&tbl.aggs[existingIdx*numAggs+ai])
				}
				if !fastFloatSumSafe(&nullAggs[ai], existing, existingIdx >= 0) {
					return false, nil
				}
			}
		}
	}

	preHashes := keyCol.DictHashes
	hasPreHashes := len(preHashes) >= dictLen
	if hasPreHashes {
		preHashes = preHashes[:dictLen]
	}
	for ci := 0; ci < dictLen; ci++ {
		if active[ci] == 0 {
			continue
		}
		scratch.GroupKeys[0] = StringBytesValue(dictColumnBytesAt(keyCol, ci))
		var entryIdx int
		var err error
		if hasPreHashes {
			entryIdx, err = tbl.findOrCreateGroupWithHash(preHashes[ci]^0x9e3779b97f4a7c15, scratch.GroupKeys)
		} else {
			entryIdx, err = tbl.findOrCreateGroup(scratch.GroupKeys)
		}
		if err != nil {
			return true, err
		}
		base := ci * numAggs
		dstBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := partAggs[base+ai].applyToArenaState(tbl, &tbl.aggs[dstBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	if hasNullKey {
		scratch.GroupKeys[0] = NullValue()
		entryIdx, err := tbl.findOrCreateGroup(scratch.GroupKeys)
		if err != nil {
			return true, err
		}
		dstBase := entryIdx * numAggs
		for ai, a := range aggs {
			if err := nullAggs[ai].applyToArenaState(tbl, &tbl.aggs[dstBase+ai], a.op); err != nil {
				return true, err
			}
		}
	}
	return true, nil
}
