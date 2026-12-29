package query

import (
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"sort"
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

var (
	// errCensusOverflow is a nonfatal sentinel returned by consumeChunk* to stop
	// ForEachChunk immediately when a partition's census table exceeds its budget.
	errCensusOverflow = errors.New("query: radix topk census table overflow")

	// errCensusMemExceeded is an internal sentinel returned when census metadata
	// or verification allocations cannot fit in the query memory budget and must
	// cleanly fall back to legacy parallel partition aggregation.
	errCensusMemExceeded = errors.New("query: radix topk census memory budget exceeded")
)

// Test/benchmark kill-switch and observability counters (unexported).
var (
	radixTopKCensusForceDisable         atomic.Bool
	radixTopKCensusLastRuns             atomic.Int64
	radixTopKCensusLastMemFallbacks     atomic.Int64
	radixTopKCensusLastParallelFallback atomic.Int64
)

// radixFlatK64Slot is a 16-byte direct-addressed hash slot for Phase-2a
// pure-integer key census. count == 0 marks an empty slot.
type radixFlatK64Slot struct {
	key   uint64
	count uint64
}

type radixPartCensusTable struct {
	slots        []radixFlatK64Slot
	mask         uint64
	growAt       int
	count        int
	overflow     bool
	wordsScratch []uint64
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
	if cap(t.wordsScratch) > 1<<18 {
		t.wordsScratch = nil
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
		if int64(cap(t.slots))*16 > budget {
			t.slots = nil
		}
		if int64(cap(t.wordsScratch))*8 > budget/4 {
			t.wordsScratch = nil
		}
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
	if t.overflow {
		return errCensusOverflow
	}
	if len(chunk) == 0 {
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
				return errCensusOverflow
			}
		}
	}
	return nil
}

func (t *radixPartCensusTable) consumeChunkI64Str(ctx context.Context, chunk []byte, preFlag byte, allowDictRef bool, budget int64) error {
	if t.overflow {
		return errCensusOverflow
	}
	if len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	rowIter := 0
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF // 56-bit hash + 2-bit key nullMask
	for pos < n {
		if allowDictRef && t.count+8 < t.growAt {
			// Fast 8-lane unrolled loop over contiguous 24B raw dictRef records.
			for pos+8*24 <= n && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				var hdrs [8]uint64
				okBatch := true
				for k := 0; k < 8; k++ {
					h := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+k*24))))[:])
					hf := uint8(h >> 56)
					if hf&radixDictRefFlag == 0 || (preFlag != 0 && hf&preFlag != 0) {
						okBatch = false
						break
					}
					hdrs[k] = h
				}
				if !okBatch {
					break
				}
				rowIter += 8
				mask := t.mask
				slots := t.slots
				count := t.count
				for k := 0; k < 8; k++ {
					key := hdrs[k] & keyMaskBits
					s := key & mask
					for {
						c := slots[s].count
						if c == 0 {
							slots[s].key = key
							slots[s].count = 1
							count++
							break
						}
						if slots[s].key == key {
							slots[s].count = c + 1
							break
						}
						s = (s + 1) & mask
					}
				}
				t.count = count
				pos += 8 * 24
			}
			// Fast 8-lane unrolled loop over contiguous 32B preAgg dictRef records.
			for preFlag != 0 && pos+8*32 <= n && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				var hdrs [8]uint64
				var cnts [8]int64
				okBatch := true
				for k := 0; k < 8; k++ {
					rec := (*[32]byte)(unsafe.Add(chunkBase, uintptr(pos+k*32)))
					h := binary.LittleEndian.Uint64(rec[0:8])
					hf := uint8(h >> 56)
					if hf&(radixDictRefFlag|preFlag) != (radixDictRefFlag | preFlag) {
						okBatch = false
						break
					}
					hdrs[k] = h
					cnts[k] = int64(binary.LittleEndian.Uint64(rec[16:24]))
				}
				if !okBatch {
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
					key := hdrs[k] & keyMaskBits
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
				pos += 8 * 32
			}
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
		hf := uint8(hdr >> 56)
		isPre := preFlag != 0 && hf&preFlag != 0
		var rowCnt int64 = 1
		if allowDictRef && hf&radixDictRefFlag != 0 {
			if isPre {
				_ = chunk[pos+31]
				rec := (*[32]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				rowCnt = int64(binary.LittleEndian.Uint64(rec[16:24]))
				pos += 32
			} else {
				_ = chunk[pos+23]
				pos += 24
			}
		} else if isPre {
			_ = chunk[pos+27]
			rec := (*[28]byte)(unsafe.Add(chunkBase, uintptr(pos)))
			rowCnt = int64(binary.LittleEndian.Uint64(rec[16:24]))
			strLen := int(binary.LittleEndian.Uint32(rec[24:28]))
			pos += 28 + strLen
		} else {
			_ = chunk[pos+19]
			rec := (*[20]byte)(unsafe.Add(chunkBase, uintptr(pos)))
			strLen := int(binary.LittleEndian.Uint32(rec[16:20]))
			pos += 20 + strLen
		}
		if rowCnt > 0 {
			if !t.add(hdr&keyMaskBits, uint64(rowCnt), budget) {
				return errCensusOverflow
			}
		}
	}
	return nil
}

func (t *radixPartCensusTable) consumeChunkI64I64Str(ctx context.Context, chunk []byte, preFlag byte, allowDictRef bool, budget int64) error {
	if t.overflow {
		return errCensusOverflow
	}
	if len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	rowIter := 0
	const keyMaskBits uint64 = 0x07FFFFFFFFFFFFFF // 56-bit hash + 3-bit key nullMask
	for pos < n {
		if allowDictRef && t.count+8 < t.growAt {
			// Fast 8-lane unrolled loop over contiguous 32B raw dictRef records (Q18!).
			for pos+8*32 <= n && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				var hdrs [8]uint64
				okBatch := true
				for k := 0; k < 8; k++ {
					h := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+k*32))))[:])
					hf := uint8(h >> 56)
					if hf&radixDictRefFlag == 0 || (preFlag != 0 && hf&preFlag != 0) {
						okBatch = false
						break
					}
					hdrs[k] = h
				}
				if !okBatch {
					break
				}
				rowIter += 8
				mask := t.mask
				slots := t.slots
				count := t.count
				for k := 0; k < 8; k++ {
					key := hdrs[k] & keyMaskBits
					s := key & mask
					for {
						c := slots[s].count
						if c == 0 {
							slots[s].key = key
							slots[s].count = 1
							count++
							break
						}
						if slots[s].key == key {
							slots[s].count = c + 1
							break
						}
						s = (s + 1) & mask
					}
				}
				t.count = count
				pos += 8 * 32
			}
			// Fast 8-lane unrolled loop over contiguous 40B preAgg dictRef records.
			for preFlag != 0 && pos+8*40 <= n && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				var hdrs [8]uint64
				var cnts [8]int64
				okBatch := true
				for k := 0; k < 8; k++ {
					rec := (*[40]byte)(unsafe.Add(chunkBase, uintptr(pos+k*40)))
					h := binary.LittleEndian.Uint64(rec[0:8])
					hf := uint8(h >> 56)
					if hf&(radixDictRefFlag|preFlag) != (radixDictRefFlag | preFlag) {
						okBatch = false
						break
					}
					hdrs[k] = h
					cnts[k] = int64(binary.LittleEndian.Uint64(rec[24:32]))
				}
				if !okBatch {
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
					key := hdrs[k] & keyMaskBits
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
				pos += 8 * 40
			}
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
		hf := uint8(hdr >> 56)
		isPre := preFlag != 0 && hf&preFlag != 0
		var rowCnt int64 = 1
		if allowDictRef && hf&radixDictRefFlag != 0 {
			if isPre {
				_ = chunk[pos+39]
				rec := (*[40]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				rowCnt = int64(binary.LittleEndian.Uint64(rec[24:32]))
				pos += 40
			} else {
				_ = chunk[pos+31]
				pos += 32
			}
		} else if isPre {
			_ = chunk[pos+35]
			rec := (*[36]byte)(unsafe.Add(chunkBase, uintptr(pos)))
			rowCnt = int64(binary.LittleEndian.Uint64(rec[24:32]))
			strLen := int(binary.LittleEndian.Uint32(rec[32:36]))
			pos += 36 + strLen
		} else {
			_ = chunk[pos+27]
			rec := (*[28]byte)(unsafe.Add(chunkBase, uintptr(pos)))
			strLen := int(binary.LittleEndian.Uint32(rec[24:28]))
			pos += 28 + strLen
		}
		if rowCnt > 0 {
			if !t.add(hdr&keyMaskBits, uint64(rowCnt), budget) {
				return errCensusOverflow
			}
		}
	}
	return nil
}

func (t *radixPartCensusTable) consumeChunkInt64Pair(
	ctx context.Context,
	chunk []byte,
	fixedW int,
	preFlag byte,
	preFixedW int,
	allowPackedI32 bool,
	budget int64,
) error {
	if t.overflow {
		return errCensusOverflow
	}
	if len(chunk) == 0 {
		return nil
	}
	words := chunkAsUint64Words(chunk, &t.wordsScratch)
	wn := len(words)
	wi := 0
	rowIter := 0
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF // 56-bit hash + 2-bit key nullMask
	for wi < wn {
		if fixedW == 5 && t.count+8 < t.growAt {
			// Fast 8-lane unrolled loop over contiguous 5-word (40B) non-null Int64Pair records (Q32/Q30/Q31!).
			for wi+8*5 <= wn && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				h0 := words[wi]
				h1 := words[wi+5]
				h2 := words[wi+10]
				h3 := words[wi+15]
				h4 := words[wi+20]
				h5 := words[wi+25]
				h6 := words[wi+30]
				h7 := words[wi+35]
				if (h0|h1|h2|h3|h4|h5|h6|h7)>>56 != 0 {
					break
				}
				rowIter += 8
				mask := t.mask
				slots := t.slots
				count := t.count
				hdrs := [8]uint64{h0, h1, h2, h3, h4, h5, h6, h7}
				for k := 0; k < 8; k++ {
					key := hdrs[k]
					s := key & mask
					for {
						c := slots[s].count
						if c == 0 {
							slots[s].key = key
							slots[s].count = 1
							count++
							break
						}
						if slots[s].key == key {
							slots[s].count = c + 1
							break
						}
						s = (s + 1) & mask
					}
				}
				t.count = count
				wi += 8 * 5
			}
		}
		if allowPackedI32 && t.count+8 < t.growAt {
			// Fast 8-lane unrolled loop over contiguous 4-word (32B) packed int32 records (Q32/Q30/Q31!).
			for wi+8*4 <= wn && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				h0 := words[wi]
				h1 := words[wi+4]
				h2 := words[wi+8]
				h3 := words[wi+12]
				h4 := words[wi+16]
				h5 := words[wi+20]
				h6 := words[wi+24]
				h7 := words[wi+28]
				const wantHi = uint64(radixPackedI32PairFlag) << 56
				if ((h0^wantHi)|(h1^wantHi)|(h2^wantHi)|(h3^wantHi)|(h4^wantHi)|(h5^wantHi)|(h6^wantHi)|(h7^wantHi))>>56 != 0 {
					break
				}
				rowIter += 8
				mask := t.mask
				slots := t.slots
				count := t.count
				hdrs := [8]uint64{h0, h1, h2, h3, h4, h5, h6, h7}
				for k := 0; k < 8; k++ {
					key := hdrs[k] & radixHashPayloadMask
					s := key & mask
					for {
						c := slots[s].count
						if c == 0 {
							slots[s].key = key
							slots[s].count = 1
							count++
							break
						}
						if slots[s].key == key {
							slots[s].count = c + 1
							break
						}
						s = (s + 1) & mask
					}
				}
				t.count = count
				wi += 8 * 4
			}
		}
		if wi >= wn {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		rowIter++
		hdr := words[wi]
		hf := uint8(hdr >> 56)
		var rowCnt int64 = 1
		if allowPackedI32 && hf == radixPackedI32PairFlag {
			_ = words[wi+3]
			wi += 4
			if !t.add(hdr&radixHashPayloadMask, 1, budget) {
				return errCensusOverflow
			}
			continue
		}
		if preFlag != 0 && hf&preFlag != 0 {
			_ = words[wi+preFixedW-1]
			rowCnt = int64(words[wi+3])
			wi += preFixedW
		} else {
			_ = words[wi+fixedW-1]
			wi += fixedW
		}
		if rowCnt > 0 {
			if !t.add(hdr&keyMaskBits, uint64(rowCnt), budget) {
				return errCensusOverflow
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
	// Always prefer concrete non-sentinel candidates over partition sentinels
	// at equal upper bounds so single-ORDER-BY unique streams (e.g. Q32 where
	// max count == 1) verify K candidates directly instead of running a full
	// partition hash-table aggregation on partition 0.
	if h[i].isSentinel != h[j].isSentinel {
		return !h[i].isSentinel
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
// exact Phase-2a/2b certified 8-byte key-census Top-K path across supported
// radix shapes:
//   - dictPreAggStr (ClickBench Q33/Q34)
//   - Int64String COUNT(*) (ClickBench Q14/Q16)
//   - Int64Int64String COUNT(*) (ClickBench Q18)
//   - Int64Pair COUNT(*) or COUNT(*) + 2×int SUM/AVG (ClickBench Q30/Q31/Q32)
func (cp *CompiledPlan) canUseDictPreAggTopKCensus(plan *radixGroupByPlan, mode radixOutputMode, keep int) bool {
	if radixTopKCensusForceDisable.Load() {
		return false
	}
	if h := radixTestHooks.Load(); h != nil && h.forceL2SubParts > 0 {
		return false
	}
	if plan == nil || mode != radixOutTopK || keep <= 0 || keep > radixTopKCensusMaxKeep {
		return false
	}
	if cp.havingExpr != nil || len(cp.orderBy) == 0 || plan.hasDerivedKeys || plan.hasDateTruncKey {
		return false
	}
	if len(plan.aggs) == 0 || plan.aggs[0].op != AggCountStar {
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
	switch {
	case plan.dictPreAggStr && len(plan.origKeyRole) == 1:
		return true
	case plan.shape == radixShapeInt64String && plan.packHashMask && plan.keyOffset == 8 && plan.countStarOnly && len(plan.origKeyRole) == 2:
		return true
	case plan.shape == radixShapeInt64Int64String && plan.packHashMask && plan.keyOffset == 8 && plan.countStarOnly && len(plan.origKeyRole) == 3:
		return true
	case plan.shape == radixShapeInt64Pair && plan.packHashMask && plan.keyOffset == 8 && len(plan.origKeyRole) == 2 &&
		(plan.countStarOnly || plan.supportsPackedI32Pair()):
		return true
	default:
		return false
	}
}

type radixCensusExactKey struct {
	isNull bool
	s      string
}

type radixCensusExactI64StrKey struct {
	k0       int64
	nullMask uint8
	s        string
}

type radixCensusExactI64I64StrKey struct {
	k0       int64
	k1       int64
	nullMask uint8
	s        string
}

type radixCensusExactI64PairKey struct {
	k0       int64
	k1       int64
	nullMask uint8
}

func placeRadixCensusKeys(row []Value, roles []uint8, k0Val, k1Val, strVal Value) {
	for i, role := range roles {
		switch role {
		case radixKeyRoleInt0:
			row[i] = k0Val
		case radixKeyRoleInt1:
			row[i] = k1Val
		default:
			row[i] = strVal
		}
	}
}

func finalizeRadixCensusAggState(spec radixAggSpec, st radixAggState, sem NullSemantics, exactSumStr bool) Value {
	switch spec.op {
	case AggCountStar, AggCount:
		return Int64Value(st.count)
	case AggSum:
		if st.count == 0 {
			if sem == NullSemanticsMongo {
				return Int64Value(0)
			}
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)))
		}
		if st.hi == st.i64>>63 {
			return Int64Value(st.i64)
		}
		sb := int128ToBigInt(uint64(st.i64), st.hi)
		if sb.IsInt64() {
			return Int64Value(sb.Int64())
		}
		if sem != NullSemanticsMongo && sb.IsUint64() {
			return Uint64Value(sb.Uint64())
		}
		if exactSumStr {
			return StringValue(sb.String())
		}
		f, _ := new(big.Float).SetInt(sb).Float64()
		return Float64Value(f)
	case AggAvg:
		if st.count == 0 {
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)) / float64(st.count))
		}
		var sumF float64
		if st.hi == st.i64>>63 {
			sumF = float64(st.i64)
		} else {
			sumF, _ = new(big.Float).SetInt(int128ToBigInt(uint64(st.i64), st.hi)).Float64()
		}
		return Float64Value(sumF / float64(st.count))
	case AggMin, AggMax:
		if st.count == 0 {
			return NullValue()
		}
		if spec.isFloat {
			return Float64Value(math.Float64frombits(uint64(st.i64)))
		}
		return Int64Value(st.i64)
	default:
		return NullValue()
	}
}

func mergeRadixCensusAggSlices(dsts, src []radixAggState, specs []radixAggSpec, sem NullSemantics) {
	for ai, spec := range specs {
		s := src[ai]
		if s.count == 0 {
			continue
		}
		d := &dsts[ai]
		switch spec.op {
		case AggCountStar, AggCount:
			d.count += s.count
		case AggSum, AggAvg:
			if !spec.isFloat {
				lo := uint64(d.i64) + uint64(s.i64)
				var carry int64
				if lo < uint64(d.i64) {
					carry = 1
				}
				d.i64 = int64(lo)
				d.hi += s.hi + carry
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
					d.count = s.count
				} else {
					cur := math.Float64frombits(uint64(d.i64))
					add := math.Float64frombits(uint64(s.i64))
					d.i64 = int64(math.Float64bits(cur + add))
					d.count += s.count
				}
			}
		case AggMin:
			if !spec.isFloat {
				if d.count == 0 || s.i64 < d.i64 {
					d.i64 = s.i64
				}
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
				} else if cmp, ok := CompareValues(Float64Value(math.Float64frombits(uint64(s.i64))), Float64Value(math.Float64frombits(uint64(d.i64))), sem); ok && cmp < 0 {
					d.i64 = s.i64
				}
				d.count += s.count
			}
		case AggMax:
			if !spec.isFloat {
				if d.count == 0 || s.i64 > d.i64 {
					d.i64 = s.i64
				}
				d.count += s.count
			} else {
				if d.count == 0 {
					d.i64 = s.i64
				} else if cmp, ok := CompareValues(Float64Value(math.Float64frombits(uint64(s.i64))), Float64Value(math.Float64frombits(uint64(d.i64))), sem); ok && cmp > 0 {
					d.i64 = s.i64
				}
				d.count += s.count
			}
		}
	}
}

type radixCensusMemTracker struct {
	collector     *radixPhase2Collector
	store         *radixSpillStore
	pinnedDictMem int64
	reserved      atomic.Int64
	topKMem       atomic.Int64
}

func (m *radixCensusMemTracker) tryReserve(delta int64) bool {
	if m == nil || delta <= 0 {
		return true
	}
	if m.collector.maxMem > 0 {
		for {
			prevHT := m.collector.activeHTMem.Load()
			nextHT := prevHT + delta
			cur := m.store.LiveMemBytes() + nextHT + m.topKMem.Load()
			if cur > m.collector.maxMem {
				return false
			}
			if m.collector.activeHTMem.CompareAndSwap(prevHT, nextHT) {
				break
			}
		}
	} else {
		m.collector.activeHTMem.Add(delta)
	}
	m.reserved.Add(delta)
	m.collector.observePeakMem(m.store.LiveMemBytes() + m.pinnedDictMem)
	return true
}

func (m *radixCensusMemTracker) release(delta int64) {
	if m == nil || delta <= 0 {
		return
	}
	m.reserved.Add(-delta)
	m.collector.activeHTMem.Add(-delta)
}

func (m *radixCensusMemTracker) releaseAll() {
	if m == nil {
		return
	}
	if rem := m.reserved.Swap(0); rem != 0 {
		m.collector.activeHTMem.Add(-rem)
	}
}

func (cp *CompiledPlan) orderByCoversAllGroupKeys(plan *radixGroupByPlan) bool {
	numKeys := len(plan.origKeyRole)
	if numKeys == 0 {
		return true
	}
	if numKeys > 64 {
		return false
	}
	var seen uint64
	for _, ob := range cp.orderBy {
		e := ob.expr
		if e != nil && e.kind == ExprFieldRef && len(e.subPath) == 0 && e.slotIdx >= 0 && e.slotIdx < numKeys {
			seen |= 1 << uint(e.slotIdx)
		}
	}
	return seen == (uint64(1)<<uint(numKeys))-1
}

func (cp *CompiledPlan) compareOrderKeys(aKeys, bKeys []Value) int {
	for oi, ob := range cp.orderBy {
		cmp := CompareForSort(aKeys[oi], bKeys[oi], cp.opts.NullSemantics, ob.desc, ob.nullsLast)
		if cmp != 0 {
			return cmp
		}
	}
	return 0
}

func (cp *CompiledPlan) maxTiedOrderKeyCount(items []radixTopKItem, singleOrderBy bool, mem *radixCensusMemTracker) (int64, bool) {
	n := len(items)
	if n <= 1 {
		return 0, true
	}
	if singleOrderBy {
		var stack [16]int64
		var cnts []int64
		if n <= len(stack) {
			cnts = stack[:n]
		} else {
			scratchBytes := int64(n) * 8
			if !mem.tryReserve(scratchBytes) {
				return 0, false
			}
			defer mem.release(scratchBytes)
			cnts = make([]int64, n)
		}
		for i := range items {
			cnts[i] = items[i].orderKeys[0].I64
		}
		sort.Slice(cnts, func(i, j int) bool { return cnts[i] > cnts[j] })
		for i := 1; i < n; i++ {
			if cnts[i] == cnts[i-1] {
				return cnts[i], true
			}
		}
		return 0, true
	}
	var stackIdx [16]int
	var idx []int
	if n <= len(stackIdx) {
		idx = stackIdx[:n]
	} else {
		scratchBytes := int64(n) * 8
		if !mem.tryReserve(scratchBytes) {
			return 0, false
		}
		defer mem.release(scratchBytes)
		idx = make([]int, n)
	}
	for i := range idx {
		idx[i] = i
	}
	sort.Slice(idx, func(i, j int) bool {
		return cp.compareOrderKeys(items[idx[i]].orderKeys, items[idx[j]].orderKeys) < 0
	})
	var maxTied int64
	for i := 1; i < n; i++ {
		if cp.compareOrderKeys(items[idx[i-1]].orderKeys, items[idx[i]].orderKeys) == 0 {
			if c := items[idx[i]].orderKeys[0].I64; c > maxTied {
				maxTied = c
			}
		}
	}
	return maxTied, true
}

func (cp *CompiledPlan) verifyCensusKeysInPartition(
	ctx context.Context,
	store *radixSpillStore,
	dictRefs []radixDictRef,
	partIdx int,
	wantKeys []uint64,
	chunkScratch *[]byte,
	scratch *ExecutorScratch,
	mem *radixCensusMemTracker,
) ([]radixTopKItem, int64, error) {
	if len(wantKeys) == 0 {
		return nil, 0, nil
	}
	var localReserved int64
	reserve := func(delta int64) error {
		if mem == nil || delta <= 0 {
			return nil
		}
		if !mem.tryReserve(delta) {
			return errCensusMemExceeded
		}
		localReserved += delta
		return nil
	}
	defer func() {
		if localReserved > 0 {
			mem.release(localReserved)
		}
	}()
	if err := reserve(int64(len(wantKeys)) * 56); err != nil {
		return nil, 0, err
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
				k := radixCensusExactKey{s: string(raw)}
				if cur, exists := exact[k]; exists {
					exact[k] = cur + rowCnt
				} else {
					if err := reserve(int64(len(k.s)) + 64); err != nil {
						return err
					}
					exact[k] = rowCnt
				}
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
				var k radixCensusExactKey
				if hdrFlags&1 != 0 {
					k = radixCensusExactKey{isNull: true}
				} else {
					k = radixCensusExactKey{s: string(chunk[sStart:sEnd])}
				}
				if cur, exists := exact[k]; exists {
					exact[k] = cur + rowCnt
				} else {
					if err := reserve(int64(len(k.s)) + 64); err != nil {
						return err
					}
					exact[k] = rowCnt
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if err := reserve(int64(len(exact)) * int64(unsafe.Sizeof(radixCensusExactKey{}))); err != nil {
		return nil, 0, err
	}
	keys := make([]radixCensusExactKey, 0, len(exact))
	for k := range exact {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].isNull != keys[j].isNull {
			return !keys[i].isNull
		}
		return keys[i].s < keys[j].s
	})

	itemsBaseMem := int64(len(keys)) * int64(unsafe.Sizeof(radixTopKItem{}))
	if err := reserve(itemsBaseMem); err != nil {
		return nil, 0, err
	}
	itemsMem := itemsBaseMem

	partSeq := int64(partIdx) << uint(4*radixMaxRecursiveDepth)
	emptyMeta := RowMeta{}
	items := make([]radixTopKItem, 0, len(keys))
	for entryIdx, k := range keys {
		cnt := exact[k]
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
				return nil, 0, evalErr
			}
			orderKeys[oi] = v
		}
		memBytes := tupleOwnedBytes(row) + tupleOwnedBytes(orderKeys)
		if err := reserve(memBytes); err != nil {
			return nil, 0, err
		}
		itemsMem += memBytes
		items = append(items, radixTopKItem{
			orderKeys: orderKeys,
			row:       row,
			partSeq:   partSeq,
			entryIdx:  entryIdx,
			memBytes:  memBytes,
		})
	}
	if mem != nil {
		localReserved -= itemsMem
		return items, itemsMem, nil
	}
	return items, 0, nil
}

func (cp *CompiledPlan) verifyCensusKeysInPartitionI64Str(
	ctx context.Context,
	plan *radixGroupByPlan,
	store *radixSpillStore,
	dictRefs []radixDictRef,
	partIdx int,
	wantKeys []uint64,
	chunkScratch *[]byte,
	scratch *ExecutorScratch,
	mem *radixCensusMemTracker,
) ([]radixTopKItem, int64, error) {
	if len(wantKeys) == 0 {
		return nil, 0, nil
	}
	var localReserved int64
	reserve := func(delta int64) error {
		if mem == nil || delta <= 0 {
			return nil
		}
		if !mem.tryReserve(delta) {
			return errCensusMemExceeded
		}
		localReserved += delta
		return nil
	}
	defer func() {
		if localReserved > 0 {
			mem.release(localReserved)
		}
	}()
	if err := reserve(int64(len(wantKeys)) * 64); err != nil {
		return nil, 0, err
	}
	wantSet := make(map[uint64]struct{}, len(wantKeys))
	for _, k := range wantKeys {
		wantSet[k] = struct{}{}
	}
	preFlag := byte(plan.preAggBit)
	allowDictRef := plan.supportsDictRef()
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF
	exact := make(map[radixCensusExactI64StrKey]int64, len(wantKeys))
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
			hf := uint8(hdr >> 56)
			ck := hdr & keyMaskBits
			isPre := preFlag != 0 && hf&preFlag != 0
			if allowDictRef && hf&radixDictRefFlag != 0 {
				var k0 int64
				var rowCnt int64 = 1
				var refCode uint64
				if isPre {
					_ = chunk[pos+31]
					rec := (*[32]byte)(unsafe.Add(chunkBase, uintptr(pos)))
					k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
					rowCnt = int64(binary.LittleEndian.Uint64(rec[16:24]))
					refCode = binary.LittleEndian.Uint64(rec[24:32])
					pos += 32
				} else {
					_ = chunk[pos+23]
					rec := (*[24]byte)(unsafe.Add(chunkBase, uintptr(pos)))
					k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
					refCode = binary.LittleEndian.Uint64(rec[16:24])
					pos += 24
				}
				if _, ok := wantSet[ck]; !ok || rowCnt <= 0 {
					continue
				}
				km := hf & 3
				if km&1 != 0 {
					k0 = 0
				}
				var s string
				if km&2 == 0 {
					s = string(resolveRadixDictRef(dictRefs, refCode))
				}
				k := radixCensusExactI64StrKey{k0: k0, nullMask: km, s: s}
				if cur, exists := exact[k]; exists {
					exact[k] = cur + rowCnt
				} else {
					if err := reserve(int64(len(s)) + 80); err != nil {
						return err
					}
					exact[k] = rowCnt
				}
			} else if isPre {
				_ = chunk[pos+27]
				rec := (*[28]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				k0 := int64(binary.LittleEndian.Uint64(rec[8:16]))
				rowCnt := int64(binary.LittleEndian.Uint64(rec[16:24]))
				strLen := int(binary.LittleEndian.Uint32(rec[24:28]))
				sStart := pos + 28
				sEnd := sStart + strLen
				pos = sEnd
				if _, ok := wantSet[ck]; !ok || rowCnt <= 0 {
					continue
				}
				km := hf & 3
				if km&1 != 0 {
					k0 = 0
				}
				var s string
				if km&2 == 0 {
					s = string(chunk[sStart:sEnd])
				}
				k := radixCensusExactI64StrKey{k0: k0, nullMask: km, s: s}
				if cur, exists := exact[k]; exists {
					exact[k] = cur + rowCnt
				} else {
					if err := reserve(int64(len(s)) + 80); err != nil {
						return err
					}
					exact[k] = rowCnt
				}
			} else {
				_ = chunk[pos+19]
				rec := (*[20]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				k0 := int64(binary.LittleEndian.Uint64(rec[8:16]))
				strLen := int(binary.LittleEndian.Uint32(rec[16:20]))
				sStart := pos + 20
				sEnd := sStart + strLen
				pos = sEnd
				if _, ok := wantSet[ck]; !ok {
					continue
				}
				km := hf & 3
				if km&1 != 0 {
					k0 = 0
				}
				var s string
				if km&2 == 0 {
					s = string(chunk[sStart:sEnd])
				}
				k := radixCensusExactI64StrKey{k0: k0, nullMask: km, s: s}
				if cur, exists := exact[k]; exists {
					exact[k] = cur + 1
				} else {
					if err := reserve(int64(len(s)) + 80); err != nil {
						return err
					}
					exact[k] = 1
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if err := reserve(int64(len(exact)) * int64(unsafe.Sizeof(radixCensusExactI64StrKey{}))); err != nil {
		return nil, 0, err
	}
	keys := make([]radixCensusExactI64StrKey, 0, len(exact))
	for k := range exact {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].nullMask != keys[j].nullMask {
			return keys[i].nullMask < keys[j].nullMask
		}
		if keys[i].k0 != keys[j].k0 {
			return keys[i].k0 < keys[j].k0
		}
		return keys[i].s < keys[j].s
	})

	itemsBaseMem := int64(len(keys)) * int64(unsafe.Sizeof(radixTopKItem{}))
	if err := reserve(itemsBaseMem); err != nil {
		return nil, 0, err
	}
	itemsMem := itemsBaseMem

	partSeq := int64(partIdx) << uint(4*radixMaxRecursiveDepth)
	emptyMeta := RowMeta{}
	items := make([]radixTopKItem, 0, len(keys))
	for entryIdx, k := range keys {
		cnt := exact[k]
		k0Val := NullValue()
		if k.nullMask&1 == 0 {
			k0Val = Int64Value(k.k0)
		}
		strVal := NullValue()
		if k.nullMask&2 == 0 {
			strVal = StringValue(k.s)
		}
		row := make([]Value, 3)
		placeRadixCensusKeys(row, plan.origKeyRole, k0Val, NullValue(), strVal)
		row[2] = Int64Value(cnt)
		orderKeys := make([]Value, len(cp.orderBy))
		for oi, ob := range cp.orderBy {
			v, evalErr := ob.expr.Eval(row, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
			if evalErr != nil {
				return nil, 0, evalErr
			}
			orderKeys[oi] = v
		}
		memBytes := tupleOwnedBytes(row) + tupleOwnedBytes(orderKeys)
		if err := reserve(memBytes); err != nil {
			return nil, 0, err
		}
		itemsMem += memBytes
		items = append(items, radixTopKItem{
			orderKeys: orderKeys,
			row:       row,
			partSeq:   partSeq,
			entryIdx:  entryIdx,
			memBytes:  memBytes,
		})
	}
	if mem != nil {
		localReserved -= itemsMem
		return items, itemsMem, nil
	}
	return items, 0, nil
}

func (cp *CompiledPlan) verifyCensusKeysInPartitionI64I64Str(
	ctx context.Context,
	plan *radixGroupByPlan,
	store *radixSpillStore,
	dictRefs []radixDictRef,
	partIdx int,
	wantKeys []uint64,
	chunkScratch *[]byte,
	scratch *ExecutorScratch,
	mem *radixCensusMemTracker,
) ([]radixTopKItem, int64, error) {
	if len(wantKeys) == 0 {
		return nil, 0, nil
	}
	var localReserved int64
	reserve := func(delta int64) error {
		if mem == nil || delta <= 0 {
			return nil
		}
		if !mem.tryReserve(delta) {
			return errCensusMemExceeded
		}
		localReserved += delta
		return nil
	}
	defer func() {
		if localReserved > 0 {
			mem.release(localReserved)
		}
	}()
	if err := reserve(int64(len(wantKeys)) * 72); err != nil {
		return nil, 0, err
	}
	wantSet := make(map[uint64]struct{}, len(wantKeys))
	for _, k := range wantKeys {
		wantSet[k] = struct{}{}
	}
	preFlag := byte(plan.preAggBit)
	allowDictRef := plan.supportsDictRef()
	const keyMaskBits uint64 = 0x07FFFFFFFFFFFFFF
	exact := make(map[radixCensusExactI64I64StrKey]int64, len(wantKeys))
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
			hf := uint8(hdr >> 56)
			ck := hdr & keyMaskBits
			isPre := preFlag != 0 && hf&preFlag != 0
			if allowDictRef && hf&radixDictRefFlag != 0 {
				var k0, k1 int64
				var rowCnt int64 = 1
				var refCode uint64
				if isPre {
					_ = chunk[pos+39]
					rec := (*[40]byte)(unsafe.Add(chunkBase, uintptr(pos)))
					k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
					k1 = int64(binary.LittleEndian.Uint64(rec[16:24]))
					rowCnt = int64(binary.LittleEndian.Uint64(rec[24:32]))
					refCode = binary.LittleEndian.Uint64(rec[32:40])
					pos += 40
				} else {
					_ = chunk[pos+31]
					rec := (*[32]byte)(unsafe.Add(chunkBase, uintptr(pos)))
					k0 = int64(binary.LittleEndian.Uint64(rec[8:16]))
					k1 = int64(binary.LittleEndian.Uint64(rec[16:24]))
					refCode = binary.LittleEndian.Uint64(rec[24:32])
					pos += 32
				}
				if _, ok := wantSet[ck]; !ok || rowCnt <= 0 {
					continue
				}
				km := hf & 7
				if km&1 != 0 {
					k0 = 0
				}
				if km&2 != 0 {
					k1 = 0
				}
				var s string
				if km&4 == 0 {
					s = string(resolveRadixDictRef(dictRefs, refCode))
				}
				k := radixCensusExactI64I64StrKey{k0: k0, k1: k1, nullMask: km, s: s}
				if cur, exists := exact[k]; exists {
					exact[k] = cur + rowCnt
				} else {
					if err := reserve(int64(len(s)) + 96); err != nil {
						return err
					}
					exact[k] = rowCnt
				}
			} else if isPre {
				_ = chunk[pos+35]
				rec := (*[36]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				k0 := int64(binary.LittleEndian.Uint64(rec[8:16]))
				k1 := int64(binary.LittleEndian.Uint64(rec[16:24]))
				rowCnt := int64(binary.LittleEndian.Uint64(rec[24:32]))
				strLen := int(binary.LittleEndian.Uint32(rec[32:36]))
				sStart := pos + 36
				sEnd := sStart + strLen
				pos = sEnd
				if _, ok := wantSet[ck]; !ok || rowCnt <= 0 {
					continue
				}
				km := hf & 7
				if km&1 != 0 {
					k0 = 0
				}
				if km&2 != 0 {
					k1 = 0
				}
				var s string
				if km&4 == 0 {
					s = string(chunk[sStart:sEnd])
				}
				k := radixCensusExactI64I64StrKey{k0: k0, k1: k1, nullMask: km, s: s}
				if cur, exists := exact[k]; exists {
					exact[k] = cur + rowCnt
				} else {
					if err := reserve(int64(len(s)) + 96); err != nil {
						return err
					}
					exact[k] = rowCnt
				}
			} else {
				_ = chunk[pos+27]
				rec := (*[28]byte)(unsafe.Add(chunkBase, uintptr(pos)))
				k0 := int64(binary.LittleEndian.Uint64(rec[8:16]))
				k1 := int64(binary.LittleEndian.Uint64(rec[16:24]))
				strLen := int(binary.LittleEndian.Uint32(rec[24:28]))
				sStart := pos + 28
				sEnd := sStart + strLen
				pos = sEnd
				if _, ok := wantSet[ck]; !ok {
					continue
				}
				km := hf & 7
				if km&1 != 0 {
					k0 = 0
				}
				if km&2 != 0 {
					k1 = 0
				}
				var s string
				if km&4 == 0 {
					s = string(chunk[sStart:sEnd])
				}
				k := radixCensusExactI64I64StrKey{k0: k0, k1: k1, nullMask: km, s: s}
				if cur, exists := exact[k]; exists {
					exact[k] = cur + 1
				} else {
					if err := reserve(int64(len(s)) + 96); err != nil {
						return err
					}
					exact[k] = 1
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if err := reserve(int64(len(exact)) * int64(unsafe.Sizeof(radixCensusExactI64I64StrKey{}))); err != nil {
		return nil, 0, err
	}
	keys := make([]radixCensusExactI64I64StrKey, 0, len(exact))
	for k := range exact {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].nullMask != keys[j].nullMask {
			return keys[i].nullMask < keys[j].nullMask
		}
		if keys[i].k0 != keys[j].k0 {
			return keys[i].k0 < keys[j].k0
		}
		if keys[i].k1 != keys[j].k1 {
			return keys[i].k1 < keys[j].k1
		}
		return keys[i].s < keys[j].s
	})

	itemsBaseMem := int64(len(keys)) * int64(unsafe.Sizeof(radixTopKItem{}))
	if err := reserve(itemsBaseMem); err != nil {
		return nil, 0, err
	}
	itemsMem := itemsBaseMem

	partSeq := int64(partIdx) << uint(4*radixMaxRecursiveDepth)
	emptyMeta := RowMeta{}
	items := make([]radixTopKItem, 0, len(keys))
	for entryIdx, k := range keys {
		cnt := exact[k]
		k0Val := NullValue()
		if k.nullMask&1 == 0 {
			k0Val = Int64Value(k.k0)
		}
		k1Val := NullValue()
		if k.nullMask&2 == 0 {
			k1Val = Int64Value(k.k1)
		}
		strVal := NullValue()
		if k.nullMask&4 == 0 {
			strVal = StringValue(k.s)
		}
		row := make([]Value, 4)
		placeRadixCensusKeys(row, plan.origKeyRole, k0Val, k1Val, strVal)
		row[3] = Int64Value(cnt)
		orderKeys := make([]Value, len(cp.orderBy))
		for oi, ob := range cp.orderBy {
			v, evalErr := ob.expr.Eval(row, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
			if evalErr != nil {
				return nil, 0, evalErr
			}
			orderKeys[oi] = v
		}
		memBytes := tupleOwnedBytes(row) + tupleOwnedBytes(orderKeys)
		if err := reserve(memBytes); err != nil {
			return nil, 0, err
		}
		itemsMem += memBytes
		items = append(items, radixTopKItem{
			orderKeys: orderKeys,
			row:       row,
			partSeq:   partSeq,
			entryIdx:  entryIdx,
			memBytes:  memBytes,
		})
	}
	if mem != nil {
		localReserved -= itemsMem
		return items, itemsMem, nil
	}
	return items, 0, nil
}

func (cp *CompiledPlan) verifyCensusKeysInPartitionInt64Pair(
	ctx context.Context,
	plan *radixGroupByPlan,
	store *radixSpillStore,
	partIdx int,
	wantKeys []uint64,
	chunkScratch *[]byte,
	scratch *ExecutorScratch,
	mem *radixCensusMemTracker,
) ([]radixTopKItem, int64, error) {
	if len(wantKeys) == 0 {
		return nil, 0, nil
	}
	var localReserved int64
	reserve := func(delta int64) error {
		if mem == nil || delta <= 0 {
			return nil
		}
		if !mem.tryReserve(delta) {
			return errCensusMemExceeded
		}
		localReserved += delta
		return nil
	}
	defer func() {
		if localReserved > 0 {
			mem.release(localReserved)
		}
	}()
	if err := reserve(int64(len(wantKeys)) * 64); err != nil {
		return nil, 0, err
	}
	wantSet := make(map[uint64]struct{}, len(wantKeys))
	for _, k := range wantKeys {
		wantSet[k] = struct{}{}
	}
	preFlag := byte(plan.preAggBit)
	fixedW := plan.fixedBytes >> 3
	preFixedW := plan.preAggFixedBytes >> 3
	allowPackedI32 := plan.supportsPackedI32Pair()
	specs := plan.aggs
	numAggs := len(specs)
	sem := cp.opts.NullSemantics
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF

	var wordsScratch []uint64
	var wordsCap int
	var valBuf [4]uint64
	var preStates [4]radixAggState
	var states []radixAggState
	if !plan.countStarOnly {
		if numAggs <= len(preStates) {
			states = preStates[:numAggs]
		} else {
			states = make([]radixAggState, numAggs)
		}
	}
	exactCounts := make(map[radixCensusExactI64PairKey]int64, len(wantKeys))
	exactAggs := make(map[radixCensusExactI64PairKey][]radixAggState, len(wantKeys))
	aggEntryBytes := int64(64) + int64(numAggs)*int64(unsafe.Sizeof(radixAggState{}))

	err := store.ForEachChunk(partIdx, chunkScratch, func(chunk []byte) error {
		words := chunkAsUint64Words(chunk, &wordsScratch)
		if cap(wordsScratch) > wordsCap {
			if err := reserve(int64(cap(wordsScratch)-wordsCap) * 8); err != nil {
				return err
			}
			wordsCap = cap(wordsScratch)
		}
		wn := len(words)
		wi := 0
		rowIter := 0
		for wi < wn {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			rowIter++
			hdr := words[wi]
			hf := uint8(hdr >> 56)
			if allowPackedI32 && hf == radixPackedI32PairFlag {
				_ = words[wi+3]
				ck := hdr & radixHashPayloadMask
				if _, ok := wantSet[ck]; ok {
					k0 := int64(words[wi+1])
					k1 := int64(words[wi+2])
					packed := words[wi+3]
					valBuf[0] = uint64(int64(int32(uint32(packed))))
					valBuf[1] = uint64(int64(int32(uint32(packed >> 32))))
					key := radixCensusExactI64PairKey{k0: k0, k1: k1}
					if ag, exists := exactAggs[key]; exists {
						updateAggsSlice(ag, specs, 0, valBuf[:2], sem)
					} else {
						if err := reserve(aggEntryBytes); err != nil {
							return err
						}
						ag = make([]radixAggState, numAggs)
						initAggsSlice(ag, specs, 0, valBuf[:2], sem)
						exactAggs[key] = ag
					}
				}
				wi += 4
				continue
			}
			ck := hdr & keyMaskBits
			isPre := preFlag != 0 && hf&preFlag != 0
			if isPre {
				_ = words[wi+preFixedW-1]
				if _, ok := wantSet[ck]; ok {
					km := hf & 3
					k0 := int64(words[wi+1])
					k1 := int64(words[wi+2])
					if km&1 != 0 {
						k0 = 0
					}
					if km&2 != 0 {
						k1 = 0
					}
					key := radixCensusExactI64PairKey{k0: k0, k1: k1, nullMask: km}
					if plan.countStarOnly {
						if cur, exists := exactCounts[key]; exists {
							exactCounts[key] = cur + int64(words[wi+3])
						} else {
							if err := reserve(64); err != nil {
								return err
							}
							exactCounts[key] = int64(words[wi+3])
						}
					} else {
						readPreAggStatesWords(words[wi+3:], specs, states)
						if ag, exists := exactAggs[key]; exists {
							mergeRadixCensusAggSlices(ag, states, specs, sem)
						} else {
							if err := reserve(aggEntryBytes); err != nil {
								return err
							}
							ag = make([]radixAggState, numAggs)
							copy(ag, states)
							exactAggs[key] = ag
						}
					}
				}
				wi += preFixedW
				continue
			}
			_ = words[wi+fixedW-1]
			if _, ok := wantSet[ck]; ok {
				km := hf & 3
				k0 := int64(words[wi+1])
				k1 := int64(words[wi+2])
				if km&1 != 0 {
					k0 = 0
				}
				if km&2 != 0 {
					k1 = 0
				}
				key := radixCensusExactI64PairKey{k0: k0, k1: k1, nullMask: km}
				if plan.countStarOnly {
					if cur, exists := exactCounts[key]; exists {
						exactCounts[key] = cur + 1
					} else {
						if err := reserve(64); err != nil {
							return err
						}
						exactCounts[key] = 1
					}
				} else {
					for vi := 0; vi < plan.valInputCount; vi++ {
						valBuf[vi] = words[wi+3+vi]
					}
					recMask := uint64(hf)
					if ag, exists := exactAggs[key]; exists {
						updateAggsSlice(ag, specs, recMask, valBuf[:plan.valInputCount], sem)
					} else {
						if err := reserve(aggEntryBytes); err != nil {
							return err
						}
						ag = make([]radixAggState, numAggs)
						initAggsSlice(ag, specs, recMask, valBuf[:plan.valInputCount], sem)
						exactAggs[key] = ag
					}
				}
			}
			wi += fixedW
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}

	sortPairKeys := func(keys []radixCensusExactI64PairKey) {
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].nullMask != keys[j].nullMask {
				return keys[i].nullMask < keys[j].nullMask
			}
			if keys[i].k0 != keys[j].k0 {
				return keys[i].k0 < keys[j].k0
			}
			return keys[i].k1 < keys[j].k1
		})
	}

	partSeq := int64(partIdx) << uint(4*radixMaxRecursiveDepth)
	emptyMeta := RowMeta{}
	numCols := 2 + numAggs
	if plan.countStarOnly {
		if err := reserve(int64(len(exactCounts)) * int64(unsafe.Sizeof(radixCensusExactI64PairKey{}))); err != nil {
			return nil, 0, err
		}
		keys := make([]radixCensusExactI64PairKey, 0, len(exactCounts))
		for k := range exactCounts {
			keys = append(keys, k)
		}
		sortPairKeys(keys)

		itemsBaseMem := int64(len(keys)) * int64(unsafe.Sizeof(radixTopKItem{}))
		if err := reserve(itemsBaseMem); err != nil {
			return nil, 0, err
		}
		itemsMem := itemsBaseMem

		items := make([]radixTopKItem, 0, len(keys))
		for entryIdx, k := range keys {
			cnt := exactCounts[k]
			k0Val := NullValue()
			if k.nullMask&1 == 0 {
				k0Val = Int64Value(k.k0)
			}
			k1Val := NullValue()
			if k.nullMask&2 == 0 {
				k1Val = Int64Value(k.k1)
			}
			row := make([]Value, numCols)
			placeRadixCensusKeys(row, plan.origKeyRole, k0Val, k1Val, NullValue())
			row[2] = Int64Value(cnt)
			orderKeys := make([]Value, len(cp.orderBy))
			for oi, ob := range cp.orderBy {
				v, evalErr := ob.expr.Eval(row, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
				if evalErr != nil {
					return nil, 0, evalErr
				}
				orderKeys[oi] = v
			}
			memBytes := tupleOwnedBytes(row) + tupleOwnedBytes(orderKeys)
			if err := reserve(memBytes); err != nil {
				return nil, 0, err
			}
			itemsMem += memBytes
			items = append(items, radixTopKItem{
				orderKeys: orderKeys,
				row:       row,
				partSeq:   partSeq,
				entryIdx:  entryIdx,
				memBytes:  memBytes,
			})
		}
		if mem != nil {
			localReserved -= itemsMem
			return items, itemsMem, nil
		}
		return items, 0, nil
	}

	if err := reserve(int64(len(exactAggs)) * int64(unsafe.Sizeof(radixCensusExactI64PairKey{}))); err != nil {
		return nil, 0, err
	}
	keys := make([]radixCensusExactI64PairKey, 0, len(exactAggs))
	for k := range exactAggs {
		keys = append(keys, k)
	}
	sortPairKeys(keys)

	itemsBaseMem := int64(len(keys)) * int64(unsafe.Sizeof(radixTopKItem{}))
	if err := reserve(itemsBaseMem); err != nil {
		return nil, 0, err
	}
	itemsMem := itemsBaseMem

	items := make([]radixTopKItem, 0, len(keys))
	for entryIdx, k := range keys {
		ag := exactAggs[k]
		k0Val := NullValue()
		if k.nullMask&1 == 0 {
			k0Val = Int64Value(k.k0)
		}
		k1Val := NullValue()
		if k.nullMask&2 == 0 {
			k1Val = Int64Value(k.k1)
		}
		row := make([]Value, numCols)
		placeRadixCensusKeys(row, plan.origKeyRole, k0Val, k1Val, NullValue())
		for ai, spec := range specs {
			row[2+ai] = finalizeRadixCensusAggState(spec, ag[ai], sem, cp.opts.ExactIntSumString)
		}
		orderKeys := make([]Value, len(cp.orderBy))
		for oi, ob := range cp.orderBy {
			v, evalErr := ob.expr.Eval(row, emptyMeta, &scratch.RowArena, cp.opts.NullSemantics)
			if evalErr != nil {
				return nil, 0, evalErr
			}
			orderKeys[oi] = v
		}
		memBytes := tupleOwnedBytes(row) + tupleOwnedBytes(orderKeys)
		if err := reserve(memBytes); err != nil {
			return nil, 0, err
		}
		itemsMem += memBytes
		items = append(items, radixTopKItem{
			orderKeys: orderKeys,
			row:       row,
			partSeq:   partSeq,
			entryIdx:  entryIdx,
			memBytes:  memBytes,
		})
	}
	if mem != nil {
		localReserved -= itemsMem
		return items, itemsMem, nil
	}
	return items, 0, nil
}

// execDictPreAggTopKCensus executes exact Phase-2a (pure-integer 8-byte key
// census, zero DictArena / payload agg reads) + Phase-2b (certified max-heap
// verification) for eligible Top-K COUNT(*) queries.
func (t *radixPartCensusTable) memBytes() int64 {
	if t == nil {
		return 0
	}
	return int64(cap(t.slots))*16 + int64(cap(t.wordsScratch))*8
}

func (cp *CompiledPlan) execDictPreAggTopKCensus(
	ctx context.Context,
	plan *radixGroupByPlan,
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
	radixTopKCensusLastRuns.Add(1)
	defer func() {
		if p2Workers > 1 && activeParts >= 64 {
			var relIdx atomic.Int64
			var rwg sync.WaitGroup
			rw := min(p2Workers, activeParts)
			for wi := 0; wi < rw; wi++ {
				rwg.Add(1)
				go func() {
					defer rwg.Done()
					for {
						p := int(relIdx.Add(1) - 1)
						if p >= activeParts {
							return
						}
						store.ReleasePartition(p)
					}
				}()
			}
			rwg.Wait()
			return
		}
		for p := 0; p < activeParts; p++ {
			store.ReleasePartition(p)
		}
	}()

	if err := ctx.Err(); err != nil {
		return err
	}

	if p2Workers < 1 {
		p2Workers = 1
	}

	mem := &radixCensusMemTracker{
		collector:     collector,
		store:         store,
		pinnedDictMem: pinnedDictMem,
	}
	defer mem.releaseAll()

	allNonEmptyParts := func() []int {
		parts := make([]int, 0, activeParts)
		for p := 0; p < activeParts; p++ {
			if store.PartitionRowCount(p) > 0 {
				parts = append(parts, p)
			}
		}
		return parts
	}

	runParallelPartitions := func(parts []int) error {
		if len(parts) == 0 {
			return nil
		}
		if p2Workers <= 1 || len(parts) == 1 {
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
			for _, p := range parts {
				if err := ctx.Err(); err != nil {
					return err
				}
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				partSeq := int64(p) << uint(4*radixMaxRecursiveDepth)
				if err := aggregatePartition(ctx, store, p, partSeq, 0, 0, partBudget, &reusableTbl, &l2Split, &chunkScratch, scratch); err != nil {
					return err
				}
			}
			return nil
		}

		fbCtx, cancelFB := context.WithCancel(ctx)
		defer cancelFB()
		var (
			nextIdx atomic.Int64
			fbErr   error
			fbOnce  sync.Once
			fbWG    sync.WaitGroup
		)
		setFBErr := func(e error) {
			if e != nil {
				fbOnce.Do(func() {
					fbErr = e
					cancelFB()
				})
			}
		}
		nw := min(p2Workers, len(parts))
		for wi := 0; wi < nw; wi++ {
			fbWG.Add(1)
			go func() {
				defer fbWG.Done()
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
				for {
					if err := fbCtx.Err(); err != nil {
						setFBErr(err)
						return
					}
					idx := int(nextIdx.Add(1) - 1)
					if idx >= len(parts) {
						return
					}
					p := parts[idx]
					if store.PartitionRowCount(p) == 0 {
						continue
					}
					partSeq := int64(p) << uint(4*radixMaxRecursiveDepth)
					if err := aggregatePartition(fbCtx, store, p, partSeq, 0, 0, partBudget, &reusableTbl, &l2Split, &chunkScratch, scratch); err != nil {
						setFBErr(err)
						return
					}
				}
			}()
		}
		fbWG.Wait()
		return fbErr
	}

	type partCensusOut struct {
		cands     []radixCensusCand
		nextUpper int64
		distinct  int64
	}
	outsBytes := int64(activeParts) * int64(unsafe.Sizeof(partCensusOut{}))
	if !mem.tryReserve(outsBytes) {
		radixTopKCensusLastMemFallbacks.Add(1)
		mem.releaseAll()
		return runParallelPartitions(allNonEmptyParts())
	}
	outs := make([]partCensusOut, activeParts)

	p2Ctx, cancelP2 := context.WithCancel(ctx)
	defer cancelP2()
	var (
		nextPart          atomic.Int64
		p2Err             error
		errOnce           sync.Once
		censusMemExceeded atomic.Bool
		wg                sync.WaitGroup
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				p2Err = e
				cancelP2()
			})
		}
	}
	triggerMemFallback := func() {
		censusMemExceeded.Store(true)
		cancelP2()
	}

	preFlag := byte(plan.preAggBit)
	allowDictRef := plan.supportsDictRef()
	fixedW := plan.fixedBytes >> 3
	preFixedW := plan.preAggFixedBytes >> 3
	allowPackedI32 := plan.supportsPackedI32Pair()

	for wi := 0; wi < p2Workers; wi++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var chunkScratch []byte
			var tbl *radixPartCensusTable
			var accountedHT int64
			updateHTMem := func(next int64) bool {
				delta := next - accountedHT
				if delta == 0 {
					return true
				}
				if delta > 0 && collector.maxMem > 0 {
					for {
						prevHT := collector.activeHTMem.Load()
						nextHT := prevHT + delta
						if store.LiveMemBytes()+nextHT > collector.maxMem {
							return false
						}
						if collector.activeHTMem.CompareAndSwap(prevHT, nextHT) {
							break
						}
					}
					accountedHT = next
					collector.observePeakMem(store.LiveMemBytes() + pinnedDictMem)
					return true
				}
				collector.activeHTMem.Add(delta)
				accountedHT = next
				if delta > 0 {
					collector.observePeakMem(store.LiveMemBytes() + pinnedDictMem)
				}
				return true
			}
			defer func() {
				updateHTMem(0)
				if tbl != nil {
					releaseRadixPartCensusTable(tbl)
				}
			}()
			for {
				if err := p2Ctx.Err(); err != nil {
					if !censusMemExceeded.Load() {
						setErr(err)
					}
					return
				}
				p := int(nextPart.Add(1) - 1)
				if p >= activeParts {
					return
				}
				rc := store.PartitionRowCount(p)
				if rc == 0 {
					continue
				}
				censusPartBudget := partBudget
				if collector.maxMem > 0 {
					avail := collector.maxMem - store.LiveMemBytes() - mem.reserved.Load()
					if avail < 1024 {
						triggerMemFallback()
						return
					}
					perW := avail / int64(p2Workers)
					if perW < 1024 {
						perW = 1024
					}
					if censusPartBudget <= 0 || perW < censusPartBudget {
						censusPartBudget = perW
					}
				}
				if tbl == nil {
					tbl = acquireRadixPartCensusTable(int(rc), censusPartBudget)
				} else {
					tbl.reset(int(rc), censusPartBudget)
				}
				if !updateHTMem(tbl.memBytes()) {
					triggerMemFallback()
					return
				}
				if !tbl.overflow {
					err := store.ForEachChunk(p, &chunkScratch, func(ch []byte) error {
						switch {
						case plan.dictPreAggStr:
							return tbl.consumeChunk(p2Ctx, ch, censusPartBudget)
						case plan.shape == radixShapeInt64String:
							return tbl.consumeChunkI64Str(p2Ctx, ch, preFlag, allowDictRef, censusPartBudget)
						case plan.shape == radixShapeInt64Int64String:
							return tbl.consumeChunkI64I64Str(p2Ctx, ch, preFlag, allowDictRef, censusPartBudget)
						default:
							return tbl.consumeChunkInt64Pair(p2Ctx, ch, fixedW, preFlag, preFixedW, allowPackedI32, censusPartBudget)
						}
					})
					if !updateHTMem(tbl.memBytes()) {
						triggerMemFallback()
						return
					}
					if err != nil && !errors.Is(err, errCensusOverflow) {
						if !censusMemExceeded.Load() {
							setErr(err)
						}
						return
					}
				}
				cands, nextUpper := tbl.extractTopK(p, keep)
				candBytes := int64(cap(cands)) * int64(unsafe.Sizeof(radixCensusCand{}))
				if !mem.tryReserve(candBytes) {
					triggerMemFallback()
					return
				}
				distinct := int64(tbl.count)
				if tbl.overflow {
					distinct = 0
				}
				outs[p] = partCensusOut{
					cands:     cands,
					nextUpper: nextUpper,
					distinct:  distinct,
				}
			}
		}()
	}
	wg.Wait()
	if p2Err != nil {
		return p2Err
	}
	if censusMemExceeded.Load() {
		radixTopKCensusLastMemFallbacks.Add(1)
		outs = nil
		mem.releaseAll()
		return runParallelPartitions(allNonEmptyParts())
	}

	// Upfront check: when census results show that a large fraction of
	// non-empty partitions require full aggregation (e.g. sentinel-dominated
	// all-equal-count or overflow-heavy workloads), route all partitions
	// through the parallel legacy worker loop instead of aggregating them
	// serially on one goroutine in Phase 2b.
	singleOrderBy := len(cp.orderBy) == 1
	fullTieBreak := cp.orderByCoversAllGroupKeys(plan)

	var nonEmptyParts int
	var totalCandCount int
	var kthStack [16]int64
	var kthHeap []int64
	if keep <= len(kthStack) {
		kthHeap = kthStack[:0]
	} else {
		kthHeap = make([]int64, 0, keep)
	}
	pushKth := func(v int64) {
		if len(kthHeap) < keep {
			kthHeap = append(kthHeap, v)
			i := len(kthHeap) - 1
			for i > 0 {
				parent := (i - 1) >> 1
				if kthHeap[i] >= kthHeap[parent] {
					break
				}
				kthHeap[i], kthHeap[parent] = kthHeap[parent], kthHeap[i]
				i = parent
			}
			return
		}
		if v <= kthHeap[0] {
			return
		}
		kthHeap[0] = v
		n := len(kthHeap)
		i := 0
		for {
			l := (i << 1) + 1
			if l >= n {
				break
			}
			best := l
			if r := l + 1; r < n && kthHeap[r] < kthHeap[l] {
				best = r
			}
			if kthHeap[i] <= kthHeap[best] {
				break
			}
			kthHeap[i], kthHeap[best] = kthHeap[best], kthHeap[i]
			i = best
		}
	}

	for p := 0; p < activeParts; p++ {
		if store.PartitionRowCount(p) == 0 {
			continue
		}
		nonEmptyParts++
		o := outs[p]
		totalCandCount += len(o.cands)
		if o.nextUpper > 0 && (len(o.cands) == 0 || !o.cands[0].isSentinel) {
			totalCandCount++
		}
		for _, c := range o.cands {
			if !c.isSentinel {
				pushKth(c.upper)
			}
		}
	}

	var kthCandUpper int64
	hasKeepCands := len(kthHeap) >= keep
	if hasKeepCands && len(kthHeap) > 0 {
		kthCandUpper = kthHeap[0]
	}

	var fullAggParts int
	if p2Workers > 1 && nonEmptyParts >= 2 {
		if !singleOrderBy {
			for p := 0; p < activeParts; p++ {
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				o := outs[p]
				isOverflow := len(o.cands) == 1 && o.cands[0].isSentinel
				if isOverflow || (o.nextUpper > 0 && (!hasKeepCands || o.nextUpper >= kthCandUpper)) {
					fullAggParts++
				}
			}
		} else {
			aboveKth := 0
			for p := 0; p < activeParts; p++ {
				for _, c := range outs[p].cands {
					if !c.isSentinel && c.upper > kthCandUpper {
						aboveKth++
					}
				}
			}
			needAtKth := keep - aboveKth
			for p := 0; p < activeParts; p++ {
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				o := outs[p]
				isOverflow := len(o.cands) == 1 && o.cands[0].isSentinel
				if isOverflow {
					fullAggParts++
					continue
				}
				if needAtKth > 0 {
					atKth := 0
					for _, c := range o.cands {
						if !c.isSentinel && c.upper == kthCandUpper {
							atKth++
						}
					}
					if (o.nextUpper > 0 && (!hasKeepCands || o.nextUpper >= kthCandUpper)) || atKth >= 2 {
						fullAggParts++
					}
					needAtKth -= atKth
					if o.nextUpper == kthCandUpper {
						needAtKth--
					}
				}
			}
		}
		if fullAggParts >= max(2, nonEmptyParts/2) {
			radixTopKCensusLastParallelFallback.Add(1)
			outs = nil
			mem.releaseAll()
			return runParallelPartitions(allNonEmptyParts())
		}
	}

	// Phase 2b: Certified max-heap verification.
	heapBytes := int64(totalCandCount) * int64(unsafe.Sizeof(radixCensusCand{}))
	trackBytes := int64(activeParts) * 2
	if !fullTieBreak {
		trackBytes += int64(activeParts) * 8
	}
	if !mem.tryReserve(heapBytes + trackBytes) {
		radixTopKCensusLastMemFallbacks.Add(1)
		outs = nil
		mem.releaseAll()
		return runParallelPartitions(allNonEmptyParts())
	}

	var totalDistinct int64
	candHeap := make(radixCensusMaxHeap, 0, totalCandCount)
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
	var partMaxTiedCount []int64
	if !fullTieBreak {
		partMaxTiedCount = make([]int64, activeParts)
	}

	stripTopKWhere := func(drop func(partIdx int) bool) {
		h := collector.topKHeap
		w := 0
		var newMem int64
		for i := range h {
			pIdx := int(h[i].partSeq >> uint(4*radixMaxRecursiveDepth))
			if drop(pIdx) {
				continue
			}
			if w != i {
				h[w] = h[i]
			}
			newMem += h[w].memBytes
			w++
		}
		if w == len(h) {
			return
		}
		for i := w; i < len(h); i++ {
			h[i] = radixTopKItem{}
		}
		h = h[:w]
		worse := func(i, j int) bool {
			return collector.compareTopK(h[i].orderKeys, h[i].partSeq, h[i].entryIdx, h[j].orderKeys, h[j].partSeq, h[j].entryIdx) > 0
		}
		for start := w/2 - 1; start >= 0; start-- {
			i := start
			for {
				l := 2*i + 1
				if l >= w {
					break
				}
				best := l
				if r := l + 1; r < w && worse(r, l) {
					best = r
				}
				if !worse(best, i) {
					break
				}
				h[i], h[best] = h[best], h[i]
				i = best
			}
		}
		collector.topKHeap = h
		collector.topKMem = newMem
		if len(h) == collector.keep && len(h[0].orderKeys) > 0 {
			collector.globalBound.Store(&radixGlobalTopKBound{
				key0:    h[0].orderKeys[0],
				partSeq: h[0].partSeq,
			})
		} else {
			collector.globalBound.Store(nil)
		}
		mem.topKMem.Store(collector.topKMem)
	}

	stripPartitionsFromTopK := func(stripSet []bool) {
		stripTopKWhere(func(pIdx int) bool {
			return pIdx >= 0 && pIdx < len(stripSet) && stripSet[pIdx]
		})
	}

	stripSinglePartFromTopK := func(partIdx int) {
		stripTopKWhere(func(pIdx int) bool {
			return pIdx == partIdx
		})
	}

	partMaxUpper := func(p int) int64 {
		o := outs[p]
		m := o.nextUpper
		for _, c := range o.cands {
			if c.upper > m {
				m = c.upper
			}
		}
		return m
	}

	fallbackRemainingParallel := func(includeAll bool, minUpper int64, isMemFallback bool) error {
		parts := make([]int, 0, activeParts)
		stripSet := make([]bool, activeParts)
		anyStrip := false
		for p := 0; p < activeParts; p++ {
			if sentineled[p] || store.PartitionRowCount(p) == 0 {
				continue
			}
			if !includeAll && partMaxUpper(p) < minUpper {
				continue
			}
			parts = append(parts, p)
			sentineled[p] = true
			collector.totalGroups.Add(-outs[p].distinct)
			if verifiedPart[p] {
				stripSet[p] = true
				anyStrip = true
			}
		}
		if anyStrip {
			stripPartitionsFromTopK(stripSet)
		}
		if reusableTbl != nil {
			releaseRadixPartTable(reusableTbl)
			reusableTbl = nil
		}
		if l2Split != nil {
			releaseRadixL2SubSplitter(l2Split)
			l2Split = nil
		}
		outs = nil
		candHeap = nil
		mem.releaseAll()
		if isMemFallback {
			radixTopKCensusLastMemFallbacks.Add(1)
		} else {
			radixTopKCensusLastParallelFallback.Add(1)
		}
		return runParallelPartitions(parts)
	}

	serialSentinels := 0
	for len(candHeap) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		x := heap.Pop(&candHeap).(radixCensusCand)
		// Keep equal-count candidates eligible so tie-breakers (secondary
		// ORDER BY keys or radix collector partSeq/entryIdx) match
		// aggregatePartition exactly. For single COUNT(*) DESC ORDER BY, a
		// candidate at upper == exactMin from a strictly higher partIdx can
		// never beat topKHeap[0] in compareTopK.
		if len(collector.topKHeap) >= keep && len(collector.topKHeap[0].orderKeys) > 0 {
			exactMin := collector.topKHeap[0].orderKeys[0].I64
			if x.upper < exactMin {
				break
			}
			if singleOrderBy && x.upper == exactMin {
				worstPartIdx := int(collector.topKHeap[0].partSeq >> uint(4*radixMaxRecursiveDepth))
				if x.partIdx > worstPartIdx {
					if x.isSentinel {
						break
					}
					continue
				}
			}
		}
		if sentineled[x.partIdx] {
			continue
		}
		treatAsSentinel := x.isSentinel || (outs[x.partIdx].nextUpper > 0 && outs[x.partIdx].nextUpper >= x.upper)
		if treatAsSentinel {
			if p2Workers > 1 && serialSentinels >= p2Workers {
				var minUpper int64
				includeAll := len(collector.topKHeap) < keep
				if !includeAll && len(collector.topKHeap[0].orderKeys) > 0 {
					minUpper = collector.topKHeap[0].orderKeys[0].I64
				}
				return fallbackRemainingParallel(includeAll, minUpper, false)
			}
			// Preserve the exact legacy partBudget so aggregatePartition uses the
			// same L2-split / recursive-repartition layout (and thus exact partSeq
			// and entryIdx tie-break order) as census-disabled execution. When
			// retained census metadata leaves insufficient room for partBudget,
			// release census metadata and fall back cleanly with the original budget.
			if collector.maxMem > 0 {
				avail := collector.maxMem - store.LiveMemBytes() - mem.reserved.Load() - collector.topKMem
				if avail < 16*1024 || (partBudget > 0 && avail < partBudget) {
					return fallbackRemainingParallel(true, 0, true)
				}
			}
			serialSentinels++
			sentineled[x.partIdx] = true
			// Replace this partition's census group count with the exact count
			// harvested by aggregatePartition below.
			collector.totalGroups.Add(-outs[x.partIdx].distinct)
			// Strip any earlier individually verified candidates from this
			// partition BEFORE running full exact harvest so duplicates from a
			// 56-bit hash collision can never evict valid groups from topKHeap.
			if verifiedPart[x.partIdx] {
				stripSinglePartFromTopK(x.partIdx)
			}
			partSeq := int64(x.partIdx) << uint(4*radixMaxRecursiveDepth)
			if err := aggregatePartition(ctx, store, x.partIdx, partSeq, 0, 0, partBudget, &reusableTbl, &l2Split, &chunkScratch, scratch); err != nil {
				return err
			}
			mem.topKMem.Store(collector.topKMem)
			continue
		}
		if verifiedPart[x.partIdx] {
			continue
		}
		verifiedPart[x.partIdx] = true
		// Batch every non-sentinel candidate in this partition into one scan
		// so a partition supplying many winners is never rescanned up to K times.
		wantKeysBytes := int64(len(outs[x.partIdx].cands)) * 8
		if !mem.tryReserve(wantKeysBytes) {
			return fallbackRemainingParallel(true, 0, true)
		}
		wantKeys := make([]uint64, 0, len(outs[x.partIdx].cands))
		for _, c := range outs[x.partIdx].cands {
			if !c.isSentinel {
				wantKeys = append(wantKeys, c.key)
			}
		}
		var (
			items    []radixTopKItem
			itemsMem int64
			err      error
		)
		switch {
		case plan.dictPreAggStr:
			items, itemsMem, err = cp.verifyCensusKeysInPartition(ctx, store, dictRefs, x.partIdx, wantKeys, &chunkScratch, scratch, mem)
		case plan.shape == radixShapeInt64String:
			items, itemsMem, err = cp.verifyCensusKeysInPartitionI64Str(ctx, plan, store, dictRefs, x.partIdx, wantKeys, &chunkScratch, scratch, mem)
		case plan.shape == radixShapeInt64Int64String:
			items, itemsMem, err = cp.verifyCensusKeysInPartitionI64I64Str(ctx, plan, store, dictRefs, x.partIdx, wantKeys, &chunkScratch, scratch, mem)
		default:
			items, itemsMem, err = cp.verifyCensusKeysInPartitionInt64Pair(ctx, plan, store, x.partIdx, wantKeys, &chunkScratch, scratch, mem)
		}
		mem.release(wantKeysBytes)
		if errors.Is(err, errCensusMemExceeded) {
			return fallbackRemainingParallel(true, 0, true)
		}
		if err != nil {
			return err
		}
		if !fullTieBreak {
			maxTied, ok := cp.maxTiedOrderKeyCount(items, singleOrderBy, mem)
			if !ok {
				mem.release(itemsMem)
				return fallbackRemainingParallel(true, 0, true)
			}
			partMaxTiedCount[x.partIdx] = maxTied
		}
		for _, it := range items {
			if err := collector.pushGlobalTopKLocked(it); err != nil {
				mem.release(itemsMem)
				return err
			}
		}
		mem.topKMem.Store(collector.topKMem)
		mem.release(itemsMem)
	}

	// If ORDER BY does not uniquely identify every group key, any verified
	// partition with equal-orderKey items at or above the final Top-K cutoff
	// must fall back to aggregatePartition so exact (subPartSeq, entryIdx)
	// tie-break order matches census-disabled execution across LIMIT/OFFSET.
	if !fullTieBreak {
		var tieParts []int
		fullHeap := len(collector.topKHeap) >= keep && len(collector.topKHeap[0].orderKeys) > 0
		var finalExactMin int64
		var worstPartIdx int
		if fullHeap {
			finalExactMin = collector.topKHeap[0].orderKeys[0].I64
			worstPartIdx = int(collector.topKHeap[0].partSeq >> uint(4*radixMaxRecursiveDepth))
		}
		for p := 0; p < activeParts; p++ {
			if !verifiedPart[p] || sentineled[p] || partMaxTiedCount[p] <= 0 {
				continue
			}
			if !fullHeap || partMaxTiedCount[p] > finalExactMin ||
				(partMaxTiedCount[p] == finalExactMin && (!singleOrderBy || p <= worstPartIdx)) {
				tieParts = append(tieParts, p)
			}
		}
		if len(tieParts) > 0 {
			stripSet := make([]bool, activeParts)
			for _, p := range tieParts {
				sentineled[p] = true
				stripSet[p] = true
				collector.totalGroups.Add(-outs[p].distinct)
			}
			stripPartitionsFromTopK(stripSet)
			if reusableTbl != nil {
				releaseRadixPartTable(reusableTbl)
				reusableTbl = nil
			}
			if l2Split != nil {
				releaseRadixL2SubSplitter(l2Split)
				l2Split = nil
			}
			outs = nil
			candHeap = nil
			mem.releaseAll()
			return runParallelPartitions(tieParts)
		}
	}

	return nil
}
