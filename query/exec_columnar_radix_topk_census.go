package query

import (
	"bufio"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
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

	// errCensusWide64 is an internal sentinel returned by the compact uint32
	// L2 sub-table when a key count exceeds math.MaxUint32-1 and requires the
	// 64-bit radixPartCensusTable fallback for that sub-bucket.
	errCensusWide64 = errors.New("query: radix topk census uint32 count overflow")
)

// Test/benchmark kill-switch and observability counters (unexported).
var (
	radixTopKCensusForceDisable         atomic.Bool
	radixTopKCensusLastRuns             atomic.Int64
	radixTopKCensusLastMemFallbacks     atomic.Int64
	radixTopKCensusLastParallelFallback atomic.Int64
	radixTopKCensusLastVerifyAttempts   atomic.Int64
	radixTopKCensusWaveRestartHook      atomic.Pointer[func(topKMemAfterReset, useBudget, origPartBudget int64)]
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
	memExceeded  bool
	wordsScratch []uint64
	mem          *radixCensusMemTracker
	reserved     int64
}

var radixPartCensusTablePool = sync.Pool{
	New: func() any {
		return &radixPartCensusTable{}
	},
}

func acquireRadixPartCensusTable(estRows int, budget int64) *radixPartCensusTable {
	t, _ := acquireRadixPartCensusTableWithMem(estRows, budget, nil)
	return t
}

func acquireRadixPartCensusTableWithMem(estRows int, budget int64, mem *radixCensusMemTracker) (*radixPartCensusTable, bool) {
	t := radixPartCensusTablePool.Get().(*radixPartCensusTable)
	t.mem = mem
	t.reserved = 0
	t.memExceeded = false
	if !t.reset(estRows, budget) {
		releaseRadixPartCensusTable(t)
		return nil, false
	}
	return t, true
}

func (t *radixPartCensusTable) releaseMem() {
	if t == nil {
		return
	}
	if t.reserved > 0 && t.mem != nil {
		t.mem.release(t.reserved)
	}
	t.reserved = 0
}

func releaseRadixPartCensusTable(t *radixPartCensusTable) {
	if t == nil {
		return
	}
	t.releaseMem()
	t.mem = nil
	t.memExceeded = false
	// Avoid retaining excessively large census tables in the pool.
	if cap(t.slots) > 1<<20 {
		t.slots = nil
	}
	if cap(t.wordsScratch) > 1<<18 {
		t.wordsScratch = nil
	}
	radixPartCensusTablePool.Put(t)
}

func (t *radixPartCensusTable) reset(estRows int, budget int64) bool {
	t.count = 0
	t.overflow = false
	t.memExceeded = false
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
			t.slots = nil
			t.wordsScratch = nil
			t.releaseMem()
			t.overflow = true
			return true
		}
		capPow2 := 1
		for capPow2<<1 <= maxSlots {
			capPow2 <<= 1
		}
		if want > capPow2 {
			want = capPow2
		}
	}
	wantBytes := int64(want) * 16
	if cap(t.slots) >= want {
		if t.mem != nil {
			slotsBytes := int64(cap(t.slots)) * 16
			wordsBytes := int64(cap(t.wordsScratch)) * 8
			need := slotsBytes + wordsBytes
			if need > t.reserved {
				if !t.mem.tryReserve(need - t.reserved) {
					// Retry after dropping any optional wordsScratch.
					t.wordsScratch = nil
					wordsBytes = 0
					need = slotsBytes
					if need > t.reserved {
						if !t.mem.tryReserve(need - t.reserved) {
							if cap(t.slots) > want {
								// Pooled slice was larger than want; drop it and try allocating exact want.
								t.slots = nil
								t.releaseMem()
								if !t.mem.tryReserve(wantBytes) {
									t.memExceeded = true
									return false
								}
								t.reserved = wantBytes
								t.slots = make([]radixFlatK64Slot, want)
								t.mask = uint64(want - 1)
								t.growAt = (want * 6) / 10
								return true
							}
							t.slots = nil
							t.releaseMem()
							t.memExceeded = true
							return false
						}
						t.reserved = need
					} else if need < t.reserved {
						t.mem.release(t.reserved - need)
						t.reserved = need
					}
				} else {
					t.reserved = need
				}
			} else if need < t.reserved {
				t.mem.release(t.reserved - need)
				t.reserved = need
			}
		}
		t.slots = t.slots[:want]
		clear(t.slots)
	} else {
		// Drop old slots before reserving/allocating the new backing array.
		t.slots = nil
		if t.mem != nil {
			wordsBytes := int64(cap(t.wordsScratch)) * 8
			if t.reserved > wordsBytes {
				t.mem.release(t.reserved - wordsBytes)
				t.reserved = wordsBytes
			}
			need := wantBytes + wordsBytes
			if need > t.reserved {
				if !t.mem.tryReserve(need - t.reserved) {
					// Retry after dropping optional wordsScratch.
					t.wordsScratch = nil
					t.releaseMem()
					if !t.mem.tryReserve(wantBytes) {
						t.memExceeded = true
						return false
					}
					t.reserved = wantBytes
				} else {
					t.reserved = need
				}
			}
		}
		t.slots = make([]radixFlatK64Slot, want)
	}
	t.mask = uint64(want - 1)
	t.growAt = (want * 6) / 10
	return true
}

func (t *radixPartCensusTable) grow(budget int64) bool {
	newLen := len(t.slots) * 2
	if newLen <= len(t.slots) || (budget > 0 && int64(newLen)*16 > budget) {
		t.overflow = true
		return false
	}
	oldCapBytes := int64(cap(t.slots)) * 16
	newBytes := int64(newLen) * 16
	if t.mem != nil {
		// Reserve the new table BEFORE allocating while keeping old slots
		// reserved throughout rehashing.
		if !t.mem.tryReserve(newBytes) {
			t.memExceeded = true
			return false
		}
		t.reserved += newBytes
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
	old = nil
	if t.mem != nil {
		t.mem.release(oldCapBytes)
		t.reserved -= oldCapBytes
	}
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
	if t.memExceeded {
		return errCensusMemExceeded
	}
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
		const dictRefWant = uint64(radixDictRefFlag) << 56
		for pos+8*24 <= n && t.count+8 < t.growAt {
			if rowIter&4095 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			base := unsafe.Add(chunkBase, uintptr(pos))
			h0 := binary.LittleEndian.Uint64((*(*[8]byte)(base))[:])
			h1 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 24)))[:])
			h2 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 48)))[:])
			h3 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 72)))[:])
			h4 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 96)))[:])
			h5 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 120)))[:])
			h6 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 144)))[:])
			h7 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 168)))[:])
			if (h0&h1&h2&h3&h4&h5&h6&h7)&dictRefWant == 0 {
				break
			}
			cnts := [8]int64{
				int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 16)))[:])),
				int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 40)))[:])),
				int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 64)))[:])),
				int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 88)))[:])),
				int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 112)))[:])),
				int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 136)))[:])),
				int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 160)))[:])),
				int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 184)))[:])),
			}
			keys := [8]uint64{
				h0 & radixCensusKeyMask, h1 & radixCensusKeyMask, h2 & radixCensusKeyMask, h3 & radixCensusKeyMask,
				h4 & radixCensusKeyMask, h5 & radixCensusKeyMask, h6 & radixCensusKeyMask, h7 & radixCensusKeyMask,
			}
			rowIter += 8
			mask := t.mask
			slots := t.slots
			count := t.count
			for k := 0; k < 8; k++ {
				if cnts[k] <= 0 {
					continue
				}
				key := keys[k]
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
				if t.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
		}
	}
	return nil
}

func (t *radixPartCensusTable) consumeChunkI64Str(ctx context.Context, chunk []byte, preFlag byte, allowDictRef bool, budget int64) error {
	if t.memExceeded {
		return errCensusMemExceeded
	}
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
			rawCheckMask := uint64(radixDictRefFlag|preFlag) << 56
			const rawWant = uint64(radixDictRefFlag) << 56
			// Fast 8-lane unrolled loop over contiguous 24B raw dictRef records.
			for pos+8*24 <= n && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				h0 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos))))[:])
				h1 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+24))))[:])
				h2 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+48))))[:])
				h3 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+72))))[:])
				h4 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+96))))[:])
				h5 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+120))))[:])
				h6 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+144))))[:])
				h7 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+168))))[:])
				if ((h0^rawWant)|(h1^rawWant)|(h2^rawWant)|(h3^rawWant)|(h4^rawWant)|(h5^rawWant)|(h6^rawWant)|(h7^rawWant))&rawCheckMask != 0 {
					break
				}
				rowIter += 8
				mask := t.mask
				slots := t.slots
				count := t.count
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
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
			preWantMask := uint64(radixDictRefFlag|preFlag) << 56
			for preFlag != 0 && pos+8*32 <= n && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := binary.LittleEndian.Uint64((*(*[8]byte)(base))[:])
				h1 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 32)))[:])
				h2 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 64)))[:])
				h3 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 96)))[:])
				h4 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 128)))[:])
				h5 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 160)))[:])
				h6 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 192)))[:])
				h7 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 224)))[:])
				if (h0&h1&h2&h3&h4&h5&h6&h7)&preWantMask != preWantMask {
					break
				}
				cnts := [8]int64{
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 16)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 48)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 80)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 112)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 144)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 176)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 208)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 240)))[:])),
				}
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				rowIter += 8
				mask := t.mask
				slots := t.slots
				count := t.count
				for k := 0; k < 8; k++ {
					if cnts[k] <= 0 {
						continue
					}
					key := keys[k]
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
			// Fast inlined loop over mixed contiguous 24B raw and 32B preAgg dictRef records.
			for preFlag != 0 && pos+32 <= n && t.count < t.growAt {
				mask := t.mask
				slots := t.slots
				count := t.count
				growAt := t.growAt
				dictBit := uint64(radixDictRefFlag) << 56
				preBit := uint64(preFlag) << 56
				for pos+32 <= n && count < growAt {
					if rowIter&4095 == 0 {
						if err := ctx.Err(); err != nil {
							t.count = count
							return err
						}
					}
					ptr := unsafe.Add(chunkBase, uintptr(pos))
					var hdr uint64
					if radixNativeLE {
						hdr = *(*uint64)(ptr)
					} else {
						hdr = binary.LittleEndian.Uint64((*(*[8]byte)(ptr))[:])
					}
					if hdr&dictBit == 0 {
						break
					}
					var ucnt uint64
					if hdr&preBit != 0 {
						var rc int64
						if radixNativeLE {
							rc = *(*int64)(unsafe.Add(ptr, 16))
						} else {
							rc = int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(ptr, 16)))[:]))
						}
						pos += 32
						rowIter++
						if rc <= 0 {
							continue
						}
						ucnt = uint64(rc)
					} else {
						pos += 24
						rowIter++
						ucnt = 1
					}
					key := hdr & keyMaskBits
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
				break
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
				if t.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
		}
	}
	return nil
}

func (t *radixPartCensusTable) consumeChunkI64I64Str(ctx context.Context, chunk []byte, preFlag byte, allowDictRef bool, budget int64) error {
	if t.memExceeded {
		return errCensusMemExceeded
	}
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
			rawCheckMask := uint64(radixDictRefFlag|preFlag) << 56
			const rawWant = uint64(radixDictRefFlag) << 56
			// Fast 8-lane unrolled loop over contiguous 32B raw dictRef records (Q18!).
			for pos+8*32 <= n && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				h0 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos))))[:])
				h1 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+32))))[:])
				h2 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+64))))[:])
				h3 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+96))))[:])
				h4 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+128))))[:])
				h5 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+160))))[:])
				h6 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+192))))[:])
				h7 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(chunkBase, uintptr(pos+224))))[:])
				if ((h0^rawWant)|(h1^rawWant)|(h2^rawWant)|(h3^rawWant)|(h4^rawWant)|(h5^rawWant)|(h6^rawWant)|(h7^rawWant))&rawCheckMask != 0 {
					break
				}
				rowIter += 8
				mask := t.mask
				slots := t.slots
				count := t.count
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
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
			preWantMask := uint64(radixDictRefFlag|preFlag) << 56
			for preFlag != 0 && pos+8*40 <= n && t.count+8 < t.growAt {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := binary.LittleEndian.Uint64((*(*[8]byte)(base))[:])
				h1 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 40)))[:])
				h2 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 80)))[:])
				h3 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 120)))[:])
				h4 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 160)))[:])
				h5 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 200)))[:])
				h6 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 240)))[:])
				h7 := binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 280)))[:])
				if (h0&h1&h2&h3&h4&h5&h6&h7)&preWantMask != preWantMask {
					break
				}
				cnts := [8]int64{
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 24)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 64)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 104)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 144)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 184)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 224)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 264)))[:])),
					int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(base, 304)))[:])),
				}
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				rowIter += 8
				mask := t.mask
				slots := t.slots
				count := t.count
				for k := 0; k < 8; k++ {
					if cnts[k] <= 0 {
						continue
					}
					key := keys[k]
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
			// Fast inlined loop over mixed contiguous 32B raw and 40B preAgg dictRef records (Q18!).
			for preFlag != 0 && pos+40 <= n && t.count < t.growAt {
				mask := t.mask
				slots := t.slots
				count := t.count
				growAt := t.growAt
				dictBit := uint64(radixDictRefFlag) << 56
				preBit := uint64(preFlag) << 56
				for pos+40 <= n && count < growAt {
					if rowIter&4095 == 0 {
						if err := ctx.Err(); err != nil {
							t.count = count
							return err
						}
					}
					ptr := unsafe.Add(chunkBase, uintptr(pos))
					var hdr uint64
					if radixNativeLE {
						hdr = *(*uint64)(ptr)
					} else {
						hdr = binary.LittleEndian.Uint64((*(*[8]byte)(ptr))[:])
					}
					if hdr&dictBit == 0 {
						break
					}
					var ucnt uint64
					if hdr&preBit != 0 {
						var rc int64
						if radixNativeLE {
							rc = *(*int64)(unsafe.Add(ptr, 24))
						} else {
							rc = int64(binary.LittleEndian.Uint64((*(*[8]byte)(unsafe.Add(ptr, 24)))[:]))
						}
						pos += 40
						rowIter++
						if rc <= 0 {
							continue
						}
						ucnt = uint64(rc)
					} else {
						pos += 32
						rowIter++
						ucnt = 1
					}
					key := hdr & keyMaskBits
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
				break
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
				if t.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
		}
	}
	return nil
}

func chunkAsUint64WordsBudgeted(
	chunk []byte,
	scratch *[]uint64,
	reserveFn func(delta int64) error,
	releaseFn func(delta int64),
) ([]uint64, error) {
	n := len(chunk)
	if n < 8 {
		return nil, nil
	}
	wn := n >> 3
	if radixNativeLE && n&7 == 0 && uintptr(unsafe.Pointer(unsafe.SliceData(chunk)))&7 == 0 {
		return unsafe.Slice((*uint64)(unsafe.Pointer(unsafe.SliceData(chunk))), wn), nil
	}
	buf := *scratch
	if cap(buf) < wn {
		oldCapBytes := int64(cap(buf)) * 8
		*scratch = nil
		if oldCapBytes > 0 && releaseFn != nil {
			releaseFn(oldCapBytes)
		}
		needBytes := int64(wn) * 8
		if reserveFn != nil {
			if err := reserveFn(needBytes); err != nil {
				return nil, err
			}
		}
		buf = make([]uint64, wn)
	} else {
		buf = buf[:wn]
	}
	for i := 0; i < wn; i++ {
		buf[i] = binary.LittleEndian.Uint64(chunk[i*8:])
	}
	*scratch = buf
	return buf, nil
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
	if t.memExceeded {
		return errCensusMemExceeded
	}
	if t.overflow {
		return errCensusOverflow
	}
	if len(chunk) == 0 {
		return nil
	}
	words, err := chunkAsUint64WordsBudgeted(chunk, &t.wordsScratch,
		func(delta int64) error {
			if t.mem == nil {
				return nil
			}
			if !t.mem.tryReserve(delta) {
				t.memExceeded = true
				return errCensusMemExceeded
			}
			t.reserved += delta
			return nil
		},
		func(delta int64) {
			if t.mem == nil || delta <= 0 {
				return
			}
			t.mem.release(delta)
			t.reserved -= delta
		},
	)
	if err != nil {
		return err
	}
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
				keys := [8]uint64{
					h0 & radixHashPayloadMask, h1 & radixHashPayloadMask, h2 & radixHashPayloadMask, h3 & radixHashPayloadMask,
					h4 & radixHashPayloadMask, h5 & radixHashPayloadMask, h6 & radixHashPayloadMask, h7 & radixHashPayloadMask,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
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
				if t.memExceeded {
					return errCensusMemExceeded
				}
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
				if t.memExceeded {
					return errCensusMemExceeded
				}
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
	cands, nextUpper, _, _ = t.extractTopKWithMem(partIdx, keep, nil)
	return cands, nextUpper
}

// extractTopKWithMem is like extractTopK but reserves candidate slice and
// temporary heap storage via mem BEFORE allocating them, releasing temporary
// heap storage before returning. If a reservation fails, it returns ok=false
// without allocating.
func (t *radixPartCensusTable) extractTopKWithMem(partIdx, keep int, mem *radixCensusMemTracker) (cands []radixCensusCand, nextUpper int64, candMem int64, ok bool) {
	if t.overflow {
		candBytes := int64(unsafe.Sizeof(radixCensusCand{}))
		if !mem.tryReserve(candBytes) {
			return nil, 0, 0, false
		}
		return []radixCensusCand{{partIdx: partIdx, upper: math.MaxInt64, isSentinel: true}}, math.MaxInt64, candBytes, true
	}
	if t.count == 0 || keep <= 0 {
		return nil, 0, 0, true
	}
	slots := t.slots
	topLen := min(keep, t.count)
	// Keep compact (key, cnt) min-heap in uint64 to avoid per-slot MaxInt64
	// clamping and closure overhead. On the hot loop (len(top) == keep), a
	// single unsigned compare `c <= nextU` skips empty slots (c == 0) and all
	// below-bound keys together.
	var stackTop [16]radixFlatK64Slot
	candBytes := int64(topLen) * int64(unsafe.Sizeof(radixCensusCand{}))
	var tempHeapBytes int64
	if topLen > len(stackTop) {
		tempHeapBytes = int64(topLen) * int64(unsafe.Sizeof(radixFlatK64Slot{}))
	}
	if !mem.tryReserve(candBytes + tempHeapBytes) {
		return nil, 0, 0, false
	}
	if tempHeapBytes > 0 {
		defer mem.release(tempHeapBytes)
	}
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
	actualCandBytes := int64(cap(out)) * int64(unsafe.Sizeof(radixCensusCand{}))
	if actualCandBytes < candBytes {
		mem.release(candBytes - actualCandBytes)
		candBytes = actualCandBytes
	}
	return out, clampU64ToI64(nextU), candBytes, true
}

// mergeTopKInto merges this table's highest-count keys into an existing
// min-heap (top, len <= keep) and updates *nextU with the exact maximum count
// over all keys not retained in top. Used by L2-resident sub-bucketed census
// to produce results mathematically identical to a monolithic census table.
func (t *radixPartCensusTable) mergeTopKInto(keep int, top *[]radixFlatK64Slot, nextU *uint64) {
	if t.count == 0 || keep <= 0 {
		return
	}
	slots := t.slots
	h := *top
	nu := *nextU
	i := 0
	for ; i < len(slots) && len(h) < keep; i++ {
		c := slots[i].count
		if c == 0 {
			continue
		}
		h = append(h, radixFlatK64Slot{key: slots[i].key, count: c})
		idx := len(h) - 1
		for idx > 0 {
			p := (idx - 1) >> 1
			if h[idx].count >= h[p].count {
				break
			}
			h[idx], h[p] = h[p], h[idx]
			idx = p
		}
	}
	if len(h) == keep {
		minTop := h[0].count
		n := len(h)
		for ; i < len(slots); i++ {
			c := slots[i].count
			if c <= nu {
				continue
			}
			if c > minTop {
				if minTop > nu {
					nu = minTop
				}
				h[0] = radixFlatK64Slot{key: slots[i].key, count: c}
				idx := 0
				for {
					l := (idx << 1) + 1
					if l >= n {
						break
					}
					best := l
					if r := l + 1; r < n && h[r].count < h[l].count {
						best = r
					}
					if h[idx].count <= h[best].count {
						break
					}
					h[idx], h[best] = h[best], h[idx]
					idx = best
				}
				minTop = h[0].count
			} else {
				nu = c
			}
		}
	}
	*top = h
	*nextU = nu
}

const (
	radixCensusL2MinRows  = 32768
	radixCensusL2SubShift = 36
	radixCensusL2MaxSubK  = 32
)

// radixCensusL2SubTable is a compact SoA (keys []uint64 + counts []uint32,
// 12 B/slot) open-addressed table for L2-resident sub-bucketed Phase-2a census.
// Reset clears only counts (4 B/slot -> 4x less memclr), and mergeTopKInto
// scans only counts (16 slots/cache line -> 4x less bandwidth). If any count
// reaches math.MaxUint32-1, consumeL2SubBucket returns errCensusWide64 so the
// caller falls back seamlessly to 64-bit radixPartCensusTable for that bucket.
type radixCensusL2SubTable struct {
	keys        []uint64
	counts      []uint32
	mask        uint64
	growAt      int
	count       int
	overflow    bool
	memExceeded bool
	mem         *radixCensusMemTracker
	reserved    int64
}

var radixCensusL2SubTablePool = sync.Pool{
	New: func() any {
		return &radixCensusL2SubTable{}
	},
}

func acquireRadixCensusL2SubTableWithMem(estRows int, budget int64, mem *radixCensusMemTracker) (*radixCensusL2SubTable, bool) {
	t := radixCensusL2SubTablePool.Get().(*radixCensusL2SubTable)
	t.mem = mem
	t.reserved = 0
	t.memExceeded = false
	if !t.reset(estRows, budget) {
		releaseRadixCensusL2SubTable(t)
		return nil, false
	}
	return t, true
}

func (t *radixCensusL2SubTable) releaseMem() {
	if t == nil {
		return
	}
	if t.reserved > 0 && t.mem != nil {
		t.mem.release(t.reserved)
	}
	t.reserved = 0
}

func releaseRadixCensusL2SubTable(t *radixCensusL2SubTable) {
	if t == nil {
		return
	}
	t.releaseMem()
	t.mem = nil
	t.memExceeded = false
	if cap(t.keys) > 1<<18 {
		t.keys = nil
		t.counts = nil
	}
	radixCensusL2SubTablePool.Put(t)
}

func (t *radixCensusL2SubTable) reset(estRows int, budget int64) bool {
	t.count = 0
	t.overflow = false
	t.memExceeded = false
	want := 64
	if estRows > 0 {
		target := (estRows * 10) / 6
		if target < 64 {
			target = 64
		}
		for want < target && want < (1<<24) {
			want <<= 1
		}
	}
	if budget > 0 {
		if int64(cap(t.keys))*8+int64(cap(t.counts))*4 > budget {
			t.keys = nil
			t.counts = nil
		}
		maxSlots := int(budget / 12)
		if maxSlots < 64 {
			t.keys = nil
			t.counts = nil
			t.releaseMem()
			t.overflow = true
			return true
		}
		capPow2 := 1
		for capPow2<<1 <= maxSlots {
			capPow2 <<= 1
		}
		if want > capPow2 {
			want = capPow2
		}
	}
	wantBytes := int64(want) * 12
	if cap(t.keys) >= want && cap(t.counts) >= want {
		if t.mem != nil {
			need := int64(cap(t.keys))*8 + int64(cap(t.counts))*4
			if need > t.reserved {
				if !t.mem.tryReserve(need - t.reserved) {
					if cap(t.keys) > want || cap(t.counts) > want {
						t.keys = nil
						t.counts = nil
						t.releaseMem()
						if !t.mem.tryReserve(wantBytes) {
							t.memExceeded = true
							return false
						}
						t.reserved = wantBytes
						t.keys = make([]uint64, want)
						t.counts = make([]uint32, want)
						t.mask = uint64(want - 1)
						t.growAt = (want * 6) / 10
						return true
					}
					t.keys = nil
					t.counts = nil
					t.releaseMem()
					t.memExceeded = true
					return false
				}
				t.reserved = need
			} else if need < t.reserved {
				t.mem.release(t.reserved - need)
				t.reserved = need
			}
		}
		t.keys = t.keys[:want]
		t.counts = t.counts[:want]
		clear(t.counts)
	} else {
		t.keys = nil
		t.counts = nil
		t.releaseMem()
		if t.mem != nil {
			if !t.mem.tryReserve(wantBytes) {
				t.memExceeded = true
				return false
			}
			t.reserved = wantBytes
		}
		t.keys = make([]uint64, want)
		t.counts = make([]uint32, want)
	}
	t.mask = uint64(want - 1)
	t.growAt = (want * 6) / 10
	return true
}

func (t *radixCensusL2SubTable) grow(budget int64) bool {
	newLen := len(t.counts) * 2
	if newLen <= len(t.counts) || (budget > 0 && int64(newLen)*12 > budget) {
		t.overflow = true
		return false
	}
	oldCapBytes := int64(cap(t.keys))*8 + int64(cap(t.counts))*4
	newBytes := int64(newLen) * 12
	if t.mem != nil {
		if !t.mem.tryReserve(newBytes) {
			t.memExceeded = true
			return false
		}
		t.reserved += newBytes
	}
	oldKeys := t.keys
	oldCounts := t.counts
	nk := make([]uint64, newLen)
	nc := make([]uint32, newLen)
	nm := uint64(newLen - 1)
	for i, c := range oldCounts {
		if c == 0 {
			continue
		}
		k := oldKeys[i]
		s := k & nm
		for nc[s] != 0 {
			s = (s + 1) & nm
		}
		nk[s] = k
		nc[s] = c
	}
	t.keys = nk
	t.counts = nc
	t.mask = nm
	t.growAt = (newLen * 6) / 10
	oldKeys = nil
	oldCounts = nil
	if t.mem != nil {
		t.mem.release(oldCapBytes)
		t.reserved -= oldCapBytes
	}
	return true
}

func (t *radixCensusL2SubTable) consumeL2SubBucket(raw []uint64, pre []radixFlatK64Slot, budget int64) error {
	if uint64(len(raw)) >= math.MaxUint32-1 {
		return errCensusWide64
	}
	mask := t.mask
	keys := t.keys
	counts := t.counts
	count := t.count
	growAt := t.growAt
	i := 0
	n := len(raw)
	for i < n {
		for i < n && count < growAt {
			key := raw[i]
			i++
			s := key & mask
			for {
				c := counts[s]
				if c == 0 {
					keys[s] = key
					counts[s] = 1
					count++
					break
				}
				if keys[s] == key {
					if c >= math.MaxUint32-1 {
						return errCensusWide64
					}
					counts[s] = c + 1
					break
				}
				s = (s + 1) & mask
			}
		}
		t.count = count
		if i < n {
			if !t.grow(budget) {
				if t.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
			mask = t.mask
			keys = t.keys
			counts = t.counts
			growAt = t.growAt
		}
	}
	j := 0
	m := len(pre)
	for j < m {
		for j < m && count < growAt {
			ent := pre[j]
			if ent.count >= math.MaxUint32-1 {
				return errCensusWide64
			}
			j++
			key := ent.key
			ucnt := uint32(ent.count)
			s := key & mask
			for {
				c := counts[s]
				if c == 0 {
					keys[s] = key
					counts[s] = ucnt
					count++
					break
				}
				if keys[s] == key {
					sum := uint64(c) + uint64(ucnt)
					if sum >= math.MaxUint32-1 {
						return errCensusWide64
					}
					counts[s] = uint32(sum)
					break
				}
				s = (s + 1) & mask
			}
		}
		t.count = count
		if j < m {
			if !t.grow(budget) {
				if t.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
			mask = t.mask
			keys = t.keys
			counts = t.counts
			growAt = t.growAt
		}
	}
	return nil
}

func (t *radixCensusL2SubTable) add(key uint64, cnt uint64, budget int64) error {
	if cnt == 0 {
		return nil
	}
	if cnt >= math.MaxUint32-1 {
		return errCensusWide64
	}
	ucnt := uint32(cnt)
	mask := t.mask
	keys := t.keys
	counts := t.counts
	s := key & mask
	for {
		c := counts[s]
		if c == 0 {
			if t.count >= t.growAt {
				if !t.grow(budget) {
					if t.memExceeded {
						return errCensusMemExceeded
					}
					return errCensusOverflow
				}
				return t.add(key, cnt, budget)
			}
			keys[s] = key
			counts[s] = ucnt
			t.count++
			return nil
		}
		if keys[s] == key {
			sum := uint64(c) + uint64(ucnt)
			if sum >= math.MaxUint32-1 {
				return errCensusWide64
			}
			counts[s] = uint32(sum)
			return nil
		}
		s = (s + 1) & mask
	}
}

func (t *radixCensusL2SubTable) mergeTopKInto(keep int, top *[]radixFlatK64Slot, nextU *uint64) {
	if t.count == 0 || keep <= 0 {
		return
	}
	keys := t.keys
	counts := t.counts
	h := *top
	nu := *nextU
	i := 0
	for ; i < len(counts) && len(h) < keep; i++ {
		c := counts[i]
		if c == 0 {
			continue
		}
		h = append(h, radixFlatK64Slot{key: keys[i], count: uint64(c)})
		idx := len(h) - 1
		for idx > 0 {
			p := (idx - 1) >> 1
			if h[idx].count >= h[p].count {
				break
			}
			h[idx], h[p] = h[p], h[idx]
			idx = p
		}
	}
	if len(h) == keep {
		minTop := h[0].count
		n := len(h)
		if nu < math.MaxUint32 {
			nu32 := uint32(nu)
			for ; i < len(counts); i++ {
				c32 := counts[i]
				if c32 <= nu32 {
					continue
				}
				c := uint64(c32)
				if c > minTop {
					if minTop > nu {
						nu = minTop
						if nu < math.MaxUint32 {
							nu32 = uint32(nu)
						} else {
							nu32 = math.MaxUint32
						}
					}
					h[0] = radixFlatK64Slot{key: keys[i], count: c}
					idx := 0
					for {
						l := (idx << 1) + 1
						if l >= n {
							break
						}
						best := l
						if r := l + 1; r < n && h[r].count < h[l].count {
							best = r
						}
						if h[idx].count <= h[best].count {
							break
						}
						h[idx], h[best] = h[best], h[idx]
						idx = best
					}
					minTop = h[0].count
				} else {
					nu = c
					nu32 = c32
				}
			}
		}
	}
	*top = h
	*nextU = nu
}

const (
	radixCensusBitFilterMinBits = 1 << 18 // 262,144 bits = 32 KiB per bitset (64 KiB total)
	radixCensusBitFilterMaxBits = 1 << 21 // 2,097,152 bits = 256 KiB per bitset (512 KiB total)
)

// radixCensusBitFilter implements a 2-pass L2-resident exact duplicate filter
// for large in-memory partitions (rc >= 32K).
//
// Pass 1 sets seen1[h & mask] on first occurrence and seen2[h & mask] on any
// collision or pre-aggregated record (rowCnt > 1), touching only a 256 KiB
// private-L2-resident bitset (zero DRAM scatter writes).
//
// Pass 2 skips every record with seen2[h & mask] == 0 (100% mathematically
// proven exact COUNT(*)=1 singleton!) and inserts only seen2==1 candidates
// into a compact L2-resident radixCensusL2SubTable pre-sized from seen2Bits.
// If seen2Bits == 0 after Pass 1, Pass 2 is skipped completely.
type radixCensusBitFilter struct {
	seen1        []uint64
	seen2        []uint64
	bitMask      uint64
	seen2Bits    int64
	seen2Dirty   bool
	singletonCnt int64
	totalRows    int64
	wordsScratch []uint64
	reserved     int64
}

var radixCensusBitFilterPool = sync.Pool{
	New: func() any {
		return &radixCensusBitFilter{}
	},
}

func acquireRadixCensusBitFilter() *radixCensusBitFilter {
	bf := radixCensusBitFilterPool.Get().(*radixCensusBitFilter)
	bf.reserved = 0
	return bf
}

func releaseRadixCensusBitFilter(bf *radixCensusBitFilter, mem *radixCensusMemTracker) {
	if bf == nil {
		return
	}
	if bf.reserved > 0 && mem != nil {
		mem.release(bf.reserved)
	}
	bf.reserved = 0
	const maxPoolWords = radixCensusBitFilterMaxBits >> 6
	if cap(bf.seen1) > maxPoolWords {
		bf.seen1 = nil
	}
	if cap(bf.seen2) > maxPoolWords {
		bf.seen2 = nil
		bf.seen2Dirty = false
	}
	if cap(bf.wordsScratch) > 1<<18 {
		bf.wordsScratch = nil
	} else {
		bf.wordsScratch = bf.wordsScratch[:0]
	}
	radixCensusBitFilterPool.Put(bf)
}

func (bf *radixCensusBitFilter) release(mem *radixCensusMemTracker) {
	if bf == nil {
		return
	}
	bf.seen1 = nil
	bf.seen2 = nil
	bf.wordsScratch = nil
	bf.seen2Dirty = false
	if bf.reserved > 0 && mem != nil {
		mem.release(bf.reserved)
	}
	bf.reserved = 0
}

func (bf *radixCensusBitFilter) prepare(rc int64, budget int64, mem *radixCensusMemTracker) bool {
	numBits := uint64(radixCensusBitFilterMinBits)
	target := uint64(rc) * 8
	for numBits < target && numBits < radixCensusBitFilterMaxBits {
		numBits <<= 1
	}
	if budget > 0 {
		for numBits > radixCensusBitFilterMinBits && int64(numBits>>3)*2+(256<<10) > budget {
			numBits >>= 1
		}
		if int64(numBits>>3)*2+(256<<10) > budget {
			bf.release(mem)
			return false
		}
	}
	numWords := int(numBits >> 6)
	wantPairBytes := int64(numWords) * 16

	var wordsBytes int64
	if cap(bf.wordsScratch) > 0 {
		if budget > 0 && int64(cap(bf.wordsScratch))*8 > budget/4 {
			bf.wordsScratch = nil
		} else {
			wordsBytes = int64(cap(bf.wordsScratch)) * 8
		}
	}

	reuse := cap(bf.seen1) >= numWords && cap(bf.seen2) >= numWords &&
		(budget <= 0 || int64(cap(bf.seen1)+cap(bf.seen2))*8 <= wantPairBytes*2)
	var pairNeedBytes int64
	if reuse {
		pairNeedBytes = int64(cap(bf.seen1)+cap(bf.seen2)) * 8
	} else {
		bf.seen1 = nil
		bf.seen2 = nil
		bf.seen2Dirty = false
		pairNeedBytes = wantPairBytes
	}
	totalNeed := pairNeedBytes + wordsBytes
	if budget > 0 && totalNeed+(256<<10) > budget {
		bf.wordsScratch = nil
		wordsBytes = 0
		if reuse && pairNeedBytes+(256<<10) > budget {
			bf.seen1 = nil
			bf.seen2 = nil
			bf.seen2Dirty = false
			reuse = false
			pairNeedBytes = wantPairBytes
		}
		totalNeed = pairNeedBytes
		if totalNeed+(256<<10) > budget {
			bf.release(mem)
			return false
		}
	}
	if mem != nil {
		if totalNeed > bf.reserved {
			if !mem.tryReserve(totalNeed - bf.reserved) {
				bf.release(mem)
				return false
			}
			bf.reserved = totalNeed
		} else if totalNeed < bf.reserved {
			mem.release(bf.reserved - totalNeed)
			bf.reserved = totalNeed
		}
	}
	if reuse {
		bf.seen1 = bf.seen1[:numWords]
		bf.seen2 = bf.seen2[:numWords]
		clear(bf.seen1)
		if bf.seen2Dirty {
			clear(bf.seen2)
		}
	} else {
		bf.seen1 = make([]uint64, numWords)
		bf.seen2 = make([]uint64, numWords)
	}
	bf.bitMask = numBits - 1
	bf.seen2Bits = 0
	bf.seen2Dirty = false
	bf.singletonCnt = 0
	bf.totalRows = 0
	return true
}

func (bf *radixCensusBitFilter) markChunkInt64Pair(
	ctx context.Context,
	chunk []byte,
	fixedW int,
	preFlag byte,
	preFixedW int,
	allowPackedI32 bool,
	keep int,
	samples *[]uint64,
	mem *radixCensusMemTracker,
) error {
	if len(chunk) == 0 {
		return nil
	}
	words, err := chunkAsUint64WordsBudgeted(chunk, &bf.wordsScratch,
		func(delta int64) error {
			if mem == nil {
				return nil
			}
			if !mem.tryReserve(delta) {
				return errCensusMemExceeded
			}
			bf.reserved += delta
			return nil
		},
		func(delta int64) {
			if mem == nil || delta <= 0 {
				return
			}
			mem.release(delta)
			bf.reserved -= delta
		},
	)
	if err != nil {
		return err
	}
	seen1 := bf.seen1
	seen2 := bf.seen2
	bitMask := bf.bitMask
	seen2Bits := bf.seen2Bits
	totalRows := bf.totalRows
	samp := *samples
	wn := len(words)
	wi := 0
	rowIter := 0
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF
	const wantPackedHi = uint64(radixPackedI32PairFlag) << 56
	for wi < wn {
		if allowPackedI32 {
			for wi+8*4 <= wn {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.seen2Bits = seen2Bits
						bf.totalRows = totalRows
						*samples = samp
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
				if ((h0^wantPackedHi)|(h1^wantPackedHi)|(h2^wantPackedHi)|(h3^wantPackedHi)|(h4^wantPackedHi)|(h5^wantPackedHi)|(h6^wantPackedHi)|(h7^wantPackedHi))>>56 != 0 {
					break
				}
				rowIter += 8
				totalRows += 8
				keys := [8]uint64{
					h0 & radixHashPayloadMask, h1 & radixHashPayloadMask, h2 & radixHashPayloadMask, h3 & radixHashPayloadMask,
					h4 & radixHashPayloadMask, h5 & radixHashPayloadMask, h6 & radixHashPayloadMask, h7 & radixHashPayloadMask,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					if len(samp) < keep {
						samp = append(samp, key)
					}
					idx := key & bitMask
					w := idx >> 6
					b := uint64(1) << (idx & 63)
					v := seen1[w]
					if v&b == 0 {
						seen1[w] = v | b
					} else {
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				}
				wi += 8 * 4
			}
		}
		if fixedW == 5 {
			for wi+8*5 <= wn {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.seen2Bits = seen2Bits
						bf.totalRows = totalRows
						*samples = samp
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
				totalRows += 8
				hdrs := [8]uint64{h0, h1, h2, h3, h4, h5, h6, h7}
				for k := 0; k < 8; k++ {
					key := hdrs[k]
					if len(samp) < keep {
						samp = append(samp, key)
					}
					idx := key & bitMask
					w := idx >> 6
					b := uint64(1) << (idx & 63)
					v := seen1[w]
					if v&b == 0 {
						seen1[w] = v | b
					} else {
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				}
				wi += 8 * 5
			}
		}
		if wi >= wn {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				bf.seen2Bits = seen2Bits
				bf.totalRows = totalRows
				*samples = samp
				return err
			}
		}
		rowIter++
		hdr := words[wi]
		hf := uint8(hdr >> 56)
		if allowPackedI32 && hf == radixPackedI32PairFlag {
			_ = words[wi+3]
			wi += 4
			key := hdr & radixHashPayloadMask
			totalRows++
			if len(samp) < keep {
				samp = append(samp, key)
			}
			idx := key & bitMask
			w := idx >> 6
			b := uint64(1) << (idx & 63)
			v := seen1[w]
			if v&b == 0 {
				seen1[w] = v | b
			} else {
				v2 := seen2[w]
				if v2&b == 0 {
					seen2[w] = v2 | b
					seen2Bits++
				}
			}
			continue
		}
		var rowCnt int64 = 1
		if preFlag != 0 && hf&preFlag != 0 {
			_ = words[wi+preFixedW-1]
			rowCnt = int64(words[wi+3])
			wi += preFixedW
		} else {
			_ = words[wi+fixedW-1]
			wi += fixedW
		}
		if rowCnt <= 0 {
			continue
		}
		key := hdr & keyMaskBits
		totalRows++
		idx := key & bitMask
		w := idx >> 6
		b := uint64(1) << (idx & 63)
		if rowCnt == 1 {
			if len(samp) < keep {
				samp = append(samp, key)
			}
			v := seen1[w]
			if v&b == 0 {
				seen1[w] = v | b
			} else {
				v2 := seen2[w]
				if v2&b == 0 {
					seen2[w] = v2 | b
					seen2Bits++
				}
			}
		} else {
			seen1[w] |= b
			v2 := seen2[w]
			if v2&b == 0 {
				seen2[w] = v2 | b
				seen2Bits++
			}
		}
	}
	bf.seen2Bits = seen2Bits
	if seen2Bits > 0 {
		bf.seen2Dirty = true
	}
	bf.totalRows = totalRows
	*samples = samp
	return nil
}

func (bf *radixCensusBitFilter) filterChunkInt64Pair(
	ctx context.Context,
	chunk []byte,
	fixedW int,
	preFlag byte,
	preFixedW int,
	allowPackedI32 bool,
	keep int,
	samples *[]uint64,
	subTbl *radixCensusL2SubTable,
	wideTbl *radixPartCensusTable,
	budget int64,
	mem *radixCensusMemTracker,
) error {
	if len(chunk) == 0 {
		return nil
	}
	words, err := chunkAsUint64WordsBudgeted(chunk, &bf.wordsScratch,
		func(delta int64) error {
			if mem == nil {
				return nil
			}
			if !mem.tryReserve(delta) {
				return errCensusMemExceeded
			}
			bf.reserved += delta
			return nil
		},
		func(delta int64) {
			if mem == nil || delta <= 0 {
				return
			}
			mem.release(delta)
			bf.reserved -= delta
		},
	)
	if err != nil {
		return err
	}
	seen2 := bf.seen2
	bitMask := bf.bitMask
	singletons := bf.singletonCnt
	samp := *samples
	wn := len(words)
	wi := 0
	rowIter := 0
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF
	const wantPackedHi = uint64(radixPackedI32PairFlag) << 56
	addKey := func(key uint64, cnt uint64) error {
		if wideTbl != nil {
			if !wideTbl.add(key, cnt, budget) {
				if wideTbl.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
			return nil
		}
		return subTbl.add(key, cnt, budget)
	}
	for wi < wn {
		if allowPackedI32 {
			for wi+8*4 <= wn {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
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
				if ((h0^wantPackedHi)|(h1^wantPackedHi)|(h2^wantPackedHi)|(h3^wantPackedHi)|(h4^wantPackedHi)|(h5^wantPackedHi)|(h6^wantPackedHi)|(h7^wantPackedHi))>>56 != 0 {
					break
				}
				rowIter += 8
				keys := [8]uint64{
					h0 & radixHashPayloadMask, h1 & radixHashPayloadMask, h2 & radixHashPayloadMask, h3 & radixHashPayloadMask,
					h4 & radixHashPayloadMask, h5 & radixHashPayloadMask, h6 & radixHashPayloadMask, h7 & radixHashPayloadMask,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					idx := key & bitMask
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, 1); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				wi += 8 * 4
			}
		}
		if fixedW == 5 {
			for wi+8*5 <= wn {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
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
				hdrs := [8]uint64{h0, h1, h2, h3, h4, h5, h6, h7}
				for k := 0; k < 8; k++ {
					key := hdrs[k]
					idx := key & bitMask
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, 1); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				wi += 8 * 5
			}
		}
		if wi >= wn {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				bf.singletonCnt = singletons
				*samples = samp
				return err
			}
		}
		rowIter++
		hdr := words[wi]
		hf := uint8(hdr >> 56)
		if allowPackedI32 && hf == radixPackedI32PairFlag {
			_ = words[wi+3]
			wi += 4
			key := hdr & radixHashPayloadMask
			idx := key & bitMask
			if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
				singletons++
				if len(samp) < keep {
					samp = append(samp, key)
				}
				continue
			}
			if err := addKey(key, 1); err != nil {
				bf.singletonCnt = singletons
				*samples = samp
				return err
			}
			continue
		}
		var rowCnt int64 = 1
		if preFlag != 0 && hf&preFlag != 0 {
			_ = words[wi+preFixedW-1]
			rowCnt = int64(words[wi+3])
			wi += preFixedW
		} else {
			_ = words[wi+fixedW-1]
			wi += fixedW
		}
		if rowCnt <= 0 {
			continue
		}
		key := hdr & keyMaskBits
		idx := key & bitMask
		if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
			singletons++
			if len(samp) < keep {
				samp = append(samp, key)
			}
			continue
		}
		if err := addKey(key, uint64(rowCnt)); err != nil {
			bf.singletonCnt = singletons
			*samples = samp
			return err
		}
	}
	bf.singletonCnt = singletons
	*samples = samp
	return nil
}

func (bf *radixCensusBitFilter) markChunkI64I64Str(
	ctx context.Context,
	chunk []byte,
	preFlag byte,
	allowDictRef bool,
	keep int,
	samples *[]uint64,
) error {
	if len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	seen1 := bf.seen1
	seen2 := bf.seen2
	bitMask := bf.bitMask
	seen2Bits := bf.seen2Bits
	totalRows := bf.totalRows
	samp := *samples
	rowIter := 0
	const keyMaskBits uint64 = 0x07FFFFFFFFFFFFFF
	dictBit := uint64(radixDictRefFlag) << 56
	preBit := uint64(preFlag) << 56
	rawCheckMask := dictBit | preBit
	for pos < n {
		if allowDictRef && radixNativeLE {
			for pos+8*32 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.seen2Bits = seen2Bits
						bf.totalRows = totalRows
						*samples = samp
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 32))
				h2 := *(*uint64)(unsafe.Add(base, 64))
				h3 := *(*uint64)(unsafe.Add(base, 96))
				h4 := *(*uint64)(unsafe.Add(base, 128))
				h5 := *(*uint64)(unsafe.Add(base, 160))
				h6 := *(*uint64)(unsafe.Add(base, 192))
				h7 := *(*uint64)(unsafe.Add(base, 224))
				if ((h0^dictBit)|(h1^dictBit)|(h2^dictBit)|(h3^dictBit)|(h4^dictBit)|(h5^dictBit)|(h6^dictBit)|(h7^dictBit))&rawCheckMask != 0 {
					break
				}
				rowIter += 8
				totalRows += 8
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					if len(samp) < keep {
						samp = append(samp, key)
					}
					idx := key & bitMask
					w := idx >> 6
					b := uint64(1) << (idx & 63)
					v := seen1[w]
					if v&b == 0 {
						seen1[w] = v | b
					} else {
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				}
				pos += 8 * 32
			}
			for preFlag != 0 && pos+8*40 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.seen2Bits = seen2Bits
						bf.totalRows = totalRows
						*samples = samp
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 40))
				h2 := *(*uint64)(unsafe.Add(base, 80))
				h3 := *(*uint64)(unsafe.Add(base, 120))
				h4 := *(*uint64)(unsafe.Add(base, 160))
				h5 := *(*uint64)(unsafe.Add(base, 200))
				h6 := *(*uint64)(unsafe.Add(base, 240))
				h7 := *(*uint64)(unsafe.Add(base, 280))
				if (h0&h1&h2&h3&h4&h5&h6&h7)&rawCheckMask != rawCheckMask {
					break
				}
				cnts := [8]int64{
					*(*int64)(unsafe.Add(base, 24)),
					*(*int64)(unsafe.Add(base, 64)),
					*(*int64)(unsafe.Add(base, 104)),
					*(*int64)(unsafe.Add(base, 144)),
					*(*int64)(unsafe.Add(base, 184)),
					*(*int64)(unsafe.Add(base, 224)),
					*(*int64)(unsafe.Add(base, 264)),
					*(*int64)(unsafe.Add(base, 304)),
				}
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				rowIter += 8
				for k := 0; k < 8; k++ {
					rc := cnts[k]
					if rc <= 0 {
						continue
					}
					totalRows++
					key := keys[k]
					idx := key & bitMask
					w := idx >> 6
					b := uint64(1) << (idx & 63)
					if rc == 1 {
						if len(samp) < keep {
							samp = append(samp, key)
						}
						v := seen1[w]
						if v&b == 0 {
							seen1[w] = v | b
						} else {
							v2 := seen2[w]
							if v2&b == 0 {
								seen2[w] = v2 | b
								seen2Bits++
							}
						}
					} else {
						seen1[w] |= b
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				}
				pos += 8 * 40
			}
			for pos+40 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.seen2Bits = seen2Bits
						bf.totalRows = totalRows
						*samples = samp
						return err
					}
				}
				ptr := unsafe.Add(chunkBase, uintptr(pos))
				hdr := *(*uint64)(ptr)
				if hdr&dictBit == 0 {
					break
				}
				key := hdr & keyMaskBits
				idx := key & bitMask
				w := idx >> 6
				b := uint64(1) << (idx & 63)
				if preFlag != 0 && hdr&preBit != 0 {
					rc := *(*int64)(unsafe.Add(ptr, 24))
					pos += 40
					rowIter++
					if rc <= 0 {
						continue
					}
					totalRows++
					if rc == 1 {
						if len(samp) < keep {
							samp = append(samp, key)
						}
						v := seen1[w]
						if v&b == 0 {
							seen1[w] = v | b
						} else {
							v2 := seen2[w]
							if v2&b == 0 {
								seen2[w] = v2 | b
								seen2Bits++
							}
						}
					} else {
						seen1[w] |= b
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				} else {
					pos += 32
					rowIter++
					totalRows++
					if len(samp) < keep {
						samp = append(samp, key)
					}
					v := seen1[w]
					if v&b == 0 {
						seen1[w] = v | b
					} else {
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				}
			}
		}
		if pos >= n {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				bf.seen2Bits = seen2Bits
				bf.totalRows = totalRows
				*samples = samp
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
		if rowCnt <= 0 {
			continue
		}
		totalRows++
		key := hdr & keyMaskBits
		idx := key & bitMask
		w := idx >> 6
		b := uint64(1) << (idx & 63)
		if rowCnt == 1 {
			if len(samp) < keep {
				samp = append(samp, key)
			}
			v := seen1[w]
			if v&b == 0 {
				seen1[w] = v | b
			} else {
				v2 := seen2[w]
				if v2&b == 0 {
					seen2[w] = v2 | b
					seen2Bits++
				}
			}
		} else {
			seen1[w] |= b
			v2 := seen2[w]
			if v2&b == 0 {
				seen2[w] = v2 | b
				seen2Bits++
			}
		}
	}
	bf.seen2Bits = seen2Bits
	if seen2Bits > 0 {
		bf.seen2Dirty = true
	}
	bf.totalRows = totalRows
	*samples = samp
	return nil
}

func (bf *radixCensusBitFilter) filterChunkI64I64Str(
	ctx context.Context,
	chunk []byte,
	preFlag byte,
	allowDictRef bool,
	keep int,
	samples *[]uint64,
	subTbl *radixCensusL2SubTable,
	wideTbl *radixPartCensusTable,
	budget int64,
) error {
	if len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	seen2 := bf.seen2
	bitMask := bf.bitMask
	singletons := bf.singletonCnt
	samp := *samples
	rowIter := 0
	const keyMaskBits uint64 = 0x07FFFFFFFFFFFFFF
	dictBit := uint64(radixDictRefFlag) << 56
	preBit := uint64(preFlag) << 56
	rawCheckMask := dictBit | preBit
	addKey := func(key uint64, cnt uint64) error {
		if wideTbl != nil {
			if !wideTbl.add(key, cnt, budget) {
				if wideTbl.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
			return nil
		}
		return subTbl.add(key, cnt, budget)
	}
	for pos < n {
		if allowDictRef && radixNativeLE {
			for pos+8*32 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 32))
				h2 := *(*uint64)(unsafe.Add(base, 64))
				h3 := *(*uint64)(unsafe.Add(base, 96))
				h4 := *(*uint64)(unsafe.Add(base, 128))
				h5 := *(*uint64)(unsafe.Add(base, 160))
				h6 := *(*uint64)(unsafe.Add(base, 192))
				h7 := *(*uint64)(unsafe.Add(base, 224))
				if ((h0^dictBit)|(h1^dictBit)|(h2^dictBit)|(h3^dictBit)|(h4^dictBit)|(h5^dictBit)|(h6^dictBit)|(h7^dictBit))&rawCheckMask != 0 {
					break
				}
				rowIter += 8
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					idx := key & bitMask
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, 1); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				pos += 8 * 32
			}
			for preFlag != 0 && pos+8*40 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 40))
				h2 := *(*uint64)(unsafe.Add(base, 80))
				h3 := *(*uint64)(unsafe.Add(base, 120))
				h4 := *(*uint64)(unsafe.Add(base, 160))
				h5 := *(*uint64)(unsafe.Add(base, 200))
				h6 := *(*uint64)(unsafe.Add(base, 240))
				h7 := *(*uint64)(unsafe.Add(base, 280))
				if (h0&h1&h2&h3&h4&h5&h6&h7)&rawCheckMask != rawCheckMask {
					break
				}
				cnts := [8]int64{
					*(*int64)(unsafe.Add(base, 24)),
					*(*int64)(unsafe.Add(base, 64)),
					*(*int64)(unsafe.Add(base, 104)),
					*(*int64)(unsafe.Add(base, 144)),
					*(*int64)(unsafe.Add(base, 184)),
					*(*int64)(unsafe.Add(base, 224)),
					*(*int64)(unsafe.Add(base, 264)),
					*(*int64)(unsafe.Add(base, 304)),
				}
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				rowIter += 8
				for k := 0; k < 8; k++ {
					rc := cnts[k]
					if rc <= 0 {
						continue
					}
					key := keys[k]
					idx := key & bitMask
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, uint64(rc)); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				pos += 8 * 40
			}
			for pos+40 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				ptr := unsafe.Add(chunkBase, uintptr(pos))
				hdr := *(*uint64)(ptr)
				if hdr&dictBit == 0 {
					break
				}
				key := hdr & keyMaskBits
				idx := key & bitMask
				if preFlag != 0 && hdr&preBit != 0 {
					rc := *(*int64)(unsafe.Add(ptr, 24))
					pos += 40
					rowIter++
					if rc <= 0 {
						continue
					}
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, uint64(rc)); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				} else {
					pos += 32
					rowIter++
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, 1); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
			}
		}
		if pos >= n {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				bf.singletonCnt = singletons
				*samples = samp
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
		if rowCnt <= 0 {
			continue
		}
		key := hdr & keyMaskBits
		idx := key & bitMask
		if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
			singletons++
			if len(samp) < keep {
				samp = append(samp, key)
			}
			continue
		}
		if err := addKey(key, uint64(rowCnt)); err != nil {
			bf.singletonCnt = singletons
			*samples = samp
			return err
		}
	}
	bf.singletonCnt = singletons
	*samples = samp
	return nil
}

func (bf *radixCensusBitFilter) markChunkI64Str(
	ctx context.Context,
	chunk []byte,
	preFlag byte,
	allowDictRef bool,
	keep int,
	samples *[]uint64,
) error {
	if len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	seen1 := bf.seen1
	seen2 := bf.seen2
	bitMask := bf.bitMask
	seen2Bits := bf.seen2Bits
	totalRows := bf.totalRows
	samp := *samples
	rowIter := 0
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF
	dictBit := uint64(radixDictRefFlag) << 56
	preBit := uint64(preFlag) << 56
	rawCheckMask := dictBit | preBit
	for pos < n {
		if allowDictRef && radixNativeLE {
			for pos+8*24 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.seen2Bits = seen2Bits
						bf.totalRows = totalRows
						*samples = samp
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 24))
				h2 := *(*uint64)(unsafe.Add(base, 48))
				h3 := *(*uint64)(unsafe.Add(base, 72))
				h4 := *(*uint64)(unsafe.Add(base, 96))
				h5 := *(*uint64)(unsafe.Add(base, 120))
				h6 := *(*uint64)(unsafe.Add(base, 144))
				h7 := *(*uint64)(unsafe.Add(base, 168))
				if ((h0^dictBit)|(h1^dictBit)|(h2^dictBit)|(h3^dictBit)|(h4^dictBit)|(h5^dictBit)|(h6^dictBit)|(h7^dictBit))&rawCheckMask != 0 {
					break
				}
				rowIter += 8
				totalRows += 8
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					if len(samp) < keep {
						samp = append(samp, key)
					}
					idx := key & bitMask
					w := idx >> 6
					b := uint64(1) << (idx & 63)
					v := seen1[w]
					if v&b == 0 {
						seen1[w] = v | b
					} else {
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				}
				pos += 8 * 24
			}
			for pos+32 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.seen2Bits = seen2Bits
						bf.totalRows = totalRows
						*samples = samp
						return err
					}
				}
				ptr := unsafe.Add(chunkBase, uintptr(pos))
				hdr := *(*uint64)(ptr)
				if hdr&dictBit == 0 {
					break
				}
				key := hdr & keyMaskBits
				idx := key & bitMask
				w := idx >> 6
				b := uint64(1) << (idx & 63)
				if preFlag != 0 && hdr&preBit != 0 {
					rc := *(*int64)(unsafe.Add(ptr, 16))
					pos += 32
					rowIter++
					if rc <= 0 {
						continue
					}
					totalRows++
					if rc == 1 {
						if len(samp) < keep {
							samp = append(samp, key)
						}
						v := seen1[w]
						if v&b == 0 {
							seen1[w] = v | b
						} else {
							v2 := seen2[w]
							if v2&b == 0 {
								seen2[w] = v2 | b
								seen2Bits++
							}
						}
					} else {
						seen1[w] |= b
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				} else {
					pos += 24
					rowIter++
					totalRows++
					if len(samp) < keep {
						samp = append(samp, key)
					}
					v := seen1[w]
					if v&b == 0 {
						seen1[w] = v | b
					} else {
						v2 := seen2[w]
						if v2&b == 0 {
							seen2[w] = v2 | b
							seen2Bits++
						}
					}
				}
			}
		}
		if pos >= n {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				bf.seen2Bits = seen2Bits
				bf.totalRows = totalRows
				*samples = samp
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
		if rowCnt <= 0 {
			continue
		}
		totalRows++
		key := hdr & keyMaskBits
		idx := key & bitMask
		w := idx >> 6
		b := uint64(1) << (idx & 63)
		if rowCnt == 1 {
			if len(samp) < keep {
				samp = append(samp, key)
			}
			v := seen1[w]
			if v&b == 0 {
				seen1[w] = v | b
			} else {
				v2 := seen2[w]
				if v2&b == 0 {
					seen2[w] = v2 | b
					seen2Bits++
				}
			}
		} else {
			seen1[w] |= b
			v2 := seen2[w]
			if v2&b == 0 {
				seen2[w] = v2 | b
				seen2Bits++
			}
		}
	}
	bf.seen2Bits = seen2Bits
	if seen2Bits > 0 {
		bf.seen2Dirty = true
	}
	bf.totalRows = totalRows
	*samples = samp
	return nil
}

func (bf *radixCensusBitFilter) filterChunkI64Str(
	ctx context.Context,
	chunk []byte,
	preFlag byte,
	allowDictRef bool,
	keep int,
	samples *[]uint64,
	subTbl *radixCensusL2SubTable,
	wideTbl *radixPartCensusTable,
	budget int64,
) error {
	if len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	seen2 := bf.seen2
	bitMask := bf.bitMask
	singletons := bf.singletonCnt
	samp := *samples
	rowIter := 0
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF
	dictBit := uint64(radixDictRefFlag) << 56
	preBit := uint64(preFlag) << 56
	rawCheckMask := dictBit | preBit
	addKey := func(key uint64, cnt uint64) error {
		if wideTbl != nil {
			if !wideTbl.add(key, cnt, budget) {
				if wideTbl.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
			return nil
		}
		return subTbl.add(key, cnt, budget)
	}
	for pos < n {
		if allowDictRef && radixNativeLE {
			for pos+8*24 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 24))
				h2 := *(*uint64)(unsafe.Add(base, 48))
				h3 := *(*uint64)(unsafe.Add(base, 72))
				h4 := *(*uint64)(unsafe.Add(base, 96))
				h5 := *(*uint64)(unsafe.Add(base, 120))
				h6 := *(*uint64)(unsafe.Add(base, 144))
				h7 := *(*uint64)(unsafe.Add(base, 168))
				if ((h0^dictBit)|(h1^dictBit)|(h2^dictBit)|(h3^dictBit)|(h4^dictBit)|(h5^dictBit)|(h6^dictBit)|(h7^dictBit))&rawCheckMask != 0 {
					break
				}
				rowIter += 8
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					idx := key & bitMask
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, 1); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				pos += 8 * 24
			}
			for pos+32 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
				ptr := unsafe.Add(chunkBase, uintptr(pos))
				hdr := *(*uint64)(ptr)
				if hdr&dictBit == 0 {
					break
				}
				key := hdr & keyMaskBits
				idx := key & bitMask
				if preFlag != 0 && hdr&preBit != 0 {
					rc := *(*int64)(unsafe.Add(ptr, 16))
					pos += 32
					rowIter++
					if rc <= 0 {
						continue
					}
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, uint64(rc)); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				} else {
					pos += 24
					rowIter++
					if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
						singletons++
						if len(samp) < keep {
							samp = append(samp, key)
						}
						continue
					}
					if err := addKey(key, 1); err != nil {
						bf.singletonCnt = singletons
						*samples = samp
						return err
					}
				}
			}
		}
		if pos >= n {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				bf.singletonCnt = singletons
				*samples = samp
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
		if rowCnt <= 0 {
			continue
		}
		key := hdr & keyMaskBits
		idx := key & bitMask
		if seen2[idx>>6]&(uint64(1)<<(idx&63)) == 0 {
			singletons++
			if len(samp) < keep {
				samp = append(samp, key)
			}
			continue
		}
		if err := addKey(key, uint64(rowCnt)); err != nil {
			bf.singletonCnt = singletons
			*samples = samp
			return err
		}
	}
	bf.singletonCnt = singletons
	*samples = samp
	return nil
}

type radixCensusL2Scratch struct {
	subK         int
	rawBacking   []uint64
	rawSubs      [radixCensusL2MaxSubK][]uint64
	rawOwned     [radixCensusL2MaxSubK]bool
	preSubs      [radixCensusL2MaxSubK][]radixFlatK64Slot
	hasPre       bool
	wordsScratch []uint64
	reserved     int64
}

var radixCensusL2ScratchPool = sync.Pool{
	New: func() any {
		return &radixCensusL2Scratch{}
	},
}

func acquireRadixCensusL2Scratch() *radixCensusL2Scratch {
	l := radixCensusL2ScratchPool.Get().(*radixCensusL2Scratch)
	l.reserved = 0
	l.subK = 0
	l.hasPre = false
	return l
}

func releaseRadixCensusL2Scratch(l *radixCensusL2Scratch, mem *radixCensusMemTracker) {
	if l == nil {
		return
	}
	if l.reserved > 0 && mem != nil {
		mem.release(l.reserved)
	}
	l.reserved = 0
	l.subK = 0
	l.hasPre = false
	if cap(l.rawBacking) > 1<<19 {
		l.rawBacking = nil
	}
	for i := range l.rawSubs {
		l.rawSubs[i] = nil
		l.rawOwned[i] = false
		if cap(l.preSubs[i]) > 1<<14 {
			l.preSubs[i] = nil
		} else {
			l.preSubs[i] = l.preSubs[i][:0]
		}
	}
	if cap(l.wordsScratch) > 1<<18 {
		l.wordsScratch = nil
	} else {
		l.wordsScratch = l.wordsScratch[:0]
	}
	radixCensusL2ScratchPool.Put(l)
}

func (l *radixCensusL2Scratch) release(mem *radixCensusMemTracker) {
	if l == nil {
		return
	}
	l.rawBacking = nil
	for i := range l.rawSubs {
		l.rawSubs[i] = nil
		l.rawOwned[i] = false
		l.preSubs[i] = nil
	}
	l.wordsScratch = nil
	l.subK = 0
	l.hasPre = false
	if l.reserved > 0 && mem != nil {
		mem.release(l.reserved)
	}
	l.reserved = 0
}

func chooseRadixCensusL2SubK(rc int64) int {
	if rc < radixCensusL2MinRows {
		return 0
	}
	subK := 8
	for subK < radixCensusL2MaxSubK && ((rc/int64(subK))*10)/6 > 16384 {
		subK <<= 1
	}
	return subK
}

func (l *radixCensusL2Scratch) prepare(subK int, rc int64, budget int64, mem *radixCensusMemTracker) bool {
	perSub := int(rc/int64(subK)) + int(rc/int64(subK*4)) + 64
	wantRawElems := subK * perSub
	wantRawBytes := int64(wantRawElems) * 8
	// Require sub-bucket buffers + ~192 KiB L2 sub-table to fit within budget.
	if budget > 0 && wantRawBytes+(256<<10) > budget {
		return false
	}
	l.hasPre = false
	// Drop any standalone grown slices from a prior partition.
	for i := 0; i < radixCensusL2MaxSubK; i++ {
		l.rawSubs[i] = nil
		l.rawOwned[i] = false
	}
	var retainedBytes int64
	if cap(l.wordsScratch) > 0 {
		if budget > 0 && int64(cap(l.wordsScratch))*8 > budget/4 {
			l.wordsScratch = nil
		} else {
			retainedBytes += int64(cap(l.wordsScratch)) * 8
		}
	}
	for i := 0; i < radixCensusL2MaxSubK; i++ {
		if i < subK && cap(l.preSubs[i]) > 0 {
			if budget > 0 && int64(cap(l.preSubs[i]))*16 > budget/8 {
				l.preSubs[i] = nil
			} else {
				l.preSubs[i] = l.preSubs[i][:0]
				retainedBytes += int64(cap(l.preSubs[i])) * 16
			}
		} else {
			l.preSubs[i] = nil
		}
	}
	reuseBacking := cap(l.rawBacking) >= wantRawElems && (budget <= 0 || int64(cap(l.rawBacking))*8 <= wantRawBytes*2)
	var backingNeedBytes int64
	if reuseBacking {
		backingNeedBytes = int64(cap(l.rawBacking)) * 8
	} else {
		l.rawBacking = nil
		backingNeedBytes = wantRawBytes
	}
	totalNeed := retainedBytes + backingNeedBytes
	if budget > 0 && totalNeed+(256<<10) > budget {
		// Drop retained preSubs/wordsScratch and retry exact raw allocation.
		l.wordsScratch = nil
		for i := 0; i < subK; i++ {
			l.preSubs[i] = nil
		}
		if reuseBacking && backingNeedBytes+(256<<10) > budget {
			l.rawBacking = nil
			reuseBacking = false
			backingNeedBytes = wantRawBytes
		}
		totalNeed = backingNeedBytes
		if totalNeed+(256<<10) > budget {
			l.release(mem)
			return false
		}
	}
	if mem != nil {
		if totalNeed > l.reserved {
			if !mem.tryReserve(totalNeed - l.reserved) {
				l.release(mem)
				return false
			}
			l.reserved = totalNeed
		} else if totalNeed < l.reserved {
			mem.release(l.reserved - totalNeed)
			l.reserved = totalNeed
		}
	}
	if !reuseBacking {
		l.rawBacking = make([]uint64, wantRawElems)
	} else {
		l.rawBacking = l.rawBacking[:wantRawElems]
	}
	for i := 0; i < subK; i++ {
		off := i * perSub
		l.rawSubs[i] = l.rawBacking[off : off : off+perSub]
	}
	l.subK = subK
	return true
}

func (l *radixCensusL2Scratch) appendRaw(sb uint64, key uint64, mem *radixCensusMemTracker) error {
	s := l.rawSubs[sb]
	if len(s) == cap(s) {
		oldCap := cap(s)
		newCap := oldCap * 2
		if newCap < 256 {
			newCap = 256
		}
		var oldB int64
		if l.rawOwned[sb] {
			oldB = int64(oldCap) * 8
		}
		newB := int64(newCap) * 8
		if mem != nil {
			if !mem.tryReserve(newB) {
				return errCensusMemExceeded
			}
			l.reserved += newB
		}
		ns := make([]uint64, len(s), newCap)
		copy(ns, s)
		s = ns
		l.rawOwned[sb] = true
		if mem != nil && oldB > 0 {
			mem.release(oldB)
			l.reserved -= oldB
		}
	}
	l.rawSubs[sb] = append(s, key)
	return nil
}

func (l *radixCensusL2Scratch) appendPre(sb uint64, key, cnt uint64, mem *radixCensusMemTracker) error {
	l.hasPre = true
	s := l.preSubs[sb]
	if len(s) == cap(s) {
		oldCap := cap(s)
		newCap := oldCap * 2
		if newCap < 64 {
			newCap = 64
		}
		oldB := int64(oldCap) * 16
		newB := int64(newCap) * 16
		if mem != nil {
			if !mem.tryReserve(newB) {
				return errCensusMemExceeded
			}
			l.reserved += newB
		}
		ns := make([]radixFlatK64Slot, len(s), newCap)
		copy(ns, s)
		s = ns
		if mem != nil && oldB > 0 {
			mem.release(oldB)
			l.reserved -= oldB
		}
	}
	l.preSubs[sb] = append(s, radixFlatK64Slot{key: key, count: cnt})
	return nil
}

func (l *radixCensusL2Scratch) syncRawLens(lens *[radixCensusL2MaxSubK]int) {
	for i := 0; i < l.subK; i++ {
		l.rawSubs[i] = l.rawSubs[i][:lens[i]]
	}
}

func (l *radixCensusL2Scratch) growRawCursor(
	sb uint64,
	key uint64,
	ptrs *[radixCensusL2MaxSubK]unsafe.Pointer,
	lens, caps *[radixCensusL2MaxSubK]int,
	mem *radixCensusMemTracker,
) error {
	l.rawSubs[sb] = l.rawSubs[sb][:lens[sb]]
	if err := l.appendRaw(sb, key, mem); err != nil {
		return err
	}
	s := l.rawSubs[sb]
	ptrs[sb] = unsafe.Pointer(unsafe.SliceData(s))
	lens[sb] = len(s)
	caps[sb] = cap(s)
	return nil
}

func (l *radixCensusL2Scratch) scatterChunkInt64Pair(
	ctx context.Context,
	chunk []byte,
	fixedW int,
	preFlag byte,
	preFixedW int,
	allowPackedI32 bool,
	mem *radixCensusMemTracker,
) error {
	if len(chunk) == 0 {
		return nil
	}
	words, err := chunkAsUint64WordsBudgeted(chunk, &l.wordsScratch,
		func(delta int64) error {
			if mem == nil {
				return nil
			}
			if !mem.tryReserve(delta) {
				return errCensusMemExceeded
			}
			l.reserved += delta
			return nil
		},
		func(delta int64) {
			if mem == nil || delta <= 0 {
				return
			}
			mem.release(delta)
			l.reserved -= delta
		},
	)
	if err != nil {
		return err
	}
	wn := len(words)
	wi := 0
	rowIter := 0
	subK := l.subK
	subMask := uint64(subK - 1)
	var ptrs [radixCensusL2MaxSubK]unsafe.Pointer
	var lens [radixCensusL2MaxSubK]int
	var caps [radixCensusL2MaxSubK]int
	for i := 0; i < subK; i++ {
		s := l.rawSubs[i]
		ptrs[i] = unsafe.Pointer(unsafe.SliceData(s))
		lens[i] = len(s)
		caps[i] = cap(s)
	}

	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF
	const wantPackedHi = uint64(radixPackedI32PairFlag) << 56
	for wi < wn {
		if allowPackedI32 {
			for wi+8*4 <= wn {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						l.syncRawLens(&lens)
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
				if ((h0^wantPackedHi)|(h1^wantPackedHi)|(h2^wantPackedHi)|(h3^wantPackedHi)|(h4^wantPackedHi)|(h5^wantPackedHi)|(h6^wantPackedHi)|(h7^wantPackedHi))>>56 != 0 {
					break
				}
				rowIter += 8
				keys := [8]uint64{
					h0 & radixHashPayloadMask, h1 & radixHashPayloadMask, h2 & radixHashPayloadMask, h3 & radixHashPayloadMask,
					h4 & radixHashPayloadMask, h5 & radixHashPayloadMask, h6 & radixHashPayloadMask, h7 & radixHashPayloadMask,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					sb := (key >> radixCensusL2SubShift) & subMask
					n := lens[sb]
					if n < caps[sb] {
						*(*uint64)(unsafe.Add(ptrs[sb], uintptr(n)*8)) = key
						lens[sb] = n + 1
					} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				wi += 8 * 4
			}
		}
		if fixedW == 5 {
			for wi+8*5 <= wn {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						l.syncRawLens(&lens)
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
				hdrs := [8]uint64{h0, h1, h2, h3, h4, h5, h6, h7}
				for k := 0; k < 8; k++ {
					key := hdrs[k]
					sb := (key >> radixCensusL2SubShift) & subMask
					n := lens[sb]
					if n < caps[sb] {
						*(*uint64)(unsafe.Add(ptrs[sb], uintptr(n)*8)) = key
						lens[sb] = n + 1
					} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				wi += 8 * 5
			}
		}
		if wi >= wn {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				l.syncRawLens(&lens)
				return err
			}
		}
		rowIter++
		hdr := words[wi]
		hf := uint8(hdr >> 56)
		if allowPackedI32 && hf == radixPackedI32PairFlag {
			_ = words[wi+3]
			wi += 4
			key := hdr & radixHashPayloadMask
			sb := (key >> radixCensusL2SubShift) & subMask
			n := lens[sb]
			if n < caps[sb] {
				*(*uint64)(unsafe.Add(ptrs[sb], uintptr(n)*8)) = key
				lens[sb] = n + 1
			} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
				l.syncRawLens(&lens)
				return err
			}
			continue
		}
		var rowCnt int64 = 1
		if preFlag != 0 && hf&preFlag != 0 {
			_ = words[wi+preFixedW-1]
			rowCnt = int64(words[wi+3])
			wi += preFixedW
		} else {
			_ = words[wi+fixedW-1]
			wi += fixedW
		}
		if rowCnt <= 0 {
			continue
		}
		key := hdr & keyMaskBits
		sb := (key >> radixCensusL2SubShift) & subMask
		if rowCnt == 1 {
			n := lens[sb]
			if n < caps[sb] {
				*(*uint64)(unsafe.Add(ptrs[sb], uintptr(n)*8)) = key
				lens[sb] = n + 1
			} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
				l.syncRawLens(&lens)
				return err
			}
		} else {
			if err := l.appendPre(sb, key, uint64(rowCnt), mem); err != nil {
				l.syncRawLens(&lens)
				return err
			}
		}
	}
	l.syncRawLens(&lens)
	return nil
}

func (l *radixCensusL2Scratch) scatterChunkI64I64Str(
	ctx context.Context,
	chunk []byte,
	preFlag byte,
	allowDictRef bool,
	mem *radixCensusMemTracker,
) error {
	if len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	rowIter := 0
	subK := l.subK
	subMask := uint64(subK - 1)
	var ptrs [radixCensusL2MaxSubK]unsafe.Pointer
	var lens [radixCensusL2MaxSubK]int
	var caps [radixCensusL2MaxSubK]int
	for i := 0; i < subK; i++ {
		s := l.rawSubs[i]
		ptrs[i] = unsafe.Pointer(unsafe.SliceData(s))
		lens[i] = len(s)
		caps[i] = cap(s)
	}

	const keyMaskBits uint64 = 0x07FFFFFFFFFFFFFF
	dictBit := uint64(radixDictRefFlag) << 56
	preBit := uint64(preFlag) << 56
	rawCheckMask := dictBit | preBit
	for pos < n {
		if allowDictRef && radixNativeLE {
			// Fast 8-lane unrolled loop over contiguous 32B raw dictRef records (Q18!).
			for pos+8*32 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 32))
				h2 := *(*uint64)(unsafe.Add(base, 64))
				h3 := *(*uint64)(unsafe.Add(base, 96))
				h4 := *(*uint64)(unsafe.Add(base, 128))
				h5 := *(*uint64)(unsafe.Add(base, 160))
				h6 := *(*uint64)(unsafe.Add(base, 192))
				h7 := *(*uint64)(unsafe.Add(base, 224))
				if ((h0^dictBit)|(h1^dictBit)|(h2^dictBit)|(h3^dictBit)|(h4^dictBit)|(h5^dictBit)|(h6^dictBit)|(h7^dictBit))&rawCheckMask != 0 {
					break
				}
				rowIter += 8
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					sb := (key >> radixCensusL2SubShift) & subMask
					ln := lens[sb]
					if ln < caps[sb] {
						*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
						lens[sb] = ln + 1
					} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				pos += 8 * 32
			}
			// Fast 8-lane unrolled loop over contiguous 40B preAgg dictRef records (Q18!).
			for preFlag != 0 && pos+8*40 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 40))
				h2 := *(*uint64)(unsafe.Add(base, 80))
				h3 := *(*uint64)(unsafe.Add(base, 120))
				h4 := *(*uint64)(unsafe.Add(base, 160))
				h5 := *(*uint64)(unsafe.Add(base, 200))
				h6 := *(*uint64)(unsafe.Add(base, 240))
				h7 := *(*uint64)(unsafe.Add(base, 280))
				if (h0&h1&h2&h3&h4&h5&h6&h7)&rawCheckMask != rawCheckMask {
					break
				}
				cnts := [8]int64{
					*(*int64)(unsafe.Add(base, 24)),
					*(*int64)(unsafe.Add(base, 64)),
					*(*int64)(unsafe.Add(base, 104)),
					*(*int64)(unsafe.Add(base, 144)),
					*(*int64)(unsafe.Add(base, 184)),
					*(*int64)(unsafe.Add(base, 224)),
					*(*int64)(unsafe.Add(base, 264)),
					*(*int64)(unsafe.Add(base, 304)),
				}
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				rowIter += 8
				for k := 0; k < 8; k++ {
					rc := cnts[k]
					if rc <= 0 {
						continue
					}
					key := keys[k]
					sb := (key >> radixCensusL2SubShift) & subMask
					if rc == 1 {
						ln := lens[sb]
						if ln < caps[sb] {
							*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
							lens[sb] = ln + 1
						} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
							l.syncRawLens(&lens)
							return err
						}
					} else if err := l.appendPre(sb, key, uint64(rc), mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				pos += 8 * 40
			}
			// Fast mixed 32B raw / 40B preAgg dictRef loop using stack cursors.
			for pos+40 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				ptr := unsafe.Add(chunkBase, uintptr(pos))
				hdr := *(*uint64)(ptr)
				if hdr&dictBit == 0 {
					break
				}
				key := hdr & keyMaskBits
				sb := (key >> radixCensusL2SubShift) & subMask
				if preFlag != 0 && hdr&preBit != 0 {
					rc := *(*int64)(unsafe.Add(ptr, 24))
					pos += 40
					rowIter++
					if rc <= 0 {
						continue
					}
					if rc == 1 {
						ln := lens[sb]
						if ln < caps[sb] {
							*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
							lens[sb] = ln + 1
						} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
							l.syncRawLens(&lens)
							return err
						}
					} else if err := l.appendPre(sb, key, uint64(rc), mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				} else {
					pos += 32
					rowIter++
					ln := lens[sb]
					if ln < caps[sb] {
						*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
						lens[sb] = ln + 1
					} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
			}
		}
		if pos >= n {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				l.syncRawLens(&lens)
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
		if rowCnt <= 0 {
			continue
		}
		key := hdr & keyMaskBits
		sb := (key >> radixCensusL2SubShift) & subMask
		if rowCnt == 1 {
			ln := lens[sb]
			if ln < caps[sb] {
				*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
				lens[sb] = ln + 1
			} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
				l.syncRawLens(&lens)
				return err
			}
		} else if err := l.appendPre(sb, key, uint64(rowCnt), mem); err != nil {
			l.syncRawLens(&lens)
			return err
		}
	}
	l.syncRawLens(&lens)
	return nil
}

func (l *radixCensusL2Scratch) scatterChunkI64Str(
	ctx context.Context,
	chunk []byte,
	preFlag byte,
	allowDictRef bool,
	mem *radixCensusMemTracker,
) error {
	if len(chunk) == 0 {
		return nil
	}
	pos := 0
	n := len(chunk)
	chunkBase := unsafe.Pointer(unsafe.SliceData(chunk))
	rowIter := 0
	subK := l.subK
	subMask := uint64(subK - 1)
	var ptrs [radixCensusL2MaxSubK]unsafe.Pointer
	var lens [radixCensusL2MaxSubK]int
	var caps [radixCensusL2MaxSubK]int
	for i := 0; i < subK; i++ {
		s := l.rawSubs[i]
		ptrs[i] = unsafe.Pointer(unsafe.SliceData(s))
		lens[i] = len(s)
		caps[i] = cap(s)
	}

	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF
	dictBit := uint64(radixDictRefFlag) << 56
	preBit := uint64(preFlag) << 56
	rawCheckMask := dictBit | preBit
	for pos < n {
		if allowDictRef && radixNativeLE {
			// Fast 8-lane unrolled loop over contiguous 24B raw dictRef records.
			for pos+8*24 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				base := unsafe.Add(chunkBase, uintptr(pos))
				h0 := *(*uint64)(base)
				h1 := *(*uint64)(unsafe.Add(base, 24))
				h2 := *(*uint64)(unsafe.Add(base, 48))
				h3 := *(*uint64)(unsafe.Add(base, 72))
				h4 := *(*uint64)(unsafe.Add(base, 96))
				h5 := *(*uint64)(unsafe.Add(base, 120))
				h6 := *(*uint64)(unsafe.Add(base, 144))
				h7 := *(*uint64)(unsafe.Add(base, 168))
				if ((h0^dictBit)|(h1^dictBit)|(h2^dictBit)|(h3^dictBit)|(h4^dictBit)|(h5^dictBit)|(h6^dictBit)|(h7^dictBit))&rawCheckMask != 0 {
					break
				}
				rowIter += 8
				keys := [8]uint64{
					h0 & keyMaskBits, h1 & keyMaskBits, h2 & keyMaskBits, h3 & keyMaskBits,
					h4 & keyMaskBits, h5 & keyMaskBits, h6 & keyMaskBits, h7 & keyMaskBits,
				}
				for k := 0; k < 8; k++ {
					key := keys[k]
					sb := (key >> radixCensusL2SubShift) & subMask
					ln := lens[sb]
					if ln < caps[sb] {
						*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
						lens[sb] = ln + 1
					} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				pos += 8 * 24
			}
			for pos+32 <= n {
				if rowIter&4095 == 0 {
					if err := ctx.Err(); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
				ptr := unsafe.Add(chunkBase, uintptr(pos))
				hdr := *(*uint64)(ptr)
				if hdr&dictBit == 0 {
					break
				}
				key := hdr & keyMaskBits
				sb := (key >> radixCensusL2SubShift) & subMask
				if preFlag != 0 && hdr&preBit != 0 {
					rc := *(*int64)(unsafe.Add(ptr, 16))
					pos += 32
					rowIter++
					if rc <= 0 {
						continue
					}
					if rc == 1 {
						ln := lens[sb]
						if ln < caps[sb] {
							*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
							lens[sb] = ln + 1
						} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
							l.syncRawLens(&lens)
							return err
						}
					} else if err := l.appendPre(sb, key, uint64(rc), mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				} else {
					pos += 24
					rowIter++
					ln := lens[sb]
					if ln < caps[sb] {
						*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
						lens[sb] = ln + 1
					} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
						l.syncRawLens(&lens)
						return err
					}
				}
			}
		}
		if pos >= n {
			break
		}
		if rowIter&4095 == 0 {
			if err := ctx.Err(); err != nil {
				l.syncRawLens(&lens)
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
		if rowCnt <= 0 {
			continue
		}
		key := hdr & keyMaskBits
		sb := (key >> radixCensusL2SubShift) & subMask
		if rowCnt == 1 {
			ln := lens[sb]
			if ln < caps[sb] {
				*(*uint64)(unsafe.Add(ptrs[sb], uintptr(ln)*8)) = key
				lens[sb] = ln + 1
			} else if err := l.growRawCursor(sb, key, &ptrs, &lens, &caps, mem); err != nil {
				l.syncRawLens(&lens)
				return err
			}
		} else if err := l.appendPre(sb, key, uint64(rowCnt), mem); err != nil {
			l.syncRawLens(&lens)
			return err
		}
	}
	l.syncRawLens(&lens)
	return nil
}

func (t *radixPartCensusTable) consumeL2SubBucket(raw []uint64, pre []radixFlatK64Slot, budget int64) error {
	mask := t.mask
	slots := t.slots
	count := t.count
	growAt := t.growAt
	i := 0
	n := len(raw)
	for i < n {
		for i < n && count < growAt {
			key := raw[i]
			i++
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
		if i < n {
			if !t.grow(budget) {
				if t.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
			mask = t.mask
			slots = t.slots
			growAt = t.growAt
		}
	}
	j := 0
	m := len(pre)
	for j < m {
		for j < m && count < growAt {
			ent := pre[j]
			j++
			key := ent.key
			ucnt := ent.count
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
		if j < m {
			if !t.grow(budget) {
				if t.memExceeded {
					return errCensusMemExceeded
				}
				return errCensusOverflow
			}
			mask = t.mask
			slots = t.slots
			growAt = t.growAt
		}
	}
	return nil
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
	m.collector.memWaitMu.Lock()
	if m.collector.maxMem > 0 {
		topK := m.topKMem.Load()
		if m.collector.topKMem > topK {
			topK = m.collector.topKMem
		}
		if m.store.LiveMemBytes()+m.collector.activeHTMem.Load()+topK+delta > m.collector.maxMem {
			m.collector.memWaitMu.Unlock()
			return false
		}
	}
	m.collector.activeHTMem.Add(delta)
	m.collector.observePeakMemLocked(m.store.LiveMemBytes() + m.pinnedDictMem)
	m.collector.memWaitMu.Unlock()
	m.reserved.Add(delta)
	return true
}

func (m *radixCensusMemTracker) release(delta int64) {
	if m == nil || delta <= 0 {
		return
	}
	m.reserved.Add(-delta)
	m.collector.releaseActiveMem(delta)
}

func (m *radixCensusMemTracker) releaseAll() {
	if m == nil {
		return
	}
	if rem := m.reserved.Swap(0); rem != 0 {
		m.collector.releaseActiveMem(rem)
	}
}

type radixCensusChunkScratch struct {
	buf      []byte
	reserved int64
}

func (cs *radixCensusChunkScratch) ensure(n int, mem *radixCensusMemTracker) ([]byte, error) {
	if cap(cs.buf) >= n {
		cs.buf = cs.buf[:n]
		return cs.buf, nil
	}
	// Release the old scratch buffer and its reservation BEFORE reserving and
	// allocating the larger buffer so we never exceed maxMem on growth.
	cs.buf = nil
	if cs.reserved > 0 {
		mem.release(cs.reserved)
		cs.reserved = 0
	}
	want := int64(n)
	if !mem.tryReserve(want) {
		return nil, errCensusMemExceeded
	}
	if mem != nil {
		cs.reserved = want
	}
	cs.buf = make([]byte, n)
	return cs.buf, nil
}

func (cs *radixCensusChunkScratch) release(mem *radixCensusMemTracker) {
	cs.buf = nil
	if cs.reserved > 0 {
		mem.release(cs.reserved)
		cs.reserved = 0
	}
}

// forEachCensusChunk streams every packed tuple chunk for partIdx while
// reserving spilled-partition bufio.Reader and scratch-buffer growth against
// mem before allocating.
func forEachCensusChunk(
	store *radixSpillStore,
	partIdx int,
	scratch *radixCensusChunkScratch,
	mem *radixCensusMemTracker,
	fn func(chunk []byte) error,
) error {
	p := &store.parts[partIdx]
	if p.rowCount == 0 {
		return nil
	}
	if !p.spilled {
		for _, ch := range p.chunks {
			if len(ch) == 0 {
				continue
			}
			if err := fn(ch); err != nil {
				return err
			}
		}
		return nil
	}

	preferred := store.spillReaderBufBytes
	if preferred < 16 {
		preferred = 16
	}
	// Budget any additional scratch needed for the largest spilled frame
	// alongside the reader buffer so a buffered reader never crowds out frame
	// scratch and forces an unnecessary census fallback when direct reads fit.
	extraScratch := p.maxSpillChunkBytes - scratch.reserved
	if extraScratch < 0 {
		extraScratch = 0
	}
	candidates := [...]int{preferred, 4096, 1024, 0}
	readerBufBytes := 0
	reservedReader := false
	lastTried := -1
	for _, cand := range candidates {
		if cand > preferred || cand == lastTried {
			continue
		}
		lastTried = cand
		if cand == 0 {
			readerBufBytes = 0
			reservedReader = true
			break
		}
		if mem.tryReserve(int64(cand) + extraScratch) {
			if extraScratch > 0 {
				mem.release(extraScratch)
			}
			readerBufBytes = cand
			reservedReader = true
			break
		}
	}
	if !reservedReader {
		return errCensusMemExceeded
	}
	if readerBufBytes > 0 {
		defer mem.release(int64(readerBufBytes))
	}

	f, err := os.Open(p.spillPath)
	if err != nil {
		return fmt.Errorf("query: open spill partition %d: %w", partIdx, err)
	}
	defer func() { _ = f.Close() }()

	var r io.Reader = f
	if readerBufBytes > 0 {
		r = bufio.NewReaderSize(f, readerBufBytes)
	}
	var (
		hdr              [4]byte
		readPayloadBytes int64
	)
	for {
		_, err := io.ReadFull(r, hdr[:])
		if errors.Is(err, io.EOF) {
			if readPayloadBytes != p.diskBytes {
				return fmt.Errorf("query: truncated spill partition %d: read %d payload bytes, want %d: %w", partIdx, readPayloadBytes, p.diskBytes, io.ErrUnexpectedEOF)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("query: read spill chunk header: %w", err)
		}
		n, err := validateRadixSpillFrameLen(binary.LittleEndian.Uint32(hdr[:]), p.maxSpillChunkBytes)
		if err != nil {
			return err
		}
		if n == 0 {
			continue
		}
		if p.diskBytes-readPayloadBytes < int64(n) {
			return fmt.Errorf("query: corrupt spill partition %d: frame length %d exceeds remaining %d bytes", partIdx, n, p.diskBytes-readPayloadBytes)
		}
		buf, err := scratch.ensure(n, mem)
		if err != nil {
			return err
		}
		if _, err := io.ReadFull(r, buf); err != nil {
			return fmt.Errorf("query: read spill chunk body: %w", err)
		}
		readPayloadBytes += int64(n)
		if err := fn(buf); err != nil {
			return err
		}
	}
}

// unsafeBytesToString returns a non-owning string view over b for read-only
// map lookups while b remains live and unmodified.
func unsafeBytesToString(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}

func valuePayloadAliasedInSlice(v Value, vals []Value) bool {
	if len(v.Bytes) == 0 {
		return false
	}
	vp := unsafe.SliceData(v.Bytes)
	for i := range vals {
		rb := vals[i].Bytes
		if len(rb) > 0 && unsafe.SliceData(rb) == vp && len(v.Bytes) <= len(rb) {
			return true
		}
	}
	return false
}

// radixTopKRowAndOrderBytes computes the owned memory of (row, orderKeys)
// without double-charging string/bytes payloads in orderKeys that alias row
// (or an earlier orderKey).
func radixTopKRowAndOrderBytes(row, orderKeys []Value) int64 {
	b := tupleOwnedBytes(row) + int64(len(orderKeys))*valueElemSize
	for i := range orderKeys {
		v := orderKeys[i]
		b += valueElemSize
		switch v.Kind {
		case KindString, KindBytes, KindObjectID:
			if len(v.Bytes) > 0 && !valuePayloadAliasedInSlice(v, row) && !valuePayloadAliasedInSlice(v, orderKeys[:i]) {
				b += int64(len(v.Bytes))
			}
		case KindArray, KindObject:
			b += ValueApproxBytes(v) - valueElemSize
		}
	}
	return b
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
	chunkScratch *radixCensusChunkScratch,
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
	releaseLocal := func(delta int64) {
		if mem == nil || delta <= 0 {
			return
		}
		localReserved -= delta
		mem.release(delta)
	}
	defer func() {
		if localReserved > 0 {
			mem.release(localReserved)
		}
	}()
	type radixCensusExactEntry struct {
		key   radixCensusExactKey
		count int64
	}
	entrySize := int64(unsafe.Sizeof(radixCensusExactEntry{}))
	if err := reserve(int64(len(wantKeys)) * (56 + entrySize)); err != nil {
		return nil, 0, err
	}
	wantSet := make(map[uint64]struct{}, len(wantKeys))
	for _, k := range wantKeys {
		wantSet[k] = struct{}{}
	}
	exact := make(map[radixCensusExactKey]int, len(wantKeys))
	entries := make([]radixCensusExactEntry, 0, len(wantKeys))
	addExact := func(isNull bool, raw []byte, rowCnt int64) error {
		var lookup radixCensusExactKey
		if isNull {
			lookup = radixCensusExactKey{isNull: true}
		} else {
			lookup = radixCensusExactKey{s: unsafeBytesToString(raw)}
		}
		if idx, exists := exact[lookup]; exists {
			entries[idx].count += rowCnt
			return nil
		}
		if len(entries) == cap(entries) {
			nextCap := cap(entries) * 2
			if nextCap < 8 {
				nextCap = 8
			}
			oldCapBytes := int64(cap(entries)) * entrySize
			if err := reserve(int64(nextCap) * entrySize); err != nil {
				return err
			}
			grown := make([]radixCensusExactEntry, len(entries), nextCap)
			copy(grown, entries)
			entries = grown
			releaseLocal(oldCapBytes)
		}
		if err := reserve(int64(len(raw)) + 64); err != nil {
			return err
		}
		owned := lookup
		if !isNull && len(raw) > 0 {
			owned.s = string(raw)
		}
		exact[owned] = len(entries)
		entries = append(entries, radixCensusExactEntry{key: owned, count: rowCnt})
		return nil
	}
	err := forEachCensusChunk(store, partIdx, chunkScratch, mem, func(chunk []byte) error {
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
				if err := addExact(false, raw, rowCnt); err != nil {
					return err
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
				if hdrFlags&1 != 0 {
					if err := addExact(true, nil, rowCnt); err != nil {
						return err
					}
				} else {
					if err := addExact(false, chunk[sStart:sEnd], rowCnt); err != nil {
						return err
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].key.isNull != entries[j].key.isNull {
			return !entries[i].key.isNull
		}
		return entries[i].key.s < entries[j].key.s
	})

	itemsBaseMem := int64(len(entries)) * int64(unsafe.Sizeof(radixTopKItem{}))
	if err := reserve(itemsBaseMem); err != nil {
		return nil, 0, err
	}
	itemsMem := itemsBaseMem

	partSeq := int64(partIdx) << uint(4*radixMaxRecursiveDepth)
	emptyMeta := RowMeta{}
	items := make([]radixTopKItem, 0, len(entries))
	baseRowOrderBytes := int64(2+len(cp.orderBy)) * 2 * valueElemSize
	for entryIdx, e := range entries {
		k := e.key
		cnt := e.count
		preBytes := baseRowOrderBytes
		if !k.isNull {
			preBytes += int64(len(k.s))
		}
		if err := reserve(preBytes); err != nil {
			return nil, 0, err
		}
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
		memBytes := radixTopKRowAndOrderBytes(row, orderKeys)
		if memBytes > preBytes {
			if err := reserve(memBytes - preBytes); err != nil {
				return nil, 0, err
			}
		} else if memBytes < preBytes {
			releaseLocal(preBytes - memBytes)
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
	chunkScratch *radixCensusChunkScratch,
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
	releaseLocal := func(delta int64) {
		if mem == nil || delta <= 0 {
			return
		}
		localReserved -= delta
		mem.release(delta)
	}
	defer func() {
		if localReserved > 0 {
			mem.release(localReserved)
		}
	}()
	type radixCensusExactI64StrEntry struct {
		key   radixCensusExactI64StrKey
		count int64
	}
	entrySize := int64(unsafe.Sizeof(radixCensusExactI64StrEntry{}))
	if err := reserve(int64(len(wantKeys)) * (64 + entrySize)); err != nil {
		return nil, 0, err
	}
	wantSet := make(map[uint64]struct{}, len(wantKeys))
	for _, k := range wantKeys {
		wantSet[k] = struct{}{}
	}
	preFlag := byte(plan.preAggBit)
	allowDictRef := plan.supportsDictRef()
	const keyMaskBits uint64 = 0x03FFFFFFFFFFFFFF
	exact := make(map[radixCensusExactI64StrKey]int, len(wantKeys))
	entries := make([]radixCensusExactI64StrEntry, 0, len(wantKeys))
	addExact := func(k0 int64, km uint8, raw []byte, rowCnt int64) error {
		if km&1 != 0 {
			k0 = 0
		}
		if km&2 != 0 {
			raw = nil
		}
		lookup := radixCensusExactI64StrKey{k0: k0, nullMask: km, s: unsafeBytesToString(raw)}
		if idx, exists := exact[lookup]; exists {
			entries[idx].count += rowCnt
			return nil
		}
		if len(entries) == cap(entries) {
			nextCap := cap(entries) * 2
			if nextCap < 8 {
				nextCap = 8
			}
			oldCapBytes := int64(cap(entries)) * entrySize
			if err := reserve(int64(nextCap) * entrySize); err != nil {
				return err
			}
			grown := make([]radixCensusExactI64StrEntry, len(entries), nextCap)
			copy(grown, entries)
			entries = grown
			releaseLocal(oldCapBytes)
		}
		if err := reserve(int64(len(raw)) + 80); err != nil {
			return err
		}
		owned := lookup
		if len(raw) > 0 {
			owned.s = string(raw)
		}
		exact[owned] = len(entries)
		entries = append(entries, radixCensusExactI64StrEntry{key: owned, count: rowCnt})
		return nil
	}
	err := forEachCensusChunk(store, partIdx, chunkScratch, mem, func(chunk []byte) error {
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
				var raw []byte
				if km&2 == 0 {
					raw = resolveRadixDictRef(dictRefs, refCode)
				}
				if err := addExact(k0, km, raw, rowCnt); err != nil {
					return err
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
				var raw []byte
				if km&2 == 0 {
					raw = chunk[sStart:sEnd]
				}
				if err := addExact(k0, km, raw, rowCnt); err != nil {
					return err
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
				var raw []byte
				if km&2 == 0 {
					raw = chunk[sStart:sEnd]
				}
				if err := addExact(k0, km, raw, 1); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].key.nullMask != entries[j].key.nullMask {
			return entries[i].key.nullMask < entries[j].key.nullMask
		}
		if entries[i].key.k0 != entries[j].key.k0 {
			return entries[i].key.k0 < entries[j].key.k0
		}
		return entries[i].key.s < entries[j].key.s
	})

	itemsBaseMem := int64(len(entries)) * int64(unsafe.Sizeof(radixTopKItem{}))
	if err := reserve(itemsBaseMem); err != nil {
		return nil, 0, err
	}
	itemsMem := itemsBaseMem

	partSeq := int64(partIdx) << uint(4*radixMaxRecursiveDepth)
	emptyMeta := RowMeta{}
	items := make([]radixTopKItem, 0, len(entries))
	baseRowOrderBytes := int64(3+len(cp.orderBy)) * 2 * valueElemSize
	for entryIdx, e := range entries {
		k := e.key
		cnt := e.count
		preBytes := baseRowOrderBytes
		if k.nullMask&2 == 0 {
			preBytes += int64(len(k.s))
		}
		if err := reserve(preBytes); err != nil {
			return nil, 0, err
		}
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
		memBytes := radixTopKRowAndOrderBytes(row, orderKeys)
		if memBytes > preBytes {
			if err := reserve(memBytes - preBytes); err != nil {
				return nil, 0, err
			}
		} else if memBytes < preBytes {
			releaseLocal(preBytes - memBytes)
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
	chunkScratch *radixCensusChunkScratch,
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
	releaseLocal := func(delta int64) {
		if mem == nil || delta <= 0 {
			return
		}
		localReserved -= delta
		mem.release(delta)
	}
	defer func() {
		if localReserved > 0 {
			mem.release(localReserved)
		}
	}()
	type radixCensusExactI64I64StrEntry struct {
		key   radixCensusExactI64I64StrKey
		count int64
	}
	entrySize := int64(unsafe.Sizeof(radixCensusExactI64I64StrEntry{}))
	if err := reserve(int64(len(wantKeys)) * (72 + entrySize)); err != nil {
		return nil, 0, err
	}
	wantSet := make(map[uint64]struct{}, len(wantKeys))
	for _, k := range wantKeys {
		wantSet[k] = struct{}{}
	}
	preFlag := byte(plan.preAggBit)
	allowDictRef := plan.supportsDictRef()
	const keyMaskBits uint64 = 0x07FFFFFFFFFFFFFF
	exact := make(map[radixCensusExactI64I64StrKey]int, len(wantKeys))
	entries := make([]radixCensusExactI64I64StrEntry, 0, len(wantKeys))
	addExact := func(k0, k1 int64, km uint8, raw []byte, rowCnt int64) error {
		if km&1 != 0 {
			k0 = 0
		}
		if km&2 != 0 {
			k1 = 0
		}
		if km&4 != 0 {
			raw = nil
		}
		lookup := radixCensusExactI64I64StrKey{k0: k0, k1: k1, nullMask: km, s: unsafeBytesToString(raw)}
		if idx, exists := exact[lookup]; exists {
			entries[idx].count += rowCnt
			return nil
		}
		if len(entries) == cap(entries) {
			nextCap := cap(entries) * 2
			if nextCap < 8 {
				nextCap = 8
			}
			oldCapBytes := int64(cap(entries)) * entrySize
			if err := reserve(int64(nextCap) * entrySize); err != nil {
				return err
			}
			grown := make([]radixCensusExactI64I64StrEntry, len(entries), nextCap)
			copy(grown, entries)
			entries = grown
			releaseLocal(oldCapBytes)
		}
		if err := reserve(int64(len(raw)) + 96); err != nil {
			return err
		}
		owned := lookup
		if len(raw) > 0 {
			owned.s = string(raw)
		}
		exact[owned] = len(entries)
		entries = append(entries, radixCensusExactI64I64StrEntry{key: owned, count: rowCnt})
		return nil
	}
	err := forEachCensusChunk(store, partIdx, chunkScratch, mem, func(chunk []byte) error {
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
				var raw []byte
				if km&4 == 0 {
					raw = resolveRadixDictRef(dictRefs, refCode)
				}
				if err := addExact(k0, k1, km, raw, rowCnt); err != nil {
					return err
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
				var raw []byte
				if km&4 == 0 {
					raw = chunk[sStart:sEnd]
				}
				if err := addExact(k0, k1, km, raw, rowCnt); err != nil {
					return err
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
				var raw []byte
				if km&4 == 0 {
					raw = chunk[sStart:sEnd]
				}
				if err := addExact(k0, k1, km, raw, 1); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].key.nullMask != entries[j].key.nullMask {
			return entries[i].key.nullMask < entries[j].key.nullMask
		}
		if entries[i].key.k0 != entries[j].key.k0 {
			return entries[i].key.k0 < entries[j].key.k0
		}
		if entries[i].key.k1 != entries[j].key.k1 {
			return entries[i].key.k1 < entries[j].key.k1
		}
		return entries[i].key.s < entries[j].key.s
	})

	itemsBaseMem := int64(len(entries)) * int64(unsafe.Sizeof(radixTopKItem{}))
	if err := reserve(itemsBaseMem); err != nil {
		return nil, 0, err
	}
	itemsMem := itemsBaseMem

	partSeq := int64(partIdx) << uint(4*radixMaxRecursiveDepth)
	emptyMeta := RowMeta{}
	items := make([]radixTopKItem, 0, len(entries))
	baseRowOrderBytes := int64(4+len(cp.orderBy)) * 2 * valueElemSize
	for entryIdx, e := range entries {
		k := e.key
		cnt := e.count
		preBytes := baseRowOrderBytes
		if k.nullMask&4 == 0 {
			preBytes += int64(len(k.s))
		}
		if err := reserve(preBytes); err != nil {
			return nil, 0, err
		}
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
		memBytes := radixTopKRowAndOrderBytes(row, orderKeys)
		if memBytes > preBytes {
			if err := reserve(memBytes - preBytes); err != nil {
				return nil, 0, err
			}
		} else if memBytes < preBytes {
			releaseLocal(preBytes - memBytes)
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
	chunkScratch *radixCensusChunkScratch,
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
	releaseLocal := func(delta int64) {
		if mem == nil || delta <= 0 {
			return
		}
		localReserved -= delta
		mem.release(delta)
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
	var valBuf [4]uint64
	var preStates [4]radixAggState
	var states []radixAggState
	if !plan.countStarOnly {
		if numAggs <= len(preStates) {
			states = preStates[:numAggs]
		} else {
			if err := reserve(int64(numAggs) * int64(unsafe.Sizeof(radixAggState{}))); err != nil {
				return nil, 0, err
			}
			states = make([]radixAggState, numAggs)
		}
	}
	var exactCounts map[radixCensusExactI64PairKey]int64
	var exactAggs map[radixCensusExactI64PairKey][]radixAggState
	if plan.countStarOnly {
		exactCounts = make(map[radixCensusExactI64PairKey]int64, len(wantKeys))
	} else {
		exactAggs = make(map[radixCensusExactI64PairKey][]radixAggState, len(wantKeys))
	}
	aggEntryBytes := int64(64) + int64(numAggs)*int64(unsafe.Sizeof(radixAggState{}))

	err := forEachCensusChunk(store, partIdx, chunkScratch, mem, func(chunk []byte) error {
		words, wErr := chunkAsUint64WordsBudgeted(chunk, &wordsScratch, reserve, releaseLocal)
		if wErr != nil {
			return wErr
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
		baseRowOrderBytes := int64(numCols+len(cp.orderBy)) * 2 * valueElemSize
		for entryIdx, k := range keys {
			cnt := exactCounts[k]
			preBytes := baseRowOrderBytes
			if err := reserve(preBytes); err != nil {
				return nil, 0, err
			}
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
			memBytes := radixTopKRowAndOrderBytes(row, orderKeys)
			if memBytes > preBytes {
				if err := reserve(memBytes - preBytes); err != nil {
					return nil, 0, err
				}
			} else if memBytes < preBytes {
				releaseLocal(preBytes - memBytes)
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
	baseRowOrderBytes := int64(numCols+len(cp.orderBy)) * 2 * valueElemSize
	for entryIdx, k := range keys {
		ag := exactAggs[k]
		preBytes := baseRowOrderBytes
		if cp.opts.ExactIntSumString {
			for ai, spec := range specs {
				if spec.op == AggSum && !spec.isFloat && ag[ai].count > 0 && ag[ai].hi != ag[ai].i64>>63 {
					preBytes += 40
				}
			}
		}
		if err := reserve(preBytes); err != nil {
			return nil, 0, err
		}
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
		memBytes := radixTopKRowAndOrderBytes(row, orderKeys)
		if memBytes > preBytes {
			if err := reserve(memBytes - preBytes); err != nil {
				return nil, 0, err
			}
		} else if memBytes < preBytes {
			releaseLocal(preBytes - memBytes)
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
	if collector.store == nil {
		collector.store = store
		collector.pinnedDictMem = pinnedDictMem
	}
	if store.readBudget == nil {
		store.readBudget = collector
	}

	mem := &radixCensusMemTracker{
		collector:     collector,
		store:         store,
		pinnedDictMem: pinnedDictMem,
	}
	defer mem.releaseAll()

	runParallelPartitionsWithBudget := func(shouldRun func(p int) bool, useBudget int64) error {
		nRun := 0
		var maxSpillRead int64
		for p := 0; p < activeParts; p++ {
			if (shouldRun != nil && !shouldRun(p)) || store.PartitionRowCount(p) == 0 {
				continue
			}
			nRun++
			if collector.maxMem > 0 {
				if r := store.PartitionSpillReadMemBytes(p); r > maxSpillRead {
					maxSpillRead = r
				}
			}
		}
		if nRun == 0 {
			return nil
		}
		nw := min(p2Workers, nRun)
		if collector.maxMem > 0 && nw > 1 && maxSpillRead > 0 {
			avail := collector.maxMem - store.LiveMemBytes() - collector.topKMemAtomic.Load()
			for nw > 1 && int64(nw)*maxSpillRead > avail/2 {
				nw--
			}
		}
		if nw <= 1 {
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
			for p := 0; p < activeParts; p++ {
				if err := ctx.Err(); err != nil {
					return err
				}
				if (shouldRun != nil && !shouldRun(p)) || store.PartitionRowCount(p) == 0 {
					continue
				}
				partSeq := int64(p) << uint(4*radixMaxRecursiveDepth)
				if err := aggregatePartition(ctx, store, p, partSeq, 0, 0, useBudget, &reusableTbl, &l2Split, &chunkScratch, scratch); err != nil {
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
		for wi := 0; wi < nw; wi++ {
			fbWG.Add(1)
			collector.activePhase2Workers.Add(1)
			go func() {
				defer func() {
					collector.activePhase2Workers.Add(-1)
					collector.broadcastMemReleased()
					fbWG.Done()
				}()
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
					p := int(nextIdx.Add(1) - 1)
					if p >= activeParts {
						return
					}
					if (shouldRun != nil && !shouldRun(p)) || store.PartitionRowCount(p) == 0 {
						continue
					}
					partSeq := int64(p) << uint(4*radixMaxRecursiveDepth)
					if err := aggregatePartition(fbCtx, store, p, partSeq, 0, 0, useBudget, &reusableTbl, &l2Split, &chunkScratch, scratch); err != nil {
						setFBErr(err)
						return
					}
				}
			}()
		}
		fbWG.Wait()
		return fbErr
	}
	runParallelPartitions := func(shouldRun func(p int) bool) error {
		return runParallelPartitionsWithBudget(shouldRun, partBudget)
	}

	type partCensusOut struct {
		cands     []radixCensusCand
		nextUpper int64
		distinct  int64
	}
	// resetCollectorForCleanRestart discards all census-populated collector
	// state (including heap capacity) so runParallelPartitions(nil) restarts
	// from the exact same original Phase 2 input, headroom, and worker layout
	// as the census-disabled path. Only valid when no partition has been
	// released from store yet.
	resetCollectorForCleanRestart := func() {
		for i := range collector.topKHeap {
			if collector.topKHeap[i].keyPin != nil {
				collector.topKHeap[i].keyPin.heapIdx = -1
			}
			collector.topKHeap[i] = radixTopKItem{}
		}
		collector.topKHeap = nil
		collector.totalGroups.Store(0)
		collector.foundGroups.Store(0)
		collector.globalBound.Store(nil)
		collector.hasHeapGlobalBound.Store(false)
		collector.memWaitMu.Lock()
		collector.topKHeapCapMem = 0
		collector.topKMem = 0
		collector.topKMemAtomic.Store(0)
		if collector.memWaitCond != nil {
			collector.memWaitCond.Broadcast()
		}
		collector.memWaitMu.Unlock()
		mem.topKMem.Store(0)
	}

	outsBytes := int64(activeParts) * int64(unsafe.Sizeof(partCensusOut{}))
	if !mem.tryReserve(outsBytes) {
		radixTopKCensusLastMemFallbacks.Add(1)
		resetCollectorForCleanRestart()
		mem.releaseAll()
		return runParallelPartitions(nil)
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
			var chunkScratch radixCensusChunkScratch
			var tbl *radixPartCensusTable
			var subTbl *radixCensusL2SubTable
			var l2 *radixCensusL2Scratch
			var bf *radixCensusBitFilter
			defer func() {
				if bf != nil {
					releaseRadixCensusBitFilter(bf, mem)
				}
				if l2 != nil {
					releaseRadixCensusL2Scratch(l2, mem)
				}
				chunkScratch.release(mem)
				if subTbl != nil {
					releaseRadixCensusL2SubTable(subTbl)
				}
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
					var tblReserved int64
					if tbl != nil {
						tblReserved = tbl.reserved
					}
					if subTbl != nil {
						tblReserved += subTbl.reserved
					}
					var l2Reserved int64
					if l2 != nil {
						l2Reserved = l2.reserved
					}
					if bf != nil {
						l2Reserved += bf.reserved
					}
					avail := collector.maxMem - store.LiveMemBytes() - (mem.reserved.Load() - tblReserved - l2Reserved)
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

				// Fast 2-pass L2-resident bitset duplicate filter for large
				// in-memory partitions (rc >= 32K, e.g., 100M/512 = 195K rows/part):
				// touches only 256 KiB private-L2 bitsets with zero DRAM scatter
				// writes, pruning ~85-99% of unique singletons before inserting
				// only potential duplicates into a compact L2-resident sub-table.
				if !plan.dictPreAggStr && !store.parts[p].spilled && rc >= radixCensusL2MinRows {
					if l2 != nil && l2.reserved > 0 {
						l2.release(mem)
					}
					if tbl != nil && tbl.reserved > 0 {
						releaseRadixPartCensusTable(tbl)
						tbl = nil
					}
					if bf == nil {
						bf = acquireRadixCensusBitFilter()
					}
					if bf.prepare(rc, censusPartBudget, mem) {
						var stackSamp [16]uint64
						var samples []uint64
						var tempSampBytes int64
						if keep <= len(stackSamp) {
							samples = stackSamp[:0]
						} else {
							tempSampBytes = int64(keep) * 8
							if !mem.tryReserve(tempSampBytes) {
								triggerMemFallback()
								return
							}
							samples = make([]uint64, 0, keep)
						}
						releaseTempSamp := func() {
							if tempSampBytes > 0 {
								mem.release(tempSampBytes)
								tempSampBytes = 0
							}
						}
						markErr := forEachCensusChunk(store, p, &chunkScratch, mem, func(ch []byte) error {
							switch plan.shape {
							case radixShapeInt64String:
								return bf.markChunkI64Str(p2Ctx, ch, preFlag, allowDictRef, keep, &samples)
							case radixShapeInt64Int64String:
								return bf.markChunkI64I64Str(p2Ctx, ch, preFlag, allowDictRef, keep, &samples)
							default:
								return bf.markChunkInt64Pair(p2Ctx, ch, fixedW, preFlag, preFixedW, allowPackedI32, keep, &samples, mem)
							}
						})
						if errors.Is(markErr, errCensusMemExceeded) {
							releaseTempSamp()
							triggerMemFallback()
							return
						}
						if markErr != nil {
							releaseTempSamp()
							if !censusMemExceeded.Load() {
								setErr(markErr)
							}
							return
						}
						// Fast short-circuit: zero seen2 bits means every key in this
						// partition appeared exactly once (zero collisions & zero preAgg).
						if bf.seen2Bits == 0 {
							var cands []radixCensusCand
							if len(samples) > 0 {
								candBytes := int64(len(samples)) * int64(unsafe.Sizeof(radixCensusCand{}))
								if !mem.tryReserve(candBytes) {
									releaseTempSamp()
									triggerMemFallback()
									return
								}
								cands = make([]radixCensusCand, len(samples))
								for j, sk := range samples {
									cands[j] = radixCensusCand{partIdx: p, key: sk, upper: 1}
								}
							}
							var nextU int64
							if bf.totalRows > int64(len(samples)) {
								nextU = 1
							}
							releaseTempSamp()
							outs[p] = partCensusOut{
								cands:     cands,
								nextUpper: nextU,
								distinct:  bf.totalRows,
							}
							continue
						}

						// Pass 2: insert only seen2==1 candidates into compact L2 sub-table.
						subBudget := censusPartBudget
						if subBudget > 0 {
							subBudget -= bf.reserved
							if subBudget < 1024 {
								subBudget = 1024
							}
						}
						estDup := int(bf.seen2Bits*2 + bf.seen2Bits/4 + 64)
						if int64(estDup) > rc {
							estDup = int(rc)
						}
						if subTbl == nil {
							var ok bool
							subTbl, ok = acquireRadixCensusL2SubTableWithMem(estDup, subBudget, mem)
							if !ok {
								releaseTempSamp()
								triggerMemFallback()
								return
							}
						} else if !subTbl.reset(estDup, subBudget) {
							releaseTempSamp()
							triggerMemFallback()
							return
						}

						samples = samples[:0]
						bf.singletonCnt = 0
						overflowed := subTbl.overflow
						usedWide64 := false
						if !overflowed {
							filtErr := forEachCensusChunk(store, p, &chunkScratch, mem, func(ch []byte) error {
								switch plan.shape {
								case radixShapeInt64String:
									return bf.filterChunkI64Str(p2Ctx, ch, preFlag, allowDictRef, keep, &samples, subTbl, nil, subBudget)
								case radixShapeInt64Int64String:
									return bf.filterChunkI64I64Str(p2Ctx, ch, preFlag, allowDictRef, keep, &samples, subTbl, nil, subBudget)
								default:
									return bf.filterChunkInt64Pair(p2Ctx, ch, fixedW, preFlag, preFixedW, allowPackedI32, keep, &samples, subTbl, nil, subBudget, mem)
								}
							})
							if errors.Is(filtErr, errCensusWide64) {
								// Rare >=MaxUint32-1 count: replay Pass 2 into 64-bit table.
								usedWide64 = true
								releaseRadixCensusL2SubTable(subTbl)
								subTbl = nil
								var ok bool
								tbl, ok = acquireRadixPartCensusTableWithMem(estDup, subBudget, mem)
								if !ok {
									releaseTempSamp()
									triggerMemFallback()
									return
								}
								samples = samples[:0]
								bf.singletonCnt = 0
								if tbl.overflow {
									overflowed = true
								} else {
									filtErr64 := forEachCensusChunk(store, p, &chunkScratch, mem, func(ch []byte) error {
										switch plan.shape {
										case radixShapeInt64String:
											return bf.filterChunkI64Str(p2Ctx, ch, preFlag, allowDictRef, keep, &samples, nil, tbl, subBudget)
										case radixShapeInt64Int64String:
											return bf.filterChunkI64I64Str(p2Ctx, ch, preFlag, allowDictRef, keep, &samples, nil, tbl, subBudget)
										default:
											return bf.filterChunkInt64Pair(p2Ctx, ch, fixedW, preFlag, preFixedW, allowPackedI32, keep, &samples, nil, tbl, subBudget, mem)
										}
									})
									if errors.Is(filtErr64, errCensusMemExceeded) {
										releaseTempSamp()
										triggerMemFallback()
										return
									}
									if errors.Is(filtErr64, errCensusOverflow) || tbl.overflow {
										overflowed = true
									} else if filtErr64 != nil {
										releaseTempSamp()
										if !censusMemExceeded.Load() {
											setErr(filtErr64)
										}
										return
									}
								}
							} else if errors.Is(filtErr, errCensusMemExceeded) {
								releaseTempSamp()
								triggerMemFallback()
								return
							} else if errors.Is(filtErr, errCensusOverflow) || subTbl.overflow {
								overflowed = true
							} else if filtErr != nil {
								releaseTempSamp()
								if !censusMemExceeded.Load() {
									setErr(filtErr)
								}
								return
							}
						}

						if overflowed {
							releaseTempSamp()
							if usedWide64 && tbl != nil {
								releaseRadixPartCensusTable(tbl)
								tbl = nil
							}
							candBytes := int64(unsafe.Sizeof(radixCensusCand{}))
							if !mem.tryReserve(candBytes) {
								triggerMemFallback()
								return
							}
							outs[p] = partCensusOut{
								cands:     []radixCensusCand{{partIdx: p, upper: math.MaxInt64, isSentinel: true}},
								nextUpper: math.MaxInt64,
								distinct:  0,
							}
							continue
						}

						var stackTop [16]radixFlatK64Slot
						var top []radixFlatK64Slot
						var tempTopBytes int64
						if keep <= len(stackTop) {
							top = stackTop[:0]
						} else {
							tempTopBytes = int64(keep) * int64(unsafe.Sizeof(radixFlatK64Slot{}))
							if !mem.tryReserve(tempTopBytes) {
								releaseTempSamp()
								triggerMemFallback()
								return
							}
							top = make([]radixFlatK64Slot, 0, keep)
						}
						var nextU uint64
						var distinct int64
						if usedWide64 {
							distinct = int64(tbl.count) + bf.singletonCnt
							tbl.mergeTopKInto(keep, &top, &nextU)
							releaseRadixPartCensusTable(tbl)
							tbl = nil
						} else {
							distinct = int64(subTbl.count) + bf.singletonCnt
							subTbl.mergeTopKInto(keep, &top, &nextU)
						}
						for _, sk := range samples {
							if len(top) < keep {
								top = append(top, radixFlatK64Slot{key: sk, count: 1})
								idx := len(top) - 1
								for idx > 0 {
									par := (idx - 1) >> 1
									if top[idx].count >= top[par].count {
										break
									}
									top[idx], top[par] = top[par], top[idx]
									idx = par
								}
							} else {
								if nextU < 1 {
									nextU = 1
								}
								break
							}
						}
						if bf.singletonCnt > int64(len(samples)) && len(top) == keep && nextU < 1 {
							nextU = 1
						}
						var cands []radixCensusCand
						if len(top) > 0 {
							candBytes := int64(len(top)) * int64(unsafe.Sizeof(radixCensusCand{}))
							if !mem.tryReserve(candBytes) {
								if tempTopBytes > 0 {
									mem.release(tempTopBytes)
								}
								releaseTempSamp()
								triggerMemFallback()
								return
							}
							cands = make([]radixCensusCand, len(top))
							for j, it := range top {
								cands[j] = radixCensusCand{
									partIdx: p,
									key:     it.key,
									upper:   clampU64ToI64(it.count),
								}
							}
						}
						if tempTopBytes > 0 {
							mem.release(tempTopBytes)
						}
						releaseTempSamp()
						outs[p] = partCensusOut{
							cands:     cands,
							nextUpper: clampU64ToI64(nextU),
							distinct:  distinct,
						}
						continue
					}
				}
				if bf != nil && bf.reserved > 0 {
					bf.release(mem)
				}

				// L2-resident sub-bucketed Phase-2a census for large partitions
				// (rc >= 32K, e.g., 100M rows / 512 parts = 195K rows/part) so
				// each sub-table stays <= 256-512 KiB in L2 cache instead of
				// thrashing L3/DRAM with 8 MiB per-worker tables.
				subK := 0
				if !plan.dictPreAggStr {
					subK = chooseRadixCensusL2SubK(rc)
				}
				if subK > 0 {
					if l2 == nil {
						l2 = acquireRadixCensusL2Scratch()
					}
				}
				if subK > 0 && l2.prepare(subK, rc, censusPartBudget, mem) {
					scatErr := forEachCensusChunk(store, p, &chunkScratch, mem, func(ch []byte) error {
						switch plan.shape {
						case radixShapeInt64String:
							return l2.scatterChunkI64Str(p2Ctx, ch, preFlag, allowDictRef, mem)
						case radixShapeInt64Int64String:
							return l2.scatterChunkI64I64Str(p2Ctx, ch, preFlag, allowDictRef, mem)
						default:
							return l2.scatterChunkInt64Pair(p2Ctx, ch, fixedW, preFlag, preFixedW, allowPackedI32, mem)
						}
					})
					if errors.Is(scatErr, errCensusMemExceeded) {
						triggerMemFallback()
						return
					}
					if scatErr != nil {
						if !censusMemExceeded.Load() {
							setErr(scatErr)
						}
						return
					}
					var maxSubRows int
					for sb := 0; sb < subK; sb++ {
						sr := len(l2.rawSubs[sb]) + len(l2.preSubs[sb])
						if sr > maxSubRows {
							maxSubRows = sr
						}
					}
					subBudget := censusPartBudget
					if subBudget > 0 {
						subBudget -= l2.reserved
						if subBudget < 1024 {
							subBudget = 1024
						}
					}
					var stackTop [16]radixFlatK64Slot
					var top []radixFlatK64Slot
					var tempTopBytes int64
					if keep <= len(stackTop) {
						top = stackTop[:0]
					} else {
						tempTopBytes = int64(keep) * int64(unsafe.Sizeof(radixFlatK64Slot{}))
						if !mem.tryReserve(tempTopBytes) {
							triggerMemFallback()
							return
						}
						top = make([]radixFlatK64Slot, 0, keep)
					}
					var nextU uint64
					var distinct int64
					overflowed := false
					// Release any monolithic 64-bit table reservation before using
					// the compact L2 SoA sub-table so reservations never stack.
					if tbl != nil && tbl.reserved > 0 {
						releaseRadixPartCensusTable(tbl)
						tbl = nil
					}
					for sb := 0; sb < subK; sb++ {
						raw := l2.rawSubs[sb]
						pre := l2.preSubs[sb]
						sr := len(raw) + len(pre)
						if sr == 0 {
							continue
						}
						if err := p2Ctx.Err(); err != nil {
							if tempTopBytes > 0 {
								mem.release(tempTopBytes)
							}
							if !censusMemExceeded.Load() {
								setErr(err)
							}
							return
						}
						est := sr
						if sb == 0 && maxSubRows > est {
							est = maxSubRows
						}
						if subTbl == nil {
							var ok bool
							subTbl, ok = acquireRadixCensusL2SubTableWithMem(est, subBudget, mem)
							if !ok {
								if tempTopBytes > 0 {
									mem.release(tempTopBytes)
								}
								triggerMemFallback()
								return
							}
						} else if !subTbl.reset(est, subBudget) {
							if tempTopBytes > 0 {
								mem.release(tempTopBytes)
							}
							triggerMemFallback()
							return
						}
						if subTbl.overflow {
							overflowed = true
							break
						}
						cErr := subTbl.consumeL2SubBucket(raw, pre, subBudget)
						if errors.Is(cErr, errCensusWide64) {
							// Seamless fallback to 64-bit census table when a count >= MaxUint32-1.
							releaseRadixCensusL2SubTable(subTbl)
							subTbl = nil
							if tbl == nil {
								var ok bool
								tbl, ok = acquireRadixPartCensusTableWithMem(est, subBudget, mem)
								if !ok {
									if tempTopBytes > 0 {
										mem.release(tempTopBytes)
									}
									triggerMemFallback()
									return
								}
							} else if !tbl.reset(est, subBudget) {
								if tempTopBytes > 0 {
									mem.release(tempTopBytes)
								}
								triggerMemFallback()
								return
							}
							if tbl.overflow {
								overflowed = true
								break
							}
							cErr64 := tbl.consumeL2SubBucket(raw, pre, subBudget)
							if errors.Is(cErr64, errCensusMemExceeded) {
								if tempTopBytes > 0 {
									mem.release(tempTopBytes)
								}
								triggerMemFallback()
								return
							}
							if errors.Is(cErr64, errCensusOverflow) || tbl.overflow {
								overflowed = true
								break
							}
							distinct += int64(tbl.count)
							tbl.mergeTopKInto(keep, &top, &nextU)
							releaseRadixPartCensusTable(tbl)
							tbl = nil
							continue
						}
						if errors.Is(cErr, errCensusMemExceeded) {
							if tempTopBytes > 0 {
								mem.release(tempTopBytes)
							}
							triggerMemFallback()
							return
						}
						if errors.Is(cErr, errCensusOverflow) || subTbl.overflow {
							overflowed = true
							break
						}
						distinct += int64(subTbl.count)
						subTbl.mergeTopKInto(keep, &top, &nextU)
					}
					if overflowed {
						if tempTopBytes > 0 {
							mem.release(tempTopBytes)
						}
						candBytes := int64(unsafe.Sizeof(radixCensusCand{}))
						if !mem.tryReserve(candBytes) {
							triggerMemFallback()
							return
						}
						outs[p] = partCensusOut{
							cands:     []radixCensusCand{{partIdx: p, upper: math.MaxInt64, isSentinel: true}},
							nextUpper: math.MaxInt64,
							distinct:  0,
						}
					} else {
						var cands []radixCensusCand
						if len(top) > 0 {
							candBytes := int64(len(top)) * int64(unsafe.Sizeof(radixCensusCand{}))
							if !mem.tryReserve(candBytes) {
								if tempTopBytes > 0 {
									mem.release(tempTopBytes)
								}
								triggerMemFallback()
								return
							}
							cands = make([]radixCensusCand, len(top))
							for j, it := range top {
								cands[j] = radixCensusCand{
									partIdx: p,
									key:     it.key,
									upper:   clampU64ToI64(it.count),
								}
							}
						}
						if tempTopBytes > 0 {
							mem.release(tempTopBytes)
						}
						outs[p] = partCensusOut{
							cands:     cands,
							nextUpper: clampU64ToI64(nextU),
							distinct:  distinct,
						}
					}
					continue
				}
				if l2 != nil && l2.reserved > 0 {
					l2.release(mem)
				}
				if subTbl != nil && subTbl.reserved > 0 {
					releaseRadixCensusL2SubTable(subTbl)
					subTbl = nil
				}

				if tbl == nil {
					var ok bool
					tbl, ok = acquireRadixPartCensusTableWithMem(int(rc), censusPartBudget, mem)
					if !ok {
						triggerMemFallback()
						return
					}
				} else if !tbl.reset(int(rc), censusPartBudget) {
					triggerMemFallback()
					return
				}
				if !tbl.overflow {
					err := forEachCensusChunk(store, p, &chunkScratch, mem, func(ch []byte) error {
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
					if errors.Is(err, errCensusMemExceeded) {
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
				cands, nextUpper, _, ok := tbl.extractTopKWithMem(p, keep, mem)
				if !ok {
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
		resetCollectorForCleanRestart()
		mem.releaseAll()
		return runParallelPartitions(nil)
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
	var kthHeapBytes int64
	if keep <= len(kthStack) {
		kthHeap = kthStack[:0]
	} else {
		kthHeapBytes = int64(keep) * 8
		if !mem.tryReserve(kthHeapBytes) {
			radixTopKCensusLastMemFallbacks.Add(1)
			outs = nil
			resetCollectorForCleanRestart()
			mem.releaseAll()
			return runParallelPartitions(nil)
		}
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
	kthHeap = nil
	if kthHeapBytes > 0 {
		mem.release(kthHeapBytes)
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
			resetCollectorForCleanRestart()
			mem.releaseAll()
			return runParallelPartitions(nil)
		}
	}

	// Certified all-count-1 early-stop for single ORDER BY COUNT(*) DESC LIMIT K
	// (e.g. ClickBench Q32 where nearly every key is unique): when every non-empty
	// partition completed census without overflow and has maxUpper <= 1, every
	// group across the entire table has exact COUNT(*) == 1 (zero hash collisions
	// possible in count-1 buckets). Because single-ORDER-BY ties break by ascending
	// partIdx, only the earliest prefix of partitions [0..lastP] whose cumulative
	// distinct count reaches keep can ever enter the Top-K heap. Release all census
	// state first and aggregate only [0..lastP] with the exact legacy budget cap.
	if singleOrderBy && !fullTieBreak && nonEmptyParts > 0 {
		allCountOne := true
		for p := 0; p < activeParts; p++ {
			if store.PartitionRowCount(p) == 0 {
				continue
			}
			o := outs[p]
			if (len(o.cands) == 1 && o.cands[0].isSentinel) || o.nextUpper > 1 {
				allCountOne = false
				break
			}
			for _, c := range o.cands {
				if c.isSentinel || c.upper > 1 {
					allCountOne = false
					break
				}
			}
			if !allCountOne {
				break
			}
		}
		if allCountOne {
			lastP := activeParts - 1
			var prefixDistinct int64
			for p := 0; p < activeParts; p++ {
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				prefixDistinct += outs[p].distinct
				if prefixDistinct >= int64(keep) {
					lastP = p
					break
				}
			}
			var prunedDistinct int64
			for p := lastP + 1; p < activeParts; p++ {
				if store.PartitionRowCount(p) == 0 {
					continue
				}
				prunedDistinct += outs[p].distinct
			}
			capBudget := partBudget
			if collector.maxMem > 0 && partBudget > 0 {
				remLegacy := collector.maxMem - store.LiveMemBytes() - collector.topKMem
				if remLegacy < capBudget {
					capBudget = remLegacy
				}
				if capBudget < 4096 {
					capBudget = 4096
				}
			}
			outs = nil
			resetCollectorForCleanRestart()
			mem.releaseAll()
			collector.totalGroups.Store(prunedDistinct)
			if collector.maxMem == 0 || partBudget <= 0 || capBudget == partBudget {
				for p := lastP + 1; p < activeParts; p++ {
					if store.PartitionRowCount(p) > 0 {
						store.ReleasePartition(p)
					}
				}
			}
			return runParallelPartitionsWithBudget(func(p int) bool {
				return p <= lastP
			}, capBudget)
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
		resetCollectorForCleanRestart()
		mem.releaseAll()
		return runParallelPartitions(nil)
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
	var verifyChunkScratch radixCensusChunkScratch
	var reusableTbl *radixPartTable
	var l2Split *radixL2SubSplitter
	defer func() {
		verifyChunkScratch.release(mem)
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
				if h[i].keyPin != nil {
					h[i].keyPin.heapIdx = -1
				}
				continue
			}
			if w != i {
				h[w] = h[i]
			}
			if h[w].keyPin != nil {
				h[w].keyPin.heapIdx = w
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
				swapTopKHeapEntries(h, i, best)
				i = best
			}
		}
		if len(h) == 0 {
			collector.topKHeap = nil
			collector.hasHeapGlobalBound.Store(false)
			collector.memWaitMu.Lock()
			collector.topKHeapCapMem = 0
			collector.topKMem = 0
			collector.topKMemAtomic.Store(0)
			if collector.memWaitCond != nil {
				collector.memWaitCond.Broadcast()
			}
			collector.memWaitMu.Unlock()
		} else {
			collector.topKHeap = h
			collector.memWaitMu.Lock()
			collector.topKMem = newMem + collector.topKHeapCapMem
			collector.topKMemAtomic.Store(collector.topKMem)
			if collector.memWaitCond != nil {
				collector.memWaitCond.Broadcast()
			}
			collector.memWaitMu.Unlock()
		}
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
		if includeAll {
			anyReleased := false
			for p := 0; p < activeParts; p++ {
				if sentineled[p] {
					anyReleased = true
					break
				}
			}
			if !anyReleased {
				resetCollectorForCleanRestart()
				verifyChunkScratch.release(mem)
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
				verifiedPart = nil
				partMaxTiedCount = nil
				sentineled = nil
				mem.releaseAll()
				if isMemFallback {
					radixTopKCensusLastMemFallbacks.Add(1)
				} else {
					radixTopKCensusLastParallelFallback.Add(1)
				}
				return runParallelPartitions(nil)
			}
		}
		useStackMask := activeParts <= 512
		var runMask [8]uint64
		anyStrip := false
		for p := 0; p < activeParts; p++ {
			if sentineled[p] || store.PartitionRowCount(p) == 0 {
				sentineled[p] = false
				verifiedPart[p] = false
				continue
			}
			if !includeAll && partMaxUpper(p) < minUpper {
				// Partition is provably pruned: keep its distinct count in
				// collector.totalGroups and release its buffered RAM/spill
				// before running selective fallback workers.
				store.ReleasePartition(p)
				sentineled[p] = false
				verifiedPart[p] = false
				continue
			}
			if useStackMask {
				runMask[p>>6] |= 1 << uint(p&63)
			}
			sentineled[p] = true
			collector.totalGroups.Add(-outs[p].distinct)
			if verifiedPart[p] {
				anyStrip = true
			}
		}
		if anyStrip {
			stripPartitionsFromTopK(verifiedPart)
		}
		verifyChunkScratch.release(mem)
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
		verifiedPart = nil
		partMaxTiedCount = nil
		var fallbackFlags []bool
		if useStackMask {
			sentineled = nil
		} else {
			fallbackFlags = sentineled
			sentineled = nil
		}
		mem.releaseAll()
		if isMemFallback {
			radixTopKCensusLastMemFallbacks.Add(1)
		} else {
			radixTopKCensusLastParallelFallback.Add(1)
		}
		if useStackMask {
			return runParallelPartitions(func(p int) bool {
				return runMask[p>>6]&(1<<uint(p&63)) != 0
			})
		}
		return runParallelPartitions(func(p int) bool {
			return p >= 0 && p < len(fallbackFlags) && fallbackFlags[p]
		})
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
			// and entryIdx tie-break order) as census-disabled execution. Check
			// whether this partition's actual estimated aggregation footprint plus
			// its spill-read buffer fits alongside retained census state; only fall
			// back when it cannot fit (so a 1-worker query whose partBudget equals
			// all remaining memory does not abandon census on an in-memory sentinel).
			// ForEachChunk reserves spillIOBytes at the actual read boundary.
			spillIOBytes := store.PartitionSpillMinReadMemBytes(x.partIdx)
			if collector.maxMem > 0 {
				if !fullTieBreak && serialSentinels == 0 {
					// When ORDER BY does not break ties uniquely under a memory
					// budget, do not aggregate a sentinel while holding census
					// reservations (which could alter L2/recursive layout and
					// tie-break order). Instead, release all census state cleanly
					// and process partitions wave-by-wave in descending maxUpper
					// order with the exact legacy budget cap, pruning every lower-
					// bound partition as soon as topKHeap certifies the cutoff.
					if activeParts <= 1024 {
						type radixWavePart struct {
							partIdx  int16
							overflow bool
							maxUpper int64
							distinct int64
						}
						var waveBuf [1024]radixWavePart
						nw := 0
						for p := 0; p < activeParts; p++ {
							if store.PartitionRowCount(p) == 0 {
								continue
							}
							o := outs[p]
							isOvf := len(o.cands) == 1 && o.cands[0].isSentinel
							mu := partMaxUpper(p)
							if isOvf {
								mu = math.MaxInt64
							}
							waveBuf[nw] = radixWavePart{
								partIdx:  int16(p),
								overflow: isOvf,
								maxUpper: mu,
								distinct: o.distinct,
							}
							nw++
						}
						resetCollectorForCleanRestart()
						verifyChunkScratch.release(mem)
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
						verifiedPart = nil
						partMaxTiedCount = nil
						sentineled = nil
						mem.releaseAll()

						wave := waveBuf[:nw]
						sort.Slice(wave, func(i, j int) bool {
							if wave[i].overflow != wave[j].overflow {
								return wave[i].overflow
							}
							if wave[i].maxUpper != wave[j].maxUpper {
								return wave[i].maxUpper > wave[j].maxUpper
							}
							return wave[i].partIdx < wave[j].partIdx
						})

						var prunedDistinct int64
						wi := 0
						for wi < nw {
							if err := ctx.Err(); err != nil {
								return err
							}
							fullHeap := len(collector.topKHeap) >= keep && len(collector.topKHeap[0].orderKeys) > 0
							var exactMin int64
							var worstPartIdx int
							if fullHeap {
								exactMin = collector.topKHeap[0].orderKeys[0].I64
								worstPartIdx = int(collector.topKHeap[0].partSeq >> uint(4*radixMaxRecursiveDepth))
							}
							wp := wave[wi]
							if fullHeap && !wp.overflow {
								if wp.maxUpper < exactMin {
									for k := wi; k < nw; k++ {
										prunedDistinct += wave[k].distinct
									}
									break
								}
								if singleOrderBy && wp.maxUpper == exactMin && int(wp.partIdx) > worstPartIdx {
									prunedDistinct += wp.distinct
									wi++
									continue
								}
							}
							// Group the current wave: all overflow partitions first,
							// or a bounded batch from the current maxUpper tier.
							var waveMask [16]uint64
							bandUpper := wp.maxUpper
							bandOvf := wp.overflow
							maxWave := max(p2Workers, 16)
							var singleOrderSlotsNeeded int64
							if singleOrderBy && !bandOvf {
								aboveBand := 0
								for hi := range collector.topKHeap {
									if len(collector.topKHeap[hi].orderKeys) > 0 && collector.topKHeap[hi].orderKeys[0].I64 > bandUpper {
										aboveBand++
									}
								}
								need := keep - aboveBand
								if need < 1 {
									need = 1
								}
								singleOrderSlotsNeeded = int64(need)
								if fullHeap && bandUpper == exactMin {
									if capW := max(need, 4); capW < maxWave {
										maxWave = capW
									}
								}
							}
							added := 0
							var cumBandDistinct int64
							for wi < nw && added < maxWave {
								cur := wave[wi]
								if cur.overflow != bandOvf || cur.maxUpper != bandUpper {
									break
								}
								if fullHeap && !cur.overflow && singleOrderBy && cur.maxUpper == exactMin && int(cur.partIdx) > worstPartIdx {
									prunedDistinct += cur.distinct
									wi++
									continue
								}
								p := int(cur.partIdx)
								waveMask[p>>6] |= 1 << uint(p&63)
								added++
								wi++
								// In a bandUpper==1 tier, every group has exact COUNT(*)=1
								// (zero hash collisions possible). For single ORDER BY
								// COUNT(*) DESC, ties break by ascending partIdx, so the
								// earliest prefix whose cumulative distinct >= slotsNeeded
								// is guaranteed to fill all remaining Top-K slots and
								// prune every subsequent bandUpper==1 partition.
								if singleOrderBy && !bandOvf && bandUpper == 1 {
									cumBandDistinct += cur.distinct
									if cumBandDistinct >= singleOrderSlotsNeeded {
										break
									}
								}
							}
							if added == 0 {
								continue
							}
							useBudget := partBudget
							if hook := radixTopKCensusWaveRestartHook.Load(); hook != nil {
								(*hook)(collector.topKMem, useBudget, partBudget)
							}
							if err := runParallelPartitionsWithBudget(func(p int) bool {
								return waveMask[p>>6]&(1<<uint(p&63)) != 0
							}, useBudget); err != nil {
								return err
							}
						}
						if prunedDistinct > 0 {
							// Matches the existing execDictPreAggTopKCensus convention
							// (outs[p].distinct for skipped partitions at Phase-2b init).
							collector.totalGroups.Add(prunedDistinct)
						}
						return nil
					}
					resetCollectorForCleanRestart()
					verifyChunkScratch.release(mem)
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
					verifiedPart = nil
					partMaxTiedCount = nil
					sentineled = nil
					mem.releaseAll()
					radixTopKCensusLastMemFallbacks.Add(1)
					return runParallelPartitions(nil)
				}
				rc := store.PartitionRowCount(x.partIdx)
				tb := store.PartitionTotalBytes(x.partIdx)
				canZC := (plan.hasStrKey || plan.dictPreAggStr) && !store.parts[x.partIdx].spilled && uint64(tb) <= math.MaxUint32
				worstAgg := plan.worstCasePhase2TableBytes(rc, tb, canZC)
				if canZC {
					worstAgg += radixChunkRefsWorstCaseBytes(len(store.parts[x.partIdx].chunks))
				}
				if !plan.hasStrKey && plan.dictPreAggStr && !canZC {
					worstAgg += max(tb*2, 4096)
				}
				if worstAgg < 4096 {
					worstAgg = 4096
				}
				estAgg := worstAgg
				if partBudget > 0 && estAgg > partBudget {
					estAgg = partBudget
				}
				// Also account for Top-K heap growth or wider replacement-row
				// materialization that harvestTable/replay may perform while
				// the sentinel's hash table and retained census metadata are
				// simultaneously charged to activeHTMem.
				var needTopK int64
				avgRow := plan.entryBytesEstimate() + 256
				if rc > 0 && tb > 0 {
					if est := (tb / rc) * 3; est > avgRow {
						avgRow = est
					}
				}
				if remSlots := keep - len(collector.topKHeap); remSlots > 0 {
					needTopK = int64(remSlots)*avgRow + int64(keep)*radixTopKItemStructBytes
				} else if keep > 0 {
					replBound := tb + 256
					if partBudget > 0 && replBound > partBudget {
						replBound = partBudget
					}
					if replBound < avgRow {
						replBound = avgRow
					}
					needTopK = replBound + int64(keep)*radixTopKItemStructBytes
				}
				remLegacy := collector.maxMem - store.LiveMemBytes() - collector.topKMem
				avail := remLegacy - mem.reserved.Load()
				if avail < estAgg+spillIOBytes+needTopK {
					return fallbackRemainingParallel(true, 0, true)
				}
				// When ORDER BY does not break ties uniquely, keep census
				// reservations from altering aggregatePartitionRec's L2 /
				// recursive-split layout (which assigns different partSeq /
				// entryIdx values). If the census charge shrinks effBudget
				// enough to change the layout choice, release census state
				// and take the fallback before aggregating the sentinel.
				if !fullTieBreak && mem.reserved.Load() > 0 && partBudget > 0 {
					legacyEff := partBudget
					if remLegacy < legacyEff {
						legacyEff = remLegacy
					}
					if legacyEff < 4096 {
						legacyEff = 4096
					}
					withCensusEff := partBudget
					if avail < withCensusEff {
						withCensusEff = avail
					}
					if withCensusEff < 4096 {
						withCensusEff = 4096
					}
					if withCensusEff < legacyEff {
						layoutChanged := worstAgg > withCensusEff
						if !layoutChanged && (!store.parts[x.partIdx].spilled || !plan.hasStrKey) {
							l2Legacy := chooseRadixL2SubPartitions(plan, rc, tb, legacyEff)
							l2Census := chooseRadixL2SubPartitions(plan, rc, tb, withCensusEff)
							if l2Legacy != l2Census || l2Legacy > 0 {
								layoutChanged = true
							}
						}
						if layoutChanged {
							return fallbackRemainingParallel(true, 0, true)
						}
					}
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
			var aggChunkScratch []byte
			aggErr := aggregatePartition(ctx, store, x.partIdx, partSeq, 0, 0, partBudget, &reusableTbl, &l2Split, &aggChunkScratch, scratch)
			// Do not retain uncharged aggregation buffers across census
			// iterations: aggregatePartition subtracts table/L2 charges on
			// return, so release both immediately after each sentinel scan.
			if reusableTbl != nil {
				releaseRadixPartTable(reusableTbl)
				reusableTbl = nil
			}
			if l2Split != nil {
				releaseRadixL2SubSplitter(l2Split)
				l2Split = nil
			}
			aggChunkScratch = nil
			if aggErr != nil {
				return aggErr
			}
			mem.topKMem.Store(collector.topKMem)
			continue
		}
		if verifiedPart[x.partIdx] {
			continue
		}
		verifiedPart[x.partIdx] = true
		radixTopKCensusLastVerifyAttempts.Add(1)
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
			items, itemsMem, err = cp.verifyCensusKeysInPartition(ctx, store, dictRefs, x.partIdx, wantKeys, &verifyChunkScratch, scratch, mem)
		case plan.shape == radixShapeInt64String:
			items, itemsMem, err = cp.verifyCensusKeysInPartitionI64Str(ctx, plan, store, dictRefs, x.partIdx, wantKeys, &verifyChunkScratch, scratch, mem)
		case plan.shape == radixShapeInt64Int64String:
			items, itemsMem, err = cp.verifyCensusKeysInPartitionI64I64Str(ctx, plan, store, dictRefs, x.partIdx, wantKeys, &verifyChunkScratch, scratch, mem)
		default:
			items, itemsMem, err = cp.verifyCensusKeysInPartitionInt64Pair(ctx, plan, store, x.partIdx, wantKeys, &verifyChunkScratch, scratch, mem)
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
		remItemsMem := itemsMem
		for idx := range items {
			it := items[idx]
			items[idx] = radixTopKItem{}
			// Transfer each payload's reservation from the verification batch
			// into the collector heap (or discard it if rejected) so later
			// heap growth in the same batch never double-counts retained rows.
			releasePayload := min(it.memBytes, remItemsMem)
			if releasePayload > 0 {
				mem.release(releasePayload)
				remItemsMem -= releasePayload
			}
			if err := collector.pushGlobalTopKLocked(it); err != nil {
				mem.release(remItemsMem)
				if errors.Is(err, ErrMemoryLimitExceeded) {
					return fallbackRemainingParallel(true, 0, true)
				}
				return err
			}
			mem.topKMem.Store(collector.topKMem)
		}
		mem.release(remItemsMem)
	}

	// If ORDER BY does not uniquely identify every group key, any verified
	// partition with equal-orderKey items at or above the final Top-K cutoff
	// must fall back to aggregatePartition so exact (subPartSeq, entryIdx)
	// tie-break order matches census-disabled execution across LIMIT/OFFSET.
	if !fullTieBreak {
		useStackMask := activeParts <= 512
		var tieMask [8]uint64
		hasTie := false
		fullHeap := len(collector.topKHeap) >= keep && len(collector.topKHeap[0].orderKeys) > 0
		var finalExactMin int64
		var worstPartIdx int
		if fullHeap {
			finalExactMin = collector.topKHeap[0].orderKeys[0].I64
			worstPartIdx = int(collector.topKHeap[0].partSeq >> uint(4*radixMaxRecursiveDepth))
		}
		for p := 0; p < activeParts; p++ {
			runTie := verifiedPart[p] && !sentineled[p] && partMaxTiedCount[p] > 0 &&
				(!fullHeap || partMaxTiedCount[p] > finalExactMin ||
					(partMaxTiedCount[p] == finalExactMin && (!singleOrderBy || p <= worstPartIdx)))
			if runTie {
				hasTie = true
				if useStackMask {
					tieMask[p>>6] |= 1 << uint(p&63)
				}
				sentineled[p] = true
				collector.totalGroups.Add(-outs[p].distinct)
			} else {
				sentineled[p] = false
			}
		}
		if hasTie {
			// When no partition has been released by a serial sentinel (always
			// true whenever collector.maxMem > 0), restart from the exact
			// original Phase 2 input, collector state, headroom, and worker
			// pool so L2/recursive layout and (partSeq, entryIdx) tie ordering
			// match the census-disabled path exactly.
			if serialSentinels == 0 {
				// Restart from a clean collector state so L2/recursive layout
				// and (partSeq, entryIdx) tie ordering match census-disabled
				// execution exactly, while pruning partitions provably below
				// the already-certified (finalExactMin, worstPartIdx) cutoff.
				useSurviveStack := activeParts <= 1024
				var surviveMask [16]uint64
				var surviveFlags []bool
				if !useSurviveStack {
					surviveFlags = make([]bool, activeParts)
				}
				var prunedDistinct int64
				var cumCount1Distinct int64
				for p := 0; p < activeParts; p++ {
					if store.PartitionRowCount(p) == 0 {
						continue
					}
					o := outs[p]
					isOvf := len(o.cands) == 1 && o.cands[0].isSentinel
					mu := partMaxUpper(p)
					if isOvf {
						mu = math.MaxInt64
					}
					keepPart := !fullHeap || isOvf || mu > finalExactMin ||
						(mu == finalExactMin && (!singleOrderBy || p <= worstPartIdx))
					if keepPart && fullHeap && singleOrderBy && !isOvf && finalExactMin == 1 && mu == 1 {
						if cumCount1Distinct >= int64(keep) {
							keepPart = false
						} else {
							cumCount1Distinct += o.distinct
						}
					}
					if keepPart {
						if useSurviveStack {
							surviveMask[p>>6] |= 1 << uint(p&63)
						} else {
							surviveFlags[p] = true
						}
					} else {
						prunedDistinct += o.distinct
					}
				}
				resetCollectorForCleanRestart()
				verifyChunkScratch.release(mem)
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
				verifiedPart = nil
				partMaxTiedCount = nil
				sentineled = nil
				mem.releaseAll()
				if prunedDistinct > 0 {
					collector.totalGroups.Store(prunedDistinct)
				}
				if useSurviveStack {
					return runParallelPartitions(func(p int) bool {
						return surviveMask[p>>6]&(1<<uint(p&63)) != 0
					})
				}
				return runParallelPartitions(func(p int) bool {
					return p >= 0 && p < len(surviveFlags) && surviveFlags[p]
				})
			}
			if useStackMask {
				stripTopKWhere(func(pIdx int) bool {
					return pIdx >= 0 && pIdx < activeParts && tieMask[pIdx>>6]&(1<<uint(pIdx&63)) != 0
				})
			} else {
				stripPartitionsFromTopK(sentineled)
			}
			verifyChunkScratch.release(mem)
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
			verifiedPart = nil
			partMaxTiedCount = nil
			var tieFlags []bool
			if useStackMask {
				sentineled = nil
			} else {
				tieFlags = sentineled
				sentineled = nil
			}
			mem.releaseAll()
			if useStackMask {
				return runParallelPartitions(func(p int) bool {
					return tieMask[p>>6]&(1<<uint(p&63)) != 0
				})
			}
			return runParallelPartitions(func(p int) bool {
				return p >= 0 && p < len(tieFlags) && tieFlags[p]
			})
		}
	}

	return nil
}
