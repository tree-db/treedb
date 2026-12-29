package memtable

import (
	"bytes"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/cespare/xxhash/v2"
)

const (
	appendOnlyHashMinCap = 16
	// Keep max load factor at 70% (7/10) so linear probing stays short and at
	// least 30% of slots remain empty (guaranteeing termination).
	appendOnlyHashLoadNum = 7
	appendOnlyHashLoadDen = 10

	// Pool power-of-2 pointer-free hash slot tables from 256 slots (4 KiB) up to
	// 262,144 slots (4 MiB) via sync.Pool so growth doublings and memtable
	// resets reuse backing memory without pinning quiescent heaps.
	appendOnlyHashSlotPoolMinShift = 8
	appendOnlyHashSlotPoolMaxShift = 18
	appendOnlyHashSlotPoolCount    = appendOnlyHashSlotPoolMaxShift - appendOnlyHashSlotPoolMinShift + 1
)

var appendOnlyHashSlotPools [appendOnlyHashSlotPoolCount]sync.Pool

func appendOnlyHashSlotPoolIndex(capacity int) (int, bool) {
	if capacity < (1<<appendOnlyHashSlotPoolMinShift) || capacity > (1<<appendOnlyHashSlotPoolMaxShift) || capacity&(capacity-1) != 0 {
		return 0, false
	}
	return bits.TrailingZeros(uint(capacity)) - appendOnlyHashSlotPoolMinShift, true
}

func getAppendOnlyHashSlots(capacity int) []appendOnlyHashSlot {
	if idx, ok := appendOnlyHashSlotPoolIndex(capacity); ok {
		if v := appendOnlyHashSlotPools[idx].Get(); v != nil {
			if ptr, ok := v.(*[]appendOnlyHashSlot); ok && ptr != nil && cap(*ptr) == capacity {
				slots := (*ptr)[:capacity]
				clear(slots)
				return slots
			}
		}
	}
	return make([]appendOnlyHashSlot, capacity)
}

func putAppendOnlyHashSlots(slots []appendOnlyHashSlot) {
	if len(slots) == 0 && cap(slots) == 0 {
		return
	}
	if idx, ok := appendOnlyHashSlotPoolIndex(cap(slots)); ok {
		full := slots[:cap(slots)]
		appendOnlyHashSlotPools[idx].Put(&full)
	}
}

// appendOnlyHashSlot is a 100% pointer-free hash table slot (16 bytes on
// 64-bit, 4 slots per 64-byte cache line) so Go's GC completely skips scanning
// the backing slice.
type appendOnlyHashSlot struct {
	hash       uint64
	entryPlus1 int
}

// appendOnlyHashIndex is a pointer-free open-addressed hash table mapping
// arbitrary byte-slice keys (stored in AppendOnly.entries) to their latest
// entry index.
//
// Because AppendOnly represents deletes as tombstone entries rather than
// removing keys from the latest index, slots are never deleted individually;
// overwrites update entryPlus1 in place.
type appendOnlyHashIndex struct {
	slots     []appendOnlyHashSlot
	count     int
	relocated atomic.Uint64
}

func appendOnlyHashMaxLoad(capacity int) int {
	return (capacity * appendOnlyHashLoadNum) / appendOnlyHashLoadDen
}

func appendOnlyHashCapForEntries(n int) int {
	if n <= 0 {
		return appendOnlyHashMinCap
	}
	// Minimum slots s such that (s * 7) / 10 >= n:
	// ceil(n * 10 / 7) = (n*10 + 6) / 7.
	maxInt := int(^uint(0) >> 1)
	var minSlots int
	if n > (maxInt-6)/appendOnlyHashLoadDen {
		minSlots = maxInt
	} else {
		minSlots = (n*appendOnlyHashLoadDen + appendOnlyHashLoadNum - 1) / appendOnlyHashLoadNum
	}
	if minSlots <= appendOnlyHashMinCap {
		return appendOnlyHashMinCap
	}
	// Round up to next power of 2.
	shift := bits.Len(uint(minSlots - 1))
	if shift >= bits.UintSize-1 {
		return 1 << (bits.UintSize - 2)
	}
	return 1 << shift
}

func (t *appendOnlyHashIndex) len() int {
	return t.count
}

func (t *appendOnlyHashIndex) cap() int {
	return len(t.slots)
}

func (t *appendOnlyHashIndex) clear() {
	if len(t.slots) > 0 {
		clear(t.slots)
	}
	t.count = 0
}

func (t *appendOnlyHashIndex) drop() {
	if cap(t.slots) > 0 {
		putAppendOnlyHashSlots(t.slots)
	}
	t.slots = nil
	t.count = 0
}

func (t *appendOnlyHashIndex) reserve(hint int) {
	if hint <= 0 {
		return
	}
	needed := appendOnlyHashCapForEntries(hint)
	if len(t.slots) == 0 {
		t.slots = getAppendOnlyHashSlots(needed)
		return
	}
	if len(t.slots) < needed {
		if t.count == 0 {
			putAppendOnlyHashSlots(t.slots)
			t.slots = getAppendOnlyHashSlots(needed)
		} else {
			t.grow(needed)
		}
	}
}

func (t *appendOnlyHashIndex) grow(newCap int) {
	if newCap < appendOnlyHashMinCap {
		newCap = appendOnlyHashMinCap
	}
	relocated := uint64(t.count)
	newSlots := getAppendOnlyHashSlots(newCap)
	mask := uint64(newCap - 1)
	for _, slot := range t.slots {
		if slot.entryPlus1 == 0 {
			continue
		}
		pos := int(slot.hash & mask)
		for newSlots[pos].entryPlus1 != 0 {
			pos = int(uint64(pos+1) & mask)
		}
		newSlots[pos] = slot
	}
	oldSlots := t.slots
	t.slots = newSlots
	t.relocated.Add(relocated)
	putAppendOnlyHashSlots(oldSlots)
}

func (t *appendOnlyHashIndex) get(entries []appendOnlyEntry, keyChunks, extKeys [][]byte, key []byte) (int, bool) {
	if t.count == 0 || len(t.slots) == 0 {
		return 0, false
	}
	return t.getWithHash(entries, keyChunks, extKeys, key, xxhash.Sum64(key))
}

func (t *appendOnlyHashIndex) getWithHash(entries []appendOnlyEntry, keyChunks, extKeys [][]byte, key []byte, h uint64) (int, bool) {
	slots := t.slots
	n := len(slots)
	if t.count == 0 || n == 0 {
		return 0, false
	}
	mask := uint64(n - 1)
	pos := int(h & mask)
	for {
		slot := slots[pos]
		if slot.entryPlus1 == 0 {
			return 0, false
		}
		if slot.hash == h {
			idx := slot.entryPlus1 - 1
			if idx >= 0 && idx < len(entries) {
				ent := &entries[idx]
				if int(ent.keyLen) == len(key) && bytes.Equal(appendOnlyEntryKeyView(ent, keyChunks, extKeys), key) {
					return idx, true
				}
			}
		}
		pos = int(uint64(pos+1) & mask)
	}
}

func (t *appendOnlyHashIndex) set(entries []appendOnlyEntry, keyChunks, extKeys [][]byte, key []byte, idx int, reserveHint int) {
	t.setWithHash(entries, keyChunks, extKeys, key, xxhash.Sum64(key), idx, reserveHint)
}

func (t *appendOnlyHashIndex) setWithHash(entries []appendOnlyEntry, keyChunks, extKeys [][]byte, key []byte, h uint64, idx int, reserveHint int) {
	if len(t.slots) == 0 {
		hint := reserveHint
		if hint < 1 {
			hint = 1
		}
		t.slots = getAppendOnlyHashSlots(appendOnlyHashCapForEntries(hint))
	}
	slots := t.slots
	mask := uint64(len(slots) - 1)
	pos := int(h & mask)
	for {
		slot := slots[pos]
		if slot.entryPlus1 == 0 {
			slots[pos] = appendOnlyHashSlot{
				hash:       h,
				entryPlus1: idx + 1,
			}
			t.count++
			if t.count > appendOnlyHashMaxLoad(len(slots)) {
				t.grow(len(slots) * 2)
			}
			return
		}
		if slot.hash == h {
			existingIdx := slot.entryPlus1 - 1
			if existingIdx >= 0 && existingIdx < len(entries) {
				ent := &entries[existingIdx]
				if int(ent.keyLen) == len(key) && bytes.Equal(appendOnlyEntryKeyView(ent, keyChunks, extKeys), key) {
					slots[pos].entryPlus1 = idx + 1
					return
				}
			}
		}
		pos = int(uint64(pos+1) & mask)
	}
}

func (t *appendOnlyHashIndex) forEach(fn func(idx int)) {
	if t.count == 0 {
		return
	}
	for _, slot := range t.slots {
		if slot.entryPlus1 != 0 {
			fn(slot.entryPlus1 - 1)
		}
	}
}

func appendOnlyMix64(k uint64) uint64 {
	h := k
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

// appendOnlyHash64Index is a pointer-free, reserve-capable open-addressed hash
// table mapping 8-byte big-endian uint64 keys directly to their latest entry
// index. It shares appendOnlyHashSlot (storing k64 in slot.hash and using
// slot.entryPlus1 == 0 as the empty sentinel so k64 == 0 requires no special
// case) and reuses the package's power-of-2 slot pools.
type appendOnlyHash64Index struct {
	slots     []appendOnlyHashSlot
	count     int
	relocated atomic.Uint64
}

func (t *appendOnlyHash64Index) len() int {
	return t.count
}

func (t *appendOnlyHash64Index) cap() int {
	return len(t.slots)
}

func (t *appendOnlyHash64Index) clear() {
	if len(t.slots) > 0 {
		clear(t.slots)
	}
	t.count = 0
}

func (t *appendOnlyHash64Index) drop() {
	if cap(t.slots) > 0 {
		putAppendOnlyHashSlots(t.slots)
	}
	t.slots = nil
	t.count = 0
}

func (t *appendOnlyHash64Index) reserve(hint int) {
	if hint <= 0 {
		return
	}
	needed := appendOnlyHashCapForEntries(hint)
	if len(t.slots) == 0 {
		t.slots = getAppendOnlyHashSlots(needed)
		return
	}
	if len(t.slots) < needed {
		if t.count == 0 {
			putAppendOnlyHashSlots(t.slots)
			t.slots = getAppendOnlyHashSlots(needed)
		} else {
			t.grow(needed)
		}
	}
}

func (t *appendOnlyHash64Index) grow(newCap int) {
	if newCap < appendOnlyHashMinCap {
		newCap = appendOnlyHashMinCap
	}
	relocated := uint64(t.count)
	newSlots := getAppendOnlyHashSlots(newCap)
	mask := uint64(newCap - 1)
	for _, slot := range t.slots {
		if slot.entryPlus1 == 0 {
			continue
		}
		pos := int(appendOnlyMix64(slot.hash) & mask)
		for newSlots[pos].entryPlus1 != 0 {
			pos = int(uint64(pos+1) & mask)
		}
		newSlots[pos] = slot
	}
	oldSlots := t.slots
	t.slots = newSlots
	t.relocated.Add(relocated)
	putAppendOnlyHashSlots(oldSlots)
}

func (t *appendOnlyHash64Index) get(k64 uint64) (int, bool) {
	slots := t.slots
	n := len(slots)
	if t.count == 0 || n == 0 {
		return 0, false
	}
	mask := uint64(n - 1)
	pos := int(appendOnlyMix64(k64) & mask)
	for {
		slot := slots[pos]
		if slot.entryPlus1 == 0 {
			return 0, false
		}
		if slot.hash == k64 {
			return slot.entryPlus1 - 1, true
		}
		pos = int(uint64(pos+1) & mask)
	}
}

func (t *appendOnlyHash64Index) set(k64 uint64, idx int, reserveHint int) {
	if len(t.slots) == 0 {
		hint := reserveHint
		if hint < 1 {
			hint = 1
		}
		t.slots = getAppendOnlyHashSlots(appendOnlyHashCapForEntries(hint))
	}
	slots := t.slots
	mask := uint64(len(slots) - 1)
	pos := int(appendOnlyMix64(k64) & mask)
	for {
		slot := slots[pos]
		if slot.entryPlus1 == 0 {
			slots[pos] = appendOnlyHashSlot{
				hash:       k64,
				entryPlus1: idx + 1,
			}
			t.count++
			if t.count > appendOnlyHashMaxLoad(len(slots)) {
				t.grow(len(slots) * 2)
			}
			return
		}
		if slot.hash == k64 {
			slots[pos].entryPlus1 = idx + 1
			return
		}
		pos = int(uint64(pos+1) & mask)
	}
}

func (t *appendOnlyHash64Index) forEach(fn func(k64 uint64, idx int)) {
	if t.count == 0 {
		return
	}
	for _, slot := range t.slots {
		if slot.entryPlus1 != 0 {
			fn(slot.hash, slot.entryPlus1-1)
		}
	}
}
