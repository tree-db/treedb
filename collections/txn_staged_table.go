package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"
	"unsafe"
)

const (
	txnStagedLinearThreshold  = 4
	txnStagedMinBucketCap     = 16
	txnStagedBucketEmpty      = uint32(0)
	txnStagedBucketIdxMask    = uint32(0x00FF_FFFF)
	txnStagedBucketTomb       = txnStagedBucketIdxMask
	txnStagedTagShift         = 24
	txnStagedMaxPooledBuckets = txnCollectionStatePoolMaxMapLen * 4 // 32768 uint32 = 128 KiB for <= 0.5 load at 8192 entries
	txnStagedArenaRepackMin   = 256
)

var (
	// txnStagedMaxEntries caps distinct entries to fit the 24-bit bucket index
	// (entryIdx + 1 < txnStagedBucketTomb). Variable so tests can inject a
	// reduced limit to verify the boundary without allocating 16M entries.
	txnStagedMaxEntries    = int(txnStagedBucketIdxMask) - 1
	errTxnStagedEntryLimit = errors.New("collections: transaction staged entry limit exceeded")
)

// txnStagedSortItem packs an 8-byte big-endian key prefix (at the first
// discriminating 8-byte offset shared across the batch) alongside the entry
// index so sorting avoids random keyArena cache misses on almost all comparisons.
type txnStagedSortItem struct {
	prefix uint64
	idx    uint32
}

func txnStagedKeyPrefix8(key []byte) uint64 {
	if len(key) >= 8 {
		return binary.BigEndian.Uint64(key[:8])
	}
	var buf [8]byte
	copy(buf[:], key)
	return binary.BigEndian.Uint64(buf[:])
}

func txnStagedHashKey(key []byte) uint64 {
	return maphash.String(txnStagedHashSeed, unsafeStringFromBytes(key))
}

func txnStagedPackBucket(h uint64, idx int) uint32 {
	tag := uint32(h>>56) << txnStagedTagShift
	return tag | uint32(idx+1)
}

var txnStagedHashSeed = maphash.MakeSeed()

// txnStagedEntry fuses an optional staged write and optional snapshot baseline
// for a single document key stored contiguously inside txnStagedTable.keyArena.
type txnStagedEntry struct {
	write       txnStagedWrite
	baseline    txnSnapBaseline
	keyOff      uint32
	keyLen      uint32
	hasWrite    bool
	hasBaseline bool
}

// txnStagedTable is a pooled, arena-backed flat staged write + baseline table.
// For <= txnStagedLinearThreshold (4) distinct keys it scans entries linearly
// with zero hash-table allocation; above that threshold it maintains a compact
// power-of-two open-addressed uint32 index probed directly by []byte (zero heap
// string(docID) allocation).
type txnStagedTable struct {
	entries          []txnStagedEntry
	buckets          []uint32 // 0=empty, ^uint32(0)=tombstone, else entryIdx+1
	keyArena         []byte
	writeCount       int
	baselineCount    int
	deadCount        int
	deadKeyBytes     int
	tombCount        int
	lastLiveIdx      int
	isStrictlySorted bool
	oversized        bool
}

func unsafeBytesFromStringRO(s string) []byte {
	if len(s) == 0 {
		return nil
	}
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

func nextTxnStagedPow2(n int) int {
	if n <= txnStagedMinBucketCap {
		return txnStagedMinBucketCap
	}
	return 1 << bits.Len(uint(n-1))
}

func (t *txnStagedTable) isAllocated() bool {
	return t.entries != nil
}

func (t *txnStagedTable) len() int {
	return len(t.entries) - t.deadCount
}

func (t *txnStagedTable) writesLen() int {
	return t.writeCount
}

func (t *txnStagedTable) baselinesLen() int {
	return t.baselineCount
}

func (t *txnStagedTable) strictlySorted() bool {
	if t.len() == 0 {
		return true
	}
	return t.isStrictlySorted
}

func (t *txnStagedTable) keyBytes(idx int) []byte {
	e := &t.entries[idx]
	off := int(e.keyOff)
	return t.keyArena[off : off+int(e.keyLen)]
}

func (t *txnStagedTable) keyInArena(s string) bool {
	if len(s) == 0 || cap(t.keyArena) == 0 {
		return false
	}
	base := uintptr(unsafe.Pointer(unsafe.SliceData(t.keyArena)))
	end := base + uintptr(cap(t.keyArena))
	p := uintptr(unsafe.Pointer(unsafe.StringData(s)))
	return p >= base && p < end
}

func (t *txnStagedTable) keyString(idx int) string {
	e := &t.entries[idx]
	if e.hasWrite && len(e.write.docID) > 0 {
		return unsafeStringFromBytes(e.write.docID)
	}
	off := int(e.keyOff)
	return unsafeStringFromBytes(t.keyArena[off : off+int(e.keyLen)])
}

func (t *txnStagedTable) ensure(
	initCap int,
	pooledEntries []txnStagedEntry,
	pooledBuckets []uint32,
	pooledKeyArena []byte,
) (oversized bool, usedPooledEntries, usedPooledBuckets, usedPooledArena bool) {
	if initCap > txnCollectionStatePoolMaxMapLen {
		t.oversized = true
	}
	if t.entries != nil {
		return t.oversized, false, false, false
	}
	if initCap < txnStagedLinearThreshold {
		initCap = txnStagedLinearThreshold
	}
	if !t.oversized && initCap <= txnCollectionStatePoolMaxMapLen {
		if pooledEntries != nil && cap(pooledEntries) <= txnCollectionStatePoolMaxMapLen {
			t.entries = pooledEntries[:0]
			usedPooledEntries = true
		} else {
			t.entries = make([]txnStagedEntry, 0, initCap)
		}
		if pooledKeyArena != nil && cap(pooledKeyArena) <= txnCollectionStatePoolMaxArenaCap {
			t.keyArena = pooledKeyArena[:0]
			usedPooledArena = true
		} else {
			arenaCap := initCap * 16
			if arenaCap > txnCollectionStatePoolMaxArenaCap {
				arenaCap = txnCollectionStatePoolMaxArenaCap
			}
			t.keyArena = make([]byte, 0, arenaCap)
		}
		if initCap > txnStagedLinearThreshold {
			needBuckets := nextTxnStagedPow2(initCap * 2)
			if pooledBuckets != nil && cap(pooledBuckets) >= needBuckets && cap(pooledBuckets) <= txnStagedMaxPooledBuckets {
				t.buckets = pooledBuckets[:needBuckets]
				clear(t.buckets)
				usedPooledBuckets = true
			} else if needBuckets <= txnStagedMaxPooledBuckets {
				t.buckets = make([]uint32, needBuckets)
			} else {
				t.buckets = make([]uint32, needBuckets)
				t.oversized = true
			}
		} else if pooledBuckets != nil && cap(pooledBuckets) <= txnStagedMaxPooledBuckets {
			// Retain pooled capacity with len == 0 so linear mode avoids hashing
			// while promoting later reuses the backing slice without allocation.
			t.buckets = pooledBuckets[:0]
			usedPooledBuckets = true
		}
	} else {
		t.entries = make([]txnStagedEntry, 0, initCap)
		arenaCap := initCap * 16
		if arenaCap > txnCollectionStatePoolMaxArenaCap {
			arenaCap = txnCollectionStatePoolMaxArenaCap
		}
		t.keyArena = make([]byte, 0, arenaCap)
		if initCap > txnStagedLinearThreshold {
			t.buckets = make([]uint32, nextTxnStagedPow2(initCap*2))
		}
	}
	t.writeCount = 0
	t.baselineCount = 0
	t.deadCount = 0
	t.deadKeyBytes = 0
	t.tombCount = 0
	t.lastLiveIdx = -1
	t.isStrictlySorted = true
	return t.oversized, usedPooledEntries, usedPooledBuckets, usedPooledArena
}

func (t *txnStagedTable) appendKey(key []byte) (off, length uint32) {
	n := uint64(len(key))
	cur := uint64(len(t.keyArena))
	if n > math.MaxUint32 || cur > math.MaxUint32 || n > math.MaxUint32-cur {
		panic("collections: txnStagedTable keyArena overflow")
	}
	needed64 := cur + n
	if needed64 > uint64(math.MaxInt) {
		panic("collections: txnStagedTable keyArena overflow")
	}
	off = uint32(cur)
	length = uint32(n)
	if uint64(cap(t.keyArena))-cur < n {
		curCap := uint64(cap(t.keyArena))
		var newCap64 uint64
		if curCap > uint64(math.MaxInt)/2 {
			newCap64 = uint64(math.MaxInt)
		} else {
			newCap64 = curCap * 2
		}
		if newCap64 < 64 {
			newCap64 = 64
		}
		if newCap64 < needed64 {
			newCap64 = needed64
		}
		if newCap64 > math.MaxUint32 {
			newCap64 = math.MaxUint32
		}
		if newCap64 > uint64(math.MaxInt) {
			panic("collections: txnStagedTable keyArena overflow")
		}
		next := make([]byte, len(t.keyArena), int(newCap64))
		copy(next, t.keyArena)
		t.keyArena = next
	}
	t.keyArena = append(t.keyArena, key...)
	return off, length
}

func (t *txnStagedTable) rehash(newCap int) {
	if newCap < txnStagedMinBucketCap {
		newCap = txnStagedMinBucketCap
	}
	newCap = nextTxnStagedPow2(newCap)
	if newCap > txnStagedMaxPooledBuckets {
		t.oversized = true
	}
	var buckets []uint32
	if t.buckets != nil && cap(t.buckets) >= newCap && cap(t.buckets) <= txnStagedMaxPooledBuckets {
		buckets = t.buckets[:newCap]
		clear(buckets)
	} else {
		buckets = make([]uint32, newCap)
	}
	mask := uint64(newCap - 1)
	for i := range t.entries {
		e := &t.entries[i]
		if !e.hasWrite && !e.hasBaseline {
			continue
		}
		h := txnStagedHashKey(t.keyArena[int(e.keyOff) : int(e.keyOff)+int(e.keyLen)])
		slot := int(h & mask)
		for buckets[slot] != txnStagedBucketEmpty {
			slot = (slot + 1) & int(mask)
		}
		buckets[slot] = txnStagedPackBucket(h, i)
	}
	t.buckets = buckets
	t.tombCount = 0
}

func (t *txnStagedTable) ensureBucketForInsert() (rehashed bool) {
	live := t.len()
	if len(t.buckets) == 0 {
		if live+1 <= txnStagedLinearThreshold {
			return false
		}
		t.rehash((live + 1) * 2)
		return true
	}
	if (live+t.tombCount+1)*2 > len(t.buckets) {
		if t.deadCount > 0 && t.deadCount >= len(t.entries)/2 {
			t.compact()
			if len(t.buckets) == 0 && t.len()+1 > txnStagedLinearThreshold {
				t.rehash((t.len() + 1) * 2)
			}
			return true
		}
		newCap := len(t.buckets)
		if (live+1)*2 > newCap {
			newCap *= 2
		}
		t.rehash(newCap)
		return true
	}
	return false
}

func (t *txnStagedTable) findBucketSlotHash(key []byte, h uint64) (bucketSlot int, entryIdx int, found bool) {
	mask := len(t.buckets) - 1
	tag := uint32(h >> 56)
	slot := int(h) & mask
	firstTomb := -1
	for {
		v := t.buckets[slot]
		if v == txnStagedBucketEmpty {
			if firstTomb >= 0 {
				return firstTomb, -1, false
			}
			return slot, -1, false
		}
		if v == txnStagedBucketTomb {
			if firstTomb < 0 {
				firstTomb = slot
			}
		} else if v>>txnStagedTagShift == tag {
			idx := int((v & txnStagedBucketIdxMask) - 1)
			if bytes.Equal(t.keyBytes(idx), key) {
				return slot, idx, true
			}
		}
		slot = (slot + 1) & mask
	}
}

func (t *txnStagedTable) findBucketSlot(key []byte) (bucketSlot int, entryIdx int, found bool) {
	return t.findBucketSlotHash(key, txnStagedHashKey(key))
}

func (t *txnStagedTable) lookupBytes(key []byte) (int, bool) {
	if len(t.entries) == 0 {
		return -1, false
	}
	if len(t.buckets) == 0 {
		for i := range t.entries {
			e := &t.entries[i]
			if !e.hasWrite && !e.hasBaseline {
				continue
			}
			if bytes.Equal(t.keyBytes(i), key) {
				return i, true
			}
		}
		return -1, false
	}
	_, idx, ok := t.findBucketSlot(key)
	return idx, ok
}

func (t *txnStagedTable) lookupString(key string) (int, bool) {
	return t.lookupBytes(unsafeBytesFromStringRO(key))
}

func (t *txnStagedTable) getWriteBytes(key []byte) (txnStagedWrite, bool) {
	idx, ok := t.lookupBytes(key)
	if !ok || !t.entries[idx].hasWrite {
		return txnStagedWrite{}, false
	}
	return t.entries[idx].write, true
}

func (t *txnStagedTable) getWriteString(key string) (txnStagedWrite, bool) {
	return t.getWriteBytes(unsafeBytesFromStringRO(key))
}

func (t *txnStagedTable) hasWriteBytes(key []byte) bool {
	idx, ok := t.lookupBytes(key)
	return ok && t.entries[idx].hasWrite
}

func (t *txnStagedTable) hasWriteString(key string) bool {
	return t.hasWriteBytes(unsafeBytesFromStringRO(key))
}

func (t *txnStagedTable) getBaselineBytes(key []byte) (txnSnapBaseline, bool) {
	idx, ok := t.lookupBytes(key)
	if !ok || !t.entries[idx].hasBaseline {
		return txnSnapBaseline{}, false
	}
	return t.entries[idx].baseline, true
}

func (t *txnStagedTable) getBaselineString(key string) (txnSnapBaseline, bool) {
	return t.getBaselineBytes(unsafeBytesFromStringRO(key))
}

func (t *txnStagedTable) hasBaselineBytes(key []byte) bool {
	idx, ok := t.lookupBytes(key)
	return ok && t.entries[idx].hasBaseline
}

func (t *txnStagedTable) hasBaselineString(key string) bool {
	return t.hasBaselineBytes(unsafeBytesFromStringRO(key))
}

// upsertEntryBytes returns the index of the live entry matching key, or
// appends a new empty entry (updating isStrictlySorted and hash buckets).
func (t *txnStagedTable) upsertEntryBytes(key []byte) (idx int, isNew bool, err error) {
	var (
		h          uint64
		hashed     bool
		insertSlot int
		rehashed   bool
	)
	if len(t.buckets) > 0 {
		h = txnStagedHashKey(key)
		hashed = true
		var existingIdx int
		var ok bool
		insertSlot, existingIdx, ok = t.findBucketSlotHash(key, h)
		if ok {
			return existingIdx, false, nil
		}
		if len(t.entries) >= txnStagedMaxEntries {
			return -1, false, errTxnStagedEntryLimit
		}
		rehashed = t.ensureBucketForInsert()
	} else {
		for i := range t.entries {
			e := &t.entries[i]
			if !e.hasWrite && !e.hasBaseline {
				continue
			}
			if bytes.Equal(t.keyBytes(i), key) {
				return i, false, nil
			}
		}
		if len(t.entries) >= txnStagedMaxEntries {
			return -1, false, errTxnStagedEntryLimit
		}
		rehashed = t.ensureBucketForInsert()
	}

	off, length := t.appendKey(key)
	newIdx := len(t.entries)
	if newIdx == 0 {
		t.isStrictlySorted = true
		t.lastLiveIdx = 0
	} else if t.isStrictlySorted {
		if t.lastLiveIdx >= 0 && bytes.Compare(t.keyBytes(t.lastLiveIdx), key) >= 0 {
			t.isStrictlySorted = false
		}
		t.lastLiveIdx = newIdx
	} else {
		t.lastLiveIdx = newIdx
	}

	t.entries = append(t.entries, txnStagedEntry{
		keyOff: off,
		keyLen: length,
	})
	if len(t.entries) > txnCollectionStatePoolMaxMapLen {
		t.oversized = true
	}
	if len(t.buckets) > 0 {
		if !hashed {
			h = txnStagedHashKey(key)
		}
		if rehashed || !hashed {
			insertSlot, _, _ = t.findBucketSlotHash(key, h)
		}
		if t.buckets[insertSlot] == txnStagedBucketTomb {
			t.tombCount--
		}
		t.buckets[insertSlot] = txnStagedPackBucket(h, newIdx)
	}
	return newIdx, true, nil
}

func (t *txnStagedTable) setWriteAndBaselineBytes(key []byte, w txnStagedWrite, b txnSnapBaseline, captureBaseline bool) (prev txnStagedWrite, hadPrev bool, err error) {
	idx, _, err := t.upsertEntryBytes(key)
	if err != nil {
		return txnStagedWrite{}, false, err
	}
	e := &t.entries[idx]
	if captureBaseline && !e.hasBaseline {
		e.baseline = b
		e.hasBaseline = true
		t.baselineCount++
	}
	if e.hasWrite {
		prev = e.write
		hadPrev = true
	} else {
		e.hasWrite = true
		t.writeCount++
	}
	e.write = w
	return prev, hadPrev, nil
}

func (t *txnStagedTable) upsertEntryString(key string) (int, bool, error) {
	return t.upsertEntryBytes(unsafeBytesFromStringRO(key))
}

func (t *txnStagedTable) setWriteBytes(key []byte, w txnStagedWrite) (prev txnStagedWrite, hadPrev bool, err error) {
	idx, _, err := t.upsertEntryBytes(key)
	if err != nil {
		return txnStagedWrite{}, false, err
	}
	e := &t.entries[idx]
	if e.hasWrite {
		prev = e.write
		hadPrev = true
	} else {
		e.hasWrite = true
		t.writeCount++
	}
	e.write = w
	return prev, hadPrev, nil
}

func (t *txnStagedTable) setWriteString(key string, w txnStagedWrite) (prev txnStagedWrite, hadPrev bool, err error) {
	return t.setWriteBytes(unsafeBytesFromStringRO(key), w)
}

func (t *txnStagedTable) captureBaselineBytes(key []byte, b txnSnapBaseline) (bool, error) {
	idx, _, err := t.upsertEntryBytes(key)
	if err != nil {
		return false, err
	}
	e := &t.entries[idx]
	if e.hasBaseline {
		return false, nil
	}
	e.baseline = b
	e.hasBaseline = true
	t.baselineCount++
	return true, nil
}

func (t *txnStagedTable) captureBaselineString(key string, b txnSnapBaseline) (bool, error) {
	return t.captureBaselineBytes(unsafeBytesFromStringRO(key), b)
}

func (t *txnStagedTable) putBaselineBytes(key []byte, b txnSnapBaseline) error {
	idx, _, err := t.upsertEntryBytes(key)
	if err != nil {
		return err
	}
	e := &t.entries[idx]
	if !e.hasBaseline {
		e.hasBaseline = true
		t.baselineCount++
	}
	e.baseline = b
	return nil
}

func (t *txnStagedTable) putBaselineString(key string, b txnSnapBaseline) error {
	return t.putBaselineBytes(unsafeBytesFromStringRO(key), b)
}

func (t *txnStagedTable) removeDeadEntry(idx int, key []byte) {
	if len(t.buckets) > 0 {
		if slot, foundIdx, ok := t.findBucketSlot(key); ok && foundIdx == idx {
			t.buckets[slot] = txnStagedBucketTomb
			t.tombCount++
		}
	}
	t.deadKeyBytes += int(t.entries[idx].keyLen)
	t.entries[idx] = txnStagedEntry{}
	if idx == len(t.entries)-1 {
		t.entries = t.entries[:idx]
	} else {
		t.deadCount++
	}
	if t.len() == 0 {
		clear(t.entries)
		t.entries = t.entries[:0]
		t.keyArena = t.keyArena[:0]
		if len(t.buckets) > 0 {
			clear(t.buckets)
			t.buckets = t.buckets[:0]
		}
		t.deadCount = 0
		t.deadKeyBytes = 0
		t.tombCount = 0
		t.lastLiveIdx = -1
		t.isStrictlySorted = true
		return
	}
	if idx == t.lastLiveIdx {
		newLast := -1
		for i := len(t.entries) - 1; i >= 0; i-- {
			if t.entries[i].hasWrite || t.entries[i].hasBaseline {
				newLast = i
				break
			}
		}
		t.lastLiveIdx = newLast
	}
	if (t.deadCount > 0 && t.deadCount >= len(t.entries)/2) ||
		(t.deadKeyBytes >= txnStagedArenaRepackMin && t.deadKeyBytes*2 >= len(t.keyArena)) {
		t.compact()
	}
}

func (t *txnStagedTable) deleteWriteBytes(key []byte) bool {
	idx, ok := t.lookupBytes(key)
	if !ok {
		return false
	}
	e := &t.entries[idx]
	if !e.hasWrite {
		return false
	}
	e.hasWrite = false
	e.write = txnStagedWrite{}
	t.writeCount--
	if !e.hasBaseline {
		t.removeDeadEntry(idx, key)
	}
	return true
}

func (t *txnStagedTable) deleteWriteString(key string) bool {
	return t.deleteWriteBytes(unsafeBytesFromStringRO(key))
}

func (t *txnStagedTable) deleteBaselineBytes(key []byte) bool {
	idx, ok := t.lookupBytes(key)
	if !ok {
		return false
	}
	e := &t.entries[idx]
	if !e.hasBaseline {
		return false
	}
	e.hasBaseline = false
	e.baseline = txnSnapBaseline{}
	t.baselineCount--
	if !e.hasWrite {
		t.removeDeadEntry(idx, key)
	}
	return true
}

func (t *txnStagedTable) deleteBaselineString(key string) bool {
	return t.deleteBaselineBytes(unsafeBytesFromStringRO(key))
}

// clearAllWrites removes every staged write while keeping existing baselines
// (unless a key had only a write, in which case its entry is removed cleanly).
func (t *txnStagedTable) clearAllWrites() {
	if t.writeCount == 0 {
		return
	}
	for i := range t.entries {
		e := &t.entries[i]
		if e.hasWrite {
			e.hasWrite = false
			e.write = txnStagedWrite{}
			t.writeCount--
			if !e.hasBaseline {
				t.deadCount++
				t.deadKeyBytes += int(e.keyLen)
			}
		}
	}
	t.compact()
}

// compact drops dead entries in-order, recomputes isStrictlySorted if needed,
// repacks keyArena when dead bytes exceed threshold, and rebuilds buckets
// (or drops buckets when live <= txnStagedLinearThreshold).
func (t *txnStagedTable) compact() {
	if len(t.entries) == 0 {
		t.deadCount = 0
		t.deadKeyBytes = 0
		t.tombCount = 0
		t.lastLiveIdx = -1
		t.isStrictlySorted = true
		t.keyArena = t.keyArena[:0]
		if len(t.buckets) > 0 {
			clear(t.buckets)
			t.buckets = t.buckets[:0]
		}
		return
	}
	dst := 0
	sorted := true
	for i := range t.entries {
		e := t.entries[i]
		if !e.hasWrite && !e.hasBaseline {
			continue
		}
		if sorted && dst > 0 {
			prev := &t.entries[dst-1]
			prevKey := t.keyArena[int(prev.keyOff) : int(prev.keyOff)+int(prev.keyLen)]
			curKey := t.keyArena[int(e.keyOff) : int(e.keyOff)+int(e.keyLen)]
			if bytes.Compare(prevKey, curKey) >= 0 {
				sorted = false
			}
		}
		t.entries[dst] = e
		dst++
	}
	clear(t.entries[dst:])
	t.entries = t.entries[:dst]
	if dst == 0 {
		t.keyArena = t.keyArena[:0]
		t.deadKeyBytes = 0
	} else if t.deadKeyBytes >= txnStagedArenaRepackMin && t.deadKeyBytes*2 >= len(t.keyArena) {
		writeOff := 0
		for i := 0; i < dst; i++ {
			e := &t.entries[i]
			klen := int(e.keyLen)
			off := int(e.keyOff)
			if off != writeOff {
				copy(t.keyArena[writeOff:writeOff+klen], t.keyArena[off:off+klen])
				e.keyOff = uint32(writeOff)
			}
			writeOff += klen
		}
		t.keyArena = t.keyArena[:writeOff]
		t.deadKeyBytes = 0
	}
	t.deadCount = 0
	t.tombCount = 0
	t.lastLiveIdx = dst - 1
	t.isStrictlySorted = sorted
	if dst <= txnStagedLinearThreshold {
		if len(t.buckets) > 0 {
			clear(t.buckets)
			t.buckets = t.buckets[:0]
		}
		return
	}
	t.rehash(dst * 2)
}

// pruneBaselines drops baseline-only entries for which keep(key) returns false
// in a single order-preserving compaction pass.
func (t *txnStagedTable) pruneBaselines(keep func(key string) bool) {
	if t.baselineCount == 0 {
		return
	}
	pruned := false
	for i := range t.entries {
		e := &t.entries[i]
		if !e.hasBaseline || e.hasWrite {
			continue
		}
		key := t.keyString(i)
		if keep != nil && keep(key) {
			continue
		}
		e.hasBaseline = false
		e.baseline = txnSnapBaseline{}
		t.baselineCount--
		t.deadCount++
		t.deadKeyBytes += int(e.keyLen)
		pruned = true
	}
	if pruned {
		t.compact()
	}
}

func (t *txnStagedTable) forEachWrite(fn func(key string, w txnStagedWrite) bool) {
	if t.writeCount == 0 {
		return
	}
	for i := range t.entries {
		e := &t.entries[i]
		if !e.hasWrite {
			continue
		}
		if !fn(t.keyString(i), e.write) {
			return
		}
	}
}

func (t *txnStagedTable) forEachWriteWithBaseline(fn func(key string, w txnStagedWrite, b txnSnapBaseline, hasBaseline bool) bool) {
	if t.writeCount == 0 {
		return
	}
	for i := range t.entries {
		e := &t.entries[i]
		if !e.hasWrite {
			continue
		}
		if !fn(t.keyString(i), e.write, e.baseline, e.hasBaseline) {
			return
		}
	}
}

func (t *txnStagedTable) forEachBaseline(fn func(key string, b txnSnapBaseline) bool) {
	if t.baselineCount == 0 {
		return
	}
	for i := range t.entries {
		e := &t.entries[i]
		if !e.hasBaseline {
			continue
		}
		if !fn(t.keyString(i), e.baseline) {
			return
		}
	}
}

// appendSortedWriteItems appends indices of live entries with hasWrite==true
// paired with their discriminating 8-byte big-endian key prefix in strictly
// ascending key order. When isStrictlySorted is true it performs a single
// linear scan with 0 key comparisons.
func (t *txnStagedTable) appendSortedWriteItems(dst []txnStagedSortItem) ([]txnStagedSortItem, int) {
	if t.writeCount == 0 {
		return dst, 0
	}
	start := len(dst)
	if cap(dst)-start < t.writeCount {
		next := make([]txnStagedSortItem, start, start+t.writeCount)
		copy(next, dst)
		dst = next
	}
	sorted := t.strictlySorted()
	var (
		firstPrefix uint64
		allSame     = true
		minLen      = math.MaxInt
		seenFirst   bool
	)
	for i := range t.entries {
		e := &t.entries[i]
		if !e.hasWrite {
			continue
		}
		if sorted {
			dst = append(dst, txnStagedSortItem{idx: uint32(i)})
			continue
		}
		kLen := int(e.keyLen)
		kOff := int(e.keyOff)
		key := t.keyArena[kOff : kOff+kLen]
		p := txnStagedKeyPrefix8(key)
		if !seenFirst {
			firstPrefix = p
			seenFirst = true
		} else if p != firstPrefix {
			allSame = false
		}
		if kLen < minLen {
			minLen = kLen
		}
		dst = append(dst, txnStagedSortItem{prefix: p, idx: uint32(i)})
	}
	if sorted || len(dst)-start <= 1 {
		return dst, 0
	}
	// If every key shares the same leading 8-byte chunk(s) (e.g. "doc-0000XXXX"),
	// advance cmpOff by 8-byte steps until prefixes discriminate.
	cmpOff := 0
	items := dst[start:]
	for allSame && minLen >= cmpOff+8 {
		nextOff := cmpOff + 8
		k0 := t.keyBytes(int(items[0].idx))
		firstPrefix = txnStagedKeyPrefix8(k0[nextOff:])
		items[0].prefix = firstPrefix
		allSame = true
		for j := 1; j < len(items); j++ {
			kj := t.keyBytes(int(items[j].idx))
			p := txnStagedKeyPrefix8(kj[nextOff:])
			items[j].prefix = p
			if p != firstPrefix {
				allSame = false
			}
		}
		cmpOff = nextOff
	}
	comps := 0
	slices.SortFunc(items, func(a, b txnStagedSortItem) int {
		comps++
		if a.prefix != b.prefix {
			if a.prefix < b.prefix {
				return -1
			}
			return 1
		}
		return bytes.Compare(t.keyBytes(int(a.idx))[cmpOff:], t.keyBytes(int(b.idx))[cmpOff:])
	})
	return dst, comps
}

// cloneWritesOnly returns a compact snapshot containing all staged writes and
// their associated baselines (if any), preserving key order and isStrictlySorted.
func (t *txnStagedTable) cloneWritesOnly() *txnStagedTable {
	if t.writeCount == 0 {
		return nil
	}
	var totalKeyBytes int
	for i := range t.entries {
		e := &t.entries[i]
		if e.hasWrite {
			totalKeyBytes += int(e.keyLen)
		}
	}
	out := &txnStagedTable{
		entries:          make([]txnStagedEntry, 0, t.writeCount),
		keyArena:         make([]byte, 0, totalKeyBytes),
		writeCount:       t.writeCount,
		lastLiveIdx:      -1,
		isStrictlySorted: true,
	}
	for i := range t.entries {
		e := t.entries[i]
		if !e.hasWrite {
			continue
		}
		kLen := int(e.keyLen)
		kOff := int(e.keyOff)
		newOff := uint32(len(out.keyArena))
		out.keyArena = append(out.keyArena, t.keyArena[kOff:kOff+kLen]...)
		e.keyOff = newOff
		if e.hasBaseline {
			out.baselineCount++
		}
		if out.isStrictlySorted && len(out.entries) > 0 {
			prev := &out.entries[len(out.entries)-1]
			prevKey := out.keyArena[int(prev.keyOff) : int(prev.keyOff)+int(prev.keyLen)]
			curKey := out.keyArena[int(newOff) : int(newOff)+kLen]
			if bytes.Compare(prevKey, curKey) >= 0 {
				out.isStrictlySorted = false
			}
		}
		out.entries = append(out.entries, e)
	}
	out.lastLiveIdx = len(out.entries) - 1
	return out
}

// restoreFromSavepoint restores writes and baselines from saved while keeping
// any pre-existing baseline-only entries and any keys for which keepBaseline
// returns true. Newly added write-only entries (not in saved and not kept by
// keepBaseline) are dropped cleanly so no ghost entries remain.
func (t *txnStagedTable) restoreFromSavepoint(saved *txnStagedTable, keepBaseline func(key string) bool) error {
	// Ensure saved has a bucket index if large so membership checks stay O(1).
	if saved != nil && len(saved.entries) > txnStagedLinearThreshold && len(saved.buckets) == 0 {
		saved.rehash(len(saved.entries) * 2)
	}
	// Fast check: are there any surviving baseline-only entries not in saved?
	hasOtherBaselines := false
	for i := range t.entries {
		e := &t.entries[i]
		if !e.hasBaseline {
			continue
		}
		key := t.keyBytes(i)
		if saved != nil && saved.hasWriteBytes(key) {
			continue
		}
		if !e.hasWrite || (keepBaseline != nil && keepBaseline(t.keyString(i))) {
			hasOtherBaselines = true
			break
		}
	}

	if !hasOtherBaselines {
		clear(t.entries)
		t.entries = t.entries[:0]
		t.keyArena = t.keyArena[:0]
		if len(t.buckets) > 0 {
			clear(t.buckets)
			t.buckets = t.buckets[:0]
		}
		t.writeCount = 0
		t.baselineCount = 0
		t.deadCount = 0
		t.deadKeyBytes = 0
		t.tombCount = 0
		t.lastLiveIdx = -1
		t.isStrictlySorted = true
		if saved == nil || saved.writeCount == 0 {
			return nil
		}
		if cap(t.entries) < len(saved.entries) {
			t.entries = make([]txnStagedEntry, len(saved.entries))
		} else {
			t.entries = t.entries[:len(saved.entries)]
		}
		copy(t.entries, saved.entries)
		if cap(t.keyArena) < len(saved.keyArena) {
			t.keyArena = make([]byte, len(saved.keyArena))
		} else {
			t.keyArena = t.keyArena[:len(saved.keyArena)]
		}
		copy(t.keyArena, saved.keyArena)
		t.writeCount = saved.writeCount
		t.baselineCount = saved.baselineCount
		t.lastLiveIdx = len(t.entries) - 1
		t.isStrictlySorted = saved.isStrictlySorted
		if len(t.entries) > txnCollectionStatePoolMaxMapLen {
			t.oversized = true
		}
		if len(t.entries) > txnStagedLinearThreshold {
			t.rehash(len(t.entries) * 2)
		}
		return nil
	}

	// Preserve baseline-only entries (and keepBaseline entries), drop all other
	// writes, then re-apply saved entries cleanly and compact.
	for i := range t.entries {
		e := &t.entries[i]
		if !e.hasWrite && !e.hasBaseline {
			continue
		}
		if e.hasWrite {
			keyStr := t.keyString(i)
			if !e.hasBaseline || (keepBaseline == nil || !keepBaseline(keyStr)) {
				if e.hasBaseline {
					e.hasBaseline = false
					e.baseline = txnSnapBaseline{}
					t.baselineCount--
				}
			}
			e.hasWrite = false
			e.write = txnStagedWrite{}
			t.writeCount--
			if !e.hasBaseline {
				t.deadCount++
				t.deadKeyBytes += int(e.keyLen)
			}
		}
	}
	t.compact()
	if saved != nil && saved.writeCount > 0 {
		for i := range saved.entries {
			se := saved.entries[i]
			if !se.hasWrite {
				continue
			}
			k := saved.keyBytes(i)
			idx, _, err := t.upsertEntryBytes(k)
			if err != nil {
				return err
			}
			e := &t.entries[idx]
			if !e.hasWrite {
				e.hasWrite = true
				t.writeCount++
			}
			e.write = se.write
			if se.hasBaseline {
				if !e.hasBaseline {
					e.hasBaseline = true
					t.baselineCount++
				}
				e.baseline = se.baseline
			}
		}
	}
	return nil
}

func (t *txnStagedTable) clearKeepCap() {
	if t.entries != nil {
		clear(t.entries)
		t.entries = t.entries[:0]
	}
	if t.keyArena != nil {
		t.keyArena = t.keyArena[:0]
	}
	if t.buckets != nil {
		clear(t.buckets)
	}
	t.writeCount = 0
	t.baselineCount = 0
	t.deadCount = 0
	t.deadKeyBytes = 0
	t.tombCount = 0
	t.lastLiveIdx = -1
	t.isStrictlySorted = true
}

// resetForPool clears every GC-pointer field and returns bounded backing buffers
// to be stashed on txnCollectionState, dropping any oversized buffers.
func (t *txnStagedTable) resetForPool(
	prevOversized bool,
	prevPooledEntries []txnStagedEntry,
	prevPooledBuckets []uint32,
	prevPooledArena []byte,
) (pooledEntries []txnStagedEntry, pooledBuckets []uint32, pooledArena []byte) {
	dropTable := prevOversized || t.oversized || cap(t.entries) > txnCollectionStatePoolMaxMapLen
	if t.entries != nil {
		clear(t.entries)
	}
	if dropTable {
		pooledEntries = nil
		pooledBuckets = nil
		pooledArena = nil
	} else {
		if t.entries != nil {
			pooledEntries = t.entries[:0]
		} else {
			pooledEntries = prevPooledEntries
		}
		if t.buckets != nil {
			if cap(t.buckets) <= txnStagedMaxPooledBuckets {
				clear(t.buckets)
				pooledBuckets = t.buckets[:0]
			} else {
				pooledBuckets = nil
			}
		} else {
			pooledBuckets = prevPooledBuckets
		}
		if t.keyArena != nil {
			if cap(t.keyArena) <= txnCollectionStatePoolMaxArenaCap {
				pooledArena = t.keyArena[:0]
			} else {
				pooledArena = nil
			}
		} else {
			pooledArena = prevPooledArena
		}
	}
	*t = txnStagedTable{}
	return pooledEntries, pooledBuckets, pooledArena
}
