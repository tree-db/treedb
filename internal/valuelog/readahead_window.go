package valuelog

import (
	"io"
	"sync"
)

const (
	readAheadSlotBufPoolMaxBytes   = 12 << 20 // 12 MiB retained across all buckets
	readAheadSlotBufPoolMaxEntries = 32
)

var readAheadSlotBufClassSizes = [...]int{
	128 << 10, // 128 KiB (1 slot)
	256 << 10, // 256 KiB (2 slots)
	512 << 10, // 512 KiB (4 slots)
	1 << 20,   // 1 MiB   (8 slots)
	2 << 20,   // 2 MiB   (16 slots)
	3 << 20,   // 3 MiB   (24 slots)
}

const (
	readAheadSlotBufFairBytes   = readAheadSlotBufPoolMaxBytes / len(readAheadSlotBufClassSizes)   // 2 MiB per class
	readAheadSlotBufFairEntries = readAheadSlotBufPoolMaxEntries / len(readAheadSlotBufClassSizes) // 5 entries per class
)

type readAheadSlotBufFreelist struct {
	mu         sync.Mutex
	buckets    [len(readAheadSlotBufClassSizes)][][]byte
	entries    int
	totalBytes int
}

var readAheadSlotBufPool readAheadSlotBufFreelist

func readAheadSlotBufClassIndex(need int) int {
	for i, size := range readAheadSlotBufClassSizes {
		if need <= size {
			return i
		}
	}
	return -1
}

func readAheadSlotBufExactClassIndex(capBytes int) int {
	for i, size := range readAheadSlotBufClassSizes {
		if capBytes == size {
			return i
		}
	}
	return -1
}

// tryGetReadAheadSlotBuf pops a slice with len == cap == bucketCap (rounded up
// to the smallest pool bucket >= need) if one is immediately available in that
// bucket, returning nil on miss without allocating.
func tryGetReadAheadSlotBuf(need int) []byte {
	if need <= 0 {
		return nil
	}
	idx := readAheadSlotBufClassIndex(need)
	if idx < 0 {
		return nil
	}
	bucketCap := readAheadSlotBufClassSizes[idx]
	readAheadSlotBufPool.mu.Lock()
	bkt := readAheadSlotBufPool.buckets[idx]
	if n := len(bkt); n > 0 {
		b := bkt[n-1]
		bkt[n-1] = nil
		readAheadSlotBufPool.buckets[idx] = bkt[:n-1]
		readAheadSlotBufPool.entries--
		readAheadSlotBufPool.totalBytes -= cap(b)
		readAheadSlotBufPool.mu.Unlock()
		return b[:bucketCap]
	}
	readAheadSlotBufPool.mu.Unlock()
	return nil
}

// tryGetLargestReadAheadSlotBuf pops the largest already-retained pooled
// slice whose capacity is >= need, returning nil without allocating if none is
// available.
func tryGetLargestReadAheadSlotBuf(need int) []byte {
	if need <= 0 {
		return nil
	}
	minIdx := readAheadSlotBufClassIndex(need)
	if minIdx < 0 {
		return nil
	}
	readAheadSlotBufPool.mu.Lock()
	for idx := len(readAheadSlotBufClassSizes) - 1; idx >= minIdx; idx-- {
		bkt := readAheadSlotBufPool.buckets[idx]
		if n := len(bkt); n > 0 {
			b := bkt[n-1]
			bkt[n-1] = nil
			readAheadSlotBufPool.buckets[idx] = bkt[:n-1]
			readAheadSlotBufPool.entries--
			readAheadSlotBufPool.totalBytes -= cap(b)
			readAheadSlotBufPool.mu.Unlock()
			return b[:readAheadSlotBufClassSizes[idx]]
		}
	}
	readAheadSlotBufPool.mu.Unlock()
	return nil
}

// getReadAheadSlotBuf returns a slice with len == cap == bucketCap (rounded up
// to the smallest pool bucket >= need) from the bounded freelist, or allocates
// a fresh slice of size bucketCap on miss. Needs exceeding the largest bucket
// (3 MiB) are allocated directly and never pooled.
func getReadAheadSlotBuf(need int) []byte {
	if need <= 0 {
		return nil
	}
	if pooled := tryGetReadAheadSlotBuf(need); pooled != nil {
		return pooled
	}
	idx := readAheadSlotBufClassIndex(need)
	if idx < 0 {
		return make([]byte, need)
	}
	return make([]byte, readAheadSlotBufClassSizes[idx])
}

// putReadAheadSlotBuf returns buf to the bounded class freelist when its
// capacity matches a pool bucket and global entry and byte ceilings allow.
// When the pool is full, it evicts idle entries from the most over-represented
// other class while strictly stopping at fair share (maxTotalBytes/len(buckets)
// and maxEntries/len(buckets)) so healthy classes are never drained.
// Slices with cap < 128 KiB, cap > 3 MiB, or non-bucket capacities are dropped.
func putReadAheadSlotBuf(buf []byte) bool {
	c := cap(buf)
	if c < readAheadSlotBufClassSizes[0] || c > readAheadSlotBufClassSizes[len(readAheadSlotBufClassSizes)-1] {
		return false
	}
	idx := readAheadSlotBufExactClassIndex(c)
	if idx < 0 {
		return false
	}
	buf = buf[:0]
	readAheadSlotBufPool.mu.Lock()
	if readAheadSlotBufPool.entries >= readAheadSlotBufPoolMaxEntries ||
		readAheadSlotBufPool.totalBytes+c > readAheadSlotBufPoolMaxBytes {
		// Plan cross-class eviction before mutating any bucket so a failed
		// return never drops healthy idle entries unnecessarily. First try
		// strict fair-share eviction; if that cannot make room and the target
		// bucket is empty, allow reclaiming from donors with >=2 entries (never
		// emptying another bucket) so an empty 3 MiB bucket can admit its first
		// buffer even when all five smaller buckets hold 2 MiB each.
		planEvict := func(allowBelowFair bool) ([len(readAheadSlotBufClassSizes)]int, bool) {
			var evict [len(readAheadSlotBufClassSizes)]int
			simEntries := readAheadSlotBufPool.entries
			simBytes := readAheadSlotBufPool.totalBytes
			for simEntries >= readAheadSlotBufPoolMaxEntries {
				victim := -1
				bestScore := 0
				for other := range readAheadSlotBufPool.buckets {
					if other == idx {
						continue
					}
					rem := len(readAheadSlotBufPool.buckets[other]) - evict[other]
					var score int
					if !allowBelowFair {
						if rem-1 < readAheadSlotBufFairEntries {
							continue
						}
						score = rem - readAheadSlotBufFairEntries
					} else {
						if rem < 2 {
							continue
						}
						score = rem
					}
					if victim < 0 || score > bestScore || (score == bestScore && readAheadSlotBufClassSizes[other] > readAheadSlotBufClassSizes[victim]) {
						bestScore = score
						victim = other
					}
				}
				if victim < 0 {
					return evict, false
				}
				evict[victim]++
				simEntries--
				simBytes -= readAheadSlotBufClassSizes[victim]
			}
			for simBytes+c > readAheadSlotBufPoolMaxBytes {
				victim := -1
				bestScore := 0
				for other := range readAheadSlotBufPool.buckets {
					if other == idx {
						continue
					}
					rem := len(readAheadSlotBufPool.buckets[other]) - evict[other]
					otherSize := readAheadSlotBufClassSizes[other]
					otherBytes := rem * otherSize
					var score int
					if !allowBelowFair {
						if otherBytes-otherSize < readAheadSlotBufFairBytes {
							continue
						}
						score = otherBytes - readAheadSlotBufFairBytes
					} else {
						if rem < 2 {
							continue
						}
						score = otherBytes
					}
					if victim < 0 || score > bestScore || (score == bestScore && otherSize > readAheadSlotBufClassSizes[victim]) {
						bestScore = score
						victim = other
					}
				}
				if victim < 0 {
					return evict, false
				}
				evict[victim]++
				simEntries--
				simBytes -= readAheadSlotBufClassSizes[victim]
			}
			return evict, true
		}
		evict, ok := planEvict(false)
		if !ok && len(readAheadSlotBufPool.buckets[idx]) == 0 && c <= readAheadSlotBufPoolMaxBytes {
			evict, ok = planEvict(true)
		}
		if !ok {
			readAheadSlotBufPool.mu.Unlock()
			return false
		}
		for other, n := range evict {
			if n == 0 {
				continue
			}
			bkt := readAheadSlotBufPool.buckets[other]
			newLen := len(bkt) - n
			clear(bkt[newLen:])
			readAheadSlotBufPool.buckets[other] = bkt[:newLen]
			readAheadSlotBufPool.entries -= n
			readAheadSlotBufPool.totalBytes -= n * readAheadSlotBufClassSizes[other]
		}
	}
	readAheadSlotBufPool.buckets[idx] = append(readAheadSlotBufPool.buckets[idx], buf)
	readAheadSlotBufPool.entries++
	readAheadSlotBufPool.totalBytes += c
	readAheadSlotBufPool.mu.Unlock()
	return true
}

const (
	readAheadWindowSlots            = 24
	readAheadWindowSpeculativeSlots = readAheadWindowSlots
	readAheadWindowTotalSlots       = readAheadWindowSlots + readAheadWindowSpeculativeSlots
	readAheadWindowSlotBytes        = 128 << 10                                       // 128 KiB per slot
	ReadAheadWindowSlotBytes        = readAheadWindowSlotBytes                        // 128 KiB per slot (exported for scan callers)
	defaultReadAheadWindowBytes     = readAheadWindowSlots * readAheadWindowSlotBytes // 3 MiB max baseline (grown lazily per used slot)
	maxSpeculativeWindowBytes       = readAheadWindowSpeculativeSlots * readAheadWindowSlotBytes

	readAheadAdaptiveHeaderFloorBytes = 16 << 10 // 16 KiB floor on <=32 B unhinted header probes
	readAheadAdaptiveStep1Bytes       = 32 << 10 // 32 KiB on 1st sequential hop
	readAheadAdaptiveStep2Bytes       = 64 << 10 // 64 KiB on 2nd sequential hop (3rd+ reaches readAheadWindowSlotBytes)
	readAheadAdaptiveSeqGapBytes      = 16 << 10 // 16 KiB max inter-record gap treated as sequential
)

type readAheadWindowSlot struct {
	fileID  uint32
	base    io.ReaderAt
	start   int64
	end     int64
	tick    uint64
	raBytes uint32
}

// ReadAheadWindow is a bounded, caller-owned multi-slot sequential read-ahead
// buffer (up to 24 x 128 KiB = 3 MiB contiguous backing, grown lazily per used
// slot) for unmapped value-log ReadAt paths (such as scan iterators reading
// leaf_vlog segments when CurrentWritableMmap=false). Maintaining up to 24
// segment slots prevents LRU thrashing when a sorted B+Tree scan alternates
// across parallel flush-apply leaf_vlog segments, while single-segment scans
// allocate only 128 KiB. It supports both forward and reverse scans, is not
// concurrency-safe, and must be Reset before reuse.
type ReadAheadWindow struct {
	frame             *snapshotFrame
	slots             [readAheadWindowTotalSlots]readAheadWindowSlot
	active            int
	clock             uint64
	buf               []byte
	txBuf             []byte
	txBufHighWaterCap int
	reads             uint64
	hits              uint64
	adaptiveRamp      bool
	txActive          bool
	txSavedActive     int
	txSavedClock      uint64
	txPinned          [readAheadWindowSlots]bool
	txSavedTicks      [readAheadWindowSlots]uint64
}

// EnableAdaptiveRamp configures this window to issue exact/minimal refills on
// cold or scattered misses and ramp per-slot sequential read-ahead
// (32 KiB -> 64 KiB -> 128 KiB) only across consecutive sequential hops.
// Reset, ReleaseBacking, and InstallBacking clear this mode back to false.
func (w *ReadAheadWindow) EnableAdaptiveRamp() {
	if w == nil {
		return
	}
	w.adaptiveRamp = true
}

// Reset clears all cached ranges and file bindings while preserving the
// contiguous backing slice for pooled iterator reuse.
func (w *ReadAheadWindow) Reset() {
	if w == nil {
		return
	}
	if w.frame != nil {
		putDecodeScratch(w.frame.raw)
		putDecodeScratch(w.frame.encoded)
		*w.frame = snapshotFrame{}
		w.frame = nil
	}
	clear(w.slots[:])
	clear(w.txPinned[:])
	clear(w.txSavedTicks[:])
	w.active = 0
	w.clock = 0
	w.adaptiveRamp = false
	w.releaseTxBufLocked()
	w.txActive = false
	w.txSavedActive = 0
	w.txSavedClock = 0
}

// beginSpeculative pins all currently warm baseline slots so a speculative
// reordered batch read can hit them while isolating any new refills into
// unpinned slots (including dedicated overflow slots when all 24 baseline
// slots are warm).
func (w *ReadAheadWindow) beginSpeculative() {
	if w == nil {
		return
	}
	w.txActive = true
	w.txSavedActive = w.active
	w.txSavedClock = w.clock
	for i := 0; i < readAheadWindowSlots; i++ {
		w.txPinned[i] = w.slots[i].base != nil && w.slots[i].end > w.slots[i].start
		w.txSavedTicks[i] = w.slots[i].tick
	}
}

// commitSpeculative promotes speculative refills into the baseline slots and
// drops any older pinned baseline slot superseded by a newer refill for the
// same segment.
func (w *ReadAheadWindow) commitSpeculative() {
	if w == nil || !w.txActive {
		return
	}
	for u := 0; u < readAheadWindowSlots; u++ {
		if w.txPinned[u] || w.slots[u].base == nil || w.slots[u].end <= w.slots[u].start {
			continue
		}
		for p := 0; p < readAheadWindowSlots; p++ {
			if !w.txPinned[p] {
				continue
			}
			if w.slots[p].base == w.slots[u].base && w.slots[p].fileID == w.slots[u].fileID {
				if w.slots[p].tick > w.slots[u].tick {
					w.slots[u] = readAheadWindowSlot{}
					if w.active == u {
						w.active = p
					}
					break
				}
				w.slots[p] = readAheadWindowSlot{}
				if w.active == p {
					w.active = u
				}
			}
		}
	}
	// Promote populated speculative overflow slots [24..27] into baseline [0..23]
	// so subsequent batches benefit from their buffered read-ahead ranges.
	for o := readAheadWindowSlots; o < readAheadWindowTotalSlots; o++ {
		oslot := w.slots[o]
		if oslot.base == nil || oslot.end <= oslot.start {
			w.slots[o] = readAheadWindowSlot{}
			continue
		}
		dst := -1
		lru := 0
		lruTick := ^uint64(0)
		mru := 0
		mruTick := uint64(0)
		for b := 0; b < readAheadWindowSlots; b++ {
			bs := &w.slots[b]
			if bs.base == oslot.base && bs.fileID == oslot.fileID {
				dst = b
				break
			}
			if bs.base == nil {
				if lruTick != 0 {
					lru = b
					lruTick = 0
				}
			} else {
				if bs.tick < lruTick {
					lru = b
					lruTick = bs.tick
				}
				if bs.tick >= mruTick {
					mru = b
					mruTick = bs.tick
				}
			}
		}
		if dst >= 0 && w.slots[dst].tick > oslot.tick {
			// A pinned baseline range for this segment was used more recently
			// than the overflow slot; keep the fresher baseline range intact.
			w.slots[o] = readAheadWindowSlot{}
			if w.active == o {
				w.active = dst
			}
			continue
		}
		if dst < 0 {
			if lruTick > 0 && lruTick > oslot.tick {
				// All 24 baseline slots are strictly newer than this overflow
				// slot; discard it instead of evicting a fresher baseline slot.
				w.slots[o] = readAheadWindowSlot{}
				if w.active == o {
					w.active = mru
				}
				continue
			}
			dst = lru
		}
		w.ensureSlotBufLocked(dst)
		copy(w.slotBufLocked(dst), w.slotBufLocked(o))
		w.slots[dst] = oslot
		w.slots[o] = readAheadWindowSlot{}
		if w.active == o {
			w.active = dst
		}
	}
	w.releaseTxBufLocked()
	w.txActive = false
	clear(w.txPinned[:])
}

// rollbackSpeculative discards only refills created during the speculative pass
// while preserving every pre-existing warm baseline slot intact.
func (w *ReadAheadWindow) rollbackSpeculative() {
	if w == nil || !w.txActive {
		return
	}
	for i := 0; i < readAheadWindowSlots; i++ {
		if !w.txPinned[i] {
			w.slots[i] = readAheadWindowSlot{}
		} else {
			w.slots[i].tick = w.txSavedTicks[i]
		}
	}
	for i := readAheadWindowSlots; i < readAheadWindowTotalSlots; i++ {
		w.slots[i] = readAheadWindowSlot{}
	}
	if w.frame != nil {
		w.frame.encoded = w.frame.encoded[:0]
	}
	w.releaseTxBufLocked()
	w.active = w.txSavedActive
	w.clock = w.txSavedClock
	w.txActive = false
	clear(w.txPinned[:])
	clear(w.txSavedTicks[:])
}

func (w *ReadAheadWindow) releaseTxBufLocked() {
	if w.txBuf == nil {
		return
	}
	b := w.txBuf
	w.txBuf = nil
	putReadAheadSlotBuf(b)
}

func (w *ReadAheadWindow) isSlotPinnedLocked(i int) bool {
	return w.txActive && i < readAheadWindowSlots && w.txPinned[i]
}

func (w *ReadAheadWindow) slotBufLocked(slotIdx int) []byte {
	if slotIdx >= readAheadWindowSlots {
		off := (slotIdx - readAheadWindowSlots) * readAheadWindowSlotBytes
		return w.txBuf[off : off+readAheadWindowSlotBytes]
	}
	off := slotIdx * readAheadWindowSlotBytes
	return w.buf[off : off+readAheadWindowSlotBytes]
}

func (w *ReadAheadWindow) ensureSlotBufLocked(slotIdx int) {
	if slotIdx >= readAheadWindowSlots {
		needCap := (slotIdx - readAheadWindowSlots + 1) * readAheadWindowSlotBytes
		if len(w.txBuf) >= needCap {
			return
		}
		if w.txBuf == nil {
			var pooled []byte
			if w.txBufHighWaterCap >= needCap && w.txBufHighWaterCap <= maxSpeculativeWindowBytes {
				pooled = tryGetReadAheadSlotBuf(w.txBufHighWaterCap)
			}
			if pooled == nil {
				pooled = tryGetLargestReadAheadSlotBuf(needCap)
			}
			if pooled != nil {
				if cap(pooled) > w.txBufHighWaterCap && cap(pooled) <= maxSpeculativeWindowBytes {
					w.txBufHighWaterCap = cap(pooled)
				}
				w.txBuf = pooled
				return
			}
		}
		if cap(w.txBuf) >= needCap {
			w.txBuf = w.txBuf[:needCap]
			return
		}
		nextCap := max(needCap, cap(w.txBuf)*2)
		if nextCap > maxSpeculativeWindowBytes {
			nextCap = maxSpeculativeWindowBytes
		}
		if nextCap < needCap {
			nextCap = needCap
		}
		nextBuf := getReadAheadSlotBuf(nextCap)
		if cap(nextBuf) > w.txBufHighWaterCap && cap(nextBuf) <= maxSpeculativeWindowBytes {
			w.txBufHighWaterCap = cap(nextBuf)
		}
		old := w.txBuf
		copy(nextBuf, old)
		w.txBuf = nextBuf
		putReadAheadSlotBuf(old)
		return
	}
	needCap := (slotIdx + 1) * readAheadWindowSlotBytes
	if len(w.buf) >= needCap {
		return
	}
	if cap(w.buf) >= needCap {
		w.buf = w.buf[:needCap]
		return
	}
	nextCap := max(needCap, len(w.buf)*2)
	if nextCap > defaultReadAheadWindowBytes {
		nextCap = defaultReadAheadWindowBytes
	}
	if nextCap < needCap {
		nextCap = needCap
	}
	nextBuf := getReadAheadSlotBuf(nextCap)
	old := w.buf
	copy(nextBuf, old)
	w.buf = nextBuf
	putReadAheadSlotBuf(old)
}

func (w *ReadAheadWindow) selectUnpinnedSlotLocked(fileID uint32, base io.ReaderAt) (int, bool) {
	evict := -1
	evictTick := ^uint64(0)
	for i := 0; i < readAheadWindowTotalSlots; i++ {
		if w.isSlotPinnedLocked(i) {
			continue
		}
		s := &w.slots[i]
		if s.base == base && s.fileID == fileID {
			return i, true
		}
		if s.base == nil {
			if evict == -1 || evictTick != 0 {
				evict = i
				evictTick = 0
			}
		} else if s.tick < evictTick {
			evict = i
			evictTick = s.tick
		}
	}
	if evict < 0 {
		return -1, false
	}
	return evict, true
}

// ReleaseBacking transfers ownership of the backing buffer back to the caller
// (it does not return buf to the internal pool) and resets the window metadata.
func (w *ReadAheadWindow) ReleaseBacking() []byte {
	if w == nil {
		return nil
	}
	buf := w.buf
	w.buf = nil
	w.txBufHighWaterCap = 0
	w.Reset()
	return buf
}

// InstallBacking installs a previously retained backing buffer, transferring
// exclusive ownership of buf to the ReadAheadWindow (it may be copied and
// returned to the internal pool if the window grows beyond cap(buf)).
func (w *ReadAheadWindow) InstallBacking(buf []byte) {
	if w == nil {
		return
	}
	w.txBufHighWaterCap = 0
	w.Reset()
	w.buf = buf
}

// Reads returns the number of underlying ReadAt calls issued by this window.
func (w *ReadAheadWindow) Reads() uint64 {
	if w == nil {
		return 0
	}
	return w.reads
}

// Hits returns the number of ReadAt calls satisfied from the buffered window.
func (w *ReadAheadWindow) Hits() uint64 {
	if w == nil {
		return 0
	}
	return w.hits
}

// Contains reports whether [off, off+int64(length)) for fileID is currently
// buffered in any slot of this window without issuing underlying I/O.
func (w *ReadAheadWindow) Contains(fileID uint32, off int64, length int) bool {
	if w == nil || off < 0 || length <= 0 || length > readAheadWindowSlotBytes {
		return false
	}
	needEnd := off + int64(length)
	for i := range w.slots {
		s := &w.slots[i]
		if s.base != nil && s.fileID == fileID && off >= s.start && needEnd <= s.end {
			return true
		}
	}
	return false
}

// containsPinned reports whether [off, off+int64(length)) for fileID is
// buffered in a pinned baseline slot that survives speculative refills.
func (w *ReadAheadWindow) containsPinned(fileID uint32, off int64, length int) bool {
	if w == nil || !w.txActive || off < 0 || length <= 0 || length > readAheadWindowSlotBytes {
		return false
	}
	needEnd := off + int64(length)
	for i := 0; i < readAheadWindowSlots; i++ {
		if !w.txPinned[i] {
			continue
		}
		s := &w.slots[i]
		if s.base != nil && s.fileID == fileID && off >= s.start && needEnd <= s.end {
			return true
		}
	}
	return false
}

// Name delegates to the underlying reader so leaf-log path checks preserve
// identical diagnostics and classification.
func (w *ReadAheadWindow) Name() string {
	if w == nil {
		return ""
	}
	return readerAtName(w.slots[w.active].base)
}

// Bind binds this ReadAheadWindow to the segment identified by fileID and base
// and returns an io.ReaderAt backed by its 128 KiB sequential read-ahead buffer.
func (w *ReadAheadWindow) Bind(fileID uint32, base io.ReaderAt) io.ReaderAt {
	return w.bind(fileID, base)
}

func (w *ReadAheadWindow) bind(fileID uint32, base io.ReaderAt) io.ReaderAt {
	if w == nil || base == nil {
		return base
	}
	w.clock++
	// Fast path: already bound to active slot.
	if s := &w.slots[w.active]; s.base == base && s.fileID == fileID {
		s.tick = w.clock
		return w
	}
	if w.frame != nil {
		w.frame.encoded = w.frame.encoded[:0]
	}
	// Check other slots for an existing warm window for this segment.
	scanSlots := readAheadWindowSlots
	if w.txActive {
		scanSlots = readAheadWindowTotalSlots
	}
	evict := -1
	evictTick := ^uint64(0)
	pinnedMatch := -1
	for i := 0; i < scanSlots; i++ {
		s := &w.slots[i]
		if s.base == base && s.fileID == fileID {
			if !w.isSlotPinnedLocked(i) {
				w.active = i
				s.tick = w.clock
				return w
			}
			if pinnedMatch < 0 {
				pinnedMatch = i
			}
			continue
		}
		if w.isSlotPinnedLocked(i) {
			continue
		}
		if s.base == nil {
			if evict == -1 || evictTick != 0 {
				evict = i
				evictTick = 0
			}
		} else if s.tick < evictTick {
			evict = i
			evictTick = s.tick
		}
	}
	if pinnedMatch >= 0 {
		w.active = pinnedMatch
		w.slots[pinnedMatch].tick = w.clock
		return w
	}
	if evict < 0 {
		return base
	}
	w.active = evict
	w.slots[evict] = readAheadWindowSlot{
		fileID: fileID,
		base:   base,
		tick:   w.clock,
	}
	return w
}

func nextAdaptiveReadAheadBytes(cur uint32) uint32 {
	switch {
	case cur < readAheadAdaptiveStep1Bytes:
		return readAheadAdaptiveStep1Bytes
	case cur < readAheadAdaptiveStep2Bytes:
		return readAheadAdaptiveStep2Bytes
	default:
		return readAheadWindowSlotBytes
	}
}

// planSlotRefill computes the backing ReadAt offset, length, and next per-slot
// sequential ramp target for a cache miss [off, needEnd) of length reqLen.
// Preconditions: 0 < reqLen <= readAheadWindowSlotBytes, off >= 0,
// needEnd == off + int64(reqLen).
func (w *ReadAheadWindow) planSlotRefill(slot *readAheadWindowSlot, off, needEnd int64, reqLen int) (fillStart int64, fillBytes int, nextRABytes uint32) {
	if !w.adaptiveRamp {
		fillStart = off
		if slot.end > slot.start && off < slot.start && slot.start-off <= readAheadWindowSlotBytes/2 {
			if needEnd > readAheadWindowSlotBytes {
				fillStart = needEnd - readAheadWindowSlotBytes
			} else {
				fillStart = 0
			}
		}
		return fillStart, readAheadWindowSlotBytes, readAheadWindowSlotBytes
	}

	if slot.end > slot.start {
		// Rule A: Same-record unhinted payload completion after a <=32 B header
		// probe populated [slot.start, slot.start + 16 KiB) with raBytes == 0.
		if slot.raBytes == 0 && off >= slot.start && off < slot.end {
			return off, reqLen, 0
		}
		// Rule B: Forward sequential continuation.
		if (off >= slot.end && off-slot.end <= readAheadAdaptiveSeqGapBytes) ||
			(slot.raBytes > 0 && off >= slot.start && off < slot.end) {
			nextRABytes = nextAdaptiveReadAheadBytes(slot.raBytes)
			fillBytes = min(readAheadWindowSlotBytes, max(reqLen, int(nextRABytes)))
			return off, fillBytes, nextRABytes
		}
		// Rule C: Reverse sequential continuation.
		if off < slot.start && slot.start-off <= readAheadWindowSlotBytes/2 &&
			(needEnd >= slot.start || slot.start-needEnd <= readAheadAdaptiveSeqGapBytes) {
			nextRABytes = nextAdaptiveReadAheadBytes(slot.raBytes)
			fillBytes = min(readAheadWindowSlotBytes, max(reqLen, int(nextRABytes)))
			fillStart = max(int64(0), needEnd-int64(fillBytes))
			return fillStart, fillBytes, nextRABytes
		}
	}

	// Rule D: Cold slot or scattered non-sequential jump.
	if reqLen <= HeaderSize+FrameHeaderSize {
		return off, readAheadAdaptiveHeaderFloorBytes, 0
	}
	return off, reqLen, 0
}

// simulateMissWindow returns the [winStart, winEnd) range that a miss for
// [off, off+reqLen) on (fileID, base) would populate, without mutating w or
// issuing any underlying I/O.
func (w *ReadAheadWindow) simulateMissWindow(fileID uint32, base io.ReaderAt, off int64, reqLen int) (winStart, winEnd int64, ok bool) {
	if off < 0 || reqLen <= 0 || reqLen > readAheadWindowSlotBytes {
		return 0, 0, false
	}
	if w == nil {
		return off, off + readAheadWindowSlotBytes, true
	}
	var slotCopy readAheadWindowSlot
	if base != nil {
		scanSlots := readAheadWindowSlots
		if w.txActive {
			scanSlots = readAheadWindowTotalSlots
		}
		found := false
		pinnedMatch := -1
		if w.active >= 0 && w.active < scanSlots {
			s := &w.slots[w.active]
			if s.base == base && s.fileID == fileID {
				if !w.isSlotPinnedLocked(w.active) {
					slotCopy = *s
					found = true
				} else {
					pinnedMatch = w.active
				}
			}
		}
		if !found {
			for i := 0; i < scanSlots; i++ {
				s := &w.slots[i]
				if s.base == base && s.fileID == fileID {
					if !w.isSlotPinnedLocked(i) {
						slotCopy = *s
						found = true
						break
					}
					if pinnedMatch < 0 {
						pinnedMatch = i
					}
				}
			}
		}
		if !found && pinnedMatch >= 0 {
			slotCopy = w.slots[pinnedMatch]
		}
	}
	fillStart, fillBytes, _ := w.planSlotRefill(&slotCopy, off, off+int64(reqLen), reqLen)
	return fillStart, fillStart + int64(fillBytes), true
}

// ReadAt satisfies p from the active slot's buffered window when present,
// otherwise refills that slot according to eager 128 KiB or adaptive ramp
// policy (forward-aligned by default, or reverse-aligned when scanning
// backwards). All record CRC and framing checks remain unchanged in the caller.
func (w *ReadAheadWindow) ReadAt(p []byte, off int64) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	slot := &w.slots[w.active]
	if off < 0 || len(p) > readAheadWindowSlotBytes {
		w.reads++
		return slot.base.ReadAt(p, off)
	}
	needEnd := off + int64(len(p))
	if off >= slot.start && needEnd <= slot.end {
		w.clock++
		slot.tick = w.clock
		slotBuf := w.slotBufLocked(w.active)
		w.hits++
		return copy(p, slotBuf[off-slot.start:]), nil
	}
	if w.txActive {
		// Check any sibling slot (e.g. a pinned baseline slot for the same
		// segment) before refilling.
		for i := 0; i < readAheadWindowTotalSlots; i++ {
			if i == w.active {
				continue
			}
			s := &w.slots[i]
			if s.base == slot.base && s.fileID == slot.fileID && off >= s.start && needEnd <= s.end {
				w.clock++
				s.tick = w.clock
				sBuf := w.slotBufLocked(i)
				w.hits++
				return copy(p, sBuf[off-s.start:]), nil
			}
		}
		// Never overwrite a pinned baseline slot's buffer during a speculative
		// pass; divert the refill to an unpinned slot (including overflow slots).
		if w.isSlotPinnedLocked(w.active) {
			fileID, base := slot.fileID, slot.base
			u, ok := w.selectUnpinnedSlotLocked(fileID, base)
			if !ok {
				w.reads++
				return base.ReadAt(p, off)
			}
			w.clock++
			w.active = u
			slot = &w.slots[u]
			if slot.base != base || slot.fileID != fileID {
				*slot = readAheadWindowSlot{
					fileID: fileID,
					base:   base,
					tick:   w.clock,
				}
			} else {
				slot.tick = w.clock
			}
		}
	}
	w.ensureSlotBufLocked(w.active)
	slotBuf := w.slotBufLocked(w.active)

	fillStart, fillBytes, nextRABytes := w.planSlotRefill(slot, off, needEnd, len(p))
	w.reads++
	n, err := slot.base.ReadAt(slotBuf[:fillBytes], fillStart)
	fillEnd := fillStart + int64(n)
	if off >= fillStart && needEnd <= fillEnd {
		w.clock++
		slot.tick = w.clock
		slot.start = fillStart
		slot.end = fillEnd
		slot.raBytes = nextRABytes
		return copy(p, slotBuf[off-fillStart:needEnd-fillStart]), nil
	}
	// If reverse alignment didn't reach needEnd (e.g., short read), retry exact
	// forward read at off before failing.
	if fillStart != off {
		w.reads++
		fillStart = off
		n, err = slot.base.ReadAt(slotBuf[:len(p)], off)
		if n >= len(p) {
			w.clock++
			slot.tick = w.clock
			slot.start = off
			slot.end = off + int64(n)
			slot.raBytes = 0
			return copy(p, slotBuf[:len(p)]), nil
		}
	}
	slot.start = 0
	slot.end = 0
	slot.raBytes = 0
	if n > 0 && off >= fillStart {
		avail := min(len(p), n-int(off-fillStart))
		if avail > 0 {
			copy(p, slotBuf[off-fillStart:off-fillStart+int64(avail)])
			if err == nil {
				return avail, io.ErrUnexpectedEOF
			}
			return avail, err
		}
	}
	if err == nil {
		return 0, io.ErrUnexpectedEOF
	}
	return 0, err
}

// EnableSnapshotFrameReuse keeps one decoded frame per private scan until Reset.
// Only use with an immutable snapshot and a stable codec configuration.
func (w *ReadAheadWindow) EnableSnapshotFrameReuse() {
	if w.frame == nil {
		w.frame = &snapshotFrame{}
	}
}
