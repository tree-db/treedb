package memtable

import (
	"encoding/binary"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"unsafe"

	btree "treedb.dev/internal/cowbtree"
)

// Two-level immutable sorted front buffer layered in front of raw (non-ordered)
// COWWriter/COWRoot degree-32 B-trees:
//   - L0 (delta []cowDeltaEntry): tiny sorted slice (cap cowDeltaL0MaxEntries).
//     Single-op writes copy only L0 (~256B avg, 1 alloc) without touching L1 or
//     the main B-tree.
//   - L1 (*cowDeltaL1): immutable sorted slice of bounded chunks (each holding
//     1..cowDeltaChunkMax entries, up to cowDeltaL1MaxEntries total subject to
//     a deterministic budget gate). When L0 fills on a new key, L0+entry merge
//     into L1 copying only the outer chunk header slice and touched chunks,
//     dramatically reducing random leaf-copy amplification on the degree-32
//     main B-tree.
//   - Multi-key batches, physical Remove, resource-bearing preparations, or an
//     L1 flush merge L1 then L0 then entries into the main degree-32 B-tree and
//     reset both levels to nil so post-batch roots carry zero front-buffer cost.
const (
	cowDeltaL0MaxEntries        = 16
	cowDeltaL0BatchMaxEntries   = 64
	cowDeltaChunkMax            = 16
	cowDeltaL1MaxEntries        = 1024
	cowDeltaBatchMaxEntries     = cowBulkMinBatchEntries - 1
	cowDeltaBatchMinTreeEntries = 256
)

type cowDeltaEntry struct {
	key   string
	value cowValue
}

const (
	cowDeltaEntryPoolMinShift   = 4  // 16 entries
	cowDeltaEntryPoolMaxShift   = 17 // 131072 entries
	cowDeltaEntryPoolNumClasses = cowDeltaEntryPoolMaxShift - cowDeltaEntryPoolMinShift + 1
	cowDeltaEntryPoolMaxCap     = 1 << cowDeltaEntryPoolMaxShift
)

// cowDeltaEntryBacking owns a pooled private []cowDeltaEntry slab shared across
// immutable cowDeltaChunk / cowBulkRun snapshots via deterministic refcounting.
// Each concrete slab embeds cowDeltaEntryBacking inline with its fixed array so
// a freelist miss is 1 single heap allocation.
type cowDeltaEntryBacking struct {
	refs     atomic.Int32
	classIdx int8
	buf      []cowDeltaEntry
	owner    any
}

type cowDeltaEntrySlab16 struct {
	backing cowDeltaEntryBacking
	entries [16]cowDeltaEntry
}
type cowDeltaEntrySlab32 struct {
	backing cowDeltaEntryBacking
	entries [32]cowDeltaEntry
}
type cowDeltaEntrySlab64 struct {
	backing cowDeltaEntryBacking
	entries [64]cowDeltaEntry
}
type cowDeltaEntrySlab128 struct {
	backing cowDeltaEntryBacking
	entries [128]cowDeltaEntry
}
type cowDeltaEntrySlab256 struct {
	backing cowDeltaEntryBacking
	entries [256]cowDeltaEntry
}
type cowDeltaEntrySlab512 struct {
	backing cowDeltaEntryBacking
	entries [512]cowDeltaEntry
}
type cowDeltaEntrySlab1024 struct {
	backing cowDeltaEntryBacking
	entries [1024]cowDeltaEntry
}
type cowDeltaEntrySlab2048 struct {
	backing cowDeltaEntryBacking
	entries [2048]cowDeltaEntry
}
type cowDeltaEntrySlab4096 struct {
	backing cowDeltaEntryBacking
	entries [4096]cowDeltaEntry
}
type cowDeltaEntrySlab8192 struct {
	backing cowDeltaEntryBacking
	entries [8192]cowDeltaEntry
}
type cowDeltaEntrySlab16384 struct {
	backing cowDeltaEntryBacking
	entries [16384]cowDeltaEntry
}
type cowDeltaEntrySlab32768 struct {
	backing cowDeltaEntryBacking
	entries [32768]cowDeltaEntry
}
type cowDeltaEntrySlab65536 struct {
	backing cowDeltaEntryBacking
	entries [65536]cowDeltaEntry
}
type cowDeltaEntrySlab131072 struct {
	backing cowDeltaEntryBacking
	entries [131072]cowDeltaEntry
}

const (
	cowDeltaEntryFreelistLargeClassStart        = 9                                                                       // class 9 = 8192 entries (~256 KiB) .. class 13 (~4 MiB)
	cowDeltaEntryFreelistSmallMaxBytes    int64 = 16 << 20                                                                // classes 0..8 (576 B .. 128 KiB)
	cowDeltaEntryFreelistSmallPerClassMax int64 = 6 << 20                                                                 // per-class cap for small/medium tier
	cowDeltaEntryFreelistLargeMaxBytes    int64 = 36 << 20                                                                // classes 9..13 (256 KiB .. 4 MiB) — holds wave-sized classes 9/10 alongside 11..13
	cowDeltaEntryFreelistLargePerClassMax int64 = 12 << 20                                                                // allows 2x class-13 (4 MiB+8 KiB), 5x class-12, 11x class-11, 23x class-10
	cowDeltaEntryFreelistGlobalMaxBytes   int64 = cowDeltaEntryFreelistSmallMaxBytes + cowDeltaEntryFreelistLargeMaxBytes // 52 MiB
)

type cowDeltaEntryClassPool struct {
	mu    sync.Mutex
	stack []*cowDeltaEntryBacking
	bytes int64
}

type cowDeltaEntryFreelist struct {
	classes [cowDeltaEntryPoolNumClasses]cowDeltaEntryClassPool
}

var (
	cowDeltaEntryPools              cowDeltaEntryFreelist
	cowDeltaEntryFreelistSmallBytes atomic.Int64
	cowDeltaEntryFreelistLargeBytes atomic.Int64
)

func cowDeltaEntryFreelistTotalBytes() int64 {
	return cowDeltaEntryFreelistSmallBytes.Load() + cowDeltaEntryFreelistLargeBytes.Load()
}

func cowDeltaEntryFreelistPerClassMax(cls int) int64 {
	if cls >= cowDeltaEntryFreelistLargeClassStart {
		return cowDeltaEntryFreelistLargePerClassMax
	}
	return cowDeltaEntryFreelistSmallPerClassMax
}

func cowDeltaEntryFreelistTier(cls int) (counter *atomic.Int64, limit int64) {
	if cls >= cowDeltaEntryFreelistLargeClassStart {
		return &cowDeltaEntryFreelistLargeBytes, cowDeltaEntryFreelistLargeMaxBytes
	}
	return &cowDeltaEntryFreelistSmallBytes, cowDeltaEntryFreelistSmallMaxBytes
}

func reserveCowDeltaEntryFreelistTierBytes(tier *atomic.Int64, limit, charge int64) bool {
	for {
		cur := tier.Load()
		if cur+charge > limit {
			return false
		}
		if tier.CompareAndSwap(cur, cur+charge) {
			return true
		}
	}
}

func (f *cowDeltaEntryFreelist) get(cls int) *cowDeltaEntryBacking {
	if cls < 0 || cls >= cowDeltaEntryPoolNumClasses {
		return nil
	}
	p := &f.classes[cls]
	p.mu.Lock()
	n := len(p.stack)
	if n == 0 {
		p.mu.Unlock()
		return nil
	}
	b := p.stack[n-1]
	p.stack[n-1] = nil
	p.stack = p.stack[:n-1]
	charge := int64(cowDeltaEntrySlabCharges[cls])
	p.bytes -= charge
	tier, _ := cowDeltaEntryFreelistTier(cls)
	tier.Add(-charge)
	p.mu.Unlock()
	return b
}

func (f *cowDeltaEntryFreelist) put(cls int, b *cowDeltaEntryBacking) bool {
	if b == nil {
		return false
	}
	clear(b.buf)
	if cls < 0 || cls >= cowDeltaEntryPoolNumClasses {
		return false
	}
	charge := int64(cowDeltaEntrySlabCharges[cls])
	perClassMax := cowDeltaEntryFreelistPerClassMax(cls)
	tier, tierLimit := cowDeltaEntryFreelistTier(cls)
	p := &f.classes[cls]
	p.mu.Lock()
	if p.bytes+charge > perClassMax {
		p.mu.Unlock()
		return false
	}
	if !reserveCowDeltaEntryFreelistTierBytes(tier, tierLimit, charge) {
		p.mu.Unlock()
		return false
	}
	p.stack = append(p.stack, b)
	p.bytes += charge
	p.mu.Unlock()
	return true
}

func drainCowDeltaEntryFreelist() {
	for cls := 0; cls < cowDeltaEntryPoolNumClasses; cls++ {
		p := &cowDeltaEntryPools.classes[cls]
		p.mu.Lock()
		if p.bytes != 0 {
			tier, _ := cowDeltaEntryFreelistTier(cls)
			tier.Add(-p.bytes)
			p.bytes = 0
		}
		clear(p.stack)
		p.stack = nil
		p.mu.Unlock()
	}
}

func cowDeltaEntryPoolClass(minCap int) int {
	if minCap <= 0 || minCap > cowDeltaEntryPoolMaxCap {
		return -1
	}
	if minCap <= 1<<cowDeltaEntryPoolMinShift {
		return 0
	}
	return bits.Len(uint(minCap-1)) - cowDeltaEntryPoolMinShift
}

func allocCowDeltaEntrySlab(cls int) *cowDeltaEntryBacking {
	switch cls {
	case 0:
		s := new(cowDeltaEntrySlab16)
		s.backing.classIdx = 0
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 1:
		s := new(cowDeltaEntrySlab32)
		s.backing.classIdx = 1
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 2:
		s := new(cowDeltaEntrySlab64)
		s.backing.classIdx = 2
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 3:
		s := new(cowDeltaEntrySlab128)
		s.backing.classIdx = 3
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 4:
		s := new(cowDeltaEntrySlab256)
		s.backing.classIdx = 4
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 5:
		s := new(cowDeltaEntrySlab512)
		s.backing.classIdx = 5
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 6:
		s := new(cowDeltaEntrySlab1024)
		s.backing.classIdx = 6
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 7:
		s := new(cowDeltaEntrySlab2048)
		s.backing.classIdx = 7
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 8:
		s := new(cowDeltaEntrySlab4096)
		s.backing.classIdx = 8
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 9:
		s := new(cowDeltaEntrySlab8192)
		s.backing.classIdx = 9
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 10:
		s := new(cowDeltaEntrySlab16384)
		s.backing.classIdx = 10
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 11:
		s := new(cowDeltaEntrySlab32768)
		s.backing.classIdx = 11
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 12:
		s := new(cowDeltaEntrySlab65536)
		s.backing.classIdx = 12
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	case 13:
		s := new(cowDeltaEntrySlab131072)
		s.backing.classIdx = 13
		s.backing.buf = s.entries[:]
		s.backing.owner = s
		return &s.backing
	default:
		panic("memtable: invalid cowDeltaEntry pool class")
	}
}

func cowDeltaEntryBackingFromOwner(cls int, v any) *cowDeltaEntryBacking {
	switch cls {
	case 0:
		return &v.(*cowDeltaEntrySlab16).backing
	case 1:
		return &v.(*cowDeltaEntrySlab32).backing
	case 2:
		return &v.(*cowDeltaEntrySlab64).backing
	case 3:
		return &v.(*cowDeltaEntrySlab128).backing
	case 4:
		return &v.(*cowDeltaEntrySlab256).backing
	case 5:
		return &v.(*cowDeltaEntrySlab512).backing
	case 6:
		return &v.(*cowDeltaEntrySlab1024).backing
	case 7:
		return &v.(*cowDeltaEntrySlab2048).backing
	case 8:
		return &v.(*cowDeltaEntrySlab4096).backing
	case 9:
		return &v.(*cowDeltaEntrySlab8192).backing
	case 10:
		return &v.(*cowDeltaEntrySlab16384).backing
	case 11:
		return &v.(*cowDeltaEntrySlab32768).backing
	case 12:
		return &v.(*cowDeltaEntrySlab65536).backing
	case 13:
		return &v.(*cowDeltaEntrySlab131072).backing
	default:
		panic("memtable: invalid cowDeltaEntry pool class")
	}
}

func acquireCowDeltaEntryBacking(minCap int) *cowDeltaEntryBacking {
	cls := cowDeltaEntryPoolClass(minCap)
	if cls < 0 {
		return nil
	}
	b := cowDeltaEntryPools.get(cls)
	if b == nil {
		b = allocCowDeltaEntrySlab(cls)
	}
	b.refs.Store(1)
	return b
}

func (b *cowDeltaEntryBacking) retain() {
	if b == nil {
		return
	}
	if b.refs.Add(1) <= 1 {
		panic("memtable: retained released cowDeltaEntryBacking")
	}
}

func (b *cowDeltaEntryBacking) release() {
	if b == nil {
		return
	}
	n := b.refs.Add(-1)
	if n < 0 {
		panic("memtable: cowDeltaEntryBacking refcount underflow")
	}
	if n != 0 {
		return
	}
	cowDeltaEntryPools.put(int(b.classIdx), b)
}

type cowDeltaChunk struct {
	minKey  string
	entries []cowDeltaEntry
	backing *cowDeltaEntryBacking
}

const cowDeltaL1DrainClaimedBit uint32 = 1

type cowDeltaL1 struct {
	chunks []cowDeltaChunk
	count  int
	maxKey string
	refs   atomic.Int32
	// meta packs drainClaimed (bit 0) and immutable sharedPrefix (bits 16..31)
	// so cowDeltaL1 remains 56 bytes on 64-bit platforms.
	meta atomic.Uint32
}

func (l1 *cowDeltaL1) sharedPrefix() uint16 {
	return uint16(l1.meta.Load() >> 16)
}

func (l1 *cowDeltaL1) setSharedPrefix(p uint16) {
	l1.meta.Store(uint32(p) << 16)
}

func (l1 *cowDeltaL1) retain() {
	if l1 == nil {
		return
	}
	if l1.refs.Add(1) <= 1 {
		panic("memtable: retained released cowDeltaL1")
	}
}

func (l1 *cowDeltaL1) releaseRef() bool {
	if l1 == nil {
		return false
	}
	n := l1.refs.Add(-1)
	if n < 0 {
		panic("memtable: cowDeltaL1 refcount underflow")
	}
	return n == 0
}

func (l1 *cowDeltaL1) drain() {
	if l1 == nil {
		return
	}
	for {
		cur := l1.meta.Load()
		if cur&cowDeltaL1DrainClaimedBit != 0 {
			return
		}
		if l1.meta.CompareAndSwap(cur, cur|cowDeltaL1DrainClaimedBit) {
			break
		}
	}
	for i := range l1.chunks {
		l1.chunks[i].backing.release()
		l1.chunks[i].backing = nil
	}
	clear(l1.chunks)
	l1.chunks = nil
}

func (l1 *cowDeltaL1) release() {
	if l1.releaseRef() {
		l1.drain()
	}
}

var cowDeltaEntrySlabCharges = [cowDeltaEntryPoolNumClasses]uint64{
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab16{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab32{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab64{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab128{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab256{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab512{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab1024{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab2048{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab4096{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab8192{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab16384{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab32768{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab65536{}))),
	cowAllocation(uint64(unsafe.Sizeof(cowDeltaEntrySlab131072{}))),
}

func cowDeltaCharge(n int) uint64 {
	if n <= 0 {
		return 0
	}
	if cls := cowDeltaEntryPoolClass(n); cls >= 0 {
		return cowDeltaEntrySlabCharges[cls]
	}
	return cowAllocation(uint64(n) * uint64(unsafe.Sizeof(cowDeltaEntry{})))
}

func cowDeltaL1HeaderCharge(chunks int) uint64 {
	return cowAllocation(uint64(unsafe.Sizeof(cowDeltaL1{}))) +
		cowAllocation(uint64(chunks)*uint64(unsafe.Sizeof(cowDeltaChunk{})))
}

// cowCommonPrefixLen returns the length of the longest common byte prefix of a
// and b, comparing 8 bytes at a time when zero-copy string views are enabled
// and falling back to byte-by-byte under treedb_safe.
func cowCommonPrefixLen(a, b string) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	i := 0
	if bytesToStringZeroCopy {
		for i+8 <= n {
			xa := binary.LittleEndian.Uint64(stringToBytesNoCopy(a[i : i+8]))
			xb := binary.LittleEndian.Uint64(stringToBytesNoCopy(b[i : i+8]))
			if diff := xa ^ xb; diff != 0 {
				return i + (bits.TrailingZeros64(diff) >> 3)
			}
			i += 8
		}
	}
	for i < n && a[i] == b[i] {
		i++
	}
	return i
}

func cowSharedPrefixU16(minKey, maxKey string) uint16 {
	n := cowCommonPrefixLen(minKey, maxKey)
	if n > math.MaxUint16 {
		return math.MaxUint16
	}
	return uint16(n)
}

// cowDeltaFindSkip returns the index of key in sorted delta if found, or its
// sorted insertion position if absent. When skip > 0, callers must guarantee
// that key and every delta[i].key share the same skip-byte prefix (for example
// after verifying minKey <= key <= maxKey with skip <= lcp(minKey, maxKey)).
// Falls back to cowDeltaFind when skip <= 0 or len(key) < skip.
func cowDeltaFindSkip(delta []cowDeltaEntry, key []byte, skip int) (int, bool) {
	if skip <= 0 || len(key) < skip {
		return cowDeltaFind(delta, key)
	}
	rem := key[skip:]
	if len(rem) < 8 {
		if len(rem) >= 4 && bytesToStringZeroCopy {
			remP4 := binary.BigEndian.Uint32(rem[:4])
			remTail := rem[4:]
			lo, hi := 0, len(delta)
			for lo < hi {
				mid := lo + (hi-lo)/2
				k := delta[mid].key
				if len(k)-skip >= 4 {
					ep4 := binary.BigEndian.Uint32(stringToBytesNoCopy(k[skip : skip+4]))
					if ep4 < remP4 {
						lo = mid + 1
						continue
					}
					if ep4 > remP4 {
						hi = mid
						continue
					}
					if len(k)-skip == 4 && len(remTail) == 0 {
						return mid, true
					}
					c := cowKeyCompare(k[skip+4:], remTail)
					if c < 0 {
						lo = mid + 1
					} else if c > 0 {
						hi = mid
					} else {
						return mid, true
					}
					continue
				}
				c := cowKeyCompare(k[skip:], rem)
				if c < 0 {
					lo = mid + 1
				} else if c > 0 {
					hi = mid
				} else {
					return mid, true
				}
			}
			return lo, false
		}
		lo, hi := 0, len(delta)
		for lo < hi {
			mid := lo + (hi-lo)/2
			c := cowKeyCompare(delta[mid].key[skip:], rem)
			if c < 0 {
				lo = mid + 1
			} else if c > 0 {
				hi = mid
			} else {
				return mid, true
			}
		}
		return lo, false
	}
	remP8 := binary.BigEndian.Uint64(rem[:8])
	remTail := rem[8:]
	lo, hi := 0, len(delta)
	for lo < hi {
		mid := lo + (hi-lo)/2
		k := delta[mid].key
		if len(k)-skip >= 8 {
			ep8 := cowKeyPrefix8AtExact(k, skip)
			if ep8 < remP8 {
				lo = mid + 1
				continue
			}
			if ep8 > remP8 {
				hi = mid
				continue
			}
			c := cowKeyCompare(k[skip+8:], remTail)
			if c < 0 {
				lo = mid + 1
			} else if c > 0 {
				hi = mid
			} else {
				return mid, true
			}
			continue
		}
		c := cowKeyCompare(k[skip:], rem)
		if c < 0 {
			lo = mid + 1
		} else if c > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

// cowDeltaAdvanceFindSkip advances startIdx in sorted delta to the lower-bound
// index >= key using exponential galloping search followed by binary search.
// When skip > 0 && len(key) >= skip, callers must guarantee that key and every
// delta[i].key share the same skip-byte prefix (for example after confirming
// minKey <= key <= maxKey with skip <= lcp(minKey, maxKey)). Zero allocations.
func cowDeltaAdvanceFindSkip(delta []cowDeltaEntry, startIdx int, key []byte, skip int) (int, bool) {
	n := len(delta)
	if startIdx >= n {
		return n, false
	}
	if skip <= 0 || len(key) < skip {
		return cowDeltaAdvanceFindNoSkip(delta, startIdx, key)
	}
	// When key is at least 8 bytes and skip leaves fewer than 8 trailing bytes,
	// back up skip to len(key)-8 (which is still <= the caller-guaranteed shared
	// prefix) so every step compares all 8 trailing bytes in a single big-endian
	// uint64 instruction with zero tail-length branching or Skip4 fallback.
	if len(key) >= 8 && skip > len(key)-8 {
		skip = len(key) - 8
	}
	rem := key[skip:]
	if len(rem) == 8 {
		return cowDeltaAdvanceFindSkip8Exact(delta, startIdx, skip, rem)
	}
	if len(rem) > 8 {
		return cowDeltaAdvanceFindSkip8(delta, startIdx, skip, rem)
	}
	if len(rem) >= 4 && bytesToStringZeroCopy {
		return cowDeltaAdvanceFindSkip4(delta, startIdx, skip, rem)
	}
	return cowDeltaAdvanceFindSkipTail(delta, startIdx, skip, rem)
}

// cowCompareShortTail compares short byte strings inline without calling
// runtime.cmpbody. Fast-paths exact 0..3 byte lengths.
func cowCompareShortTail(a string, b []byte) int {
	na, nb := len(a), len(b)
	if na == nb {
		switch na {
		case 0:
			return 0
		case 1:
			if a[0] < b[0] {
				return -1
			}
			if a[0] > b[0] {
				return 1
			}
			return 0
		case 2:
			va := uint16(a[0])<<8 | uint16(a[1])
			vb := uint16(b[0])<<8 | uint16(b[1])
			if va < vb {
				return -1
			}
			if va > vb {
				return 1
			}
			return 0
		case 3:
			va := uint32(a[0])<<16 | uint32(a[1])<<8 | uint32(a[2])
			vb := uint32(b[0])<<16 | uint32(b[1])<<8 | uint32(b[2])
			if va < vb {
				return -1
			}
			if va > vb {
				return 1
			}
			return 0
		}
	}
	n := na
	if nb < n {
		n = nb
	}
	for i := 0; i < n; i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	if na < nb {
		return -1
	}
	if na > nb {
		return 1
	}
	return 0
}

// cowKeyCompareFast compares s and b lexicographically using 8-byte big-endian
// word compares (when zero-copy views are enabled) and inline short-tail checks,
// avoiding runtime.cmpbody call overhead.
func cowKeyCompareFast(s string, b []byte) int {
	if !bytesToStringZeroCopy {
		return cowKeyCompare(s, b)
	}
	ns, nb := len(s), len(b)
	n := ns
	if nb < n {
		n = nb
	}
	i := 0
	for i+8 <= n {
		vs := cowKeyPrefix8At(s, i)
		vb := binary.BigEndian.Uint64(b[i : i+8])
		if vs != vb {
			if vs < vb {
				return -1
			}
			return 1
		}
		i += 8
	}
	for i < n {
		if s[i] != b[i] {
			if s[i] < b[i] {
				return -1
			}
			return 1
		}
		i++
	}
	if ns < nb {
		return -1
	}
	if ns > nb {
		return 1
	}
	return 0
}

// cowBytesCompareFast compares two byte slices lexicographically using 8-byte
// big-endian word compares, avoiding runtime.cmpbody call overhead on short keys.
func cowBytesCompareFast(a, b []byte) int {
	na, nb := len(a), len(b)
	n := na
	if nb < n {
		n = nb
	}
	i := 0
	for i+8 <= n {
		va := binary.BigEndian.Uint64(a[i : i+8])
		vb := binary.BigEndian.Uint64(b[i : i+8])
		if va != vb {
			if va < vb {
				return -1
			}
			return 1
		}
		i += 8
	}
	for i < n {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
		i++
	}
	if na < nb {
		return -1
	}
	if na > nb {
		return 1
	}
	return 0
}

func cowDeltaAdvanceFindNoSkip(delta []cowDeltaEntry, startIdx int, key []byte) (int, bool) {
	n := len(delta)
	c := cowKeyCompareFast(delta[startIdx].key, key)
	if c >= 0 {
		return startIdx, c == 0
	}
	lo := startIdx + 1
	if lo >= n {
		return n, false
	}
	c = cowKeyCompareFast(delta[lo].key, key)
	if c >= 0 {
		return lo, c == 0
	}
	lo++
	step := 1
	hi := lo
	for hi < n {
		ch := cowKeyCompareFast(delta[hi].key, key)
		if ch >= 0 {
			if ch == 0 {
				return hi, true
			}
			if hi == lo {
				return lo, false
			}
			break
		}
		lo = hi + 1
		if lo >= n {
			return n, false
		}
		if step >= (n-lo)>>1 {
			hi = n
			break
		}
		step <<= 1
		hi = lo + step
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		cm := cowKeyCompareFast(delta[mid].key, key)
		if cm < 0 {
			lo = mid + 1
		} else if cm > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func cowDeltaCmpSkip8(k string, skip int, rem []byte, remP8 uint64, remTail []byte) int {
	if len(k)-skip >= 8 {
		ep8 := cowKeyPrefix8AtExact(k, skip)
		if ep8 < remP8 {
			return -1
		}
		if ep8 > remP8 {
			return 1
		}
		if len(remTail) == 0 {
			if len(k)-skip == 8 {
				return 0
			}
			return 1
		}
		return cowKeyCompareFast(k[skip+8:], remTail)
	}
	return cowKeyCompareFast(k[skip:], rem)
}

func cowDeltaCmpSkip8Exact(k string, skip, expectLen int, rem []byte, remP8 uint64) int {
	if len(k) == expectLen {
		ep8 := cowKeyPrefix8AtExact(k, skip)
		if ep8 < remP8 {
			return -1
		}
		if ep8 > remP8 {
			return 1
		}
		return 0
	}
	if len(k) > expectLen {
		ep8 := cowKeyPrefix8AtExact(k, skip)
		if ep8 < remP8 {
			return -1
		}
		return 1
	}
	return cowKeyCompareFast(k[skip:], rem)
}

func cowDeltaAdvanceFindSkip8Exact(delta []cowDeltaEntry, startIdx, skip int, rem []byte) (int, bool) {
	n := len(delta)
	remP8 := binary.BigEndian.Uint64(rem[:8])
	expectLen := skip + 8
	c := cowDeltaCmpSkip8Exact(delta[startIdx].key, skip, expectLen, rem, remP8)
	if c >= 0 {
		return startIdx, c == 0
	}
	lo := startIdx + 1
	if lo >= n {
		return n, false
	}
	c = cowDeltaCmpSkip8Exact(delta[lo].key, skip, expectLen, rem, remP8)
	if c >= 0 {
		return lo, c == 0
	}
	lo++
	step := 1
	hi := lo
	for hi < n {
		k := delta[hi].key
		var ch int
		if len(k) == expectLen {
			ep8 := cowKeyPrefix8AtExact(k, skip)
			if ep8 < remP8 {
				ch = -1
			} else if ep8 > remP8 {
				ch = 1
			}
		} else {
			ch = cowDeltaCmpSkip8Exact(k, skip, expectLen, rem, remP8)
		}
		if ch >= 0 {
			if ch == 0 {
				return hi, true
			}
			if hi == lo {
				return lo, false
			}
			break
		}
		lo = hi + 1
		if lo >= n {
			return n, false
		}
		if step >= (n-lo)>>1 {
			hi = n
			break
		}
		step <<= 1
		hi = lo + step
	}
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		k := delta[mid].key
		if len(k) == expectLen {
			ep8 := cowKeyPrefix8AtExact(k, skip)
			if ep8 < remP8 {
				lo = mid + 1
			} else if ep8 > remP8 {
				hi = mid
			} else {
				return mid, true
			}
			continue
		}
		cm := cowDeltaCmpSkip8Exact(k, skip, expectLen, rem, remP8)
		if cm < 0 {
			lo = mid + 1
		} else if cm > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func cowDeltaAdvanceFindSkip8(delta []cowDeltaEntry, startIdx, skip int, rem []byte) (int, bool) {
	n := len(delta)
	remP8 := binary.BigEndian.Uint64(rem[:8])
	remTail := rem[8:]
	c := cowDeltaCmpSkip8(delta[startIdx].key, skip, rem, remP8, remTail)
	if c >= 0 {
		return startIdx, c == 0
	}
	lo := startIdx + 1
	if lo >= n {
		return n, false
	}
	c = cowDeltaCmpSkip8(delta[lo].key, skip, rem, remP8, remTail)
	if c >= 0 {
		return lo, c == 0
	}
	lo++
	step := 1
	hi := lo
	for hi < n {
		ch := cowDeltaCmpSkip8(delta[hi].key, skip, rem, remP8, remTail)
		if ch >= 0 {
			if ch == 0 {
				return hi, true
			}
			if hi == lo {
				return lo, false
			}
			break
		}
		lo = hi + 1
		if lo >= n {
			return n, false
		}
		if step >= (n-lo)>>1 {
			hi = n
			break
		}
		step <<= 1
		hi = lo + step
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		cm := cowDeltaCmpSkip8(delta[mid].key, skip, rem, remP8, remTail)
		if cm < 0 {
			lo = mid + 1
		} else if cm > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func cowDeltaCmpSkip4(k string, skip int, rem []byte, remP4 uint32, remTail []byte) int {
	if len(k)-skip >= 4 {
		ep4 := binary.BigEndian.Uint32(stringToBytesNoCopy(k[skip : skip+4]))
		if ep4 < remP4 {
			return -1
		}
		if ep4 > remP4 {
			return 1
		}
		if len(remTail) == 0 {
			if len(k)-skip == 4 {
				return 0
			}
			return 1
		}
		return cowCompareShortTail(k[skip+4:], remTail)
	}
	return cowCompareShortTail(k[skip:], rem)
}

func cowDeltaAdvanceFindSkip4(delta []cowDeltaEntry, startIdx, skip int, rem []byte) (int, bool) {
	n := len(delta)
	remP4 := binary.BigEndian.Uint32(rem[:4])
	remTail := rem[4:]
	c := cowDeltaCmpSkip4(delta[startIdx].key, skip, rem, remP4, remTail)
	if c >= 0 {
		return startIdx, c == 0
	}
	lo := startIdx + 1
	if lo >= n {
		return n, false
	}
	c = cowDeltaCmpSkip4(delta[lo].key, skip, rem, remP4, remTail)
	if c >= 0 {
		return lo, c == 0
	}
	lo++
	step := 1
	hi := lo
	for hi < n {
		ch := cowDeltaCmpSkip4(delta[hi].key, skip, rem, remP4, remTail)
		if ch >= 0 {
			if ch == 0 {
				return hi, true
			}
			if hi == lo {
				return lo, false
			}
			break
		}
		lo = hi + 1
		if lo >= n {
			return n, false
		}
		if step >= (n-lo)>>1 {
			hi = n
			break
		}
		step <<= 1
		hi = lo + step
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		cm := cowDeltaCmpSkip4(delta[mid].key, skip, rem, remP4, remTail)
		if cm < 0 {
			lo = mid + 1
		} else if cm > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func cowDeltaAdvanceFindSkipTail(delta []cowDeltaEntry, startIdx, skip int, rem []byte) (int, bool) {
	n := len(delta)
	// Fast specialized path for 2-byte suffixes (e.g. 64-bit big-endian IDs
	// sharing 22 bytes of prefix), with zero closure or runtime.cmpbody overhead.
	if len(rem) == 2 {
		target := uint16(rem[0])<<8 | uint16(rem[1])
		ks := delta[startIdx].key[skip:]
		var c int
		if len(ks) == 2 {
			v := uint16(ks[0])<<8 | uint16(ks[1])
			if v < target {
				c = -1
			} else if v > target {
				c = 1
			}
		} else {
			c = cowCompareShortTail(ks, rem)
		}
		if c >= 0 {
			return startIdx, c == 0
		}
		lo := startIdx + 1
		if lo >= n {
			return n, false
		}
		ks = delta[lo].key[skip:]
		c = 0
		if len(ks) == 2 {
			v := uint16(ks[0])<<8 | uint16(ks[1])
			if v < target {
				c = -1
			} else if v > target {
				c = 1
			}
		} else {
			c = cowCompareShortTail(ks, rem)
		}
		if c >= 0 {
			return lo, c == 0
		}
		lo++
		step := 1
		hi := lo
		for hi < n {
			ks = delta[hi].key[skip:]
			ch := 0
			if len(ks) == 2 {
				v := uint16(ks[0])<<8 | uint16(ks[1])
				if v < target {
					ch = -1
				} else if v > target {
					ch = 1
				}
			} else {
				ch = cowCompareShortTail(ks, rem)
			}
			if ch >= 0 {
				if ch == 0 {
					return hi, true
				}
				if hi == lo {
					return lo, false
				}
				break
			}
			lo = hi + 1
			if lo >= n {
				return n, false
			}
			if step >= (n-lo)>>1 {
				hi = n
				break
			}
			step <<= 1
			hi = lo + step
		}
		for lo < hi {
			mid := lo + (hi-lo)/2
			ks = delta[mid].key[skip:]
			cm := 0
			if len(ks) == 2 {
				v := uint16(ks[0])<<8 | uint16(ks[1])
				if v < target {
					cm = -1
				} else if v > target {
					cm = 1
				}
			} else {
				cm = cowCompareShortTail(ks, rem)
			}
			if cm < 0 {
				lo = mid + 1
			} else if cm > 0 {
				hi = mid
			} else {
				return mid, true
			}
		}
		return lo, false
	}
	c := cowCompareShortTail(delta[startIdx].key[skip:], rem)
	if c >= 0 {
		return startIdx, c == 0
	}
	lo := startIdx + 1
	if lo >= n {
		return n, false
	}
	c = cowCompareShortTail(delta[lo].key[skip:], rem)
	if c >= 0 {
		return lo, c == 0
	}
	lo++
	step := 1
	hi := lo
	for hi < n {
		ch := cowCompareShortTail(delta[hi].key[skip:], rem)
		if ch >= 0 {
			if ch == 0 {
				return hi, true
			}
			if hi == lo {
				return lo, false
			}
			break
		}
		lo = hi + 1
		if lo >= n {
			return n, false
		}
		if step >= (n-lo)>>1 {
			hi = n
			break
		}
		step <<= 1
		hi = lo + step
	}
	for lo < hi {
		mid := lo + (hi-lo)/2
		cm := cowCompareShortTail(delta[mid].key[skip:], rem)
		if cm < 0 {
			lo = mid + 1
		} else if cm > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

// cowDeltaFind returns the index of key in sorted delta if found, or its sorted
// insertion position if absent. Uses cowKeyCompare for zero-alloc treedb_safe.
func cowDeltaFind(delta []cowDeltaEntry, key []byte) (int, bool) {
	lo, hi := 0, len(delta)
	for lo < hi {
		mid := lo + (hi-lo)/2
		c := cowKeyCompare(delta[mid].key, key)
		if c < 0 {
			lo = mid + 1
		} else if c > 0 {
			hi = mid
		} else {
			return mid, true
		}
	}
	return lo, false
}

func cowDeltaHasKey(delta []cowDeltaEntry, key []byte) bool {
	if len(delta) == 0 {
		return false
	}
	_, ok := cowDeltaFind(delta, key)
	return ok
}

func cowDeltaSeekGE(delta []cowDeltaEntry, key []byte) int {
	lo, hi := 0, len(delta)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if cowKeyCompare(delta[mid].key, key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func cowDeltaSeekLE(delta []cowDeltaEntry, key []byte) int {
	lo, hi := 0, len(delta)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if cowKeyCompare(delta[mid].key, key) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

func cowDeltaSeekLT(delta []cowDeltaEntry, end []byte) int {
	if end == nil {
		return len(delta) - 1
	}
	lo, hi := 0, len(delta)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if cowKeyCompare(delta[mid].key, end) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

func cowDeltaSeekLTString(delta []cowDeltaEntry, end string) int {
	lo, hi := 0, len(delta)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if delta[mid].key < end {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

// cowDeltaReplace allocates an exact-capacity immutable copy replacing idx.
func cowDeltaReplace(old []cowDeltaEntry, idx int, entry cowDeltaEntry) []cowDeltaEntry {
	next := make([]cowDeltaEntry, len(old))
	copy(next, old)
	next[idx] = entry
	return next
}

// cowDeltaInsert allocates an exact-capacity immutable copy inserting at idx.
func cowDeltaInsert(old []cowDeltaEntry, idx int, entry cowDeltaEntry) []cowDeltaEntry {
	next := make([]cowDeltaEntry, len(old)+1)
	copy(next[:idx], old[:idx])
	next[idx] = entry
	copy(next[idx+1:], old[idx:])
	return next
}

// --- L1 chunked sorted front buffer helpers ---

func (l1 *cowDeltaL1) len() int {
	if l1 == nil {
		return 0
	}
	return l1.count
}

// findChunk returns the index of the rightmost chunk whose minKey <= key,
// or -1 if key < chunks[0].minKey.
func (l1 *cowDeltaL1) findChunk(key []byte) int {
	lo, hi := 0, len(l1.chunks)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if cowKeyCompare(l1.chunks[mid].minKey, key) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

func (l1 *cowDeltaL1) findChunkString(key string) int {
	lo, hi := 0, len(l1.chunks)
	for lo < hi {
		mid := lo + (hi-lo)/2
		if l1.chunks[mid].minKey <= key {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo - 1
}

func (l1 *cowDeltaL1) get(key []byte) (cowDeltaEntry, bool) {
	if l1 == nil || len(l1.chunks) == 0 {
		return cowDeltaEntry{}, false
	}
	if cowKeyCompare(l1.maxKey, key) < 0 || cowKeyCompare(l1.chunks[0].minKey, key) > 0 {
		return cowDeltaEntry{}, false
	}
	ci := l1.findChunk(key)
	if ci < 0 {
		return cowDeltaEntry{}, false
	}
	entries := l1.chunks[ci].entries
	if idx, ok := cowDeltaFindSkip(entries, key, int(l1.sharedPrefix())); ok {
		return entries[idx], true
	}
	return cowDeltaEntry{}, false
}

// advanceGet finds key in l1 starting from (chunkIdx, entryIdx), galloping
// forward across chunks and within the target chunk using l1.sharedPrefix().
// Callers must guarantee key >= previous query key (or pass 0, 0).
func (l1 *cowDeltaL1) advanceGet(chunkIdx, entryIdx int, key []byte) (entry cowDeltaEntry, nextChunk, nextEntry int, exhausted, found bool) {
	if l1 == nil || len(l1.chunks) == 0 {
		return cowDeltaEntry{}, 0, 0, true, false
	}
	if cowKeyCompare(l1.maxKey, key) < 0 {
		return cowDeltaEntry{}, len(l1.chunks), 0, true, false
	}
	chunks := l1.chunks
	if chunkIdx >= len(chunks) {
		return cowDeltaEntry{}, len(chunks), 0, true, false
	}
	// Once key >= chunks[0].minKey and key <= l1.maxKey, every chunk key and
	// entry key shares l1.sharedPrefix() bytes with key.
	if cowKeyCompare(chunks[0].minKey, key) > 0 {
		return cowDeltaEntry{}, chunkIdx, entryIdx, false, false
	}
	skip := int(l1.sharedPrefix())
	var rem []byte
	if skip > 0 && len(key) >= skip {
		rem = key[skip:]
	} else {
		skip = 0
		rem = key
	}
	if cowCompareShortTail(chunks[chunkIdx].minKey[skip:], rem) > 0 {
		return cowDeltaEntry{}, chunkIdx, entryIdx, false, false
	}
	ci := chunkIdx
	if ci+1 < len(chunks) && cowCompareShortTail(chunks[ci+1].minKey[skip:], rem) <= 0 {
		lo := ci + 1
		n := len(chunks)
		step := 1
		hi := lo + step
		for hi < n && cowCompareShortTail(chunks[hi].minKey[skip:], rem) <= 0 {
			lo = hi + 1
			if lo >= n {
				hi = n
				break
			}
			if step >= (n-lo)>>1 {
				hi = n
				break
			}
			step <<= 1
			hi = lo + step
		}
		if hi > n {
			hi = n
		}
		for lo < hi {
			mid := lo + (hi-lo)/2
			if cowCompareShortTail(chunks[mid].minKey[skip:], rem) <= 0 {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		ci = lo - 1
	}
	if ci != chunkIdx {
		entryIdx = 0
	}
	entries := chunks[ci].entries
	idx, ok := cowDeltaAdvanceFindSkip(entries, entryIdx, key, skip)
	if ok {
		return entries[idx], ci, idx, false, true
	}
	if idx >= len(entries) {
		if ci+1 < len(chunks) {
			return cowDeltaEntry{}, ci + 1, 0, false, false
		}
		return cowDeltaEntry{}, len(chunks), 0, true, false
	}
	return cowDeltaEntry{}, ci, idx, false, false
}

func (l1 *cowDeltaL1) hasKey(key []byte) bool {
	_, ok := l1.get(key)
	return ok
}

// seekGE returns (chunkIdx, entryIdx, found) for the first entry >= key.
func (l1 *cowDeltaL1) seekGE(key []byte) (int, int, bool) {
	if l1 == nil || len(l1.chunks) == 0 {
		return 0, 0, false
	}
	if len(key) == 0 {
		return 0, 0, true
	}
	if cowKeyCompare(l1.maxKey, key) < 0 {
		return len(l1.chunks), 0, false
	}
	ci := l1.findChunk(key)
	if ci < 0 {
		return 0, 0, true
	}
	entries := l1.chunks[ci].entries
	ei := cowDeltaSeekGE(entries, key)
	if ei < len(entries) {
		return ci, ei, true
	}
	if ci+1 < len(l1.chunks) {
		return ci + 1, 0, true
	}
	return len(l1.chunks), 0, false
}

// seekLE returns (chunkIdx, entryIdx, found) for the last entry <= key.
func (l1 *cowDeltaL1) seekLE(key []byte) (int, int, bool) {
	if l1 == nil || len(l1.chunks) == 0 {
		return -1, -1, false
	}
	if cowKeyCompare(l1.chunks[0].minKey, key) > 0 {
		return -1, -1, false
	}
	ci := l1.findChunk(key)
	if ci < 0 {
		return -1, -1, false
	}
	entries := l1.chunks[ci].entries
	ei := cowDeltaSeekLE(entries, key)
	if ei >= 0 {
		return ci, ei, true
	}
	if ci > 0 {
		prev := l1.chunks[ci-1].entries
		return ci - 1, len(prev) - 1, true
	}
	return -1, -1, false
}

// seekLT returns (chunkIdx, entryIdx, found) for the last entry < end (nil = last).
func (l1 *cowDeltaL1) seekLT(end []byte) (int, int, bool) {
	if l1 == nil || len(l1.chunks) == 0 {
		return -1, -1, false
	}
	if end == nil {
		last := len(l1.chunks) - 1
		return last, len(l1.chunks[last].entries) - 1, true
	}
	if cowKeyCompare(l1.chunks[0].minKey, end) >= 0 {
		return -1, -1, false
	}
	ci := l1.findChunk(end)
	if ci < 0 {
		return -1, -1, false
	}
	entries := l1.chunks[ci].entries
	ei := cowDeltaSeekLT(entries, end)
	if ei >= 0 {
		return ci, ei, true
	}
	if ci > 0 {
		prev := l1.chunks[ci-1].entries
		return ci - 1, len(prev) - 1, true
	}
	return -1, -1, false
}

func (l1 *cowDeltaL1) seekLTString(end string) (int, int, bool) {
	if l1 == nil || len(l1.chunks) == 0 {
		return -1, -1, false
	}
	if l1.chunks[0].minKey >= end {
		return -1, -1, false
	}
	ci := l1.findChunkString(end)
	if ci < 0 {
		return -1, -1, false
	}
	entries := l1.chunks[ci].entries
	ei := cowDeltaSeekLTString(entries, end)
	if ei >= 0 {
		return ci, ei, true
	}
	if ci > 0 {
		prev := l1.chunks[ci-1].entries
		return ci - 1, len(prev) - 1, true
	}
	return -1, -1, false
}

func (l1 *cowDeltaL1) nextPos(ci, ei int) (int, int, bool) {
	if l1 == nil || ci < 0 || ci >= len(l1.chunks) {
		return 0, 0, false
	}
	if ei+1 < len(l1.chunks[ci].entries) {
		return ci, ei + 1, true
	}
	if ci+1 < len(l1.chunks) {
		return ci + 1, 0, true
	}
	return len(l1.chunks), 0, false
}

func (l1 *cowDeltaL1) prevPos(ci, ei int) (int, int, bool) {
	if l1 == nil || ci < 0 || ci >= len(l1.chunks) {
		return -1, -1, false
	}
	if ei > 0 {
		return ci, ei - 1, true
	}
	if ci > 0 {
		return ci - 1, len(l1.chunks[ci-1].entries) - 1, true
	}
	return -1, -1, false
}

// --- Zero-alloc 2-pass L0 + entry -> L1 chunk merge ---

// cowL0Stream presents the sorted sequence (l0[:insertIdx], newKey/newVal, l0[insertIdx:])
// without allocating a temporary merged slice.
type cowL0Stream struct {
	l0        []cowDeltaEntry
	insertIdx int
	newKey    []byte
	newEntry  cowDeltaEntry
	useBytes  bool
}

func (s *cowL0Stream) len() int { return len(s.l0) + 1 }

func (s *cowL0Stream) compareKey(i int, target string) int {
	if i == s.insertIdx && s.useBytes {
		return -cowKeyCompare(target, s.newKey)
	}
	var k string
	if i < s.insertIdx {
		k = s.l0[i].key
	} else if i == s.insertIdx {
		k = s.newEntry.key
	} else {
		k = s.l0[i-1].key
	}
	if k < target {
		return -1
	}
	if k > target {
		return 1
	}
	return 0
}

func (s *cowL0Stream) at(i int) cowDeltaEntry {
	if i < s.insertIdx {
		return s.l0[i]
	}
	if i == s.insertIdx {
		return s.newEntry
	}
	return s.l0[i-1]
}

type cowL1MergePlan struct {
	outChunks  int
	outCount   int
	nodeCharge uint64
}

func cowDeltaSplitParts(total int) (numParts, base, rem int) {
	if total <= cowDeltaChunkMax {
		return 1, total, 0
	}
	numParts = (total + cowDeltaChunkMax - 1) / cowDeltaChunkMax
	base = total / numParts
	rem = total % numParts
	return numParts, base, rem
}

func cowDeltaMergedSliceCharge(total int) (int, uint64) {
	numParts, base, rem := cowDeltaSplitParts(total)
	var charge uint64
	for p := 0; p < numParts; p++ {
		partLen := base
		if p < rem {
			partLen++
		}
		charge += cowDeltaCharge(partLen)
	}
	return numParts, charge
}

// cowDeltaL1PlanMerge computes the exact output chunk count, total entry count,
// and exact byte allocation charge of merging (l0, insertIdx, newKey) into l1
// without allocating.
func cowDeltaL1PlanMerge(l1 *cowDeltaL1, l0 []cowDeltaEntry, insertIdx int, newKey []byte) cowL1MergePlan {
	stream := cowL0Stream{l0: l0, insertIdx: insertIdx, newKey: newKey, useBytes: true}
	m := stream.len()
	if l1 == nil || len(l1.chunks) == 0 {
		numParts, sliceCharge := cowDeltaMergedSliceCharge(m)
		return cowL1MergePlan{
			outChunks:  numParts,
			outCount:   m,
			nodeCharge: cowDeltaL1HeaderCharge(numParts) + sliceCharge,
		}
	}
	chunks := l1.chunks
	sIdx := 0
	outChunks := 0
	outCount := 0
	var sliceCharge uint64
	for ci := range chunks {
		sStart := sIdx
		if ci+1 < len(chunks) {
			nextMin := chunks[ci+1].minKey
			for sIdx < m && stream.compareKey(sIdx, nextMin) < 0 {
				sIdx++
			}
		} else {
			sIdx = m
		}
		if sIdx == sStart {
			outChunks++
			outCount += len(chunks[ci].entries)
			continue
		}
		// Count merged length of chunks[ci].entries and stream[sStart:sIdx].
		ce := chunks[ci].entries
		ei, si := 0, sStart
		mergedLen := 0
		for ei < len(ce) && si < sIdx {
			cmp := stream.compareKey(si, ce[ei].key)
			if cmp < 0 {
				si++
			} else if cmp > 0 {
				ei++
			} else {
				si++
				ei++
			}
			mergedLen++
		}
		mergedLen += (len(ce) - ei) + (sIdx - si)
		parts, charge := cowDeltaMergedSliceCharge(mergedLen)
		outChunks += parts
		outCount += mergedLen
		sliceCharge += charge
	}
	return cowL1MergePlan{
		outChunks:  outChunks,
		outCount:   outCount,
		nodeCharge: cowDeltaL1HeaderCharge(outChunks) + sliceCharge,
	}
}

// cowDeltaL1BuildMerge executes the exact merge planned by cowDeltaL1PlanMerge,
// allocating exact-capacity slices so actual allocation charge equals plan.nodeCharge.
func cowDeltaL1BuildMerge(l1 *cowDeltaL1, l0 []cowDeltaEntry, insertIdx int, newEntry cowDeltaEntry, plan cowL1MergePlan) (*cowDeltaL1, uint64) {
	stream := cowL0Stream{l0: l0, insertIdx: insertIdx, newEntry: newEntry}
	m := stream.len()
	outChunks := make([]cowDeltaChunk, 0, plan.outChunks)
	var sliceCharge uint64

	if l1 == nil || len(l1.chunks) == 0 {
		numParts, base, rem := cowDeltaSplitParts(m)
		pos := 0
		for p := 0; p < numParts; p++ {
			partLen := base
			if p < rem {
				partLen++
			}
			var entries []cowDeltaEntry
			b := acquireCowDeltaEntryBacking(partLen)
			if b != nil {
				entries = b.buf[:partLen:partLen]
			} else {
				entries = make([]cowDeltaEntry, partLen)
			}
			for i := 0; i < partLen; i++ {
				entries[i] = stream.at(pos)
				pos++
			}
			outChunks = append(outChunks, cowDeltaChunk{minKey: entries[0].key, entries: entries, backing: b})
			sliceCharge += cowDeltaCharge(partLen)
		}
		last := outChunks[len(outChunks)-1].entries
		maxKey := last[len(last)-1].key
		outL1 := &cowDeltaL1{
			chunks: outChunks,
			count:  plan.outCount,
			maxKey: maxKey,
		}
		outL1.setSharedPrefix(cowSharedPrefixU16(outChunks[0].minKey, maxKey))
		outL1.refs.Store(1)
		return outL1, cowDeltaL1HeaderCharge(len(outChunks)) + sliceCharge
	}

	chunks := l1.chunks
	sIdx := 0
	for ci := range chunks {
		sStart := sIdx
		if ci+1 < len(chunks) {
			nextMin := chunks[ci+1].minKey
			for sIdx < m && stream.compareKey(sIdx, nextMin) < 0 {
				sIdx++
			}
		} else {
			sIdx = m
		}
		if sIdx == sStart {
			chunks[ci].backing.retain()
			outChunks = append(outChunks, chunks[ci])
			continue
		}
		ce := chunks[ci].entries
		// Count merged length first (exact match with plan).
		ei, si := 0, sStart
		mergedLen := 0
		for ei < len(ce) && si < sIdx {
			cmp := stream.compareKey(si, ce[ei].key)
			if cmp < 0 {
				si++
			} else if cmp > 0 {
				ei++
			} else {
				si++
				ei++
			}
			mergedLen++
		}
		mergedLen += (len(ce) - ei) + (sIdx - si)

		numParts, base, rem := cowDeltaSplitParts(mergedLen)
		ei, si = 0, sStart
		for p := 0; p < numParts; p++ {
			partLen := base
			if p < rem {
				partLen++
			}
			var entries []cowDeltaEntry
			b := acquireCowDeltaEntryBacking(partLen)
			if b != nil {
				entries = b.buf[:partLen:partLen]
			} else {
				entries = make([]cowDeltaEntry, partLen)
			}
			for out := 0; out < partLen; out++ {
				if ei < len(ce) && si < sIdx {
					se := stream.at(si)
					if se.key < ce[ei].key {
						entries[out] = se
						si++
					} else if se.key > ce[ei].key {
						entries[out] = ce[ei]
						ei++
					} else {
						// L0 shadows L1 on equal key.
						entries[out] = se
						si++
						ei++
					}
				} else if si < sIdx {
					entries[out] = stream.at(si)
					si++
				} else {
					entries[out] = ce[ei]
					ei++
				}
			}
			outChunks = append(outChunks, cowDeltaChunk{minKey: entries[0].key, entries: entries, backing: b})
			sliceCharge += cowDeltaCharge(partLen)
		}
	}
	last := outChunks[len(outChunks)-1].entries
	maxKey := last[len(last)-1].key
	outL1 := &cowDeltaL1{
		chunks: outChunks,
		count:  plan.outCount,
		maxKey: maxKey,
	}
	outL1.setSharedPrefix(cowSharedPrefixU16(outChunks[0].minKey, maxKey))
	outL1.refs.Store(1)
	return outL1, cowDeltaL1HeaderCharge(len(outChunks)) + sliceCharge
}

// --- Zero-alloc small-batch (2..cowDeltaBatchMaxEntries) L0/L1 merge ---

// cowDeltaL0MergedLen returns the exact unique sorted entry count of merging
// sorted l0 with strictly sorted entries without allocating.
func cowDeltaL0MergedLen(l0 []cowDeltaEntry, entries []COWMutation) int {
	di, ei := 0, 0
	n := 0
	for di < len(l0) && ei < len(entries) {
		cmp := cowKeyCompare(l0[di].key, entries[ei].Key)
		if cmp < 0 {
			di++
		} else if cmp > 0 {
			ei++
		} else {
			di++
			ei++
		}
		n++
	}
	return n + (len(l0) - di) + (len(entries) - ei)
}

func cowEncodeBatchEntries(entries []COWMutation, admittedPayload uint64, dst []cowDeltaEntry) {
	cowEncodeBatchEntriesWithOwned(entries, nil, admittedPayload, dst)
}

func cowEncodeBatchEntriesWithOwned(entries []COWMutation, ownedKeys []string, admittedPayload uint64, dst []cowDeltaEntry) {
	var valArena, keyArena []byte
	var totalKeyBytes, totalValBytes, perValAdmitted, perKeyAdmitted uint64
	if bytesToStringZeroCopy {
		for i, e := range entries {
			if len(e.Key) > 0 && (ownedKeys == nil || ownedKeys[i] == "") {
				kLen := uint64(len(e.Key))
				totalKeyBytes += kLen
				perKeyAdmitted += cowAllocation(kLen)
			}
			if _, isConst := cowIsEmptyConstantValue(e); !isConst {
				vSize := uint64(cowValueMetadataBytes + len(e.Value))
				totalValBytes += vSize
				perValAdmitted += cowAllocation(vSize)
			}
		}
		fused := false
		if totalValBytes > 0 && totalKeyBytes > 0 {
			combinedBytes := totalValBytes + totalKeyBytes
			combinedCharge := cowAllocation(combinedBytes)
			valCharge := min(cowAllocation(totalValBytes), perValAdmitted)
			keyCharge := min(cowAllocation(totalKeyBytes), perKeyAdmitted)
			if combinedCharge <= admittedPayload && combinedCharge <= valCharge+keyCharge {
				arena := make([]byte, combinedBytes)
				valArena = arena[:totalValBytes]
				keyArena = arena[totalValBytes:]
				fused = true
			}
		}
		if !fused {
			valSide := perValAdmitted
			if totalValBytes > 0 {
				valCharge := cowAllocation(totalValBytes)
				if valCharge <= perValAdmitted && valCharge <= admittedPayload {
					valArena = make([]byte, totalValBytes)
					valSide = valCharge
				}
			}
			if totalKeyBytes > 0 && valSide < admittedPayload {
				keyCharge := cowAllocation(totalKeyBytes)
				if keyCharge <= perKeyAdmitted && keyCharge <= admittedPayload-valSide {
					keyArena = make([]byte, totalKeyBytes)
				}
			}
		}
	}
	keyOff, valOff := 0, 0
	for i, e := range entries {
		var ownedKey string
		if ownedKeys != nil && ownedKeys[i] != "" {
			ownedKey = ownedKeys[i]
		} else if keyArena != nil && len(e.Key) > 0 {
			kd := keyArena[keyOff : keyOff+len(e.Key)]
			copy(kd, e.Key)
			keyOff += len(e.Key)
			ownedKey = bytesToStringNoCopy(kd)
		} else {
			ownedKey = string(e.Key)
		}
		var val cowValue
		if valArena != nil {
			val, valOff = cowEncodeValueInto(valArena, valOff, e)
		} else {
			val = cowEncodeValue(e)
		}
		dst[i] = cowDeltaEntry{key: ownedKey, value: val}
	}
}

// cowDeltaL0BuildMergeBatch merges sorted l0 with strictly sorted entries into
// an immutable L0 slice (entries shadow l0 on equal keys), computing exact
// brand-new key count and cowLogicalDelta across L0/L1/bulk/private. When
// appendTail is true, strictly-greater entries are written once into the
// writer-owned unused suffix of deltaTail without mutating any prior snapshot's
// [0:len(l0)] prefix.
func cowDeltaL0BuildMergeBatch(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	l1 *cowDeltaL1,
	bulk *cowBulkRuns,
	l0 []cowDeltaEntry,
	deltaTail []cowDeltaEntry,
	tailCap int,
	appendTail bool,
	entries []COWMutation,
	mergedLen int,
	admittedPayload uint64,
	knownBrandNew bool,
) ([]cowDeltaEntry, []cowDeltaEntry, int, cowLogicalDelta, uint64) {
	if len(entries) <= 8 {
		var ownedKeysBuf [8]string
		var prevValsBuf [8]cowValue
		var prevRawBuf [8]bool
		var existsBuf [8]bool
		var l0PosBuf [8]int
		var inL0Buf [8]bool
		var encBuf [8]cowDeltaEntry
		return cowDeltaL0BuildMergeBatchBuf(
			private, privateMaxKey, hasPrivateMax, l1, bulk,
			l0, deltaTail, tailCap, appendTail, entries, mergedLen, admittedPayload, knownBrandNew,
			ownedKeysBuf[:len(entries)], prevValsBuf[:len(entries)], prevRawBuf[:len(entries)], existsBuf[:len(entries)], l0PosBuf[:len(entries)], inL0Buf[:len(entries)], encBuf[:len(entries)],
		)
	}
	return cowDeltaL0BuildMergeBatchLarge(
		private, privateMaxKey, hasPrivateMax, l1, bulk,
		l0, deltaTail, tailCap, appendTail, entries, mergedLen, admittedPayload, knownBrandNew,
	)
}

//go:noinline
func cowDeltaL0BuildMergeBatchLarge(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	l1 *cowDeltaL1,
	bulk *cowBulkRuns,
	l0 []cowDeltaEntry,
	deltaTail []cowDeltaEntry,
	tailCap int,
	appendTail bool,
	entries []COWMutation,
	mergedLen int,
	admittedPayload uint64,
	knownBrandNew bool,
) ([]cowDeltaEntry, []cowDeltaEntry, int, cowLogicalDelta, uint64) {
	var ownedKeysBuf [cowDeltaBatchMaxEntries]string
	var prevValsBuf [cowDeltaBatchMaxEntries]cowValue
	var prevRawBuf [cowDeltaBatchMaxEntries]bool
	var existsBuf [cowDeltaBatchMaxEntries]bool
	var l0PosBuf [cowDeltaBatchMaxEntries]int
	var inL0Buf [cowDeltaBatchMaxEntries]bool
	var encBuf [cowDeltaBatchMaxEntries]cowDeltaEntry
	return cowDeltaL0BuildMergeBatchBuf(
		private, privateMaxKey, hasPrivateMax, l1, bulk,
		l0, deltaTail, tailCap, appendTail, entries, mergedLen, admittedPayload, knownBrandNew,
		ownedKeysBuf[:len(entries)], prevValsBuf[:len(entries)], prevRawBuf[:len(entries)], existsBuf[:len(entries)], l0PosBuf[:len(entries)], inL0Buf[:len(entries)], encBuf[:len(entries)],
	)
}

func cowDeltaL0BuildMergeBatchBuf(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	l1 *cowDeltaL1,
	bulk *cowBulkRuns,
	l0 []cowDeltaEntry,
	deltaTail []cowDeltaEntry,
	tailCap int,
	appendTail bool,
	entries []COWMutation,
	mergedLen int,
	admittedPayload uint64,
	knownBrandNew bool,
	ownedKeys []string,
	prevVals []cowValue,
	prevRaw []bool,
	exists []bool,
	l0Pos []int,
	inL0 []bool,
	enc []cowDeltaEntry,
) ([]cowDeltaEntry, []cowDeltaEntry, int, cowLogicalDelta, uint64) {
	checkPrivate := !knownBrandNew && private.Len() > 0 &&
		(!hasPrivateMax || cowKeyCompare(privateMaxKey, entries[0].Key) >= 0)
	strictlyAfterL0 := appendTail || len(l0) == 0 || cowKeyCompare(l0[len(l0)-1].key, entries[0].Key) < 0

	lookupOlder := func(i int, rawKey []byte) {
		if knownBrandNew {
			return
		}
		if l1e, ok := l1.get(rawKey); ok {
			ownedKeys[i] = l1e.key
			prevVals[i] = l1e.value
			exists[i] = true
		} else if be, bRaw, ok := bulk.get(rawKey); ok {
			ownedKeys[i] = be.key
			prevVals[i] = be.value
			prevRaw[i] = bRaw
			exists[i] = true
		} else if checkPrivate && (!hasPrivateMax || cowKeyCompare(privateMaxKey, rawKey) >= 0) {
			if tk, tv, found := btree.GetEntryBytes(private, rawKey); found {
				ownedKeys[i] = tk
				prevVals[i] = tv
				exists[i] = true
			}
		}
	}

	if strictlyAfterL0 {
		if !knownBrandNew {
			for i := range entries {
				lookupOlder(i, entries[i].Key)
			}
		}
	} else if len(entries) <= 4 && len(l0) >= 4 {
		// Narrow binary search on l0[lo:] records exact merge positions so the
		// slice copy below performs zero additional key comparisons.
		lo := 0
		for i := range entries {
			rawKey := entries[i].Key
			rel, ok := cowDeltaFind(l0[lo:], rawKey)
			idx := lo + rel
			l0Pos[i] = idx
			if ok {
				inL0[i] = true
				ownedKeys[i] = l0[idx].key
				prevVals[i] = l0[idx].value
				exists[i] = true
				lo = idx + 1
			} else {
				lo = idx
				lookupOlder(i, rawKey)
			}
		}
	} else {
		di := 0
		for i := range entries {
			rawKey := entries[i].Key
			for di < len(l0) && cowKeyCompare(l0[di].key, rawKey) < 0 {
				di++
			}
			l0Pos[i] = di
			if di < len(l0) && cowKeyCompare(l0[di].key, rawKey) == 0 {
				inL0[i] = true
				ownedKeys[i] = l0[di].key
				prevVals[i] = l0[di].value
				exists[i] = true
				di++
			} else {
				lookupOlder(i, rawKey)
			}
		}
	}

	cowEncodeBatchEntriesWithOwned(entries, ownedKeys, admittedPayload, enc)

	var logicalDelta cowLogicalDelta
	brandNew := 0
	for i := range enc {
		if !exists[i] {
			brandNew++
		}
		logicalDelta.replaceWithRaw(len(entries[i].Key), enc[i].value, false, true, prevVals[i], prevRaw[i], exists[i])
	}

	if appendTail {
		tail := deltaTail[:len(l0)+len(enc)]
		copy(tail[len(l0):], enc)
		return tail[:len(tail):len(tail)], tail, brandNew, logicalDelta, 0
	}
	if len(l0) == 0 {
		out := make([]cowDeltaEntry, len(enc))
		copy(out, enc)
		return out, nil, brandNew, logicalDelta, cowDeltaCharge(len(enc))
	}
	if strictlyAfterL0 {
		allocCap := mergedLen
		if tailCap > allocCap {
			allocCap = tailCap
		}
		buf := make([]cowDeltaEntry, mergedLen, allocCap)
		copy(buf, l0)
		copy(buf[len(l0):], enc)
		var newTail []cowDeltaEntry
		if allocCap > mergedLen {
			newTail = buf[:mergedLen:allocCap]
		}
		return buf[:mergedLen:mergedLen], newTail, brandNew, logicalDelta, cowDeltaCharge(allocCap)
	}

	// Zero-comparison merge using the exact l0Pos/inL0 positions computed above.
	out := make([]cowDeltaEntry, mergedLen)
	di, oi := 0, 0
	for i := range enc {
		pos := l0Pos[i]
		if pos > di {
			oi += copy(out[oi:], l0[di:pos])
		}
		out[oi] = enc[i]
		oi++
		if inL0[i] {
			di = pos + 1
		} else {
			di = pos
		}
	}
	if di < len(l0) {
		copy(out[oi:], l0[di:])
	}
	return out, nil, brandNew, logicalDelta, cowDeltaCharge(mergedLen)
}

// cowBatchPlanStream is a zero-alloc sorted 2-way cursor over (l0, entries)
// for planning L1 batch merges against L1 chunks. It caches the current head
// comparison so compareNext avoids re-comparing l0[di] vs entries[ei] on every
// chunk entry.
type cowBatchPlanStream struct {
	l0      []cowDeltaEntry
	entries []COWMutation
	di      int
	ei      int
	headCmp int8 // -1: l0 < entry, 0: equal, +1: l0 > entry (valid when di<len(l0) && ei<len(entries))
}

func newCowBatchPlanStream(l0 []cowDeltaEntry, entries []COWMutation) cowBatchPlanStream {
	s := cowBatchPlanStream{l0: l0, entries: entries}
	s.refresh()
	return s
}

func (s *cowBatchPlanStream) refresh() {
	if s.di < len(s.l0) && s.ei < len(s.entries) {
		c := cowKeyCompare(s.l0[s.di].key, s.entries[s.ei].Key)
		if c < 0 {
			s.headCmp = -1
		} else if c > 0 {
			s.headCmp = 1
		} else {
			s.headCmp = 0
		}
	}
}

func (s *cowBatchPlanStream) hasNext() bool {
	return s.di < len(s.l0) || s.ei < len(s.entries)
}

// compareNext compares the next unique key in (l0, entries) against target.
func (s *cowBatchPlanStream) compareNext(target string) int {
	hasD := s.di < len(s.l0)
	hasE := s.ei < len(s.entries)
	if hasD && (!hasE || s.headCmp <= 0) {
		k := s.l0[s.di].key
		if k < target {
			return -1
		}
		if k > target {
			return 1
		}
		return 0
	}
	return -cowKeyCompare(target, s.entries[s.ei].Key)
}

func (s *cowBatchPlanStream) advance() {
	hasD := s.di < len(s.l0)
	hasE := s.ei < len(s.entries)
	if hasD && hasE {
		if s.headCmp < 0 {
			s.di++
		} else if s.headCmp > 0 {
			s.ei++
		} else {
			s.di++
			s.ei++
		}
	} else if hasD {
		s.di++
	} else if hasE {
		s.ei++
	}
	s.refresh()
}

// cowDeltaL1PlanMergeBatch computes the exact output chunk count, total entry
// count, and exact byte allocation charge of merging sorted (l0, entries) into
// l1 without allocating.
func cowDeltaL1PlanMergeBatch(l1 *cowDeltaL1, l0 []cowDeltaEntry, entries []COWMutation) cowL1MergePlan {
	if l1 == nil || len(l1.chunks) == 0 {
		m := cowDeltaL0MergedLen(l0, entries)
		numParts, sliceCharge := cowDeltaMergedSliceCharge(m)
		return cowL1MergePlan{
			outChunks:  numParts,
			outCount:   m,
			nodeCharge: cowDeltaL1BatchHeaderCharge(numParts) + sliceCharge,
		}
	}
	chunks := l1.chunks
	stream := newCowBatchPlanStream(l0, entries)
	outChunks := 0
	outCount := 0
	var sliceCharge uint64
	for ci := range chunks {
		ce := chunks[ci].entries
		hasNextChunk := ci+1 < len(chunks)
		var nextMin string
		if hasNextChunk {
			nextMin = chunks[ci+1].minKey
		}
		if !stream.hasNext() || (hasNextChunk && stream.compareNext(nextMin) >= 0) {
			outChunks++
			outCount += len(ce)
			continue
		}
		ei := 0
		mergedLen := 0
		for ei < len(ce) && stream.hasNext() && (!hasNextChunk || stream.compareNext(nextMin) < 0) {
			cmp := stream.compareNext(ce[ei].key)
			if cmp < 0 {
				stream.advance()
			} else if cmp > 0 {
				ei++
			} else {
				stream.advance()
				ei++
			}
			mergedLen++
		}
		mergedLen += len(ce) - ei
		for stream.hasNext() && (!hasNextChunk || stream.compareNext(nextMin) < 0) {
			stream.advance()
			mergedLen++
		}
		parts, charge := cowDeltaMergedSliceCharge(mergedLen)
		outChunks += parts
		outCount += mergedLen
		sliceCharge += charge
	}
	return cowL1MergePlan{
		outChunks:  outChunks,
		outCount:   outCount,
		nodeCharge: cowDeltaL1BatchHeaderCharge(outChunks) + sliceCharge,
	}
}

type cowDeltaL1Inline2 struct {
	l1     cowDeltaL1
	chunks [2]cowDeltaChunk
}

type cowDeltaL1Inline4 struct {
	l1     cowDeltaL1
	chunks [4]cowDeltaChunk
}

const cowDeltaEntryCoalesceMax = 63

// cowDeltaL1BatchHeaderCharge returns the exact charge allocated by
// allocCowDeltaL1WithChunks(n) so cowDeltaL1PlanMergeBatch and
// cowDeltaL1BuildMergeBatch agree exactly.
func cowDeltaL1BatchHeaderCharge(n int) uint64 {
	if n <= 2 {
		if c := cowAllocation(uint64(unsafe.Sizeof(cowDeltaL1Inline2{}))); c <= cowDeltaL1HeaderCharge(n) {
			return c
		}
	} else if n == 4 {
		if c := cowAllocation(uint64(unsafe.Sizeof(cowDeltaL1Inline4{}))); c <= cowDeltaL1HeaderCharge(n) {
			return c
		}
	}
	return cowDeltaL1HeaderCharge(n)
}

// allocCowDeltaL1WithChunks allocates cowDeltaL1 and its chunk slice header in
// one object when n in {1, 2, 4} without exceeding cowDeltaL1HeaderCharge(n).
func allocCowDeltaL1WithChunks(n int) (*cowDeltaL1, []cowDeltaChunk, uint64) {
	if n <= 2 {
		if c := cowAllocation(uint64(unsafe.Sizeof(cowDeltaL1Inline2{}))); c <= cowDeltaL1HeaderCharge(n) {
			w := &cowDeltaL1Inline2{}
			return &w.l1, w.chunks[:0:n], c
		}
	} else if n == 4 {
		if c := cowAllocation(uint64(unsafe.Sizeof(cowDeltaL1Inline4{}))); c <= cowDeltaL1HeaderCharge(n) {
			w := &cowDeltaL1Inline4{}
			return &w.l1, w.chunks[:0:n], c
		}
	}
	return &cowDeltaL1{}, make([]cowDeltaChunk, 0, n), cowDeltaL1HeaderCharge(n)
}

// cowDeltaGroupPlan selects the largest contiguous prefix [start:end) of split
// parts whose combined []cowDeltaEntry backing stays within both
// cowDeltaEntryCoalesceMax and the planned sum of per-chunk cowDeltaCharge.
// It scans past intermediate power-of-2 crossings so e.g. [16,16,16,15] (m=63)
// coalesces into one 63-entry backing (2048 B == 4*512 B).
func cowDeltaGroupPlan(numParts, base, rem, start int) (end, groupLen int, charge uint64) {
	partLen := base
	if start < rem {
		partLen++
	}
	end = start + 1
	groupLen = partLen
	sumCharge := cowDeltaCharge(partLen)
	charge = sumCharge
	bestEnd, bestLen, bestCharge := end, groupLen, charge
	for end < numParts {
		nextLen := base
		if end < rem {
			nextLen++
		}
		if groupLen+nextLen > cowDeltaEntryCoalesceMax {
			break
		}
		groupLen += nextLen
		sumCharge += cowDeltaCharge(nextLen)
		nextCharge := cowDeltaCharge(groupLen)
		if nextCharge <= sumCharge {
			bestEnd = end + 1
			bestLen = groupLen
			bestCharge = nextCharge
		}
		end++
	}
	return bestEnd, bestLen, bestCharge
}

// cowDeltaL1BuildMergeBatch executes the exact merge planned by
// cowDeltaL1PlanMergeBatch, allocating slices whose actual structural charge
// never exceeds plan.nodeCharge, and returning exact brand-new distinct key
// count and cowLogicalDelta.
func cowDeltaL1BuildMergeBatch(
	private *btree.Map[string, cowValue],
	privateMaxKey string,
	hasPrivateMax bool,
	bulk *cowBulkRuns,
	l1 *cowDeltaL1,
	l0 []cowDeltaEntry,
	entries []COWMutation,
	admittedPayload uint64,
	knownBrandNew bool,
	plan cowL1MergePlan,
) (*cowDeltaL1, int, cowLogicalDelta, uint64) {
	var encBuf [cowDeltaBatchMaxEntries]cowDeltaEntry
	enc := encBuf[:len(entries)]
	cowEncodeBatchEntries(entries, admittedPayload, enc)

	// Merge sorted l0 (<=cowDeltaL0BatchMaxEntries) and encoded entries (<=63) into a stack buffer.
	var streamBuf [cowDeltaL0BatchMaxEntries + cowDeltaBatchMaxEntries]cowDeltaEntry
	var entryIdxBuf [cowDeltaL0BatchMaxEntries + cowDeltaBatchMaxEntries]int16
	var hadDeltaPrevBuf [cowDeltaL0BatchMaxEntries + cowDeltaBatchMaxEntries]bool
	var deltaPrevBuf [cowDeltaL0BatchMaxEntries + cowDeltaBatchMaxEntries]cowValue
	m := 0
	di, ei := 0, 0
	for di < len(l0) || ei < len(enc) {
		if di < len(l0) && (ei >= len(enc) || l0[di].key < enc[ei].key) {
			streamBuf[m] = l0[di]
			entryIdxBuf[m] = -1
			di++
			m++
			continue
		}
		streamBuf[m] = enc[ei]
		entryIdxBuf[m] = int16(ei)
		if di < len(l0) && l0[di].key == enc[ei].key {
			hadDeltaPrevBuf[m] = true
			deltaPrevBuf[m] = l0[di].value
			di++
		}
		ei++
		m++
	}
	stream := streamBuf[:m]

	checkPrivate := !knownBrandNew && private.Len() > 0 &&
		(!hasPrivateMax || cowKeyCompare(privateMaxKey, entries[0].Key) >= 0)
	lookupOlderPrev := func(rawKey []byte) (cowValue, bool, bool) {
		if knownBrandNew {
			return "", false, false
		}
		if bulk != nil {
			if be, bRaw, ok := bulk.get(rawKey); ok {
				return be.value, bRaw, true
			}
		}
		if checkPrivate && (!hasPrivateMax || cowKeyCompare(privateMaxKey, rawKey) >= 0) {
			if _, tv, found := btree.GetEntryBytes(private, rawKey); found {
				return tv, false, true
			}
		}
		return "", false, false
	}

	var logicalDelta cowLogicalDelta
	brandNew := 0
	accountEntry := func(si int, shadowedL1 bool, l1Prev cowValue) {
		eIdx := entryIdxBuf[si]
		if eIdx < 0 {
			return
		}
		se := stream[si]
		rawKey := entries[eIdx].Key
		var prevVal cowValue
		var prevRaw, exists bool
		if hadDeltaPrevBuf[si] {
			prevVal = deltaPrevBuf[si]
			exists = true
		} else if shadowedL1 {
			prevVal = l1Prev
			exists = true
		} else {
			prevVal, prevRaw, exists = lookupOlderPrev(rawKey)
		}
		if !exists {
			brandNew++
		}
		logicalDelta.replaceWithRaw(len(rawKey), se.value, false, true, prevVal, prevRaw, exists)
	}

	outL1, outChunks, headerCharge := allocCowDeltaL1WithChunks(plan.outChunks)
	var sliceCharge uint64

	if l1 == nil || len(l1.chunks) == 0 {
		numParts, base, rem := cowDeltaSplitParts(m)
		pos := 0
		for p := 0; p < numParts; {
			end, groupLen, groupCharge := cowDeltaGroupPlan(numParts, base, rem, p)
			var backing []cowDeltaEntry
			b := acquireCowDeltaEntryBacking(groupLen)
			if b != nil {
				backing = b.buf[:groupLen:groupLen]
			} else {
				backing = make([]cowDeltaEntry, groupLen)
			}
			off := 0
			first := true
			for ; p < end; p++ {
				if !first {
					b.retain()
				}
				first = false
				partLen := base
				if p < rem {
					partLen++
				}
				chunkEntries := backing[off : off+partLen : off+partLen]
				off += partLen
				for i := 0; i < partLen; i++ {
					chunkEntries[i] = stream[pos]
					accountEntry(pos, false, "")
					pos++
				}
				outChunks = append(outChunks, cowDeltaChunk{minKey: chunkEntries[0].key, entries: chunkEntries, backing: b})
			}
			sliceCharge += groupCharge
		}
		last := outChunks[len(outChunks)-1].entries
		outL1.chunks = outChunks
		outL1.count = plan.outCount
		outL1.maxKey = last[len(last)-1].key
		outL1.setSharedPrefix(cowSharedPrefixU16(outChunks[0].minKey, outL1.maxKey))
		outL1.refs.Store(1)
		return outL1, brandNew, logicalDelta, headerCharge + sliceCharge
	}

	chunks := l1.chunks
	sIdx := 0
	for ci := range chunks {
		sStart := sIdx
		if ci+1 < len(chunks) {
			nextMin := chunks[ci+1].minKey
			for sIdx < m && stream[sIdx].key < nextMin {
				sIdx++
			}
		} else {
			sIdx = m
		}
		if sIdx == sStart {
			chunks[ci].backing.retain()
			outChunks = append(outChunks, chunks[ci])
			continue
		}
		ce := chunks[ci].entries
		cei, si := 0, sStart
		mergedLen := 0
		for cei < len(ce) && si < sIdx {
			if stream[si].key < ce[cei].key {
				si++
			} else if stream[si].key > ce[cei].key {
				cei++
			} else {
				si++
				cei++
			}
			mergedLen++
		}
		mergedLen += (len(ce) - cei) + (sIdx - si)

		// Coalesce only split parts belonging to this single touched chunk so
		// untouched sibling chunks are never coupled to dead entries.
		numParts, base, rem := cowDeltaSplitParts(mergedLen)
		cei, si = 0, sStart
		for p := 0; p < numParts; {
			end, groupLen, groupCharge := cowDeltaGroupPlan(numParts, base, rem, p)
			var backing []cowDeltaEntry
			b := acquireCowDeltaEntryBacking(groupLen)
			if b != nil {
				backing = b.buf[:groupLen:groupLen]
			} else {
				backing = make([]cowDeltaEntry, groupLen)
			}
			off := 0
			first := true
			for ; p < end; p++ {
				if !first {
					b.retain()
				}
				first = false
				partLen := base
				if p < rem {
					partLen++
				}
				chunkEntries := backing[off : off+partLen : off+partLen]
				off += partLen
				for out := 0; out < partLen; out++ {
					if cei < len(ce) && si < sIdx {
						se := stream[si]
						if se.key < ce[cei].key {
							chunkEntries[out] = se
							accountEntry(si, false, "")
							si++
						} else if se.key > ce[cei].key {
							chunkEntries[out] = ce[cei]
							cei++
						} else {
							chunkEntries[out] = se
							accountEntry(si, true, ce[cei].value)
							si++
							cei++
						}
					} else if si < sIdx {
						chunkEntries[out] = stream[si]
						accountEntry(si, false, "")
						si++
					} else {
						chunkEntries[out] = ce[cei]
						cei++
					}
				}
				outChunks = append(outChunks, cowDeltaChunk{minKey: chunkEntries[0].key, entries: chunkEntries, backing: b})
			}
			sliceCharge += groupCharge
		}
	}
	last := outChunks[len(outChunks)-1].entries
	outL1.chunks = outChunks
	outL1.count = plan.outCount
	outL1.maxKey = last[len(last)-1].key
	outL1.setSharedPrefix(cowSharedPrefixU16(outChunks[0].minKey, outL1.maxKey))
	outL1.refs.Store(1)
	return outL1, brandNew, logicalDelta, headerCharge + sliceCharge
}

// --- Zero-alloc 3-way ScanOwned merge (precedence L0 > L1 > tree) ---

func cowDeltaScanMerged(tree *btree.Map[string, cowValue], l0 []cowDeltaEntry, l1 *cowDeltaL1, iter func(COWRecord) bool) {
	di := 0
	ci, ei := 0, 0
	l1Valid := l1 != nil && len(l1.chunks) > 0
	stopped := false

	emitBufferBefore := func(limit string, hasLimit bool) (matchedLimit bool) {
		for {
			l0Ok := di < len(l0)
			if !l0Ok && !l1Valid {
				return false
			}
			var next cowDeltaEntry
			useL0, useL1 := false, false
			if l0Ok && l1Valid {
				e0 := l0[di]
				e1 := l1.chunks[ci].entries[ei]
				if e0.key < e1.key {
					next, useL0 = e0, true
				} else if e0.key > e1.key {
					next, useL1 = e1, true
				} else {
					next, useL0, useL1 = e0, true, true
				}
			} else if l0Ok {
				next, useL0 = l0[di], true
			} else {
				next, useL1 = l1.chunks[ci].entries[ei], true
			}
			if hasLimit && next.key > limit {
				return false
			}
			if !iter(next.value.record(next.key)) {
				stopped = true
				return false
			}
			if useL0 {
				di++
			}
			if useL1 {
				ci, ei, l1Valid = l1.nextPos(ci, ei)
			}
			if hasLimit && next.key == limit {
				return true
			}
		}
	}

	tree.Scan(func(key string, value cowValue) bool {
		shadowed := emitBufferBefore(key, true)
		if stopped {
			return false
		}
		if shadowed {
			return true
		}
		if !iter(value.record(key)) {
			stopped = true
			return false
		}
		return true
	})
	if stopped {
		return
	}
	emitBufferBefore("", false)
}

// --- Compact (< 256B) zero-alloc work-charged resumable (L0, L1) traversal ---

const (
	deltaPhaseDone             uint8 = 0
	deltaPhaseSearchL0         uint8 = 1
	deltaPhaseSearchL1C        uint8 = 2
	deltaPhaseSearchL1E        uint8 = 3
	deltaPhaseSearchBulk       uint8 = 4
	deltaPhaseSkipEq           uint8 = 5
	deltaPhaseCompareBulk      uint8 = 6
	deltaPhaseCompare          uint8 = 7
	deltaPhaseCompareBulkFinal uint8 = 8

	deltaWinL0   uint8 = 1 << 0
	deltaWinL1   uint8 = 1 << 1
	deltaWinBulk uint8 = 1 << 2
)

// cowDeltaTraversal is a compact, zero-allocation, byte-by-byte work-charged
// resumable cursor over the (L0, L1, optional bulk) front buffer (precedence
// L0 > L1 > bulk). It keeps sizeof(cowDeltaTraversal) < 256B so tight work
// budgets succeed.
type cowDeltaTraversal struct {
	l0         []cowDeltaEntry
	l1         *cowDeltaL1
	bulk       *cowBulkTraversal
	l0Idx      int
	l1Chunk    int
	l1Entry    int
	lo, hi     int
	mid        int
	cmpOffset  int
	key        string
	op         btree.Operation
	phase      uint8
	direction  int8
	winSources uint8
	l0Ready    bool
	l1Ready    bool
	ready      bool
	started    bool
	atstart    bool
	atend      bool
	pending    bool
	cmpActive  bool
	skipEqL0   bool
	skipEqL1   bool
	seekL0     bool
	seekL1     bool
	subOp      btree.Operation
}

func (d *cowDeltaTraversal) currentEntry() (cowDeltaEntry, bool) {
	if !d.ready {
		return cowDeltaEntry{}, false
	}
	if d.winSources&deltaWinL0 != 0 {
		return d.l0[d.l0Idx], true
	}
	if d.winSources&deltaWinL1 != 0 {
		return d.l1.chunks[d.l1Chunk].entries[d.l1Entry], true
	}
	if d.winSources&deltaWinBulk != 0 && d.bulk != nil && d.bulk.winRun >= 0 {
		return d.bulk.currentEntry(), true
	}
	return cowDeltaEntry{}, false
}

func (d *cowDeltaTraversal) Begin(op btree.Operation, key string, work *COWTraversalWork) error {
	if d.pending && op != btree.Close {
		return btree.ErrPending
	}
	if !work.Reserve(1, uint64(unsafe.Sizeof(*d))) {
		return btree.ErrWork
	}
	d.op = op
	d.key = key
	d.pending = true
	d.cmpActive = false
	d.cmpOffset = 0
	d.skipEqL0 = false
	d.skipEqL1 = false
	d.seekL0 = false
	d.seekL1 = false
	if d.bulk != nil {
		d.bulk.seekMask = 0
		d.bulk.skipMask = 0
	}
	switch op {
	case btree.Close:
		d.ready = false
		d.phase = deltaPhaseDone
	case btree.First, btree.Last, btree.Next, btree.Prev:
		d.phase = deltaPhaseDone
	case btree.SeekGE, btree.SeekLE:
		d.ready = false
		d.subOp = op
		d.seekL0 = len(d.l0) > 0
		d.seekL1 = d.l1 != nil && len(d.l1.chunks) > 0
		d.l0Ready = false
		d.l1Ready = false
		if d.bulk != nil {
			d.bulk.seekMask = d.bulk.allMask()
			d.bulk.validMask = 0
			d.bulk.winRun = -1
			d.bulk.winMask = 0
		}
		d.initNextSearchPhase()
	default:
		d.pending = false
		d.key = ""
		return btree.ErrOperation
	}
	return nil
}

func (d *cowDeltaTraversal) initComparePhase() {
	d.cmpOffset = 0
	if d.bulk != nil {
		if d.bulk.validMask == 0 {
			d.bulk.winRun = -1
			d.bulk.winMask = 0
		} else {
			r0 := bits.TrailingZeros32(d.bulk.validMask)
			bit0 := uint32(1) << uint(r0)
			d.bulk.cmpWinRun = int8(r0)
			d.bulk.cmpWinMask = bit0
			d.bulk.cmpMask = d.bulk.validMask &^ bit0
			if d.bulk.cmpMask == 0 {
				d.bulk.winRun = int8(r0)
				d.bulk.winMask = bit0
			} else {
				d.phase = deltaPhaseCompareBulk
				return
			}
		}
	}
	d.phase = deltaPhaseCompare
}

func (d *cowDeltaTraversal) initNextSearchPhase() {
	if d.seekL0 {
		d.seekL0 = false
		d.lo = 0
		d.hi = len(d.l0)
		d.cmpActive = false
		d.cmpOffset = 0
		d.phase = deltaPhaseSearchL0
		return
	}
	if d.seekL1 {
		d.seekL1 = false
		d.lo = 0
		d.hi = len(d.l1.chunks)
		d.cmpActive = false
		d.cmpOffset = 0
		d.phase = deltaPhaseSearchL1C
		return
	}
	if d.bulk != nil && d.bulk.seekMask != 0 {
		r := bits.TrailingZeros32(d.bulk.seekMask)
		d.bulk.seekMask &^= uint32(1) << uint(r)
		d.bulk.curRun = int8(r)
		d.lo = 0
		d.hi = len(d.bulk.runs.runs[r].entries)
		d.cmpActive = false
		d.cmpOffset = 0
		d.phase = deltaPhaseSearchBulk
		return
	}
	if d.skipEqL0 || d.skipEqL1 || (d.bulk != nil && d.bulk.skipMask != 0) {
		d.cmpOffset = 0
		d.phase = deltaPhaseSkipEq
		return
	}
	d.initComparePhase()
}

func (d *cowDeltaTraversal) stepCompareBytes(a, b string, work *COWTraversalWork) (cmp int, done bool) {
	for d.cmpOffset < len(a) && d.cmpOffset < len(b) {
		if !work.Reserve(0, 2) {
			return 0, false
		}
		x, y := a[d.cmpOffset], b[d.cmpOffset]
		d.cmpOffset++
		if x < y {
			return -1, true
		}
		if x > y {
			return 1, true
		}
	}
	if len(a) < len(b) {
		return -1, true
	}
	if len(a) > len(b) {
		return 1, true
	}
	return 0, true
}

func (d *cowDeltaTraversal) positionFirst() {
	d.started = true
	d.atstart = false
	d.direction = 1
	if len(d.l0) > 0 {
		d.l0Idx = 0
		d.l0Ready = true
	} else {
		d.l0Idx = 0
		d.l0Ready = false
	}
	if d.l1 != nil && len(d.l1.chunks) > 0 {
		d.l1Chunk = 0
		d.l1Entry = 0
		d.l1Ready = true
	} else {
		d.l1Chunk = 0
		d.l1Entry = 0
		d.l1Ready = false
	}
	if d.bulk != nil {
		d.bulk.positionFirst()
	}
}

func (d *cowDeltaTraversal) positionLast() {
	d.started = true
	d.atend = false
	d.direction = -1
	if len(d.l0) > 0 {
		d.l0Idx = len(d.l0) - 1
		d.l0Ready = true
	} else {
		d.l0Idx = -1
		d.l0Ready = false
	}
	if d.l1 != nil && len(d.l1.chunks) > 0 {
		last := len(d.l1.chunks) - 1
		d.l1Chunk = last
		d.l1Entry = len(d.l1.chunks[last].entries) - 1
		d.l1Ready = true
	} else {
		d.l1Chunk = -1
		d.l1Entry = -1
		d.l1Ready = false
	}
	if d.bulk != nil {
		d.bulk.positionLast()
	}
}

func (d *cowDeltaTraversal) stepL0Forward() {
	if d.l0Ready && d.l0Idx+1 < len(d.l0) {
		d.l0Idx++
	} else {
		d.l0Idx = len(d.l0)
		d.l0Ready = false
	}
}

func (d *cowDeltaTraversal) stepL0Backward() {
	if d.l0Ready && d.l0Idx > 0 {
		d.l0Idx--
	} else {
		d.l0Idx = -1
		d.l0Ready = false
	}
}

func (d *cowDeltaTraversal) stepL1Forward() {
	if d.l1Ready {
		d.l1Chunk, d.l1Entry, d.l1Ready = d.l1.nextPos(d.l1Chunk, d.l1Entry)
	}
}

func (d *cowDeltaTraversal) stepL1Backward() {
	if d.l1Ready {
		d.l1Chunk, d.l1Entry, d.l1Ready = d.l1.prevPos(d.l1Chunk, d.l1Entry)
	}
}

func (d *cowDeltaTraversal) Step(work *COWTraversalWork) (bool, error) {
	if !d.pending {
		return true, nil
	}
	if d.op == btree.Close {
		if !work.Reserve(1, uint64(unsafe.Sizeof(*d))) {
			return false, nil
		}
		*d = cowDeltaTraversal{}
		return true, nil
	}

	// Kick off non-seek movement ops on first Step entry.
	if d.phase == deltaPhaseDone {
		if !work.Reserve(1, uint64(unsafe.Sizeof(cowDeltaEntry{}))) {
			return false, nil
		}
		switch d.op {
		case btree.First:
			d.positionFirst()
			d.initComparePhase()
		case btree.Last:
			d.positionLast()
			d.initComparePhase()
		case btree.Next:
			if !d.ready {
				if !d.started || d.atstart {
					d.positionFirst()
					d.initComparePhase()
				} else {
					d.pending, d.key = false, ""
					return true, nil
				}
			} else if d.direction >= 0 {
				if d.winSources&deltaWinL0 != 0 {
					d.stepL0Forward()
				}
				if d.winSources&deltaWinL1 != 0 {
					d.stepL1Forward()
				}
				if d.winSources&deltaWinBulk != 0 && d.bulk != nil {
					d.bulk.stepWinForward()
				}
				d.direction = 1
				d.initComparePhase()
			} else {
				// Direction reversal: Prev/Last/SeekLE -> Next.
				cur, _ := d.currentEntry()
				d.direction = 1
				d.key = cur.key
				d.subOp = btree.SeekGE
				if d.winSources&deltaWinL0 != 0 {
					d.stepL0Forward()
				} else if len(d.l0) > 0 {
					d.seekL0 = true
					d.skipEqL0 = true
				}
				if d.winSources&deltaWinL1 != 0 {
					d.stepL1Forward()
				} else if d.l1 != nil && len(d.l1.chunks) > 0 {
					d.seekL1 = true
					d.skipEqL1 = true
				}
				if d.bulk != nil {
					var stepped uint32
					if d.winSources&deltaWinBulk != 0 {
						stepped = d.bulk.winMask
						d.bulk.stepWinForward()
					}
					other := d.bulk.allMask() &^ stepped
					d.bulk.seekMask = other
					d.bulk.skipMask = other
					d.bulk.validMask &^= other
				}
				d.initNextSearchPhase()
			}
		case btree.Prev:
			if !d.ready {
				if d.atend {
					d.positionLast()
					d.initComparePhase()
				} else {
					d.pending, d.key = false, ""
					return true, nil
				}
			} else if d.direction <= 0 {
				if d.winSources&deltaWinL0 != 0 {
					d.stepL0Backward()
				}
				if d.winSources&deltaWinL1 != 0 {
					d.stepL1Backward()
				}
				if d.winSources&deltaWinBulk != 0 && d.bulk != nil {
					d.bulk.stepWinBackward()
				}
				d.direction = -1
				d.initComparePhase()
			} else {
				// Direction reversal: Next/First/SeekGE -> Prev.
				cur, _ := d.currentEntry()
				d.direction = -1
				d.key = cur.key
				d.subOp = btree.SeekLE
				if d.winSources&deltaWinL0 != 0 {
					d.stepL0Backward()
				} else if len(d.l0) > 0 {
					d.seekL0 = true
					d.skipEqL0 = true
				}
				if d.winSources&deltaWinL1 != 0 {
					d.stepL1Backward()
				} else if d.l1 != nil && len(d.l1.chunks) > 0 {
					d.seekL1 = true
					d.skipEqL1 = true
				}
				if d.bulk != nil {
					var stepped uint32
					if d.winSources&deltaWinBulk != 0 {
						stepped = d.bulk.winMask
						d.bulk.stepWinBackward()
					}
					other := d.bulk.allMask() &^ stepped
					d.bulk.seekMask = other
					d.bulk.skipMask = other
					d.bulk.validMask &^= other
				}
				d.initNextSearchPhase()
			}
		default:
			d.pending, d.key = false, ""
			return false, btree.ErrOperation
		}
	}

	for {
		switch d.phase {
		case deltaPhaseSearchL0:
			for d.lo < d.hi {
				if !d.cmpActive {
					if !work.Reserve(1, uint64(unsafe.Sizeof(cowDeltaEntry{}))) {
						return false, nil
					}
					d.mid = d.lo + (d.hi-d.lo)/2
					d.cmpOffset = 0
					d.cmpActive = true
				}
				cmp, done := d.stepCompareBytes(d.l0[d.mid].key, d.key, work)
				if !done {
					return false, nil
				}
				d.cmpActive = false
				if d.subOp == btree.SeekGE {
					if cmp < 0 {
						d.lo = d.mid + 1
					} else {
						d.hi = d.mid
					}
				} else {
					if cmp <= 0 {
						d.lo = d.mid + 1
					} else {
						d.hi = d.mid
					}
				}
			}
			if d.subOp == btree.SeekGE {
				d.l0Idx = d.lo
				d.l0Ready = d.l0Idx < len(d.l0)
			} else {
				d.l0Idx = d.lo - 1
				d.l0Ready = d.l0Idx >= 0 && d.l0Idx < len(d.l0)
			}
			d.initNextSearchPhase()

		case deltaPhaseSearchL1C:
			// Find rightmost chunk with minKey <= d.key.
			for d.lo < d.hi {
				if !d.cmpActive {
					if !work.Reserve(1, uint64(unsafe.Sizeof(cowDeltaChunk{}))) {
						return false, nil
					}
					d.mid = d.lo + (d.hi-d.lo)/2
					d.cmpOffset = 0
					d.cmpActive = true
				}
				cmp, done := d.stepCompareBytes(d.l1.chunks[d.mid].minKey, d.key, work)
				if !done {
					return false, nil
				}
				d.cmpActive = false
				if cmp <= 0 {
					d.lo = d.mid + 1
				} else {
					d.hi = d.mid
				}
			}
			ci := d.lo - 1
			if ci < 0 {
				if d.subOp == btree.SeekGE {
					d.l1Chunk = 0
					d.l1Entry = 0
					d.l1Ready = true
				} else {
					d.l1Chunk = -1
					d.l1Entry = -1
					d.l1Ready = false
				}
				d.initNextSearchPhase()
			} else {
				d.l1Chunk = ci
				d.lo = 0
				d.hi = len(d.l1.chunks[ci].entries)
				d.cmpActive = false
				d.cmpOffset = 0
				d.phase = deltaPhaseSearchL1E
			}

		case deltaPhaseSearchL1E:
			entries := d.l1.chunks[d.l1Chunk].entries
			for d.lo < d.hi {
				if !d.cmpActive {
					if !work.Reserve(1, uint64(unsafe.Sizeof(cowDeltaEntry{}))) {
						return false, nil
					}
					d.mid = d.lo + (d.hi-d.lo)/2
					d.cmpOffset = 0
					d.cmpActive = true
				}
				cmp, done := d.stepCompareBytes(entries[d.mid].key, d.key, work)
				if !done {
					return false, nil
				}
				d.cmpActive = false
				if d.subOp == btree.SeekGE {
					if cmp < 0 {
						d.lo = d.mid + 1
					} else {
						d.hi = d.mid
					}
				} else {
					if cmp <= 0 {
						d.lo = d.mid + 1
					} else {
						d.hi = d.mid
					}
				}
			}
			if d.subOp == btree.SeekGE {
				if d.lo < len(entries) {
					d.l1Entry = d.lo
					d.l1Ready = true
				} else if d.l1Chunk+1 < len(d.l1.chunks) {
					d.l1Chunk++
					d.l1Entry = 0
					d.l1Ready = true
				} else {
					d.l1Chunk = len(d.l1.chunks)
					d.l1Entry = 0
					d.l1Ready = false
				}
			} else {
				ei := d.lo - 1
				if ei >= 0 {
					d.l1Entry = ei
					d.l1Ready = true
				} else if d.l1Chunk > 0 {
					d.l1Chunk--
					d.l1Entry = len(d.l1.chunks[d.l1Chunk].entries) - 1
					d.l1Ready = true
				} else {
					d.l1Chunk = -1
					d.l1Entry = -1
					d.l1Ready = false
				}
			}
			d.initNextSearchPhase()

		case deltaPhaseSearchBulk:
			r := int(d.bulk.curRun)
			entries := d.bulk.runs.runs[r].entries
			for d.lo < d.hi {
				if !d.cmpActive {
					if !work.Reserve(1, uint64(unsafe.Sizeof(cowDeltaEntry{}))) {
						return false, nil
					}
					d.mid = d.lo + (d.hi-d.lo)/2
					d.cmpOffset = 0
					d.cmpActive = true
				}
				cmp, done := d.stepCompareBytes(entries[d.mid].key, d.key, work)
				if !done {
					return false, nil
				}
				d.cmpActive = false
				if d.subOp == btree.SeekGE {
					if cmp < 0 {
						d.lo = d.mid + 1
					} else {
						d.hi = d.mid
					}
				} else {
					if cmp <= 0 {
						d.lo = d.mid + 1
					} else {
						d.hi = d.mid
					}
				}
			}
			bit := uint32(1) << uint(r)
			if d.subOp == btree.SeekGE {
				d.bulk.idx[r] = d.lo
				if d.lo < len(entries) {
					d.bulk.validMask |= bit
				} else {
					d.bulk.validMask &^= bit
				}
			} else {
				idx := d.lo - 1
				d.bulk.idx[r] = idx
				if idx >= 0 && idx < len(entries) {
					d.bulk.validMask |= bit
				} else {
					d.bulk.validMask &^= bit
				}
			}
			d.initNextSearchPhase()

		case deltaPhaseSkipEq:
			if d.skipEqL0 {
				if d.l0Ready {
					cmp, done := d.stepCompareBytes(d.l0[d.l0Idx].key, d.key, work)
					if !done {
						return false, nil
					}
					if cmp == 0 {
						if d.direction >= 0 {
							d.stepL0Forward()
						} else {
							d.stepL0Backward()
						}
					}
				}
				d.skipEqL0 = false
				d.cmpOffset = 0
			}
			if d.skipEqL1 {
				if d.l1Ready {
					cmp, done := d.stepCompareBytes(d.l1.chunks[d.l1Chunk].entries[d.l1Entry].key, d.key, work)
					if !done {
						return false, nil
					}
					if cmp == 0 {
						if d.direction >= 0 {
							d.stepL1Forward()
						} else {
							d.stepL1Backward()
						}
					}
				}
				d.skipEqL1 = false
				d.cmpOffset = 0
			}
			if d.bulk != nil {
				for d.bulk.skipMask != 0 {
					r := bits.TrailingZeros32(d.bulk.skipMask)
					bit := uint32(1) << uint(r)
					if d.bulk.validMask&bit != 0 {
						cmp, done := d.stepCompareBytes(d.bulk.runs.runs[r].entries[d.bulk.idx[r]].key, d.key, work)
						if !done {
							return false, nil
						}
						if cmp == 0 {
							if d.direction >= 0 {
								d.bulk.stepRunForward(r)
							} else {
								d.bulk.stepRunBackward(r)
							}
						}
					}
					d.bulk.skipMask &^= bit
					d.cmpOffset = 0
				}
			}
			d.initComparePhase()

		case deltaPhaseCompareBulk:
			reverse := d.op == btree.Prev || d.op == btree.Last || d.op == btree.SeekLE
			for d.bulk.cmpMask != 0 {
				r := bits.TrailingZeros32(d.bulk.cmpMask)
				bit := uint32(1) << uint(r)
				wRun := int(d.bulk.cmpWinRun)
				cmp, done := d.stepCompareBytes(
					d.bulk.runs.runs[r].entries[d.bulk.idx[r]].key,
					d.bulk.runs.runs[wRun].entries[d.bulk.idx[wRun]].key,
					work,
				)
				if !done {
					return false, nil
				}
				if cmp == 0 {
					// r > wRun because TrailingZeros32 scans in ascending order; newer shadows older.
					d.bulk.cmpWinRun = int8(r)
					d.bulk.cmpWinMask |= bit
				} else if (!reverse && cmp < 0) || (reverse && cmp > 0) {
					d.bulk.cmpWinRun = int8(r)
					d.bulk.cmpWinMask = bit
				}
				d.bulk.cmpMask &^= bit
				d.cmpOffset = 0
			}
			d.bulk.winRun = d.bulk.cmpWinRun
			d.bulk.winMask = d.bulk.cmpWinMask
			d.cmpOffset = 0
			d.phase = deltaPhaseCompare

		case deltaPhaseCompare:
			reverse := d.op == btree.Prev || d.op == btree.Last || d.op == btree.SeekLE
			if reverse {
				d.direction = -1
			} else {
				d.direction = 1
			}
			d.winSources = 0
			if d.l0Ready && d.l1Ready {
				cmp, done := d.stepCompareBytes(d.l0[d.l0Idx].key, d.l1.chunks[d.l1Chunk].entries[d.l1Entry].key, work)
				if !done {
					return false, nil
				}
				if cmp == 0 {
					d.winSources = deltaWinL0 | deltaWinL1
				} else if (!reverse && cmp < 0) || (reverse && cmp > 0) {
					d.winSources = deltaWinL0
				} else {
					d.winSources = deltaWinL1
				}
			} else if d.l0Ready {
				d.winSources = deltaWinL0
			} else if d.l1Ready {
				d.winSources = deltaWinL1
			}
			if d.bulk != nil && d.bulk.winRun >= 0 {
				if d.winSources == 0 {
					d.winSources = deltaWinBulk
				} else {
					d.cmpOffset = 0
					d.phase = deltaPhaseCompareBulkFinal
					continue
				}
			}
			d.finishCompare(reverse)
			return true, nil

		case deltaPhaseCompareBulkFinal:
			reverse := d.op == btree.Prev || d.op == btree.Last || d.op == btree.SeekLE
			var topKey string
			if d.winSources&deltaWinL0 != 0 {
				topKey = d.l0[d.l0Idx].key
			} else {
				topKey = d.l1.chunks[d.l1Chunk].entries[d.l1Entry].key
			}
			bulkKey := d.bulk.currentEntry().key
			cmp, done := d.stepCompareBytes(topKey, bulkKey, work)
			if !done {
				return false, nil
			}
			if cmp == 0 {
				d.winSources |= deltaWinBulk
			} else if (!reverse && cmp > 0) || (reverse && cmp < 0) {
				d.winSources = deltaWinBulk
			}
			d.finishCompare(reverse)
			return true, nil
		}
	}
}

func (d *cowDeltaTraversal) finishCompare(reverse bool) {
	d.ready = d.winSources != 0
	d.started = true
	if d.ready {
		d.atstart = false
		d.atend = false
	} else if reverse {
		d.atstart = true
		d.atend = false
	} else {
		d.atstart = false
		d.atend = true
	}
	d.phase = deltaPhaseDone
	d.pending = false
	d.key = ""
}

func (d *cowDeltaTraversal) Ready() bool { return d.ready && !d.pending }

func (d *cowDeltaTraversal) Current() (COWRecord, bool) {
	if !d.Ready() {
		return COWRecord{}, false
	}
	if d.winSources&deltaWinBulk != 0 && d.bulk != nil && d.bulk.winRun >= 0 && d.winSources&(deltaWinL0|deltaWinL1) == 0 {
		return d.bulk.currentRecord(), true
	}
	e, ok := d.currentEntry()
	if !ok {
		return COWRecord{}, false
	}
	return e.value.record(e.key), true
}
