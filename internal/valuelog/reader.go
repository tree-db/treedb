package valuelog

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/bits"
	"os"
	"sync"
	"unsafe"

	"github.com/prince776/go-dst-kit/dst"
	"github.com/tree-db/compress/zstd"
	"treedb.dev/engine/page"
	"treedb.dev/internal/crc"
	"treedb.dev/internal/crypto"
	"treedb.dev/internal/limits"
	templ "treedb.dev/internal/template"
)

const (
	maxDecodeScratchKeep      = 256 << 10 // 256KiB (small scratch, bounded pool + per-file stash)
	maxLargeDecodeScratchKeep = 4 << 20   // 4MiB (bounded pool to cap RSS overhead)
	decodeScratchDefaultCap   = 8 << 10   // 8KiB default small scratch cap

	// zstdDecodeFastSlack is the trailing capacity slack (>= zstd's
	// compressedBlockOverAlloc = 32 B) needed so zstd.DecodeAll selects its
	// fast unrolled assembly path instead of the bounds-exact _safe_ fallback.
	zstdDecodeFastSlack = 32
)

func zstdDecodeDstCap(rawLen uint32) int {
	n := int(rawLen)
	if n > math.MaxInt-zstdDecodeFastSlack {
		return n
	}
	return n + zstdDecodeFastSlack
}

// decodeScratchCapForRawLen returns the pooled scratch capacity to request for
// a frame of rawLen bytes. It includes zstdDecodeFastSlack unless adding slack
// would push an otherwise pool-eligible <= 4 MiB frame past
// maxLargeDecodeScratchKeep (where it would bypass the large scratch pool).
func decodeScratchCapForRawLen(rawLen uint32) int {
	n := int(rawLen)
	need := zstdDecodeDstCap(rawLen)
	if n <= maxLargeDecodeScratchKeep && need > maxLargeDecodeScratchKeep {
		return maxLargeDecodeScratchKeep
	}
	return need
}

func frameUsesZSTD(frame FrameHeader) bool {
	if frame.Flags&FrameFlagCompressed == 0 {
		return false
	}
	if frame.DictID != 0 {
		return frame.Reserved == 0
	}
	if frame.Reserved == 0 {
		return true
	}
	codec := BlockCodec(frame.Reserved)
	return codec == BlockCodecZSTD || codec == BlockCodecZSTDByteSplit4
}

func decodeDstCapForFrame(frame FrameHeader, rawLen uint32) int {
	if frameUsesZSTD(frame) {
		return zstdDecodeDstCap(rawLen)
	}
	return int(rawLen)
}

func decodeScratchCapForFrame(frame FrameHeader, rawLen uint32) int {
	if frameUsesZSTD(frame) {
		return decodeScratchCapForRawLen(rawLen)
	}
	return int(rawLen)
}

const (
	smallDecodeScratchPoolMaxBytes = 16 << 20 // 16MiB shared across small classes (same ceiling as 64*256KiB)
	smallDecodeScratchPoolEntries  = 2048     // 64x concurrency headroom for 8KiB frames
	largeDecodeScratchPoolMaxBytes = 16 << 20 // 16MiB shared across large classes (same ceiling as 4*4MiB)
	largeDecodeScratchPoolEntries  = 32       // 8x concurrency headroom for 512KiB frames

	smallDecodeScratchClassCount = 6 // 8KiB+32B, 16KiB+32B, 32KiB+32B, 64KiB+32B, 128KiB, 256KiB
	largeDecodeScratchClassCount = 4 // 512KiB, 1MiB, 2MiB, 4MiB
)

const discardScratchSize = 32 << 10 // 32KiB

var smallDecodeScratchClassCaps = [smallDecodeScratchClassCount]int{
	(8 << 10) + zstdDecodeFastSlack,
	(16 << 10) + zstdDecodeFastSlack,
	(32 << 10) + zstdDecodeFastSlack,
	(64 << 10) + zstdDecodeFastSlack,
	128 << 10,
	256 << 10,
}

var largeDecodeScratchClassCaps = [largeDecodeScratchClassCount]int{
	512 << 10,
	1 << 20,
	2 << 20,
	4 << 20,
}

type smallDecodeScratchFreelist struct {
	mu         sync.Mutex
	buckets    [smallDecodeScratchClassCount][][]byte
	bytes      int
	entries    int
	classBytes [smallDecodeScratchClassCount]int
}

type largeDecodeScratchFreelist struct {
	mu         sync.Mutex
	buckets    [largeDecodeScratchClassCount][][]byte
	bytes      int
	entries    int
	classBytes [largeDecodeScratchClassCount]int
}

// smallDecodeScratchPool is size-classed and byte-budgeted because Celestia
// opens many value-log segments; an unbounded sync.Pool can retain large
// final-heap plateaus, while a rigid entry cap drops small buffers during
// concurrent bursts.
var smallDecodeScratchPool smallDecodeScratchFreelist

// largeDecodeScratchPool is a size-classed byte-budgeted freelist for larger
// decode scratch buffers. We avoid sync.Pool here to keep a hard cap on
// retained multi-MiB slices.
var largeDecodeScratchPool largeDecodeScratchFreelist

func smallDecodeScratchClassForGet(minCap int) (cls int, classCap int) {
	for i, c := range smallDecodeScratchClassCaps {
		if minCap <= c {
			return i, c
		}
	}
	return smallDecodeScratchClassCount - 1, smallDecodeScratchClassCaps[smallDecodeScratchClassCount-1]
}

func largeDecodeScratchClassForGet(minCap int) (cls int, classCap int) {
	if minCap <= largeDecodeScratchClassCaps[0] {
		return 0, largeDecodeScratchClassCaps[0]
	}
	cls = bits.Len(uint(minCap-1)) - 19
	if cls >= largeDecodeScratchClassCount {
		cls = largeDecodeScratchClassCount - 1
	}
	return cls, largeDecodeScratchClassCaps[cls]
}

func smallDecodeScratchClassForPut(capacity int) int {
	for i := smallDecodeScratchClassCount - 1; i >= 0; i-- {
		if capacity >= smallDecodeScratchClassCaps[i] {
			return i
		}
	}
	return -1
}

func largeDecodeScratchClassForPut(capacity int) int {
	if capacity < largeDecodeScratchClassCaps[0] {
		return -1
	}
	cls := bits.Len(uint(capacity)) - 20
	if cls >= largeDecodeScratchClassCount {
		cls = largeDecodeScratchClassCount - 1
	}
	return cls
}

func roundUpDecodeScratchCap(minCap int) int {
	if minCap <= 0 {
		return 0
	}
	if minCap <= maxDecodeScratchKeep {
		_, classCap := smallDecodeScratchClassForGet(minCap)
		return classCap
	}
	if minCap <= maxLargeDecodeScratchKeep {
		_, classCap := largeDecodeScratchClassForGet(minCap)
		return classCap
	}
	return minCap
}

var noDictDecoderPool sync.Pool
var headerScratchPool = sync.Pool{
	New: func() any { return &[HeaderSize]byte{} },
}

func getNoDictDecoder() (*zstd.Decoder, error) {
	if v := noDictDecoderPool.Get(); v != nil {
		if dec, ok := v.(*zstd.Decoder); ok && dec != nil {
			return dec, nil
		}
	}
	// Callers cap DecodeAll's destination at the record's checked raw length.
	// DecodeAllCapLimit rejects output growth beyond that admitted capacity.
	// A single block decoder bounds the workspace retained by this pooled
	// decoder. The window ceiling matches the pinned fork's default. The
	// decoded-memory ceiling is tighter than its 64 GiB default; the default
	// value-log record-size limit is 64 MiB.
	return zstd.NewReader(nil,
		zstd.WithDecodeAllCapLimit(true),
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(512<<20),
		zstd.WithDecoderMaxMemory(1<<30),
	)
}

func putNoDictDecoder(dec *zstd.Decoder) {
	if dec == nil {
		return
	}
	// DecodeAll doesn't require a reader, but Reset is the supported way to
	// prepare the decoder for reuse and drop any lingering state.
	_ = dec.Reset(nil)
	noDictDecoderPool.Put(dec)
}

func getHeaderScratch() *[HeaderSize]byte {
	if v := headerScratchPool.Get(); v != nil {
		if h, ok := v.(*[HeaderSize]byte); ok && h != nil {
			return h
		}
	}
	return &[HeaderSize]byte{}
}

func putHeaderScratch(header *[HeaderSize]byte) {
	if header == nil {
		return
	}
	headerScratchPool.Put(header)
}

func getDecodeScratch(minCap int) []byte {
	if minCap <= 0 {
		return nil
	}
	if minCap > maxDecodeScratchKeep {
		// Bounded large-slice freelist to reduce alloc churn on large grouped
		// frames. If empty, fall back to allocating; we intentionally don't block.
		if minCap <= maxLargeDecodeScratchKeep {
			if HotPathStatsCompiledIn {
				decodeScratchLargePoolGetsTotal.Add(1)
			}
			cls, classCap := largeDecodeScratchClassForGet(minCap)
			// Exact-class lookup only: falling back to a larger class can pin
			// a 4 MiB slice for a 257 KiB grouped frame inside groupedFrameCache.
			var buf []byte
			largeDecodeScratchPool.mu.Lock()
			bucket := largeDecodeScratchPool.buckets[cls]
			if n := len(bucket); n > 0 {
				buf = bucket[n-1]
				bucket[n-1] = nil
				largeDecodeScratchPool.buckets[cls] = bucket[:n-1]
				largeDecodeScratchPool.classBytes[cls] -= cap(buf)
				largeDecodeScratchPool.bytes -= cap(buf)
				largeDecodeScratchPool.entries--
				if HotPathStatsCompiledIn {
					noteDecodeScratchLargePoolTake(cap(buf))
				}
			}
			largeDecodeScratchPool.mu.Unlock()
			if buf != nil {
				if cap(buf) < minCap {
					if HotPathStatsCompiledIn {
						decodeScratchLargePoolTooSmallTotal.Add(1)
						decodeScratchLargePoolMissesTotal.Add(1)
						decodeScratchLargeAllocCallsTotal.Add(1)
						decodeScratchLargeAllocatedBytesTotal.Add(uint64(classCap))
					}
					buf = make([]byte, 0, classCap)
				} else if HotPathStatsCompiledIn {
					decodeScratchLargePoolHitsTotal.Add(1)
				}
				return buf[:0]
			}
			if HotPathStatsCompiledIn {
				decodeScratchLargePoolMissesTotal.Add(1)
				decodeScratchLargeAllocCallsTotal.Add(1)
				decodeScratchLargeAllocatedBytesTotal.Add(uint64(classCap))
			}
			return make([]byte, 0, classCap)
		}
		if HotPathStatsCompiledIn {
			decodeScratchOversizeAllocCallsTotal.Add(1)
			decodeScratchOversizeAllocatedBytesTotal.Add(uint64(minCap))
		}
		return make([]byte, 0, minCap)
	}
	if HotPathStatsCompiledIn {
		decodeScratchSmallPoolGetsTotal.Add(1)
	}
	cls, classCap := smallDecodeScratchClassForGet(minCap)
	// Exact-class lookup only to avoid pinning oversized slices for tiny frames.
	var buf []byte
	smallDecodeScratchPool.mu.Lock()
	bucket := smallDecodeScratchPool.buckets[cls]
	if n := len(bucket); n > 0 {
		buf = bucket[n-1]
		bucket[n-1] = nil
		smallDecodeScratchPool.buckets[cls] = bucket[:n-1]
		smallDecodeScratchPool.classBytes[cls] -= cap(buf)
		smallDecodeScratchPool.bytes -= cap(buf)
		smallDecodeScratchPool.entries--
		if HotPathStatsCompiledIn {
			noteDecodeScratchSmallPoolTake(cap(buf))
		}
	}
	smallDecodeScratchPool.mu.Unlock()
	if buf != nil {
		if cap(buf) < minCap {
			if HotPathStatsCompiledIn {
				decodeScratchSmallPoolTooSmallTotal.Add(1)
				decodeScratchSmallPoolMissesTotal.Add(1)
				decodeScratchSmallAllocCallsTotal.Add(1)
				decodeScratchSmallAllocatedBytesTotal.Add(uint64(classCap))
			}
			buf = make([]byte, 0, classCap)
		} else if HotPathStatsCompiledIn {
			decodeScratchSmallPoolHitsTotal.Add(1)
		}
		return buf[:0]
	}
	if HotPathStatsCompiledIn {
		decodeScratchSmallPoolMissesTotal.Add(1)
		decodeScratchSmallAllocCallsTotal.Add(1)
		decodeScratchSmallAllocatedBytesTotal.Add(uint64(classCap))
	}
	return make([]byte, 0, classCap)
}

const (
	smallDecodeScratchByteFairShare  = smallDecodeScratchPoolMaxBytes / smallDecodeScratchClassCount
	smallDecodeScratchEntryFairShare = smallDecodeScratchPoolEntries / smallDecodeScratchClassCount
	largeDecodeScratchByteFairShare  = largeDecodeScratchPoolMaxBytes / largeDecodeScratchClassCount
	largeDecodeScratchEntryFairShare = largeDecodeScratchPoolEntries / largeDecodeScratchClassCount
)

func evictSmallDecodeScratchLocked(cls, c int, buf []byte) bool {
	var simCount [smallDecodeScratchClassCount]int
	var simBytes [smallDecodeScratchClassCount]int
	for i := range smallDecodeScratchPool.buckets {
		simCount[i] = len(smallDecodeScratchPool.buckets[i])
		simBytes[i] = smallDecodeScratchPool.classBytes[i]
	}
	simEntries := smallDecodeScratchPool.entries
	simTotalBytes := smallDecodeScratchPool.bytes

	if simEntries >= smallDecodeScratchPoolEntries {
		if simCount[cls] >= smallDecodeScratchEntryFairShare {
			return false
		}
		for simEntries >= smallDecodeScratchPoolEntries {
			donor := -1
			bestCount := smallDecodeScratchEntryFairShare
			bestBytes := -1
			for other := range smallDecodeScratchPool.buckets {
				if other == cls || simCount[other] <= smallDecodeScratchEntryFairShare {
					continue
				}
				if simCount[other] > bestCount ||
					(simCount[other] == bestCount && simBytes[other] > bestBytes) {
					donor = other
					bestCount = simCount[other]
					bestBytes = simBytes[other]
				}
			}
			if donor < 0 {
				return false
			}
			idx := simCount[donor] - 1
			evCap := cap(smallDecodeScratchPool.buckets[donor][idx])
			simCount[donor] = idx
			simBytes[donor] -= evCap
			simEntries--
			simTotalBytes -= evCap
		}
	}

	if c > smallDecodeScratchPoolMaxBytes-simTotalBytes {
		if smallDecodeScratchPool.classBytes[cls] >= smallDecodeScratchByteFairShare {
			return false
		}
		for c > smallDecodeScratchPoolMaxBytes-simTotalBytes {
			donor := -1
			bestBytes := smallDecodeScratchByteFairShare
			for other := range smallDecodeScratchPool.buckets {
				if other == cls || simCount[other] == 0 || simBytes[other] <= smallDecodeScratchByteFairShare {
					continue
				}
				if simBytes[other] > bestBytes {
					donor = other
					bestBytes = simBytes[other]
				}
			}
			if donor < 0 {
				return false
			}
			idx := simCount[donor] - 1
			evCap := cap(smallDecodeScratchPool.buckets[donor][idx])
			simCount[donor] = idx
			simBytes[donor] -= evCap
			simEntries--
			simTotalBytes -= evCap
		}
	}

	for other := range smallDecodeScratchPool.buckets {
		if other == cls {
			continue
		}
		otherBucket := smallDecodeScratchPool.buckets[other]
		targetLen := simCount[other]
		for n := len(otherBucket); n > targetLen; n-- {
			evCap := cap(otherBucket[n-1])
			otherBucket[n-1] = nil
			smallDecodeScratchPool.classBytes[other] -= evCap
			smallDecodeScratchPool.bytes -= evCap
			smallDecodeScratchPool.entries--
			if HotPathStatsCompiledIn {
				noteDecodeScratchSmallPoolTake(evCap)
				decodeScratchSmallPoolDropsTotal.Add(1)
				decodeScratchSmallPoolDroppedBytesTotal.Add(uint64(evCap))
			}
		}
		smallDecodeScratchPool.buckets[other] = otherBucket[:targetLen]
	}
	smallDecodeScratchPool.buckets[cls] = append(smallDecodeScratchPool.buckets[cls], buf)
	smallDecodeScratchPool.classBytes[cls] += c
	smallDecodeScratchPool.bytes += c
	smallDecodeScratchPool.entries++
	if HotPathStatsCompiledIn {
		noteDecodeScratchSmallPoolPut(c)
	}
	return true
}

func evictLargeDecodeScratchLocked(cls, c int, buf []byte) bool {
	var simCount [largeDecodeScratchClassCount]int
	var simBytes [largeDecodeScratchClassCount]int
	for i := range largeDecodeScratchPool.buckets {
		simCount[i] = len(largeDecodeScratchPool.buckets[i])
		simBytes[i] = largeDecodeScratchPool.classBytes[i]
	}
	simEntries := largeDecodeScratchPool.entries
	simTotalBytes := largeDecodeScratchPool.bytes

	if simEntries >= largeDecodeScratchPoolEntries {
		if simCount[cls] >= largeDecodeScratchEntryFairShare {
			return false
		}
		for simEntries >= largeDecodeScratchPoolEntries {
			donor := -1
			bestCount := largeDecodeScratchEntryFairShare
			bestBytes := -1
			for other := range largeDecodeScratchPool.buckets {
				if other == cls || simCount[other] <= largeDecodeScratchEntryFairShare {
					continue
				}
				if simCount[other] > bestCount ||
					(simCount[other] == bestCount && simBytes[other] > bestBytes) {
					donor = other
					bestCount = simCount[other]
					bestBytes = simBytes[other]
				}
			}
			if donor < 0 {
				return false
			}
			idx := simCount[donor] - 1
			evCap := cap(largeDecodeScratchPool.buckets[donor][idx])
			simCount[donor] = idx
			simBytes[donor] -= evCap
			simEntries--
			simTotalBytes -= evCap
		}
	}

	if c > largeDecodeScratchPoolMaxBytes-simTotalBytes {
		if largeDecodeScratchPool.classBytes[cls] >= largeDecodeScratchByteFairShare {
			return false
		}
		for c > largeDecodeScratchPoolMaxBytes-simTotalBytes {
			donor := -1
			bestBytes := largeDecodeScratchByteFairShare
			for other := range largeDecodeScratchPool.buckets {
				if other == cls || simCount[other] == 0 || simBytes[other] <= largeDecodeScratchByteFairShare {
					continue
				}
				if simBytes[other] > bestBytes {
					donor = other
					bestBytes = simBytes[other]
				}
			}
			if donor < 0 {
				return false
			}
			idx := simCount[donor] - 1
			evCap := cap(largeDecodeScratchPool.buckets[donor][idx])
			simCount[donor] = idx
			simBytes[donor] -= evCap
			simEntries--
			simTotalBytes -= evCap
		}
	}

	for other := range largeDecodeScratchPool.buckets {
		if other == cls {
			continue
		}
		otherBucket := largeDecodeScratchPool.buckets[other]
		targetLen := simCount[other]
		for n := len(otherBucket); n > targetLen; n-- {
			evCap := cap(otherBucket[n-1])
			otherBucket[n-1] = nil
			largeDecodeScratchPool.classBytes[other] -= evCap
			largeDecodeScratchPool.bytes -= evCap
			largeDecodeScratchPool.entries--
			if HotPathStatsCompiledIn {
				noteDecodeScratchLargePoolTake(evCap)
				decodeScratchLargePoolDropsTotal.Add(1)
				decodeScratchLargePoolDroppedBytesTotal.Add(uint64(evCap))
			}
		}
		largeDecodeScratchPool.buckets[other] = otherBucket[:targetLen]
	}
	largeDecodeScratchPool.buckets[cls] = append(largeDecodeScratchPool.buckets[cls], buf)
	largeDecodeScratchPool.classBytes[cls] += c
	largeDecodeScratchPool.bytes += c
	largeDecodeScratchPool.entries++
	if HotPathStatsCompiledIn {
		noteDecodeScratchLargePoolPut(c)
	}
	return true
}

func putDecodeScratch(buf []byte) {
	putDecodeScratchWithMode(buf, false)
}

func tryPutDecodeScratch(buf []byte) {
	putDecodeScratchWithMode(buf, true)
}

func putDecodeScratchWithMode(buf []byte, nonBlocking bool) {
	if buf == nil {
		return
	}
	c := cap(buf)
	if c == 0 {
		return
	}
	buf = buf[:0]
	if c <= maxDecodeScratchKeep {
		if HotPathStatsCompiledIn {
			decodeScratchSmallPoolPutsTotal.Add(1)
		}
		cls := smallDecodeScratchClassForPut(c)
		if cls < 0 {
			if HotPathStatsCompiledIn {
				decodeScratchSmallPoolDropsTotal.Add(1)
				decodeScratchSmallPoolDroppedBytesTotal.Add(uint64(c))
			}
			return
		}
		if nonBlocking {
			if !smallDecodeScratchPool.mu.TryLock() {
				if HotPathStatsCompiledIn {
					decodeScratchSmallPoolDropsTotal.Add(1)
					decodeScratchSmallPoolDroppedBytesTotal.Add(uint64(c))
				}
				return
			}
		} else {
			smallDecodeScratchPool.mu.Lock()
		}
		stored := false
		if smallDecodeScratchPool.entries < smallDecodeScratchPoolEntries &&
			c <= smallDecodeScratchPoolMaxBytes-smallDecodeScratchPool.bytes {
			smallDecodeScratchPool.buckets[cls] = append(smallDecodeScratchPool.buckets[cls], buf)
			smallDecodeScratchPool.classBytes[cls] += c
			smallDecodeScratchPool.bytes += c
			smallDecodeScratchPool.entries++
			stored = true
			if HotPathStatsCompiledIn {
				noteDecodeScratchSmallPoolPut(c)
			}
		} else {
			stored = evictSmallDecodeScratchLocked(cls, c, buf)
		}
		smallDecodeScratchPool.mu.Unlock()
		if !stored && HotPathStatsCompiledIn {
			decodeScratchSmallPoolDropsTotal.Add(1)
			decodeScratchSmallPoolDroppedBytesTotal.Add(uint64(c))
		}
		return
	}
	if c <= maxLargeDecodeScratchKeep {
		if HotPathStatsCompiledIn {
			decodeScratchLargePoolPutsTotal.Add(1)
		}
		cls := largeDecodeScratchClassForPut(c)
		if cls < 0 {
			if HotPathStatsCompiledIn {
				decodeScratchLargePoolDropsTotal.Add(1)
				decodeScratchLargePoolDroppedBytesTotal.Add(uint64(c))
			}
			return
		}
		if nonBlocking {
			if !largeDecodeScratchPool.mu.TryLock() {
				if HotPathStatsCompiledIn {
					decodeScratchLargePoolDropsTotal.Add(1)
					decodeScratchLargePoolDroppedBytesTotal.Add(uint64(c))
				}
				return
			}
		} else {
			largeDecodeScratchPool.mu.Lock()
		}
		stored := false
		if largeDecodeScratchPool.entries < largeDecodeScratchPoolEntries &&
			c <= largeDecodeScratchPoolMaxBytes-largeDecodeScratchPool.bytes {
			largeDecodeScratchPool.buckets[cls] = append(largeDecodeScratchPool.buckets[cls], buf)
			largeDecodeScratchPool.classBytes[cls] += c
			largeDecodeScratchPool.bytes += c
			largeDecodeScratchPool.entries++
			stored = true
			if HotPathStatsCompiledIn {
				noteDecodeScratchLargePoolPut(c)
			}
		} else {
			stored = evictLargeDecodeScratchLocked(cls, c, buf)
		}
		largeDecodeScratchPool.mu.Unlock()
		if !stored && HotPathStatsCompiledIn {
			decodeScratchLargePoolDropsTotal.Add(1)
			decodeScratchLargePoolDroppedBytesTotal.Add(uint64(c))
		}
		return
	}
	if HotPathStatsCompiledIn {
		decodeScratchOversizeDropsTotal.Add(1)
		decodeScratchOversizeDroppedBytesTotal.Add(uint64(c))
	}
}

func sliceDataPtr(b []byte) (uintptr, bool) {
	if cap(b) == 0 {
		return 0, false
	}
	if len(b) > 0 {
		return uintptr(unsafe.Pointer(&b[0])), true
	}
	return uintptr(unsafe.Pointer(&b[:1][0])), true
}

func sliceAliasesBytes(buf, candidate []byte) bool {
	bufStart, ok := sliceDataPtr(buf)
	if !ok {
		return false
	}
	candidateStart, ok := sliceDataPtr(candidate)
	if !ok {
		return false
	}
	bufEnd := bufStart + uintptr(cap(buf))
	return candidateStart >= bufStart && candidateStart < bufEnd
}

type Reader struct {
	f                  *os.File
	simFile            dst.File
	closeFn            func() error
	r                  *bufio.Reader
	pos                int64
	fileID             uint32
	verifies           bool
	decodeValues       bool
	validateDicts      bool
	dictLookup         DictLookup
	templateLookup     TemplateLookup
	templateDecodeOpts templ.DecodeOptions
	templateDefCache   *templateDefCache
	cipher             *crypto.FrameCipher
	pending            []frameEntry
	pendingIndex       int
	headerScratch      [HeaderSize]byte
	frameHeaderScratch [FrameHeaderSize]byte
	ridScratch         [8]byte
	offScratch         [4]byte
	discardScratch     []byte
}

type frameEntry struct {
	rid   uint64
	value []byte
	ptr   page.ValuePtr
}

func NewReader(path string, fileID uint32) (*Reader, error) {
	return NewReaderWithBufferSize(path, fileID, defaultBufferSize)
}

// NewReaderWithBufferSize creates a value-log reader with an explicit bufio
// read buffer size. Callers doing metadata-only scans can use a smaller buffer
// to reduce transient allocation footprint.
func NewReaderWithBufferSize(path string, fileID uint32, bufferSize int) (*Reader, error) {
	if bufferSize <= 0 {
		bufferSize = defaultBufferSize
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return &Reader{
		f:            f,
		closeFn:      f.Close,
		r:            bufio.NewReaderSize(f, bufferSize),
		fileID:       fileID,
		verifies:     true,
		decodeValues: true,
	}, nil
}

// NewReaderFromFileWithBufferSize creates a metadata/value reader from an
// already-open segment handle without taking ownership of that file. The file
// is read via a section reader so the caller's current offset is not disturbed.
func NewReaderFromFileWithBufferSize(f *os.File, fileID uint32, bufferSize int) *Reader {
	if f == nil {
		return nil
	}
	if bufferSize <= 0 {
		bufferSize = defaultBufferSize
	}
	sr := io.NewSectionReader(f, 0, 1<<63-1)
	return &Reader{
		f:            f,
		r:            bufio.NewReaderSize(sr, bufferSize),
		fileID:       fileID,
		verifies:     true,
		decodeValues: true,
	}
}

func (r *Reader) DisableChecksum() {
	r.verifies = false
}

func (r *Reader) DisableValueDecode() {
	r.decodeValues = false
}

// ValidateDicts enables dictionary existence checks even when value decoding is
// disabled. This provides a low-cost "fail fast" validation pass during WAL
// replay and open.
func (r *Reader) ValidateDicts() {
	r.validateDicts = true
}

func (r *Reader) SetDictLookup(lookup DictLookup) {
	r.dictLookup = lookup
}

func (r *Reader) SetTemplateLookup(lookup TemplateLookup, opts templ.DecodeOptions) {
	r.templateLookup = lookup
	r.templateDecodeOpts = opts
	r.templateDefCache = newTemplateDefCache(opts.DefCacheSize)
}

func (r *Reader) SetCipher(c *crypto.FrameCipher) {
	if r == nil {
		return
	}
	r.cipher = c
}

func (r *Reader) ReadNext() (uint64, []byte, page.ValuePtr, error) {
	if r.pendingIndex < len(r.pending) {
		entry := r.pending[r.pendingIndex]
		r.pendingIndex++
		return entry.rid, entry.value, entry.ptr, nil
	}

	var header [HeaderSize]byte
	if _, err := io.ReadFull(r.r, header[:]); err != nil {
		return 0, nil, page.ValuePtr{}, err
	}

	crcVal := binary.LittleEndian.Uint32(header[0:4])
	version := header[4]
	if version != Version {
		return 0, nil, page.ValuePtr{}, ErrCorrupt
	}
	flags := header[5]
	rid := binary.LittleEndian.Uint64(header[8:16])
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return 0, nil, page.ValuePtr{}, ErrRecordTooLarge
	}

	payload := make([]byte, int(valueLen))
	if _, err := io.ReadFull(r.r, payload); err != nil {
		return 0, nil, page.ValuePtr{}, err
	}

	if r.verifies {
		sum := crc.ChecksumParts(header[4:], payload)
		if sum != crcVal {
			return 0, nil, page.ValuePtr{}, ErrCorrupt
		}
	}

	start := r.pos
	r.pos += int64(HeaderSize + valueLen)
	recordLen := uint32(headerWithoutCRC) + valueLen

	if flags&recordFlagGrouped == 0 {
		if rid == 0 {
			return 0, nil, page.ValuePtr{}, ErrCorrupt
		}
		ptr := page.ValuePtr{
			Offset: uint64(start + 4),
			Length: recordLen,
			FileID: r.fileID,
		}
		if r.fileID == 0 {
			return rid, payload, ptr, nil
		}
		payload, _, _, err := maybeDecodeLeafLogPayloadTo(r.fileID, r.fileName(), payload, nil)
		if err != nil {
			return 0, nil, page.ValuePtr{}, err
		}
		return rid, payload, ptr, nil
	}

	frameHeader, rids, offsets, framePayload, err := DecodeFrame(payload)
	if err != nil {
		return 0, nil, page.ValuePtr{}, err
	}
	rawLen := offsets[len(offsets)-1]
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return 0, nil, page.ValuePtr{}, ErrRecordTooLarge
	}

	var raw []byte
	if r.decodeValues {
		raw, err = decodeFramePayloadWithCipher(frameHeader, framePayload, r.dictLookup, r.cipher, r.fileID, uint64(start), rawLen)
		if err != nil {
			return 0, nil, page.ValuePtr{}, err
		}
	} else if frameHeader.Flags&FrameFlagEncrypted != 0 && r.cipher == nil {
		return 0, nil, page.ValuePtr{}, crypto.ErrMissingKeyRing
	} else if r.validateDicts && frameHeader.Flags&FrameFlagCompressed != 0 && frameHeader.DictID != 0 {
		if r.dictLookup == nil {
			return 0, nil, page.ValuePtr{}, ErrMissingDict
		}
		dict, err := r.dictLookup(frameHeader.DictID)
		if err != nil {
			return 0, nil, page.ValuePtr{}, err
		}
		if len(dict) == 0 {
			return 0, nil, page.ValuePtr{}, ErrMissingDict
		}
	}

	recordLenHint := recordLen
	if recordLenHint > page.ValuePtrGroupedMaxRecordLen {
		recordLenHint = 0
	}
	r.pending = r.pending[:0]
	for i, frameRID := range rids {
		if frameRID == 0 {
			return 0, nil, page.ValuePtr{}, ErrCorrupt
		}
		ptr := page.ValuePtr{
			Offset: uint64(start + 4),
			Length: page.ValuePtrMarkGrouped(recordLenHint, uint8(i)),
			FileID: r.fileID,
		}
		var val []byte
		if r.decodeValues {
			start := offsets[i]
			end := offsets[i+1]
			if end < start || end > uint32(len(raw)) {
				return 0, nil, page.ValuePtr{}, ErrCorrupt
			}
			val = raw[start:end]
			if r.templateLookup != nil && templ.IsEncodedPayload(val) {
				decoded, decErr := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
					return resolveTemplateDef(id, r.templateLookup, r.templateDefCache)
				}, r.templateDecodeOpts)
				if decErr != nil {
					return 0, nil, page.ValuePtr{}, decErr
				}
				val = decoded
			}
			val, _, _, err = maybeDecodeLeafLogPayloadTo(r.fileID, r.fileName(), val, nil)
			if err != nil {
				return 0, nil, page.ValuePtr{}, err
			}
		}
		r.pending = append(r.pending, frameEntry{rid: frameRID, value: val, ptr: ptr})
	}
	if len(r.pending) == 0 {
		return 0, nil, page.ValuePtr{}, ErrCorrupt
	}
	entry := r.pending[0]
	r.pendingIndex = 1
	return entry.rid, entry.value, entry.ptr, nil
}

// ReadNextMeta streams the next RID + pointer without allocating or returning
// the record payload bytes.
//
// It mirrors ReadNext's RID/pointer semantics, including grouped-record pending
// expansion, but always returns a nil value payload.
func (r *Reader) ReadNextMeta() (uint64, page.ValuePtr, error) {
	if r.pendingIndex < len(r.pending) {
		entry := r.pending[r.pendingIndex]
		r.pendingIndex++
		return entry.rid, entry.ptr, nil
	}

	header := r.headerScratch[:]
	if _, err := io.ReadFull(r.r, header); err != nil {
		return 0, page.ValuePtr{}, err
	}

	crcVal := binary.LittleEndian.Uint32(header[0:4])
	version := header[4]
	if version != Version {
		return 0, page.ValuePtr{}, ErrCorrupt
	}
	flags := header[5]
	rid := binary.LittleEndian.Uint64(header[8:16])
	valueLenU32 := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLenU32) {
		return 0, page.ValuePtr{}, ErrRecordTooLarge
	}
	valueLen := int(valueLenU32)

	// If checksums are enabled we have to read the bytes anyway; compute the CRC
	// incrementally while discarding to avoid allocating the full payload.
	var sum uint32
	if r.verifies {
		sum = crc.Update(0, header[4:])
	}

	start := r.pos
	recordLen := uint32(headerWithoutCRC) + valueLenU32

	if flags&recordFlagGrouped == 0 {
		if r.verifies {
			updated, err := r.discardNUpdateSum(valueLen, sum)
			if err != nil {
				return 0, page.ValuePtr{}, err
			}
			sum = updated
			if sum != crcVal {
				return 0, page.ValuePtr{}, ErrCorrupt
			}
		} else {
			if err := r.discardN(valueLen); err != nil {
				return 0, page.ValuePtr{}, err
			}
		}
		r.pos += int64(HeaderSize + valueLenU32)
		if rid == 0 {
			return 0, page.ValuePtr{}, ErrCorrupt
		}
		ptr := page.ValuePtr{
			Offset: uint64(start + 4),
			Length: recordLen,
			FileID: r.fileID,
		}
		return rid, ptr, nil
	}

	// Grouped record: read/validate prefix (frame header + rids + offsets) and
	// then discard the remaining payload bytes.
	fh := r.frameHeaderScratch[:]
	if _, err := io.ReadFull(r.r, fh); err != nil {
		return 0, page.ValuePtr{}, err
	}
	if r.verifies {
		sum = crc.Update(sum, fh)
	}
	if fh[0] != FrameVersion {
		return 0, page.ValuePtr{}, ErrCorrupt
	}
	k := int(fh[2])
	if k <= 0 || k > MaxFrameK {
		return 0, page.ValuePtr{}, ErrCorrupt
	}
	frameHeader := FrameHeader{
		Version:  fh[0],
		Flags:    fh[1],
		K:        fh[2],
		Reserved: fh[3],
		DictID:   binary.LittleEndian.Uint64(fh[4:12]),
	}
	if r.validateDicts && frameHeader.Flags&FrameFlagCompressed != 0 && frameHeader.DictID != 0 {
		if r.dictLookup == nil {
			return 0, page.ValuePtr{}, ErrMissingDict
		}
		dict, err := r.dictLookup(frameHeader.DictID)
		if err != nil {
			return 0, page.ValuePtr{}, err
		}
		if len(dict) == 0 {
			return 0, page.ValuePtr{}, ErrMissingDict
		}
	}

	var rids [MaxFrameK]uint64
	for i := 0; i < k; i++ {
		ridBytes := r.ridScratch[:]
		if _, err := io.ReadFull(r.r, ridBytes); err != nil {
			return 0, page.ValuePtr{}, err
		}
		if r.verifies {
			sum = crc.Update(sum, ridBytes)
		}
		frameRID := binary.LittleEndian.Uint64(ridBytes)
		if frameRID == 0 {
			return 0, page.ValuePtr{}, ErrCorrupt
		}
		rids[i] = frameRID
	}

	prev := uint32(0)
	rawLen := uint32(0)
	for i := 0; i < k+1; i++ {
		offBytes := r.offScratch[:]
		if _, err := io.ReadFull(r.r, offBytes); err != nil {
			return 0, page.ValuePtr{}, err
		}
		if r.verifies {
			sum = crc.Update(sum, offBytes)
		}
		cur := binary.LittleEndian.Uint32(offBytes)
		if cur < prev {
			return 0, page.ValuePtr{}, ErrCorrupt
		}
		prev = cur
		if i == k {
			rawLen = cur
		}
	}
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return 0, page.ValuePtr{}, ErrRecordTooLarge
	}

	ridBytesLen := k * 8
	offsetBytesLen := (k + 1) * 4
	prefixLen := FrameHeaderSize + ridBytesLen + offsetBytesLen
	if valueLen < prefixLen {
		return 0, page.ValuePtr{}, ErrCorrupt
	}
	if r.verifies {
		updated, err := r.discardNUpdateSum(valueLen-prefixLen, sum)
		if err != nil {
			return 0, page.ValuePtr{}, err
		}
		sum = updated
		if sum != crcVal {
			return 0, page.ValuePtr{}, ErrCorrupt
		}
	} else {
		if err := r.discardN(valueLen - prefixLen); err != nil {
			return 0, page.ValuePtr{}, err
		}
	}
	r.pos += int64(HeaderSize + valueLenU32)

	recordLenHint := recordLen
	if recordLenHint > page.ValuePtrGroupedMaxRecordLen {
		recordLenHint = 0
	}
	r.pending = r.pending[:0]
	for i := 0; i < k; i++ {
		ptr := page.ValuePtr{
			Offset: uint64(start + 4),
			Length: page.ValuePtrMarkGrouped(recordLenHint, uint8(i)),
			FileID: r.fileID,
		}
		r.pending = append(r.pending, frameEntry{rid: rids[i], value: nil, ptr: ptr})
	}
	if len(r.pending) == 0 {
		return 0, page.ValuePtr{}, ErrCorrupt
	}
	entry := r.pending[0]
	r.pendingIndex = 1
	return entry.rid, entry.ptr, nil
}

// ReadRIDAtUnverified reads only the RID metadata for ptr and does not verify
// the record CRC. It avoids full segment scans when the caller's ValuePtr was
// just produced by this process's value-log write path and only the append RID
// is needed for a command-WAL external-reference fence.
//
// It MUST NOT be used on pointers loaded from durable index pages or any other
// untrusted source; use Reader for integrity-checked reads from durable pointers.
func isNilReaderAt(r io.ReaderAt) bool {
	if r == nil {
		return true
	}
	if f, ok := r.(*os.File); ok {
		return f == nil
	}
	if s, ok := r.(*remoteSegmentSource); ok {
		return s == nil || s.reader == nil
	}
	return false
}

func readerAtName(r io.ReaderAt) string {
	if isNilReaderAt(r) {
		return ""
	}
	type namer interface{ Name() string }
	if n, ok := r.(namer); ok {
		return n.Name()
	}
	return ""
}

func ReadRIDAtUnverified(f io.ReaderAt, fileID uint32, ptr page.ValuePtr) (uint64, error) {
	if isNilReaderAt(f) || fileID == 0 || ptr.FileID != fileID || ptr.Offset < 4 {
		return 0, ErrCorrupt
	}
	// ValuePtr.Offset is stored immediately after the CRC prefix, so the first
	// valid value-log record has Offset == 4 and starts at file position 0.
	start := int64(ptr.Offset) - 4
	var header [HeaderSize]byte
	if _, err := f.ReadAt(header[:], start); err != nil {
		return 0, err
	}
	if header[4] != Version {
		return 0, ErrCorrupt
	}
	flags := header[5]
	rid := binary.LittleEndian.Uint64(header[8:16])
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return 0, ErrRecordTooLarge
	}
	recordLen := uint32(headerWithoutCRC) + valueLen
	grouped := flags&recordFlagGrouped != 0
	if !grouped {
		if page.ValuePtrIsGrouped(ptr) || !page.ValuePtrRecordLengthHintMatches(ptr, recordLen) || rid == 0 {
			return 0, ErrCorrupt
		}
		return rid, nil
	}
	if !page.ValuePtrIsGrouped(ptr) || !page.ValuePtrRecordLengthHintMatches(ptr, recordLen) || valueLen < FrameHeaderSize {
		return 0, ErrCorrupt
	}
	var frameHeader [FrameHeaderSize]byte
	if _, err := f.ReadAt(frameHeader[:], start+HeaderSize); err != nil {
		return 0, err
	}
	if frameHeader[0] != FrameVersion {
		return 0, ErrCorrupt
	}
	k := int(frameHeader[2])
	if k <= 0 || k > MaxFrameK {
		return 0, ErrCorrupt
	}
	// k is bounded by MaxFrameK above, keeping this prefix length calculation
	// small and safe on all supported platforms.
	prefixLen := FrameHeaderSize + k*8 + (k+1)*4
	if int(valueLen) < prefixLen {
		return 0, ErrCorrupt
	}
	subIndex := int(page.ValuePtrSubIndex(ptr))
	if subIndex >= k {
		return 0, ErrCorrupt
	}
	var ridBytes [8]byte
	ridRel := FrameHeaderSize + subIndex*8
	if ridRel+8 > int(valueLen) {
		return 0, ErrCorrupt
	}
	ridOffset := start + HeaderSize + int64(ridRel)
	if _, err := f.ReadAt(ridBytes[:], ridOffset); err != nil {
		return 0, err
	}
	rid = binary.LittleEndian.Uint64(ridBytes[:])
	if rid == 0 {
		return 0, ErrCorrupt
	}
	return rid, nil
}

func (r *Reader) discardN(n int) error {
	if n <= 0 {
		return nil
	}
	remain := n
	for remain > 0 {
		discarded, err := r.r.Discard(remain)
		remain -= discarded
		if err != nil {
			return err
		}
	}
	return nil
}

func (r *Reader) discardNUpdateSum(n int, sum uint32) (uint32, error) {
	if n <= 0 {
		return sum, nil
	}
	if cap(r.discardScratch) < discardScratchSize {
		r.discardScratch = make([]byte, discardScratchSize)
	}
	buf := r.discardScratch[:discardScratchSize]
	remain := n
	for remain > 0 {
		chunk := buf
		if remain < len(chunk) {
			chunk = buf[:remain]
		}
		if _, err := io.ReadFull(r.r, chunk); err != nil {
			return 0, err
		}
		sum = crc.Update(sum, chunk)
		remain -= len(chunk)
	}
	return sum, nil
}

func (r *Reader) Close() error {
	if r == nil || r.closeFn == nil {
		return nil
	}
	return r.closeFn()
}

func decodeFramePayload(header FrameHeader, payload []byte, dictLookup DictLookup, rawLen uint32) ([]byte, error) {
	if header.Flags&FrameFlagEncrypted != 0 {
		return nil, crypto.ErrMissingKeyRing
	}
	if header.Flags&FrameFlagCompressed == 0 {
		if uint32(len(payload)) != rawLen {
			return nil, ErrCorrupt
		}
		return payload, nil
	}
	return decodeFramePayloadTo(header, payload, dictLookup, rawLen, nil)
}

func decodeFramePayloadWithCipher(header FrameHeader, payload []byte, dictLookup DictLookup, fc *crypto.FrameCipher, fileID uint32, frameOffset uint64, rawLen uint32) ([]byte, error) {
	if header.Flags&FrameFlagEncrypted == 0 {
		return decodeFramePayload(header, payload, dictLookup, rawLen)
	}
	return decodeFramePayloadWithCipherTo(header, payload, dictLookup, fc, fileID, frameOffset, rawLen, nil)
}

func decodeFramePayloadWithCipherTo(header FrameHeader, payload []byte, dictLookup DictLookup, fc *crypto.FrameCipher, fileID uint32, frameOffset uint64, rawLen uint32, dst []byte) ([]byte, error) {
	if header.Flags&FrameFlagEncrypted == 0 {
		if header.Flags&FrameFlagCompressed == 0 {
			if uint32(len(payload)) != rawLen {
				return nil, ErrCorrupt
			}
			return payload, nil
		}
		return decodeFramePayloadTo(header, payload, dictLookup, rawLen, dst)
	}
	if fc == nil {
		return nil, crypto.ErrMissingKeyRing
	}
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, ErrRecordTooLarge
	}
	var aadBuf [16]byte
	aad := crypto.AppendValueLogAAD(aadBuf[:0], fileID, frameOffset)
	if header.Flags&FrameFlagCompressed == 0 {
		if dst == nil || cap(dst) < int(rawLen) {
			dst = make([]byte, 0, rawLen)
		} else {
			dst = dst[:0]
		}
		plain, err := fc.OpenFrame(dst, payload, aad)
		if err != nil {
			return nil, err
		}
		if uint32(len(plain)) != rawLen {
			return nil, ErrCorrupt
		}
		return plain, nil
	}
	decBuf := fc.GetScratch(len(payload))
	plain, err := fc.OpenFrame(decBuf[:0], payload, aad)
	if err != nil {
		fc.PutScratch(decBuf)
		return nil, err
	}
	header.Flags &^= FrameFlagEncrypted
	out, err := decodeFramePayloadTo(header, plain, dictLookup, rawLen, dst)
	fc.PutScratch(plain)
	return out, err
}

func decodeFramePayloadTo(header FrameHeader, payload []byte, dictLookup DictLookup, rawLen uint32, dst []byte) (out []byte, err error) {
	// Bound decoder output to rawLen, but keep caller-owned backing capacity
	// after successful reuse so smaller frames do not shrink pooled scratch.
	backing := dst
	defer func() {
		if err == nil && len(out) > 0 && len(out) <= cap(backing) && unsafe.SliceData(out) == unsafe.SliceData(backing) {
			out = backing[:len(out)]
		}
	}()

	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, ErrRecordTooLarge
	}

	if header.DictID == 0 && header.Flags&FrameFlagCompressed != 0 && header.Reserved != 0 {
		needCap := decodeDstCapForFrame(header, rawLen)
		if dst == nil || cap(dst) < int(rawLen) {
			dst = make([]byte, 0, needCap)
		} else if cap(dst) >= needCap {
			dst = dst[:0:needCap]
		} else {
			dst = dst[:0:int(rawLen)]
		}
		return decodeBlockPayload(header.Reserved, payload, rawLen, dst)
	}
	if header.DictID != 0 && header.Flags&FrameFlagCompressed != 0 && header.Reserved != 0 {
		if BlockCodec(header.Reserved) != BlockCodecLZ4 {
			return nil, UnsupportedBlockCodecError{CodecID: header.Reserved}
		}
		if dictLookup == nil {
			return nil, ErrMissingDict
		}
		dict, err := dictLookup(header.DictID)
		if err != nil {
			return nil, err
		}
		if len(dict) == 0 {
			return nil, ErrMissingDict
		}
		if dst == nil {
			dst = make([]byte, 0, rawLen)
		} else if cap(dst) < int(rawLen) {
			dst = make([]byte, 0, rawLen)
		} else {
			dst = dst[:0:rawLen]
		}
		return decodeDictLZ4Payload(payload, dict, rawLen, dst)
	}
	var dec *zstd.Decoder
	var release func()
	if header.DictID != 0 {
		if dictLookup == nil {
			return nil, ErrMissingDict
		}
		// Fast path: reuse pooled decoders if this dictID is already cached
		// under any encoder level/entropy variant.
		codecs := getCachedDictDecoder(header.DictID)
		if codecs == nil || codecs.decPool == nil {
			dict, err := dictLookup(header.DictID)
			if err != nil {
				return nil, err
			}
			if len(dict) == 0 {
				return nil, ErrMissingDict
			}
			codecs = getDictCodecs(header.DictID, dict)
			if codecs == nil || codecs.decPool == nil {
				return nil, ErrMissingDict
			}
		}
		dec = codecs.decPool.Get().(*zstd.Decoder)
		release = func() { codecs.decPool.Put(dec) }
	} else {
		pooled, err := getNoDictDecoder()
		if err != nil {
			return nil, err
		}
		dec = pooled
		release = func() { putNoDictDecoder(dec) }
	}
	defer release()

	needCap := zstdDecodeDstCap(rawLen)
	if dst == nil || cap(dst) < int(rawLen) {
		dst = make([]byte, 0, needCap)
	} else if cap(dst) >= needCap {
		dst = dst[:0:needCap]
	} else {
		dst = dst[:0:int(rawLen)]
	}
	out, err = dec.DecodeAll(payload, dst)
	if err != nil {
		return nil, err
	}
	if uint32(len(out)) != rawLen {
		return nil, ErrCorrupt
	}
	return out, nil
}

func ReadAt(f *os.File, ptr page.ValuePtr, verifyCRC bool) ([]byte, error) {
	return ReadAtWithDict(f, ptr, verifyCRC, nil, nil, nil, templ.DecodeOptions{})
}

// ReadAtTo decodes ptr from f and, when possible, writes decoded bytes into
// dst. It returns the decoded value, whether dst backed the returned slice, and
// an error.
//
// Callers must treat the returned bytes as immutable. When usedDst is true,
// the returned slice aliases dst.
func ReadAtTo(f io.ReaderAt, ptr page.ValuePtr, verifyCRC bool, dst []byte) ([]byte, bool, error) {
	return ReadAtWithDictTo(f, ptr, verifyCRC, nil, nil, nil, templ.DecodeOptions{}, dst)
}

func ReadAtWithDict(f io.ReaderAt, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions) ([]byte, error) {
	return readAtWithDictCipher(f, ptr, verifyCRC, dictLookup, templateLookup, templateCache, templateOpts, nil)
}

func readAtWithDictCipher(f io.ReaderAt, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions, fc *crypto.FrameCipher) ([]byte, error) {
	if isNilReaderAt(f) {
		return nil, errors.New("valuelog: nil file")
	}
	if ptr.Offset < 4 {
		return nil, ErrCorrupt
	}
	start := int64(ptr.Offset - 4)
	var header [HeaderSize]byte
	if _, err := f.ReadAt(header[:], start); err != nil {
		return nil, err
	}

	crcVal := binary.LittleEndian.Uint32(header[0:4])
	version := header[4]
	if version != Version {
		return nil, ErrCorrupt
	}
	flags := header[5]
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return nil, ErrRecordTooLarge
	}

	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return nil, ErrCorrupt
	}

	// Fast path: for grouped, uncompressed frames with checksums disabled, read
	// only the requested sub-record instead of allocating and reading the full
	// frame payload.
	if flags&recordFlagGrouped != 0 && page.ValuePtrIsGrouped(ptr) && !verifyCRC {
		if valueLen < FrameHeaderSize {
			return nil, ErrCorrupt
		}
		frameOff := start + HeaderSize

		var frameHeader [FrameHeaderSize]byte
		if _, err := f.ReadAt(frameHeader[:], frameOff); err != nil {
			return nil, err
		}
		if frameHeader[0] != FrameVersion {
			return nil, ErrCorrupt
		}
		k := int(frameHeader[2])
		if k <= 0 || k > MaxFrameK {
			return nil, ErrCorrupt
		}
		fFlags := frameHeader[1]
		if fFlags&(frameFlagEncoded|FrameFlagHasValuePtrSummary) == 0 {
			ridBytes := k * 8
			offsetBytes := (k + 1) * 4
			prefixLen := FrameHeaderSize + ridBytes + offsetBytes
			if int(valueLen) < prefixLen {
				return nil, ErrCorrupt
			}

			const maxRIDOffsetsLen = (MaxFrameK * 8) + ((MaxFrameK + 1) * 4)
			var ridOffsets [maxRIDOffsetsLen]byte
			ridOffsetsLen := ridBytes + offsetBytes
			if _, err := f.ReadAt(ridOffsets[:ridOffsetsLen], frameOff+FrameHeaderSize); err != nil {
				return nil, err
			}

			subIndex := int(page.ValuePtrSubIndex(ptr))
			if subIndex < 0 || subIndex >= k {
				return nil, ErrCorrupt
			}

			// Validate RIDs and parse offsets.
			ridOff := 0
			for i := 0; i < k; i++ {
				rid := binary.LittleEndian.Uint64(ridOffsets[ridOff : ridOff+8])
				if rid == 0 {
					return nil, ErrCorrupt
				}
				ridOff += 8
			}

			off := ridBytes
			var offsets [MaxFrameK + 1]uint32
			prev := uint32(0)
			for i := 0; i < k+1; i++ {
				cur := binary.LittleEndian.Uint32(ridOffsets[off : off+4])
				if cur < prev {
					return nil, ErrCorrupt
				}
				offsets[i] = cur
				prev = cur
				off += 4
			}

			rawLen := offsets[k]
			if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
				return nil, ErrRecordTooLarge
			}
			if uint64(prefixLen)+uint64(rawLen) != uint64(valueLen) {
				return nil, ErrCorrupt
			}

			valStart := offsets[subIndex]
			valEnd := offsets[subIndex+1]
			if valEnd < valStart || valEnd > rawLen {
				return nil, ErrCorrupt
			}

			val := make([]byte, int(valEnd-valStart))
			readOff := frameOff + int64(prefixLen) + int64(valStart)
			if _, err := f.ReadAt(val, readOff); err != nil {
				return nil, err
			}
			if templateLookup != nil && templ.IsEncodedPayload(val) {
				decoded, err := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
					return resolveTemplateDef(id, templateLookup, templateCache)
				}, templateOpts)
				if err != nil {
					return nil, err
				}
				decoded, _, _, err = maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), decoded, nil)
				if err != nil {
					return nil, err
				}
				return decoded, nil
			}
			val, _, _, err := maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), val, nil)
			if err != nil {
				return nil, err
			}
			return val, nil
		}
	}

	payload := make([]byte, int(valueLen))
	if _, err := f.ReadAt(payload, start+HeaderSize); err != nil {
		return nil, err
	}
	if verifyCRC {
		sum := crc.ChecksumParts(header[4:], payload)
		if sum != crcVal {
			return nil, ErrCorrupt
		}
	}
	val, err := decodeRecordWithCipher(header[:], payload, ptr, false, dictLookup, templateLookup, templateCache, templateOpts, fc)
	if err != nil {
		return nil, err
	}
	val, _, _, err = maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), val, nil)
	if err != nil {
		return nil, err
	}
	return val, nil
}

// ReadAtWithDictTo is ReadAtWithDict with caller-provided decode storage.
//
// The returned slice may alias dst when usedDst is true. The returned bytes are
// immutable from the caller perspective.
func ReadAtWithDictTo(f io.ReaderAt, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions, dst []byte) ([]byte, bool, error) {
	return readAtWithDictToScratch(f, ptr, verifyCRC, dictLookup, templateLookup, templateCache, templateOpts, dst, getDecodeScratch, putDecodeScratch)
}

func readAtWithDictToScratch(f io.ReaderAt, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions, dst []byte, getScratch func(int) []byte, putScratch func([]byte)) ([]byte, bool, error) {
	return readAtWithDictCipherToScratch(f, ptr, verifyCRC, dictLookup, templateLookup, templateCache, templateOpts, nil, dst, getScratch, putScratch)
}

func readAtWithDictCipherToScratch(f io.ReaderAt, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions, fc *crypto.FrameCipher, dst []byte, getScratch func(int) []byte, putScratch func([]byte)) ([]byte, bool, error) {
	if isNilReaderAt(f) {
		return nil, false, errors.New("valuelog: nil file")
	}
	if getScratch == nil {
		getScratch = getDecodeScratch
	}
	if putScratch == nil {
		putScratch = putDecodeScratch
	}
	if ptr.Offset < 4 {
		return nil, false, ErrCorrupt
	}
	var reuse *snapshotFrame
	if w, ok := f.(*ReadAheadWindow); ok && verifyCRC && fc == nil {
		reuse = w.frame
	}
	start := int64(ptr.Offset - 4)
	if hint := page.ValuePtrRecordLength(ptr); hint > uint32(headerWithoutCRC) && (verifyCRC || !page.ValuePtrIsGrouped(ptr)) {
		hintValueLen := hint - uint32(headerWithoutCRC)
		if !recordSizeExceedsMax(hintValueLen) {
			totalLen := HeaderSize + int(hintValueLen)
			recScratch := getScratch(totalLen)
			rec := recScratch[:totalLen]
			if _, err := f.ReadAt(rec, start); err == nil {
				header := rec[:HeaderSize]
				crcVal := binary.LittleEndian.Uint32(header[0:4])
				version := header[4]
				if version != Version {
					putScratch(recScratch)
					return nil, false, ErrCorrupt
				}
				flags := header[5]
				valueLen := binary.LittleEndian.Uint32(header[16:20])
				if recordSizeExceedsMax(valueLen) {
					putScratch(recScratch)
					return nil, false, ErrRecordTooLarge
				}
				expectedLen := uint32(headerWithoutCRC) + valueLen
				if expectedLen != hint {
					putScratch(recScratch)
					return nil, false, ErrCorrupt
				}
				if verifyCRC {
					if crc.Checksum(rec[4:]) != crcVal {
						putScratch(recScratch)
						return nil, false, ErrCorrupt
					}
				}
				payload := rec[HeaderSize:]
				if flags&recordFlagGrouped == 0 && !page.ValuePtrIsGrouped(ptr) {
					if templateLookup != nil && templ.IsEncodedPayload(payload) {
						decoded, err := templ.DecodePayloadAppend(nil, payload, func(id uint64) (templ.TemplateDef, error) {
							return resolveTemplateDef(id, templateLookup, templateCache)
						}, templateOpts)
						putScratch(recScratch)
						if err != nil {
							return nil, false, err
						}
						decoded, _, _, err = maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), decoded, nil)
						if err != nil {
							return nil, false, err
						}
						return decoded, false, nil
					}
					val, compactUsedDst, compactDecoded, err := maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), payload, dst)
					if err != nil {
						putScratch(recScratch)
						return nil, false, err
					}
					if compactDecoded {
						if compactUsedDst || !sliceAliasesBytes(payload, val) {
							putScratch(recScratch)
						}
						return val, compactUsedDst, nil
					}
					if dst != nil && cap(dst) >= len(payload) {
						out := dst[:len(payload)]
						copy(out, payload)
						putScratch(recScratch)
						return out, true, nil
					}
					out := make([]byte, len(payload))
					copy(out, payload)
					putScratch(recScratch)
					return out, false, nil
				}
				val, usedDst, err := decodeRecordWithCipherToScratch((*[HeaderSize]byte)(header), payload, ptr, false, dictLookup, templateLookup, templateCache, templateOpts, fc, dst, getScratch, putScratch, reuse)
				if err != nil {
					putScratch(recScratch)
					return nil, false, err
				}
				val, compactUsedDst, compactDecoded, err := maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), val, dst)
				if err != nil {
					putScratch(recScratch)
					return nil, false, err
				}
				finalUsedDst := usedDst
				if compactDecoded {
					finalUsedDst = compactUsedDst
				}
				if finalUsedDst || !sliceAliasesBytes(payload, val) {
					putScratch(recScratch)
				}
				return val, finalUsedDst, nil
			}
			putScratch(recScratch)
		}
	}
	header := getHeaderScratch()
	defer putHeaderScratch(header)
	if _, err := f.ReadAt(header[:], start); err != nil {
		return nil, false, err
	}

	crcVal := binary.LittleEndian.Uint32(header[0:4])
	version := header[4]
	if version != Version {
		return nil, false, ErrCorrupt
	}
	flags := header[5]
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return nil, false, ErrRecordTooLarge
	}

	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return nil, false, ErrCorrupt
	}

	// Fast path: for grouped, uncompressed frames with checksums disabled, read
	// only the requested sub-record instead of allocating and reading the full
	// frame payload.
	if flags&recordFlagGrouped != 0 && page.ValuePtrIsGrouped(ptr) && !verifyCRC {
		if valueLen < FrameHeaderSize {
			return nil, false, ErrCorrupt
		}
		frameOff := start + HeaderSize

		var frameHeader [FrameHeaderSize]byte
		if _, err := f.ReadAt(frameHeader[:], frameOff); err != nil {
			return nil, false, err
		}
		if frameHeader[0] != FrameVersion {
			return nil, false, ErrCorrupt
		}
		k := int(frameHeader[2])
		if k <= 0 || k > MaxFrameK {
			return nil, false, ErrCorrupt
		}
		fFlags := frameHeader[1]
		if fFlags&(frameFlagEncoded|FrameFlagHasValuePtrSummary) == 0 {
			ridBytes := k * 8
			offsetBytes := (k + 1) * 4
			prefixLen := FrameHeaderSize + ridBytes + offsetBytes
			if int(valueLen) < prefixLen {
				return nil, false, ErrCorrupt
			}

			const maxRIDOffsetsLen = (MaxFrameK * 8) + ((MaxFrameK + 1) * 4)
			var ridOffsets [maxRIDOffsetsLen]byte
			ridOffsetsLen := ridBytes + offsetBytes
			if _, err := f.ReadAt(ridOffsets[:ridOffsetsLen], frameOff+FrameHeaderSize); err != nil {
				return nil, false, err
			}

			subIndex := int(page.ValuePtrSubIndex(ptr))
			if subIndex < 0 || subIndex >= k {
				return nil, false, ErrCorrupt
			}

			// Validate RIDs and parse offsets.
			ridOff := 0
			for i := 0; i < k; i++ {
				rid := binary.LittleEndian.Uint64(ridOffsets[ridOff : ridOff+8])
				if rid == 0 {
					return nil, false, ErrCorrupt
				}
				ridOff += 8
			}

			off := ridBytes
			var offsets [MaxFrameK + 1]uint32
			prev := uint32(0)
			for i := 0; i < k+1; i++ {
				cur := binary.LittleEndian.Uint32(ridOffsets[off : off+4])
				if cur < prev {
					return nil, false, ErrCorrupt
				}
				offsets[i] = cur
				prev = cur
				off += 4
			}

			rawLen := offsets[k]
			if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
				return nil, false, ErrRecordTooLarge
			}
			if uint64(prefixLen)+uint64(rawLen) != uint64(valueLen) {
				return nil, false, ErrCorrupt
			}

			valStart := offsets[subIndex]
			valEnd := offsets[subIndex+1]
			if valEnd < valStart || valEnd > rawLen {
				return nil, false, ErrCorrupt
			}

			outLen := int(valEnd - valStart)
			var val []byte
			usedDst := false
			if dst != nil && cap(dst) >= outLen {
				val = dst[:outLen]
				usedDst = true
			} else {
				val = make([]byte, outLen)
			}
			readOff := frameOff + int64(prefixLen) + int64(valStart)
			if _, err := f.ReadAt(val, readOff); err != nil {
				return nil, false, err
			}
			if templateLookup != nil && templ.IsEncodedPayload(val) {
				decoded, err := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
					return resolveTemplateDef(id, templateLookup, templateCache)
				}, templateOpts)
				if err != nil {
					return nil, false, err
				}
				decoded, _, _, err = maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), decoded, nil)
				if err != nil {
					return nil, false, err
				}
				return decoded, false, nil
			}
			val, compactUsedDst, compactDecoded, err := maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), val, dst)
			if err != nil {
				return nil, false, err
			}
			if compactDecoded {
				return val, compactUsedDst, nil
			}
			return val, usedDst, nil
		}
	}

	// Non-grouped record: read payload directly into dst when possible to avoid
	// allocating an intermediate buffer on the fallback path.
	if flags&recordFlagGrouped == 0 && !page.ValuePtrIsGrouped(ptr) {
		var payload []byte
		usedDst := false
		if dst != nil && cap(dst) >= int(valueLen) {
			payload = dst[:int(valueLen)]
			usedDst = true
		} else {
			payload = make([]byte, int(valueLen))
		}
		if _, err := f.ReadAt(payload, start+HeaderSize); err != nil {
			return nil, false, err
		}
		if verifyCRC {
			sum := crc.ChecksumParts(header[4:], payload)
			if sum != crcVal {
				return nil, false, ErrCorrupt
			}
		}
		if templateLookup != nil && templ.IsEncodedPayload(payload) {
			decoded, err := templ.DecodePayloadAppend(nil, payload, func(id uint64) (templ.TemplateDef, error) {
				return resolveTemplateDef(id, templateLookup, templateCache)
			}, templateOpts)
			if err != nil {
				return nil, false, err
			}
			decoded, _, _, err = maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), decoded, nil)
			if err != nil {
				return nil, false, err
			}
			return decoded, false, nil
		}
		payload, compactUsedDst, compactDecoded, err := maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), payload, dst)
		if err != nil {
			return nil, false, err
		}
		if compactDecoded {
			return payload, compactUsedDst, nil
		}
		return payload, usedDst, nil
	}

	payloadScratch := getScratch(int(valueLen))
	payload := payloadScratch[:int(valueLen)]
	if _, err := f.ReadAt(payload, start+HeaderSize); err != nil {
		putScratch(payloadScratch)
		return nil, false, err
	}
	if verifyCRC {
		sum := crc.ChecksumParts(header[4:], payload)
		if sum != crcVal {
			putScratch(payloadScratch)
			return nil, false, ErrCorrupt
		}
	}
	val, usedDst, err := decodeRecordWithCipherToScratch(header, payload, ptr, false, dictLookup, templateLookup, templateCache, templateOpts, fc, dst, getScratch, putScratch, reuse)
	if err != nil {
		putScratch(payloadScratch)
		return nil, false, err
	}
	val, compactUsedDst, compactDecoded, err := maybeDecodeLeafLogPayloadTo(ptr.FileID, readerAtName(f), val, dst)
	if err != nil {
		putScratch(payloadScratch)
		return nil, false, err
	}
	// Safe to return payload scratch to the pool whenever the returned slice
	// does not alias the payload buffer backed by payloadScratch.
	finalUsedDst := usedDst
	if compactDecoded {
		finalUsedDst = compactUsedDst
	}
	if finalUsedDst || !sliceAliasesBytes(payload, val) {
		putScratch(payloadScratch)
	}
	return val, finalUsedDst, nil
}

func decodeRecord(header []byte, payload []byte, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions) ([]byte, error) {
	return decodeRecordWithCipher(header, payload, ptr, verifyCRC, dictLookup, templateLookup, templateCache, templateOpts, nil)
}

func decodeRecordWithCipher(header []byte, payload []byte, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions, fc *crypto.FrameCipher) ([]byte, error) {
	if len(header) < HeaderSize {
		return nil, ErrCorrupt
	}
	crcVal := binary.LittleEndian.Uint32(header[0:4])
	version := header[4]
	if version != Version {
		return nil, ErrCorrupt
	}
	flags := header[5]
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return nil, ErrRecordTooLarge
	}
	if int(valueLen) != len(payload) {
		return nil, ErrCorrupt
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return nil, ErrCorrupt
	}
	if verifyCRC {
		sum := crc.ChecksumParts(header[4:], payload)
		if sum != crcVal {
			return nil, ErrCorrupt
		}
	}

	if flags&recordFlagGrouped == 0 {
		if page.ValuePtrIsGrouped(ptr) {
			return nil, ErrCorrupt
		}
		if templateLookup != nil && templ.IsEncodedPayload(payload) {
			decoded, err := templ.DecodePayloadAppend(nil, payload, func(id uint64) (templ.TemplateDef, error) {
				return resolveTemplateDef(id, templateLookup, templateCache)
			}, templateOpts)
			if err != nil {
				return nil, err
			}
			return decoded, nil
		}
		return payload, nil
	}
	if !page.ValuePtrIsGrouped(ptr) {
		return nil, ErrCorrupt
	}

	subIndex := int(page.ValuePtrSubIndex(ptr))
	frameHeader, start, end, rawLen, framePayload, err := decodeFrameValueBounds(payload, subIndex)
	if err != nil {
		return nil, err
	}
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, ErrRecordTooLarge
	}
	if frameHeader.Flags&frameFlagEncoded != 0 {
		// Random-access decode wants only a single value. Decode into a pooled
		// buffer and then copy just the requested range so we don't retain the
		// full frame allocation.
		if end < start || end > rawLen {
			return nil, ErrCorrupt
		}
		scratch := getDecodeScratch(decodeScratchCapForFrame(frameHeader, rawLen))
		raw, err := decodeFramePayloadWithCipherTo(frameHeader, framePayload, dictLookup, fc, ptr.FileID, ptr.Offset-4, rawLen, scratch)
		if err != nil {
			putDecodeScratch(scratch)
			return nil, err
		}
		if uint32(len(raw)) != rawLen {
			putDecodeScratch(raw)
			return nil, ErrCorrupt
		}
		val := make([]byte, int(end-start))
		copy(val, raw[start:end])
		putDecodeScratch(raw)
		if templateLookup != nil && templ.IsEncodedPayload(val) {
			decoded, err := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
				return resolveTemplateDef(id, templateLookup, templateCache)
			}, templateOpts)
			if err != nil {
				return nil, err
			}
			return decoded, nil
		}
		return val, nil
	}
	raw, err := decodeFramePayload(frameHeader, framePayload, dictLookup, rawLen)
	if err != nil {
		return nil, err
	}
	if end < start || end > uint32(len(raw)) {
		return nil, ErrCorrupt
	}
	val := raw[start:end]
	if templateLookup != nil && templ.IsEncodedPayload(val) {
		decoded, err := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
			return resolveTemplateDef(id, templateLookup, templateCache)
		}, templateOpts)
		if err != nil {
			return nil, err
		}
		val = decoded
	}
	return val, nil
}

func decodeRecordTo(header *[HeaderSize]byte, payload []byte, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions, dst []byte) ([]byte, bool, error) {
	return decodeRecordToScratch(header, payload, ptr, verifyCRC, dictLookup, templateLookup, templateCache, templateOpts, dst, getDecodeScratch, putDecodeScratch)
}

func decodeRecordToScratch(header *[HeaderSize]byte, payload []byte, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions, dst []byte, getScratch func(int) []byte, putScratch func([]byte)) ([]byte, bool, error) {
	return decodeRecordWithCipherToScratch(header, payload, ptr, verifyCRC, dictLookup, templateLookup, templateCache, templateOpts, nil, dst, getScratch, putScratch, nil)
}

func decodeRecordWithCipherToScratch(header *[HeaderSize]byte, payload []byte, ptr page.ValuePtr, verifyCRC bool, dictLookup DictLookup, templateLookup TemplateLookup, templateCache *templateDefCache, templateOpts templ.DecodeOptions, fc *crypto.FrameCipher, dst []byte, getScratch func(int) []byte, putScratch func([]byte), reuse *snapshotFrame) ([]byte, bool, error) {
	if header == nil {
		return nil, false, ErrCorrupt
	}
	if getScratch == nil {
		getScratch = getDecodeScratch
	}
	if putScratch == nil {
		putScratch = putDecodeScratch
	}
	crcVal := binary.LittleEndian.Uint32(header[0:4])
	version := header[4]
	if version != Version {
		return nil, false, ErrCorrupt
	}
	flags := header[5]
	valueLen := binary.LittleEndian.Uint32(header[16:20])
	if recordSizeExceedsMax(valueLen) {
		return nil, false, ErrRecordTooLarge
	}
	if int(valueLen) != len(payload) {
		return nil, false, ErrCorrupt
	}
	expectedLen := uint32(headerWithoutCRC) + valueLen
	if !page.ValuePtrRecordLengthHintMatches(ptr, expectedLen) {
		return nil, false, ErrCorrupt
	}
	if verifyCRC {
		sum := crc.ChecksumParts(header[4:], payload)
		if sum != crcVal {
			return nil, false, ErrCorrupt
		}
	}

	if flags&recordFlagGrouped == 0 {
		if page.ValuePtrIsGrouped(ptr) {
			return nil, false, ErrCorrupt
		}
		if templateLookup != nil && templ.IsEncodedPayload(payload) {
			decoded, err := templ.DecodePayloadAppend(nil, payload, func(id uint64) (templ.TemplateDef, error) {
				return resolveTemplateDef(id, templateLookup, templateCache)
			}, templateOpts)
			if err != nil {
				return nil, false, err
			}
			return decoded, false, nil
		}
		return payload, false, nil
	}
	if !page.ValuePtrIsGrouped(ptr) {
		return nil, false, ErrCorrupt
	}

	subIndex := int(page.ValuePtrSubIndex(ptr))
	frameHeader, start, end, rawLen, framePayload, err := decodeFrameValueBounds(payload, subIndex)
	if err != nil {
		return nil, false, err
	}
	if limits.MaxRecordSize > 0 && int64(rawLen) > limits.MaxRecordSize {
		return nil, false, ErrRecordTooLarge
	}
	if end < start || end > rawLen {
		return nil, false, ErrCorrupt
	}

	outLen := int(end - start)
	if outLen < 0 {
		return nil, false, ErrCorrupt
	}

	if frameHeader.Flags&frameFlagEncoded != 0 {
		// Random-access decode wants only a single value. When dst is large
		// enough for the sub-range, decode into a pooled scratch buffer and copy
		// into dst to avoid allocating a fresh slice on every read.
		if dst != nil && cap(dst) >= outLen {
			// If dst can hold the whole decoded frame and we want the entire
			// payload, decode directly into it and avoid the extra copy.
			if cap(dst) >= int(rawLen) && start == 0 && end == rawLen {
				raw, err := decodeFramePayloadWithCipherTo(frameHeader, framePayload, dictLookup, fc, ptr.FileID, ptr.Offset-4, rawLen, dst)
				if err != nil {
					return nil, false, err
				}
				if uint32(len(raw)) != rawLen {
					return nil, false, ErrCorrupt
				}
				val := raw
				if templateLookup != nil && templ.IsEncodedPayload(val) {
					decoded, err := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
						return resolveTemplateDef(id, templateLookup, templateCache)
					}, templateOpts)
					if err != nil {
						return nil, false, err
					}
					return decoded, false, nil
				}
				return val, true, nil
			}

			val := dst[:outLen]
			// Both ReadAt paths checked the record CRC before passing reuse.
			// Bounds were revalidated above even on hits.
			if reuse != nil && frameHeader.DictID == 0 && frameHeader.Flags&(FrameFlagEncrypted|FrameFlagCompressed) == FrameFlagCompressed && rawLen <= maxSnapshotFrameBytes && len(payload) <= maxSnapshotFrameBytes {
				if err := reuse.decode(ptr, frameHeader, payload, framePayload, rawLen); err != nil {
					return nil, false, err
				}
				copy(val, reuse.raw[start:end])
			} else {
				scratch := getScratch(decodeScratchCapForFrame(frameHeader, rawLen))
				raw, err := decodeFramePayloadWithCipherTo(frameHeader, framePayload, dictLookup, fc, ptr.FileID, ptr.Offset-4, rawLen, scratch)
				if err != nil {
					putScratch(scratch)
					return nil, false, err
				}
				if uint32(len(raw)) != rawLen {
					putScratch(raw)
					return nil, false, ErrCorrupt
				}

				copy(val, raw[start:end])
				putScratch(raw)

			}
			if templateLookup != nil && templ.IsEncodedPayload(val) {
				decoded, err := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
					return resolveTemplateDef(id, templateLookup, templateCache)
				}, templateOpts)
				if err != nil {
					return nil, false, err
				}
				return decoded, false, nil
			}
			return val, true, nil
		}

		// Fallback: keep existing behavior (decode into pooled scratch, then copy
		// into a fresh allocation so we don't retain the full frame).
		scratch := getScratch(decodeScratchCapForFrame(frameHeader, rawLen))
		raw, err := decodeFramePayloadWithCipherTo(frameHeader, framePayload, dictLookup, fc, ptr.FileID, ptr.Offset-4, rawLen, scratch)
		if err != nil {
			putScratch(scratch)
			return nil, false, err
		}
		if uint32(len(raw)) != rawLen {
			putScratch(raw)
			return nil, false, ErrCorrupt
		}
		val := make([]byte, outLen)
		copy(val, raw[start:end])
		putScratch(raw)
		if templateLookup != nil && templ.IsEncodedPayload(val) {
			decoded, err := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
				return resolveTemplateDef(id, templateLookup, templateCache)
			}, templateOpts)
			if err != nil {
				return nil, false, err
			}
			return decoded, false, nil
		}
		return val, false, nil
	}

	raw, err := decodeFramePayload(frameHeader, framePayload, dictLookup, rawLen)
	if err != nil {
		return nil, false, err
	}
	if end > uint32(len(raw)) {
		return nil, false, ErrCorrupt
	}
	val := raw[start:end]
	usedDst := false
	if templateLookup != nil && templ.IsEncodedPayload(val) {
		decoded, err := templ.DecodePayloadAppend(nil, val, func(id uint64) (templ.TemplateDef, error) {
			return resolveTemplateDef(id, templateLookup, templateCache)
		}, templateOpts)
		if err != nil {
			return nil, false, err
		}
		val = decoded
	} else if dst != nil && cap(dst) >= outLen {
		// Uncompressed path: copy into dst to allow callers to avoid retaining a
		// large frame payload allocation.
		out := dst[:outLen]
		copy(out, val)
		val = out
		usedDst = true
	}
	return val, usedDst, nil
}

const maxSnapshotFrameBytes = 256 << 10

type snapshotFrame struct {
	fileID       uint32
	offset       uint64
	encoded, raw []byte
}

// Keep only the most recent compressed frame. Match exact encoded bytes as well
// as file and offset. No caller receives an alias into the retained scratch.
func (reuse *snapshotFrame) decode(ptr page.ValuePtr, frameHeader FrameHeader, payload, framePayload []byte, rawLen uint32) error {
	if reuse.fileID != ptr.FileID || reuse.offset != ptr.Offset || !bytes.Equal(reuse.encoded, payload) {
		reuse.encoded = reuse.encoded[:0]
		if cap(reuse.raw) < int(rawLen) {
			putDecodeScratch(reuse.raw)
			reuse.raw = getDecodeScratch(int(rawLen))
		}
		raw, err := decodeFramePayloadWithCipherTo(frameHeader, framePayload, nil, nil, ptr.FileID, ptr.Offset-4, rawLen, reuse.raw)
		if err != nil {
			return err
		}
		if uint32(len(raw)) != rawLen {
			return ErrCorrupt
		}
		reuse.raw = raw
		if cap(reuse.encoded) < len(payload) {
			putDecodeScratch(reuse.encoded)
			reuse.encoded = getDecodeScratch(len(payload))
		}
		reuse.encoded = append(reuse.encoded[:0], payload...)
		reuse.fileID, reuse.offset = ptr.FileID, ptr.Offset
	}

	return nil
}
