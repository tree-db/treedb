package collections

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/bits"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/zeebo/xxh3"
)

const (
	columnBlockCacheEnvMB = "TREEDB_COLUMN_BLOCK_CACHE_MB"

	// 1.5 GiB on 64-bit prevents cyclic LRU thrashing when wide multi-column
	// string dictionaries (e.g., ClickBench 10M SearchPhrase+URL+Title ≈ 989 MiB
	// across 79 parts) are scanned repeatedly. The cache is pointer-free (noscan),
	// GOMEMLIMIT-trimmed via maybeTrimForMemoryLimit, and overridable via
	// TREEDB_COLUMN_BLOCK_CACHE_MB.
	defaultColumnBlockCacheMaxBytes64         int64  = 1536 << 20 // 1.5 GiB on 64-bit
	defaultColumnBlockCacheMaxBytes32         int64  = 64 << 20   // 64 MiB on 32-bit
	defaultColumnBlockCacheScaledMaxBytes     int64  = 64 << 30   // 64 GiB ceiling on large 64-bit hosts
	defaultColumnBlockCacheRampStartHostBytes int64  = 6 << 30    // 6 GiB: host/4 reaches 1.5 GiB baseline
	defaultColumnBlockCacheRampEndHostBytes   int64  = 12 << 30   // 12 GiB: linear ramp reaches host/3 (4 GiB)
	defaultColumnBlockCacheMinBytes           int64  = 64 << 20   // 64 MiB floor when GOMEMLIMIT or host RAM is tight
	columnBlockCacheMinShards                        = 64
	columnBlockCacheMaxShards                        = 512
	columnBlockCacheAccessClockSampleMask     uint64 = 63

	columnBlockCacheEntryOverheadBytes   int64 = 128
	columnBlockCacheGranuleOverheadBytes int64 = int64(unsafe.Sizeof(columnBlockCachedGranule{}))
	columnBlockCacheMapEntryBytes        int64 = 48

	columnBlockCacheNoIdx             int32 = -1
	columnBlockCacheInternPruneThresh int32 = 4096
)

const (
	columnBlockDictModeForward      uint8 = 1 << 0
	columnBlockDictModeReverse      uint8 = 1 << 1
	columnBlockDictModeValuesByCode uint8 = 1 << 2
)

type columnBlockCacheKind uint8

const (
	columnBlockCacheKindDict columnBlockCacheKind = iota + 1
	columnBlockCacheKindGranule
	columnBlockCacheKindPartCol
)

// columnBlockPartKey uniquely identifies an immutable, checksum-verified
// typed_column_part image slice within a column asset segment.
type columnBlockPartKey struct {
	rootDir          string
	namespace        string
	fileID           uint32
	offset           int64
	length           int64
	verifiedChecksum uint32
}

func columnBlockPartKeyForRef(rootDir string, ref ColumnAssetRef) (columnBlockPartKey, bool) {
	if rootDir == "" || ref.Namespace == "" || ref.FileID == 0 || ref.Length <= 0 || ref.Offset < 0 || ref.Checksum == 0 {
		return columnBlockPartKey{}, false
	}
	return columnBlockPartKey{
		rootDir:          filepath.Clean(rootDir),
		namespace:        ref.Namespace,
		fileID:           ref.FileID,
		offset:           ref.Offset,
		length:           ref.Length,
		verifiedChecksum: ref.Checksum,
	}, true
}

func columnBlockPartKeyForCleanRoot(cleanRootDir string, ref ColumnAssetRef) (columnBlockPartKey, bool) {
	if cleanRootDir == "" || ref.Namespace == "" || ref.FileID == 0 || ref.Length <= 0 || ref.Offset < 0 || ref.Checksum == 0 {
		return columnBlockPartKey{}, false
	}
	return columnBlockPartKey{
		rootDir:          cleanRootDir,
		namespace:        ref.Namespace,
		fileID:           ref.FileID,
		offset:           ref.Offset,
		length:           ref.Length,
		verifiedChecksum: ref.Checksum,
	}, true
}

func columnBlockDictModeMask(mode typedColumnAdapterDictionaryMode) uint8 {
	var mask uint8
	if mode.Forward {
		mask |= columnBlockDictModeForward
	}
	if mode.Reverse {
		mask |= columnBlockDictModeReverse
	}
	if mode.ValuesByCode {
		mask |= columnBlockDictModeValuesByCode
	}
	return mask
}

// columnBlockStringInterner maps small cardinality metadata strings (rootDir,
// namespace, column name) to dense monotonic uint32 IDs so cache keys and shard
// index maps remain 100% pointer-free (noscan for Go's GC). Reads are lock-free
// and unreferenced strings are reclaimed on invalidation, Clear, and eviction
// pruning.
type columnBlockStringInterner struct {
	mu     sync.Mutex
	m      atomic.Pointer[map[string]uint32]
	count  atomic.Int32
	nextID uint32 // guarded by mu; monotonic, 0 is reserved (invalid)
}

func (in *columnBlockStringInterner) len() int {
	return int(in.count.Load())
}

func (in *columnBlockStringInterner) lookup(s string) (uint32, bool) {
	cur := in.m.Load()
	if cur == nil {
		return 0, false
	}
	id, ok := (*cur)[s]
	return id, ok
}

func (in *columnBlockStringInterner) intern(s string) uint32 {
	if cur := in.m.Load(); cur != nil {
		if id, ok := (*cur)[s]; ok {
			return id
		}
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	cur := in.m.Load()
	if cur != nil {
		if id, ok := (*cur)[s]; ok {
			return id
		}
	}
	n := 0
	if cur != nil {
		n = len(*cur)
	}
	next := make(map[string]uint32, n+1)
	if cur != nil {
		for k, v := range *cur {
			next[k] = v
		}
	}
	in.nextID++
	if in.nextID == 0 {
		in.nextID = 1
	}
	owned := strings.Clone(s)
	id := in.nextID
	next[owned] = id
	in.m.Store(&next)
	in.count.Store(int32(len(next)))
	return id
}

func (in *columnBlockStringInterner) delete(s string, expectedID uint32) {
	in.mu.Lock()
	defer in.mu.Unlock()
	cur := in.m.Load()
	if cur == nil {
		return
	}
	id, ok := (*cur)[s]
	if !ok || id != expectedID {
		return
	}
	if len(*cur) == 1 {
		in.m.Store(nil)
		in.count.Store(0)
		return
	}
	next := make(map[string]uint32, len(*cur)-1)
	for k, v := range *cur {
		if k != s {
			next[k] = v
		}
	}
	in.m.Store(&next)
	in.count.Store(int32(len(next)))
}

func (in *columnBlockStringInterner) clear() {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.m.Store(nil)
	in.count.Store(0)
}

func (in *columnBlockStringInterner) prune(inUse map[uint32]struct{}) {
	in.mu.Lock()
	defer in.mu.Unlock()
	cur := in.m.Load()
	if cur == nil || len(*cur) == 0 {
		return
	}
	kept := 0
	for _, id := range *cur {
		if _, ok := inUse[id]; ok {
			kept++
		}
	}
	if kept == len(*cur) {
		return
	}
	if kept == 0 {
		in.m.Store(nil)
		in.count.Store(0)
		return
	}
	next := make(map[string]uint32, kept)
	for k, id := range *cur {
		if _, ok := inUse[id]; ok {
			next[k] = id
		}
	}
	in.m.Store(&next)
	in.count.Store(int32(len(next)))
}

// columnBlockCompactPartKey is a pointer-free representation of
// columnBlockPartKey using interned rootID and namespaceID.
type columnBlockCompactPartKey struct {
	rootID           uint32
	namespaceID      uint32
	fileID           uint32
	verifiedChecksum uint32
	offset           int64
	length           int64
}

// columnBlockCompactKey is a 100% pointer-free cache key so Go allocates
// shard maps (map[columnBlockCompactKey]int32) and arena slot slices in
// noscan spans that the GC never traverses.
type columnBlockCompactKey struct {
	part       columnBlockCompactPartKey
	colID      uint32
	granuleIdx int32
	kind       columnBlockCacheKind
	dictMode   uint8
}

func hashColumnBlockPartPrefix(part columnBlockCompactPartKey) uint64 {
	h := uint64(part.rootID)<<32 | uint64(part.namespaceID)
	h ^= uint64(part.fileID)<<32 | uint64(part.verifiedChecksum)
	h *= 0x9e3779b97f4a7c15
	h ^= uint64(part.offset)
	h *= 0xbf58476d1ce4e5b9
	h ^= uint64(part.length)
	h *= 0x94d049bb133111eb
	return h
}

func hashColumnBlockCompactKeyWithPartPrefix(partHash uint64, k columnBlockCompactKey) uint64 {
	h := partHash
	h ^= uint64(k.colID)<<32 | uint64(uint32(k.granuleIdx))
	h *= 0x9e3779b97f4a7c15
	h ^= uint64(k.kind)<<8 | uint64(k.dictMode)
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

func hashColumnBlockCompactKey(k columnBlockCompactKey) uint64 {
	return hashColumnBlockCompactKeyWithPartPrefix(hashColumnBlockPartPrefix(k.part), k)
}

const (
	columnBlockDictUTF8Unknown int32 = 0
	columnBlockDictUTF8Valid   int32 = 1
	columnBlockDictUTF8Invalid int32 = 2
)

// columnBlockCachedDict holds immutable, strictly read-only decoded per-column
// dictionary representations for a verified typed_column_part. Callers must
// never mutate any returned slice or map.
//
// Dictionary values are ALWAYS stored in pointer-free flat form
// (dictArena + dictOffsets, or dictOffsets64 when totalBytes > 4 GiB) with
// zero []string headers so Go's GC never scans per-entry string headers.
//
// allASCII is computed eagerly via a 32-byte SWAR scan. validUTF8 is stored as
// an atomic tri-state (0=unknown, 1=valid, 2=invalid): pure-ASCII dictionaries
// are immediately marked valid at zero cost, while non-ASCII dictionaries defer
// utf8.Valid scanning until ensureValidUTF8 is explicitly requested (e.g., for
// PopulateDictRuneLens).
type columnBlockCachedDict struct {
	dictArena     []byte
	dictOffsets   []uint32 // len == N+1 when flat and totalBytes <= MaxUint32
	dictOffsets64 []uint64 // len == N+1 when flat and totalBytes > MaxUint32
	forward       map[string]int64
	reverse       map[int64]string
	approxBytes   int64
	allASCII      bool
	sorted        bool
	validUTF8     atomic.Int32             // 0=unknown, 1=valid, 2=invalid
	hasNewline    atomic.Int32             // 0=unknown, 1=no, 2=yes
	cacheRejected atomic.Bool              // true when an enabled cache rejected/skipped admission
	runeLens      atomic.Pointer[[]uint32] // lazy, immutable once stored; nil unless validUTF8 && !allASCII
	xxh3Hashes    atomic.Pointer[[]uint64] // lazy, immutable once stored; len == count(), xxh3.Hash per entry
}

// isValidUTF8Known reports whether the dictionary is already known to be valid
// UTF-8 without triggering any utf8.Valid scan (always true for pure ASCII).
func (d *columnBlockCachedDict) isValidUTF8Known() bool {
	if d == nil {
		return false
	}
	return d.allASCII || d.validUTF8.Load() == columnBlockDictUTF8Valid
}

// ensureValidUTF8 lazily classifies whether every entry in d is valid UTF-8,
// caching the result atomically so repeated calls are a single atomic load.
func (d *columnBlockCachedDict) ensureValidUTF8() bool {
	if d == nil {
		return false
	}
	if d.allASCII {
		return true
	}
	switch d.validUTF8.Load() {
	case columnBlockDictUTF8Valid:
		return true
	case columnBlockDictUTF8Invalid:
		return false
	}
	var valid bool
	if len(d.dictOffsets) > 1 {
		_, valid = columnBlockFlatDictClassifyUTF8(d.dictArena, d.dictOffsets)
	} else if len(d.dictOffsets64) > 1 {
		_, valid = columnBlockDictClassifyUTF864(d.dictArena, d.dictOffsets64)
	} else {
		_, valid = columnBlockBytesAllASCIIAndValidUTF8(d.dictArena)
	}
	if valid {
		d.validUTF8.Store(columnBlockDictUTF8Valid)
		return true
	}
	d.validUTF8.Store(columnBlockDictUTF8Invalid)
	return false
}

func (d *columnBlockCachedDict) ensureNoNewline() bool {
	if d == nil {
		return false
	}
	switch d.hasNewline.Load() {
	case 1:
		return true
	case 2:
		return false
	}
	if bytes.IndexByte(d.dictArena, '\n') < 0 {
		d.hasNewline.Store(1)
		return true
	}
	d.hasNewline.Store(2)
	return false
}

func (d *columnBlockCachedDict) count() int {
	if d == nil {
		return 0
	}
	if len(d.dictOffsets) > 1 {
		return len(d.dictOffsets) - 1
	}
	if len(d.dictOffsets64) > 1 {
		return len(d.dictOffsets64) - 1
	}
	return 0
}

func (d *columnBlockCachedDict) valueAt(code int) (string, bool) {
	if d == nil || code < 0 {
		return "", false
	}
	if len(d.dictOffsets) > 1 {
		if code >= len(d.dictOffsets)-1 {
			return "", false
		}
		start, end := d.dictOffsets[code], d.dictOffsets[code+1]
		if start == end {
			return "", true
		}
		return unsafe.String(&d.dictArena[start], int(end-start)), true
	}
	if len(d.dictOffsets64) > 1 {
		if code >= len(d.dictOffsets64)-1 {
			return "", false
		}
		start, end := d.dictOffsets64[code], d.dictOffsets64[code+1]
		if start == end {
			return "", true
		}
		return unsafe.String(&d.dictArena[start], int(end-start)), true
	}
	return "", false
}

func (d *columnBlockCachedDict) bytesAt(code int) ([]byte, bool) {
	if d == nil || code < 0 {
		return nil, false
	}
	if len(d.dictOffsets) > 1 {
		if code >= len(d.dictOffsets)-1 {
			return nil, false
		}
		start, end := d.dictOffsets[code], d.dictOffsets[code+1]
		if start == end {
			return nil, true
		}
		return d.dictArena[start:end:end], true
	}
	if len(d.dictOffsets64) > 1 {
		if code >= len(d.dictOffsets64)-1 {
			return nil, false
		}
		start, end := d.dictOffsets64[code], d.dictOffsets64[code+1]
		if start == end {
			return nil, true
		}
		return d.dictArena[start:end:end], true
	}
	return nil, false
}

// materializeProjectedSlices fills worker-local reusable []string and [][]byte
// slices from the cached flat arena without copying any string bytes.
func (d *columnBlockCachedDict) materializeProjectedSlices(
	prevDict []string,
	prevDictBytes [][]byte,
) ([]string, [][]byte, []byte, []uint32) {
	if d == nil {
		return nil, nil, nil, nil
	}
	if len(d.dictOffsets) > 1 {
		n := len(d.dictOffsets) - 1
		dict := prevDict
		if cap(dict) < n {
			dict = make([]string, n)
		} else {
			dict = dict[:n]
		}
		dictBytes := prevDictBytes
		if cap(dictBytes) < n {
			dictBytes = make([][]byte, n)
		} else {
			dictBytes = dictBytes[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dict)
			clear(dictBytes)
			return dict, dictBytes, arena, d.dictOffsets
		}
		offsets := d.dictOffsets[:n+1]
		_ = dict[n-1]
		_ = dictBytes[n-1]
		_ = offsets[n]
		start := offsets[0]
		for code := 0; code < n; code++ {
			end := offsets[code+1]
			if start < end {
				dictBytes[code] = arena[start:end:end]
				dict[code] = unsafe.String(&arena[start], int(end-start))
			} else {
				dictBytes[code] = nil
				dict[code] = ""
			}
			start = end
		}
		return dict, dictBytes, arena, d.dictOffsets
	}
	if len(d.dictOffsets64) > 1 {
		n := len(d.dictOffsets64) - 1
		dict := prevDict
		if cap(dict) < n {
			dict = make([]string, n)
		} else {
			dict = dict[:n]
		}
		dictBytes := prevDictBytes
		if cap(dictBytes) < n {
			dictBytes = make([][]byte, n)
		} else {
			dictBytes = dictBytes[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dict)
			clear(dictBytes)
			return dict, dictBytes, arena, nil
		}
		offsets := d.dictOffsets64[:n+1]
		start := offsets[0]
		for code := range dictBytes {
			end := offsets[code+1]
			if start < end {
				dictBytes[code] = arena[start:end:end]
				dict[code] = unsafe.String(&arena[start], int(end-start))
			} else {
				dictBytes[code] = nil
				dict[code] = ""
			}
			start = end
		}
		return dict, dictBytes, arena, nil
	}
	return nil, nil, nil, nil
}

// materializeProjectedBytesSlice fills a worker-local reusable [][]byte slice
// from the cached flat arena without copying string bytes and without
// materializing a redundant []string slice.
func (d *columnBlockCachedDict) materializeProjectedBytesSlice(
	prevDictBytes [][]byte,
) ([][]byte, []byte, []uint32) {
	if d == nil {
		return nil, nil, nil
	}
	if len(d.dictOffsets) > 1 {
		n := len(d.dictOffsets) - 1
		dictBytes := prevDictBytes
		if cap(dictBytes) < n {
			dictBytes = make([][]byte, n)
		} else {
			dictBytes = dictBytes[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dictBytes)
			return dictBytes, arena, d.dictOffsets
		}
		offsets := d.dictOffsets[:n+1]
		_ = dictBytes[n-1]
		_ = offsets[n]
		start := offsets[0]
		for code := 0; code < n; code++ {
			end := offsets[code+1]
			if start < end {
				dictBytes[code] = arena[start:end:end]
			} else {
				dictBytes[code] = nil
			}
			start = end
		}
		return dictBytes, arena, d.dictOffsets
	}
	if len(d.dictOffsets64) > 1 {
		n := len(d.dictOffsets64) - 1
		dictBytes := prevDictBytes
		if cap(dictBytes) < n {
			dictBytes = make([][]byte, n)
		} else {
			dictBytes = dictBytes[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dictBytes)
			return dictBytes, arena, nil
		}
		offsets := d.dictOffsets64[:n+1]
		start := offsets[0]
		for code := range dictBytes {
			end := offsets[code+1]
			if start < end {
				dictBytes[code] = arena[start:end:end]
			} else {
				dictBytes[code] = nil
			}
			start = end
		}
		return dictBytes, arena, nil
	}
	return nil, nil, nil
}

// materializeProjectedStringSlice fills a worker-local reusable []string slice
// from the cached flat arena without copying string bytes and without
// materializing a redundant [][]byte slice.
func (d *columnBlockCachedDict) materializeProjectedStringSlice(
	prevDict []string,
) ([]string, []byte, []uint32) {
	if d == nil {
		return nil, nil, nil
	}
	if len(d.dictOffsets) > 1 {
		n := len(d.dictOffsets) - 1
		dict := prevDict
		if cap(dict) < n {
			dict = make([]string, n)
		} else {
			dict = dict[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dict)
			return dict, arena, d.dictOffsets
		}
		offsets := d.dictOffsets[:n+1]
		_ = dict[n-1]
		_ = offsets[n]
		start := offsets[0]
		for code := 0; code < n; code++ {
			end := offsets[code+1]
			if start < end {
				dict[code] = unsafe.String(&arena[start], int(end-start))
			} else {
				dict[code] = ""
			}
			start = end
		}
		return dict, arena, d.dictOffsets
	}
	if len(d.dictOffsets64) > 1 {
		n := len(d.dictOffsets64) - 1
		dict := prevDict
		if cap(dict) < n {
			dict = make([]string, n)
		} else {
			dict = dict[:n]
		}
		arena := d.dictArena
		if len(arena) == 0 {
			clear(dict)
			return dict, arena, nil
		}
		offsets := d.dictOffsets64[:n+1]
		start := offsets[0]
		for code := range dict {
			end := offsets[code+1]
			if start < end {
				dict[code] = unsafe.String(&arena[start], int(end-start))
			} else {
				dict[code] = ""
			}
			start = end
		}
		return dict, arena, nil
	}
	return nil, nil, nil
}

// buildForwardMap constructs a forward lookup map directly from the cached
// flat representation, avoiding redundant section decompression when upgrading
// a cached ValuesByCode entry to ValuesByCode|Forward.
func (d *columnBlockCachedDict) buildForwardMap() map[string]int64 {
	if d == nil {
		return nil
	}
	if d.forward != nil {
		return d.forward
	}
	n := d.count()
	if n == 0 {
		return nil
	}
	fwd := make(map[string]int64, n)
	if len(d.dictOffsets) > 1 {
		arena := d.dictArena
		offsets := d.dictOffsets[:n+1]
		start := offsets[0]
		for i := 0; i < n; i++ {
			end := offsets[i+1]
			var s string
			if start < end {
				s = unsafe.String(&arena[start], int(end-start))
			}
			fwd[s] = int64(i)
			start = end
		}
		return fwd
	}
	if len(d.dictOffsets64) > 1 {
		arena := d.dictArena
		offsets := d.dictOffsets64[:n+1]
		start := offsets[0]
		for i := 0; i < n; i++ {
			end := offsets[i+1]
			var s string
			if start < end {
				s = unsafe.String(&arena[start], int(end-start))
			}
			fwd[s] = int64(i)
			start = end
		}
		return fwd
	}
	return fwd
}

// countValidUTF8RunesSWAR returns the exact rune count of a verified-valid
// UTF-8 byte slice by subtracting the number of UTF-8 continuation bytes
// (0b10xxxxxx) using branchless 8-byte SWAR POPCNT.
func countValidUTF8RunesSWAR(b []byte) int {
	const (
		hiBit = uint64(0x8080808080808080)
		bit6  = uint64(0x4040404040404040)
	)
	n := len(b)
	cont := 0
	i := 0
	for ; i+32 <= n; i += 32 {
		w0 := binary.LittleEndian.Uint64(b[i : i+8])
		w1 := binary.LittleEndian.Uint64(b[i+8 : i+16])
		w2 := binary.LittleEndian.Uint64(b[i+16 : i+24])
		w3 := binary.LittleEndian.Uint64(b[i+24 : i+32])
		cont += bits.OnesCount64((w0&hiBit)&^((w0&bit6)<<1)) +
			bits.OnesCount64((w1&hiBit)&^((w1&bit6)<<1)) +
			bits.OnesCount64((w2&hiBit)&^((w2&bit6)<<1)) +
			bits.OnesCount64((w3&hiBit)&^((w3&bit6)<<1))
	}
	for ; i+8 <= n; i += 8 {
		w := binary.LittleEndian.Uint64(b[i : i+8])
		cont += bits.OnesCount64((w & hiBit) &^ ((w & bit6) << 1))
	}
	for ; i < n; i++ {
		if (b[i] & 0xC0) == 0x80 {
			cont++
		}
	}
	return n - cont
}

// validateAndCountUTF8Runes validates that b is valid UTF-8 and returns its
// exact rune count in a single pass. Pure-ASCII prefixes/entries (the common
// case for URL/Referer dictionaries) are accepted via 32-byte and 8-byte SWAR
// high-bit checks without any POPCNT or utf8.DecodeRune calls.
func validateAndCountUTF8Runes(b []byte) (int, bool) {
	const hiBit = uint64(0x8080808080808080)
	n := len(b)
	i := 0
	for i+32 <= n {
		w := binary.LittleEndian.Uint64(b[i:i+8]) |
			binary.LittleEndian.Uint64(b[i+8:i+16]) |
			binary.LittleEndian.Uint64(b[i+16:i+24]) |
			binary.LittleEndian.Uint64(b[i+24:i+32])
		if w&hiBit != 0 {
			break
		}
		i += 32
	}
	for i+8 <= n {
		if binary.LittleEndian.Uint64(b[i:i+8])&hiBit != 0 {
			break
		}
		i += 8
	}
	for i < n && b[i] < utf8.RuneSelf {
		i++
	}
	if i == n {
		return n, true
	}
	return validateAndCountUTF8RunesSlow(b, i)
}

func validateAndCountUTF8RunesSlow(b []byte, i int) (int, bool) {
	const hiBit = uint64(0x8080808080808080)
	n := len(b)
	runes := i
	for i < n {
		c := b[i]
		if c < utf8.RuneSelf {
			if i+32 <= n {
				w := binary.LittleEndian.Uint64(b[i:i+8]) |
					binary.LittleEndian.Uint64(b[i+8:i+16]) |
					binary.LittleEndian.Uint64(b[i+16:i+24]) |
					binary.LittleEndian.Uint64(b[i+24:i+32])
				if w&hiBit == 0 {
					i += 32
					runes += 32
					continue
				}
			}
			if i+8 <= n && binary.LittleEndian.Uint64(b[i:i+8])&hiBit == 0 {
				i += 8
				runes += 8
				continue
			}
			i++
			runes++
			continue
		}
		if c < 0xC2 {
			// Continuation byte (0x80..0xBF) or overlong 2-byte lead (0xC0..0xC1).
			return 0, false
		}
		if c <= 0xDF {
			// 2-byte sequence: [C2..DF][80..BF]
			if i+1 >= n || b[i+1]&0xC0 != 0x80 {
				return 0, false
			}
			i += 2
			runes++
			continue
		}
		if c <= 0xEF {
			// 3-byte sequence: [E0..EF][lo..hi][80..BF]
			if i+2 >= n {
				return 0, false
			}
			c1, c2 := b[i+1], b[i+2]
			if c1&0xC0 != 0x80 || c2&0xC0 != 0x80 {
				return 0, false
			}
			if c == 0xE0 && c1 < 0xA0 {
				return 0, false
			}
			if c == 0xED && c1 >= 0xA0 {
				return 0, false
			}
			i += 3
			runes++
			continue
		}
		if c <= 0xF4 {
			// 4-byte sequence: [F0..F4][lo..hi][80..BF][80..BF]
			if i+3 >= n {
				return 0, false
			}
			c1, c2, c3 := b[i+1], b[i+2], b[i+3]
			if c1&0xC0 != 0x80 || c2&0xC0 != 0x80 || c3&0xC0 != 0x80 {
				return 0, false
			}
			if c == 0xF0 && c1 < 0x90 {
				return 0, false
			}
			if c == 0xF4 && c1 >= 0x90 {
				return 0, false
			}
			i += 4
			runes++
			continue
		}
		return 0, false
	}
	return runes, true
}

// computeAndValidateDictRuneLensFlatInto validates UTF-8 and computes per-entry
// rune lengths for a flat (arena, offsets) dictionary in a single pass.
// Returns (nil, false) if offsets are malformed or any entry contains invalid UTF-8.
func computeAndValidateDictRuneLensFlatInto(arena []byte, offsets []uint32, dst []uint32) ([]uint32, bool) {
	if len(offsets) <= 1 {
		_, valid := columnBlockBytesAllASCIIAndValidUTF8(arena)
		return nil, valid
	}
	n := len(offsets) - 1
	arenaLen := uint64(len(arena))
	offs := offsets[:n+1]
	_ = offs[n]
	start := offs[0]
	if uint64(start) > arenaLen || uint64(offs[n]) > arenaLen || start > offs[n] {
		return nil, false
	}
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	_ = dst[n-1]
	if len(arena) == 0 {
		for code := 0; code < n; code++ {
			end := offs[code+1]
			if start > end || uint64(end) > arenaLen {
				return nil, false
			}
			dst[code] = 0
			start = end
		}
		return dst, true
	}
	for code := 0; code < n; code++ {
		end := offs[code+1]
		if start > end || uint64(end) > arenaLen {
			return nil, false
		}
		if start < end {
			runes, ok := validateAndCountUTF8Runes(arena[start:end])
			if !ok {
				return nil, false
			}
			dst[code] = uint32(runes)
		} else {
			dst[code] = 0
		}
		start = end
	}
	return dst, true
}

func computeDictRuneLensFlatInto(arena []byte, offsets []uint32, dst []uint32) []uint32 {
	if len(offsets) <= 1 {
		return nil
	}
	n := len(offsets) - 1
	if cap(dst) < n {
		dst = make([]uint32, n)
	} else {
		dst = dst[:n]
	}
	if len(arena) == 0 {
		clear(dst)
		return dst
	}
	offs := offsets[:n+1]
	_ = dst[n-1]
	_ = offs[n]
	start := offs[0]
	for code := 0; code < n; code++ {
		end := offs[code+1]
		if start < end {
			dst[code] = uint32(countValidUTF8RunesSWAR(arena[start:end]))
		} else {
			dst[code] = 0
		}
		start = end
	}
	return dst
}

func (d *columnBlockCachedDict) computeRuneLens() []uint32 {
	if d == nil || d.allASCII {
		return nil
	}
	state := d.validUTF8.Load()
	if state == columnBlockDictUTF8Invalid {
		return nil
	}
	if len(d.dictOffsets) > 1 {
		if state == columnBlockDictUTF8Valid {
			lens := computeDictRuneLensFlatInto(d.dictArena, d.dictOffsets, nil)
			if len(lens) == 0 {
				return nil
			}
			return lens[:len(lens):len(lens)]
		}
		lens, valid := computeAndValidateDictRuneLensFlatInto(d.dictArena, d.dictOffsets, nil)
		if !valid {
			d.validUTF8.Store(columnBlockDictUTF8Invalid)
			return nil
		}
		d.validUTF8.Store(columnBlockDictUTF8Valid)
		if len(lens) == 0 {
			return nil
		}
		return lens[:len(lens):len(lens)]
	}
	if len(d.dictOffsets64) > 1 {
		n := len(d.dictOffsets64) - 1
		arenaLen := uint64(len(d.dictArena))
		offs := d.dictOffsets64[:n+1]
		start := offs[0]
		if state == columnBlockDictUTF8Valid {
			lens := make([]uint32, n)
			if len(d.dictArena) == 0 {
				return lens
			}
			for code := 0; code < n; code++ {
				end := offs[code+1]
				if start < end {
					r := countValidUTF8RunesSWAR(d.dictArena[start:end])
					if uint64(r) > math.MaxUint32 {
						return nil
					}
					lens[code] = uint32(r)
				}
				start = end
			}
			return lens
		}
		if start > arenaLen || offs[n] > arenaLen || start > offs[n] {
			d.validUTF8.Store(columnBlockDictUTF8Invalid)
			return nil
		}
		lens := make([]uint32, n)
		for code := 0; code < n; code++ {
			end := offs[code+1]
			if start > end || end > arenaLen {
				d.validUTF8.Store(columnBlockDictUTF8Invalid)
				return nil
			}
			if start < end {
				r, ok := validateAndCountUTF8Runes(d.dictArena[start:end])
				if !ok {
					d.validUTF8.Store(columnBlockDictUTF8Invalid)
					return nil
				}
				if uint64(r) > math.MaxUint32 {
					d.validUTF8.Store(columnBlockDictUTF8Valid)
					return nil
				}
				lens[code] = uint32(r)
			}
			start = end
		}
		d.validUTF8.Store(columnBlockDictUTF8Valid)
		return lens
	}
	if state == columnBlockDictUTF8Unknown {
		d.ensureValidUTF8()
	}
	return nil
}

func (d *columnBlockCachedDict) getOrBuildRuneLensUncached() []uint32 {
	if d == nil || d.allASCII || d.validUTF8.Load() == columnBlockDictUTF8Invalid {
		return nil
	}
	if p := d.runeLens.Load(); p != nil {
		return *p
	}
	lens := d.computeRuneLens()
	if len(lens) == 0 {
		return nil
	}
	if d.runeLens.CompareAndSwap(nil, &lens) {
		return lens
	}
	if p := d.runeLens.Load(); p != nil {
		return *p
	}
	return lens
}

// columnBlockEmptyDictStringXXH3 equals xxh3.Hash(nil), matching query.radixHashStrBytes.
const columnBlockEmptyDictStringXXH3 uint64 = 0x2d06800538d394c2

func computeDictXXH3HashesFlatInto(arena []byte, offsets []uint32, dst []uint64) []uint64 {
	if len(offsets) <= 1 {
		return nil
	}
	n := len(offsets) - 1
	if cap(dst) < n {
		dst = make([]uint64, n)
	} else {
		dst = dst[:n]
	}
	if len(arena) == 0 {
		for i := range dst {
			dst[i] = columnBlockEmptyDictStringXXH3
		}
		return dst
	}
	offs := offsets[:n+1]
	_ = dst[n-1]
	_ = offs[n]
	start := offs[0]
	for code := 0; code < n; code++ {
		end := offs[code+1]
		if start < end {
			dst[code] = xxh3.Hash(arena[start:end])
		} else {
			dst[code] = columnBlockEmptyDictStringXXH3
		}
		start = end
	}
	return dst
}

func computeDictXXH3HashesFlat64Into(arena []byte, offsets []uint64, dst []uint64) []uint64 {
	if len(offsets) <= 1 {
		return nil
	}
	n := len(offsets) - 1
	if cap(dst) < n {
		dst = make([]uint64, n)
	} else {
		dst = dst[:n]
	}
	if len(arena) == 0 {
		for i := range dst {
			dst[i] = columnBlockEmptyDictStringXXH3
		}
		return dst
	}
	offs := offsets[:n+1]
	_ = dst[n-1]
	_ = offs[n]
	start := offs[0]
	for code := 0; code < n; code++ {
		end := offs[code+1]
		if start < end {
			dst[code] = xxh3.Hash(arena[start:end])
		} else {
			dst[code] = columnBlockEmptyDictStringXXH3
		}
		start = end
	}
	return dst
}

func computeDictXXH3HashesBytesSlice(dictBytes [][]byte) []uint64 {
	if len(dictBytes) == 0 {
		return nil
	}
	hashes := make([]uint64, len(dictBytes))
	for i, b := range dictBytes {
		if len(b) > 0 {
			hashes[i] = xxh3.Hash(b)
		} else {
			hashes[i] = columnBlockEmptyDictStringXXH3
		}
	}
	return hashes
}

func (d *columnBlockCachedDict) computeXXH3Hashes() []uint64 {
	if d == nil {
		return nil
	}
	if len(d.dictOffsets) > 1 {
		hashes := computeDictXXH3HashesFlatInto(d.dictArena, d.dictOffsets, nil)
		if len(hashes) == 0 {
			return nil
		}
		return hashes[:len(hashes):len(hashes)]
	}
	if len(d.dictOffsets64) > 1 {
		hashes := computeDictXXH3HashesFlat64Into(d.dictArena, d.dictOffsets64, nil)
		if len(hashes) == 0 {
			return nil
		}
		return hashes[:len(hashes):len(hashes)]
	}
	return nil
}

func (d *columnBlockCachedDict) getOrBuildXXH3HashesUncached() []uint64 {
	if d == nil {
		return nil
	}
	if p := d.xxh3Hashes.Load(); p != nil {
		return *p
	}
	hashes := d.computeXXH3Hashes()
	if len(hashes) == 0 {
		return nil
	}
	if d.xxh3Hashes.CompareAndSwap(nil, &hashes) {
		return hashes
	}
	if p := d.xxh3Hashes.Load(); p != nil {
		return *p
	}
	return hashes
}

func columnBlockFirstNonASCIIChunkOffset(data []byte) int {
	const hiBitMask = uint64(0x8080808080808080)
	i := 0
	for ; i+32 <= len(data); i += 32 {
		w := binary.LittleEndian.Uint64(data[i:i+8]) |
			binary.LittleEndian.Uint64(data[i+8:i+16]) |
			binary.LittleEndian.Uint64(data[i+16:i+24]) |
			binary.LittleEndian.Uint64(data[i+24:i+32])
		if w&hiBitMask != 0 {
			return i
		}
	}
	for ; i+8 <= len(data); i += 8 {
		if binary.LittleEndian.Uint64(data[i:i+8])&hiBitMask != 0 {
			return i
		}
	}
	for ; i < len(data); i++ {
		if data[i] >= 0x80 {
			return i
		}
	}
	return len(data)
}

// columnBlockBytesAllASCII reports whether every byte in data is 7-bit ASCII
// (< 0x80) using an 8-byte SWAR scan (unrolled 4x to 32 bytes per iteration).
func columnBlockBytesAllASCII(data []byte) bool {
	return columnBlockFirstNonASCIIChunkOffset(data) == len(data)
}

func columnBlockBytesAllASCIIAndValidUTF8(data []byte) (allASCII, validUTF8 bool) {
	off := columnBlockFirstNonASCIIChunkOffset(data)
	if off == len(data) {
		return true, true
	}
	return false, utf8.Valid(data[off:])
}

func columnBlockFlatDictClassifyUTF8(arena []byte, offsets []uint32) (allASCII, validUTF8 bool) {
	if len(offsets) <= 1 {
		return columnBlockBytesAllASCIIAndValidUTF8(arena)
	}
	n := len(offsets) - 1
	start0 := int(offsets[0])
	endN := int(offsets[n])
	if start0 < 0 || endN > len(arena) || start0 > endN {
		return false, false
	}
	relOff := columnBlockFirstNonASCIIChunkOffset(arena[start0:endN])
	if relOff == endN-start0 {
		return true, true
	}
	off := start0 + relOff
	offU32 := uint32(off)
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if offsets[mid+1] <= offU32 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	for k := lo; k < n; k++ {
		start, end := int(offsets[k]), int(offsets[k+1])
		if start > end || end > len(arena) {
			return false, false
		}
		if start == end {
			continue
		}
		checkStart := start
		if k == lo && off > checkStart {
			checkStart = off
		}
		if !utf8.Valid(arena[checkStart:end]) {
			return false, false
		}
	}
	return false, true
}

func columnBlockDictClassifyUTF864(arena []byte, offsets []uint64) (allASCII, validUTF8 bool) {
	if len(offsets) <= 1 {
		return columnBlockBytesAllASCIIAndValidUTF8(arena)
	}
	if columnBlockBytesAllASCII(arena) {
		return true, true
	}
	n := len(offsets) - 1
	for i := 0; i < n; i++ {
		start, end := offsets[i], offsets[i+1]
		if start > end || end > uint64(len(arena)) {
			return false, false
		}
		if start < end && !utf8.Valid(arena[start:end]) {
			return false, false
		}
	}
	return false, true
}

func columnBlockFlatDictAllASCII(arena []byte, offsets []uint32) bool {
	if len(offsets) <= 1 {
		return columnBlockBytesAllASCII(arena)
	}
	n := len(offsets) - 1
	start0 := int(offsets[0])
	endN := int(offsets[n])
	if start0 < 0 || endN > len(arena) || start0 > endN {
		return false
	}
	return columnBlockBytesAllASCII(arena[start0:endN])
}

// isFlatDictSorted reports whether dictionary entries [0..N-1] in a flat
// (arena, offsets) dictionary are lexicographically non-decreasing
// (bytes.Compare(dict[i-1], dict[i]) <= 0 for all i). Returns false on
// malformed or out-of-bounds offsets without panicking.
func isFlatDictSorted(arena []byte, offsets []uint32) bool {
	n := len(offsets) - 1
	if n <= 0 {
		return true
	}
	arenaLen := uint64(len(arena))
	offs := offsets[:n+1]
	_ = offs[n]
	prevStart := offs[0]
	prevEnd := offs[1]
	if prevStart > prevEnd || uint64(prevEnd) > arenaLen {
		return false
	}
	prev := arena[prevStart:prevEnd]
	for i := 1; i < n; i++ {
		start := prevEnd
		end := offs[i+1]
		if start > end || uint64(end) > arenaLen {
			return false
		}
		cur := arena[start:end]
		if bytes.Compare(prev, cur) > 0 {
			return false
		}
		prev = cur
		prevEnd = end
	}
	return true
}

func isFlatDictSorted64(arena []byte, offsets []uint64) bool {
	n := len(offsets) - 1
	if n <= 0 {
		return true
	}
	arenaLen := uint64(len(arena))
	offs := offsets[:n+1]
	_ = offs[n]
	prevStart := offs[0]
	prevEnd := offs[1]
	if prevStart > prevEnd || prevEnd > arenaLen {
		return false
	}
	prev := arena[prevStart:prevEnd]
	for i := 1; i < n; i++ {
		start := prevEnd
		end := offs[i+1]
		if start > end || end > arenaLen {
			return false
		}
		cur := arena[start:end]
		if bytes.Compare(prev, cur) > 0 {
			return false
		}
		prev = cur
		prevEnd = end
	}
	return true
}

// newColumnBlockCachedDictFromFlat admits an already-decoded immutable flat
// dictionary into the block cache with zero byte copying and zero per-entry
// GC pointers (when forward and reverse are nil). Only fast SWAR AllASCII is
// computed eagerly; UTF-8 validation for non-ASCII dictionaries is deferred.
func newColumnBlockCachedDictFromFlat(
	arena []byte,
	offsets []uint32,
	fallbackValuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	allASCII := false
	utf8State := columnBlockDictUTF8Unknown
	if len(offsets) > 1 {
		allASCII = columnBlockFlatDictAllASCII(arena, offsets)
		if allASCII {
			utf8State = columnBlockDictUTF8Valid
		}
	}
	return newColumnBlockCachedDictFromFlatWithUTF8State(
		arena,
		offsets,
		allASCII,
		utf8State,
		fallbackValuesByCode,
		forward,
		reverse,
	)
}

func newColumnBlockCachedDictFromFlatWithASCII(
	arena []byte,
	offsets []uint32,
	allASCII bool,
	fallbackValuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	utf8State := columnBlockDictUTF8Unknown
	if allASCII {
		utf8State = columnBlockDictUTF8Valid
	}
	return newColumnBlockCachedDictFromFlatWithUTF8State(
		arena,
		offsets,
		allASCII,
		utf8State,
		fallbackValuesByCode,
		forward,
		reverse,
	)
}

func newColumnBlockCachedDictFromFlatWithUTF8(
	arena []byte,
	offsets []uint32,
	allASCII bool,
	validUTF8 bool,
	fallbackValuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	utf8State := columnBlockDictUTF8Invalid
	if allASCII || validUTF8 {
		utf8State = columnBlockDictUTF8Valid
	}
	return newColumnBlockCachedDictFromFlatWithUTF8State(
		arena,
		offsets,
		allASCII,
		utf8State,
		fallbackValuesByCode,
		forward,
		reverse,
	)
}

func newColumnBlockCachedDictFromFlatWithUTF8State(
	arena []byte,
	offsets []uint32,
	allASCII bool,
	validUTF8State int32,
	fallbackValuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	return newColumnBlockCachedDictFromFlatWithState(
		arena,
		offsets,
		allASCII,
		validUTF8State,
		false,
		fallbackValuesByCode,
		forward,
		reverse,
	)
}

// shrinkBytesIfSlack copies b into a tight backing array when cap(b) carries
// material unused slack so cached immutable dictionary arenas never pin
// oversized backing arrays past approxBytes.
func shrinkBytesIfSlack(b []byte) []byte {
	n := len(b)
	if n == 0 {
		return nil
	}
	slack := cap(b) - n
	if slack > 4096 || (slack > 0 && cap(b) > n+(n>>2)) {
		tight := make([]byte, n)
		copy(tight, b)
		return tight
	}
	return b[:n:n]
}

// shrinkUint32sIfSlack copies u into a tight backing array when cap(u) carries
// material unused slack so cached immutable dictionary offsets never pin
// oversized backing arrays past approxBytes.
func shrinkUint32sIfSlack(u []uint32) []uint32 {
	n := len(u)
	if n == 0 {
		return nil
	}
	slack := cap(u) - n
	if slack > 1024 || (slack > 0 && cap(u) > n+(n>>2)) {
		tight := make([]uint32, n)
		copy(tight, u)
		return tight
	}
	return u[:n:n]
}

func newColumnBlockCachedDictFromFlatWithState(
	arena []byte,
	offsets []uint32,
	allASCII bool,
	validUTF8State int32,
	knownSorted bool,
	fallbackValuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	d := &columnBlockCachedDict{
		forward: forward,
		reverse: reverse,
	}
	approx := columnBlockCacheEntryOverheadBytes
	hasByCode := false

	if len(offsets) > 1 {
		hasByCode = true
		if len(arena) > 0 {
			d.dictArena = shrinkBytesIfSlack(arena)
		}
		d.dictOffsets = shrinkUint32sIfSlack(offsets)
		d.allASCII = allASCII
		if knownSorted {
			d.sorted = true
		} else {
			d.sorted = isFlatDictSorted(d.dictArena, d.dictOffsets)
		}
		if allASCII {
			d.validUTF8.Store(columnBlockDictUTF8Valid)
		} else {
			d.validUTF8.Store(validUTF8State)
		}
		approx += int64(cap(d.dictArena)) + int64(cap(d.dictOffsets))*4
	} else if len(fallbackValuesByCode) > 0 {
		hasByCode = true
		n := len(fallbackValuesByCode)
		var totalBytes uint64
		for _, s := range fallbackValuesByCode {
			totalBytes += uint64(len(s))
		}
		var flatArena []byte
		if totalBytes > 0 {
			flatArena = make([]byte, totalBytes)
		}
		if totalBytes <= math.MaxUint32 {
			flatOffsets := make([]uint32, n+1)
			var pos uint64
			sorted := true
			var prev string
			for code, s := range fallbackValuesByCode {
				if sorted && code > 0 && prev > s {
					sorted = false
				}
				prev = s
				flatOffsets[code] = uint32(pos)
				if len(s) > 0 {
					copy(flatArena[pos:pos+uint64(len(s))], s)
					pos += uint64(len(s))
				}
			}
			flatOffsets[n] = uint32(pos)
			if len(flatArena) > 0 {
				d.dictArena = flatArena[:len(flatArena):len(flatArena)]
			}
			d.dictOffsets = flatOffsets[:len(flatOffsets):len(flatOffsets)]
			d.allASCII = columnBlockFlatDictAllASCII(d.dictArena, d.dictOffsets)
			d.sorted = sorted
			if d.allASCII {
				d.validUTF8.Store(columnBlockDictUTF8Valid)
			}
			approx += int64(len(d.dictArena)) + int64(len(d.dictOffsets))*4
		} else {
			flatOffsets := make([]uint64, n+1)
			var pos uint64
			sorted := true
			var prev string
			for code, s := range fallbackValuesByCode {
				if sorted && code > 0 && prev > s {
					sorted = false
				}
				prev = s
				flatOffsets[code] = pos
				if len(s) > 0 {
					copy(flatArena[pos:pos+uint64(len(s))], s)
					pos += uint64(len(s))
				}
			}
			flatOffsets[n] = pos
			if len(flatArena) > 0 {
				d.dictArena = flatArena[:len(flatArena):len(flatArena)]
			}
			d.dictOffsets64 = flatOffsets[:len(flatOffsets):len(flatOffsets)]
			d.allASCII = columnBlockBytesAllASCII(d.dictArena)
			d.sorted = sorted
			if d.allASCII {
				d.validUTF8.Store(columnBlockDictUTF8Valid)
			}
			approx += int64(len(d.dictArena)) + int64(len(d.dictOffsets64))*8
		}
	}

	if len(forward) > 0 {
		approx += int64(len(forward)) * columnBlockCacheMapEntryBytes
		if !hasByCode {
			for k := range forward {
				approx += int64(len(k))
			}
		}
	}
	if len(reverse) > 0 {
		approx += int64(len(reverse)) * columnBlockCacheMapEntryBytes
		if !hasByCode && len(forward) == 0 {
			for _, v := range reverse {
				approx += int64(len(v))
			}
		}
	}
	if approx < columnBlockCacheEntryOverheadBytes {
		approx = columnBlockCacheEntryOverheadBytes
	}
	d.approxBytes = approx
	return d
}

// newColumnBlockCachedDictFromExisting upgrades an existing cached flat dict
// with a forward/reverse map while reusing its flat arena and offsets zero-copy.
func newColumnBlockCachedDictFromExisting(
	base *columnBlockCachedDict,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	if base == nil {
		return newColumnBlockCachedDictFromFlat(nil, nil, nil, forward, reverse)
	}
	baseUTF8State := base.validUTF8.Load()
	d := &columnBlockCachedDict{
		dictArena:     base.dictArena,
		dictOffsets:   base.dictOffsets,
		dictOffsets64: base.dictOffsets64,
		forward:       forward,
		reverse:       reverse,
		allASCII:      base.allASCII,
		sorted:        base.sorted,
	}
	if d.allASCII {
		d.validUTF8.Store(columnBlockDictUTF8Valid)
	} else {
		d.validUTF8.Store(baseUTF8State)
	}
	approx := columnBlockCacheEntryOverheadBytes
	hasByCode := false
	if len(d.dictOffsets) > 1 {
		hasByCode = true
		approx += int64(len(d.dictArena)) + int64(len(d.dictOffsets))*4
	} else if len(d.dictOffsets64) > 1 {
		hasByCode = true
		approx += int64(len(d.dictArena)) + int64(len(d.dictOffsets64))*8
	}
	if len(forward) > 0 {
		approx += int64(len(forward)) * columnBlockCacheMapEntryBytes
		if !hasByCode {
			for k := range forward {
				approx += int64(len(k))
			}
		}
	}
	if len(reverse) > 0 {
		approx += int64(len(reverse)) * columnBlockCacheMapEntryBytes
		if !hasByCode && len(forward) == 0 {
			for _, v := range reverse {
				approx += int64(len(v))
			}
		}
	}
	if approx < columnBlockCacheEntryOverheadBytes {
		approx = columnBlockCacheEntryOverheadBytes
	}
	d.approxBytes = approx
	if p := base.runeLens.Load(); p != nil {
		d.runeLens.Store(p)
		d.approxBytes += int64(len(*p)) * 4
	}
	if p := base.xxh3Hashes.Load(); p != nil {
		d.xxh3Hashes.Store(p)
		d.approxBytes += int64(len(*p)) * 8
	}
	return d
}

func newColumnBlockCachedDict(
	valuesByCode []string,
	forward map[string]int64,
	reverse map[int64]string,
) *columnBlockCachedDict {
	return newColumnBlockCachedDictFromFlat(nil, nil, valuesByCode, forward, reverse)
}

// columnBlockCachedGranule holds immutable, strictly read-only decoded values
// for a single granule (or contiguous full-part column) of a projected column.
// Callers must never mutate any slice held by this struct.
//
// Integer and dictionary-code columns are stored in the narrowest exact
// pointer-free slice that represents all values bit-for-bit identically:
// int8s (1B), int16s (2B), int32s (4B), uint32s (4B), or int64s (8B).
// At most one integer slice is non-nil per entry.
type columnBlockCachedGranule struct {
	kind             ProjectedColumnKind
	rows             int
	int64s           []int64
	int8s            []int8
	int16s           []int16
	int32s           []int32
	uint32s          []uint32
	float64s         []float64
	bools            []bool
	valid            []bool   // nil when every row in the granule is valid
	missing          []bool   // nil when no row in the granule is missing
	invalidBlockMask []uint64 // per-block bitset for PartCol entries when valid != nil
	missingBlockMask []uint64 // per-block bitset for PartCol entries when missing != nil
	approxBytes      int64
}

func (g *columnBlockCachedGranule) int64Len() int {
	if g == nil {
		return 0
	}
	if g.int64s != nil {
		return len(g.int64s)
	}
	if g.int8s != nil {
		return len(g.int8s)
	}
	if g.int16s != nil {
		return len(g.int16s)
	}
	if g.int32s != nil {
		return len(g.int32s)
	}
	if g.uint32s != nil {
		return len(g.uint32s)
	}
	return 0
}

func (g *columnBlockCachedGranule) int64At(idx int) int64 {
	if g.int64s != nil {
		return g.int64s[idx]
	}
	if g.int8s != nil {
		return int64(g.int8s[idx])
	}
	if g.int16s != nil {
		return int64(g.int16s[idx])
	}
	if g.int32s != nil {
		return int64(g.int32s[idx])
	}
	if g.uint32s != nil {
		return int64(g.uint32s[idx])
	}
	return 0
}

// copyInt64Range copies [start, end) integer values from g into dst[:end-start]
// using AVX2 widening kernels when available (falling back to 4x-unrolled scalar).
func (g *columnBlockCachedGranule) copyInt64Range(dst []int64, start, end int) {
	n := end - start
	if n <= 0 {
		return
	}
	dst = dst[:n]
	switch {
	case g.int64s != nil:
		copy(dst, g.int64s[start:end])
	case g.int8s != nil:
		widenCachedInt8ToInt64(dst, g.int8s[start:end])
	case g.int16s != nil:
		widenCachedInt16ToInt64(dst, g.int16s[start:end])
	case g.int32s != nil:
		widenCachedInt32ToInt64(dst, g.int32s[start:end])
	case g.uint32s != nil:
		widenCachedUint32ToInt64(dst, g.uint32s[start:end])
	}
}

// sliceOrWidenInt64 returns a read-only []int64 view over [start, end).
// When g stores wide int64s, it returns a zero-copy subslice with borrowed=true
// and leaves scratch untouched. When g stores a compact slice (int8/int16/
// int32/uint32), it widens into scratch (growing if needed) and returns
// borrowed=false so the caller can persist nextScratch for zero-alloc reuse.
func (g *columnBlockCachedGranule) sliceOrWidenInt64(scratch []int64, start, end int) (vals []int64, nextScratch []int64, borrowed bool) {
	n := end - start
	if n <= 0 {
		return nil, scratch, false
	}
	if g.int64s != nil {
		return g.int64s[start:end:end], scratch, true
	}
	if cap(scratch) < n {
		scratch = make([]int64, n)
	} else {
		scratch = scratch[:n]
	}
	g.copyInt64Range(scratch, start, end)
	return scratch, scratch, false
}

// copyUint32Range copies [start, end) uint32 values from g into dst[:end-start]
// when g stores native uint32s. Returns false if g does not store uint32s.
func (g *columnBlockCachedGranule) copyUint32Range(dst []uint32, start, end int) bool {
	if g == nil || g.uint32s == nil {
		return false
	}
	n := end - start
	if n <= 0 {
		return true
	}
	copy(dst[:n], g.uint32s[start:end])
	return true
}

// sliceOrCopyUint32 returns a read-only []uint32 view over [start, end) with
// borrowed=true when g stores native uint32s (100% zero-copy, scratch untouched).
// Returns (nil, scratch, false) when g does not store uint32s (e.g., negative
// sentinel or >MaxUint32 values stored in int64s), signaling the caller to fall
// back to sliceOrWidenInt64.
func (g *columnBlockCachedGranule) sliceOrCopyUint32(scratch []uint32, start, end int) (vals []uint32, nextScratch []uint32, borrowed bool) {
	n := end - start
	if n <= 0 || g == nil || g.uint32s == nil {
		return nil, scratch, false
	}
	return g.uint32s[start:end:end], scratch, true
}

func compactInt64ElemBytes(minV, maxV int64, compact32 bool) int64 {
	switch {
	case minV >= math.MinInt8 && maxV <= math.MaxInt8:
		return 1
	case minV >= math.MinInt16 && maxV <= math.MaxInt16:
		return 2
	case compact32 && minV >= math.MinInt32 && maxV <= math.MaxInt32:
		return 4
	case compact32 && minV >= 0 && maxV <= math.MaxUint32:
		return 4
	default:
		return 8
	}
}

func (g *columnBlockCachedGranule) blockHasInvalid(bi int) bool {
	if g == nil || g.valid == nil {
		return false
	}
	w := bi >> 6
	if bi < 0 || w >= len(g.invalidBlockMask) {
		return true
	}
	return (g.invalidBlockMask[w] & (uint64(1) << uint(bi&63))) != 0
}

func (g *columnBlockCachedGranule) keptBlocksHaveInvalid(keepBlock []bool) bool {
	if g == nil || g.valid == nil {
		return false
	}
	for bi, keep := range keepBlock {
		if keep && g.blockHasInvalid(bi) {
			return true
		}
	}
	return false
}

func (g *columnBlockCachedGranule) blockHasMissing(bi int) bool {
	if g == nil || g.missing == nil {
		return false
	}
	w := bi >> 6
	if bi < 0 || w >= len(g.missingBlockMask) {
		return true
	}
	return (g.missingBlockMask[w] & (uint64(1) << uint(bi&63))) != 0
}

func (g *columnBlockCachedGranule) keptBlocksHaveMissing(keepBlock []bool) bool {
	if g == nil || g.missing == nil {
		return false
	}
	for bi, keep := range keepBlock {
		if keep && g.blockHasMissing(bi) {
			return true
		}
	}
	return false
}

func newColumnBlockCachedInt64Granule(values []int64, valid, missing []bool) *columnBlockCachedGranule {
	return newColumnBlockCachedInt64GranuleWithPolicy(values, valid, missing, true)
}

func newColumnBlockCachedInt64GranuleWithPolicy(values []int64, valid, missing []bool, compact32 bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnInt64,
		rows: len(values),
	}
	approx := columnBlockCacheGranuleOverheadBytes
	if n := len(values); n > 0 {
		minV, maxV := values[0], values[0]
		_ = values[n-1]
		i := 1
		for ; i+3 < n; i += 4 {
			v0, v1, v2, v3 := values[i], values[i+1], values[i+2], values[i+3]
			if v0 < minV {
				minV = v0
			}
			if v0 > maxV {
				maxV = v0
			}
			if v1 < minV {
				minV = v1
			}
			if v1 > maxV {
				maxV = v1
			}
			if v2 < minV {
				minV = v2
			}
			if v2 > maxV {
				maxV = v2
			}
			if v3 < minV {
				minV = v3
			}
			if v3 > maxV {
				maxV = v3
			}
		}
		for ; i < n; i++ {
			v := values[i]
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		switch {
		case minV >= math.MinInt8 && maxV <= math.MaxInt8:
			dst := make([]int8, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = int8(values[j])
				dst[j+1] = int8(values[j+1])
				dst[j+2] = int8(values[j+2])
				dst[j+3] = int8(values[j+3])
			}
			for ; j < n; j++ {
				dst[j] = int8(values[j])
			}
			g.int8s = dst
			approx += int64(cap(dst))
		case minV >= math.MinInt16 && maxV <= math.MaxInt16:
			dst := make([]int16, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = int16(values[j])
				dst[j+1] = int16(values[j+1])
				dst[j+2] = int16(values[j+2])
				dst[j+3] = int16(values[j+3])
			}
			for ; j < n; j++ {
				dst[j] = int16(values[j])
			}
			g.int16s = dst
			approx += int64(cap(dst)) * 2
		case compact32 && minV >= math.MinInt32 && maxV <= math.MaxInt32:
			dst := make([]int32, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = int32(values[j])
				dst[j+1] = int32(values[j+1])
				dst[j+2] = int32(values[j+2])
				dst[j+3] = int32(values[j+3])
			}
			for ; j < n; j++ {
				dst[j] = int32(values[j])
			}
			g.int32s = dst
			approx += int64(cap(dst)) * 4
		case compact32 && minV >= 0 && maxV <= math.MaxUint32:
			dst := make([]uint32, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = uint32(values[j])
				dst[j+1] = uint32(values[j+1])
				dst[j+2] = uint32(values[j+2])
				dst[j+3] = uint32(values[j+3])
			}
			for ; j < n; j++ {
				dst[j] = uint32(values[j])
			}
			g.uint32s = dst
			approx += int64(cap(dst)) * 4
		default:
			approx += int64(cap(values)) * 8
			g.int64s = values[:n:n]
		}
	}
	if n := len(valid); n > 0 {
		approx += int64(cap(valid))
		g.valid = valid[:n:n]
	}
	if n := len(missing); n > 0 {
		approx += int64(cap(missing))
		g.missing = missing[:n:n]
	}
	g.approxBytes = approx
	return g
}

// newColumnBlockCachedUint32Granule constructs a compact integer granule
// directly from uint32 dictionary codes without allocating an intermediate
// []int64 slice. Always copies from codes so the caller may reuse codes.
func newColumnBlockCachedUint32Granule(codes []uint32, valid, missing []bool) *columnBlockCachedGranule {
	return newColumnBlockCachedUint32GranuleWithPolicy(codes, valid, missing, true)
}

func newColumnBlockCachedUint32GranuleWithPolicy(codes []uint32, valid, missing []bool, compact32 bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnInt64,
		rows: len(codes),
	}
	approx := columnBlockCacheGranuleOverheadBytes
	if n := len(codes); n > 0 {
		maxV := codes[0]
		_ = codes[n-1]
		i := 1
		for ; i+3 < n; i += 4 {
			if c := codes[i]; c > maxV {
				maxV = c
			}
			if c := codes[i+1]; c > maxV {
				maxV = c
			}
			if c := codes[i+2]; c > maxV {
				maxV = c
			}
			if c := codes[i+3]; c > maxV {
				maxV = c
			}
		}
		for ; i < n; i++ {
			if c := codes[i]; c > maxV {
				maxV = c
			}
		}
		switch {
		case maxV <= math.MaxInt8:
			dst := make([]int8, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = int8(codes[j])
				dst[j+1] = int8(codes[j+1])
				dst[j+2] = int8(codes[j+2])
				dst[j+3] = int8(codes[j+3])
			}
			for ; j < n; j++ {
				dst[j] = int8(codes[j])
			}
			g.int8s = dst
			approx += int64(cap(dst))
		case maxV <= math.MaxInt16:
			dst := make([]int16, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = int16(codes[j])
				dst[j+1] = int16(codes[j+1])
				dst[j+2] = int16(codes[j+2])
				dst[j+3] = int16(codes[j+3])
			}
			for ; j < n; j++ {
				dst[j] = int16(codes[j])
			}
			g.int16s = dst
			approx += int64(cap(dst)) * 2
		case compact32 && maxV <= math.MaxInt32:
			dst := make([]int32, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = int32(codes[j])
				dst[j+1] = int32(codes[j+1])
				dst[j+2] = int32(codes[j+2])
				dst[j+3] = int32(codes[j+3])
			}
			for ; j < n; j++ {
				dst[j] = int32(codes[j])
			}
			g.int32s = dst
			approx += int64(cap(dst)) * 4
		case compact32:
			dst := make([]uint32, n)
			copy(dst, codes)
			g.uint32s = dst
			approx += int64(cap(dst)) * 4
		default:
			dst := make([]int64, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = int64(codes[j])
				dst[j+1] = int64(codes[j+1])
				dst[j+2] = int64(codes[j+2])
				dst[j+3] = int64(codes[j+3])
			}
			for ; j < n; j++ {
				dst[j] = int64(codes[j])
			}
			g.int64s = dst
			approx += int64(cap(dst)) * 8
		}
	}
	if n := len(valid); n > 0 {
		approx += int64(cap(valid))
		g.valid = valid[:n:n]
	}
	if n := len(missing); n > 0 {
		approx += int64(cap(missing))
		g.missing = missing[:n:n]
	}
	g.approxBytes = approx
	return g
}

// newColumnBlockCachedDictCodesGranule constructs a cached granule for
// dictionary-encoded string codes. Whenever all values fit in [0, MaxUint32],
// it ALWAYS stores directly as uint32s (4B/row, never int8/int16/int32, and
// regardless of shouldCompact32Bit()) so callers opting in to AcceptDictCodesU32
// can borrow []uint32 zero-copy with zero widening. Falls back to int64s only
// when any value is < 0 or > math.MaxUint32.
func newColumnBlockCachedDictCodesGranule(values []int64, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnInt64,
		rows: len(values),
	}
	approx := columnBlockCacheGranuleOverheadBytes
	if n := len(values); n > 0 {
		minV, maxV := values[0], values[0]
		_ = values[n-1]
		i := 1
		for ; i+3 < n; i += 4 {
			v0, v1, v2, v3 := values[i], values[i+1], values[i+2], values[i+3]
			if v0 < minV {
				minV = v0
			}
			if v0 > maxV {
				maxV = v0
			}
			if v1 < minV {
				minV = v1
			}
			if v1 > maxV {
				maxV = v1
			}
			if v2 < minV {
				minV = v2
			}
			if v2 > maxV {
				maxV = v2
			}
			if v3 < minV {
				minV = v3
			}
			if v3 > maxV {
				maxV = v3
			}
		}
		for ; i < n; i++ {
			v := values[i]
			if v < minV {
				minV = v
			}
			if v > maxV {
				maxV = v
			}
		}
		if minV >= 0 && maxV <= math.MaxUint32 {
			dst := make([]uint32, n)
			_ = dst[n-1]
			j := 0
			for ; j+3 < n; j += 4 {
				dst[j] = uint32(values[j])
				dst[j+1] = uint32(values[j+1])
				dst[j+2] = uint32(values[j+2])
				dst[j+3] = uint32(values[j+3])
			}
			for ; j < n; j++ {
				dst[j] = uint32(values[j])
			}
			g.uint32s = dst[:n:n]
			approx += int64(cap(dst)) * 4
		} else {
			approx += int64(cap(values)) * 8
			g.int64s = values[:n:n]
		}
	}
	if n := len(valid); n > 0 {
		approx += int64(cap(valid))
		g.valid = valid[:n:n]
	}
	if n := len(missing); n > 0 {
		approx += int64(cap(missing))
		g.missing = missing[:n:n]
	}
	g.approxBytes = approx
	return g
}

// newColumnBlockCachedDictCodesFromUint32Granule constructs a cached granule
// directly from uint32 dictionary codes, always storing native uint32s (4B/row)
// so AcceptDictCodesU32 scans borrow []uint32 zero-copy. When takeOwnership is
// false, codes are copied so the caller may reuse the source scratch slice.
func newColumnBlockCachedDictCodesFromUint32Granule(codes []uint32, valid, missing []bool, takeOwnership bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnInt64,
		rows: len(codes),
	}
	approx := columnBlockCacheGranuleOverheadBytes
	if n := len(codes); n > 0 {
		if takeOwnership {
			approx += int64(cap(codes)) * 4
			g.uint32s = codes[:n:n]
		} else {
			dst := make([]uint32, n)
			copy(dst, codes)
			g.uint32s = dst[:n:n]
			approx += int64(cap(dst)) * 4
		}
	}
	if n := len(valid); n > 0 {
		approx += int64(cap(valid))
		g.valid = valid[:n:n]
	}
	if n := len(missing); n > 0 {
		approx += int64(cap(missing))
		g.missing = missing[:n:n]
	}
	g.approxBytes = approx
	return g
}

func newColumnBlockCachedFloat64Granule(values []float64, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnFloat64,
		rows: len(values),
	}
	approx := columnBlockCacheGranuleOverheadBytes
	if n := len(values); n > 0 {
		approx += int64(cap(values)) * 8
		g.float64s = values[:n:n]
	}
	if n := len(valid); n > 0 {
		approx += int64(cap(valid))
		g.valid = valid[:n:n]
	}
	if n := len(missing); n > 0 {
		approx += int64(cap(missing))
		g.missing = missing[:n:n]
	}
	g.approxBytes = approx
	return g
}

func newColumnBlockCachedBoolGranule(values []bool, valid, missing []bool) *columnBlockCachedGranule {
	g := &columnBlockCachedGranule{
		kind: ProjectedColumnBool,
		rows: len(values),
	}
	approx := columnBlockCacheGranuleOverheadBytes
	if n := len(values); n > 0 {
		approx += int64(cap(values))
		g.bools = values[:n:n]
	}
	if n := len(valid); n > 0 {
		approx += int64(cap(valid))
		g.valid = valid[:n:n]
	}
	if n := len(missing); n > 0 {
		approx += int64(cap(missing))
		g.missing = missing[:n:n]
	}
	g.approxBytes = approx
	return g
}

// columnBlockCacheSlot is 100% pointer-free metadata for a single arena slot
// forming an intrusive doubly-linked LRU list (or free list when !inUse).
// Because it contains zero pointers, Go allocates the slots slice in a noscan
// span and LRU updates emit zero GC write barriers.
type columnBlockCacheSlot struct {
	key        columnBlockCompactKey
	bytes      int64
	lastAccess uint64
	moveSeq    uint64
	prev       int32 // -1 = none
	next       int32 // -1 = none (also free-list next when !inUse)
	inUse      bool
}

type columnBlockCachePayload struct {
	dict    *columnBlockCachedDict
	granule *columnBlockCachedGranule
}

type columnBlockCacheShard struct {
	mu            sync.Mutex
	entries       map[columnBlockCompactKey]int32 // noscan map (0 pointers)
	slots         []columnBlockCacheSlot          // noscan arena (0 pointers)
	payloads      []columnBlockCachePayload       // parallel payload pointers (cleared on evict/free)
	head          int32                           // MRU slot index, or -1
	tail          int32                           // LRU slot index, or -1
	freeHead      int32                           // free-list head slot index, or -1
	usedBytes     int64
	dictHits      uint64
	dictMisses    uint64
	granuleHits   uint64
	granuleMisses uint64
	lruMoveGen    uint64        // monotonic per-shard LRU reorder counter under mu
	tailAccess    atomic.Uint64 // lastAccess of shard.tail (0 when empty)
	admitSeq      atomic.Uint64 // incremented under mu on entry insert/replace/growth
	dictEntries   atomic.Int32  // resident dictionary entries in this shard
	_             [36]byte      // prevent false sharing between adjacent shards
}

func (s *columnBlockCacheShard) updateTailAccessLocked() {
	if s.tail == columnBlockCacheNoIdx {
		s.tailAccess.Store(0)
	} else {
		s.tailAccess.Store(s.slots[s.tail].lastAccess)
	}
}

func (s *columnBlockCacheShard) allocSlotLocked() int32 {
	if s.freeHead != columnBlockCacheNoIdx {
		idx := s.freeHead
		s.freeHead = s.slots[idx].next
		s.slots[idx] = columnBlockCacheSlot{
			prev:  columnBlockCacheNoIdx,
			next:  columnBlockCacheNoIdx,
			inUse: true,
		}
		return idx
	}
	idx := int32(len(s.slots))
	s.slots = append(s.slots, columnBlockCacheSlot{
		prev:  columnBlockCacheNoIdx,
		next:  columnBlockCacheNoIdx,
		inUse: true,
	})
	s.payloads = append(s.payloads, columnBlockCachePayload{})
	return idx
}

func (s *columnBlockCacheShard) freeSlotLocked(idx int32) {
	s.payloads[idx] = columnBlockCachePayload{}
	s.slots[idx] = columnBlockCacheSlot{
		prev:  columnBlockCacheNoIdx,
		next:  s.freeHead,
		inUse: false,
	}
	s.freeHead = idx
}

func (s *columnBlockCacheShard) pushFrontLocked(idx int32) {
	s.lruMoveGen++
	s.slots[idx].moveSeq = s.lruMoveGen
	s.slots[idx].prev = columnBlockCacheNoIdx
	s.slots[idx].next = s.head
	if s.head != columnBlockCacheNoIdx {
		s.slots[s.head].prev = idx
	} else {
		s.tail = idx
		s.tailAccess.Store(s.slots[idx].lastAccess)
	}
	s.head = idx
}

func (s *columnBlockCacheShard) removeLocked(idx int32) {
	prev := s.slots[idx].prev
	next := s.slots[idx].next
	if prev != columnBlockCacheNoIdx {
		s.slots[prev].next = next
	} else {
		s.head = next
	}
	if next != columnBlockCacheNoIdx {
		s.slots[next].prev = prev
	} else {
		s.tail = prev
		s.updateTailAccessLocked()
	}
	s.slots[idx].prev = columnBlockCacheNoIdx
	s.slots[idx].next = columnBlockCacheNoIdx
}

// removeLockedNoTailUpdate unlinks idx without storing to s.tailAccess.
// Callers MUST invoke s.updateTailAccessLocked() before releasing s.mu.
func (s *columnBlockCacheShard) removeLockedNoTailUpdate(idx int32) {
	prev := s.slots[idx].prev
	next := s.slots[idx].next
	if prev != columnBlockCacheNoIdx {
		s.slots[prev].next = next
	} else {
		s.head = next
	}
	if next != columnBlockCacheNoIdx {
		s.slots[next].prev = prev
	} else {
		s.tail = prev
	}
	s.slots[idx].prev = columnBlockCacheNoIdx
	s.slots[idx].next = columnBlockCacheNoIdx
}

func (s *columnBlockCacheShard) moveToFrontLocked(idx int32, accessSeq uint64) {
	s.slots[idx].lastAccess = accessSeq
	if s.head == idx {
		if s.tail == idx {
			s.tailAccess.Store(accessSeq)
		}
		return
	}
	s.removeLocked(idx)
	s.pushFrontLocked(idx)
}

type columnBlockCacheStats struct {
	Hits             uint64
	Misses           uint64
	DictHits         uint64
	DictMisses       uint64
	GranuleHits      uint64
	GranuleMisses    uint64
	Evictions        uint64
	Invalidations    uint64
	RejectedOversize uint64
	ThrashSkipped    uint64
	ActiveEntries    int
	UsedBytes        int64
	MaxBytes         int64
}

// columnBlockColDictState tracks resident cached dictionary bytes and
// thrash-guard state for a single interned column ID. Lookups are lock-free;
// hot hits on non-saturated columns perform zero atomic writes.
type columnBlockColDictState struct {
	bytes       atomic.Int64
	entries     atomic.Int64
	saturated   atomic.Bool
	recentHits  atomic.Uint64
	thrashSkips atomic.Uint64
}

// columnBlockCache is a concurrency-safe, sharded, strictly byte-bounded LRU
// cache for immutable verified column-part artifacts (per-column decoded
// dictionaries and decoded column granules).
type columnBlockCache struct {
	shards    []columnBlockCacheShard
	shardMask uint64
	maxBytes  int64

	roots       columnBlockStringInterner
	namespaces  columnBlockStringInterner
	cols        columnBlockStringInterner
	pruneMu     sync.RWMutex
	pruneNeeded atomic.Bool

	colDictMu  sync.Mutex
	colDictMap atomic.Pointer[map[uint32]*columnBlockColDictState]

	// Hot global atomics isolated onto distinct 64-byte cache lines to prevent
	// MESI false sharing between concurrent lookups, admissions, and evictions.
	_              [56]byte
	usedBytes      atomic.Int64
	_              [56]byte
	residentBytes  atomic.Int64
	_              [56]byte
	evictHand      atomic.Uint64
	_              [56]byte
	accessClock    atomic.Uint64
	_              [56]byte
	lastMemCheckNS atomic.Int64
	_              [56]byte

	closed           atomic.Bool
	dictMisses       atomic.Uint64
	granuleMisses    atomic.Uint64
	evictions        atomic.Uint64
	invalidations    atomic.Uint64
	rejectedOversize atomic.Uint64
	thrashSkipped    atomic.Uint64

	// GOMEMLIMIT-aware adaptive cold-entry shedding state.
	trimLifeMu             sync.Mutex // guards closed vs trimWG.Add(1) so Close() never races WaitGroup.Add/Wait
	trimWG                 sync.WaitGroup
	trimRunning            atomic.Bool // single-flight gate serializing memSamples/hasTrimmed/lastTrimGCCycle and bg trim
	memSamples             [3]metrics.Sample
	lastTrimGCCycle        atomic.Uint64
	minNextTrimGCCycle     atomic.Uint64
	hasTrimmed             atomic.Bool
	memLimitFn             func() int64                                         // optional test hook; nil -> debug.SetMemoryLimit(-1)
	memUsageFn             func() (int64, uint64, bool)                         // optional test hook; nil -> runtime/metrics
	memTrimFloorCap        int64                                                // optional test hook; <= 0 -> columnBlockCacheMemTrimFloorMaxBytes
	testEvictColdPassHook  func(pass int)                                       // optional test hook called after each evictColdBytesChunk pass
	testEvictColdChunkFn   func(freed int64, inspected, locks int, incomp bool) // optional test hook called at end of each evictColdBytesChunk
	testTrimCASContendHook func(attempt int) bool                               // optional test hook returning true to simulate residentBytes CAS contention
}

const (
	columnBlockCacheMemCheckIntervalNS       int64 = int64(50 * time.Millisecond)
	columnBlockCacheMemHighWaterPct          int64 = 78
	columnBlockCacheMemTargetPct             int64 = 65
	columnBlockCacheMemTrimFloorLimitDiv     int64 = 16                                    // emergency trim retention cap: 6.25% of GOMEMLIMIT
	columnBlockCacheMemTrimFloorMaxBytes     int64 = defaultColumnBlockCacheMaxBytes64 / 4 // 384 MiB emergency retention ceiling
	columnBlockCacheForegroundMaxPasses            = 64                                    // max watermark passes on foreground query path
	columnBlockCacheForegroundMaxEvicts            = 512                                   // max entries evicted synchronously on foreground query path
	columnBlockCacheForegroundMaxInspections       = 512                                   // max candidate slots inspected synchronously on foreground query path
	columnBlockCacheForegroundMaxShardLocks        = 64                                    // max shard mutex acquisitions synchronously on foreground query path
	columnBlockCacheBackgroundMaxInspections       = 4096                                  // max candidate slots inspected per background chunk before yielding/rechecking
	columnBlockCacheBackgroundMaxShardLocks        = 256                                   // max shard mutex acquisitions per background chunk before yielding/rechecking
	columnBlockCacheMaxEvictsPerShardLock          = 64                                    // max entries evicted per shard mutex acquisition
	columnBlockCacheMaxOversizedSkipsPerLock       = 64                                    // max oversized/floor-blocked entries skipped per shard mutex acquisition
	columnBlockCacheMaxNoProgressPasses            = 64                                    // max non-advancing watermark passes without freeing any bytes
	columnBlockCacheMaxCursorResetsNoFree          = 64                                    // safety bound if concurrent mutations repeatedly invalidate resume cursors
	columnBlockCacheMaxTrimCASRetries              = 8                                     // max residentBytes CAS retries while holding a shard mutex
	columnBlockCacheMaxContendedNoFreeChunks       = 16                                    // safety bound if continuous CAS contention or zero-free sweeps prevent progress across chunks
	columnBlockCacheMaxScanRestartsNoFree          = 16                                    // safety bound on zero-eviction scan restarts (e.g. under equal-size replacement churn)
)

func (c *columnBlockCache) memTrimFloorBytes(limit int64) int64 {
	if limit <= 0 {
		return 0
	}
	minFloor := c.maxBytes / 4
	// Keep emergency retention capped at min(GOMEMLIMIT/16, 384 MiB) so raising
	// normal cache budgets above the 1.5 GiB baseline or up to GOMEMLIMIT/2
	// never raises the memory-pressure shedding floor above the pre-scaling bound.
	if q := limit / columnBlockCacheMemTrimFloorLimitDiv; q < minFloor {
		minFloor = q
	}
	floorCap := c.memTrimFloorCap
	if floorCap <= 0 {
		floorCap = columnBlockCacheMemTrimFloorMaxBytes
	}
	if minFloor > floorCap {
		minFloor = floorCap
	}
	if minFloor < 0 {
		return 0
	}
	return minFloor
}

func (c *columnBlockCache) dictColSoftCap() int64 {
	return (c.maxBytes * 3) / 4
}

// shouldCompact32Bit reports whether cache occupancy is high enough (>= 65% of
// maxBytes) to compact 32-bit int32/uint32 columns (2x savings) in exchange
// for per-scan widening into worker scratch. Below 65%, int8 (8x) and int16
// (4x) still compact unconditionally while int32/uint32 stay zero-copy int64s
// to preserve L3 cache locality on hot scans.
func (c *columnBlockCache) shouldCompact32Bit() bool {
	if c == nil || c.maxBytes <= 0 {
		return false
	}
	thresh := (c.maxBytes/100)*65 + ((c.maxBytes%100)*65)/100
	return c.usedBytes.Load() >= thresh
}

func (c *columnBlockCache) lookupColDictState(colID uint32) *columnBlockColDictState {
	m := c.colDictMap.Load()
	if m == nil {
		return nil
	}
	return (*m)[colID]
}

func (c *columnBlockCache) getOrCreateColDictState(colID uint32) *columnBlockColDictState {
	if st := c.lookupColDictState(colID); st != nil {
		return st
	}
	c.colDictMu.Lock()
	defer c.colDictMu.Unlock()
	cur := c.colDictMap.Load()
	if cur != nil {
		if st, ok := (*cur)[colID]; ok {
			return st
		}
	}
	n := 0
	if cur != nil {
		n = len(*cur)
	}
	next := make(map[uint32]*columnBlockColDictState, n+1)
	if cur != nil {
		for k, v := range *cur {
			next[k] = v
		}
	}
	st := &columnBlockColDictState{}
	next[colID] = st
	c.colDictMap.Store(&next)
	return st
}

func (c *columnBlockCache) adjustColDictStateUsage(st *columnBlockColDictState, byteDelta, entryDelta int64) {
	if st == nil || (byteDelta == 0 && entryDelta == 0) {
		return
	}
	newBytes := st.bytes.Add(byteDelta)
	if entryDelta != 0 {
		st.entries.Add(entryDelta)
	}
	if byteDelta < 0 && st.saturated.Load() && newBytes <= c.dictColSoftCap()/2 {
		st.saturated.Store(false)
		st.recentHits.Store(0)
		st.thrashSkips.Store(0)
	}
}

func (c *columnBlockCache) pruneColDictStates(activeCols map[uint32]struct{}) {
	c.colDictMu.Lock()
	defer c.colDictMu.Unlock()
	cur := c.colDictMap.Load()
	if cur == nil || len(*cur) == 0 {
		return
	}
	kept := 0
	for colID, st := range *cur {
		_, active := activeCols[colID]
		if active || st.bytes.Load() > 0 {
			kept++
		}
	}
	if kept == len(*cur) {
		return
	}
	if kept == 0 {
		c.colDictMap.Store(nil)
		return
	}
	next := make(map[uint32]*columnBlockColDictState, kept)
	for colID, st := range *cur {
		_, active := activeCols[colID]
		if active || st.bytes.Load() > 0 {
			next[colID] = st
		}
	}
	c.colDictMap.Store(&next)
}

const cgroupMemoryUnlimitedSentinel int64 = 1 << 60 // >= 1 EiB treated as unlimited (cgroup v1 sentinel)

func parseCgroupMemoryLimitBytes(raw string) int64 {
	s := strings.TrimSpace(raw)
	if s == "" || strings.EqualFold(s, "max") {
		return 0
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || v >= cgroupMemoryUnlimitedSentinel {
		return 0
	}
	return v
}

func detectCgroupMemoryLimitBytesWithReader(readFile func(string) ([]byte, error)) int64 {
	if readFile == nil {
		return 0
	}
	var minLimit int64
	consider := func(p string) {
		data, err := readFile(p)
		if err != nil {
			return
		}
		if v := parseCgroupMemoryLimitBytes(string(data)); v > 0 {
			if minLimit == 0 || v < minLimit {
				minLimit = v
			}
		}
	}

	// Standard container root cgroup v2 and v1 paths.
	consider("/sys/fs/cgroup/memory.max")
	consider("/sys/fs/cgroup/memory/memory.limit_in_bytes")

	// Also inspect /proc/self/cgroup for nested cgroup v2 / v1 hierarchies
	// (e.g., systemd slices or non-namespaced containers).
	if raw, err := readFile("/proc/self/cgroup"); err == nil {
		for _, line := range strings.Split(string(raw), "\n") {
			parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
			if len(parts) != 3 {
				continue
			}
			ctrl, rel := parts[1], strings.TrimSpace(parts[2])
			if rel == "" || rel == "/" {
				continue
			}
			if parts[0] == "0" && ctrl == "" {
				// cgroup v2 unified hierarchy: walk up from rel to root.
				cur := path.Clean("/" + rel)
				for cur != "/" && cur != "." {
					consider(path.Join("/sys/fs/cgroup", cur, "memory.max"))
					next := path.Dir(cur)
					if next == cur {
						break
					}
					cur = next
				}
			} else if ctrl == "memory" || strings.Contains(","+ctrl+",", ",memory,") {
				// cgroup v1 memory controller: walk up from rel to root.
				cur := path.Clean("/" + rel)
				for cur != "/" && cur != "." {
					consider(path.Join("/sys/fs/cgroup/memory", cur, "memory.limit_in_bytes"))
					next := path.Dir(cur)
					if next == cur {
						break
					}
					cur = next
				}
			}
		}
	}
	return minLimit
}

func detectCgroupMemoryLimitBytes() int64 {
	return detectCgroupMemoryLimitBytesWithReader(os.ReadFile)
}

func resolveEffectiveHostMemoryBytes(hostMemBytes, cgroupLimitBytes int64) int64 {
	if cgroupLimitBytes > 0 && cgroupLimitBytes < cgroupMemoryUnlimitedSentinel {
		if hostMemBytes <= 0 || cgroupLimitBytes < hostMemBytes {
			return cgroupLimitBytes
		}
	}
	return hostMemBytes
}

func detectEffectiveHostMemoryBytes() int64 {
	return resolveEffectiveHostMemoryBytes(detectHostMemoryBytes(), detectCgroupMemoryLimitBytes())
}

func resolveDefaultColumnBlockCacheMaxBytesWithInputs(hostMemBytes, goMemLimitBytes int64) int64 {
	if strconv.IntSize < 64 {
		return defaultColumnBlockCacheMaxBytes32
	}
	budget := defaultColumnBlockCacheMaxBytes64
	switch {
	case hostMemBytes >= defaultColumnBlockCacheRampEndHostBytes:
		// 12 GiB+ hosts scale smoothly at host/3 up to the 64 GiB ceiling
		// (e.g. 12 GiB -> 4 GiB, 30.74 GiB -> 10.25 GiB, 384 GiB -> 64 GiB).
		budget = hostMemBytes / 3
		if budget > defaultColumnBlockCacheScaledMaxBytes {
			budget = defaultColumnBlockCacheScaledMaxBytes
		}
	case hostMemBytes > defaultColumnBlockCacheRampStartHostBytes:
		// Linearly bridge (6 GiB -> 1.5 GiB) to (12 GiB -> 4 GiB = 12 GiB / 3)
		// with slope (2.5 GiB / 6 GiB) = 5/12 so there is no budget cliff at
		// intermediate host/container sizes. delta < 6 GiB so delta*5 cannot overflow.
		delta := hostMemBytes - defaultColumnBlockCacheRampStartHostBytes
		budget = defaultColumnBlockCacheMaxBytes64 + (delta*5)/12
	case hostMemBytes > 0:
		// Prevent small containers (e.g. 2-4 GiB cgroup limit) from inheriting
		// the 1.5 GiB baseline without GOMEMLIMIT set; reaches 1.5 GiB at 6 GiB.
		budget = hostMemBytes / 4
		if budget < defaultColumnBlockCacheMinBytes {
			budget = defaultColumnBlockCacheMinBytes
		}
	}
	if goMemLimitBytes >= 0 && goMemLimitBytes < math.MaxInt64 {
		// columnBlockCache stores pointer-free (noscan) buffers and enforces
		// GOMEMLIMIT-aware cold shedding (78% -> 65%) via maybeTrimForMemoryLimit,
		// so capping at GOMEMLIMIT/2 avoids trapping 32 GiB+ hosts below their
		// hot dictionary working set while keeping headroom for query scratch.
		// Go treats GOMEMLIMIT=0 as a valid finite soft limit (math.MaxInt64 is
		// the unset sentinel), so zero clamps to the 64 MiB floor.
		memLimitCap := goMemLimitBytes / 2
		if memLimitCap < defaultColumnBlockCacheMinBytes {
			memLimitCap = defaultColumnBlockCacheMinBytes
		}
		if budget > memLimitCap {
			budget = memLimitCap
		}
	}
	return budget
}

func defaultColumnBlockCacheMaxBytes() int64 {
	return resolveDefaultColumnBlockCacheMaxBytesWithInputs(detectEffectiveHostMemoryBytes(), debug.SetMemoryLimit(-1))
}

func columnBlockCacheMaxBytesFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv(columnBlockCacheEnvMB))
	if raw == "" {
		return defaultColumnBlockCacheMaxBytes()
	}
	mb, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || mb < 0 {
		return defaultColumnBlockCacheMaxBytes()
	}
	if mb == 0 {
		return 0
	}
	const maxMB = math.MaxInt64 >> 20
	if mb > maxMB {
		mb = maxMB
	}
	return mb << 20
}

func columnBlockCacheShardCountForProcs(maxBytes int64, procs int) int {
	switch {
	case maxBytes >= 128<<20:
		if procs < 1 {
			procs = 1
		}
		target := procs * 2
		shards := columnBlockCacheMinShards
		if target >= columnBlockCacheMaxShards {
			shards = columnBlockCacheMaxShards
		} else if target > shards {
			shards = 1 << bits.Len(uint(target-1))
		}
		// Keep at least 1 MiB per shard so moderate budgets do not over-fragment.
		maxForBudget := columnBlockCacheMaxShards
		for maxForBudget > columnBlockCacheMinShards && int64(maxForBudget)<<20 > maxBytes {
			maxForBudget >>= 1
		}
		if shards > maxForBudget {
			shards = maxForBudget
		}
		return shards
	case maxBytes >= 64<<20:
		return 64
	case maxBytes >= 16<<20:
		return 16
	case maxBytes >= 1<<20:
		return 4
	default:
		return 1
	}
}

func columnBlockCacheShardCount(maxBytes int64) int {
	return columnBlockCacheShardCountForProcs(maxBytes, runtime.GOMAXPROCS(0))
}

func newColumnBlockCache(maxBytes int64) *columnBlockCache {
	if maxBytes < 0 {
		maxBytes = 0
	}
	return newColumnBlockCacheWithShardCount(maxBytes, columnBlockCacheShardCount(maxBytes))
}

func newColumnBlockCacheWithShardCount(maxBytes int64, shardCount int) *columnBlockCache {
	if maxBytes < 0 {
		maxBytes = 0
	}
	if shardCount < 1 {
		shardCount = 1
	}
	if shardCount > columnBlockCacheMaxShards {
		shardCount = columnBlockCacheMaxShards
	}
	if shardCount&(shardCount-1) != 0 {
		shardCount = 1 << bits.Len(uint(shardCount-1))
		if shardCount > columnBlockCacheMaxShards {
			shardCount = columnBlockCacheMaxShards
		}
	}
	shards := make([]columnBlockCacheShard, shardCount)
	for i := range shards {
		shards[i].entries = make(map[columnBlockCompactKey]int32)
		shards[i].head = columnBlockCacheNoIdx
		shards[i].tail = columnBlockCacheNoIdx
		shards[i].freeHead = columnBlockCacheNoIdx
	}
	c := &columnBlockCache{
		shards:    shards,
		shardMask: uint64(shardCount - 1),
		maxBytes:  maxBytes,
		memSamples: [3]metrics.Sample{
			{Name: "/memory/classes/total:bytes"},
			{Name: "/memory/classes/heap/released:bytes"},
			{Name: "/gc/cycles/total:gc-cycles"},
		},
	}
	c.accessClock.Store(2)
	return c
}

var globalColumnBlockCache atomic.Pointer[columnBlockCache]

func init() {
	globalColumnBlockCache.Store(newColumnBlockCache(columnBlockCacheMaxBytesFromEnv()))
}

func refreshGlobalColumnBlockCacheForMemoryLimit() {
	want := columnBlockCacheMaxBytesFromEnv()
	cur := globalColumnBlockCache.Load()
	if cur == nil || cur.closed.Load() || cur.maxBytes == want {
		return
	}
	if cur.usedBytes.Load() == 0 {
		globalColumnBlockCache.CompareAndSwap(cur, newColumnBlockCache(want))
	}
}

func activeColumnBlockCache() *columnBlockCache {
	c := globalColumnBlockCache.Load()
	if c == nil || c.maxBytes <= 0 || c.closed.Load() {
		return nil
	}
	return c
}

func setGlobalColumnBlockCacheForTest(cache *columnBlockCache) func() {
	prev := globalColumnBlockCache.Swap(cache)
	return func() {
		globalColumnBlockCache.Store(prev)
	}
}

func (c *columnBlockCache) enabled() bool {
	return c != nil && c.maxBytes > 0 && !c.closed.Load()
}

func (c *columnBlockCache) internPartKey(part columnBlockPartKey) columnBlockCompactPartKey {
	return columnBlockCompactPartKey{
		rootID:           c.roots.intern(part.rootDir),
		namespaceID:      c.namespaces.intern(part.namespace),
		fileID:           part.fileID,
		verifiedChecksum: part.verifiedChecksum,
		offset:           part.offset,
		length:           part.length,
	}
}

func (c *columnBlockCache) lookupPartKey(part columnBlockPartKey) (columnBlockCompactPartKey, bool) {
	rootID, ok := c.roots.lookup(part.rootDir)
	if !ok {
		return columnBlockCompactPartKey{}, false
	}
	nsID, ok := c.namespaces.lookup(part.namespace)
	if !ok {
		return columnBlockCompactPartKey{}, false
	}
	return columnBlockCompactPartKey{
		rootID:           rootID,
		namespaceID:      nsID,
		fileID:           part.fileID,
		verifiedChecksum: part.verifiedChecksum,
		offset:           part.offset,
		length:           part.length,
	}, true
}

func (c *columnBlockCache) internCol(colName string) uint32 {
	return c.cols.intern(colName)
}

func (c *columnBlockCache) shardIndexCompact(key columnBlockCompactKey) int {
	if len(c.shards) == 1 {
		return 0
	}
	return int(hashColumnBlockCompactKey(key) & c.shardMask)
}

// nextInsertAccessSeq allocates a strictly increasing even timestamp (2k) for
// insertions/updates. Bit 0 is reserved for hits so an unsampled hit stamped
// with (accessClock.Load() | 1) is strictly newer than every prior insertion
// across all shards without executing an atomic RMW on every hit.
func (c *columnBlockCache) nextInsertAccessSeq() uint64 {
	return c.accessClock.Add(2)
}

func (c *columnBlockCache) sampledHitAccessSeq(hits uint64) uint64 {
	if hits&columnBlockCacheAccessClockSampleMask == 0 {
		return c.accessClock.Add(2) | 1
	}
	return c.accessClock.Load() | 1
}

func (c *columnBlockCache) lookupDictCompact(key columnBlockCompactKey, recordHit bool) (*columnBlockCachedDict, bool) {
	if !c.enabled() {
		return nil, false
	}
	if recordHit {
		c.maybeTrimForMemoryLimit()
	}
	shard := &c.shards[c.shardIndexCompact(key)]
	shard.mu.Lock()
	idx, ok := shard.entries[key]
	var dict *columnBlockCachedDict
	if ok {
		dict = shard.payloads[idx].dict
		if dict != nil {
			var seq uint64
			if recordHit {
				shard.dictHits++
				seq = c.sampledHitAccessSeq(shard.dictHits)
			} else {
				seq = c.accessClock.Load() | 1
			}
			shard.moveToFrontLocked(idx, seq)
		}
	}
	shard.mu.Unlock()
	if dict == nil {
		return nil, false
	}
	if recordHit {
		if st := c.lookupColDictState(key.colID); st != nil && st.saturated.Load() {
			st.recentHits.Add(1)
		}
	}
	return dict, true
}

func (c *columnBlockCache) shardIndexCompactWithPartHash(partHash uint64, key columnBlockCompactKey) int {
	if len(c.shards) == 1 {
		return 0
	}
	return int(hashColumnBlockCompactKeyWithPartPrefix(partHash, key) & c.shardMask)
}

func (c *columnBlockCache) getGranuleCompactWithPartHash(partHash uint64, key columnBlockCompactKey) (*columnBlockCachedGranule, bool) {
	shard := &c.shards[c.shardIndexCompactWithPartHash(partHash, key)]
	shard.mu.Lock()
	idx, ok := shard.entries[key]
	if ok {
		granule := shard.payloads[idx].granule
		if granule != nil {
			shard.granuleHits++
			shard.moveToFrontLocked(idx, c.sampledHitAccessSeq(shard.granuleHits))
			shard.mu.Unlock()
			return granule, true
		}
	}
	shard.granuleMisses++
	shard.mu.Unlock()
	return nil, false
}

// peekGranuleCompactWithPartHash returns a cached granule if resident without
// recording a miss when absent (used during part-column assembly promotion).
func (c *columnBlockCache) peekGranuleCompactWithPartHash(partHash uint64, key columnBlockCompactKey) (*columnBlockCachedGranule, bool) {
	shard := &c.shards[c.shardIndexCompactWithPartHash(partHash, key)]
	shard.mu.Lock()
	idx, ok := shard.entries[key]
	if ok {
		granule := shard.payloads[idx].granule
		if granule != nil {
			shard.mu.Unlock()
			return granule, true
		}
	}
	shard.mu.Unlock()
	return nil, false
}

func (c *columnBlockCache) getPartColCompactWithPartHash(partHash uint64, key columnBlockCompactKey) (*columnBlockCachedGranule, bool) {
	c.maybeTrimForMemoryLimit()
	shard := &c.shards[c.shardIndexCompactWithPartHash(partHash, key)]
	shard.mu.Lock()
	idx, ok := shard.entries[key]
	if ok {
		granule := shard.payloads[idx].granule
		if granule != nil {
			shard.granuleHits++
			shard.moveToFrontLocked(idx, c.sampledHitAccessSeq(shard.granuleHits))
			shard.mu.Unlock()
			return granule, true
		}
	}
	shard.granuleMisses++
	shard.mu.Unlock()
	return nil, false
}

func (c *columnBlockCache) peekPartColCompactWithPartHash(partHash uint64, key columnBlockCompactKey) (*columnBlockCachedGranule, bool) {
	shard := &c.shards[c.shardIndexCompactWithPartHash(partHash, key)]
	shard.mu.Lock()
	idx, ok := shard.entries[key]
	if ok {
		granule := shard.payloads[idx].granule
		if granule != nil {
			shard.granuleHits++
			shard.moveToFrontLocked(idx, c.sampledHitAccessSeq(shard.granuleHits))
			shard.mu.Unlock()
			return granule, true
		}
	}
	shard.mu.Unlock()
	return nil, false
}

func (c *columnBlockCache) putPartColCompact(key columnBlockCompactKey, entry *columnBlockCachedGranule) bool {
	if !c.enabled() || entry == nil {
		return false
	}
	key.kind = columnBlockCacheKindPartCol
	key.granuleIdx = 0
	return c.putEntryCompact(key, nil, entry, entry.approxBytes)
}

// deleteGranulesCompact removes individual per-granule entries for a column
// once superseded by a contiguous part-level column entry so the same column
// data is not double-stored in the cache budget.
func (c *columnBlockCache) deleteGranulesCompact(partHash uint64, compactPart columnBlockCompactPartKey, colID uint32, numBlocks int) {
	if freed := c.deleteGranulesCompactUnaccounted(partHash, compactPart, colID, numBlocks); freed > 0 {
		c.usedBytes.Add(-freed)
	}
}

func (c *columnBlockCache) deleteGranulesCompactUnaccounted(partHash uint64, compactPart columnBlockCompactPartKey, colID uint32, numBlocks int) int64 {
	if !c.enabled() || numBlocks <= 0 {
		return 0
	}
	key := columnBlockCompactKey{
		part:  compactPart,
		colID: colID,
		kind:  columnBlockCacheKindGranule,
	}
	var totalFreed int64
	for bi := 0; bi < numBlocks; bi++ {
		key.granuleIdx = int32(bi)
		shard := &c.shards[c.shardIndexCompactWithPartHash(partHash, key)]
		shard.mu.Lock()
		if idx, exists := shard.entries[key]; exists {
			b := shard.slots[idx].bytes
			shard.removeLocked(idx)
			delete(shard.entries, key)
			shard.freeSlotLocked(idx)
			shard.usedBytes -= b
			c.residentBytes.Add(-b)
			totalFreed += b
		}
		shard.mu.Unlock()
	}
	return totalFreed
}

func (c *columnBlockCache) residentGranuleBytesCompact(partHash uint64, compactPart columnBlockCompactPartKey, colID uint32, numBlocks int) int64 {
	if !c.enabled() || numBlocks <= 0 {
		return 0
	}
	key := columnBlockCompactKey{
		part:  compactPart,
		colID: colID,
		kind:  columnBlockCacheKindGranule,
	}
	var total int64
	for bi := 0; bi < numBlocks; bi++ {
		key.granuleIdx = int32(bi)
		shard := &c.shards[c.shardIndexCompactWithPartHash(partHash, key)]
		shard.mu.Lock()
		if idx, exists := shard.entries[key]; exists {
			total += shard.slots[idx].bytes
		}
		shard.mu.Unlock()
	}
	return total
}

// promotePartColCompact replaces resident per-granule entries for a column with
// a single contiguous part-level column entry, reserving only the net byte
// increase over the resident granules so unrelated cache entries are not
// evicted for temporary double-counting. If admission fails before removal,
// resident granules remain intact.
func (c *columnBlockCache) promotePartColCompact(
	partHash uint64,
	compactPart columnBlockCompactPartKey,
	colID uint32,
	numBlocks int,
	entry *columnBlockCachedGranule,
) bool {
	if !c.enabled() || entry == nil || c.closed.Load() {
		return false
	}
	entryBytes := entry.approxBytes
	if entryBytes <= 0 || entryBytes > c.maxBytes {
		return false
	}
	partColKey := columnBlockCompactKey{
		part:       compactPart,
		colID:      colID,
		kind:       columnBlockCacheKindPartCol,
		granuleIdx: 0,
	}
	targetIdx := c.shardIndexCompactWithPartHash(partHash, partColKey)
	target := &c.shards[targetIdx]

	residentBytes := c.residentGranuleBytesCompact(partHash, compactPart, colID, numBlocks)
	netNeed := entryBytes - residentBytes
	if netNeed < 0 {
		netNeed = 0
	}
	if netNeed > 0 && !c.reserveBytesWithOpts(netNeed, targetIdx, nil, 0) {
		return false
	}

	freed := c.deleteGranulesCompactUnaccounted(partHash, compactPart, colID, numBlocks)
	remainder := entryBytes - netNeed - freed
	if remainder > 0 {
		if !c.reserveBytesWithOpts(remainder, targetIdx, nil, 0) {
			if release := netNeed + freed; release > 0 {
				c.usedBytes.Add(-release)
			}
			return false
		}
	} else if remainder < 0 {
		c.usedBytes.Add(remainder)
	}

	target.mu.Lock()
	if c.closed.Load() {
		target.mu.Unlock()
		c.usedBytes.Add(-entryBytes)
		return false
	}
	if idx, exists := target.entries[partColKey]; exists {
		oldBytes := target.slots[idx].bytes
		target.payloads[idx] = columnBlockCachePayload{granule: entry}
		target.slots[idx].bytes = entryBytes
		target.usedBytes += entryBytes - oldBytes
		c.residentBytes.Add(entryBytes - oldBytes)
		c.usedBytes.Add(-oldBytes)
		target.moveToFrontLocked(idx, c.nextInsertAccessSeq())
		target.admitSeq.Add(1)
		target.mu.Unlock()
		return true
	}
	idx := target.allocSlotLocked()
	target.slots[idx].key = partColKey
	target.slots[idx].bytes = entryBytes
	target.slots[idx].lastAccess = c.nextInsertAccessSeq()
	target.payloads[idx] = columnBlockCachePayload{granule: entry}
	target.pushFrontLocked(idx)
	target.entries[partColKey] = idx
	target.usedBytes += entryBytes
	c.residentBytes.Add(entryBytes)
	target.admitSeq.Add(1)
	target.mu.Unlock()
	return true
}

// deleteDictModeCompact removes a superseded dictionary mode entry (for
// example, ValuesByCode after upgrading to ValuesByCode|Forward) so its arena
// and offset bytes are not double-counted in UsedBytes or colDictState.
func (c *columnBlockCache) deleteDictModeCompact(compactPart columnBlockCompactPartKey, colID uint32, mode uint8) {
	if !c.enabled() || mode == 0 {
		return
	}
	key := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: mode,
	}
	shard := &c.shards[c.shardIndexCompact(key)]
	var freed int64
	shard.mu.Lock()
	if idx, exists := shard.entries[key]; exists {
		freed = shard.slots[idx].bytes
		shard.removeLocked(idx)
		delete(shard.entries, key)
		shard.freeSlotLocked(idx)
		shard.usedBytes -= freed
		c.residentBytes.Add(-freed)
		shard.dictEntries.Add(-1)
		c.adjustColDictStateUsage(c.lookupColDictState(colID), -freed, -1)
	}
	shard.mu.Unlock()
	if freed > 0 {
		c.usedBytes.Add(-freed)
	}
}

func (c *columnBlockCache) getGranuleCompact(key columnBlockCompactKey) (*columnBlockCachedGranule, bool) {
	if !c.enabled() || key.granuleIdx < 0 {
		return nil, false
	}
	return c.getGranuleCompactWithPartHash(hashColumnBlockPartPrefix(key.part), key)
}

func (c *columnBlockCache) getDict(part columnBlockPartKey, colName string, mode uint8) (*columnBlockCachedDict, bool) {
	if !c.enabled() || mode == 0 {
		return nil, false
	}
	compactPart, ok := c.lookupPartKey(part)
	if !ok {
		c.dictMisses.Add(1)
		return nil, false
	}
	colID, ok := c.cols.lookup(colName)
	if !ok {
		c.dictMisses.Add(1)
		return nil, false
	}
	return c.getDictCompact(compactPart, colID, mode)
}

func (c *columnBlockCache) getDictCompact(compactPart columnBlockCompactPartKey, colID uint32, mode uint8) (*columnBlockCachedDict, bool) {
	if !c.enabled() || mode == 0 {
		return nil, false
	}
	key := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: mode,
	}
	if dict, ok := c.lookupDictCompact(key, true); ok {
		return dict, true
	}
	// If only ValuesByCode or only Forward was requested, reuse an already-cached
	// ValuesByCode|Forward superset entry to avoid redundant decompression.
	if mode == columnBlockDictModeValuesByCode || mode == columnBlockDictModeForward {
		supersetKey := key
		supersetKey.dictMode = columnBlockDictModeValuesByCode | columnBlockDictModeForward
		if dict, ok := c.lookupDictCompact(supersetKey, true); ok {
			return dict, true
		}
	}
	c.dictMisses.Add(1)
	return nil, false
}

// lookupDictFlatForUpgrade checks if a flat ValuesByCode entry is already
// cached for (part, colName) so a caller needing Forward can build the map
// in memory without re-decompressing the dictionary section.
func (c *columnBlockCache) lookupDictFlatForUpgrade(part columnBlockPartKey, colName string) (*columnBlockCachedDict, bool) {
	if !c.enabled() {
		return nil, false
	}
	compactPart, ok := c.lookupPartKey(part)
	if !ok {
		return nil, false
	}
	colID, ok := c.cols.lookup(colName)
	if !ok {
		return nil, false
	}
	return c.lookupDictFlatForUpgradeCompact(compactPart, colID)
}

func (c *columnBlockCache) lookupDictFlatForUpgradeCompact(compactPart columnBlockCompactPartKey, colID uint32) (*columnBlockCachedDict, bool) {
	if !c.enabled() {
		return nil, false
	}
	key := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: columnBlockDictModeValuesByCode,
	}
	return c.lookupDictCompact(key, false)
}

func (c *columnBlockCache) putDict(part columnBlockPartKey, colName string, mode uint8, dict *columnBlockCachedDict) bool {
	if !c.enabled() || dict == nil || mode == 0 {
		return false
	}
	c.pruneMu.RLock()
	ok := c.putDictCompact(c.internPartKey(part), c.internCol(colName), mode, dict)
	c.pruneMu.RUnlock()
	c.maybePruneUnusedInterners()
	return ok
}

func (c *columnBlockCache) putDictCompact(compactPart columnBlockCompactPartKey, colID uint32, mode uint8, dict *columnBlockCachedDict) bool {
	if !c.enabled() || dict == nil || mode == 0 {
		return false
	}
	key := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: mode,
	}
	return c.putEntryCompact(key, dict, nil, dict.approxBytes)
}

var columnBlockDictRuneLensSearchModes = [...]uint8{
	columnBlockDictModeValuesByCode,
	columnBlockDictModeValuesByCode | columnBlockDictModeForward,
	columnBlockDictModeValuesByCode | columnBlockDictModeReverse,
	columnBlockDictModeValuesByCode | columnBlockDictModeForward | columnBlockDictModeReverse,
}

// getOrBuildDictRuneLensCompact returns the cached pointer-free []uint32
// per-code UTF-8 rune length table for a valid-UTF8 non-ASCII dictionary.
// Repeated hot calls take a single lock-free atomic pointer load (0 allocs).
// On first build, the exact byte weight (4 * len(lens)) is reserved from the
// cache budget and added to the dictionary's cache slot before publication; if
// the budget cannot accommodate the table (or the dict was concurrently
// evicted), the computed slice is returned without attaching unaccounted bytes
// to the cache.
func (c *columnBlockCache) getOrBuildDictRuneLensCompact(
	compactPart columnBlockCompactPartKey,
	colID uint32,
	d *columnBlockCachedDict,
) []uint32 {
	if d == nil || d.allASCII || d.validUTF8.Load() == columnBlockDictUTF8Invalid {
		return nil
	}
	if p := d.runeLens.Load(); p != nil {
		return *p
	}
	lens := d.computeRuneLens()
	if len(lens) == 0 {
		return nil
	}
	if !c.enabled() {
		if d.runeLens.CompareAndSwap(nil, &lens) {
			return lens
		}
		if p := d.runeLens.Load(); p != nil {
			return *p
		}
		return lens
	}
	extraBytes := int64(len(lens)) * 4
	if extraBytes <= 0 || extraBytes > c.maxBytes {
		return lens
	}
	baseKey := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: columnBlockDictModeValuesByCode,
	}
	preferredShard := c.shardIndexCompact(baseKey)
	if len(c.shards) > 1 {
		// Evict from an adjacent shard first to avoid evicting d itself when tight.
		preferredShard = (preferredShard + 1) & int(c.shardMask)
	}
	if !c.reserveBytesWithOpts(extraBytes, preferredShard, d, 0) {
		if p := d.runeLens.Load(); p != nil {
			return *p
		}
		return lens
	}
	colState := c.getOrCreateColDictState(colID)
	for _, mode := range columnBlockDictRuneLensSearchModes {
		k := baseKey
		k.dictMode = mode
		shard := &c.shards[c.shardIndexCompact(k)]
		shard.mu.Lock()
		if c.closed.Load() {
			shard.mu.Unlock()
			c.usedBytes.Add(-extraBytes)
			if p := d.runeLens.Load(); p != nil {
				return *p
			}
			return lens
		}
		if idx, exists := shard.entries[k]; exists && shard.payloads[idx].dict == d {
			if d.runeLens.CompareAndSwap(nil, &lens) {
				shard.slots[idx].bytes += extraBytes
				shard.usedBytes += extraBytes
				c.residentBytes.Add(extraBytes)
				shard.moveToFrontLocked(idx, c.nextInsertAccessSeq())
				shard.admitSeq.Add(1)
				c.adjustColDictStateUsage(colState, extraBytes, 0)
				shard.mu.Unlock()
				return lens
			}
			// Another goroutine won the CAS and accounted its bytes.
			shard.mu.Unlock()
			c.usedBytes.Add(-extraBytes)
			if p := d.runeLens.Load(); p != nil {
				return *p
			}
			return lens
		}
		shard.mu.Unlock()
	}
	// Dict is no longer resident in the cache; refund the byte reservation.
	c.usedBytes.Add(-extraBytes)
	if p := d.runeLens.Load(); p != nil {
		return *p
	}
	return lens
}

// isDictResidentCompact reports whether d is currently resident in c under any
// dictionary mode for (compactPart, colID) without modifying LRU state or
// triggering evictions.
func (c *columnBlockCache) isDictResidentCompact(
	compactPart columnBlockCompactPartKey,
	colID uint32,
	d *columnBlockCachedDict,
) bool {
	if !c.enabled() || d == nil {
		return false
	}
	baseKey := columnBlockCompactKey{
		part:  compactPart,
		colID: colID,
		kind:  columnBlockCacheKindDict,
	}
	for _, mode := range columnBlockDictRuneLensSearchModes {
		k := baseKey
		k.dictMode = mode
		shard := &c.shards[c.shardIndexCompact(k)]
		shard.mu.Lock()
		idx, exists := shard.entries[k]
		hit := exists && shard.payloads[idx].dict == d
		shard.mu.Unlock()
		if hit {
			return true
		}
	}
	return false
}

// getOrBuildDictXXH3HashesCompact returns the cached pointer-free []uint64
// per-code XXH3-64 hash table for a flat dictionary (empty string hashes to
// xxh3.Hash(nil) = 0x2d06800538d394c2). Repeated hot calls take a single
// lock-free atomic pointer load (0 allocs). On first build, the exact byte
// weight (8 * len(hashes)) is reserved from the cache budget and added to the
// dictionary's cache slot before publication. When the cache is enabled and d
// is rejected or no longer resident (or the hash table exceeds maxBytes), nil
// is returned immediately without allocating, hashing the full dictionary, or
// evicting hot cache entries so callers hash only surviving codes on demand.
func (c *columnBlockCache) getOrBuildDictXXH3HashesCompact(
	compactPart columnBlockCompactPartKey,
	colID uint32,
	d *columnBlockCachedDict,
) []uint64 {
	if d == nil {
		return nil
	}
	if p := d.xxh3Hashes.Load(); p != nil {
		return *p
	}
	if d.cacheRejected.Load() {
		return nil
	}
	n := d.count()
	if n <= 0 {
		return nil
	}
	if !c.enabled() {
		hashes := d.computeXXH3Hashes()
		if len(hashes) == 0 {
			return nil
		}
		if d.xxh3Hashes.CompareAndSwap(nil, &hashes) {
			return hashes
		}
		if p := d.xxh3Hashes.Load(); p != nil {
			return *p
		}
		return hashes
	}
	extraBytes := int64(n) * 8
	if extraBytes <= 0 || extraBytes > c.maxBytes {
		return nil
	}
	if !c.isDictResidentCompact(compactPart, colID, d) {
		return nil
	}
	hashes := d.computeXXH3Hashes()
	if len(hashes) == 0 {
		return nil
	}
	baseKey := columnBlockCompactKey{
		part:     compactPart,
		colID:    colID,
		kind:     columnBlockCacheKindDict,
		dictMode: columnBlockDictModeValuesByCode,
	}
	preferredShard := c.shardIndexCompact(baseKey)
	if len(c.shards) > 1 {
		// Evict from an adjacent shard first to avoid evicting d itself when tight.
		preferredShard = (preferredShard + 1) & int(c.shardMask)
	}
	if !c.reserveBytesWithOpts(extraBytes, preferredShard, d, 0) {
		if p := d.xxh3Hashes.Load(); p != nil {
			return *p
		}
		return hashes
	}
	colState := c.getOrCreateColDictState(colID)
	for _, mode := range columnBlockDictRuneLensSearchModes {
		k := baseKey
		k.dictMode = mode
		shard := &c.shards[c.shardIndexCompact(k)]
		shard.mu.Lock()
		if c.closed.Load() {
			shard.mu.Unlock()
			c.usedBytes.Add(-extraBytes)
			if p := d.xxh3Hashes.Load(); p != nil {
				return *p
			}
			return hashes
		}
		if idx, exists := shard.entries[k]; exists && shard.payloads[idx].dict == d {
			if d.xxh3Hashes.CompareAndSwap(nil, &hashes) {
				shard.slots[idx].bytes += extraBytes
				shard.usedBytes += extraBytes
				c.residentBytes.Add(extraBytes)
				shard.moveToFrontLocked(idx, c.nextInsertAccessSeq())
				shard.admitSeq.Add(1)
				c.adjustColDictStateUsage(colState, extraBytes, 0)
				shard.mu.Unlock()
				return hashes
			}
			// Another goroutine won the CAS and accounted its bytes.
			shard.mu.Unlock()
			c.usedBytes.Add(-extraBytes)
			if p := d.xxh3Hashes.Load(); p != nil {
				return *p
			}
			return hashes
		}
		shard.mu.Unlock()
	}
	// Dict is no longer resident in the cache; refund the byte reservation.
	c.usedBytes.Add(-extraBytes)
	if p := d.xxh3Hashes.Load(); p != nil {
		return *p
	}
	return hashes
}

func (c *columnBlockCache) getGranule(part columnBlockPartKey, colName string, granuleIdx int32) (*columnBlockCachedGranule, bool) {
	if !c.enabled() || granuleIdx < 0 {
		return nil, false
	}
	compactPart, ok := c.lookupPartKey(part)
	if !ok {
		c.granuleMisses.Add(1)
		return nil, false
	}
	colID, ok := c.cols.lookup(colName)
	if !ok {
		c.granuleMisses.Add(1)
		return nil, false
	}
	key := columnBlockCompactKey{
		part:       compactPart,
		colID:      colID,
		kind:       columnBlockCacheKindGranule,
		granuleIdx: granuleIdx,
	}
	return c.getGranuleCompact(key)
}

func (c *columnBlockCache) putGranule(part columnBlockPartKey, colName string, granuleIdx int32, granule *columnBlockCachedGranule) bool {
	if !c.enabled() || granule == nil || granuleIdx < 0 {
		return false
	}
	c.pruneMu.RLock()
	key := columnBlockCompactKey{
		part:       c.internPartKey(part),
		colID:      c.internCol(colName),
		kind:       columnBlockCacheKindGranule,
		granuleIdx: granuleIdx,
	}
	ok := c.putGranuleCompact(key, granule)
	c.pruneMu.RUnlock()
	c.maybePruneUnusedInterners()
	return ok
}

func (c *columnBlockCache) putGranuleCompact(key columnBlockCompactKey, granule *columnBlockCachedGranule) bool {
	if !c.enabled() || granule == nil || key.granuleIdx < 0 {
		return false
	}
	return c.putEntryCompact(key, nil, granule, granule.approxBytes)
}

func (c *columnBlockCache) putEntryCompact(
	key columnBlockCompactKey,
	dict *columnBlockCachedDict,
	granule *columnBlockCachedGranule,
	entryBytes int64,
) bool {
	if !c.enabled() || entryBytes <= 0 {
		return false
	}
	if entryBytes > c.maxBytes {
		c.rejectedOversize.Add(1)
		return false
	}
	c.maybeTrimForMemoryLimit()

	isDict := key.kind == columnBlockCacheKindDict
	var colState *columnBlockColDictState
	if isDict {
		// Pre-create per-column accounting state before publishing under target.mu
		// so any concurrent evictor/invalidator acquiring target.mu is guaranteed
		// to observe both the state and the published positive adjustment.
		colState = c.getOrCreateColDictState(key.colID)
	}
	targetIdx := c.shardIndexCompact(key)
	target := &c.shards[targetIdx]

	// Fast path: key already exists and fits within its existing byte slot.
	target.mu.Lock()
	if c.closed.Load() {
		target.mu.Unlock()
		return false
	}
	if idx, exists := target.entries[key]; exists {
		oldBytes := target.slots[idx].bytes
		if entryBytes <= oldBytes {
			delta := entryBytes - oldBytes
			target.payloads[idx] = columnBlockCachePayload{dict: dict, granule: granule}
			target.slots[idx].bytes = entryBytes
			target.usedBytes += delta
			c.residentBytes.Add(delta)
			c.usedBytes.Add(delta)
			target.moveToFrontLocked(idx, c.nextInsertAccessSeq())
			target.admitSeq.Add(1)
			if isDict {
				c.adjustColDictStateUsage(colState, delta, 0)
			}
			target.mu.Unlock()
			return true
		}
		// Remove old smaller entry before reserving space for the larger one.
		target.removeLocked(idx)
		delete(target.entries, key)
		target.freeSlotLocked(idx)
		target.usedBytes -= oldBytes
		c.residentBytes.Add(-oldBytes)
		c.usedBytes.Add(-oldBytes)
		if isDict {
			target.dictEntries.Add(-1)
			c.adjustColDictStateUsage(colState, -oldBytes, -1)
		}
		target.mu.Unlock()
	} else {
		target.mu.Unlock()
	}

	// High-cardinality dictionary thrash guard: when a single column's resident
	// dictionaries already approach the cache budget (>75%), skip admitting
	// additional cold misses for that column while its resident set is getting
	// hits, preserving both a high dictionary hit rate and headroom for
	// granules / other columns. If resident dicts stop receiving hits
	// (working-set shift), allow bounded same-column LRU replacement without
	// evicting granules or other columns.
	var probeOnlyCol uint32
	var probeColNeed int64
	if isDict && colState != nil {
		softCap := c.dictColSoftCap()
		colUsed := colState.bytes.Load()
		if colUsed > 0 && colUsed+entryBytes > softCap {
			colState.saturated.Store(true)
			window := uint64(colState.entries.Load())
			if window < 16 {
				window = 16
			}
			if colState.recentHits.Load() > 0 {
				if colState.thrashSkips.Add(1) >= window {
					colState.recentHits.Store(0)
					colState.thrashSkips.Store(0)
				}
				c.thrashSkipped.Add(1)
				return false
			}
			if colState.thrashSkips.Add(1) < window {
				c.thrashSkipped.Add(1)
				return false
			}
			colState.thrashSkips.Store(0)
			probeOnlyCol = key.colID
			probeColNeed = (colUsed + entryBytes) - softCap
		}
	}

	if probeOnlyCol != 0 {
		if probeColNeed > 0 {
			c.evictColDictBytes(probeColNeed, probeOnlyCol)
		}
		if !c.reserveBytesWithOpts(entryBytes, targetIdx, nil, probeOnlyCol) {
			c.thrashSkipped.Add(1)
			return false
		}
	} else if !c.reserveBytesWithOpts(entryBytes, targetIdx, nil, 0) {
		return false
	}

	target.mu.Lock()
	if c.closed.Load() {
		target.mu.Unlock()
		c.usedBytes.Add(-entryBytes)
		return false
	}
	if idx, exists := target.entries[key]; exists {
		// Another goroutine inserted the same key concurrently.
		oldBytes := target.slots[idx].bytes
		target.payloads[idx] = columnBlockCachePayload{dict: dict, granule: granule}
		target.slots[idx].bytes = entryBytes
		target.usedBytes += entryBytes - oldBytes
		c.residentBytes.Add(entryBytes - oldBytes)
		// entryBytes was already added by reserveBytes; release oldBytes.
		c.usedBytes.Add(-oldBytes)
		target.moveToFrontLocked(idx, c.nextInsertAccessSeq())
		target.admitSeq.Add(1)
		if isDict {
			c.adjustColDictStateUsage(colState, entryBytes-oldBytes, 0)
		}
		target.mu.Unlock()
		return true
	}
	idx := target.allocSlotLocked()
	target.slots[idx].key = key
	target.slots[idx].bytes = entryBytes
	target.slots[idx].lastAccess = c.nextInsertAccessSeq()
	target.payloads[idx] = columnBlockCachePayload{dict: dict, granule: granule}
	target.pushFrontLocked(idx)
	target.entries[key] = idx
	target.usedBytes += entryBytes
	c.residentBytes.Add(entryBytes)
	target.admitSeq.Add(1)
	if isDict {
		target.dictEntries.Add(1)
		c.adjustColDictStateUsage(colState, entryBytes, 1)
	}
	target.mu.Unlock()
	return true
}

func (c *columnBlockCache) reserveBytes(need int64, preferredShard int) bool {
	return c.reserveBytesWithOpts(need, preferredShard, nil, 0)
}

func (c *columnBlockCache) reserveBytesWithOpts(
	need int64,
	preferredShard int,
	skipDict *columnBlockCachedDict,
	onlyColDict uint32,
) bool {
	if need <= 0 || need > c.maxBytes || c.closed.Load() {
		return false
	}
	// Fast path: claim entire need from free headroom with a single CAS.
	const maxFastCAS = 8
	for casTry := 0; casTry < maxFastCAS; casTry++ {
		cur := c.usedBytes.Load()
		if cur+need > c.maxBytes {
			break
		}
		if c.usedBytes.CompareAndSwap(cur, cur+need) {
			return true
		}
	}

	// Credit-based reservation: accumulate evicted bytes directly into a
	// private reservation so concurrent small-entry inserters cannot steal
	// headroom out from under a large-entry (multi-MiB dict) inserter, and
	// concurrent evictors never over-evict each other's targets.
	var reserved int64
	deficit := need
	// Compute a fixed per-shard target chunk once from initial need so large
	// entries spread across ~4 shards instead of geometrically decaying into
	// 25-40 tiny shard locks.
	baseChunk := need / 4
	const minEvictChunk int64 = 256 << 10
	if baseChunk < minEvictChunk {
		baseChunk = minEvictChunk
	}

	const maxRetriesAfterRefund = 1
	refundRetries := 0
	maxPasses := len(c.shards)*2 + 4
	for pass := 0; pass < maxPasses && deficit > 0; pass++ {
		if c.closed.Load() {
			if reserved > 0 {
				c.usedBytes.Add(-reserved)
			}
			return false
		}
		// First absorb any currently free global headroom into our credit.
		for casTry := 0; casTry < 16 && deficit > 0; casTry++ {
			cur := c.usedBytes.Load()
			avail := c.maxBytes - cur
			if avail <= 0 {
				break
			}
			claim := deficit
			if claim > avail {
				claim = avail
			}
			if c.usedBytes.CompareAndSwap(cur, cur+claim) {
				reserved += claim
				deficit -= claim
				break
			}
		}
		if deficit == 0 {
			return true
		}
		absorbed, evictedAny := c.evictForReservation(deficit, baseChunk, preferredShard, skipDict, onlyColDict)
		if absorbed > 0 {
			reserved += absorbed
			deficit -= absorbed
			if deficit == 0 {
				return true
			}
			continue
		}
		if !evictedAny {
			// Recheck global headroom in case concurrent eviction or
			// invalidation freed bytes.
			for casTry := 0; casTry < 8; casTry++ {
				cur := c.usedBytes.Load()
				if avail := c.maxBytes - cur; avail < deficit {
					break
				}
				if c.usedBytes.CompareAndSwap(cur, cur+deficit) {
					return true
				}
			}
			// If we hold partial credit while shards have no more eligible
			// victims (e.g. concurrent >50% maxBytes reservations split the
			// cache), release our credit and retry once to avoid mutual
			// starvation without risking deadlock.
			if reserved > 0 && refundRetries < maxRetriesAfterRefund && skipDict == nil && onlyColDict == 0 && c.usedBytes.Load() > reserved {
				c.usedBytes.Add(-reserved)
				reserved = 0
				deficit = need
				refundRetries++
				runtime.Gosched()
				continue
			}
			if reserved > 0 {
				c.usedBytes.Add(-reserved)
			}
			return false
		}
	}
	if deficit == 0 {
		return true
	}
	if reserved > 0 {
		c.usedBytes.Add(-reserved)
	}
	return false
}

// evictColDictBytes evicts up to targetBytes of LRU dictionary entries
// belonging strictly to colID across shards without touching granules or other
// columns.
func (c *columnBlockCache) evictColDictBytes(targetBytes int64, colID uint32) int64 {
	if targetBytes <= 0 || colID == 0 {
		return 0
	}
	var totalFreed int64
	n := len(c.shards)
	for attempt := 0; attempt < n && totalFreed < targetBytes; attempt++ {
		idx := 0
		if n > 1 {
			idx = int(c.evictHand.Add(1) & c.shardMask)
		}
		shard := &c.shards[idx]
		if shard.dictEntries.Load() == 0 {
			continue
		}
		shard.mu.Lock()
		var shardFreed int64
		var shardEvicts uint64
		var dictEntries int64
		for victimIdx := shard.tail; victimIdx != columnBlockCacheNoIdx && totalFreed+shardFreed < targetBytes; {
			prev := shard.slots[victimIdx].prev
			victimKey := shard.slots[victimIdx].key
			if victimKey.kind != columnBlockCacheKindDict || victimKey.colID != colID {
				victimIdx = prev
				continue
			}
			victimBytes := shard.slots[victimIdx].bytes
			shard.removeLockedNoTailUpdate(victimIdx)
			delete(shard.entries, victimKey)
			shard.freeSlotLocked(victimIdx)
			shard.usedBytes -= victimBytes
			c.residentBytes.Add(-victimBytes)
			shardFreed += victimBytes
			shardEvicts++
			dictEntries++
			victimIdx = prev
		}
		if shardFreed > 0 {
			shard.updateTailAccessLocked()
			shard.dictEntries.Add(-int32(dictEntries))
			c.adjustColDictStateUsage(c.lookupColDictState(colID), -shardFreed, -dictEntries)
		}
		shard.mu.Unlock()
		if shardFreed > 0 {
			c.usedBytes.Add(-shardFreed)
			c.evictions.Add(shardEvicts)
			totalFreed += shardFreed
		}
	}
	return totalFreed
}

// evictForReservation evicts cold entries across shards and transfers up to
// deficit freed bytes directly into the caller's private reservation credit
// (returning any surplus above deficit to c.usedBytes). It prefers non-blocking
// TryLock across power-of-4 coldest shards ordered oldest-first to eliminate
// mutex convoys under high concurrency, falling back to blocking Lock only
// when non-blocking attempts cannot complete the deficit.
func (c *columnBlockCache) evictForReservation(
	deficit int64,
	baseChunk int64,
	preferredShard int,
	skipDict *columnBlockCachedDict,
	onlyColDict uint32,
) (absorbed int64, evictedAny bool) {
	n := len(c.shards)
	remaining := deficit

	evictShardLocked := func(shard *columnBlockCacheShard, shardLimit int64) (int64, uint64) {
		var shardFreed int64
		var shardEvicts uint64
		var shardDictEvicts int32
		for victimIdx := shard.tail; victimIdx != columnBlockCacheNoIdx && shardFreed < shardLimit; {
			prev := shard.slots[victimIdx].prev
			victimKey := shard.slots[victimIdx].key
			if skipDict != nil && shard.payloads[victimIdx].dict == skipDict {
				victimIdx = prev
				continue
			}
			if onlyColDict != 0 && (victimKey.kind != columnBlockCacheKindDict || victimKey.colID != onlyColDict) {
				victimIdx = prev
				continue
			}
			victimBytes := shard.slots[victimIdx].bytes
			shard.removeLockedNoTailUpdate(victimIdx)
			delete(shard.entries, victimKey)
			shard.freeSlotLocked(victimIdx)
			shard.usedBytes -= victimBytes
			c.residentBytes.Add(-victimBytes)
			shardFreed += victimBytes
			shardEvicts++
			if victimKey.kind == columnBlockCacheKindDict {
				shardDictEvicts++
				c.adjustColDictStateUsage(c.lookupColDictState(victimKey.colID), -victimBytes, -1)
			}
			victimIdx = prev
		}
		if shardEvicts > 0 {
			shard.updateTailAccessLocked()
			if shardDictEvicts > 0 {
				shard.dictEntries.Add(-shardDictEvicts)
			}
		}
		return shardFreed, shardEvicts
	}

	creditShardFreed := func(shardFreed int64, shardEvicts uint64) {
		if shardFreed <= 0 {
			return
		}
		evictedAny = true
		c.evictions.Add(shardEvicts)
		take := shardFreed
		if take > remaining {
			take = remaining
		}
		absorbed += take
		remaining -= take
		if surplus := shardFreed - take; surplus > 0 {
			c.usedBytes.Add(-surplus)
		}
	}

	computeShardLimit := func(rem int64) int64 {
		if n <= 1 || onlyColDict != 0 || rem <= baseChunk {
			return rem
		}
		return baseChunk
	}

	// Phase 1 (multi-shard, general eviction): power-of-4 approximate global
	// LRU with non-blocking TryLock across sampled candidates ordered oldest
	// tail first. Applies to both normal insertions and metadata attachments
	// (skipDict != nil) so hot adjacent shards are not blindly drained and
	// concurrent workers never form lock convoys on the single coldest shard.
	if n > 1 && onlyColDict == 0 {
		stride := uint64(1)
		if n >= 16 {
			stride = 7 // coprime to power-of-2 shard counts
		}
		for attempt := 0; attempt < n && remaining > 0; attempt++ {
			base := c.evictHand.Add(1)
			var candIdx [4]int
			var candTA [4]uint64
			candCount := 0
			for k := uint64(0); k < 4; k++ {
				idx := int((base + k*stride) & c.shardMask)
				ta := c.shards[idx].tailAccess.Load()
				if ta == 0 {
					continue
				}
				pos := candCount
				for pos > 0 && candTA[pos-1] > ta {
					candIdx[pos] = candIdx[pos-1]
					candTA[pos] = candTA[pos-1]
					pos--
				}
				candIdx[pos] = idx
				candTA[pos] = ta
				candCount++
			}
			if candCount == 0 {
				continue
			}
			lockedIdx := -1
			for ci := 0; ci < candCount; ci++ {
				if c.shards[candIdx[ci]].mu.TryLock() {
					lockedIdx = candIdx[ci]
					break
				}
			}
			if lockedIdx < 0 {
				continue
			}
			shard := &c.shards[lockedIdx]
			shardFreed, shardEvicts := evictShardLocked(shard, computeShardLimit(remaining))
			shard.mu.Unlock()
			creditShardFreed(shardFreed, shardEvicts)
		}
		if remaining <= 0 || (evictedAny && skipDict == nil) {
			if evictedAny && (c.roots.count.Load() > columnBlockCacheInternPruneThresh ||
				c.namespaces.count.Load() > columnBlockCacheInternPruneThresh ||
				c.cols.count.Load() > columnBlockCacheInternPruneThresh) {
				c.pruneNeeded.Store(true)
			}
			return absorbed, evictedAny
		}
	}

	// Phase 2: deterministic blocking sweep across all shards for single-shard
	// caches, onlyColDict probes (skipping shards with dictEntries == 0 without
	// locking), or when Phase 1 could not complete due to contention / skipDict.
	startShard := preferredShard
	if skipDict == nil && n > 1 {
		startShard = int(c.evictHand.Add(1) & c.shardMask)
	}
	for attempt := 0; attempt < n && remaining > 0; attempt++ {
		idx := 0
		if n > 1 {
			idx = (startShard + attempt) & int(c.shardMask)
		}
		shard := &c.shards[idx]
		if shard.tailAccess.Load() == 0 {
			continue
		}
		if onlyColDict != 0 && shard.dictEntries.Load() == 0 {
			continue
		}
		shard.mu.Lock()
		shardFreed, shardEvicts := evictShardLocked(shard, computeShardLimit(remaining))
		shard.mu.Unlock()
		creditShardFreed(shardFreed, shardEvicts)
	}
	if evictedAny && (c.roots.count.Load() > columnBlockCacheInternPruneThresh ||
		c.namespaces.count.Load() > columnBlockCacheInternPruneThresh ||
		c.cols.count.Load() > columnBlockCacheInternPruneThresh) {
		c.pruneNeeded.Store(true)
	}
	return absorbed, evictedAny
}

func (c *columnBlockCache) currentMemLimit() int64 {
	if c.memLimitFn != nil {
		return c.memLimitFn()
	}
	return debug.SetMemoryLimit(-1)
}

func (c *columnBlockCache) readRuntimeMemUsageLocked() (runtimeBytes int64, gcCycles uint64, ok bool) {
	if c.memUsageFn != nil {
		return c.memUsageFn()
	}
	metrics.Read(c.memSamples[:])
	if c.memSamples[0].Value.Kind() != metrics.KindUint64 ||
		c.memSamples[1].Value.Kind() != metrics.KindUint64 ||
		c.memSamples[2].Value.Kind() != metrics.KindUint64 {
		return 0, 0, false
	}
	total := c.memSamples[0].Value.Uint64()
	released := c.memSamples[1].Value.Uint64()
	var used uint64
	if total > released {
		used = total - released
	}
	if used > math.MaxInt64 {
		used = math.MaxInt64
	}
	return int64(used), c.memSamples[2].Value.Uint64(), true
}

type trimDebitOutcome uint8

const (
	trimDebitOK trimDebitOutcome = iota
	trimDebitFloorBlocked
	trimDebitContended
)

func (c *columnBlockCache) tryDebitResidentForTrim(victimBytes, minFloor int64) trimDebitOutcome {
	if minFloor <= 0 {
		c.residentBytes.Add(-victimBytes)
		return trimDebitOK
	}
	for attempt := 0; attempt < columnBlockCacheMaxTrimCASRetries; attempt++ {
		if c.testTrimCASContendHook != nil && c.testTrimCASContendHook(attempt) {
			continue
		}
		cur := c.residentBytes.Load()
		if cur-victimBytes < minFloor {
			return trimDebitFloorBlocked
		}
		if c.residentBytes.CompareAndSwap(cur, cur-victimBytes) {
			return trimDebitOK
		}
	}
	return trimDebitContended
}

type evictColdScanCursor struct {
	tailsStack              [columnBlockCacheMaxShards]uint64
	resumeIdxStack          [columnBlockCacheMaxShards]int32
	resumeKeyStack          [columnBlockCacheMaxShards]columnBlockCompactKey
	resumeAccessStack       [columnBlockCacheMaxShards]uint64
	resumeMoveSeqStack      [columnBlockCacheMaxShards]uint64
	shardDoneStack          [columnBlockCacheMaxShards]bool
	minSkippedBytesStack    [columnBlockCacheMaxShards]int64
	doneAdmitSeqStack       [columnBlockCacheMaxShards]uint64
	shardStartAdmitSeqStack [columnBlockCacheMaxShards]uint64
	shardMaxMoveSeqStack    [columnBlockCacheMaxShards]uint64

	tails              []uint64
	resumeIdx          []int32
	resumeKey          []columnBlockCompactKey
	resumeAccess       []uint64
	resumeMoveSeq      []uint64
	shardDone          []bool
	minSkippedBytes    []int64
	doneAdmitSeq       []uint64
	shardStartAdmitSeq []uint64
	shardMaxMoveSeq    []uint64

	hasSweep          bool
	sweepWatermark    uint64
	sweepNextShard    int
	sweepNextHigher   uint64
	sweepMadeProgress bool

	minWatermark uint64
	unbounded    bool
	cursorResets int
	noFreeChunks int
	scanRestarts int
}

func (cur *evictColdScanCursor) initSlices(n int) {
	if n <= len(cur.tailsStack) {
		cur.tails = cur.tailsStack[:n]
		cur.resumeIdx = cur.resumeIdxStack[:n]
		cur.resumeKey = cur.resumeKeyStack[:n]
		cur.resumeAccess = cur.resumeAccessStack[:n]
		cur.resumeMoveSeq = cur.resumeMoveSeqStack[:n]
		cur.shardDone = cur.shardDoneStack[:n]
		cur.minSkippedBytes = cur.minSkippedBytesStack[:n]
		cur.doneAdmitSeq = cur.doneAdmitSeqStack[:n]
		cur.shardStartAdmitSeq = cur.shardStartAdmitSeqStack[:n]
		cur.shardMaxMoveSeq = cur.shardMaxMoveSeqStack[:n]
	} else {
		cur.tails = make([]uint64, n)
		cur.resumeIdx = make([]int32, n)
		cur.resumeKey = make([]columnBlockCompactKey, n)
		cur.resumeAccess = make([]uint64, n)
		cur.resumeMoveSeq = make([]uint64, n)
		cur.shardDone = make([]bool, n)
		cur.minSkippedBytes = make([]int64, n)
		cur.doneAdmitSeq = make([]uint64, n)
		cur.shardStartAdmitSeq = make([]uint64, n)
		cur.shardMaxMoveSeq = make([]uint64, n)
	}
}

func (cur *evictColdScanCursor) init(n int, drainAll bool) {
	cur.initSlices(n)
	cur.reset(drainAll)
}

func (cur *evictColdScanCursor) reset(drainAll bool) {
	for i := range cur.resumeIdx {
		cur.resumeIdx[i] = columnBlockCacheNoIdx
	}
	clear(cur.shardDone)
	clear(cur.minSkippedBytes)
	clear(cur.doneAdmitSeq)
	clear(cur.shardStartAdmitSeq)
	clear(cur.shardMaxMoveSeq)
	cur.clearSweep()
	cur.minWatermark = 0
	cur.unbounded = drainAll
	cur.cursorResets = 0
	cur.noFreeChunks = 0
	cur.scanRestarts = 0
}

func (cur *evictColdScanCursor) saveSweep(watermark uint64, nextShard int, nextHigher uint64, madeProgress bool) {
	cur.hasSweep = true
	cur.sweepWatermark = watermark
	cur.sweepNextShard = nextShard
	cur.sweepNextHigher = nextHigher
	cur.sweepMadeProgress = madeProgress
}

func (cur *evictColdScanCursor) clearSweep() {
	cur.hasSweep = false
	cur.sweepWatermark = 0
	cur.sweepNextShard = 0
	cur.sweepNextHigher = 0
	cur.sweepMadeProgress = false
}

func (cur *evictColdScanCursor) markShardDone(shardIdx int, shard *columnBlockCacheShard, stoppedAtMoveCeiling bool) {
	cur.shardDone[shardIdx] = true
	if stoppedAtMoveCeiling {
		cur.doneAdmitSeq[shardIdx] = cur.shardStartAdmitSeq[shardIdx]
	} else {
		cur.doneAdmitSeq[shardIdx] = shard.admitSeq.Load()
	}
	cur.shardStartAdmitSeq[shardIdx] = 0
	cur.shardMaxMoveSeq[shardIdx] = 0
}

func (cur *evictColdScanCursor) recordSkippedBytes(shardIdx int, victimBytes int64) {
	if victimBytes <= 0 {
		return
	}
	if cur.minSkippedBytes[shardIdx] == 0 || victimBytes < cur.minSkippedBytes[shardIdx] {
		cur.minSkippedBytes[shardIdx] = victimBytes
	}
}

func reclaimablePayloadBytes(victimBytes int64, payload columnBlockCachePayload) int64 {
	if payload.dict == nil && payload.granule == nil {
		return 0
	}
	reclaimable := victimBytes - columnBlockCacheEntryOverheadBytes
	if reclaimable < 0 {
		return 0
	}
	return reclaimable
}

func (cur *evictColdScanCursor) reopenShardsEligibleForHeadroom(avail int64, drainAll bool) bool {
	if avail <= 0 || cur.scanRestarts >= columnBlockCacheMaxScanRestartsNoFree {
		return false
	}
	reopened := false
	for i, minSkip := range cur.minSkippedBytes {
		if minSkip > 0 && avail >= minSkip {
			cur.shardDone[i] = false
			cur.resumeIdx[i] = columnBlockCacheNoIdx
			cur.minSkippedBytes[i] = 0
			cur.doneAdmitSeq[i] = 0
			cur.shardStartAdmitSeq[i] = 0
			cur.shardMaxMoveSeq[i] = 0
			reopened = true
		}
	}
	if reopened {
		cur.scanRestarts++
		cur.minWatermark = 0
		cur.unbounded = drainAll
		cur.clearSweep()
	}
	return reopened
}

func (cur *evictColdScanCursor) reopenShardsWithNewAdmissions(shards []columnBlockCacheShard, drainAll bool) bool {
	if cur.scanRestarts >= columnBlockCacheMaxScanRestartsNoFree {
		return false
	}
	reopened := false
	for i := range cur.shardDone {
		if cur.shardDone[i] && shards[i].admitSeq.Load() != cur.doneAdmitSeq[i] {
			cur.shardDone[i] = false
			cur.resumeIdx[i] = columnBlockCacheNoIdx
			cur.minSkippedBytes[i] = 0
			cur.doneAdmitSeq[i] = 0
			cur.shardStartAdmitSeq[i] = 0
			cur.shardMaxMoveSeq[i] = 0
			reopened = true
		}
	}
	if reopened {
		cur.scanRestarts++
		cur.minWatermark = 0
		cur.unbounded = drainAll
		cur.clearSweep()
	}
	return reopened
}

func (cur *evictColdScanCursor) clone() *evictColdScanCursor {
	n := len(cur.resumeIdx)
	cp := &evictColdScanCursor{
		hasSweep:          cur.hasSweep,
		sweepWatermark:    cur.sweepWatermark,
		sweepNextShard:    cur.sweepNextShard,
		sweepNextHigher:   cur.sweepNextHigher,
		sweepMadeProgress: cur.sweepMadeProgress,
		minWatermark:      cur.minWatermark,
		unbounded:         cur.unbounded,
		cursorResets:      cur.cursorResets,
		noFreeChunks:      cur.noFreeChunks,
		scanRestarts:      cur.scanRestarts,
	}
	cp.initSlices(n)
	copy(cp.resumeIdx, cur.resumeIdx)
	copy(cp.resumeKey, cur.resumeKey)
	copy(cp.resumeAccess, cur.resumeAccess)
	copy(cp.resumeMoveSeq, cur.resumeMoveSeq)
	copy(cp.shardDone, cur.shardDone)
	copy(cp.minSkippedBytes, cur.minSkippedBytes)
	copy(cp.doneAdmitSeq, cur.doneAdmitSeq)
	copy(cp.shardStartAdmitSeq, cur.shardStartAdmitSeq)
	copy(cp.shardMaxMoveSeq, cur.shardMaxMoveSeq)
	return cp
}

func (cur *evictColdScanCursor) saveResume(shardIdx int, shard *columnBlockCacheShard, slotIdx int32) {
	cur.resumeIdx[shardIdx] = slotIdx
	cur.resumeKey[shardIdx] = shard.slots[slotIdx].key
	cur.resumeAccess[shardIdx] = shard.slots[slotIdx].lastAccess
	cur.resumeMoveSeq[shardIdx] = shard.slots[slotIdx].moveSeq
}

// maybeTrimForMemoryLimit sheds the globally coldest LRU entries when an
// explicit GOMEMLIMIT is active and Go's runtime memory footprint approaches
// the soft limit, preventing GC thrashing during memory-intensive query phases
// while keeping the hot working set resident.
func (c *columnBlockCache) maybeTrimForMemoryLimit() {
	if c == nil || c.closed.Load() || c.residentBytes.Load() <= 0 {
		return
	}
	if c.memUsageFn == nil {
		now := time.Now().UnixNano()
		last := c.lastMemCheckNS.Load()
		if now-last < columnBlockCacheMemCheckIntervalNS {
			return
		}
		if !c.lastMemCheckNS.CompareAndSwap(last, now) {
			return
		}
	}
	limit := c.currentMemLimit()
	if limit < 0 || limit == math.MaxInt64 {
		return
	}
	if !c.trimRunning.CompareAndSwap(false, true) {
		return
	}
	handedOff := false
	defer func() {
		if !handedOff {
			c.trimRunning.Store(false)
		}
	}()
	if c.closed.Load() {
		return
	}

	runtimeUsed, gcCycle, ok := c.readRuntimeMemUsageLocked()
	if !ok {
		return
	}
	// Wait for both any potentially overlapping concurrent GC cycle (postCycle+1)
	// and the following full post-eviction GC cycle (postCycle+2) to complete
	// before deciding whether another trim is needed.
	if c.hasTrimmed.Load() && gcCycle < c.minNextTrimGCCycle.Load() {
		return
	}
	highWater := (limit/100)*columnBlockCacheMemHighWaterPct + ((limit%100)*columnBlockCacheMemHighWaterPct)/100
	if highWater < 0 || runtimeUsed <= highWater {
		return
	}
	targetUsed := (limit/100)*columnBlockCacheMemTargetPct + ((limit%100)*columnBlockCacheMemTargetPct)/100
	excess := runtimeUsed - targetUsed
	if excess <= 0 {
		return
	}
	minFloor := c.memTrimFloorBytes(limit)
	curCache := c.residentBytes.Load()
	avail := curCache - minFloor
	if avail <= 0 {
		return
	}
	drainAll := limit == 0 && excess >= curCache

	var cursor evictColdScanCursor
	cursor.init(len(c.shards), drainAll)
	freedCap, freedReclaimable, incomplete := c.evictColdBytesChunk(
		excess,
		avail,
		minFloor,
		true,
		&cursor,
		columnBlockCacheForegroundMaxPasses,
		columnBlockCacheForegroundMaxEvicts,
		columnBlockCacheForegroundMaxInspections,
		columnBlockCacheForegroundMaxShardLocks,
	)
	hasUnlinked := false
	var reclaimReadyCycle uint64
	if freedCap > 0 {
		postCycle := gcCycle
		if _, sampledCycle, ok := c.readRuntimeMemUsageLocked(); ok {
			postCycle = sampledCycle
		}
		reclaimReadyCycle = postCycle + 2
		c.lastTrimGCCycle.Store(postCycle)
		c.minNextTrimGCCycle.Store(reclaimReadyCycle)
		c.hasTrimmed.Store(true)
		hasUnlinked = true
	}
	if incomplete && !c.closed.Load() {
		c.trimLifeMu.Lock()
		if !c.closed.Load() {
			c.trimWG.Add(1)
			handedOff = true
		}
		c.trimLifeMu.Unlock()
		if handedOff {
			bgCursor := cursor.clone()
			go c.finishMemoryLimitTrimBackground(
				bgCursor,
				limit,
				minFloor,
				drainAll,
				runtimeUsed,
				freedReclaimable,
				hasUnlinked,
				reclaimReadyCycle,
			)
		}
	}
}

// finishMemoryLimitTrimBackground completes a memory-pressure trim whose
// foreground query-path chunk hit its bounded pass, eviction, inspection, or
// shard-lock budget. It runs single-flight (holding trimRunning until exit),
// carries the scan cursor across chunks, rechecks live GOMEMLIMIT and runtime
// memory pressure between chunks, tracks estimated reclaimable payload bytes
// separately from retained shard overhead, waits for postCycle+2 before
// discarding reclamation credit, bounds zero-eviction chunks, and exits
// promptly on Close().
func (c *columnBlockCache) finishMemoryLimitTrimBackground(
	cursor *evictColdScanCursor,
	prevLimit int64,
	prevMinFloor int64,
	prevDrainAll bool,
	windowPeakUsed int64,
	estimatedReclaimed int64,
	hasUnlinked bool,
	reclaimReadyCycle uint64,
) {
	defer func() {
		c.trimRunning.Store(false)
		c.trimWG.Done()
	}()
	for !c.closed.Load() {
		limit := c.currentMemLimit()
		if limit < 0 || limit == math.MaxInt64 {
			return
		}
		runtimeUsed, gcCycle, ok := c.readRuntimeMemUsageLocked()
		if !ok {
			return
		}
		highWater := (limit/100)*columnBlockCacheMemHighWaterPct + ((limit%100)*columnBlockCacheMemHighWaterPct)/100
		if limit > 0 && runtimeUsed <= highWater {
			return
		}
		if hasUnlinked && gcCycle >= reclaimReadyCycle {
			// A full GC cycle started strictly after the latest eviction chunk
			// has completed; discard estimated reclamation credit and re-evaluate
			// from the fresh runtime measurement.
			estimatedReclaimed = 0
			hasUnlinked = false
			reclaimReadyCycle = 0
			windowPeakUsed = runtimeUsed
		} else if runtimeUsed > windowPeakUsed {
			windowPeakUsed = runtimeUsed
		}

		minFloor := c.memTrimFloorBytes(limit)
		curCache := c.residentBytes.Load()
		avail := curCache - minFloor
		if avail <= 0 {
			return
		}
		targetUsed := (limit/100)*columnBlockCacheMemTargetPct + ((limit%100)*columnBlockCacheMemTargetPct)/100
		observedDrop := windowPeakUsed - runtimeUsed
		if observedDrop < 0 {
			observedDrop = 0
		}
		pendingCredit := estimatedReclaimed - observedDrop
		if pendingCredit < 0 {
			pendingCredit = 0
		}
		effectiveUsed := runtimeUsed - pendingCredit
		if effectiveUsed < 0 {
			effectiveUsed = 0
		}

		var remTarget int64
		needFreshCheck := false
		if limit == 0 {
			if runtimeUsed <= 0 {
				return
			}
			if effectiveUsed <= 0 {
				needFreshCheck = pendingCredit > 0
			} else {
				remTarget = effectiveUsed
			}
		} else {
			if effectiveUsed <= targetUsed {
				needFreshCheck = pendingCredit > 0 && runtimeUsed > highWater
			} else {
				remTarget = effectiveUsed - targetUsed
			}
		}
		if needFreshCheck {
			// Before stopping solely on unverified estimated reclamation credit,
			// take a fresh runtime sample: if a full post-eviction GC cycle has
			// now completed and pressure remains high (e.g. borrowed payloads
			// survived GC), discard the credit and continue trimming cleanly.
			freshUsed, freshCycle, ok := c.readRuntimeMemUsageLocked()
			if ok && hasUnlinked && freshCycle >= reclaimReadyCycle {
				estimatedReclaimed = 0
				hasUnlinked = false
				reclaimReadyCycle = 0
				windowPeakUsed = freshUsed
				drainAll := limit == 0 && freshUsed >= curCache
				cursor.reset(drainAll)
				prevLimit = limit
				prevMinFloor = minFloor
				prevDrainAll = drainAll
				continue
			}
			return
		}
		if remTarget <= 0 {
			return
		}

		drainAll := limit == 0 && remTarget >= curCache
		if minFloor < prevMinFloor || drainAll != prevDrainAll {
			// Floor relaxed or drain mode changed; reset cursor skips so
			// previously ineligible victims are reconsidered cleanly.
			cursor.reset(drainAll)
		} else {
			// Concurrent admissions can raise avail above previously skipped
			// entry sizes or populate shards previously marked done.
			cursor.reopenShardsEligibleForHeadroom(avail, drainAll)
			cursor.reopenShardsWithNewAdmissions(c.shards, drainAll)
		}
		prevLimit = limit
		prevMinFloor = minFloor
		prevDrainAll = drainAll

		freedCap, freedReclaimable, incomplete := c.evictColdBytesChunk(
			remTarget,
			avail,
			minFloor,
			true,
			cursor,
			0,
			columnBlockCacheForegroundMaxEvicts,
			columnBlockCacheBackgroundMaxInspections,
			columnBlockCacheBackgroundMaxShardLocks,
		)
		if freedCap > 0 {
			postCycle := gcCycle
			if _, sampledCycle, ok := c.readRuntimeMemUsageLocked(); ok {
				postCycle = sampledCycle
			}
			reclaimReadyCycle = postCycle + 2
			c.lastTrimGCCycle.Store(postCycle)
			c.minNextTrimGCCycle.Store(reclaimReadyCycle)
			c.hasTrimmed.Store(true)
			hasUnlinked = true
			estimatedReclaimed += freedReclaimable
		}
		if !incomplete {
			return
		}
		runtime.Gosched()
	}
}

// evictColdBytes evicts up to targetBytes of the globally oldest LRU entries
// across all shards using a lock-free median tail-timestamp watermark so large
// pools of small granules are shed in O(1) passes without ever evicting hot
// entries while colder entries remain in other shards. When maxFreed > 0, no
// entry whose removal would push totalFreed past maxFreed is evicted,
// preserving the caller's cache floor. Must never be called with any shard
// lock held.
func (c *columnBlockCache) evictColdBytes(targetBytes, maxFreed int64) int64 {
	var cursor evictColdScanCursor
	cursor.init(len(c.shards), false)
	freed, _, _ := c.evictColdBytesChunk(targetBytes, maxFreed, 0, false, &cursor, 0, 0, 0, 0)
	return freed
}

func (c *columnBlockCache) evictColdBytesChunk(
	targetBytes, maxFreed, minFloor int64,
	targetIsReclaimable bool,
	cursor *evictColdScanCursor,
	maxPasses, maxEvicts, maxInspections, maxShardLocks int,
) (int64, int64, bool) {
	if targetBytes <= 0 || c.closed.Load() {
		return 0, 0, false
	}
	if minFloor > 0 && c.residentBytes.Load() <= minFloor {
		if c.testEvictColdChunkFn != nil {
			c.testEvictColdChunkFn(0, 0, 0, false)
		}
		return 0, 0, false
	}
	n := len(c.shards)
	var totalFreed int64
	var totalReclaimable int64
	var totalProgress int64
	totalEvicts := 0
	totalInspected := 0
	totalShardLocks := 0
	noProgressPasses := 0
	reopensInChunk := 0
	exhausted := false
	floorReached := false
	hitChunkCap := false
	chunkCursorAdvanced := false
	chunkSweepAdvanced := false
	chunkContendedYields := 0
	for pass := 0; totalProgress < targetBytes && (maxFreed <= 0 || totalFreed < maxFreed); pass++ {
		if c.closed.Load() {
			break
		}
		if minFloor > 0 && c.residentBytes.Load() <= minFloor {
			floorReached = true
			break
		}
		if maxPasses > 0 && pass >= maxPasses {
			hitChunkCap = true
			break
		}
		if maxEvicts > 0 && totalEvicts >= maxEvicts {
			hitChunkCap = true
			break
		}
		if maxInspections > 0 && totalInspected >= maxInspections {
			hitChunkCap = true
			break
		}
		if maxShardLocks > 0 && totalShardLocks >= maxShardLocks {
			hitChunkCap = true
			break
		}
		var watermark uint64
		startShard := 0
		var nextHigherAccess uint64
		sweepProgress := false
		if cursor.hasSweep {
			watermark = cursor.sweepWatermark
			startShard = cursor.sweepNextShard
			nextHigherAccess = cursor.sweepNextHigher
			sweepProgress = cursor.sweepMadeProgress
		} else if cursor.unbounded {
			watermark = ^uint64(0)
		} else {
			nonEmpty := 0
			for i := 0; i < n; i++ {
				if cursor.shardDone[i] {
					continue
				}
				ta := c.shards[i].tailAccess.Load()
				if ta == 0 {
					cursor.resumeIdx[i] = columnBlockCacheNoIdx
					cursor.shardStartAdmitSeq[i] = 0
					cursor.shardMaxMoveSeq[i] = 0
					continue
				}
				if cursor.resumeIdx[i] != columnBlockCacheNoIdx {
					ta = cursor.resumeAccess[i]
				}
				cursor.tails[nonEmpty] = ta
				nonEmpty++
			}
			if nonEmpty == 0 {
				if reopensInChunk < columnBlockCacheMaxNoProgressPasses &&
					cursor.reopenShardsWithNewAdmissions(c.shards, cursor.unbounded) {
					reopensInChunk++
					chunkSweepAdvanced = true
					continue
				}
				exhausted = true
				break
			}
			if nonEmpty == 1 {
				// Single non-empty shard is already strictly ordered coldest-to-hottest;
				// scan directly without wasting passes advancing watermark 1 entry at a time.
				watermark = ^uint64(0)
			} else {
				// Sort non-empty tail timestamps in place (0 allocs).
				slices.Sort(cursor.tails[:nonEmpty])
				// Use the lower median tail timestamp as the watermark so the colder
				// half of shards sheds cold entries first without touching a strictly
				// hotter shard (e.g., when nonEmpty == 2, tails[0] protects tails[1]).
				mid := (nonEmpty - 1) / 2
				watermark = cursor.tails[mid]
				if nonEmpty == 2 && cursor.tails[1] > watermark {
					// With exactly two non-empty shards, mid == 0 so tails[0] only admits
					// one entry from the colder shard per pass; every entry strictly older
					// than tails[1] is strictly older than every entry in the other shard
					// and can be drained in a single pass without violating global order.
					watermark = cursor.tails[1] - 1
				}
				if watermark < cursor.minWatermark {
					watermark = cursor.minWatermark
				}
			}
		}

		var passFreed int64
		passCursorAdvanced := false
		for i := startShard; i < n && totalProgress < targetBytes && (maxFreed <= 0 || totalFreed < maxFreed); i++ {
			if c.closed.Load() {
				break
			}
			if minFloor > 0 && c.residentBytes.Load() <= minFloor {
				floorReached = true
				cursor.clearSweep()
				break
			}
			if (maxEvicts > 0 && totalEvicts >= maxEvicts) ||
				(maxInspections > 0 && totalInspected >= maxInspections) ||
				(maxShardLocks > 0 && totalShardLocks >= maxShardLocks) {
				hitChunkCap = true
				cursor.saveSweep(watermark, i, nextHigherAccess, sweepProgress || passFreed > 0 || passCursorAdvanced)
				break
			}
			if cursor.shardDone[i] {
				continue
			}
			ta := c.shards[i].tailAccess.Load()
			if ta == 0 {
				cursor.resumeIdx[i] = columnBlockCacheNoIdx
				cursor.shardStartAdmitSeq[i] = 0
				cursor.shardMaxMoveSeq[i] = 0
				continue
			}
			effectiveTA := ta
			if cursor.resumeIdx[i] != columnBlockCacheNoIdx {
				effectiveTA = cursor.resumeAccess[i]
			}
			if effectiveTA > watermark {
				if nextHigherAccess == 0 || effectiveTA < nextHigherAccess {
					nextHigherAccess = effectiveTA
				}
				continue
			}
			remaining := targetBytes - totalProgress
			shard := &c.shards[i]
			shard.mu.Lock()
			totalShardLocks++
			hadResume := cursor.resumeIdx[i] != columnBlockCacheNoIdx
			resumedValid := false
			victimIdx := shard.tail
			if hadResume {
				ri := cursor.resumeIdx[i]
				if ri >= 0 && int(ri) < len(shard.slots) &&
					shard.slots[ri].inUse &&
					shard.slots[ri].key == cursor.resumeKey[i] &&
					shard.slots[ri].lastAccess == cursor.resumeAccess[i] &&
					shard.slots[ri].moveSeq == cursor.resumeMoveSeq[i] {
					victimIdx = ri
					resumedValid = true
				} else {
					cursor.cursorResets++
					cursor.shardStartAdmitSeq[i] = 0
					cursor.shardMaxMoveSeq[i] = 0
				}
				cursor.resumeIdx[i] = columnBlockCacheNoIdx
				if !resumedValid && cursor.cursorResets >= columnBlockCacheMaxCursorResetsNoFree {
					shard.mu.Unlock()
					exhausted = true
					cursor.clearSweep()
					break
				}
			}
			if !resumedValid && cursor.shardMaxMoveSeq[i] == 0 {
				cursor.shardStartAdmitSeq[i] = shard.admitSeq.Load()
				cursor.shardMaxMoveSeq[i] = shard.lruMoveGen
			}
			canCountAdvance := !hadResume || resumedValid || cursor.cursorResets < columnBlockCacheMaxCursorResetsNoFree
			var shardFreed int64
			var shardReclaimable int64
			var shardProgress int64
			var shardEvicts uint64
			var shardDictEvicts int32
			oversizedSkips := 0
			shardHitEvictCap := false
			shardYieldRetry := false
			stoppedAtMoveCeiling := false
			for victimIdx != columnBlockCacheNoIdx && shardProgress < remaining {
				if cursor.shardMaxMoveSeq[i] > 0 && shard.slots[victimIdx].moveSeq > cursor.shardMaxMoveSeq[i] {
					stoppedAtMoveCeiling = true
					victimIdx = columnBlockCacheNoIdx
					break
				}
				va := shard.slots[victimIdx].lastAccess
				if va > watermark {
					if nextHigherAccess == 0 || va < nextHigherAccess {
						nextHigherAccess = va
					}
					if victimIdx != shard.tail {
						cursor.saveResume(i, shard, victimIdx)
						if oversizedSkips > 0 && canCountAdvance {
							passCursorAdvanced = true
						}
					}
					break
				}
				totalInspected++
				victimBytes := shard.slots[victimIdx].bytes
				prev := shard.slots[victimIdx].prev
				tooBigForMax := maxFreed > 0 && totalFreed+shardFreed+victimBytes > maxFreed
				debitOutcome := trimDebitFloorBlocked
				if !tooBigForMax {
					debitOutcome = c.tryDebitResidentForTrim(victimBytes, minFloor)
				}
				if debitOutcome == trimDebitContended {
					if victimIdx != shard.tail {
						cursor.saveResume(i, shard, victimIdx)
						if oversizedSkips > 0 && canCountAdvance {
							passCursorAdvanced = true
						}
					}
					shardYieldRetry = true
					chunkContendedYields++
					if maxInspections > 0 && totalInspected >= maxInspections {
						hitChunkCap = true
					}
					break
				}
				if debitOutcome != trimDebitOK {
					if !tooBigForMax && minFloor > 0 && c.residentBytes.Load() <= minFloor {
						floorReached = true
						break
					}
					cursor.recordSkippedBytes(i, victimBytes)
					oversizedSkips++
					victimIdx = prev
					hitSkipCap := oversizedSkips >= columnBlockCacheMaxOversizedSkipsPerLock
					hitInspectCap := maxInspections > 0 && totalInspected >= maxInspections
					if hitSkipCap || hitInspectCap {
						if victimIdx != columnBlockCacheNoIdx {
							cursor.saveResume(i, shard, victimIdx)
						} else {
							cursor.markShardDone(i, shard, false)
						}
						if canCountAdvance {
							passCursorAdvanced = true
						}
						if hitInspectCap {
							hitChunkCap = true
						}
						break
					}
					continue
				}
				victimKey := shard.slots[victimIdx].key
				victimReclaimable := reclaimablePayloadBytes(victimBytes, shard.payloads[victimIdx])
				shard.removeLockedNoTailUpdate(victimIdx)
				delete(shard.entries, victimKey)
				shard.freeSlotLocked(victimIdx)
				shard.usedBytes -= victimBytes
				shardFreed += victimBytes
				shardReclaimable += victimReclaimable
				if targetIsReclaimable {
					shardProgress += victimReclaimable
				} else {
					shardProgress += victimBytes
				}
				shardEvicts++
				if victimKey.kind == columnBlockCacheKindDict {
					shardDictEvicts++
					c.adjustColDictStateUsage(c.lookupColDictState(victimKey.colID), -victimBytes, -1)
				}
				victimIdx = prev
				hitLockEvictCap := shardEvicts >= columnBlockCacheMaxEvictsPerShardLock
				hitEvictBudget := maxEvicts > 0 && totalEvicts+int(shardEvicts) >= maxEvicts
				hitInspectBudget := maxInspections > 0 && totalInspected >= maxInspections
				if hitLockEvictCap || hitEvictBudget || hitInspectBudget {
					if hitLockEvictCap && victimIdx != columnBlockCacheNoIdx && shardProgress < remaining && shard.slots[victimIdx].lastAccess <= watermark {
						shardHitEvictCap = true
					}
					if victimIdx != columnBlockCacheNoIdx && victimIdx != shard.tail {
						cursor.saveResume(i, shard, victimIdx)
						if oversizedSkips > 0 && canCountAdvance {
							passCursorAdvanced = true
						}
					}
					if hitEvictBudget || hitInspectBudget {
						hitChunkCap = true
					}
					break
				}
			}
			shardHasMoreUnderWatermark := shardYieldRetry ||
				(victimIdx != columnBlockCacheNoIdx && shardProgress < remaining && shard.slots[victimIdx].lastAccess <= watermark)
			if !floorReached && !shardYieldRetry && victimIdx == columnBlockCacheNoIdx && shardProgress < remaining {
				cursor.markShardDone(i, shard, stoppedAtMoveCeiling)
				if (oversizedSkips > 0 || stoppedAtMoveCeiling) && canCountAdvance {
					passCursorAdvanced = true
				}
			}
			if shardEvicts > 0 {
				shard.updateTailAccessLocked()
				if shardDictEvicts > 0 {
					shard.dictEntries.Add(-shardDictEvicts)
				}
			}
			shard.mu.Unlock()
			if shardFreed > 0 {
				c.usedBytes.Add(-shardFreed)
				c.evictions.Add(shardEvicts)
				totalFreed += shardFreed
				totalReclaimable += shardReclaimable
				totalProgress += shardProgress
				totalEvicts += int(shardEvicts)
				passFreed += shardFreed
				cursor.cursorResets = 0
				cursor.scanRestarts = 0
			}
			if !shardYieldRetry {
				chunkSweepAdvanced = true
			}
			if floorReached {
				cursor.clearSweep()
				break
			}
			if hitChunkCap {
				if totalProgress < targetBytes && (maxFreed <= 0 || totalFreed < maxFreed) {
					resumeShard := i + 1
					if shardHasMoreUnderWatermark {
						resumeShard = i
					}
					if resumeShard < n {
						cursor.saveSweep(watermark, resumeShard, nextHigherAccess, sweepProgress || passFreed > 0 || passCursorAdvanced)
					} else {
						cursor.clearSweep()
					}
				} else {
					cursor.clearSweep()
				}
				break
			}
			if shardYieldRetry || (shardHitEvictCap && !cursor.unbounded) {
				// Re-enter shard i on the next iteration under the same watermark
				// after releasing shard.mu, preserving cold-first ordering without
				// recomputing watermark or restarting the sweep at shard 0.
				i--
				continue
			}
		}
		if c.testEvictColdPassHook != nil {
			c.testEvictColdPassHook(pass)
		}
		if passCursorAdvanced {
			chunkCursorAdvanced = true
		}
		if floorReached || hitChunkCap || exhausted {
			break
		}
		// Full sweep 0..n-1 completed (or byte target/cap satisfied).
		cursor.clearSweep()
		if passFreed > 0 {
			cursor.cursorResets = 0
			cursor.scanRestarts = 0
			noProgressPasses = 0
			continue
		}
		if passCursorAdvanced || sweepProgress {
			chunkSweepAdvanced = true
			noProgressPasses = 0
			continue
		}
		if cursor.cursorResets >= columnBlockCacheMaxCursorResetsNoFree {
			exhausted = true
			break
		}
		if cursor.unbounded {
			if reopensInChunk < columnBlockCacheMaxNoProgressPasses &&
				cursor.reopenShardsWithNewAdmissions(c.shards, true) {
				reopensInChunk++
				chunkSweepAdvanced = true
				noProgressPasses = 0
				continue
			}
			exhausted = true
			break
		}
		noProgressPasses++
		if noProgressPasses >= columnBlockCacheMaxNoProgressPasses {
			exhausted = true
			break
		}
		if nextHigherAccess > watermark {
			cursor.minWatermark = nextHigherAccess
		} else {
			cursor.unbounded = true
		}
		chunkSweepAdvanced = true
	}
	if totalFreed > 0 {
		cursor.cursorResets = 0
		cursor.scanRestarts = 0
		cursor.noFreeChunks = 0
	} else if chunkCursorAdvanced {
		cursor.noFreeChunks = 0
	} else if (chunkContendedYields > 0 || chunkSweepAdvanced) && hitChunkCap {
		cursor.noFreeChunks++
	}
	if totalFreed > 0 && (c.roots.count.Load() > columnBlockCacheInternPruneThresh ||
		c.namespaces.count.Load() > columnBlockCacheInternPruneThresh ||
		c.cols.count.Load() > columnBlockCacheInternPruneThresh) {
		c.pruneNeeded.Store(true)
	}
	canContinueNoFree := (chunkContendedYields > 0 || chunkSweepAdvanced) && cursor.noFreeChunks < columnBlockCacheMaxContendedNoFreeChunks
	incomplete := hitChunkCap && !exhausted && !floorReached && !c.closed.Load() &&
		totalProgress < targetBytes && (maxFreed <= 0 || totalFreed < maxFreed) &&
		(totalFreed > 0 || chunkCursorAdvanced || canContinueNoFree)
	if c.testEvictColdChunkFn != nil {
		c.testEvictColdChunkFn(totalFreed, totalInspected, totalShardLocks, incomplete)
	}
	return totalFreed, totalReclaimable, incomplete
}

// maybePruneUnusedInterners opportunistically prunes unreferenced interned
// metadata strings once no goroutine holds in-flight interned IDs for a
// pending insertion.
func (c *columnBlockCache) maybePruneUnusedInterners() {
	if c == nil || !c.pruneNeeded.Load() {
		return
	}
	if !c.pruneMu.TryLock() {
		return
	}
	c.pruneNeeded.Store(false)
	c.pruneUnusedInterners()
	c.pruneMu.Unlock()
}

// pruneUnusedInterners removes interned metadata strings that are no longer
// referenced by any active cache entry across all shards. Monotonic IDs ensure
// newly interned strings never alias any historical ID.
func (c *columnBlockCache) pruneUnusedInterners() {
	if c == nil {
		return
	}
	activeRoots := make(map[uint32]struct{})
	activeNamespaces := make(map[uint32]struct{})
	activeCols := make(map[uint32]struct{})
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		for k := range shard.entries {
			activeRoots[k.part.rootID] = struct{}{}
			activeNamespaces[k.part.namespaceID] = struct{}{}
			activeCols[k.colID] = struct{}{}
		}
		shard.mu.Unlock()
	}
	c.roots.prune(activeRoots)
	c.namespaces.prune(activeNamespaces)
	c.cols.prune(activeCols)
	c.pruneColDictStates(activeCols)
}

func (c *columnBlockCache) InvalidateSegment(rootDir, namespace string, fileID uint32) int {
	if c == nil || rootDir == "" || namespace == "" || fileID == 0 {
		return 0
	}
	rootID, ok := c.roots.lookup(filepath.Clean(rootDir))
	if !ok {
		return 0
	}
	nsID, ok := c.namespaces.lookup(namespace)
	if !ok {
		return 0
	}
	return c.invalidateMatching(func(k columnBlockCompactKey) bool {
		return k.part.rootID == rootID && k.part.namespaceID == nsID && k.part.fileID == fileID
	})
}

func (c *columnBlockCache) InvalidateNamespace(rootDir, namespace string) int {
	if c == nil || rootDir == "" || namespace == "" {
		return 0
	}
	rootID, ok := c.roots.lookup(filepath.Clean(rootDir))
	if !ok {
		return 0
	}
	nsID, ok := c.namespaces.lookup(namespace)
	if !ok {
		return 0
	}
	nsStillUsed := false
	removed := c.invalidateMatching(func(k columnBlockCompactKey) bool {
		if k.part.rootID == rootID && k.part.namespaceID == nsID {
			return true
		}
		if k.part.namespaceID == nsID {
			nsStillUsed = true
		}
		return false
	})
	if !nsStillUsed {
		c.namespaces.delete(namespace, nsID)
	}
	return removed
}

func (c *columnBlockCache) InvalidateRoot(rootDir string) int {
	if c == nil || rootDir == "" {
		return 0
	}
	cleanRoot := filepath.Clean(rootDir)
	rootID, ok := c.roots.lookup(cleanRoot)
	if !ok {
		return 0
	}
	removed := c.invalidateMatching(func(k columnBlockCompactKey) bool {
		return k.part.rootID == rootID
	})
	c.roots.delete(cleanRoot, rootID)
	return removed
}

func (c *columnBlockCache) invalidateMatching(match func(columnBlockCompactKey) bool) int {
	totalRemoved := 0
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		var freed int64
		removed := 0
		var dictRemoved int32
		for k, idx := range shard.entries {
			if match(k) {
				entryBytes := shard.slots[idx].bytes
				shard.removeLockedNoTailUpdate(idx)
				delete(shard.entries, k)
				shard.freeSlotLocked(idx)
				shard.usedBytes -= entryBytes
				c.residentBytes.Add(-entryBytes)
				freed += entryBytes
				removed++
				if k.kind == columnBlockCacheKindDict {
					dictRemoved++
					c.adjustColDictStateUsage(c.lookupColDictState(k.colID), -entryBytes, -1)
				}
			}
		}
		if removed > 0 {
			shard.updateTailAccessLocked()
			if dictRemoved > 0 {
				shard.dictEntries.Add(-dictRemoved)
			}
		}
		shard.mu.Unlock()
		if freed > 0 {
			c.usedBytes.Add(-freed)
		}
		if removed > 0 {
			c.invalidations.Add(uint64(removed))
			totalRemoved += removed
		}
	}
	return totalRemoved
}

func (c *columnBlockCache) Clear() {
	if c == nil {
		return
	}
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		freed := shard.usedBytes
		removed := len(shard.entries)
		for k, idx := range shard.entries {
			if k.kind == columnBlockCacheKindDict {
				c.adjustColDictStateUsage(c.lookupColDictState(k.colID), -shard.slots[idx].bytes, -1)
			}
		}
		clear(shard.entries)
		shard.slots = nil
		shard.payloads = nil
		shard.head = columnBlockCacheNoIdx
		shard.tail = columnBlockCacheNoIdx
		shard.freeHead = columnBlockCacheNoIdx
		shard.usedBytes = 0
		if freed > 0 {
			c.residentBytes.Add(-freed)
		}
		shard.tailAccess.Store(0)
		shard.dictEntries.Store(0)
		shard.mu.Unlock()
		if freed > 0 {
			c.usedBytes.Add(-freed)
		}
		if removed > 0 {
			c.invalidations.Add(uint64(removed))
		}
	}
	c.roots.clear()
	c.namespaces.clear()
	c.cols.clear()
	c.pruneColDictStates(nil)
	c.hasTrimmed.Store(false)
	c.lastTrimGCCycle.Store(0)
	c.minNextTrimGCCycle.Store(0)
}

func (c *columnBlockCache) Close() {
	if c == nil {
		return
	}
	c.trimLifeMu.Lock()
	c.closed.Store(true)
	c.trimLifeMu.Unlock()
	c.trimWG.Wait()
	c.Clear()
}

func (c *columnBlockCache) Stats() columnBlockCacheStats {
	if c == nil {
		return columnBlockCacheStats{}
	}
	active := 0
	var dictHits, dictMisses, granuleHits, granuleMisses uint64
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		active += len(shard.entries)
		dictHits += shard.dictHits
		dictMisses += shard.dictMisses
		granuleHits += shard.granuleHits
		granuleMisses += shard.granuleMisses
		shard.mu.Unlock()
	}
	dictMisses += c.dictMisses.Load()
	granuleMisses += c.granuleMisses.Load()
	return columnBlockCacheStats{
		Hits:             dictHits + granuleHits,
		Misses:           dictMisses + granuleMisses,
		DictHits:         dictHits,
		DictMisses:       dictMisses,
		GranuleHits:      granuleHits,
		GranuleMisses:    granuleMisses,
		Evictions:        c.evictions.Load(),
		Invalidations:    c.invalidations.Load(),
		RejectedOversize: c.rejectedOversize.Load(),
		ThrashSkipped:    c.thrashSkipped.Load(),
		ActiveEntries:    active,
		UsedBytes:        c.usedBytes.Load(),
		MaxBytes:         c.maxBytes,
	}
}

func invalidateGlobalColumnBlockCacheSegment(rootDir, namespace string, fileID uint32) int {
	return globalColumnBlockCache.Load().InvalidateSegment(rootDir, namespace, fileID)
}

func invalidateGlobalColumnBlockCacheNamespace(rootDir, namespace string) int {
	return globalColumnBlockCache.Load().InvalidateNamespace(rootDir, namespace)
}

func invalidateGlobalColumnBlockCacheRoot(rootDir string) int {
	return globalColumnBlockCache.Load().InvalidateRoot(rootDir)
}

func closeGlobalColumnBlockCache() {
	globalColumnBlockCache.Load().Close()
}
