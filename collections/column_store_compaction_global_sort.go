package collections

import (
	"bufio"
	"bytes"
	"container/heap"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tree-db/compress/s2"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/storagemaintenance"
	"treedb.dev/internal/typedcolumn"
)

const (
	globalSortMaxSpillBuckets                 = 256
	globalSortMaxSamplesTotal                 = 262144
	globalSortSpillBufBytes                   = 64 << 10
	globalSortMaxWorkers                      = 12
	globalSortMergeMaxBucketWorkers           = 12
	defaultGlobalSortMergeMemoryBudgetBytes   = 512 << 20
	globalSortMergeAutoPerWorkerTargetBytes   = 256 << 20
	globalSortScatterAutoPerWorkerTargetBytes = 256 << 20
	globalSortMergeMinPerWorkerBudgetBytes    = 64 << 20
	globalSortExternalRunChunkRows            = 2048
	globalSortMergeMaxFanIn                   = 64
)

// globalSortMergeMaxFanInOverride allows tests to force multi-pass external
// merge fan-in without creating >64 spill files.
var globalSortMergeMaxFanInOverride int

// globalSortScatterWorkersOverride allows tests to force a specific Phase 1
// scatter worker count (still capped by the source part count).
var globalSortScatterWorkersOverride int

// globalSortMergeBucketWorkersOverride allows tests to force a specific
// Phase 3 bucket worker count (still capped by the non-empty bucket count).
var globalSortMergeBucketWorkersOverride int

var (
	globalSortMergeBucketEmitTestHookMu sync.Mutex
	globalSortMergeBucketEmitTestHook   func(bucketIdx int) error
)

func setGlobalSortMergeBucketEmitTestHook(hook func(bucketIdx int) error) func() {
	globalSortMergeBucketEmitTestHookMu.Lock()
	prev := globalSortMergeBucketEmitTestHook
	globalSortMergeBucketEmitTestHook = hook
	globalSortMergeBucketEmitTestHookMu.Unlock()
	return func() {
		globalSortMergeBucketEmitTestHookMu.Lock()
		globalSortMergeBucketEmitTestHook = prev
		globalSortMergeBucketEmitTestHookMu.Unlock()
	}
}

func runGlobalSortMergeBucketEmitTestHook(bucketIdx int) error {
	globalSortMergeBucketEmitTestHookMu.Lock()
	hook := globalSortMergeBucketEmitTestHook
	globalSortMergeBucketEmitTestHookMu.Unlock()
	if hook == nil {
		return nil
	}
	return hook(bucketIdx)
}

func resolveGlobalSortScatterWorkers(explicitMemBudget int64, numParts int) int {
	var autoTotalBudget int64
	if explicitMemBudget <= 0 {
		autoTotalBudget = resolveInsertOnlyMergeWindowMemoryBudgetBytes(0)
	}
	return resolveGlobalSortScatterWorkersWithInputs(
		explicitMemBudget,
		numParts,
		runtime.GOMAXPROCS(0),
		globalSortScatterWorkersOverride,
		autoTotalBudget,
	)
}

func resolveGlobalSortScatterWorkersWithInputs(
	explicitMemBudget int64,
	numParts int,
	maxProcs int,
	workersOverride int,
	autoTotalBudget int64,
) int {
	if numParts <= 0 {
		return 1
	}
	if maxProcs < 1 {
		maxProcs = 1
	}
	workers := maxProcs
	if workers > globalSortMaxWorkers {
		workers = globalSortMaxWorkers
	}
	if workersOverride > 0 {
		workers = workersOverride
	}
	if workers > numParts {
		workers = numParts
	}
	if workers < 1 {
		workers = 1
	}

	if workersOverride > 0 {
		return workers
	}
	if explicitMemBudget > 0 {
		maxByMem := int(explicitMemBudget / globalSortMergeMinPerWorkerBudgetBytes)
		if maxByMem < 1 {
			maxByMem = 1
		}
		if maxByMem < workers {
			workers = maxByMem
		}
		return workers
	}

	totalBudget := autoTotalBudget
	if totalBudget <= 0 {
		totalBudget = defaultGlobalSortMergeMemoryBudgetBytes
	}
	maxByMem := int(totalBudget / globalSortScatterAutoPerWorkerTargetBytes)
	if maxByMem < 1 {
		maxByMem = 1
	}
	if maxByMem < workers {
		workers = maxByMem
	}
	return workers
}

func resolveGlobalSortMergeBucketWorkersAndBudget(explicitMemBudget int64, nonEmptyBuckets int) (int, int64) {
	var autoTotalBudget int64
	if explicitMemBudget <= 0 {
		autoTotalBudget = resolveInsertOnlyMergeWindowMemoryBudgetBytes(0)
	}
	return resolveGlobalSortMergeBucketWorkersAndBudgetWithInputs(
		explicitMemBudget,
		nonEmptyBuckets,
		runtime.GOMAXPROCS(0),
		globalSortMergeBucketWorkersOverride,
		autoTotalBudget,
	)
}

func resolveGlobalSortMergeBucketWorkersAndBudgetWithInputs(
	explicitMemBudget int64,
	nonEmptyBuckets int,
	maxProcs int,
	workersOverride int,
	autoTotalBudget int64,
) (int, int64) {
	if nonEmptyBuckets <= 0 {
		return 1, defaultGlobalSortMergeMemoryBudgetBytes
	}
	if maxProcs < 1 {
		maxProcs = 1
	}
	workers := maxProcs
	if workers > globalSortMergeMaxBucketWorkers {
		workers = globalSortMergeMaxBucketWorkers
	}
	if workersOverride > 0 {
		workers = workersOverride
	}
	if workers > nonEmptyBuckets {
		workers = nonEmptyBuckets
	}
	if workers < 1 {
		workers = 1
	}

	if explicitMemBudget > 0 {
		if workersOverride <= 0 {
			maxByMem := int(explicitMemBudget / globalSortMergeMinPerWorkerBudgetBytes)
			if maxByMem < 1 {
				maxByMem = 1
			}
			if maxByMem < workers {
				workers = maxByMem
			}
		}
		perWorkerBudget := explicitMemBudget / int64(workers)
		if perWorkerBudget < 1 {
			perWorkerBudget = 1
		}
		return workers, perWorkerBudget
	}

	totalBudget := autoTotalBudget
	if totalBudget <= 0 {
		totalBudget = defaultGlobalSortMergeMemoryBudgetBytes
	}
	if workersOverride <= 0 {
		maxByMem := int(totalBudget / globalSortMergeAutoPerWorkerTargetBytes)
		if maxByMem < 1 {
			maxByMem = 1
		}
		if maxByMem < workers {
			workers = maxByMem
		}
	}
	perWorkerBudget := totalBudget / int64(workers)
	if perWorkerBudget > defaultGlobalSortMergeMemoryBudgetBytes {
		perWorkerBudget = defaultGlobalSortMergeMemoryBudgetBytes
	}
	if perWorkerBudget < 1 {
		perWorkerBudget = 1
	}
	return workers, perWorkerBudget
}

// globalSortMergeIntermediatePasses counts intermediate merge passes executed
// by mergeExternalRunBatchToRunFile (observed in unit tests).
var globalSortMergeIntermediatePasses atomic.Int64

type globalSortKeyAtom struct {
	isString bool
	isUint64 bool
	i64      int64
	u64      uint64
	str      string
}

func compareGlobalSortKey(a, b []globalSortKeyAtom, dirs []ColumnSortDirection) int {
	for i := range dirs {
		var cmp int
		if a[i].isString {
			if a[i].str < b[i].str {
				cmp = -1
			} else if a[i].str > b[i].str {
				cmp = 1
			}
		} else if a[i].isUint64 {
			if a[i].u64 < b[i].u64 {
				cmp = -1
			} else if a[i].u64 > b[i].u64 {
				cmp = 1
			}
		} else {
			if a[i].i64 < b[i].i64 {
				cmp = -1
			} else if a[i].i64 > b[i].i64 {
				cmp = 1
			}
		}
		if cmp != 0 {
			if dirs[i] == ColumnSortDescending {
				return -cmp
			}
			return cmp
		}
	}
	return 0
}

func findGlobalSortBucket(splitters [][]globalSortKeyAtom, dirs []ColumnSortDirection, key []globalSortKeyAtom) int {
	lo, hi := 0, len(splitters)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if compareGlobalSortKey(key, splitters[mid], dirs) < 0 {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	return lo
}

func globalSortAtomFromProjectedSlice(col *ProjectedColumnSlice, rowIdx int) (globalSortKeyAtom, error) {
	switch col.Kind {
	case ProjectedColumnInt64:
		return globalSortKeyAtom{i64: col.Int64s[rowIdx]}, nil
	case ProjectedColumnBool:
		var v int64
		if col.Bools[rowIdx] {
			v = 1
		}
		return globalSortKeyAtom{i64: v}, nil
	case ProjectedColumnString:
		if col.DictBytes != nil {
			code := col.DictCodes[rowIdx]
			if code >= 0 && int(code) < len(col.DictBytes) {
				return globalSortKeyAtom{isString: true, str: string(col.DictBytes[code])}, nil
			}
			return globalSortKeyAtom{isString: true}, nil
		}
		if col.Dict != nil {
			code := col.DictCodes[rowIdx]
			if code >= 0 && int(code) < len(col.Dict) {
				return globalSortKeyAtom{isString: true, str: col.Dict[code]}, nil
			}
			return globalSortKeyAtom{isString: true}, nil
		}
		return globalSortKeyAtom{isString: true, str: col.Strings[rowIdx]}, nil
	default:
		return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge unsupported projected sort-key kind %d", col.Kind)
	}
}

func globalSortAtomFromDeclaredValue(v columnDeclaredValue) (globalSortKeyAtom, error) {
	switch v.Type {
	case ColumnStoreValueInt64:
		return globalSortKeyAtom{i64: v.Int64}, nil
	case ColumnStoreValueInt32:
		return globalSortKeyAtom{i64: int64(v.Int32)}, nil
	case ColumnStoreValueInt16:
		return globalSortKeyAtom{i64: int64(v.Int16)}, nil
	case ColumnStoreValueInt8:
		return globalSortKeyAtom{i64: int64(v.Int8)}, nil
	case ColumnStoreValueUint64:
		return globalSortKeyAtom{isUint64: true, u64: v.Uint64}, nil
	case ColumnStoreValueUint32:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint32)}, nil
	case ColumnStoreValueUint16:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint16)}, nil
	case ColumnStoreValueUint8:
		return globalSortKeyAtom{isUint64: true, u64: uint64(v.Uint8)}, nil
	case ColumnStoreValueBool:
		var b int64
		if v.Bool {
			b = 1
		}
		return globalSortKeyAtom{i64: b}, nil
	case ColumnStoreValueString:
		return globalSortKeyAtom{isString: true, str: v.String}, nil
	default:
		return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge unsupported sort-key value type %q", v.Type)
	}
}

// hashCompactBytes computes a fast, allocation-free 64-bit hash for byte slices
// stored in pointer-free compaction string arenas.
func hashCompactBytes(b []byte) uint64 {
	const (
		c1 = 0x9e3779b97f4a7c15
		c2 = 0xbf58476d1ce4e5b9
		c3 = 0x94d049bb133111eb
	)
	h := uint64(len(b)) ^ c1
	i := 0
	for ; i+8 <= len(b); i += 8 {
		k := binary.LittleEndian.Uint64(b[i:])
		k *= c2
		k ^= k >> 30
		k *= c3
		h ^= k
		h = (h<<27|h>>37)*c1 + 0x52dce729
	}
	if i < len(b) {
		var tail uint64
		for shift := uint(0); i < len(b); i, shift = i+1, shift+8 {
			tail |= uint64(b[i]) << shift
		}
		tail *= c2
		tail ^= tail >> 30
		tail *= c3
		h ^= tail
	}
	h ^= h >> 30
	h *= c2
	h ^= h >> 27
	h *= c3
	h ^= h >> 31
	return h
}

// compactStringDictArena stores unique strings for one bucket column in a
// 100% pointer-free contiguous byte arena + uint32 offsets + open-addressing
// hash table (slot = code+1, 0 = empty). This eliminates per-string heap
// allocations and GC pointer scanning of []string and map[string]uint32.
type compactStringDictArena struct {
	arena     []byte
	offsets   []uint32 // len = numUnique + 1; entry c is arena[offsets[c]:offsets[c+1]]
	hashes    []uint64 // len = numUnique; cached 64-bit hash per entry
	slots     []uint32 // power-of-2 open-addressing table storing code+1 (0 = empty)
	mask      uint32
	tableLive bool
}

func (d *compactStringDictArena) init() {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
}

func (d *compactStringDictArena) count() int {
	if len(d.offsets) <= 1 {
		return 0
	}
	return len(d.offsets) - 1
}

func (d *compactStringDictArena) bytesAt(code uint32) []byte {
	start := d.offsets[code]
	end := d.offsets[code+1]
	return d.arena[start:end]
}

func (d *compactStringDictArena) stringAt(code uint32) string {
	return string(d.bytesAt(code))
}

func (d *compactStringDictArena) estimatedBytes() int64 {
	total := int64(len(d.arena)) + int64(len(d.offsets))*4 + int64(len(d.hashes))*8
	if d.tableLive {
		total += int64(len(d.slots)) * 4
	}
	return total
}

func (d *compactStringDictArena) ensureTableFor(minEntries int) {
	need := 64
	for need*2 < minEntries*3 {
		need <<= 1
	}
	if d.tableLive && len(d.slots) >= need {
		return
	}
	if cap(d.slots) >= need {
		d.slots = d.slots[:need]
		clear(d.slots)
	} else {
		d.slots = make([]uint32, need)
	}
	d.mask = uint32(need - 1)
	d.tableLive = true
	for code, h := range d.hashes {
		pos := uint32(h) & d.mask
		for d.slots[pos] != 0 {
			pos = (pos + 1) & d.mask
		}
		d.slots[pos] = uint32(code) + 1
	}
}

func (d *compactStringDictArena) intern(b []byte) (uint32, bool, error) {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
	n := len(d.offsets) - 1
	if !d.tableLive || (n+1)*3 >= len(d.slots)*2 {
		d.ensureTableFor(n + 1)
	}
	h := hashCompactBytes(b)
	mask := d.mask
	slots := d.slots
	arena := d.arena
	offsets := d.offsets
	hashes := d.hashes
	pos := uint32(h) & mask
	for {
		entry := slots[pos]
		if entry == 0 {
			code := uint32(n)
			if uint64(len(arena))+uint64(len(b)) > math.MaxUint32 {
				return 0, false, fmt.Errorf("collections: global sort-merge string arena exceeds uint32 offset capacity")
			}
			if code >= math.MaxUint32-1 {
				return 0, false, fmt.Errorf("collections: global sort-merge string dictionary exceeds uint32 code capacity")
			}
			d.arena = append(d.arena, b...)
			d.offsets = append(d.offsets, uint32(len(d.arena)))
			d.hashes = append(d.hashes, h)
			slots[pos] = code + 1
			return code, true, nil
		}
		code := entry - 1
		if hashes[code] == h {
			start := offsets[code]
			end := offsets[code+1]
			if bytes.Equal(arena[start:end], b) {
				return code, false, nil
			}
		}
		pos = (pos + 1) & mask
	}
}

func compactDictPrefixU64(b []byte) uint64 {
	if len(b) >= 8 {
		return binary.BigEndian.Uint64(b)
	}
	var buf [8]byte
	copy(buf[:], b)
	return binary.BigEndian.Uint64(buf[:])
}

type compactDictSortEntry struct {
	prefix uint64
	code   uint32
}

func sortCompactDictCodes(codes []uint32, arena []byte, offsets []uint32, entriesScratch *[]compactDictSortEntry) {
	n := len(codes)
	if n <= 1 {
		return
	}
	var entries []compactDictSortEntry
	if entriesScratch != nil {
		if cap(*entriesScratch) < n {
			*entriesScratch = make([]compactDictSortEntry, n)
		} else {
			*entriesScratch = (*entriesScratch)[:n]
		}
		entries = *entriesScratch
	} else {
		entries = make([]compactDictSortEntry, n)
	}
	for i, c := range codes {
		entries[i] = compactDictSortEntry{
			prefix: compactDictPrefixU64(arena[offsets[c]:offsets[c+1]]),
			code:   c,
		}
	}
	slices.SortFunc(entries, func(a, b compactDictSortEntry) int {
		if a.prefix != b.prefix {
			if a.prefix < b.prefix {
				return -1
			}
			return 1
		}
		sa := arena[offsets[a.code]:offsets[a.code+1]]
		sb := arena[offsets[b.code]:offsets[b.code+1]]
		if len(sa) >= 8 && len(sb) >= 8 {
			return bytes.Compare(sa[8:], sb[8:])
		}
		return bytes.Compare(sa, sb)
	})
	for i := range entries {
		codes[i] = entries[i].code
	}
}

func (d *compactStringDictArena) reserve(addEntries int, addArenaBytes int) {
	if len(d.offsets) == 0 {
		d.offsets = append(d.offsets, 0)
	}
	if addEntries <= 0 {
		return
	}
	cur := len(d.offsets) - 1
	target := cur + addEntries
	if cap(d.offsets) < target+1 {
		d.offsets = slices.Grow(d.offsets, addEntries)
	}
	if cap(d.hashes) < target {
		d.hashes = slices.Grow(d.hashes, addEntries)
	}
	if addArenaBytes > 0 && cap(d.arena)-len(d.arena) < addArenaBytes {
		d.arena = slices.Grow(d.arena, addArenaBytes)
	}
	if !d.tableLive || target*3 >= len(d.slots)*2 {
		d.ensureTableFor(target)
	}
}

func (d *compactStringDictArena) seal() {
	d.tableLive = false
	if cap(d.slots) > 1<<20 {
		d.slots = nil
		d.mask = 0
	}
}

func (d *compactStringDictArena) reset(dropLarge bool) {
	if dropLarge {
		d.arena = nil
		d.offsets = nil
		d.hashes = nil
		d.slots = nil
		d.mask = 0
		d.tableLive = false
		return
	}
	d.arena = d.arena[:0]
	if cap(d.offsets) > 0 {
		d.offsets = append(d.offsets[:0], 0)
	} else {
		d.offsets = nil
	}
	d.hashes = d.hashes[:0]
	d.slots = d.slots[:0]
	d.mask = 0
	d.tableLive = false
}

// compactBucketColumn holds one column of a partitioned bucket in exact-width,
// pointer-free typed slices (plus a pointer-free contiguous string arena for
// dictionary-coded strings), eliminating per-row DeclaredValue / []string GC
// overhead and minimizing memory bandwidth during sort-merge.
type compactBucketColumn struct {
	spec     ColumnStoreColumn
	flags    []uint8 // nil if all rows are present & non-null; else 0=missing, 1=null, 2=present
	flagsBuf []uint8 // reusable backing buffer for flags across bucket resets
	i64      []int64
	i32      []int32
	i16      []int16
	i8       []int8
	u64      []uint64
	u32      []uint32
	u16      []uint16
	u8       []uint8
	f64      []float64
	f32      []float32
	bools    []bool
	strDict  compactStringDictArena
	codes    []uint32
	fallback []columnDeclaredValue
}

func (col *compactBucketColumn) fixedRowBytes() int64 {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueUint64, ColumnStoreValueDouble:
		return 8
	case ColumnStoreValueInt32, ColumnStoreValueUint32, ColumnStoreValueFloat32, ColumnStoreValueString:
		return 4
	case ColumnStoreValueInt16, ColumnStoreValueUint16:
		return 2
	case ColumnStoreValueInt8, ColumnStoreValueUint8, ColumnStoreValueBool:
		return 1
	default:
		return 256
	}
}

const (
	compactFlagMissing uint8 = 0
	compactFlagNull    uint8 = 1
	compactFlagPresent uint8 = 2
)

func (col *compactBucketColumn) ensureFlags(n int) {
	if col.flags != nil {
		return
	}
	if cap(col.flagsBuf) < n {
		col.flagsBuf = make([]uint8, n)
	} else {
		col.flagsBuf = col.flagsBuf[:n]
	}
	for i := range col.flagsBuf {
		col.flagsBuf[i] = compactFlagPresent
	}
	col.flags = col.flagsBuf
}

func (col *compactBucketColumn) isCompactScalar() bool {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
		ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8,
		ColumnStoreValueDouble, ColumnStoreValueFloat32, ColumnStoreValueBool, ColumnStoreValueString:
		return true
	default:
		return false
	}
}

func (col *compactBucketColumn) capacityBytes() int64 {
	total := int64(cap(col.flagsBuf))
	if cap(col.flags) > cap(col.flagsBuf) {
		total = int64(cap(col.flags))
	}
	total += int64(cap(col.i64)) * 8
	total += int64(cap(col.i32)) * 4
	total += int64(cap(col.i16)) * 2
	total += int64(cap(col.i8))
	total += int64(cap(col.u64)) * 8
	total += int64(cap(col.u32)) * 4
	total += int64(cap(col.u16)) * 2
	total += int64(cap(col.u8))
	total += int64(cap(col.f64)) * 8
	total += int64(cap(col.f32)) * 4
	total += int64(cap(col.bools))
	total += int64(cap(col.codes)) * 4
	total += int64(cap(col.strDict.arena)) + int64(cap(col.strDict.offsets))*4 + int64(cap(col.strDict.hashes))*8 + int64(cap(col.strDict.slots))*4
	total += int64(cap(col.fallback)) * 256
	return total
}

func (col *compactBucketColumn) reset(dropLarge bool) {
	if cap(col.flags) > cap(col.flagsBuf) {
		col.flagsBuf = col.flags
	}
	col.flags = nil
	if dropLarge {
		col.flagsBuf = nil
		col.i64 = nil
		col.i32 = nil
		col.i16 = nil
		col.i8 = nil
		col.u64 = nil
		col.u32 = nil
		col.u16 = nil
		col.u8 = nil
		col.f64 = nil
		col.f32 = nil
		col.bools = nil
		col.codes = nil
		col.strDict.reset(true)
		col.fallback = nil
		return
	}
	col.flagsBuf = col.flagsBuf[:0]
	col.i64 = col.i64[:0]
	col.i32 = col.i32[:0]
	col.i16 = col.i16[:0]
	col.i8 = col.i8[:0]
	col.u64 = col.u64[:0]
	col.u32 = col.u32[:0]
	col.u16 = col.u16[:0]
	col.u8 = col.u8[:0]
	col.f64 = col.f64[:0]
	col.f32 = col.f32[:0]
	col.bools = col.bools[:0]
	col.codes = col.codes[:0]
	col.strDict.reset(false)
	if len(col.fallback) > 0 {
		clear(col.fallback)
		col.fallback = col.fallback[:0]
	}
}

func (col *compactBucketColumn) valueAt(rowIdx int) columnDeclaredValue {
	if !col.isCompactScalar() {
		return col.fallback[rowIdx]
	}
	if col.flags != nil {
		switch col.flags[rowIdx] {
		case compactFlagMissing:
			return columnDeclaredValue{Type: col.spec.ValueType, Present: false, Null: true}
		case compactFlagNull:
			return columnDeclaredValue{Type: col.spec.ValueType, Present: true, Null: true}
		}
	}
	out := columnDeclaredValue{Type: col.spec.ValueType, Present: true}
	switch col.spec.ValueType {
	case ColumnStoreValueInt64:
		out.Int64 = col.i64[rowIdx]
	case ColumnStoreValueInt32:
		out.Int32 = col.i32[rowIdx]
	case ColumnStoreValueInt16:
		out.Int16 = col.i16[rowIdx]
	case ColumnStoreValueInt8:
		out.Int8 = col.i8[rowIdx]
	case ColumnStoreValueUint64:
		out.Uint64 = col.u64[rowIdx]
	case ColumnStoreValueUint32:
		out.Uint32 = col.u32[rowIdx]
	case ColumnStoreValueUint16:
		out.Uint16 = col.u16[rowIdx]
	case ColumnStoreValueUint8:
		out.Uint8 = col.u8[rowIdx]
	case ColumnStoreValueDouble:
		out.Double = col.f64[rowIdx]
	case ColumnStoreValueFloat32:
		out.Float32 = col.f32[rowIdx]
	case ColumnStoreValueBool:
		out.Bool = col.bools[rowIdx]
	case ColumnStoreValueString:
		out.String = col.strDict.stringAt(col.codes[rowIdx])
	}
	return out
}

func (col *compactBucketColumn) sortAtomAt(rowIdx int) (globalSortKeyAtom, error) {
	switch col.spec.ValueType {
	case ColumnStoreValueInt64:
		return globalSortKeyAtom{i64: col.i64[rowIdx]}, nil
	case ColumnStoreValueInt32:
		return globalSortKeyAtom{i64: int64(col.i32[rowIdx])}, nil
	case ColumnStoreValueInt16:
		return globalSortKeyAtom{i64: int64(col.i16[rowIdx])}, nil
	case ColumnStoreValueInt8:
		return globalSortKeyAtom{i64: int64(col.i8[rowIdx])}, nil
	case ColumnStoreValueUint64:
		return globalSortKeyAtom{isUint64: true, u64: col.u64[rowIdx]}, nil
	case ColumnStoreValueUint32:
		return globalSortKeyAtom{isUint64: true, u64: uint64(col.u32[rowIdx])}, nil
	case ColumnStoreValueUint16:
		return globalSortKeyAtom{isUint64: true, u64: uint64(col.u16[rowIdx])}, nil
	case ColumnStoreValueUint8:
		return globalSortKeyAtom{isUint64: true, u64: uint64(col.u8[rowIdx])}, nil
	case ColumnStoreValueBool:
		var b int64
		if col.bools[rowIdx] {
			b = 1
		}
		return globalSortKeyAtom{i64: b}, nil
	case ColumnStoreValueString:
		return globalSortKeyAtom{isString: true, str: col.strDict.stringAt(col.codes[rowIdx])}, nil
	default:
		return globalSortAtomFromDeclaredValue(col.valueAt(rowIdx))
	}
}

type compactSortBucket struct {
	rows        int
	approxBytes int64
	idArena     []byte
	idOffsets   []uint32
	cols        []compactBucketColumn
	colByPath   map[string]int
	colByName   map[string]int
}

func newCompactSortBucket(specs []ColumnStoreColumn, rowHint int) *compactSortBucket {
	b := &compactSortBucket{
		idOffsets: make([]uint32, 1, rowHint+1),
		cols:      make([]compactBucketColumn, len(specs)),
		colByPath: make(map[string]int, len(specs)),
		colByName: make(map[string]int, len(specs)),
	}
	for i, sp := range specs {
		b.cols[i].spec = sp
		if sp.Path != "" {
			b.colByPath[sp.Path] = i
		}
		if sp.Name != "" {
			b.colByName[sp.Name] = i
		}
		if rowHint > 0 {
			switch sp.ValueType {
			case ColumnStoreValueInt64:
				b.cols[i].i64 = make([]int64, 0, rowHint)
			case ColumnStoreValueInt32:
				b.cols[i].i32 = make([]int32, 0, rowHint)
			case ColumnStoreValueInt16:
				b.cols[i].i16 = make([]int16, 0, rowHint)
			case ColumnStoreValueInt8:
				b.cols[i].i8 = make([]int8, 0, rowHint)
			case ColumnStoreValueUint64:
				b.cols[i].u64 = make([]uint64, 0, rowHint)
			case ColumnStoreValueUint32:
				b.cols[i].u32 = make([]uint32, 0, rowHint)
			case ColumnStoreValueUint16:
				b.cols[i].u16 = make([]uint16, 0, rowHint)
			case ColumnStoreValueUint8:
				b.cols[i].u8 = make([]uint8, 0, rowHint)
			case ColumnStoreValueDouble:
				b.cols[i].f64 = make([]float64, 0, rowHint)
			case ColumnStoreValueFloat32:
				b.cols[i].f32 = make([]float32, 0, rowHint)
			case ColumnStoreValueBool:
				b.cols[i].bools = make([]bool, 0, rowHint)
			case ColumnStoreValueString:
				b.cols[i].codes = make([]uint32, 0, rowHint)
				b.cols[i].strDict.init()
			default:
				b.cols[i].fallback = make([]columnDeclaredValue, 0, rowHint)
			}
		} else if sp.ValueType == ColumnStoreValueString {
			b.cols[i].strDict.init()
		}
	}
	b.recomputeEstimatedBytes()
	return b
}

func (b *compactSortBucket) capacityBytes() int64 {
	if b == nil {
		return 0
	}
	total := int64(cap(b.idArena)) + int64(cap(b.idOffsets))*4
	for i := range b.cols {
		total += b.cols[i].capacityBytes()
	}
	return total
}

func (b *compactSortBucket) ensureRowCapacity(rowHint int) {
	if b == nil || rowHint <= 0 {
		return
	}
	if cap(b.idOffsets) < rowHint+1 {
		b.idOffsets = slices.Grow(b.idOffsets, rowHint+1-len(b.idOffsets))
	}
	if cap(b.idArena) < rowHint*8 {
		b.idArena = slices.Grow(b.idArena, rowHint*8-len(b.idArena))
	}
	for i := range b.cols {
		col := &b.cols[i]
		switch col.spec.ValueType {
		case ColumnStoreValueInt64:
			if cap(col.i64) < rowHint {
				col.i64 = slices.Grow(col.i64, rowHint-len(col.i64))
			}
		case ColumnStoreValueInt32:
			if cap(col.i32) < rowHint {
				col.i32 = slices.Grow(col.i32, rowHint-len(col.i32))
			}
		case ColumnStoreValueInt16:
			if cap(col.i16) < rowHint {
				col.i16 = slices.Grow(col.i16, rowHint-len(col.i16))
			}
		case ColumnStoreValueInt8:
			if cap(col.i8) < rowHint {
				col.i8 = slices.Grow(col.i8, rowHint-len(col.i8))
			}
		case ColumnStoreValueUint64:
			if cap(col.u64) < rowHint {
				col.u64 = slices.Grow(col.u64, rowHint-len(col.u64))
			}
		case ColumnStoreValueUint32:
			if cap(col.u32) < rowHint {
				col.u32 = slices.Grow(col.u32, rowHint-len(col.u32))
			}
		case ColumnStoreValueUint16:
			if cap(col.u16) < rowHint {
				col.u16 = slices.Grow(col.u16, rowHint-len(col.u16))
			}
		case ColumnStoreValueUint8:
			if cap(col.u8) < rowHint {
				col.u8 = slices.Grow(col.u8, rowHint-len(col.u8))
			}
		case ColumnStoreValueDouble:
			if cap(col.f64) < rowHint {
				col.f64 = slices.Grow(col.f64, rowHint-len(col.f64))
			}
		case ColumnStoreValueFloat32:
			if cap(col.f32) < rowHint {
				col.f32 = slices.Grow(col.f32, rowHint-len(col.f32))
			}
		case ColumnStoreValueBool:
			if cap(col.bools) < rowHint {
				col.bools = slices.Grow(col.bools, rowHint-len(col.bools))
			}
		case ColumnStoreValueString:
			if cap(col.codes) < rowHint {
				col.codes = slices.Grow(col.codes, rowHint-len(col.codes))
			}
		}
	}
}

func (b *compactSortBucket) reset(maxRetainBytes int64) {
	if b == nil {
		return
	}
	dropLarge := maxRetainBytes > 0 && b.capacityBytes() > maxRetainBytes
	b.rows = 0
	if dropLarge {
		b.idArena = nil
		b.idOffsets = make([]uint32, 1)
	} else {
		b.idArena = b.idArena[:0]
		b.idOffsets = append(b.idOffsets[:0], 0)
	}
	for i := range b.cols {
		b.cols[i].reset(dropLarge)
		if b.cols[i].spec.ValueType == ColumnStoreValueString {
			b.cols[i].strDict.init()
		}
	}
	b.recomputeEstimatedBytes()
}

func (b *compactSortBucket) sealDictionaries() {
	for i := range b.cols {
		b.cols[i].strDict.seal()
	}
	b.recomputeEstimatedBytes()
}

func (b *compactSortBucket) idAt(rowIdx int) []byte {
	start := b.idOffsets[rowIdx]
	end := b.idOffsets[rowIdx+1]
	return b.idArena[start:end:end]
}

// compactBucketRowView projects a compactSortBucket (or a sorted sub-range
// order[start:end]) as both a columnDeclaredRowSource (for row-owned assets)
// and a typedColumnAdapterIndexedRowSource (for typed_column_part building)
// with zero []columnDeclaredRow slab allocations.
type compactBucketRowView struct {
	bucket      *compactSortBucket
	order       []uint32 // nil => identity 0..bucket.rows-1
	rowAssetIdx []int    // indices into bucket.cols for TypedStorageOwnerRowAsset columns
	rowValBuf   []columnDeclaredValue
}

func (v *compactBucketRowView) Len() int {
	if v.order != nil {
		return len(v.order)
	}
	return v.bucket.rows
}

func (v *compactBucketRowView) rawRow(i int) int {
	if v.order != nil {
		return int(v.order[i])
	}
	return i
}

// Row implements columnDeclaredRowSource for row-asset preparation.
func (v *compactBucketRowView) Row(i int) (columnDeclaredRow, error) {
	r := v.rawRow(i)
	id := v.bucket.idAt(r)
	if len(v.rowAssetIdx) == 0 {
		return columnDeclaredRow{ID: id}, nil
	}
	if len(v.rowValBuf) != len(v.rowAssetIdx) {
		v.rowValBuf = make([]columnDeclaredValue, len(v.rowAssetIdx))
	}
	for dstIdx, colIdx := range v.rowAssetIdx {
		v.rowValBuf[dstIdx] = v.bucket.cols[colIdx].valueAt(r)
	}
	return columnDeclaredRow{ID: id, Values: v.rowValBuf}, nil
}

// PrimaryID implements typedColumnAdapterRowSource.
func (v *compactBucketRowView) PrimaryID(i int) int64 {
	return int64(i)
}

// ValueIndex implements typedColumnAdapterIndexedRowSource.
func (v *compactBucketRowView) ValueIndex(column typedColumnAdapterColumn) (int, error) {
	if column.Field.Path != "" {
		if idx, ok := v.bucket.colByPath[column.Field.Path]; ok {
			return idx, nil
		}
	}
	if column.Field.Name != "" {
		if idx, ok := v.bucket.colByName[column.Field.Name]; ok {
			return idx, nil
		}
	}
	return -1, fmt.Errorf("collections: global sort-merge missing bucket column %q (path=%q)", column.Field.Name, column.Field.Path)
}

// ValueAt implements typedColumnAdapterIndexedRowSource (read-only, race-free).
func (v *compactBucketRowView) ValueAt(i, valueIdx int) (columnDeclaredValue, bool, error) {
	if valueIdx < 0 || valueIdx >= len(v.bucket.cols) {
		return columnDeclaredValue{}, false, fmt.Errorf("collections: global sort-merge invalid column index %d", valueIdx)
	}
	return v.bucket.cols[valueIdx].valueAt(v.rawRow(i)), true, nil
}

// Value implements typedColumnAdapterRowSource.
func (v *compactBucketRowView) Value(i int, column typedColumnAdapterColumn) (columnDeclaredValue, bool, error) {
	idx, err := v.ValueIndex(column)
	if err != nil {
		return columnDeclaredValue{}, false, err
	}
	return v.ValueAt(i, idx)
}

func (v *compactBucketRowView) materializeDeclaredRows() ([]columnDeclaredRow, [][]columnDeclaredValue) {
	n := v.Len()
	numCols := len(v.bucket.cols)
	rows := make([]columnDeclaredRow, n)
	if n == 0 {
		return rows, nil
	}
	var totalIDBytes int
	for i := 0; i < n; i++ {
		totalIDBytes += len(v.bucket.idAt(v.rawRow(i)))
	}
	idSlab := make([]byte, totalIDBytes)
	idPos := 0
	var slabs [][]columnDeclaredValue
	if numCols > 0 {
		const slabRows = 4096
		for start := 0; start < n; start += slabRows {
			end := start + slabRows
			if end > n {
				end = n
			}
			slab := acquireColumnDeclaredValueSlabLoose((end - start) * numCols)
			slabs = append(slabs, slab)
			for i := start; i < end; i++ {
				r := v.rawRow(i)
				off := (i - start) * numCols
				vals := slab[off : off+numCols : off+numCols]
				for c := 0; c < numCols; c++ {
					vals[c] = v.bucket.cols[c].valueAt(r)
				}
				srcID := v.bucket.idAt(r)
				copy(idSlab[idPos:], srcID)
				id := idSlab[idPos : idPos+len(srcID) : idPos+len(srcID)]
				idPos += len(srcID)
				rows[i] = columnDeclaredRow{
					ID:     id,
					Values: vals,
				}
			}
		}
	} else {
		for i := 0; i < n; i++ {
			srcID := v.bucket.idAt(v.rawRow(i))
			copy(idSlab[idPos:], srcID)
			id := idSlab[idPos : idPos+len(srcID) : idPos+len(srcID)]
			idPos += len(srcID)
			rows[i] = columnDeclaredRow{ID: id}
		}
	}
	return rows, slabs
}

// --- Spill chunk binary codec ---

func appendUvarint(dst []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(dst, tmp[:n]...)
}

func encodeDeclaredValueBinary(dst []byte, v columnDeclaredValue) []byte {
	var flag uint8 = compactFlagPresent
	if !v.Present {
		flag = compactFlagMissing
	} else if v.Null {
		flag = compactFlagNull
	}
	dst = append(dst, flag)
	if flag != compactFlagPresent {
		return dst
	}
	switch v.Type {
	case ColumnStoreValueInt64:
		dst = binary.LittleEndian.AppendUint64(dst, uint64(v.Int64))
	case ColumnStoreValueInt32:
		dst = binary.LittleEndian.AppendUint32(dst, uint32(v.Int32))
	case ColumnStoreValueInt16:
		dst = binary.LittleEndian.AppendUint16(dst, uint16(v.Int16))
	case ColumnStoreValueInt8:
		dst = append(dst, byte(v.Int8))
	case ColumnStoreValueUint64:
		dst = binary.LittleEndian.AppendUint64(dst, v.Uint64)
	case ColumnStoreValueUint32:
		dst = binary.LittleEndian.AppendUint32(dst, v.Uint32)
	case ColumnStoreValueUint16:
		dst = binary.LittleEndian.AppendUint16(dst, v.Uint16)
	case ColumnStoreValueUint8:
		dst = append(dst, v.Uint8)
	case ColumnStoreValueDouble:
		dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(v.Double))
	case ColumnStoreValueFloat32:
		dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(v.Float32))
	case ColumnStoreValueFloat16:
		dst = binary.LittleEndian.AppendUint16(dst, v.Float16)
	case ColumnStoreValueBFloat16:
		dst = binary.LittleEndian.AppendUint16(dst, v.BFloat16)
	case ColumnStoreValueBool:
		if v.Bool {
			dst = append(dst, 1)
		} else {
			dst = append(dst, 0)
		}
	case ColumnStoreValueString:
		dst = appendUvarint(dst, uint64(len(v.String)))
		dst = append(dst, v.String...)
	case ColumnStoreValueBytes:
		dst = appendUvarint(dst, uint64(len(v.Bytes)))
		dst = append(dst, v.Bytes...)
	case ColumnStoreValueFloat32Vector:
		dst = appendUvarint(dst, uint64(len(v.Float32Vector)))
		for _, f := range v.Float32Vector {
			dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(f))
		}
	case ColumnStoreValueUint32List:
		dst = appendUvarint(dst, uint64(len(v.Uint32List)))
		for _, u := range v.Uint32List {
			dst = binary.LittleEndian.AppendUint32(dst, u)
		}
	case ColumnStoreValueAdjacencyList:
		dst = appendUvarint(dst, uint64(len(v.AdjacencyList)))
		for _, u := range v.AdjacencyList {
			dst = binary.LittleEndian.AppendUint32(dst, u)
		}
	default:
		// DenseNumericVector / packed vector types.
		dst = appendUvarint(dst, uint64(len(v.DenseNumericVector)))
		dst = append(dst, v.DenseNumericVector...)
		dst = appendUvarint(dst, uint64(len(v.Bytes)))
		dst = append(dst, v.Bytes...)
		dst = appendUvarint(dst, uint64(v.ElementsPerRow))
		dst = appendUvarint(dst, uint64(v.BitsPerElement))
		dst = appendUvarint(dst, uint64(v.BytesPerRow))
	}
	return dst
}

type spillChunkReader struct {
	data []byte
	pos  int
}

func (r *spillChunkReader) readByte() (byte, error) {
	if r.pos >= len(r.data) {
		return 0, io.ErrUnexpectedEOF
	}
	b := r.data[r.pos]
	r.pos++
	return b, nil
}

func (r *spillChunkReader) readBytes(n int) ([]byte, error) {
	if n < 0 || r.pos+n > len(r.data) {
		return nil, io.ErrUnexpectedEOF
	}
	out := r.data[r.pos : r.pos+n]
	r.pos += n
	return out, nil
}

func (r *spillChunkReader) readUvarint() (uint64, error) {
	v, n := binary.Uvarint(r.data[r.pos:])
	if n <= 0 {
		return 0, io.ErrUnexpectedEOF
	}
	r.pos += n
	return v, nil
}

func (r *spillChunkReader) readUint32() (uint32, error) {
	b, err := r.readBytes(4)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint32(b), nil
}

func (r *spillChunkReader) readUint64() (uint64, error) {
	b, err := r.readBytes(8)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint64(b), nil
}

func (r *spillChunkReader) readUint16() (uint16, error) {
	b, err := r.readBytes(2)
	if err != nil {
		return 0, err
	}
	return binary.LittleEndian.Uint16(b), nil
}

func decodeDeclaredValueBinary(r *spillChunkReader, vt ColumnStoreValueType) (columnDeclaredValue, error) {
	flag, err := r.readByte()
	if err != nil {
		return columnDeclaredValue{}, err
	}
	switch flag {
	case compactFlagMissing:
		return columnDeclaredValue{Type: vt, Present: false, Null: true}, nil
	case compactFlagNull:
		return columnDeclaredValue{Type: vt, Present: true, Null: true}, nil
	case compactFlagPresent:
	default:
		return columnDeclaredValue{}, fmt.Errorf("collections: corrupt spill value flag %d", flag)
	}
	out := columnDeclaredValue{Type: vt, Present: true}
	switch vt {
	case ColumnStoreValueInt64:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Int64 = int64(u)
	case ColumnStoreValueInt32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Int32 = int32(u)
	case ColumnStoreValueInt16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Int16 = int16(u)
	case ColumnStoreValueInt8:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Int8 = int8(b)
	case ColumnStoreValueUint64:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Uint64 = u
	case ColumnStoreValueUint32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Uint32 = u
	case ColumnStoreValueUint16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Uint16 = u
	case ColumnStoreValueUint8:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Uint8 = b
	case ColumnStoreValueDouble:
		u, err := r.readUint64()
		if err != nil {
			return out, err
		}
		out.Double = math.Float64frombits(u)
	case ColumnStoreValueFloat32:
		u, err := r.readUint32()
		if err != nil {
			return out, err
		}
		out.Float32 = math.Float32frombits(u)
	case ColumnStoreValueFloat16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.Float16 = u
	case ColumnStoreValueBFloat16:
		u, err := r.readUint16()
		if err != nil {
			return out, err
		}
		out.BFloat16 = u
	case ColumnStoreValueBool:
		b, err := r.readByte()
		if err != nil {
			return out, err
		}
		out.Bool = b != 0
	case ColumnStoreValueString:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		b, err := r.readBytes(int(n))
		if err != nil {
			return out, err
		}
		out.String = string(b)
	case ColumnStoreValueBytes:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		b, err := r.readBytes(int(n))
		if err != nil {
			return out, err
		}
		out.Bytes = bytes.Clone(b)
	case ColumnStoreValueFloat32Vector:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		vec := make([]float32, int(n))
		for i := range vec {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			vec[i] = math.Float32frombits(u)
		}
		out.Float32Vector = vec
	case ColumnStoreValueUint32List:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		list := make([]uint32, int(n))
		for i := range list {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			list[i] = u
		}
		out.Uint32List = list
	case ColumnStoreValueAdjacencyList:
		n, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		list := make([]uint32, int(n))
		for i := range list {
			u, err := r.readUint32()
			if err != nil {
				return out, err
			}
			list[i] = u
		}
		out.AdjacencyList = list
	default:
		dn, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		db, err := r.readBytes(int(dn))
		if err != nil {
			return out, err
		}
		if len(db) > 0 {
			out.DenseNumericVector = bytes.Clone(db)
		}
		bn, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bb, err := r.readBytes(int(bn))
		if err != nil {
			return out, err
		}
		if len(bb) > 0 {
			out.Bytes = bytes.Clone(bb)
		}
		ep, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bp, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		bpr, err := r.readUvarint()
		if err != nil {
			return out, err
		}
		out.ElementsPerRow = int(ep)
		out.BitsPerElement = int(bp)
		out.BytesPerRow = int(bpr)
	}
	return out, nil
}

type spillRowRef struct {
	physRow uint32
	partRow uint32
}

// globalSortPartIDs holds row IDs for one L0 part in a 100% pointer-free
// representation (eliminating [][]byte slice headers during scatter/merge).
type globalSortPartIDs struct {
	isDenseRange bool
	baseID       uint64
	fixedWidth   int
	arena        []byte
	offsets      []uint32
}

func (p *globalSortPartIDs) reset() {
	p.isDenseRange = false
	p.baseID = 0
	p.fixedWidth = 0
	p.arena = p.arena[:0]
	p.offsets = append(p.offsets[:0], 0)
}

func (p *globalSortPartIDs) appendID(id []byte) error {
	if uint64(len(p.arena))+uint64(len(id)) > math.MaxUint32 {
		return fmt.Errorf("collections: global sort-merge part id arena exceeds uint32 capacity")
	}
	if len(p.offsets) == 0 {
		p.offsets = append(p.offsets, 0)
	}
	p.arena = append(p.arena, id...)
	p.offsets = append(p.offsets, uint32(len(p.arena)))
	return nil
}

type globalSortTypedPartColKind uint8

const (
	gsPartColNone globalSortTypedPartColKind = iota
	gsPartColInt64
	gsPartColInt32
	gsPartColInt16
	gsPartColInt8
	gsPartColUint64
	gsPartColUint32
	gsPartColUint16
	gsPartColUint8
	gsPartColFloat64
	gsPartColFloat32
	gsPartColInt64Float64 // legacy int64-bit-encoded double
	gsPartColInt64Float32 // legacy int64-bit-encoded float32
	gsPartColBool
	gsPartColString
	gsPartColNullableScalar
	gsPartColFallback
)

type globalSortTypedPartCol struct {
	kind         globalSortTypedPartColKind
	scalarType   typedColumnCompactScalarType
	valueType    ColumnStoreValueType
	colName      string
	i64          []int64
	i32          []int32
	i16          []int16
	i8           []int8
	u64          []uint64
	u32          []uint32
	u16          []uint16
	u8           []uint8
	f64          []float64
	f32          []float32
	nulls        []bool
	defaults     []bool
	dictByCode   []string
	revDict      map[int64]string
	fallbackVals []columnDeclaredValue
}

// globalSortTypedPartBuffer decodes an entire typed_column_part directly into
// worker-reusable, pointer-free flat numeric slices without boxing primitive
// scalar or native float columns into []columnDeclaredValue.
type globalSortTypedPartBuffer struct {
	rows              int
	primaryIDs        []int64
	rowByPrimaryID    []int
	hasRowByPrimaryID bool
	columns           []globalSortTypedPartCol

	// Reusable per-worker decode scratch across parts.
	reader          typedcolumn.GranuleReader
	scanDst         map[string][]int64
	denseNames      []string
	denseColIndices []int
	i8Scratch       []int8
	u8Scratch       []uint8
	i16Scratch      []int16
	u16Scratch      []uint16
	i32Scratch      []int32
	u32Scratch      []uint32
	u64Scratch      []uint64
	f32Scratch      []float32
	f64Scratch      []float64
	nullValScratch  []int64
	nullFlagScratch []bool
	defFlagScratch  []bool
}

func (d *globalSortTypedPartBuffer) resetRefs() {
	d.rows = 0
	d.primaryIDs = nil
	d.hasRowByPrimaryID = false
	for i := range d.columns {
		c := &d.columns[i]
		c.kind = gsPartColNone
		c.dictByCode = nil
		c.revDict = nil
		c.fallbackVals = nil
	}
}

func (d *globalSortTypedPartBuffer) resolveRow(rowIdx int) (int, error) {
	if rowIdx < 0 || rowIdx >= d.rows {
		return 0, fmt.Errorf("collections: typed-column reconstruction row_index=%d outside typed_column_part rows=%d", rowIdx, d.rows)
	}
	if d.hasRowByPrimaryID {
		partRow := d.rowByPrimaryID[rowIdx]
		if partRow < 0 {
			return 0, fmt.Errorf("collections: typed-column reconstruction missing locator for row_index=%d", rowIdx)
		}
		return partRow, nil
	}
	if d.primaryIDs[rowIdx] != int64(rowIdx) {
		return 0, fmt.Errorf("collections: typed-column reconstruction locator=%d want row_index=%d", d.primaryIDs[rowIdx], rowIdx)
	}
	return rowIdx, nil
}

func (d *globalSortTypedPartBuffer) sortAtomAt(colIdx, partRow int) (globalSortKeyAtom, error) {
	c := &d.columns[colIdx]
	switch c.kind {
	case gsPartColInt64, gsPartColBool:
		return globalSortKeyAtom{i64: c.i64[partRow]}, nil
	case gsPartColInt32:
		return globalSortKeyAtom{i64: int64(c.i32[partRow])}, nil
	case gsPartColInt16:
		return globalSortKeyAtom{i64: int64(c.i16[partRow])}, nil
	case gsPartColInt8:
		return globalSortKeyAtom{i64: int64(c.i8[partRow])}, nil
	case gsPartColUint64:
		return globalSortKeyAtom{isUint64: true, u64: c.u64[partRow]}, nil
	case gsPartColUint32:
		return globalSortKeyAtom{isUint64: true, u64: uint64(c.u32[partRow])}, nil
	case gsPartColUint16:
		return globalSortKeyAtom{isUint64: true, u64: uint64(c.u16[partRow])}, nil
	case gsPartColUint8:
		return globalSortKeyAtom{isUint64: true, u64: uint64(c.u8[partRow])}, nil
	case gsPartColString:
		code := c.i64[partRow]
		if uint64(code) < uint64(len(c.dictByCode)) {
			return globalSortKeyAtom{isString: true, str: c.dictByCode[code]}, nil
		}
		if s, ok := c.revDict[code]; ok {
			return globalSortKeyAtom{isString: true, str: s}, nil
		}
		return globalSortKeyAtom{}, fmt.Errorf("collections: global sort-merge missing string dictionary code %d for column %q", code, c.colName)
	case gsPartColNullableScalar:
		var dv columnDeclaredValue
		if err := d.writeValueAt(colIdx, partRow, &dv); err != nil {
			return globalSortKeyAtom{}, err
		}
		return globalSortAtomFromDeclaredValue(dv)
	case gsPartColFallback:
		if partRow >= 0 && partRow < len(c.fallbackVals) {
			return globalSortAtomFromDeclaredValue(c.fallbackVals[partRow])
		}
	}
	var dv columnDeclaredValue
	if err := d.writeValueAt(colIdx, partRow, &dv); err != nil {
		return globalSortKeyAtom{}, err
	}
	return globalSortAtomFromDeclaredValue(dv)
}

func (d *globalSortTypedPartBuffer) writeValueAt(colIdx, partRow int, dst *columnDeclaredValue) error {
	c := &d.columns[colIdx]
	switch c.kind {
	case gsPartColInt64:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int64: c.i64[partRow]}
		return nil
	case gsPartColInt32:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int32: c.i32[partRow]}
		return nil
	case gsPartColInt16:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int16: c.i16[partRow]}
		return nil
	case gsPartColInt8:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int8: c.i8[partRow]}
		return nil
	case gsPartColUint64:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Uint64: c.u64[partRow]}
		return nil
	case gsPartColUint32:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Uint32: c.u32[partRow]}
		return nil
	case gsPartColUint16:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Uint16: c.u16[partRow]}
		return nil
	case gsPartColUint8:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Uint8: c.u8[partRow]}
		return nil
	case gsPartColFloat64:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Double: c.f64[partRow]}
		return nil
	case gsPartColFloat32:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Float32: c.f32[partRow]}
		return nil
	case gsPartColInt64Float64:
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Double: math.Float64frombits(uint64(c.i64[partRow]))}
		return nil
	case gsPartColInt64Float32:
		raw := c.i64[partRow]
		if uint64(raw) > uint64(^uint32(0)) {
			return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", partRow, c.colName, raw)
		}
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Float32: math.Float32frombits(uint32(raw))}
		return nil
	case gsPartColBool:
		raw := c.i64[partRow]
		if uint64(raw) > 1 {
			return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", partRow, c.colName, raw)
		}
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, Bool: raw != 0}
		return nil
	case gsPartColString:
		raw := c.i64[partRow]
		if len(c.dictByCode) > 0 {
			if uint64(raw) >= uint64(len(c.dictByCode)) {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
			}
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, String: c.dictByCode[raw]}
			return nil
		}
		text, ok := c.revDict[raw]
		if !ok {
			return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
		}
		*dst = columnDeclaredValue{Type: c.valueType, Present: true, String: text}
		return nil
	case gsPartColNullableScalar:
		if c.nulls[partRow] {
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Null: true}
			return nil
		}
		if c.defaults[partRow] {
			*dst = columnDeclaredValue{Type: c.valueType, Present: false, Null: true}
			return nil
		}
		raw := c.i64[partRow]
		switch c.scalarType {
		case typedColumnCompactScalarBool:
			if uint64(raw) > 1 {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", partRow, c.colName, raw)
			}
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Bool: raw != 0}
		case typedColumnCompactScalarInt64:
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Int64: raw}
		case typedColumnCompactScalarFloat32:
			if uint64(raw) > uint64(^uint32(0)) {
				return fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", partRow, c.colName, raw)
			}
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Float32: math.Float32frombits(uint32(raw))}
		case typedColumnCompactScalarDouble:
			*dst = columnDeclaredValue{Type: c.valueType, Present: true, Double: math.Float64frombits(uint64(raw))}
		case typedColumnCompactScalarString:
			if len(c.dictByCode) > 0 {
				if uint64(raw) >= uint64(len(c.dictByCode)) {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
				}
				*dst = columnDeclaredValue{Type: c.valueType, Present: true, String: c.dictByCode[raw]}
			} else {
				text, ok := c.revDict[raw]
				if !ok {
					return fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", partRow, c.colName, raw)
				}
				*dst = columnDeclaredValue{Type: c.valueType, Present: true, String: text}
			}
		default:
			return fmt.Errorf("collections: typed-column adapter row %d column %q: %w: %s", partRow, c.colName, errTypedColumnAdapterUnsupportedType, c.valueType)
		}
		return nil
	case gsPartColFallback:
		cloneColumnDeclaredValueInto(dst, c.fallbackVals[partRow])
		return nil
	default:
		*dst = columnDeclaredValue{}
		return nil
	}
}

func (d *globalSortTypedPartBuffer) decodeFromPart(part *typedColumnAdapterPart) error {
	if part == nil || part.Part == nil {
		return errors.New("collections: nil typed-column adapter part")
	}
	rows := part.Part.Descriptor.RowCount
	numCols := len(part.Columns)
	if cap(d.columns) < numCols {
		prev := d.columns
		d.columns = make([]globalSortTypedPartCol, numCols)
		copy(d.columns, prev)
	} else {
		d.columns = d.columns[:numCols]
	}

	if d.scanDst == nil {
		d.scanDst = make(map[string][]int64, numCols+1)
	}
	d.denseNames = append(d.denseNames[:0], typedColumnAdapterPrimaryIDColumn)
	d.denseColIndices = d.denseColIndices[:0]

	for i, col := range part.Columns {
		c := &d.columns[i]
		c.colName = col.Definition.Name
		c.valueType = col.Field.ValueType
		c.scalarType = typedColumnCompactScalarTypeFor(string(col.Field.ValueType))
		c.dictByCode = nil
		c.revDict = nil
		c.fallbackVals = nil
		c.kind = gsPartColNone

		if col.Field.Nullable {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Encoding != typedcolumn.EncodingNullableInt64 {
				return fmt.Errorf("collections: typed-column adapter nullable column %q encoding=%s want %s", col.Definition.Name, partCol.Definition.Encoding, typedcolumn.EncodingNullableInt64)
			}
			if cap(c.i64) < rows {
				c.i64 = make([]int64, rows)
			} else {
				c.i64 = c.i64[:rows]
			}
			if cap(c.nulls) < rows {
				c.nulls = make([]bool, rows)
			} else {
				c.nulls = c.nulls[:rows]
			}
			if cap(c.defaults) < rows {
				c.defaults = make([]bool, rows)
			} else {
				c.defaults = c.defaults[:rows]
			}
			for blockIdx, block := range partCol.Blocks {
				decodedValues, decodedNulls, decodedDefaults, err := d.reader.DecodeNullableInt64Into(
					d.nullValScratch[:0],
					d.nullFlagScratch[:0],
					d.defFlagScratch[:0],
					block.Granule,
				)
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d: %w", col.Definition.Name, blockIdx, err)
				}
				d.nullValScratch = decodedValues
				d.nullFlagScratch = decodedNulls
				d.defFlagScratch = decodedDefaults
				blockRows := block.Descriptor.RowCount
				if len(decodedValues) != blockRows || len(decodedNulls) != blockRows || len(decodedDefaults) != blockRows {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d decoded rows mismatch", col.Definition.Name, blockIdx)
				}
				first := block.Descriptor.FirstRow
				if first < 0 || first+blockRows > rows {
					return fmt.Errorf("collections: typed-column adapter nullable column %q block %d rows %d..%d outside rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
				}
				copy(c.i64[first:first+blockRows], decodedValues)
				copy(c.nulls[first:first+blockRows], decodedNulls)
				copy(c.defaults[first:first+blockRows], decodedDefaults)
			}
			c.dictByCode = col.DictionaryValuesByCode
			c.revDict = col.ReverseDictionary
			c.kind = gsPartColNullableScalar
			continue
		}

		// Native float32 / float64 columns decoded directly into pointer-free typed slices.
		if col.Field.ValueType == ColumnStoreValueFloat32 && col.Definition.Type == typedcolumn.ColumnTypeFloat32 {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Type != typedcolumn.ColumnTypeFloat32 || partCol.Definition.Encoding != typedcolumn.EncodingRawFloat32 {
				return fmt.Errorf("collections: typed-column adapter native float32 column %q type=%s encoding=%s", col.Definition.Name, partCol.Definition.Type, partCol.Definition.Encoding)
			}
			if cap(c.f32) < rows {
				c.f32 = make([]float32, rows)
			} else {
				c.f32 = c.f32[:rows]
			}
			for blockIdx, block := range partCol.Blocks {
				first := block.Descriptor.FirstRow
				blockRows := block.Descriptor.RowCount
				if first < 0 || blockRows < 0 || first > rows-blockRows {
					return fmt.Errorf("collections: typed-column adapter native float32 column %q block %d rows %d..%d outside rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
				}
				vals, err := d.reader.DecodeFloat32Into(d.f32Scratch[:0], block.Granule)
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter native float32 column %q block %d: %w", col.Definition.Name, blockIdx, err)
				}
				d.f32Scratch = vals
				if len(vals) != blockRows {
					return fmt.Errorf("collections: typed-column adapter native float32 column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
				}
				copy(c.f32[first:first+blockRows], vals)
			}
			c.kind = gsPartColFloat32
			continue
		}
		if col.Field.ValueType == ColumnStoreValueDouble && col.Definition.Type == typedcolumn.ColumnTypeFloat64 {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Type != typedcolumn.ColumnTypeFloat64 || partCol.Definition.Encoding != typedcolumn.EncodingRawFloat64 {
				return fmt.Errorf("collections: typed-column adapter native float64 column %q type=%s encoding=%s", col.Definition.Name, partCol.Definition.Type, partCol.Definition.Encoding)
			}
			if cap(c.f64) < rows {
				c.f64 = make([]float64, rows)
			} else {
				c.f64 = c.f64[:rows]
			}
			for blockIdx, block := range partCol.Blocks {
				first := block.Descriptor.FirstRow
				blockRows := block.Descriptor.RowCount
				if first < 0 || blockRows < 0 || first > rows-blockRows {
					return fmt.Errorf("collections: typed-column adapter native float64 column %q block %d rows %d..%d outside rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
				}
				vals, err := d.reader.DecodeFloat64Into(d.f64Scratch[:0], block.Granule)
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter native float64 column %q block %d: %w", col.Definition.Name, blockIdx, err)
				}
				d.f64Scratch = vals
				if len(vals) != blockRows {
					return fmt.Errorf("collections: typed-column adapter native float64 column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
				}
				copy(c.f64[first:first+blockRows], vals)
			}
			c.kind = gsPartColFloat64
			continue
		}

		// Native primitive scalar integer columns decoded directly into exact-width pointer-free slices.
		if typedColumnAdapterPrimitiveScalarColumnType(col.Definition.Type) {
			partCol, ok := part.Part.Columns[col.Definition.Name]
			if !ok {
				return fmt.Errorf("collections: typed-column adapter missing column %q", col.Definition.Name)
			}
			if partCol.Definition.Type != col.Definition.Type || partCol.Definition.Encoding != col.Definition.Encoding {
				return fmt.Errorf("collections: typed-column adapter column %q type/encoding=(%s,%s) want (%s,%s)", col.Definition.Name, partCol.Definition.Type, partCol.Definition.Encoding, col.Definition.Type, col.Definition.Encoding)
			}
			switch col.Field.ValueType {
			case ColumnStoreValueInt8:
				if cap(c.i8) < rows {
					c.i8 = make([]int8, rows)
				} else {
					c.i8 = c.i8[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeInt8Into(d.i8Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.i8Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.i8[first:first+blockRows], vals)
				}
				c.kind = gsPartColInt8
				continue
			case ColumnStoreValueUint8:
				if cap(c.u8) < rows {
					c.u8 = make([]uint8, rows)
				} else {
					c.u8 = c.u8[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeUint8Into(d.u8Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.u8Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.u8[first:first+blockRows], vals)
				}
				c.kind = gsPartColUint8
				continue
			case ColumnStoreValueInt16:
				if cap(c.i16) < rows {
					c.i16 = make([]int16, rows)
				} else {
					c.i16 = c.i16[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeInt16Into(d.i16Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.i16Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.i16[first:first+blockRows], vals)
				}
				c.kind = gsPartColInt16
				continue
			case ColumnStoreValueUint16:
				if cap(c.u16) < rows {
					c.u16 = make([]uint16, rows)
				} else {
					c.u16 = c.u16[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeUint16Into(d.u16Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.u16Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.u16[first:first+blockRows], vals)
				}
				c.kind = gsPartColUint16
				continue
			case ColumnStoreValueInt32:
				if cap(c.i32) < rows {
					c.i32 = make([]int32, rows)
				} else {
					c.i32 = c.i32[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeInt32Into(d.i32Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.i32Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.i32[first:first+blockRows], vals)
				}
				c.kind = gsPartColInt32
				continue
			case ColumnStoreValueUint32:
				if cap(c.u32) < rows {
					c.u32 = make([]uint32, rows)
				} else {
					c.u32 = c.u32[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeUint32Into(d.u32Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.u32Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.u32[first:first+blockRows], vals)
				}
				c.kind = gsPartColUint32
				continue
			case ColumnStoreValueUint64:
				if cap(c.u64) < rows {
					c.u64 = make([]uint64, rows)
				} else {
					c.u64 = c.u64[:rows]
				}
				for blockIdx, block := range partCol.Blocks {
					first, blockRows := block.Descriptor.FirstRow, block.Descriptor.RowCount
					if first < 0 || blockRows < 0 || first > rows-blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d rows %d..%d outside part rows=%d", col.Definition.Name, blockIdx, first, first+blockRows, rows)
					}
					vals, err := d.reader.DecodeUint64Into(d.u64Scratch[:0], block.Granule)
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter column %q block %d: %w", col.Definition.Name, blockIdx, err)
					}
					d.u64Scratch = vals
					if len(vals) != blockRows {
						return fmt.Errorf("collections: typed-column adapter column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(vals), blockRows)
					}
					copy(c.u64[first:first+blockRows], vals)
				}
				c.kind = gsPartColUint64
				continue
			}
		}

		if isTypedColumnCompactDenseScalar(col) {
			d.denseNames = append(d.denseNames, col.Definition.Name)
			d.denseColIndices = append(d.denseColIndices, i)
			c.dictByCode = col.DictionaryValuesByCode
			c.revDict = col.ReverseDictionary
			switch col.Field.ValueType {
			case ColumnStoreValueInt64:
				c.kind = gsPartColInt64
			case ColumnStoreValueBool:
				c.kind = gsPartColBool
			case ColumnStoreValueString:
				c.kind = gsPartColString
			case ColumnStoreValueFloat32:
				c.kind = gsPartColInt64Float32
			case ColumnStoreValueDouble:
				c.kind = gsPartColInt64Float64
			}
			continue
		}

		// Fallback for vectors, bytes, lists, float16/bfloat16.
		vals, err := part.scanColumnValues(col.Definition.Name)
		if err != nil {
			return err
		}
		if len(vals) != rows {
			return fmt.Errorf("collections: typed-column adapter column %q rows=%d want %d", col.Definition.Name, len(vals), rows)
		}
		c.fallbackVals = vals
		c.kind = gsPartColFallback
	}

	// Batch-decode primaryIDs and all dense int64/bool/string columns in one pass
	// reusing d.scanDst slices across parts.
	scan, err := part.Part.NewScanner().ScanProjectedInto(d.scanDst, d.denseNames)
	if err != nil {
		return err
	}
	ids := scan.Columns[typedColumnAdapterPrimaryIDColumn]
	if len(ids) != rows {
		return fmt.Errorf("collections: typed-column adapter primary_id rows=%d want %d", len(ids), rows)
	}
	d.rows = rows
	d.primaryIDs = ids

	identity := true
	for row, id := range ids {
		if id != int64(row) {
			identity = false
			break
		}
	}
	if identity {
		d.hasRowByPrimaryID = false
	} else {
		if cap(d.rowByPrimaryID) < rows {
			d.rowByPrimaryID = make([]int, rows)
		} else {
			d.rowByPrimaryID = d.rowByPrimaryID[:rows]
		}
		for i := range d.rowByPrimaryID {
			d.rowByPrimaryID[i] = -1
		}
		for partRow, primaryID := range ids {
			if primaryID < 0 || primaryID >= int64(rows) {
				return fmt.Errorf("collections: typed-column reconstruction primary_id=%d outside rows=%d", primaryID, rows)
			}
			idx := int(primaryID)
			if d.rowByPrimaryID[idx] >= 0 {
				return fmt.Errorf("collections: typed-column reconstruction duplicate primary_id=%d", primaryID)
			}
			d.rowByPrimaryID[idx] = partRow
		}
		for primaryID, partRow := range d.rowByPrimaryID {
			if partRow < 0 {
				return fmt.Errorf("collections: typed-column reconstruction missing primary_id=%d", primaryID)
			}
		}
		d.hasRowByPrimaryID = true
	}

	for _, colIdx := range d.denseColIndices {
		c := &d.columns[colIdx]
		encoded := scan.Columns[c.colName]
		if len(encoded) != rows {
			return fmt.Errorf("collections: typed-column adapter column %q rows=%d want %d", c.colName, len(encoded), rows)
		}
		c.i64 = encoded
	}
	return nil
}

func (c *Collection) loadInsertOnlyPointerFreePart(
	state columnStoreCompactionState,
	generation uint64,
	fields []TypedStorageField,
	dictModes map[string]typedColumnAdapterDictionaryMode,
	typedCache *typedColumnPartReconstructionCache,
	dst *globalSortTypedPartBuffer,
) error {
	ref, found, err := c.typedColumnPartRefForGenerationWithCache(state.snap, state.baseRoot, state.cfg, generation, typedCache)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("collections: typed-column reconstruction missing typed_column_part asset for generation=%d", generation)
	}
	raw, err := typedCache.ReadCache.read(ref.Ref, nil)
	if err != nil {
		return fmt.Errorf("collections: typed-column reconstruction read generation=%d part_id=%d: %w", ref.Ref.Generation, ref.Ref.PartID, err)
	}
	part, err := typedColumnAdapterPartFromBytesForReconstruction(typedColumnAdapterOptions{
		Fields:          fields,
		SchemaVersion:   uint32(state.cfg.SchemaHash),
		DictionaryModes: dictModes,
	}, raw)
	if err != nil {
		return fmt.Errorf("collections: typed-column reconstruction decode generation=%d part_id=%d: %w", ref.Ref.Generation, ref.Ref.PartID, err)
	}
	if err := dst.decodeFromPart(part); err != nil {
		return err
	}
	if len(dst.columns) != len(fields) {
		return fmt.Errorf("collections: typed-column reconstruction decoded fields=%d want %d", len(dst.columns), len(fields))
	}
	return nil
}

// globalSortSplitterPlan flattens the leading sort-key column of splitters into
// a contiguous cache-friendly slice so Phase 2 bucket lookup avoids per-row
// globalSortKeyAtom boxing and pointer chasing in the common non-tie case.
type globalSortSplitterPlan struct {
	splitters [][]globalSortKeyAtom
	dirs      []ColumnSortDirection
	col0Kind  uint8 // 1=int64, 2=uint64, 3=string
	col0Desc  bool
	col0I64   []int64
	col0U64   []uint64
	col0Str   []string
}

func newGlobalSortSplitterPlan(splitters [][]globalSortKeyAtom, dirs []ColumnSortDirection) globalSortSplitterPlan {
	p := globalSortSplitterPlan{
		splitters: splitters,
		dirs:      dirs,
	}
	if len(splitters) == 0 || len(dirs) == 0 {
		return p
	}
	p.col0Desc = dirs[0] == ColumnSortDescending
	if splitters[0][0].isString {
		p.col0Kind = 3
		p.col0Str = make([]string, len(splitters))
		for i, sp := range splitters {
			p.col0Str[i] = sp[0].str
		}
	} else if splitters[0][0].isUint64 {
		p.col0Kind = 2
		p.col0U64 = make([]uint64, len(splitters))
		for i, sp := range splitters {
			p.col0U64[i] = sp[0].u64
		}
	} else {
		p.col0Kind = 1
		p.col0I64 = make([]int64, len(splitters))
		for i, sp := range splitters {
			p.col0I64[i] = sp[0].i64
		}
	}
	return p
}

func (p *globalSortSplitterPlan) findBucketFast(
	part *globalSortTypedPartBuffer,
	sortColIdxInTyped []int,
	partRow int,
	keyBuf []globalSortKeyAtom,
) (int, error) {
	if len(p.splitters) == 0 {
		return 0, nil
	}
	c0 := &part.columns[sortColIdxInTyped[0]]
	multiCol := len(sortColIdxInTyped) > 1
	if p.col0Kind == 1 {
		var v int64
		okFast := true
		switch c0.kind {
		case gsPartColInt64, gsPartColBool:
			v = c0.i64[partRow]
		case gsPartColInt32:
			v = int64(c0.i32[partRow])
		case gsPartColInt16:
			v = int64(c0.i16[partRow])
		case gsPartColInt8:
			v = int64(c0.i8[partRow])
		default:
			okFast = false
		}
		if okFast {
			col0 := p.col0I64
			lo, hi := 0, len(col0)
			if !p.col0Desc {
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					sv := col0[mid]
					if v < sv {
						hi = mid
					} else if v > sv {
						lo = mid + 1
					} else if !multiCol {
						lo = mid + 1
					} else {
						cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
						if err != nil {
							return 0, err
						}
						if cmp < 0 {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
				}
			} else {
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					sv := col0[mid]
					if v > sv {
						hi = mid
					} else if v < sv {
						lo = mid + 1
					} else if !multiCol {
						lo = mid + 1
					} else {
						cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
						if err != nil {
							return 0, err
						}
						if cmp < 0 {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
				}
			}
			return lo, nil
		}
	} else if p.col0Kind == 2 {
		var v uint64
		okFast := true
		switch c0.kind {
		case gsPartColUint64:
			v = c0.u64[partRow]
		case gsPartColUint32:
			v = uint64(c0.u32[partRow])
		case gsPartColUint16:
			v = uint64(c0.u16[partRow])
		case gsPartColUint8:
			v = uint64(c0.u8[partRow])
		default:
			okFast = false
		}
		if okFast {
			col0 := p.col0U64
			lo, hi := 0, len(col0)
			if !p.col0Desc {
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					sv := col0[mid]
					if v < sv {
						hi = mid
					} else if v > sv {
						lo = mid + 1
					} else if !multiCol {
						lo = mid + 1
					} else {
						cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
						if err != nil {
							return 0, err
						}
						if cmp < 0 {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
				}
			} else {
				for lo < hi {
					mid := int(uint(lo+hi) >> 1)
					sv := col0[mid]
					if v > sv {
						hi = mid
					} else if v < sv {
						lo = mid + 1
					} else if !multiCol {
						lo = mid + 1
					} else {
						cmp, err := p.compareRemainingCols(part, sortColIdxInTyped, partRow, mid)
						if err != nil {
							return 0, err
						}
						if cmp < 0 {
							hi = mid
						} else {
							lo = mid + 1
						}
					}
				}
			}
			return lo, nil
		}
	}
	for si, tIdx := range sortColIdxInTyped {
		atom, err := part.sortAtomAt(tIdx, partRow)
		if err != nil {
			return 0, err
		}
		keyBuf[si] = atom
	}
	return findGlobalSortBucket(p.splitters, p.dirs, keyBuf), nil
}

func (p *globalSortSplitterPlan) compareRemainingCols(
	part *globalSortTypedPartBuffer,
	sortColIdxInTyped []int,
	partRow int,
	splitterIdx int,
) (int, error) {
	sp := p.splitters[splitterIdx]
	for si := 1; si < len(sortColIdxInTyped); si++ {
		atom, err := part.sortAtomAt(sortColIdxInTyped[si], partRow)
		if err != nil {
			return 0, err
		}
		b := sp[si]
		var cmp int
		if atom.isString {
			if atom.str < b.str {
				cmp = -1
			} else if atom.str > b.str {
				cmp = 1
			}
		} else if atom.isUint64 {
			if atom.u64 < b.u64 {
				cmp = -1
			} else if atom.u64 > b.u64 {
				cmp = 1
			}
		} else {
			if atom.i64 < b.i64 {
				cmp = -1
			} else if atom.i64 > b.i64 {
				cmp = 1
			}
		}
		if cmp != 0 {
			if p.dirs[si] == ColumnSortDescending {
				return -cmp, nil
			}
			return cmp, nil
		}
	}
	return 0, nil
}

type globalSortSpillEncodeScratch struct {
	flags        []uint8
	codes        []uint32
	localDictIdx []uint32 // pointer-free indices into source dict (zero []string copy on fast path)
	localDict    []string // used only on fallback string path
	localDictMap map[string]uint32
	codeRemap    []uint32
	codeRemapGen []uint32
	remapEpoch   uint32
}

func (s *globalSortSpillEncodeScratch) prepareBuffers(n int) ([]uint8, []uint32) {
	if cap(s.flags) < n {
		s.flags = make([]uint8, n)
	} else {
		s.flags = s.flags[:n]
	}
	if cap(s.codes) < n {
		s.codes = make([]uint32, n)
	} else {
		s.codes = s.codes[:n]
	}
	return s.flags, s.codes
}

func (s *globalSortSpillEncodeScratch) nextRemapEpoch(dictLen int) uint32 {
	if cap(s.codeRemap) < dictLen {
		s.codeRemap = make([]uint32, dictLen)
		s.codeRemapGen = make([]uint32, dictLen)
		s.remapEpoch = 1
		return 1
	}
	s.codeRemap = s.codeRemap[:dictLen]
	s.codeRemapGen = s.codeRemapGen[:dictLen]
	s.remapEpoch++
	if s.remapEpoch == 0 {
		clear(s.codeRemapGen)
		s.remapEpoch = 1
	}
	return s.remapEpoch
}

func (s *globalSortSpillEncodeScratch) resetLocalDictMap() {
	s.localDict = s.localDict[:0]
	if s.localDictMap == nil {
		s.localDictMap = make(map[string]uint32)
	} else {
		clear(s.localDictMap)
	}
}

type globalSortSpillDecodeScratch struct {
	remap []uint32
}

func (s *globalSortSpillDecodeScratch) ensureRemap(n int) []uint32 {
	if cap(s.remap) < n {
		s.remap = make([]uint32, n)
	} else {
		s.remap = s.remap[:n]
	}
	return s.remap
}

// encodeGlobalSortSpillChunk encodes a subset of rows from one L0 part in a
// compact columnar format (with local dictionary deduplication for strings)
// ready for s2 compression.
func encodeGlobalSortSpillChunk(
	dst []byte,
	cols []ColumnStoreColumn,
	colRoutes []insertOnlyColumnRoute,
	partIDs *globalSortPartIDs,
	rowAssetVals [][]columnDeclaredValue,
	partBuf *globalSortTypedPartBuffer,
	refs []spillRowRef,
	scratch *globalSortSpillEncodeScratch,
) ([]byte, error) {
	if scratch == nil {
		scratch = &globalSortSpillEncodeScratch{}
	}
	dst = dst[:0]
	n := len(refs)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(n))
	if partIDs.isDenseRange {
		dst = slices.Grow(dst, n*9)
		base := len(dst)
		dst = dst[:base+n*9]
		out := dst[base:]
		baseID := partIDs.baseID
		pos := 0
		for _, ref := range refs {
			out[pos] = 8
			binary.BigEndian.PutUint64(out[pos+1:], baseID+uint64(ref.physRow))
			pos += 9
		}
	} else if partIDs.fixedWidth > 0 {
		w := partIDs.fixedWidth
		var lenHdr [binary.MaxVarintLen64]byte
		hdrLen := binary.PutUvarint(lenHdr[:], uint64(w))
		step := hdrLen + w
		dst = slices.Grow(dst, n*step)
		base := len(dst)
		dst = dst[:base+n*step]
		out := dst[base:]
		arena := partIDs.arena
		pos := 0
		for _, ref := range refs {
			copy(out[pos:], lenHdr[:hdrLen])
			off := int(ref.physRow) * w
			copy(out[pos+hdrLen:], arena[off:off+w])
			pos += step
		}
	} else {
		arena := partIDs.arena
		offsets := partIDs.offsets
		for _, ref := range refs {
			start := offsets[ref.physRow]
			end := offsets[ref.physRow+1]
			dst = appendUvarint(dst, uint64(end-start))
			dst = append(dst, arena[start:end]...)
		}
	}

	var dv columnDeclaredValue

	for colIdx, colSpec := range cols {
		route := colRoutes[colIdx]
		if colSpec.ValueType == ColumnStoreValueString {
			flags, codes := scratch.prepareBuffers(n)
			allPresent := true
			fastMapped := false

			if route.isTyped {
				tc := &partBuf.columns[route.srcIdx]
				if len(tc.dictByCode) > 0 {
					switch tc.kind {
					case gsPartColString:
						fastMapped = true
						dictLen := len(tc.dictByCode)
						epoch := scratch.nextRemapEpoch(dictLen)
						localIdx := scratch.localDictIdx[:0]
						codeRemap := scratch.codeRemap
						codeRemapGen := scratch.codeRemapGen
						srcVals := tc.i64
						for i, ref := range refs {
							srcCode := srcVals[ref.partRow]
							if uint64(srcCode) >= uint64(dictLen) {
								return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", ref.partRow, tc.colName, srcCode)
							}
							if codeRemapGen[srcCode] != epoch {
								codeRemapGen[srcCode] = epoch
								localCode := uint32(len(localIdx))
								codeRemap[srcCode] = localCode
								localIdx = append(localIdx, uint32(srcCode))
								codes[i] = localCode
							} else {
								codes[i] = codeRemap[srcCode]
							}
						}
						scratch.localDictIdx = localIdx
						dst = append(dst, 0) // all present
						dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localIdx)))
						srcDict := tc.dictByCode
						for _, sc := range localIdx {
							s := srcDict[sc]
							dst = appendUvarint(dst, uint64(len(s)))
							dst = append(dst, s...)
						}
						dst = slices.Grow(dst, n*2)
						for i := 0; i < n; i++ {
							c := codes[i]
							if c < 0x80 {
								dst = append(dst, byte(c))
							} else {
								dst = appendUvarint(dst, uint64(c))
							}
						}
					case gsPartColNullableScalar:
						if tc.scalarType == typedColumnCompactScalarString {
							fastMapped = true
							dictLen := len(tc.dictByCode)
							epoch := scratch.nextRemapEpoch(dictLen)
							localIdx := scratch.localDictIdx[:0]
							codeRemap := scratch.codeRemap
							codeRemapGen := scratch.codeRemapGen
							srcVals := tc.i64
							srcNulls := tc.nulls
							srcDefaults := tc.defaults
							for i, ref := range refs {
								pr := ref.partRow
								if srcNulls[pr] {
									flags[i] = compactFlagNull
									allPresent = false
									continue
								}
								if srcDefaults[pr] {
									flags[i] = compactFlagMissing
									allPresent = false
									continue
								}
								flags[i] = compactFlagPresent
								srcCode := srcVals[pr]
								if uint64(srcCode) >= uint64(dictLen) {
									return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: missing dictionary value for code %d", pr, tc.colName, srcCode)
								}
								if codeRemapGen[srcCode] != epoch {
									codeRemapGen[srcCode] = epoch
									localCode := uint32(len(localIdx))
									codeRemap[srcCode] = localCode
									localIdx = append(localIdx, uint32(srcCode))
									codes[i] = localCode
								} else {
									codes[i] = codeRemap[srcCode]
								}
							}
							scratch.localDictIdx = localIdx
							if allPresent {
								dst = append(dst, 0)
							} else {
								dst = append(dst, 1)
								dst = append(dst, flags...)
							}
							dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localIdx)))
							srcDict := tc.dictByCode
							for _, sc := range localIdx {
								s := srcDict[sc]
								dst = appendUvarint(dst, uint64(len(s)))
								dst = append(dst, s...)
							}
							for i := 0; i < n; i++ {
								if allPresent || flags[i] == compactFlagPresent {
									c := codes[i]
									if c < 0x80 {
										dst = append(dst, byte(c))
									} else {
										dst = appendUvarint(dst, uint64(c))
									}
								}
							}
						}
					}
				}
			}

			if !fastMapped {
				scratch.resetLocalDictMap()
				localDict := scratch.localDict
				localDictMap := scratch.localDictMap
				for i, ref := range refs {
					if route.isTyped {
						if err := partBuf.writeValueAt(route.srcIdx, int(ref.partRow), &dv); err != nil {
							return nil, err
						}
					} else {
						dv = rowAssetVals[ref.physRow][route.srcIdx]
					}
					if !dv.Present {
						flags[i] = compactFlagMissing
						allPresent = false
						continue
					}
					if dv.Null {
						flags[i] = compactFlagNull
						allPresent = false
						continue
					}
					flags[i] = compactFlagPresent
					code, ok := localDictMap[dv.String]
					if !ok {
						code = uint32(len(localDict))
						localDict = append(localDict, dv.String)
						localDictMap[dv.String] = code
					}
					codes[i] = code
				}
				scratch.localDict = localDict
				if allPresent {
					dst = append(dst, 0)
				} else {
					dst = append(dst, 1)
					dst = append(dst, flags...)
				}
				dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localDict)))
				for _, s := range localDict {
					dst = appendUvarint(dst, uint64(len(s)))
					dst = append(dst, s...)
				}
				for i := 0; i < n; i++ {
					if allPresent || flags[i] == compactFlagPresent {
						c := codes[i]
						if c < 0x80 {
							dst = append(dst, byte(c))
						} else {
							dst = appendUvarint(dst, uint64(c))
						}
					}
				}
			}
			continue
		}

		// Fast paths for pointer-free dense & nullable typed scalar columns.
		if route.isTyped {
			tc := &partBuf.columns[route.srcIdx]
			switch tc.kind {
			case gsPartColInt64, gsPartColInt64Float64:
				dst = slices.Grow(dst, 1+n*8)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*8]
				out := dst[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					binary.LittleEndian.PutUint64(out[i*8:], uint64(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt32:
				dst = slices.Grow(dst, 1+n*4)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*4]
				out := dst[base:]
				srcVals := tc.i32
				for i, ref := range refs {
					binary.LittleEndian.PutUint32(out[i*4:], uint32(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt16:
				dst = slices.Grow(dst, 1+n*2)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*2]
				out := dst[base:]
				srcVals := tc.i16
				for i, ref := range refs {
					binary.LittleEndian.PutUint16(out[i*2:], uint16(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt8:
				dst = slices.Grow(dst, 1+n)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n]
				out := dst[base:]
				srcVals := tc.i8
				for i, ref := range refs {
					out[i] = byte(srcVals[ref.partRow])
				}
				continue
			case gsPartColUint64:
				dst = slices.Grow(dst, 1+n*8)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*8]
				out := dst[base:]
				srcVals := tc.u64
				for i, ref := range refs {
					binary.LittleEndian.PutUint64(out[i*8:], srcVals[ref.partRow])
				}
				continue
			case gsPartColUint32:
				dst = slices.Grow(dst, 1+n*4)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*4]
				out := dst[base:]
				srcVals := tc.u32
				for i, ref := range refs {
					binary.LittleEndian.PutUint32(out[i*4:], srcVals[ref.partRow])
				}
				continue
			case gsPartColUint16:
				dst = slices.Grow(dst, 1+n*2)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*2]
				out := dst[base:]
				srcVals := tc.u16
				for i, ref := range refs {
					binary.LittleEndian.PutUint16(out[i*2:], srcVals[ref.partRow])
				}
				continue
			case gsPartColUint8:
				dst = slices.Grow(dst, 1+n)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n]
				out := dst[base:]
				srcVals := tc.u8
				for i, ref := range refs {
					out[i] = srcVals[ref.partRow]
				}
				continue
			case gsPartColFloat64:
				dst = slices.Grow(dst, 1+n*8)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*8]
				out := dst[base:]
				srcVals := tc.f64
				for i, ref := range refs {
					binary.LittleEndian.PutUint64(out[i*8:], math.Float64bits(srcVals[ref.partRow]))
				}
				continue
			case gsPartColFloat32:
				dst = slices.Grow(dst, 1+n*4)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*4]
				out := dst[base:]
				srcVals := tc.f32
				for i, ref := range refs {
					binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(srcVals[ref.partRow]))
				}
				continue
			case gsPartColInt64Float32:
				dst = slices.Grow(dst, 1+n*4)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n*4]
				out := dst[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					raw := srcVals[ref.partRow]
					if uint64(raw) > uint64(^uint32(0)) {
						return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", ref.partRow, tc.colName, raw)
					}
					binary.LittleEndian.PutUint32(out[i*4:], uint32(raw))
				}
				continue
			case gsPartColBool:
				dst = slices.Grow(dst, 1+n)
				dst = append(dst, 0)
				base := len(dst)
				dst = dst[:base+n]
				out := dst[base:]
				srcVals := tc.i64
				for i, ref := range refs {
					raw := srcVals[ref.partRow]
					if uint64(raw) > 1 {
						return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", ref.partRow, tc.colName, raw)
					}
					out[i] = byte(raw)
				}
				continue
			case gsPartColNullableScalar:
				vt := string(colSpec.ValueType)
				switch vt {
				case "int64", "double", "float32", "bool":
					flags, _ := scratch.prepareBuffers(n)
					allPresent := true
					srcNulls := tc.nulls
					srcDefaults := tc.defaults
					for i, ref := range refs {
						pr := ref.partRow
						if srcNulls[pr] {
							flags[i] = compactFlagNull
							allPresent = false
						} else if srcDefaults[pr] {
							flags[i] = compactFlagMissing
							allPresent = false
						} else {
							flags[i] = compactFlagPresent
						}
					}
					if allPresent {
						dst = append(dst, 0)
					} else {
						dst = append(dst, 1)
						dst = append(dst, flags...)
					}
					srcVals := tc.i64
					switch vt {
					case "int64", "double":
						dst = slices.Grow(dst, n*8)
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								dst = binary.LittleEndian.AppendUint64(dst, uint64(srcVals[ref.partRow]))
							}
						}
					case "float32":
						dst = slices.Grow(dst, n*4)
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								raw := srcVals[ref.partRow]
								if uint64(raw) > uint64(^uint32(0)) {
									return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: float32 encoded bits %d outside uint32", ref.partRow, tc.colName, raw)
								}
								dst = binary.LittleEndian.AppendUint32(dst, uint32(raw))
							}
						}
					case "bool":
						dst = slices.Grow(dst, n)
						for i, ref := range refs {
							if allPresent || flags[i] == compactFlagPresent {
								raw := srcVals[ref.partRow]
								if uint64(raw) > 1 {
									return nil, fmt.Errorf("collections: typed-column adapter row %d column %q: bool encoded value %d outside 0/1", ref.partRow, tc.colName, raw)
								}
								dst = append(dst, byte(raw))
							}
						}
					}
					continue
				}
			}
		}

		// General columnar path for remaining fallback types.
		dst = append(dst, 2) // per-row tagged value encoding
		for _, ref := range refs {
			if route.isTyped {
				if err := partBuf.writeValueAt(route.srcIdx, int(ref.partRow), &dv); err != nil {
					return nil, err
				}
			} else {
				dv = rowAssetVals[ref.physRow][route.srcIdx]
			}
			dst = encodeDeclaredValueBinary(dst, dv)
		}
	}
	return dst, nil
}

func decodeGlobalSortSpillChunkIntoBucket(chunk []byte, bucket *compactSortBucket, scratch *globalSortSpillDecodeScratch) error {
	if scratch == nil {
		scratch = &globalSortSpillDecodeScratch{}
	}
	r := spillChunkReader{data: chunk}
	n32, err := r.readUint32()
	if err != nil {
		return err
	}
	n := int(n32)
	if n == 0 {
		return nil
	}
	baseRows := bucket.rows
	bucket.idOffsets = slices.Grow(bucket.idOffsets, n)
	for i := 0; i < n; i++ {
		idLen, err := r.readUvarint()
		if err != nil {
			return err
		}
		idBytes, err := r.readBytes(int(idLen))
		if err != nil {
			return err
		}
		if uint64(len(bucket.idArena))+uint64(len(idBytes)) > math.MaxUint32 {
			return fmt.Errorf("collections: global sort-merge bucket id arena exceeds uint32 capacity")
		}
		bucket.idArena = append(bucket.idArena, idBytes...)
		bucket.idOffsets = append(bucket.idOffsets, uint32(len(bucket.idArena)))
	}

	for colIdx := range bucket.cols {
		col := &bucket.cols[colIdx]
		vt := col.spec.ValueType
		mode, err := r.readByte()
		if err != nil {
			return err
		}
		if vt == ColumnStoreValueString {
			var flags []byte
			if mode == 1 {
				flags, err = r.readBytes(n)
				if err != nil {
					return err
				}
				col.ensureFlags(baseRows)
				col.flags = append(col.flags, flags...)
			} else if mode != 0 {
				return fmt.Errorf("collections: corrupt string spill mode %d", mode)
			} else if col.flags != nil {
				baseF := len(col.flags)
				col.flags = slices.Grow(col.flags, n)[:baseF+n]
				dstF := col.flags[baseF:]
				for i := range dstF {
					dstF[i] = compactFlagPresent
				}
			}
			dictLen32, err := r.readUint32()
			if err != nil {
				return err
			}
			dictLen := int(dictLen32)
			remap := scratch.ensureRemap(dictLen)
			if col.strDict.count() == 0 && dictLen > 0 {
				col.strDict.reserve(dictLen, dictLen*16)
			}
			for j := 0; j < dictLen; j++ {
				sLen, err := r.readUvarint()
				if err != nil {
					return err
				}
				sBytes, err := r.readBytes(int(sLen))
				if err != nil {
					return err
				}
				code, _, err := col.strDict.intern(sBytes)
				if err != nil {
					return err
				}
				remap[j] = code
			}
			baseC := len(col.codes)
			col.codes = slices.Grow(col.codes, n)[:baseC+n]
			dstCodes := col.codes[baseC:]
			data := r.data
			pos := r.pos
			remapLen := uint64(len(remap))
			if mode == 0 {
				for i := 0; i < n; i++ {
					if pos >= len(data) {
						return io.ErrUnexpectedEOF
					}
					var localCode uint64
					if b := data[pos]; b < 0x80 {
						localCode = uint64(b)
						pos++
					} else {
						v, sz := binary.Uvarint(data[pos:])
						if sz <= 0 {
							return io.ErrUnexpectedEOF
						}
						localCode = v
						pos += sz
					}
					if localCode >= remapLen {
						return fmt.Errorf("collections: corrupt spill string code %d >= %d", localCode, remapLen)
					}
					dstCodes[i] = remap[localCode]
				}
			} else {
				for i := 0; i < n; i++ {
					if flags[i] != compactFlagPresent {
						dstCodes[i] = 0
						continue
					}
					if pos >= len(data) {
						return io.ErrUnexpectedEOF
					}
					var localCode uint64
					if b := data[pos]; b < 0x80 {
						localCode = uint64(b)
						pos++
					} else {
						v, sz := binary.Uvarint(data[pos:])
						if sz <= 0 {
							return io.ErrUnexpectedEOF
						}
						localCode = v
						pos += sz
					}
					if localCode >= remapLen {
						return fmt.Errorf("collections: corrupt spill string code %d >= %d", localCode, remapLen)
					}
					dstCodes[i] = remap[localCode]
				}
			}
			r.pos = pos
			continue
		}

		if mode == 0 || mode == 1 {
			var flags []byte
			if mode == 1 {
				flags, err = r.readBytes(n)
				if err != nil {
					return err
				}
				col.ensureFlags(baseRows)
				col.flags = append(col.flags, flags...)
			} else if col.flags != nil {
				baseF := len(col.flags)
				col.flags = slices.Grow(col.flags, n)[:baseF+n]
				dstF := col.flags[baseF:]
				for i := range dstF {
					dstF[i] = compactFlagPresent
				}
			}
			switch vt {
			case ColumnStoreValueInt64:
				base := len(col.i64)
				col.i64 = slices.Grow(col.i64, n)[:base+n]
				dst := col.i64[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 8)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = int64(binary.LittleEndian.Uint64(src[i*8:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint64()
						if err != nil {
							return err
						}
						dst[i] = int64(u)
					}
				}
			case ColumnStoreValueInt32:
				base := len(col.i32)
				col.i32 = slices.Grow(col.i32, n)[:base+n]
				dst := col.i32[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 4)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = int32(binary.LittleEndian.Uint32(src[i*4:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint32()
						if err != nil {
							return err
						}
						dst[i] = int32(u)
					}
				}
			case ColumnStoreValueInt16:
				base := len(col.i16)
				col.i16 = slices.Grow(col.i16, n)[:base+n]
				dst := col.i16[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 2)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = int16(binary.LittleEndian.Uint16(src[i*2:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint16()
						if err != nil {
							return err
						}
						dst[i] = int16(u)
					}
				}
			case ColumnStoreValueInt8:
				base := len(col.i8)
				col.i8 = slices.Grow(col.i8, n)[:base+n]
				dst := col.i8[base:]
				if mode == 0 {
					src, err := r.readBytes(n)
					if err != nil {
						return err
					}
					for i, b := range src {
						dst[i] = int8(b)
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						b, err := r.readByte()
						if err != nil {
							return err
						}
						dst[i] = int8(b)
					}
				}
			case ColumnStoreValueUint64:
				base := len(col.u64)
				col.u64 = slices.Grow(col.u64, n)[:base+n]
				dst := col.u64[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 8)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = binary.LittleEndian.Uint64(src[i*8:])
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint64()
						if err != nil {
							return err
						}
						dst[i] = u
					}
				}
			case ColumnStoreValueUint32:
				base := len(col.u32)
				col.u32 = slices.Grow(col.u32, n)[:base+n]
				dst := col.u32[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 4)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = binary.LittleEndian.Uint32(src[i*4:])
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint32()
						if err != nil {
							return err
						}
						dst[i] = u
					}
				}
			case ColumnStoreValueUint16:
				base := len(col.u16)
				col.u16 = slices.Grow(col.u16, n)[:base+n]
				dst := col.u16[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 2)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = binary.LittleEndian.Uint16(src[i*2:])
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint16()
						if err != nil {
							return err
						}
						dst[i] = u
					}
				}
			case ColumnStoreValueUint8:
				base := len(col.u8)
				col.u8 = slices.Grow(col.u8, n)[:base+n]
				dst := col.u8[base:]
				if mode == 0 {
					src, err := r.readBytes(n)
					if err != nil {
						return err
					}
					copy(dst, src)
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						b, err := r.readByte()
						if err != nil {
							return err
						}
						dst[i] = b
					}
				}
			case ColumnStoreValueDouble:
				base := len(col.f64)
				col.f64 = slices.Grow(col.f64, n)[:base+n]
				dst := col.f64[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 8)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = math.Float64frombits(binary.LittleEndian.Uint64(src[i*8:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint64()
						if err != nil {
							return err
						}
						dst[i] = math.Float64frombits(u)
					}
				}
			case ColumnStoreValueFloat32:
				base := len(col.f32)
				col.f32 = slices.Grow(col.f32, n)[:base+n]
				dst := col.f32[base:]
				if mode == 0 {
					src, err := r.readBytes(n * 4)
					if err != nil {
						return err
					}
					for i := range dst {
						dst[i] = math.Float32frombits(binary.LittleEndian.Uint32(src[i*4:]))
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = 0
							continue
						}
						u, err := r.readUint32()
						if err != nil {
							return err
						}
						dst[i] = math.Float32frombits(u)
					}
				}
			case ColumnStoreValueBool:
				base := len(col.bools)
				col.bools = slices.Grow(col.bools, n)[:base+n]
				dst := col.bools[base:]
				if mode == 0 {
					src, err := r.readBytes(n)
					if err != nil {
						return err
					}
					for i, b := range src {
						dst[i] = b != 0
					}
				} else {
					for i := range dst {
						if flags[i] != compactFlagPresent {
							dst[i] = false
							continue
						}
						b, err := r.readByte()
						if err != nil {
							return err
						}
						dst[i] = b != 0
					}
				}
			default:
				return fmt.Errorf("collections: unsupported dense spill mode %d for type %q", mode, vt)
			}
			continue
		}
		if mode != 2 {
			return fmt.Errorf("collections: corrupt spill column mode %d", mode)
		}
		for i := 0; i < n; i++ {
			dv, err := decodeDeclaredValueBinary(&r, vt)
			if err != nil {
				return err
			}
			if !col.isCompactScalar() {
				col.fallback = append(col.fallback, dv)
				continue
			}
			if !dv.Present || dv.Null {
				col.ensureFlags(baseRows + i)
				if !dv.Present {
					col.flags = append(col.flags, compactFlagMissing)
				} else {
					col.flags = append(col.flags, compactFlagNull)
				}
				switch vt {
				case ColumnStoreValueInt64:
					col.i64 = append(col.i64, 0)
				case ColumnStoreValueInt32:
					col.i32 = append(col.i32, 0)
				case ColumnStoreValueInt16:
					col.i16 = append(col.i16, 0)
				case ColumnStoreValueInt8:
					col.i8 = append(col.i8, 0)
				case ColumnStoreValueUint64:
					col.u64 = append(col.u64, 0)
				case ColumnStoreValueUint32:
					col.u32 = append(col.u32, 0)
				case ColumnStoreValueUint16:
					col.u16 = append(col.u16, 0)
				case ColumnStoreValueUint8:
					col.u8 = append(col.u8, 0)
				case ColumnStoreValueDouble:
					col.f64 = append(col.f64, 0)
				case ColumnStoreValueFloat32:
					col.f32 = append(col.f32, 0)
				case ColumnStoreValueBool:
					col.bools = append(col.bools, false)
				}
				continue
			}
			if col.flags != nil {
				col.flags = append(col.flags, compactFlagPresent)
			}
			switch vt {
			case ColumnStoreValueInt64:
				col.i64 = append(col.i64, dv.Int64)
			case ColumnStoreValueInt32:
				col.i32 = append(col.i32, dv.Int32)
			case ColumnStoreValueInt16:
				col.i16 = append(col.i16, dv.Int16)
			case ColumnStoreValueInt8:
				col.i8 = append(col.i8, dv.Int8)
			case ColumnStoreValueUint64:
				col.u64 = append(col.u64, dv.Uint64)
			case ColumnStoreValueUint32:
				col.u32 = append(col.u32, dv.Uint32)
			case ColumnStoreValueUint16:
				col.u16 = append(col.u16, dv.Uint16)
			case ColumnStoreValueUint8:
				col.u8 = append(col.u8, dv.Uint8)
			case ColumnStoreValueDouble:
				col.f64 = append(col.f64, dv.Double)
			case ColumnStoreValueFloat32:
				col.f32 = append(col.f32, dv.Float32)
			case ColumnStoreValueBool:
				col.bools = append(col.bools, dv.Bool)
			}
		}
	}
	bucket.rows += n
	bucket.recomputeEstimatedBytes()
	return nil
}

type globalSortSpillBucketWriter struct {
	mu   sync.Mutex
	path string
	file *os.File
	bw   *bufio.Writer
	rows int
}

func (w *globalSortSpillBucketWriter) appendCompressed(comp []byte, rowCount int) error {
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(comp)))
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.bw.Write(hdr[:]); err != nil {
		return err
	}
	if _, err := w.bw.Write(comp); err != nil {
		return err
	}
	w.rows += rowCount
	return nil
}

func (w *globalSortSpillBucketWriter) close() error {
	if w.file == nil {
		return nil
	}
	var err error
	if w.bw != nil {
		err = w.bw.Flush()
	}
	if cerr := w.file.Close(); cerr != nil && err == nil {
		err = cerr
	}
	w.file = nil
	w.bw = nil
	return err
}

func (b *compactSortBucket) recomputeEstimatedBytes() int64 {
	if b == nil {
		return 0
	}
	total := int64(len(b.idArena)) + int64(len(b.idOffsets))*4
	for i := range b.cols {
		c := &b.cols[i]
		total += int64(len(c.flags))
		total += int64(len(c.i64)) * 8
		total += int64(len(c.i32)) * 4
		total += int64(len(c.i16)) * 2
		total += int64(len(c.i8))
		total += int64(len(c.u64)) * 8
		total += int64(len(c.u32)) * 4
		total += int64(len(c.u16)) * 2
		total += int64(len(c.u8))
		total += int64(len(c.f64)) * 8
		total += int64(len(c.f32)) * 4
		total += int64(len(c.bools))
		total += int64(len(c.codes)) * 4
		total += c.strDict.estimatedBytes()
		total += int64(len(c.fallback)) * 256
	}
	b.approxBytes = total
	return total
}

func (b *compactSortBucket) estimatedBytes() int64 {
	if b == nil {
		return 0
	}
	return b.approxBytes
}

func (b *compactSortBucket) appendRowFrom(src *compactSortBucket, rowIdx int) error {
	id := src.idAt(rowIdx)
	if uint64(len(b.idArena))+uint64(len(id)) > math.MaxUint32 {
		return fmt.Errorf("collections: global sort-merge bucket id arena exceeds uint32 capacity")
	}
	if len(b.idOffsets) == 0 {
		b.idOffsets = append(b.idOffsets, 0)
		b.approxBytes += 4
	}
	b.idArena = append(b.idArena, id...)
	b.idOffsets = append(b.idOffsets, uint32(len(b.idArena)))
	b.approxBytes += int64(len(id)) + 4
	baseRows := b.rows
	for ci := range b.cols {
		dstCol := &b.cols[ci]
		srcCol := &src.cols[ci]
		vt := dstCol.spec.ValueType
		if !dstCol.isCompactScalar() {
			dstCol.fallback = append(dstCol.fallback, srcCol.fallback[rowIdx])
			b.approxBytes += 256
			continue
		}
		if srcCol.flags != nil && srcCol.flags[rowIdx] != compactFlagPresent {
			if dstCol.flags == nil {
				dstCol.ensureFlags(baseRows)
				b.approxBytes += int64(baseRows)
			}
			dstCol.flags = append(dstCol.flags, srcCol.flags[rowIdx])
			b.approxBytes++
			b.approxBytes += dstCol.fixedRowBytes()
			switch vt {
			case ColumnStoreValueInt64:
				dstCol.i64 = append(dstCol.i64, 0)
			case ColumnStoreValueInt32:
				dstCol.i32 = append(dstCol.i32, 0)
			case ColumnStoreValueInt16:
				dstCol.i16 = append(dstCol.i16, 0)
			case ColumnStoreValueInt8:
				dstCol.i8 = append(dstCol.i8, 0)
			case ColumnStoreValueUint64:
				dstCol.u64 = append(dstCol.u64, 0)
			case ColumnStoreValueUint32:
				dstCol.u32 = append(dstCol.u32, 0)
			case ColumnStoreValueUint16:
				dstCol.u16 = append(dstCol.u16, 0)
			case ColumnStoreValueUint8:
				dstCol.u8 = append(dstCol.u8, 0)
			case ColumnStoreValueDouble:
				dstCol.f64 = append(dstCol.f64, 0)
			case ColumnStoreValueFloat32:
				dstCol.f32 = append(dstCol.f32, 0)
			case ColumnStoreValueBool:
				dstCol.bools = append(dstCol.bools, false)
			case ColumnStoreValueString:
				dstCol.codes = append(dstCol.codes, 0)
			}
			continue
		}
		if dstCol.flags != nil {
			dstCol.flags = append(dstCol.flags, compactFlagPresent)
			b.approxBytes++
		}
		b.approxBytes += dstCol.fixedRowBytes()
		switch vt {
		case ColumnStoreValueInt64:
			dstCol.i64 = append(dstCol.i64, srcCol.i64[rowIdx])
		case ColumnStoreValueInt32:
			dstCol.i32 = append(dstCol.i32, srcCol.i32[rowIdx])
		case ColumnStoreValueInt16:
			dstCol.i16 = append(dstCol.i16, srcCol.i16[rowIdx])
		case ColumnStoreValueInt8:
			dstCol.i8 = append(dstCol.i8, srcCol.i8[rowIdx])
		case ColumnStoreValueUint64:
			dstCol.u64 = append(dstCol.u64, srcCol.u64[rowIdx])
		case ColumnStoreValueUint32:
			dstCol.u32 = append(dstCol.u32, srcCol.u32[rowIdx])
		case ColumnStoreValueUint16:
			dstCol.u16 = append(dstCol.u16, srcCol.u16[rowIdx])
		case ColumnStoreValueUint8:
			dstCol.u8 = append(dstCol.u8, srcCol.u8[rowIdx])
		case ColumnStoreValueDouble:
			dstCol.f64 = append(dstCol.f64, srcCol.f64[rowIdx])
		case ColumnStoreValueFloat32:
			dstCol.f32 = append(dstCol.f32, srcCol.f32[rowIdx])
		case ColumnStoreValueBool:
			dstCol.bools = append(dstCol.bools, srcCol.bools[rowIdx])
		case ColumnStoreValueString:
			beforeBytes := dstCol.strDict.estimatedBytes()
			code, _, err := dstCol.strDict.intern(srcCol.strDict.bytesAt(srcCol.codes[rowIdx]))
			if err != nil {
				return err
			}
			b.approxBytes += dstCol.strDict.estimatedBytes() - beforeBytes
			dstCol.codes = append(dstCol.codes, code)
		}
	}
	b.rows++
	return nil
}

type compactSortEntry1 struct {
	k0  uint64
	row uint32
}

type compactSortEntry2 struct {
	k0  uint64
	k1  uint64
	row uint32
}

type compactSortEntry3 struct {
	k0  uint64
	k1  uint64
	k2  uint64
	row uint32
}

type compactBucketSortScratch struct {
	order       []uint32
	entries1    []compactSortEntry1
	entries2    []compactSortEntry2
	entries3    []compactSortEntry3
	dictOrd     []uint32
	dictEntries []compactDictSortEntry
	dictRank    [][]uint32
}

func (s *compactBucketSortScratch) resetLarge(maxRows int) {
	if s == nil || maxRows <= 0 {
		return
	}
	if cap(s.order) > maxRows {
		s.order = nil
	}
	if cap(s.entries1) > maxRows {
		s.entries1 = nil
	}
	if cap(s.entries2) > maxRows {
		s.entries2 = nil
	}
	if cap(s.entries3) > maxRows {
		s.entries3 = nil
	}
}

const (
	compactSortColInt64 uint8 = iota + 1
	compactSortColInt32
	compactSortColInt16
	compactSortColInt8
	compactSortColUint64
	compactSortColUint32
	compactSortColUint16
	compactSortColUint8
	compactSortColBool
	compactSortColString
)

type compactSortColPlan struct {
	col      *compactBucketColumn
	kind     uint8
	desc     bool
	dictRank []uint32
}

func (p *compactSortColPlan) keyU64(row int) uint64 {
	var k uint64
	switch p.kind {
	case compactSortColInt64:
		k = uint64(p.col.i64[row]) ^ (1 << 63)
	case compactSortColInt32:
		k = uint64(int64(p.col.i32[row])) ^ (1 << 63)
	case compactSortColInt16:
		k = uint64(int64(p.col.i16[row])) ^ (1 << 63)
	case compactSortColInt8:
		k = uint64(int64(p.col.i8[row])) ^ (1 << 63)
	case compactSortColUint64:
		k = p.col.u64[row]
	case compactSortColUint32:
		k = uint64(p.col.u32[row])
	case compactSortColUint16:
		k = uint64(p.col.u16[row])
	case compactSortColUint8:
		k = uint64(p.col.u8[row])
	case compactSortColBool:
		if p.col.bools[row] {
			k = 1
		}
	case compactSortColString:
		if len(p.dictRank) > 0 {
			k = uint64(p.dictRank[p.col.codes[row]])
		}
	}
	if p.desc {
		k = ^k
	}
	return k
}

func sortCompactBucketOrder(
	bucket *compactSortBucket,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
) ([]uint32, error) {
	return sortCompactBucketOrderWithScratch(bucket, sortColIdxInAll, sortDirs, nil)
}

func sortCompactBucketOrderWithScratch(
	bucket *compactSortBucket,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	scratch *compactBucketSortScratch,
) ([]uint32, error) {
	n := bucket.rows
	var order []uint32
	if scratch != nil {
		if cap(scratch.order) < n {
			scratch.order = make([]uint32, n)
		} else {
			scratch.order = scratch.order[:n]
		}
		order = scratch.order
	} else {
		order = make([]uint32, n)
	}
	if n <= 1 {
		for i := range order {
			order[i] = uint32(i)
		}
		return order, nil
	}

	plans := make([]compactSortColPlan, len(sortColIdxInAll))
	if scratch != nil && len(scratch.dictRank) < len(sortColIdxInAll) {
		scratch.dictRank = make([][]uint32, len(sortColIdxInAll))
	}
	allCompact := true
	for si, cIdx := range sortColIdxInAll {
		col := &bucket.cols[cIdx]
		plan := compactSortColPlan{
			col:  col,
			desc: sortDirs[si] == ColumnSortDescending,
		}
		switch col.spec.ValueType {
		case ColumnStoreValueInt64:
			plan.kind = compactSortColInt64
		case ColumnStoreValueInt32:
			plan.kind = compactSortColInt32
		case ColumnStoreValueInt16:
			plan.kind = compactSortColInt16
		case ColumnStoreValueInt8:
			plan.kind = compactSortColInt8
		case ColumnStoreValueUint64:
			plan.kind = compactSortColUint64
		case ColumnStoreValueUint32:
			plan.kind = compactSortColUint32
		case ColumnStoreValueUint16:
			plan.kind = compactSortColUint16
		case ColumnStoreValueUint8:
			plan.kind = compactSortColUint8
		case ColumnStoreValueBool:
			plan.kind = compactSortColBool
		case ColumnStoreValueString:
			plan.kind = compactSortColString
			dictCount := col.strDict.count()
			if dictCount > 0 {
				var dictOrder []uint32
				if scratch != nil {
					if cap(scratch.dictOrd) < dictCount {
						scratch.dictOrd = make([]uint32, dictCount)
					} else {
						scratch.dictOrd = scratch.dictOrd[:dictCount]
					}
					dictOrder = scratch.dictOrd
				} else {
					dictOrder = make([]uint32, dictCount)
				}
				for i := range dictOrder {
					dictOrder[i] = uint32(i)
				}
				arena := col.strDict.arena
				offsets := col.strDict.offsets
				var dictEntriesPtr *[]compactDictSortEntry
				if scratch != nil {
					dictEntriesPtr = &scratch.dictEntries
				}
				sortCompactDictCodes(dictOrder, arena, offsets, dictEntriesPtr)
				var rank []uint32
				if scratch != nil {
					if cap(scratch.dictRank[si]) < dictCount {
						scratch.dictRank[si] = make([]uint32, dictCount)
					} else {
						scratch.dictRank[si] = scratch.dictRank[si][:dictCount]
					}
					rank = scratch.dictRank[si]
				} else {
					rank = make([]uint32, dictCount)
				}
				var curRank uint32
				for pos, code := range dictOrder {
					if pos > 0 {
						prev := dictOrder[pos-1]
						if !bytes.Equal(arena[offsets[code]:offsets[code+1]], arena[offsets[prev]:offsets[prev+1]]) {
							curRank++
						}
					}
					rank[code] = curRank
				}
				plan.dictRank = rank
			}
		default:
			allCompact = false
		}
		plans[si] = plan
	}

	if allCompact {
		idArena := bucket.idArena
		idOffsets := bucket.idOffsets
		switch len(plans) {
		case 1:
			var entries []compactSortEntry1
			if scratch != nil {
				if cap(scratch.entries1) < n {
					scratch.entries1 = make([]compactSortEntry1, n)
				} else {
					scratch.entries1 = scratch.entries1[:n]
				}
				entries = scratch.entries1
			} else {
				entries = make([]compactSortEntry1, n)
			}
			p0 := &plans[0]
			for i := 0; i < n; i++ {
				entries[i] = compactSortEntry1{k0: p0.keyU64(i), row: uint32(i)}
			}
			slices.SortFunc(entries, func(a, b compactSortEntry1) int {
				if a.k0 < b.k0 {
					return -1
				}
				if a.k0 > b.k0 {
					return 1
				}
				return bytes.Compare(
					idArena[idOffsets[a.row]:idOffsets[a.row+1]],
					idArena[idOffsets[b.row]:idOffsets[b.row+1]],
				)
			})
			for i := range entries {
				order[i] = entries[i].row
			}
			return order, nil
		case 2:
			var entries []compactSortEntry2
			if scratch != nil {
				if cap(scratch.entries2) < n {
					scratch.entries2 = make([]compactSortEntry2, n)
				} else {
					scratch.entries2 = scratch.entries2[:n]
				}
				entries = scratch.entries2
			} else {
				entries = make([]compactSortEntry2, n)
			}
			p0, p1 := &plans[0], &plans[1]
			for i := 0; i < n; i++ {
				entries[i] = compactSortEntry2{
					k0:  p0.keyU64(i),
					k1:  p1.keyU64(i),
					row: uint32(i),
				}
			}
			slices.SortFunc(entries, func(a, b compactSortEntry2) int {
				if a.k0 != b.k0 {
					if a.k0 < b.k0 {
						return -1
					}
					return 1
				}
				if a.k1 != b.k1 {
					if a.k1 < b.k1 {
						return -1
					}
					return 1
				}
				return bytes.Compare(
					idArena[idOffsets[a.row]:idOffsets[a.row+1]],
					idArena[idOffsets[b.row]:idOffsets[b.row+1]],
				)
			})
			for i := range entries {
				order[i] = entries[i].row
			}
			return order, nil
		case 3:
			var entries []compactSortEntry3
			if scratch != nil {
				if cap(scratch.entries3) < n {
					scratch.entries3 = make([]compactSortEntry3, n)
				} else {
					scratch.entries3 = scratch.entries3[:n]
				}
				entries = scratch.entries3
			} else {
				entries = make([]compactSortEntry3, n)
			}
			p0, p1, p2 := &plans[0], &plans[1], &plans[2]
			for i := 0; i < n; i++ {
				entries[i] = compactSortEntry3{
					k0:  p0.keyU64(i),
					k1:  p1.keyU64(i),
					k2:  p2.keyU64(i),
					row: uint32(i),
				}
			}
			slices.SortFunc(entries, func(a, b compactSortEntry3) int {
				if a.k0 != b.k0 {
					if a.k0 < b.k0 {
						return -1
					}
					return 1
				}
				if a.k1 != b.k1 {
					if a.k1 < b.k1 {
						return -1
					}
					return 1
				}
				if a.k2 != b.k2 {
					if a.k2 < b.k2 {
						return -1
					}
					return 1
				}
				return bytes.Compare(
					idArena[idOffsets[a.row]:idOffsets[a.row+1]],
					idArena[idOffsets[b.row]:idOffsets[b.row+1]],
				)
			})
			for i := range entries {
				order[i] = entries[i].row
			}
			return order, nil
		default:
			for i := range order {
				order[i] = uint32(i)
			}
			slices.SortFunc(order, func(a, b uint32) int {
				ia, ib := int(a), int(b)
				for i := range plans {
					ka, kb := plans[i].keyU64(ia), plans[i].keyU64(ib)
					if ka != kb {
						if ka < kb {
							return -1
						}
						return 1
					}
				}
				return bytes.Compare(
					idArena[idOffsets[a]:idOffsets[a+1]],
					idArena[idOffsets[b]:idOffsets[b+1]],
				)
			})
			return order, nil
		}
	}

	for i := range order {
		order[i] = uint32(i)
	}
	// Fallback for non-compact sort key column types: single flat backing slab.
	numKeys := len(sortColIdxInAll)
	keySlab := make([]globalSortKeyAtom, n*numKeys)
	for i := 0; i < n; i++ {
		off := i * numKeys
		for si, cIdx := range sortColIdxInAll {
			atom, err := bucket.cols[cIdx].sortAtomAt(i)
			if err != nil {
				return nil, err
			}
			keySlab[off+si] = atom
		}
	}
	slices.SortFunc(order, func(a, b uint32) int {
		ia, ib := int(a), int(b)
		ka := keySlab[ia*numKeys : (ia+1)*numKeys]
		kb := keySlab[ib*numKeys : (ib+1)*numKeys]
		if cmp := compareGlobalSortKey(ka, kb, sortDirs); cmp != 0 {
			return cmp
		}
		return bytes.Compare(bucket.idAt(ia), bucket.idAt(ib))
	})
	return order, nil
}

func encodeCompactBucketSpillChunk(dst []byte, bucket *compactSortBucket, order []uint32, scratch *globalSortSpillEncodeScratch) []byte {
	if scratch == nil {
		scratch = &globalSortSpillEncodeScratch{}
	}
	dst = dst[:0]
	n := len(order)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(n))
	for _, r := range order {
		id := bucket.idAt(int(r))
		dst = appendUvarint(dst, uint64(len(id)))
		dst = append(dst, id...)
	}

	for ci := range bucket.cols {
		col := &bucket.cols[ci]
		vt := col.spec.ValueType
		if vt == ColumnStoreValueString {
			flags, codes := scratch.prepareBuffers(n)
			allPresent := true
			dictLen := col.strDict.count()
			epoch := scratch.nextRemapEpoch(dictLen)
			localIdx := scratch.localDictIdx[:0]
			codeRemap := scratch.codeRemap
			codeRemapGen := scratch.codeRemapGen
			srcCodes := col.codes
			if col.flags == nil {
				for i, r := range order {
					srcCode := srcCodes[r]
					if codeRemapGen[srcCode] != epoch {
						codeRemapGen[srcCode] = epoch
						localCode := uint32(len(localIdx))
						codeRemap[srcCode] = localCode
						localIdx = append(localIdx, srcCode)
						codes[i] = localCode
					} else {
						codes[i] = codeRemap[srcCode]
					}
				}
			} else {
				srcFlags := col.flags
				for i, r := range order {
					f := srcFlags[r]
					if f != compactFlagPresent {
						flags[i] = f
						allPresent = false
						continue
					}
					flags[i] = compactFlagPresent
					srcCode := srcCodes[r]
					if codeRemapGen[srcCode] != epoch {
						codeRemapGen[srcCode] = epoch
						localCode := uint32(len(localIdx))
						codeRemap[srcCode] = localCode
						localIdx = append(localIdx, srcCode)
						codes[i] = localCode
					} else {
						codes[i] = codeRemap[srcCode]
					}
				}
			}
			scratch.localDictIdx = localIdx
			if allPresent {
				dst = append(dst, 0)
			} else {
				dst = append(dst, 1)
				dst = append(dst, flags...)
			}
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(localIdx)))
			for _, sc := range localIdx {
				sb := col.strDict.bytesAt(sc)
				dst = appendUvarint(dst, uint64(len(sb)))
				dst = append(dst, sb...)
			}
			for i := 0; i < n; i++ {
				if allPresent || flags[i] == compactFlagPresent {
					c := codes[i]
					if c < 0x80 {
						dst = append(dst, byte(c))
					} else {
						dst = appendUvarint(dst, uint64(c))
					}
				}
			}
			continue
		}
		if col.isCompactScalar() {
			allPresent := col.flags == nil
			var flags []uint8
			if !allPresent {
				flags, _ = scratch.prepareBuffers(n)
				allPresent = true
				srcFlags := col.flags
				for i, r := range order {
					f := srcFlags[r]
					flags[i] = f
					if f != compactFlagPresent {
						allPresent = false
					}
				}
			}
			if allPresent {
				dst = append(dst, 0)
			} else {
				dst = append(dst, 1)
				dst = append(dst, flags...)
			}
			switch vt {
			case ColumnStoreValueInt64:
				if allPresent {
					dst = slices.Grow(dst, n*8)
					base := len(dst)
					dst = dst[:base+n*8]
					out := dst[base:]
					src := col.i64
					for i, r := range order {
						binary.LittleEndian.PutUint64(out[i*8:], uint64(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint64(dst, uint64(col.i64[r]))
						}
					}
				}
			case ColumnStoreValueInt32:
				if allPresent {
					dst = slices.Grow(dst, n*4)
					base := len(dst)
					dst = dst[:base+n*4]
					out := dst[base:]
					src := col.i32
					for i, r := range order {
						binary.LittleEndian.PutUint32(out[i*4:], uint32(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint32(dst, uint32(col.i32[r]))
						}
					}
				}
			case ColumnStoreValueInt16:
				if allPresent {
					dst = slices.Grow(dst, n*2)
					base := len(dst)
					dst = dst[:base+n*2]
					out := dst[base:]
					src := col.i16
					for i, r := range order {
						binary.LittleEndian.PutUint16(out[i*2:], uint16(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint16(dst, uint16(col.i16[r]))
						}
					}
				}
			case ColumnStoreValueInt8:
				if allPresent {
					dst = slices.Grow(dst, n)
					base := len(dst)
					dst = dst[:base+n]
					out := dst[base:]
					src := col.i8
					for i, r := range order {
						out[i] = byte(src[r])
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = append(dst, byte(col.i8[r]))
						}
					}
				}
			case ColumnStoreValueUint64:
				if allPresent {
					dst = slices.Grow(dst, n*8)
					base := len(dst)
					dst = dst[:base+n*8]
					out := dst[base:]
					src := col.u64
					for i, r := range order {
						binary.LittleEndian.PutUint64(out[i*8:], src[r])
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint64(dst, col.u64[r])
						}
					}
				}
			case ColumnStoreValueUint32:
				if allPresent {
					dst = slices.Grow(dst, n*4)
					base := len(dst)
					dst = dst[:base+n*4]
					out := dst[base:]
					src := col.u32
					for i, r := range order {
						binary.LittleEndian.PutUint32(out[i*4:], src[r])
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint32(dst, col.u32[r])
						}
					}
				}
			case ColumnStoreValueUint16:
				if allPresent {
					dst = slices.Grow(dst, n*2)
					base := len(dst)
					dst = dst[:base+n*2]
					out := dst[base:]
					src := col.u16
					for i, r := range order {
						binary.LittleEndian.PutUint16(out[i*2:], src[r])
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint16(dst, col.u16[r])
						}
					}
				}
			case ColumnStoreValueUint8:
				if allPresent {
					dst = slices.Grow(dst, n)
					base := len(dst)
					dst = dst[:base+n]
					out := dst[base:]
					src := col.u8
					for i, r := range order {
						out[i] = src[r]
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = append(dst, col.u8[r])
						}
					}
				}
			case ColumnStoreValueDouble:
				if allPresent {
					dst = slices.Grow(dst, n*8)
					base := len(dst)
					dst = dst[:base+n*8]
					out := dst[base:]
					src := col.f64
					for i, r := range order {
						binary.LittleEndian.PutUint64(out[i*8:], math.Float64bits(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint64(dst, math.Float64bits(col.f64[r]))
						}
					}
				}
			case ColumnStoreValueFloat32:
				if allPresent {
					dst = slices.Grow(dst, n*4)
					base := len(dst)
					dst = dst[:base+n*4]
					out := dst[base:]
					src := col.f32
					for i, r := range order {
						binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(src[r]))
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							dst = binary.LittleEndian.AppendUint32(dst, math.Float32bits(col.f32[r]))
						}
					}
				}
			case ColumnStoreValueBool:
				if allPresent {
					dst = slices.Grow(dst, n)
					base := len(dst)
					dst = dst[:base+n]
					out := dst[base:]
					src := col.bools
					for i, r := range order {
						if src[r] {
							out[i] = 1
						} else {
							out[i] = 0
						}
					}
				} else {
					for i, r := range order {
						if flags[i] == compactFlagPresent {
							if col.bools[r] {
								dst = append(dst, 1)
							} else {
								dst = append(dst, 0)
							}
						}
					}
				}
			}
			continue
		}
		dst = append(dst, 2)
		for _, r := range order {
			dst = encodeDeclaredValueBinary(dst, col.valueAt(int(r)))
		}
	}
	return dst
}

func writeSortedExternalRunFile(
	path string,
	bucket *compactSortBucket,
	order []uint32,
	chunkRows int,
	encodeScratch *globalSortSpillEncodeScratch,
) error {
	if chunkRows <= 0 {
		chunkRows = globalSortExternalRunChunkRows
	}
	fh, err := os.Create(path)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(fh, globalSortSpillBufBytes)
	var rawBuf []byte
	var compBuf []byte
	var hdr [4]byte
	if encodeScratch == nil {
		encodeScratch = &globalSortSpillEncodeScratch{}
	}
	for start := 0; start < len(order); start += chunkRows {
		end := start + chunkRows
		if end > len(order) {
			end = len(order)
		}
		rawBuf = encodeCompactBucketSpillChunk(rawBuf, bucket, order[start:end], encodeScratch)
		maxComp := s2.MaxEncodedLen(len(rawBuf))
		if cap(compBuf) < maxComp {
			compBuf = make([]byte, maxComp)
		}
		comp := s2.Encode(compBuf[:maxComp], rawBuf)
		binary.LittleEndian.PutUint32(hdr[:], uint32(len(comp)))
		if _, err := bw.Write(hdr[:]); err != nil {
			_ = fh.Close()
			return err
		}
		if _, err := bw.Write(comp); err != nil {
			_ = fh.Close()
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		_ = fh.Close()
		return err
	}
	return fh.Close()
}

type globalSortSpillStream struct {
	file    *os.File
	br      *bufio.Reader
	hdr     [4]byte
	compBuf []byte
	rawBuf  []byte
}

func openGlobalSortSpillStream(path string) (*globalSortSpillStream, error) {
	s := &globalSortSpillStream{}
	if err := s.open(path); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *globalSortSpillStream) open(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	s.file = f
	if s.br == nil {
		s.br = bufio.NewReaderSize(f, globalSortSpillBufBytes)
	} else {
		s.br.Reset(f)
	}
	return nil
}

func (s *globalSortSpillStream) nextChunk() ([]byte, bool, error) {
	_, err := io.ReadFull(s.br, s.hdr[:])
	if errors.Is(err, io.EOF) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	compLen := int(binary.LittleEndian.Uint32(s.hdr[:]))
	if cap(s.compBuf) < compLen {
		s.compBuf = make([]byte, compLen)
	} else {
		s.compBuf = s.compBuf[:compLen]
	}
	if _, err := io.ReadFull(s.br, s.compBuf); err != nil {
		return nil, false, err
	}
	decoded, err := s2.Decode(s.rawBuf, s.compBuf)
	if err != nil {
		return nil, false, fmt.Errorf("collections: global sort-merge decompress spill chunk: %w", err)
	}
	s.rawBuf = decoded[:0]
	return decoded, true, nil
}

func (s *globalSortSpillStream) close() error {
	if s == nil || s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

type externalRunCursor struct {
	path          string
	stream        *globalSortSpillStream
	cols          []ColumnStoreColumn
	chunk         *compactSortBucket
	pos           int
	curKey        []globalSortKeyAtom
	decodeScratch globalSortSpillDecodeScratch
}

func (rc *externalRunCursor) advance(sortColIdxInAll []int) (bool, error) {
	rc.pos++
	for rc.chunk == nil || rc.pos >= rc.chunk.rows {
		raw, ok, err := rc.stream.nextChunk()
		if err != nil {
			return false, err
		}
		if !ok {
			_ = rc.stream.close()
			_ = os.Remove(rc.path)
			rc.chunk = nil
			return false, nil
		}
		if rc.chunk == nil {
			rc.chunk = newCompactSortBucket(rc.cols, 0)
		} else {
			rc.chunk.reset(0)
		}
		if err := decodeGlobalSortSpillChunkIntoBucket(raw, rc.chunk, &rc.decodeScratch); err != nil {
			return false, err
		}
		rc.chunk.sealDictionaries()
		rc.pos = 0
	}
	if len(rc.curKey) != len(sortColIdxInAll) {
		rc.curKey = make([]globalSortKeyAtom, len(sortColIdxInAll))
	}
	for si, cIdx := range sortColIdxInAll {
		atom, err := rc.chunk.cols[cIdx].sortAtomAt(rc.pos)
		if err != nil {
			return false, err
		}
		rc.curKey[si] = atom
	}
	return true, nil
}

func (rc *externalRunCursor) closeAndRemove() {
	if rc == nil {
		return
	}
	if rc.stream != nil {
		_ = rc.stream.close()
	}
	if rc.path != "" {
		_ = os.Remove(rc.path)
	}
}

type externalRunMergeHeap struct {
	cursors  []*externalRunCursor
	sortDirs []ColumnSortDirection
}

func (h *externalRunMergeHeap) Len() int { return len(h.cursors) }
func (h *externalRunMergeHeap) Less(i, j int) bool {
	cmp := compareGlobalSortKey(h.cursors[i].curKey, h.cursors[j].curKey, h.sortDirs)
	if cmp != 0 {
		return cmp < 0
	}
	return bytes.Compare(h.cursors[i].chunk.idAt(h.cursors[i].pos), h.cursors[j].chunk.idAt(h.cursors[j].pos)) < 0
}
func (h *externalRunMergeHeap) Swap(i, j int) {
	h.cursors[i], h.cursors[j] = h.cursors[j], h.cursors[i]
}
func (h *externalRunMergeHeap) Push(x any) { h.cursors = append(h.cursors, x.(*externalRunCursor)) }
func (h *externalRunMergeHeap) Pop() any {
	old := h.cursors
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	h.cursors = old[:n-1]
	return item
}

func mergeExternalRunBatchToRunFile(
	ctx context.Context,
	batchPaths []string,
	outPath string,
	cols []ColumnStoreColumn,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	chunkRows int,
	memBudget int64,
) error {
	globalSortMergeIntermediatePasses.Add(1)
	if chunkRows <= 0 {
		chunkRows = globalSortExternalRunChunkRows
	}
	cursors := make([]*externalRunCursor, 0, len(batchPaths))
	defer func() {
		for _, rc := range cursors {
			rc.closeAndRemove()
		}
	}()
	h := &externalRunMergeHeap{sortDirs: sortDirs}
	for _, rp := range batchPaths {
		rs, err := openGlobalSortSpillStream(rp)
		if err != nil {
			return err
		}
		rc := &externalRunCursor{
			path:   rp,
			stream: rs,
			cols:   cols,
			pos:    -1,
		}
		cursors = append(cursors, rc)
		hasRow, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		if hasRow {
			heap.Push(h, rc)
		}
	}

	fh, err := os.Create(outPath)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = fh.Close()
			_ = os.Remove(outPath)
		}
	}()
	bw := bufio.NewWriterSize(fh, globalSortSpillBufBytes)
	var rawBuf []byte
	var compBuf []byte
	var hdr [4]byte
	var orderBuf []uint32
	var encodeScratch globalSortSpillEncodeScratch

	chunkBucket := newCompactSortBucket(cols, 0)
	flushChunk := func() error {
		if chunkBucket.rows == 0 {
			return nil
		}
		if cap(orderBuf) < chunkBucket.rows {
			orderBuf = make([]uint32, chunkBucket.rows)
		} else {
			orderBuf = orderBuf[:chunkBucket.rows]
		}
		for i := range orderBuf {
			orderBuf[i] = uint32(i)
		}
		rawBuf = encodeCompactBucketSpillChunk(rawBuf, chunkBucket, orderBuf, &encodeScratch)
		maxComp := s2.MaxEncodedLen(len(rawBuf))
		if cap(compBuf) < maxComp {
			compBuf = make([]byte, maxComp)
		}
		comp := s2.Encode(compBuf[:maxComp], rawBuf)
		binary.LittleEndian.PutUint32(hdr[:], uint32(len(comp)))
		if _, err := bw.Write(hdr[:]); err != nil {
			return err
		}
		if _, err := bw.Write(comp); err != nil {
			return err
		}
		chunkBucket.reset(memBudget)
		return nil
	}

	for h.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		rc := heap.Pop(h).(*externalRunCursor)
		if err := chunkBucket.appendRowFrom(rc.chunk, rc.pos); err != nil {
			return err
		}
		hasMore, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		if hasMore {
			heap.Push(h, rc)
		}
		if chunkBucket.rows >= chunkRows || (chunkBucket.rows > 0 && memBudget > 0 && chunkBucket.estimatedBytes() >= memBudget) {
			if err := flushChunk(); err != nil {
				return err
			}
		}
	}
	if err := flushChunk(); err != nil {
		return err
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	if err := fh.Close(); err != nil {
		return err
	}
	closed = true
	return nil
}

// globalSortBucketWorkerState holds reusable pointer-free staging buffers owned
// by one Phase 3 bucket worker across all buckets it processes.
type globalSortBucketWorkerState struct {
	curBucket     *compactSortBucket
	outBucket     *compactSortBucket
	stream        globalSortSpillStream
	decodeScratch globalSortSpillDecodeScratch
	encodeScratch globalSortSpillEncodeScratch
	sortScratch   compactBucketSortScratch
	batchScratch  compactBucketBatchScratch
}

func newGlobalSortBucketWorkerState(cols []ColumnStoreColumn) *globalSortBucketWorkerState {
	return &globalSortBucketWorkerState{
		curBucket: newCompactSortBucket(cols, 0),
	}
}

func processSpillBucketBounded(
	ctx context.Context,
	bucketPath string,
	spillDir string,
	bucketIdx int,
	cols []ColumnStoreColumn,
	rowAssetIdx []int,
	sortColIdxInAll []int,
	sortDirs []ColumnSortDirection,
	targetRows int,
	splitThreshold int,
	memBudget int64,
	expectedRows int,
	workerState *globalSortBucketWorkerState,
	emitPart func(*compactBucketRowView, *compactBucketBatchScratch) error,
) error {
	var localState *globalSortBucketWorkerState
	if workerState == nil {
		localState = newGlobalSortBucketWorkerState(cols)
		workerState = localState
	}
	stream := &workerState.stream
	if err := stream.open(bucketPath); err != nil {
		return err
	}
	defer func() {
		_ = stream.close()
		_ = os.Remove(bucketPath)
	}()

	var runPaths []string
	var cleanupRuns []string
	defer func() {
		for _, p := range cleanupRuns {
			_ = os.Remove(p)
		}
	}()

	runChunkRows := targetRows / 4
	if runChunkRows < 64 {
		runChunkRows = 64
	}
	if runChunkRows > globalSortExternalRunChunkRows {
		runChunkRows = globalSortExternalRunChunkRows
	}

	if workerState.curBucket == nil {
		workerState.curBucket = newCompactSortBucket(cols, 0)
	} else {
		workerState.curBucket.reset(memBudget)
	}
	curBucket := workerState.curBucket
	if expectedRows > 0 {
		rowCap := expectedRows
		var fixedRowBytes int64 = 12 // idArena (~8B) + idOffsets (4B)
		for i := range curBucket.cols {
			fixedRowBytes += curBucket.cols[i].fixedRowBytes()
		}
		if memBudget > 0 && fixedRowBytes > 0 {
			if maxByMem := int(memBudget / fixedRowBytes); maxByMem < rowCap {
				rowCap = maxByMem
			}
		}
		if rowCap > 0 {
			curBucket.ensureRowCapacity(rowCap)
		}
	}
	flushRun := func() error {
		if curBucket.rows == 0 {
			return nil
		}
		curBucket.sealDictionaries()
		order, err := sortCompactBucketOrderWithScratch(curBucket, sortColIdxInAll, sortDirs, &workerState.sortScratch)
		if err != nil {
			return err
		}
		runPath := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d_run_%04d.spill", bucketIdx, len(runPaths)))
		if err := writeSortedExternalRunFile(runPath, curBucket, order, runChunkRows, &workerState.encodeScratch); err != nil {
			return err
		}
		runPaths = append(runPaths, runPath)
		cleanupRuns = append(cleanupRuns, runPath)
		curBucket.reset(memBudget)
		return nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, ok, err := stream.nextChunk()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		if err := decodeGlobalSortSpillChunkIntoBucket(raw, curBucket, &workerState.decodeScratch); err != nil {
			return err
		}
		if curBucket.estimatedBytes() >= memBudget {
			if err := flushRun(); err != nil {
				return err
			}
		}
	}
	_ = stream.close()
	_ = os.Remove(bucketPath)

	// Fast path: entire bucket stayed within memBudget in memory (zero external runs).
	if len(runPaths) == 0 {
		if curBucket.rows == 0 {
			return nil
		}
		curBucket.sealDictionaries()
		if curBucket.rows > splitThreshold {
			order, err := sortCompactBucketOrderWithScratch(curBucket, sortColIdxInAll, sortDirs, &workerState.sortScratch)
			if err != nil {
				return err
			}
			for start := 0; start < len(order); start += targetRows {
				if err := ctx.Err(); err != nil {
					return err
				}
				end := start + targetRows
				if end > len(order) {
					end = len(order)
				}
				if err := emitPart(&compactBucketRowView{
					bucket:      curBucket,
					order:       order[start:end],
					rowAssetIdx: rowAssetIdx,
				}, &workerState.batchScratch); err != nil {
					return err
				}
			}
			curBucket.reset(memBudget)
			return nil
		}
		err := emitPart(&compactBucketRowView{
			bucket:      curBucket,
			rowAssetIdx: rowAssetIdx,
		}, &workerState.batchScratch)
		curBucket.reset(memBudget)
		return err
	}

	// Spill any trailing rows as the final sorted run before K-way merge.
	if curBucket.rows > 0 {
		if err := flushRun(); err != nil {
			return err
		}
	}
	// Release curBucket's buffers if they grew large before opening merge cursors.
	curBucket.reset(memBudget)

	// Cap simultaneously open run files using multi-pass intermediate merges so
	// heavily skewed collections stay well under ordinary file-descriptor limits.
	maxFanIn := globalSortMergeMaxFanIn
	if globalSortMergeMaxFanInOverride >= 2 {
		maxFanIn = globalSortMergeMaxFanInOverride
	}
	for mergePass := 1; len(runPaths) > maxFanIn; mergePass++ {
		nextRuns := make([]string, 0, (len(runPaths)+maxFanIn-1)/maxFanIn)
		for start := 0; start < len(runPaths); start += maxFanIn {
			end := start + maxFanIn
			if end > len(runPaths) {
				end = len(runPaths)
			}
			batch := runPaths[start:end]
			if len(batch) == 1 {
				nextRuns = append(nextRuns, batch[0])
				continue
			}
			mergedPath := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d_pass_%02d_run_%04d.spill", bucketIdx, mergePass, len(nextRuns)))
			cleanupRuns = append(cleanupRuns, mergedPath)
			if err := mergeExternalRunBatchToRunFile(ctx, batch, mergedPath, cols, sortColIdxInAll, sortDirs, runChunkRows, memBudget); err != nil {
				return err
			}
			nextRuns = append(nextRuns, mergedPath)
		}
		runPaths = nextRuns
	}

	// Final bounded K-way min-heap merge (len(runPaths) <= maxFanIn) into L1 parts.
	cursors := make([]*externalRunCursor, 0, len(runPaths))
	defer func() {
		for _, rc := range cursors {
			rc.closeAndRemove()
		}
	}()
	h := &externalRunMergeHeap{sortDirs: sortDirs}
	for _, rp := range runPaths {
		rs, err := openGlobalSortSpillStream(rp)
		if err != nil {
			return err
		}
		rc := &externalRunCursor{
			path:   rp,
			stream: rs,
			cols:   cols,
			pos:    -1,
		}
		cursors = append(cursors, rc)
		hasRow, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		if hasRow {
			heap.Push(h, rc)
		}
	}

	if workerState.outBucket == nil {
		workerState.outBucket = newCompactSortBucket(cols, 0)
	} else {
		workerState.outBucket.reset(memBudget)
	}
	outBucket := workerState.outBucket
	emitOut := func() error {
		if outBucket.rows == 0 {
			return nil
		}
		outBucket.sealDictionaries()
		err := emitPart(&compactBucketRowView{
			bucket:      outBucket,
			rowAssetIdx: rowAssetIdx,
		}, &workerState.batchScratch)
		outBucket.reset(memBudget)
		return err
	}

	for h.Len() > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		rc := heap.Pop(h).(*externalRunCursor)
		if err := outBucket.appendRowFrom(rc.chunk, rc.pos); err != nil {
			return err
		}
		hasMore, err := rc.advance(sortColIdxInAll)
		if err != nil {
			return err
		}
		if hasMore {
			heap.Push(h, rc)
		}
		if outBucket.rows >= targetRows || (outBucket.rows > 0 && outBucket.estimatedBytes() >= memBudget) {
			if err := emitOut(); err != nil {
				return err
			}
		}
	}
	return emitOut()
}

func compactBucketTypedColumnSupportedFast(column typedColumnAdapterColumn) bool {
	switch string(column.Definition.Type) {
	case "int64", "bool", "float32", "float64",
		"int8", "uint8", "int16", "uint16", "int32", "uint32", "uint64":
		return true
	case "low_cardinality_code":
		return typedColumnAdapterFusedStringDictionaryColumn(column)
	default:
		return false
	}
}

type compactBucketStrDictBuildScratch struct {
	used          []bool
	usedCodes     []uint32
	sortEntries   []compactDictSortEntry
	bucketToFinal []int64
	packedBytes   []byte
	packedLens    []uint32
}

// compactBucketBatchScratch owns reusable per-worker batch slabs across
// multiple L1 part emissions, avoiding repeated multi-hundred-MiB allocations
// for large parts that exceed the global sync.Pool size tiers.
type compactBucketBatchScratch struct {
	primaryIDs    []int64
	int64Slab     []int64
	boolSlab      []bool
	i8Cols        [][]int8
	u8Cols        [][]uint8
	i16Cols       [][]int16
	u16Cols       [][]uint16
	i32Cols       [][]int32
	u32Cols       [][]uint32
	u64Cols       [][]uint64
	f32Cols       [][]float32
	f64Cols       [][]float64
	strColScratch []compactBucketStrDictBuildScratch
}

func (s *compactBucketBatchScratch) ensurePrimaryIDs(n int) []int64 {
	if cap(s.primaryIDs) < n {
		oldLen := len(s.primaryIDs)
		next := make([]int64, n)
		copy(next, s.primaryIDs)
		for i := oldLen; i < n; i++ {
			next[i] = int64(i)
		}
		s.primaryIDs = next
		return next
	}
	oldLen := len(s.primaryIDs)
	if oldLen < n {
		s.primaryIDs = s.primaryIDs[:n]
		for i := oldLen; i < n; i++ {
			s.primaryIDs[i] = int64(i)
		}
	}
	return s.primaryIDs[:n:n]
}

func (s *compactBucketBatchScratch) ensureInt64Slab(n int) []int64 {
	if n <= 0 {
		return nil
	}
	if cap(s.int64Slab) < n {
		s.int64Slab = make([]int64, n)
	} else {
		s.int64Slab = s.int64Slab[:n]
		clear(s.int64Slab)
	}
	return s.int64Slab
}

func (s *compactBucketBatchScratch) ensureBoolSlab(n int) []bool {
	if n <= 0 {
		return nil
	}
	if cap(s.boolSlab) < n {
		s.boolSlab = make([]bool, n)
	} else {
		s.boolSlab = s.boolSlab[:n]
		clear(s.boolSlab)
	}
	return s.boolSlab
}

func ensureScratchSlice[T any](cols *[][]T, idx, n int) []T {
	if len(*cols) <= idx {
		grown := make([][]T, idx+1)
		copy(grown, *cols)
		*cols = grown
	}
	buf := (*cols)[idx]
	if cap(buf) < n {
		buf = make([]T, n)
	} else {
		buf = buf[:n]
	}
	(*cols)[idx] = buf
	return buf
}

func prepareTypedColumnPartBatchFromCompactBucketView(
	adapterOpts typedColumnAdapterOptions,
	view *compactBucketRowView,
	colFillMaxWorkers int,
) (*typedColumnAdapterPreparedBatch, bool, error) {
	return prepareTypedColumnPartBatchFromCompactBucketViewWithScratch(adapterOpts, view, colFillMaxWorkers, nil)
}

func prepareTypedColumnPartBatchFromCompactBucketViewWithScratch(
	adapterOpts typedColumnAdapterOptions,
	view *compactBucketRowView,
	colFillMaxWorkers int,
	batchScratch *compactBucketBatchScratch,
) (*typedColumnAdapterPreparedBatch, bool, error) {
	if adapterOpts.PartID == 0 {
		adapterOpts.PartID = 1
	}

	var metrics typedColumnAdapterBuildMetrics
	columns, err := typedColumnAdapterColumnsForFieldsWithOptions(adapterOpts.Fields, adapterOpts)
	if err != nil {
		return nil, false, err
	}
	for i := range columns {
		if !compactBucketTypedColumnSupportedFast(columns[i]) {
			return nil, false, nil
		}
	}
	valueIndexes := make([]int, len(columns))
	for i, column := range columns {
		idx, err := view.ValueIndex(column)
		if err != nil {
			return nil, false, err
		}
		valueIndexes[i] = idx
	}

	rowCount := view.Len()
	order := view.order
	bucket := view.bucket
	batchAllocStart := time.Now()

	borrowed := make([]bool, len(columns))
	int64Cols := 0
	if batchScratch == nil {
		int64Cols = 1 // primaryIDs
	}
	nullableBoolCols := 0
	for i, column := range columns {
		col := &bucket.cols[valueIndexes[i]]
		canBorrow := order == nil && rowCount > 0 && col.flags == nil
		switch string(column.Definition.Type) {
		case "float32":
			if canBorrow && col.spec.ValueType == ColumnStoreValueFloat32 {
				if _, err := encodeTypedColumnAdapterNativeFloat32Value(column, col.valueAt(0)); err != nil {
					return nil, false, fmt.Errorf("collections: typed-column adapter row 0 field %q: %w", column.Field.Path, err)
				}
				borrowed[i] = true
			}
		case "float64":
			if canBorrow && col.spec.ValueType == ColumnStoreValueDouble {
				if _, err := encodeTypedColumnAdapterNativeFloat64Value(column, col.valueAt(0)); err != nil {
					return nil, false, fmt.Errorf("collections: typed-column adapter row 0 field %q: %w", column.Field.Path, err)
				}
				borrowed[i] = true
			}
		case "int8":
			if canBorrow && col.spec.ValueType == ColumnStoreValueInt8 {
				borrowed[i] = true
			}
		case "uint8":
			if canBorrow && col.spec.ValueType == ColumnStoreValueUint8 {
				borrowed[i] = true
			}
		case "int16":
			if canBorrow && col.spec.ValueType == ColumnStoreValueInt16 {
				borrowed[i] = true
			}
		case "uint16":
			if canBorrow && col.spec.ValueType == ColumnStoreValueUint16 {
				borrowed[i] = true
			}
		case "int32":
			if canBorrow && col.spec.ValueType == ColumnStoreValueInt32 {
				borrowed[i] = true
			}
		case "uint32":
			if canBorrow && col.spec.ValueType == ColumnStoreValueUint32 {
				borrowed[i] = true
			}
		case "uint64":
			if canBorrow && col.spec.ValueType == ColumnStoreValueUint64 {
				borrowed[i] = true
			}
		default:
			if canBorrow && col.spec.ValueType == ColumnStoreValueInt64 && column.Field.ValueType == ColumnStoreValueInt64 {
				borrowed[i] = true
			} else {
				int64Cols++
			}
			if column.Field.Nullable {
				nullableBoolCols += 2
			}
		}
	}

	var int64Slab []int64
	var int64Holder *typedColumnInt64SlabHolder
	var boolSlab []bool
	var boolHolder *typedColumnBoolSlabHolder
	if batchScratch != nil {
		int64Slab = batchScratch.ensureInt64Slab(int64Cols * rowCount)
		boolSlab = batchScratch.ensureBoolSlab(nullableBoolCols * rowCount)
		if len(batchScratch.strColScratch) < len(columns) {
			grown := make([]compactBucketStrDictBuildScratch, len(columns))
			copy(grown, batchScratch.strColScratch)
			batchScratch.strColScratch = grown
		}
	} else {
		int64Slab, int64Holder = acquireTypedColumnBatchInt64Slab(int64Cols * rowCount)
		boolSlab, boolHolder = acquireTypedColumnBatchBoolSlab(nullableBoolCols * rowCount)
	}
	slabsOwned := false
	defer func() {
		if !slabsOwned {
			releaseTypedColumnBatchInt64Slab(int64Holder)
			releaseTypedColumnBatchBoolSlab(boolHolder)
		}
	}()
	nullableCount := nullableBoolCols / 2
	var prepared typedColumnAdapterPreparedBatch
	batch := &prepared.Batch
	batch.Rows = rowCount
	batch.Columns = make(map[string][]int64, len(columns)+1)
	batch.Nulls = make(map[string][]bool, nullableCount)
	batch.Defaults = make(map[string][]bool, nullableCount)

	int64Off := 0
	boolOff := 0
	nextInt64Slice := func() []int64 {
		if rowCount == 0 {
			return []int64{}
		}
		s := int64Slab[int64Off : int64Off+rowCount : int64Off+rowCount]
		int64Off += rowCount
		return s
	}
	nextBoolSlice := func() []bool {
		if rowCount == 0 {
			return []bool{}
		}
		s := boolSlab[boolOff : boolOff+rowCount : boolOff+rowCount]
		boolOff += rowCount
		return s
	}
	if batchScratch != nil {
		if rowCount == 0 {
			batch.Columns[typedColumnAdapterPrimaryIDColumn] = []int64{}
		} else {
			batch.Columns[typedColumnAdapterPrimaryIDColumn] = batchScratch.ensurePrimaryIDs(rowCount)
		}
	} else {
		primaryIDs := nextInt64Slice()
		batch.Columns[typedColumnAdapterPrimaryIDColumn] = primaryIDs
		for i := 0; i < rowCount; i++ {
			primaryIDs[i] = int64(i)
		}
	}

	var i8Slot, u8Slot, i16Slot, u16Slot, i32Slot, u32Slot, u64Slot, f32Slot, f64Slot int
	for i, column := range columns {
		col := &bucket.cols[valueIndexes[i]]
		colName := column.Definition.Name
		switch string(column.Definition.Type) {
		case "float32":
			if batch.Float32Columns == nil {
				batch.Float32Columns = make(map[string][]float32)
			}
			if borrowed[i] {
				batch.Float32Columns[colName] = col.f32[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Float32Columns[colName] = ensureScratchSlice(&batchScratch.f32Cols, f32Slot, rowCount)
				f32Slot++
			} else {
				batch.Float32Columns[colName] = make([]float32, rowCount)
			}
		case "float64":
			if batch.Float64Columns == nil {
				batch.Float64Columns = make(map[string][]float64)
			}
			if borrowed[i] {
				batch.Float64Columns[colName] = col.f64[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Float64Columns[colName] = ensureScratchSlice(&batchScratch.f64Cols, f64Slot, rowCount)
				f64Slot++
			} else {
				batch.Float64Columns[colName] = make([]float64, rowCount)
			}
		case "int8":
			if batch.Int8Columns == nil {
				batch.Int8Columns = make(map[string][]int8)
			}
			if borrowed[i] {
				batch.Int8Columns[colName] = col.i8[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Int8Columns[colName] = ensureScratchSlice(&batchScratch.i8Cols, i8Slot, rowCount)
				i8Slot++
			} else {
				batch.Int8Columns[colName] = make([]int8, rowCount)
			}
		case "uint8":
			if batch.Uint8Columns == nil {
				batch.Uint8Columns = make(map[string][]uint8)
			}
			if borrowed[i] {
				batch.Uint8Columns[colName] = col.u8[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Uint8Columns[colName] = ensureScratchSlice(&batchScratch.u8Cols, u8Slot, rowCount)
				u8Slot++
			} else {
				batch.Uint8Columns[colName] = make([]uint8, rowCount)
			}
		case "int16":
			if batch.Int16Columns == nil {
				batch.Int16Columns = make(map[string][]int16)
			}
			if borrowed[i] {
				batch.Int16Columns[colName] = col.i16[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Int16Columns[colName] = ensureScratchSlice(&batchScratch.i16Cols, i16Slot, rowCount)
				i16Slot++
			} else {
				batch.Int16Columns[colName] = make([]int16, rowCount)
			}
		case "uint16":
			if batch.Uint16Columns == nil {
				batch.Uint16Columns = make(map[string][]uint16)
			}
			if borrowed[i] {
				batch.Uint16Columns[colName] = col.u16[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Uint16Columns[colName] = ensureScratchSlice(&batchScratch.u16Cols, u16Slot, rowCount)
				u16Slot++
			} else {
				batch.Uint16Columns[colName] = make([]uint16, rowCount)
			}
		case "int32":
			if batch.Int32Columns == nil {
				batch.Int32Columns = make(map[string][]int32)
			}
			if borrowed[i] {
				batch.Int32Columns[colName] = col.i32[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Int32Columns[colName] = ensureScratchSlice(&batchScratch.i32Cols, i32Slot, rowCount)
				i32Slot++
			} else {
				batch.Int32Columns[colName] = make([]int32, rowCount)
			}
		case "uint32":
			if batch.Uint32Columns == nil {
				batch.Uint32Columns = make(map[string][]uint32)
			}
			if borrowed[i] {
				batch.Uint32Columns[colName] = col.u32[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Uint32Columns[colName] = ensureScratchSlice(&batchScratch.u32Cols, u32Slot, rowCount)
				u32Slot++
			} else {
				batch.Uint32Columns[colName] = make([]uint32, rowCount)
			}
		case "uint64":
			if batch.Uint64Columns == nil {
				batch.Uint64Columns = make(map[string][]uint64)
			}
			if borrowed[i] {
				batch.Uint64Columns[colName] = col.u64[:rowCount:rowCount]
			} else if batchScratch != nil {
				batch.Uint64Columns[colName] = ensureScratchSlice(&batchScratch.u64Cols, u64Slot, rowCount)
				u64Slot++
			} else {
				batch.Uint64Columns[colName] = make([]uint64, rowCount)
			}
		default:
			if borrowed[i] {
				batch.Columns[colName] = col.i64[:rowCount:rowCount]
			} else {
				batch.Columns[colName] = nextInt64Slice()
			}
			if column.Field.Nullable {
				batch.Nulls[colName] = nextBoolSlice()
				batch.Defaults[colName] = nextBoolSlice()
			}
		}
	}
	metrics.BatchAllocation += time.Since(batchAllocStart)

	batchFillStart := time.Now()

	fillOneColumn := func(columnIdx int) error {
		if borrowed[columnIdx] {
			return nil
		}
		column := columns[columnIdx]
		col := &bucket.cols[valueIndexes[columnIdx]]
		colName := column.Definition.Name
		srcFlags := col.flags

		switch string(column.Definition.Type) {
		case "float32":
			dst := batch.Float32Columns[colName]
			if rowCount == 0 {
				return nil
			}
			if col.spec.ValueType == ColumnStoreValueFloat32 && srcFlags == nil {
				firstRow := 0
				if order != nil {
					firstRow = int(order[0])
				}
				if _, err := encodeTypedColumnAdapterNativeFloat32Value(column, col.valueAt(firstRow)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row 0 field %q: %w", column.Field.Path, err)
				}
				src := col.f32
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				encoded, err := encodeTypedColumnAdapterNativeFloat32Value(column, col.valueAt(r))
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
				dst[i] = encoded
			}
		case "float64":
			dst := batch.Float64Columns[colName]
			if rowCount == 0 {
				return nil
			}
			if col.spec.ValueType == ColumnStoreValueDouble && srcFlags == nil {
				firstRow := 0
				if order != nil {
					firstRow = int(order[0])
				}
				if _, err := encodeTypedColumnAdapterNativeFloat64Value(column, col.valueAt(firstRow)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row 0 field %q: %w", column.Field.Path, err)
				}
				src := col.f64
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				encoded, err := encodeTypedColumnAdapterNativeFloat64Value(column, col.valueAt(r))
				if err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
				dst[i] = encoded
			}
		case "int8":
			if col.spec.ValueType == ColumnStoreValueInt8 && srcFlags == nil {
				dst := batch.Int8Columns[colName]
				src := col.i8
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "int16":
			if col.spec.ValueType == ColumnStoreValueInt16 && srcFlags == nil {
				dst := batch.Int16Columns[colName]
				src := col.i16
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "int32":
			if col.spec.ValueType == ColumnStoreValueInt32 && srcFlags == nil {
				dst := batch.Int32Columns[colName]
				src := col.i32
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "uint8":
			if col.spec.ValueType == ColumnStoreValueUint8 && srcFlags == nil {
				dst := batch.Uint8Columns[colName]
				src := col.u8
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "uint16":
			if col.spec.ValueType == ColumnStoreValueUint16 && srcFlags == nil {
				dst := batch.Uint16Columns[colName]
				src := col.u16
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "uint32":
			if col.spec.ValueType == ColumnStoreValueUint32 && srcFlags == nil {
				dst := batch.Uint32Columns[colName]
				src := col.u32
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		case "uint64":
			if col.spec.ValueType == ColumnStoreValueUint64 && srcFlags == nil {
				dst := batch.Uint64Columns[colName]
				src := col.u64
				if order == nil {
					copy(dst, src[:rowCount])
				} else {
					for i, r := range order {
						dst[i] = src[r]
					}
				}
				return nil
			}
			for i := 0; i < rowCount; i++ {
				r := i
				if order != nil {
					r = int(order[i])
				}
				if err := encodeTypedColumnAdapterPrimitiveScalarValue(batch, i, column, col.valueAt(r)); err != nil {
					return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
				}
			}
		default:
			dst := batch.Columns[colName]
			if typedColumnAdapterFusedStringDictionaryColumn(column) && col.spec.ValueType == ColumnStoreValueString {
				srcCodes := col.codes
				dictCount := col.strDict.count()
				if !column.Field.Nullable && srcFlags != nil {
					for i := 0; i < rowCount; i++ {
						r := i
						if order != nil {
							r = int(order[i])
						}
						if srcFlags[r] != compactFlagPresent {
							return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, validateTypedColumnAdapterDeclaredValue(column, col.valueAt(r)))
						}
					}
				}
				var sc *compactBucketStrDictBuildScratch
				if batchScratch != nil {
					sc = &batchScratch.strColScratch[columnIdx]
				}
				var used []bool
				if sc != nil {
					if cap(sc.used) < dictCount {
						sc.used = make([]bool, dictCount)
					} else {
						sc.used = sc.used[:dictCount]
						clear(sc.used)
					}
					used = sc.used
				} else {
					used = make([]bool, dictCount)
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							used[srcCodes[i]] = true
						}
					} else {
						for _, r := range order {
							used[srcCodes[r]] = true
						}
					}
				} else if order == nil {
					for i := 0; i < rowCount; i++ {
						if srcFlags[i] == compactFlagPresent {
							used[srcCodes[i]] = true
						}
					}
				} else {
					for _, r := range order {
						if srcFlags[r] == compactFlagPresent {
							used[srcCodes[r]] = true
						}
					}
				}
				var usedCodes []uint32
				if sc != nil {
					usedCodes = sc.usedCodes[:0]
					if cap(usedCodes) < dictCount {
						usedCodes = make([]uint32, 0, dictCount)
					}
				} else {
					usedCodes = make([]uint32, 0, dictCount)
				}
				for code, ok := range used {
					if ok {
						usedCodes = append(usedCodes, uint32(code))
					}
				}
				if sc != nil {
					sc.usedCodes = usedCodes
				}
				arena := col.strDict.arena
				offsets := col.strDict.offsets
				var sortEntriesPtr *[]compactDictSortEntry
				if sc != nil {
					sortEntriesPtr = &sc.sortEntries
				}
				sortCompactDictCodes(usedCodes, arena, offsets, sortEntriesPtr)

				// Pack all used strings into one contiguous immutable string so Go
				// allocates 1 heap object per column dictionary instead of one per string.
				var totalBytes int
				for _, bc := range usedCodes {
					totalBytes += int(offsets[bc+1] - offsets[bc])
				}
				var packedBytes []byte
				if sc != nil {
					if cap(sc.packedBytes) < totalBytes {
						sc.packedBytes = make([]byte, totalBytes)
					} else {
						sc.packedBytes = sc.packedBytes[:totalBytes]
					}
					packedBytes = sc.packedBytes
				} else {
					packedBytes = make([]byte, totalBytes)
				}
				var packedLens []uint32
				if sc != nil {
					if cap(sc.packedLens) < len(usedCodes) {
						sc.packedLens = make([]uint32, len(usedCodes))
					} else {
						sc.packedLens = sc.packedLens[:len(usedCodes)]
					}
					packedLens = sc.packedLens
				} else {
					packedLens = make([]uint32, len(usedCodes))
				}
				var bucketToFinal []int64
				if sc != nil {
					if cap(sc.bucketToFinal) < dictCount {
						sc.bucketToFinal = make([]int64, dictCount)
					} else {
						sc.bucketToFinal = sc.bucketToFinal[:dictCount]
					}
					bucketToFinal = sc.bucketToFinal
				} else {
					bucketToFinal = make([]int64, dictCount)
				}
				packPos := 0
				for finalCode, bucketCode := range usedCodes {
					sb := arena[offsets[bucketCode]:offsets[bucketCode+1]]
					copy(packedBytes[packPos:], sb)
					packPos += len(sb)
					packedLens[finalCode] = uint32(len(sb))
					bucketToFinal[bucketCode] = int64(finalCode)
				}
				arenaStr := string(packedBytes)
				mode := typedColumnAdapterBuildDictionaryModeForColumn(adapterOpts, colName)
				needValuesByCode := mode.ValuesByCode || mode.Reverse
				var sortedValues []string
				if needValuesByCode {
					sortedValues = make([]string, len(usedCodes))
				}
				dict := make(map[string]int64, len(usedCodes))
				strPos := 0
				for finalCode, ln := range packedLens {
					s := arenaStr[strPos : strPos+int(ln)]
					strPos += int(ln)
					dict[s] = int64(finalCode)
					if needValuesByCode {
						sortedValues[finalCode] = s
					}
				}
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = bucketToFinal[srcCodes[i]]
							}
						} else {
							for i, r := range order {
								dst[i] = bucketToFinal[srcCodes[r]]
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = bucketToFinal[srcCodes[i]]
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = bucketToFinal[srcCodes[r]]
							}
						}
					}
				} else {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = bucketToFinal[srcCodes[i]]
						}
					} else {
						for i, r := range order {
							dst[i] = bucketToFinal[srcCodes[r]]
						}
					}
				}
				columns[columnIdx].Dictionary = dict
				if mode.Reverse {
					reverse := make(map[int64]string, len(sortedValues))
					for code, val := range sortedValues {
						reverse[int64(code)] = val
					}
					columns[columnIdx].ReverseDictionary = reverse
				}
				if mode.ValuesByCode {
					columns[columnIdx].DictionaryValuesByCode = sortedValues
				}
				columns[columnIdx].Definition.Cardinality = uint32(len(dict))
				return nil
			}

			if col.spec.ValueType == ColumnStoreValueInt64 && column.Field.ValueType == ColumnStoreValueInt64 {
				src := col.i64
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							copy(dst, src[:rowCount])
						} else {
							for i, r := range order {
								dst[i] = src[r]
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = src[i]
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = src[r]
							}
						}
					}
					return nil
				}
				if srcFlags == nil {
					if order == nil {
						copy(dst, src[:rowCount])
					} else {
						for i, r := range order {
							dst[i] = src[r]
						}
					}
					return nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueBool && column.Field.ValueType == ColumnStoreValueBool {
				src := col.bools
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								if src[i] {
									dst[i] = 1
								}
							}
						} else {
							for i, r := range order {
								if src[r] {
									dst[i] = 1
								}
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								if src[i] {
									dst[i] = 1
								}
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								if src[r] {
									dst[i] = 1
								}
							}
						}
					}
					return nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							if src[i] {
								dst[i] = 1
							}
						}
					} else {
						for i, r := range order {
							if src[r] {
								dst[i] = 1
							}
						}
					}
					return nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueDouble && column.Field.ValueType == ColumnStoreValueDouble {
				src := col.f64
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = int64(math.Float64bits(src[i]))
							}
						} else {
							for i, r := range order {
								dst[i] = int64(math.Float64bits(src[r]))
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = int64(math.Float64bits(src[i]))
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = int64(math.Float64bits(src[r]))
							}
						}
					}
					return nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = int64(math.Float64bits(src[i]))
						}
					} else {
						for i, r := range order {
							dst[i] = int64(math.Float64bits(src[r]))
						}
					}
					return nil
				}
			}

			if col.spec.ValueType == ColumnStoreValueFloat32 && column.Field.ValueType == ColumnStoreValueFloat32 {
				src := col.f32
				if column.Field.Nullable {
					nulls := batch.Nulls[colName]
					defaults := batch.Defaults[colName]
					if srcFlags == nil {
						if order == nil {
							for i := 0; i < rowCount; i++ {
								dst[i] = int64(math.Float32bits(src[i]))
							}
						} else {
							for i, r := range order {
								dst[i] = int64(math.Float32bits(src[r]))
							}
						}
					} else if order == nil {
						for i := 0; i < rowCount; i++ {
							switch srcFlags[i] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = int64(math.Float32bits(src[i]))
							}
						}
					} else {
						for i, r := range order {
							switch srcFlags[r] {
							case compactFlagMissing:
								defaults[i] = true
							case compactFlagNull:
								nulls[i] = true
							default:
								dst[i] = int64(math.Float32bits(src[r]))
							}
						}
					}
					return nil
				}
				if srcFlags == nil {
					if order == nil {
						for i := 0; i < rowCount; i++ {
							dst[i] = int64(math.Float32bits(src[i]))
						}
					} else {
						for i, r := range order {
							dst[i] = int64(math.Float32bits(src[r]))
						}
					}
					return nil
				}
			}

			// Fallback for any remaining scalar column types or non-nullable null error paths.
			if column.Field.Nullable {
				nulls := batch.Nulls[colName]
				defaults := batch.Defaults[colName]
				for i := 0; i < rowCount; i++ {
					r := i
					if order != nil {
						r = int(order[i])
					}
					encoded, isNull, isDefault, err := encodeTypedColumnAdapterScalarValue(column, col.valueAt(r))
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
					}
					dst[i] = encoded
					nulls[i] = isNull
					defaults[i] = isDefault
				}
			} else {
				for i := 0; i < rowCount; i++ {
					r := i
					if order != nil {
						r = int(order[i])
					}
					encoded, err := encodeTypedColumnAdapterValue(column, col.valueAt(r))
					if err != nil {
						return fmt.Errorf("collections: typed-column adapter row %d field %q: %w", i, column.Field.Path, err)
					}
					dst[i] = encoded
				}
			}
		}
		return nil
	}

	fillWorkers := colFillMaxWorkers
	if fillWorkers <= 0 {
		fillWorkers = runtime.GOMAXPROCS(0)
	}
	if fillWorkers > len(columns) {
		fillWorkers = len(columns)
	}
	if len(columns) > 1 && rowCount >= 1024 && fillWorkers > 1 {
		errs := make([]error, len(columns))
		var nextCol atomic.Int64
		var wg sync.WaitGroup
		wg.Add(fillWorkers)
		for w := 0; w < fillWorkers; w++ {
			go func() {
				defer wg.Done()
				for {
					colIdx := int(nextCol.Add(1) - 1)
					if colIdx >= len(columns) {
						return
					}
					errs[colIdx] = fillOneColumn(colIdx)
				}
			}()
		}
		wg.Wait()
		for i := range columns {
			if errs[i] != nil {
				return nil, false, errs[i]
			}
		}
	} else {
		for columnIdx := range columns {
			if err := fillOneColumn(columnIdx); err != nil {
				return nil, false, err
			}
		}
	}
	metrics.BatchFill += time.Since(batchFillStart)

	// PartID belongs to the later ordered publication, not to this token.
	adapterOpts.PartID = 0
	slabsOwned = true
	prepared.Options = adapterOpts
	prepared.Columns = columns
	prepared.Metrics = metrics
	prepared.pooledInt64Holder = int64Holder
	prepared.pooledBoolHolder = boolHolder
	return &prepared, true, nil
}

func (c *Collection) prepareColumnStoreCompactionAssetsFromCompactBucket(
	state columnStoreCompactionState,
	cfg ColumnStoreConfig,
	allowCompactionZSTD bool,
	aggregateMetadataMaxWorkers int,
	view *compactBucketRowView,
) (ColumnPublishPreparedAssets, error) {
	return c.prepareColumnStoreCompactionAssetsFromCompactBucketWithScratch(state, cfg, allowCompactionZSTD, aggregateMetadataMaxWorkers, view, nil)
}

func (c *Collection) prepareColumnStoreCompactionAssetsFromCompactBucketWithScratch(
	state columnStoreCompactionState,
	cfg ColumnStoreConfig,
	allowCompactionZSTD bool,
	aggregateMetadataMaxWorkers int,
	view *compactBucketRowView,
	batchScratch *compactBucketBatchScratch,
) (ColumnPublishPreparedAssets, error) {
	n := view.Len()
	prepared := ColumnPublishPreparedAssets{RowCount: n}
	if n == 0 {
		return prepared, nil
	}
	if len(cfg.AggregateMetadata) > 0 || len(view.rowAssetIdx) > 0 {
		rows, slabs := view.materializeDeclaredRows()
		defer releaseColumnDeclaredValueSlabs(slabs)
		return c.prepareColumnStoreCompactionAssetsWithConfigAndWorkers(state, cfg, allowCompactionZSTD, aggregateMetadataMaxWorkers, rows)
	}
	var preparedTypedBatch *typedColumnAdapterPreparedBatch
	if columnStoreHasTypedColumnPartOwners(cfg) {
		fields := columnStoreTypedColumnPartFields(cfg)
		if len(fields) > 0 {
			sortKey, err := typedColumnPartPublicationSortKey(cfg, fields)
			if err != nil {
				return ColumnPublishPreparedAssets{}, err
			}
			adapterOpts, err := typedColumnPublicationAdapterOptionsFromConfigWithCompactionZSTD(cfg, typedColumnPartAssetPartID, fields, sortKey, allowCompactionZSTD)
			if err != nil {
				return ColumnPublishPreparedAssets{}, err
			}
			adapterOpts.DictionaryModes = typedColumnPublicationDictionaryModes(fields)
			var usedFast bool
			preparedTypedBatch, usedFast, err = prepareTypedColumnPartBatchFromCompactBucketViewWithScratch(
				adapterOpts,
				view,
				aggregateMetadataMaxWorkers,
				batchScratch,
			)
			if err != nil {
				return ColumnPublishPreparedAssets{}, err
			}
			if !usedFast {
				preparedTypedBatch, err = prepareTypedColumnPartBatchFromSourceWithOptionsValidatorAndCompactionZSTD(
					cfg,
					typedColumnPartAssetPartID,
					view,
					nil,
					allowCompactionZSTD,
				)
				if err != nil {
					return ColumnPublishPreparedAssets{}, err
				}
			}
			if preparedTypedBatch != nil {
				defer preparedTypedBatch.release()
			}
		}
	}
	generation := uint64(1)
	if cfg.ActiveManifest != nil {
		generation = cfg.ActiveManifest.Generation + 1
	}
	input := columnWritePublishInput{
		allowCompactionZSTD: allowCompactionZSTD,
		meta:                state.meta,
		operation:           ColumnPublishOperationInsert,
		rows:                n,
		preparedTypedBatch:  preparedTypedBatch,
	}
	hookInput := ColumnPublishAssetPrepareInput{
		Collection:        state.meta.Name,
		ColumnStore:       cfg,
		Operation:         ColumnPublishOperationInsert,
		AppliedCommandLSN: cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:   cfg.ActiveManifest,
	}
	return (columnPhysicalAssetBuildContext{
		rootDir:      c.db.ColumnAssetRootDir(),
		registry:     c.db.StableResourceIdentityPinRegistry(),
		singleOutput: ordinaryColumnStableAuthorityEnabled(),
	}).prepareRows(prepared, input, hookInput, nil, view, view, generation, columnPhysicalRowAssetPartID+input.partIDOffset, typedColumnPartAssetPartID)
}

func (c *Collection) columnStoreCompactGlobalSortMerge(
	ctx context.Context,
	state columnStoreCompactionState,
	opts ColumnStoreCompactOptions,
	initialStats ColumnStoreCompactStats,
	closeStatePtr *func(),
) (ColumnStoreCompactStats, bool, error) {
	stats := initialStats
	if !columnStoreHasTypedColumnPartOwners(state.cfg) {
		return stats, false, nil
	}
	// Decline unencrypted disk-spill global sort-merge when column-asset
	// encryption at rest is enabled so plaintext rows are never spilled to disk.
	if columnAssetCipherForRoot(c.db.ColumnAssetRootDir()) != nil {
		return stats, false, nil
	}
	typedFields := columnStoreTypedColumnPartFields(state.cfg)
	if len(typedFields) == 0 {
		return stats, false, nil
	}
	sortKey, err := typedColumnPartPublicationSortKey(state.cfg, typedFields)
	if err != nil || len(sortKey) == 0 {
		return stats, false, err
	}

	// Collect all active insert-only generations and verify no mutations exist.
	genRows := make(map[uint64]int)
	for _, rec := range state.records {
		if !bytes.HasPrefix(rec.key, columnManifestPartRecordPrefixBytes) {
			continue
		}
		part, err := decodeColumnManifestPartRecord(rec.value)
		if err != nil {
			return stats, false, err
		}
		if part.PartRole == ColumnManifestPartRoleTombstone || part.PartRole == ColumnManifestPartRoleDelta {
			return stats, false, nil
		}
		if part.AssetRef.Kind == ColumnAssetKindTCS1PartImage && part.Rows > 0 {
			genRows[part.AssetRef.Generation] += part.Rows
		}
	}
	gens := make([]uint64, 0, len(genRows))
	totalRows := 0
	for gen, rows := range genRows {
		gens = append(gens, gen)
		totalRows += rows
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i] < gens[j] })
	stats.PartsBefore = len(gens)
	stats.PartsAfter = len(gens)

	if len(gens) == 0 || totalRows == 0 {
		return stats, true, nil
	}
	isAutoTarget := opts.TypedColumnCompression == ColumnStoreTypedColumnCompressionAuto
	forceRecompress := (opts.TypedColumnCompression != "" && opts.TypedColumnCompression != state.cfg.TypedColumnCompression) || isAutoTarget
	if len(gens) == 1 && forceRecompress && isAutoTarget {
		prepCfg := state.cfg.copy()
		applyCompactionTypedColumnCompressionOverride(&prepCfg, opts.TypedColumnCompression)
		wantAutoProfile, err := resolveCompactionAutoCodecProfile(prepCfg)
		if err != nil {
			return stats, true, err
		}
		need, err := c.typedColumnPartNeedsAutoRecompress(state, opts.ReadIntegrity, gens[0], wantAutoProfile)
		if err != nil {
			return stats, true, err
		}
		forceRecompress = need
	}
	if len(gens) == 1 && !forceRecompress {
		return stats, true, nil
	}

	targetRows := opts.TargetMergedPartRows
	if targetRows <= 0 {
		targetRows = DefaultTargetMergedPartRows
	}
	numBuckets := (totalRows + targetRows - 1) / targetRows
	if numBuckets < 1 {
		numBuckets = 1
	}
	if numBuckets > globalSortMaxSpillBuckets {
		numBuckets = globalSortMaxSpillBuckets
	}

	view, err := c.prepareColumnPhysicalScanSnapshotViewAtSnapshotWithSidecars(
		state.snap,
		state.catalog,
		state.meta.Name,
		state.baseRoot,
		state.cfg,
		true,
		columnManifestScanNoSidecars(),
	)
	if err != nil {
		return stats, true, err
	}
	typedRefsByGen, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return stats, true, err
	}
	if err := validateTypedColumnMultipartAssetPairing(typedRefsByGen, view.AssetRefs); err != nil {
		return stats, true, err
	}

	colRoutes, expectedRowCols, expectedTypedCols, err := state.buildInsertOnlyColumnRoutes()
	if err != nil {
		return stats, true, err
	}
	if expectedTypedCols == 0 {
		return stats, false, nil
	}

	// Build sort-key column lookups (in typedFields and in state.cfg.Columns).
	sortDirs := make([]ColumnSortDirection, len(sortKey))
	sortNames := make([]string, len(sortKey))
	sortColIdxInAll := make([]int, len(sortKey))
	sortColIdxInTyped := make([]int, len(sortKey))
	sortFields := make([]TypedStorageField, len(sortKey))
	colIdxByName := make(map[string]int, len(state.cfg.Columns))
	for i, col := range state.cfg.Columns {
		colIdxByName[col.Name] = i
	}
	typedIdxByName := make(map[string]int, len(typedFields))
	for i, f := range typedFields {
		typedIdxByName[f.Name] = i
	}
	for i, sk := range sortKey {
		sortDirs[i] = sk.effectiveDirection()
		sortNames[i] = sk.Column
		allIdx, ok := colIdxByName[sk.Column]
		if !ok {
			return stats, false, nil
		}
		tIdx, ok := typedIdxByName[sk.Column]
		if !ok {
			return stats, false, nil
		}
		sortColIdxInAll[i] = allIdx
		sortColIdxInTyped[i] = tIdx
		sortFields[i] = typedFields[tIdx]
	}

	rowAssetIdx := make([]int, 0, expectedRowCols)
	for i, route := range colRoutes {
		if !route.isTyped {
			rowAssetIdx = append(rowAssetIdx, i)
		}
	}

	// --- Phase 1: Lightweight quantile sampling over SortKey columns only ---
	var splitters [][]globalSortKeyAtom
	if numBuckets > 1 {
		splitters, err = c.sampleGlobalSortSplitters(
			ctx, state, view, typedRefsByGen, typedFields, sortNames, sortFields, sortDirs, numBuckets, opts.ReadIntegrity, opts.GlobalSortMergeMemoryBudgetBytes,
		)
		if err != nil {
			return stats, true, err
		}
	}
	bucketCount := len(splitters) + 1

	// --- Phase 2: Parallel single-pass partition-and-spill ---
	spillParent := os.TempDir()
	if rootDir := c.db.ColumnAssetRootDir(); rootDir != "" {
		if parent := filepath.Dir(rootDir); parent != "" {
			if info, statErr := os.Stat(parent); statErr == nil && info.IsDir() {
				spillParent = parent
			}
		}
	}
	spillDir, err := os.MkdirTemp(spillParent, ".treedb-compact-spill-*")
	if err != nil {
		return stats, true, fmt.Errorf("collections: global sort-merge create spill dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(spillDir) }()

	writers := make([]*globalSortSpillBucketWriter, bucketCount)
	closeAllWriters := func() {
		for _, w := range writers {
			if w != nil {
				_ = w.close()
			}
		}
	}
	defer closeAllWriters()
	for b := 0; b < bucketCount; b++ {
		p := filepath.Join(spillDir, fmt.Sprintf("bucket_%04d.spill", b))
		fh, err := os.Create(p)
		if err != nil {
			return stats, true, fmt.Errorf("collections: global sort-merge create spill file: %w", err)
		}
		writers[b] = &globalSortSpillBucketWriter{
			path: p,
			file: fh,
			bw:   bufio.NewWriterSize(fh, globalSortSpillBufBytes),
		}
	}

	physBytesRead, err := c.partitionInsertOnlyPartsToSpill(
		ctx,
		state,
		view,
		typedRefsByGen,
		colRoutes,
		expectedRowCols,
		typedFields,
		sortColIdxInTyped,
		sortDirs,
		splitters,
		writers,
		opts.ReadIntegrity,
		opts.GlobalSortMergeMemoryBudgetBytes,
	)
	if err != nil {
		return stats, true, err
	}
	for _, w := range writers {
		if err := w.close(); err != nil {
			return stats, true, fmt.Errorf("collections: global sort-merge flush spill file: %w", err)
		}
	}

	// --- Phase 3: Parallel bounded bucket sort-and-emit + atomic publish ---
	type wavePreparedItem struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		rows                int
		locator             columnPrimaryRowLocatorWaveWindow
	}
	type bucketPartResult struct {
		prepared            ColumnPublishPreparedAssets
		ownedCleanupTargets []unpublishedRebuildOwnedSegmentTarget
		rows                int
		targetGen           uint64
		locator             columnPrimaryRowLocatorWaveWindow
		rangeCandidate      bool
		rangeValue          columnPrimaryRowLocatorRange
		firstKey            []byte
		lastKey             []byte
	}
	bucketResults := make([][]bucketPartResult, bucketCount)
	var waveItems []wavePreparedItem
	var waveLocators []columnPrimaryRowLocatorWaveWindow
	var mergedStableResources *rootpublication.StableResourceSet

	releaseWaveStable := func() {
		if mergedStableResources != nil {
			mergedStableResources.Release()
			mergedStableResources = nil
		}
		for i := range waveItems {
			if waveItems[i].prepared.stableResources != nil {
				waveItems[i].prepared.stableResources.Release()
				waveItems[i].prepared.stableResources = nil
			}
		}
		for b := range bucketResults {
			for i := range bucketResults[b] {
				if bucketResults[b][i].prepared.stableResources != nil {
					bucketResults[b][i].prepared.stableResources.Release()
					bucketResults[b][i].prepared.stableResources = nil
				}
			}
		}
	}
	cleanupWave := func(baseErr error) error {
		releaseWaveStable()
		var cleanupErrs []error
		if baseErr != nil {
			cleanupErrs = append(cleanupErrs, baseErr)
		}
		var legacyAssets []ColumnPreparedAsset
		var ownedTargets []unpublishedRebuildOwnedSegmentTarget
		for i := range waveItems {
			if !waveItems[i].prepared.stableResourcesRequired {
				if len(waveItems[i].prepared.Assets) > 0 {
					legacyAssets = append(legacyAssets, waveItems[i].prepared.Assets...)
				}
			} else if len(waveItems[i].ownedCleanupTargets) > 0 {
				ownedTargets = append(ownedTargets, waveItems[i].ownedCleanupTargets...)
			}
		}
		for b := range bucketResults {
			for i := range bucketResults[b] {
				if !bucketResults[b][i].prepared.stableResourcesRequired {
					if len(bucketResults[b][i].prepared.Assets) > 0 {
						legacyAssets = append(legacyAssets, bucketResults[b][i].prepared.Assets...)
					}
				} else if len(bucketResults[b][i].ownedCleanupTargets) > 0 {
					ownedTargets = append(ownedTargets, bucketResults[b][i].ownedCleanupTargets...)
				}
			}
		}
		if len(legacyAssets) > 0 {
			if cerr := cleanupColumnPreparedAssets(c.db.ColumnAssetRootDir(), legacyAssets); cerr != nil {
				cleanupErrs = append(cleanupErrs, cerr)
			}
		}
		if len(ownedTargets) > 0 {
			if cerr := c.deleteUnpublishedCompactionOwnedSegments(ownedTargets); cerr != nil {
				cleanupErrs = append(cleanupErrs, cerr)
			}
		}
		return errors.Join(cleanupErrs...)
	}

	allGenSet := make(map[uint64]struct{}, len(gens))
	for _, g := range gens {
		allGenSet[g] = struct{}{}
	}
	omitPK := columnStoreOmitPrimaryKeyIndex(state.meta)
	allowRange := columnMetaAllowsRangeLocators(state.meta)
	locatorRootName := collectionColumnRowLocatorRootName(state.meta.Name)
	locatorRoots := state.catalog.rootStack(locatorRootName)

	splitThreshold := (targetRows * 3) / 2
	if splitThreshold < targetRows+1 {
		splitThreshold = targetRows + 1
	}

	nonEmptyBuckets := make([]int, 0, bucketCount)
	for b := 0; b < bucketCount; b++ {
		if writers[b].rows == 0 {
			_ = os.Remove(writers[b].path)
			continue
		}
		nonEmptyBuckets = append(nonEmptyBuckets, b)
	}
	if len(nonEmptyBuckets) == 0 {
		return stats, true, nil
	}

	bucketWorkers, perWorkerBudget := resolveGlobalSortMergeBucketWorkersAndBudget(opts.GlobalSortMergeMemoryBudgetBytes, len(nonEmptyBuckets))
	aggMaxWorkers := 0
	if bucketWorkers > 1 {
		aggMaxWorkers = runtime.GOMAXPROCS(0) / bucketWorkers
		if aggMaxWorkers < 1 {
			aggMaxWorkers = 1
		}
		// Schedule largest buckets first (LPT) so skewed buckets do not create
		// a single-core tail straggler; final assembly still flattens 0..bucketCount-1.
		sort.Slice(nonEmptyBuckets, func(i, j int) bool {
			bi, bj := nonEmptyBuckets[i], nonEmptyBuckets[j]
			if writers[bi].rows != writers[bj].rows {
				return writers[bi].rows > writers[bj].rows
			}
			return bi < bj
		})
	}

	var nextTargetGen atomic.Uint64
	nextTargetGen.Store(state.manifest.Generation)
	var locatorCheckMu sync.Mutex

	emitPartForBucket := func(workCtx context.Context, bucketIdx int) func(*compactBucketRowView, *compactBucketBatchScratch) error {
		return func(rowView *compactBucketRowView, batchScratch *compactBucketBatchScratch) error {
			if err := workCtx.Err(); err != nil {
				return err
			}
			partRows := rowView.Len()
			if partRows == 0 {
				return nil
			}
			targetGen := nextTargetGen.Add(1)
			prepCfg := state.cfg.copy()
			prevIdentity := ColumnManifestIdentity{Generation: targetGen - 1}
			prepCfg.ActiveManifest = &prevIdentity
			allowCompactionZSTD := applyCompactionTypedColumnCompressionOverride(&prepCfg, opts.TypedColumnCompression)
			prepared, err := c.prepareColumnStoreCompactionAssetsFromCompactBucketWithScratch(state, prepCfg, allowCompactionZSTD, aggMaxWorkers, rowView, batchScratch)
			if err != nil {
				return err
			}
			ownedTargets := collectUnpublishedRebuildOwnedSegmentTargets(c.db.ColumnAssetRootDir(), &prepared)
			// Attach prepared assets immediately so unified post-wave cleanup
			// releases stableResources and unlinks unpublished owned segments on
			// any downstream validation, locator, hook, or sibling-worker error.
			resIdx := len(bucketResults[bucketIdx])
			bucketResults[bucketIdx] = append(bucketResults[bucketIdx], bucketPartResult{
				prepared:            prepared,
				ownedCleanupTargets: ownedTargets,
				rows:                partRows,
				targetGen:           targetGen,
			})
			if prepared.stableResourcesRequired || prepared.stableResources != nil {
				if err := validateStableColumnResourcesMatchPrepared(prepared.Assets, prepared.stableResources); err != nil {
					return err
				}
			}

			if !omitPK {
				var totalIDBytes int
				for i := 0; i < partRows; i++ {
					totalIDBytes += len(rowView.bucket.idAt(rowView.rawRow(i)))
				}
				idSlab := make([]byte, totalIDBytes)
				locatorDocs := make([]columnWriteDocument, partRows)
				idPos := 0
				for i := 0; i < partRows; i++ {
					srcID := rowView.bucket.idAt(rowView.rawRow(i))
					copy(idSlab[idPos:], srcID)
					locatorDocs[i].ID = idSlab[idPos : idPos+len(srcID) : idPos+len(srcID)]
					idPos += len(srcID)
				}
				locWin := columnPrimaryRowLocatorWaveWindow{
					generation:        targetGen,
					appliedCommandLSN: state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
				}
				rangeCandidate := false
				var rangeVal columnPrimaryRowLocatorRange
				var firstKey, lastKey []byte
				if allowRange {
					winPlan := ColumnPublishPlan{
						Operation:             ColumnPublishOperationInsert,
						AppliedCommandLSN:     state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
						UpdatedActiveManifest: ColumnManifestIdentity{Generation: targetGen},
						Rows:                  partRows,
					}
					if r, fk, lk, ok := detectColumnPrimaryRowLocatorRange(winPlan, locatorDocs); ok {
						locatorCheckMu.Lock()
						canEmit, checkErr := columnPrimaryRowLocatorRangeCanEmit(state.snap, locatorRoots, fk, lk, allGenSet)
						locatorCheckMu.Unlock()
						if checkErr != nil {
							return checkErr
						}
						if canEmit {
							rangeCandidate = true
							rangeVal = r
							firstKey = bytes.Clone(fk)
							lastKey = bytes.Clone(lk)
							locatorDocs = nil
						}
					}
				}
				if !rangeCandidate {
					locWin.documents = locatorDocs
				}
				res := &bucketResults[bucketIdx][resIdx]
				res.locator = locWin
				res.rangeCandidate = rangeCandidate
				res.rangeValue = rangeVal
				res.firstKey = firstKey
				res.lastKey = lastKey
			}
			if err := runGlobalSortMergeBucketEmitTestHook(bucketIdx); err != nil {
				return err
			}
			return nil
		}
	}

	workCtx, cancelWork := context.WithCancel(ctx)
	var firstErrMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		firstErrMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		firstErrMu.Unlock()
		cancelWork()
	}

	if bucketWorkers == 1 {
		workerState := newGlobalSortBucketWorkerState(state.cfg.Columns)
		for _, b := range nonEmptyBuckets {
			if err := workCtx.Err(); err != nil {
				recordErr(err)
				break
			}
			w := writers[b]
			if err := processSpillBucketBounded(
				workCtx,
				w.path,
				spillDir,
				b,
				state.cfg.Columns,
				rowAssetIdx,
				sortColIdxInAll,
				sortDirs,
				targetRows,
				splitThreshold,
				perWorkerBudget,
				w.rows,
				workerState,
				emitPartForBucket(workCtx, b),
			); err != nil {
				recordErr(err)
				break
			}
		}
	} else {
		var nextDispatch atomic.Int64
		var wg sync.WaitGroup
		wg.Add(bucketWorkers)
		for w := 0; w < bucketWorkers; w++ {
			go func() {
				defer wg.Done()
				workerState := newGlobalSortBucketWorkerState(state.cfg.Columns)
				for {
					if workCtx.Err() != nil {
						return
					}
					idx := int(nextDispatch.Add(1) - 1)
					if idx >= len(nonEmptyBuckets) {
						return
					}
					b := nonEmptyBuckets[idx]
					bw := writers[b]
					if err := processSpillBucketBounded(
						workCtx,
						bw.path,
						spillDir,
						b,
						state.cfg.Columns,
						rowAssetIdx,
						sortColIdxInAll,
						sortDirs,
						targetRows,
						splitThreshold,
						perWorkerBudget,
						bw.rows,
						workerState,
						emitPartForBucket(workCtx, b),
					); err != nil {
						recordErr(err)
						return
					}
				}
			}()
		}
		wg.Wait()
	}
	cancelWork()

	if firstErr != nil {
		return stats, true, cleanupWave(firstErr)
	}
	if err := ctx.Err(); err != nil {
		return stats, true, cleanupWave(err)
	}

	totalEmittedParts := 0
	for b := 0; b < bucketCount; b++ {
		totalEmittedParts += len(bucketResults[b])
	}
	if totalEmittedParts == 0 {
		return stats, true, nil
	}

	waveItems = make([]wavePreparedItem, 0, totalEmittedParts)
	if !omitPK {
		waveLocators = make([]columnPrimaryRowLocatorWaveWindow, 0, totalEmittedParts)
	}
	var maxTargetGen uint64
	for b := 0; b < bucketCount; b++ {
		for i := range bucketResults[b] {
			res := &bucketResults[b][i]
			if res.targetGen > maxTargetGen {
				maxTargetGen = res.targetGen
			}
			locWin := res.locator
			if !omitPK && res.rangeCandidate {
				if !columnPrimaryRowLocatorRangeOverlapsAny(res.firstKey, res.lastKey, waveLocators) {
					locWin.hasRange = true
					locWin.rangeValue = res.rangeValue
					locWin.firstKey = res.firstKey
					locWin.lastKey = res.lastKey
				} else {
					locWin.documents = expandColumnPrimaryRowLocatorRangeDocuments(res.rangeValue)
				}
			}
			// Transfer ownership of prepared assets & stableResources into
			// waveItems so cleanupWave never double-releases or duplicates.
			prepared := res.prepared
			ownedTargets := res.ownedCleanupTargets
			res.prepared = ColumnPublishPreparedAssets{}
			res.ownedCleanupTargets = nil
			waveItems = append(waveItems, wavePreparedItem{
				prepared:            prepared,
				ownedCleanupTargets: ownedTargets,
				rows:                res.rows,
				locator:             locWin,
			})
			if !omitPK {
				waveLocators = append(waveLocators, locWin)
			}
		}
	}
	bucketResults = nil
	writers = nil

	combinedPrepared := ColumnPublishPreparedAssets{}
	for i := range waveItems {
		combinedPrepared.RowCount += waveItems[i].prepared.RowCount
		combinedPrepared.Assets = append(combinedPrepared.Assets, waveItems[i].prepared.Assets...)
		if waveItems[i].prepared.stableResourcesRequired {
			combinedPrepared.stableResourcesRequired = true
		}
		if len(waveItems[i].prepared.ownedSegmentFileIDs) > 0 {
			if combinedPrepared.ownedSegmentFileIDs == nil {
				combinedPrepared.ownedSegmentFileIDs = make(map[uint32]struct{}, len(waveItems[i].prepared.ownedSegmentFileIDs))
			}
			for fid := range waveItems[i].prepared.ownedSegmentFileIDs {
				combinedPrepared.ownedSegmentFileIDs[fid] = struct{}{}
			}
		}
	}
	if err := runColumnStoreCompactionAfterPrepareHook(combinedPrepared); err != nil {
		return stats, true, cleanupWave(err)
	}

	var stableBuilder *rootpublication.StableResourceSetBuilder
	for i := range waveItems {
		res := waveItems[i].prepared.stableResources
		if res == nil {
			continue
		}
		if stableBuilder == nil {
			stableBuilder = rootpublication.NewStableResourceSetBuilder()
		}
		waveItems[i].prepared.stableResources = nil
		if err := stableBuilder.Merge(res); err != nil {
			res.Release()
			stableBuilder.Abandon()
			return stats, true, cleanupWave(err)
		}
	}
	if stableBuilder != nil {
		frozen, err := stableBuilder.Freeze()
		if err != nil {
			stableBuilder.Abandon()
			return stats, true, cleanupWave(err)
		}
		mergedStableResources = frozen
	}

	retainedRecords, supersededRefs, err := filterManifestRecordsExcludingGenerations(state.records, allGenSet, state.manifest.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	finalGen := maxTargetGen
	if finalGen == 0 {
		finalGen = state.manifest.Generation + uint64(len(waveItems))
	}
	manifest, err := encodeColumnManifestAtGeneration(ColumnPublishManifestEncodeInput{
		Collection:             state.meta.Name,
		ColumnStore:            state.cfg,
		Operation:              ColumnPublishOperationInsert,
		AppliedCommandLSN:      state.cfg.RecoveryAuthoritativeAppliedCommandLSN,
		CurrentManifest:        state.cfg.ActiveManifest,
		CurrentManifestRecords: retainedRecords,
		Prepared:               combinedPrepared,
	}, finalGen)
	if err != nil {
		return stats, true, cleanupWave(fmt.Errorf("collections: global sort-merge manifest encode failed: %w", err))
	}
	updatedMeta, err := columnStoreCompactionUpdatedMeta(state.meta, manifest.Identity)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	policy, err := columnStoreCompactionManifestRootStoragePolicy(state)
	if err != nil {
		return stats, true, cleanupWave(err)
	}
	identityRecord := encodeColumnManifestIdentityRecordArray(manifest.Identity)
	deltaIter := columnStoreCompactionManifestDeltaIterator(identityRecord, state.records, manifest.Records)
	durableRequirements, err := stableColumnManifestDurableRequirements(manifest.Records, manifest.Identity.Generation, state.cfg.AssetManager.Namespace)
	if err != nil {
		_ = deltaIter.Close()
		return stats, true, cleanupWave(fmt.Errorf("collections: global sort-merge durable requirements: %w", err))
	}
	durableRequirements, _, err = c.unionTypedGraphBaseRequirements(durableRequirements, state.catalog.typedGraphBase)
	if err != nil {
		_ = deltaIter.Close()
		return stats, true, cleanupWave(err)
	}

	rootNames := []string{state.rootName}
	baseRootIDs := map[string]uint64{state.rootName: state.baseRoot}
	var locatorBaseRoot uint64
	var locatorPolicy backenddb.OrderedRootStoragePolicy
	var locatorIter iterator.UnsafeIterator
	var locatorTable memtable.Table
	if !omitPK {
		locatorBaseRoot = state.catalog.rootID(locatorRootName)
		locatorPolicy, err = collectionRootStoragePolicyForDB(c.db, state.meta, locatorRootName)
		if err != nil {
			_ = deltaIter.Close()
			return stats, true, cleanupWave(err)
		}
		locatorTable, err = buildColumnPrimaryRowLocatorTableForCompactionWave(waveLocators, columnPrimaryRowLocatorBuildOptions{
			snap:                  state.snap,
			roots:                 locatorRoots,
			allowRange:            allowRange,
			supersededGenerations: allGenSet,
		})
		if err != nil {
			_ = deltaIter.Close()
			return stats, true, cleanupWave(err)
		}
		locatorIter = locatorTable.NewIterator(nil, nil)
		rootNames = append(rootNames, locatorRootName)
		baseRootIDs[locatorRootName] = locatorBaseRoot
	}
	preflight := c.columnStoreCompactionRootDescriptorPreflight(state, rootNames, baseRootIDs)
	if err := ctx.Err(); err != nil {
		_ = deltaIter.Close()
		if locatorIter != nil {
			_ = locatorIter.Close()
		}
		return stats, true, cleanupWave(err)
	}
	publishResources := mergedStableResources
	mergedStableResources = nil
	orderedInputs := []backenddb.StorageMaintenanceRootDeltaPublishInput{{
		BaseRoot:                    state.baseRoot,
		Iter:                        deltaIter,
		StoragePolicy:               policy,
		DurableResources:            publishResources,
		DurableResourceRequirements: durableRequirements,
	}}
	if locatorIter != nil {
		orderedInputs = append(orderedInputs, backenddb.StorageMaintenanceRootDeltaPublishInput{
			BaseRoot:      locatorBaseRoot,
			Iter:          locatorIter,
			StoragePolicy: locatorPolicy,
		})
	}
	newSystemRoot, rootIDs, err := runTypedStorageCompactionPublish(
		func() {
			if publishResources != nil {
				publishResources.Release()
				publishResources = nil
			}
			_ = deltaIter.Close()
			if locatorIter != nil {
				_ = locatorIter.Close()
			}
		},
		func() (uint64, []uint64, error) {
			return c.db.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
				storagemaintenance.ColumnAssetRewritePlan(),
				orderedInputs,
				preflight,
				func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
					return c.buildColumnAssetRewriteSystemDeltaIteratorForMeta(state.meta, updatedMeta, state.baseCommitSeq, state.baseSystemRoot, rootNames, baseRootIDs, rootIDs)
				},
			)
		},
	)
	if closeStatePtr != nil && *closeStatePtr != nil {
		(*closeStatePtr)()
		*closeStatePtr = nil
	}
	if err != nil {
		if columnAssetRewritePublishFailedBeforeApply(err) {
			return stats, true, cleanupWave(err)
		}
		return stats, true, err
	}
	if len(rootIDs) != len(rootNames) || rootIDs[0] == 0 {
		return stats, true, unexpectedOrderedRootCountError(state.meta.Name, len(rootNames), len(rootIDs))
	}

	stats.PhysicalBytesRead = physBytesRead
	stats.RowsScanned = totalRows
	stats.RowsCompacted = combinedPrepared.RowCount
	stats.Compacted = true
	stats.Commits = 1
	stats.NewGeneration = manifest.Identity.Generation
	stats.ManifestRoot = rootIDs[0]
	stats.SystemRoot = newSystemRoot
	stats.ManifestRecordsAfter = len(manifest.Records)
	stats.PartsAfter = len(waveItems)
	stats.MutationPartsAfter = 0
	stats.AssetsPublished = len(combinedPrepared.Assets)
	stats.AggregateMetadataPublished = columnStoreCompactionAggregateMetadataAssets(combinedPrepared.Assets)
	stats.PublishedRefs = columnStoreCompactionPreparedRefs(combinedPrepared.Assets)
	stats.SupersededRefs = supersededRefs
	nextCatalog := cloneCatalogWithRootUpdates(state.catalog, updatedMeta, rootNames, rootIDs)
	c.setMeta(updatedMeta)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
	c.invalidateTypedGraphPublication()
	return stats, true, nil
}

func (c *Collection) sampleGlobalSortSplitters(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	allTypedFields []TypedStorageField,
	sortNames []string,
	sortFields []TypedStorageField,
	sortDirs []ColumnSortDirection,
	numBuckets int,
	readIntegrity ColumnAssetReadIntegrity,
	explicitMemBudget int64,
) ([][]globalSortKeyAtom, error) {
	if numBuckets <= 1 || len(view.AssetRefs) == 0 {
		return nil, nil
	}
	numParts := len(view.AssetRefs)
	samplesPerPart := (numBuckets*32 + numParts - 1) / numParts
	if samplesPerPart < 16 {
		samplesPerPart = 16
	}
	maxPerPart := globalSortMaxSamplesTotal / numParts
	if maxPerPart < 4 {
		maxPerPart = 4
	}
	if samplesPerPart > maxPerPart {
		samplesPerPart = maxPerPart
	}
	if samplesPerPart > 2048 {
		samplesPerPart = 2048
	}

	dictModes := make(map[string]typedColumnAdapterDictionaryMode, len(sortFields))
	for i, f := range sortFields {
		if f.ValueType == ColumnStoreValueString {
			dictModes[sortNames[i]] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
		}
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:          allTypedFields,
		SchemaVersion:   uint32(state.cfg.SchemaHash),
		DictionaryModes: dictModes,
	}

	workers := resolveGlobalSortScatterWorkers(explicitMemBudget, numParts)

	perWorkerSamples := make([][][]globalSortKeyAtom, workers)
	var nextIdx atomic.Int64
	var errMu sync.Mutex
	var firstErr error
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	setErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(workerID int) {
			defer wg.Done()
			rc, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			rc.operationLocal = c.nativeOperationLocalReads
			rc.returnViews = true
			defer func() { _ = rc.close() }()

			var rawScratch []byte
			scanDst := make(map[string][]int64, len(sortNames))
			var scanColNames []string
			batch := ProjectedColumnBatch{
				Columns: make([]ProjectedColumnSlice, len(sortNames)),
			}
			var localSamples [][]globalSortKeyAtom

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= numParts {
					break
				}
				physical := view.AssetRefs[idx]
				if physical.Reason == ColumnPublishOperationDelete {
					continue
				}
				typedRef, ok := typedRefsByGen[physical.Ref.Generation]
				if !ok {
					setErr(fmt.Errorf("collections: global sort-merge missing typed_column_part for generation=%d", physical.Ref.Generation))
					return
				}
				raw, err := rc.read(typedRef.Ref, rawScratch)
				if err != nil {
					setErr(err)
					return
				}
				rawScratch = raw

				part, rowCount, _, err := typedColumnAdapterParseProjectedPartWithLocators(adapterOpts, raw, false)
				if err != nil {
					setErr(err)
					return
				}
				if rowCount == 0 {
					continue
				}
				batch.Rows = rowCount
				if _, _, err := typedColumnAdapterDecodeProjectedBatchWithMask(part, sortNames, sortFields, scanDst, &scanColNames, nil, &batch); err != nil {
					setErr(err)
					return
				}
				take := samplesPerPart
				if take > rowCount {
					take = rowCount
				}
				numSortCols := len(sortNames)
				atomSlab := make([]globalSortKeyAtom, take*numSortCols)
				for s := 0; s < take; s++ {
					var r int
					if take == 1 {
						r = 0
					} else {
						r = (s * (rowCount - 1)) / (take - 1)
					}
					off := s * numSortCols
					tup := atomSlab[off : off+numSortCols : off+numSortCols]
					for ci := range sortNames {
						atom, aErr := globalSortAtomFromProjectedSlice(&batch.Columns[ci], r)
						if aErr != nil {
							setErr(aErr)
							return
						}
						tup[ci] = atom
					}
					localSamples = append(localSamples, tup)
				}
			}
			perWorkerSamples[workerID] = localSamples
		}(w)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	totalSamples := 0
	for _, ls := range perWorkerSamples {
		totalSamples += len(ls)
	}
	if totalSamples < numBuckets {
		return nil, nil
	}
	samples := make([][]globalSortKeyAtom, 0, totalSamples)
	for _, ls := range perWorkerSamples {
		samples = append(samples, ls...)
	}
	sort.Slice(samples, func(i, j int) bool {
		return compareGlobalSortKey(samples[i], samples[j], sortDirs) < 0
	})

	splitters := make([][]globalSortKeyAtom, 0, numBuckets-1)
	for b := 1; b < numBuckets; b++ {
		idx := (b * len(samples)) / numBuckets
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		cand := samples[idx]
		if len(splitters) == 0 || compareGlobalSortKey(splitters[len(splitters)-1], cand, sortDirs) < 0 {
			splitters = append(splitters, cand)
		}
	}
	return splitters, nil
}

func (c *Collection) partitionInsertOnlyPartsToSpill(
	ctx context.Context,
	state columnStoreCompactionState,
	view columnPhysicalScanSnapshotView,
	typedRefsByGen map[uint64]columnManifestAssetRefForScan,
	colRoutes []insertOnlyColumnRoute,
	expectedRowCols int,
	typedFields []TypedStorageField,
	sortColIdxInTyped []int,
	sortDirs []ColumnSortDirection,
	splitters [][]globalSortKeyAtom,
	writers []*globalSortSpillBucketWriter,
	readIntegrity ColumnAssetReadIntegrity,
	explicitMemBudget int64,
) (int64, error) {
	numParts := len(view.AssetRefs)
	bucketCount := len(writers)
	typedDictModes := typedColumnValuesByCodeDictionaryModes(typedFields)
	splitterPlan := newGlobalSortSplitterPlan(splitters, sortDirs)

	workers := resolveGlobalSortScatterWorkers(explicitMemBudget, numParts)

	var nextIdx atomic.Int64
	var totalBytes atomic.Int64
	var errMu sync.Mutex
	var firstErr error
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	setErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
		cancel()
	}

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			readCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = readCache.close() }()

			typedReadCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(c.db.ColumnAssetRootDir(), state.cfg.AssetManager.Namespace, readIntegrity)
			if err != nil {
				setErr(err)
				return
			}
			typedReadCache.operationLocal = c.nativeOperationLocalReads
			defer func() { _ = typedReadCache.close() }()

			typedCache := typedColumnPartReconstructionCache{
				ReadCache:  &typedReadCache,
				Refs:       typedRefsByGen,
				RefsLoaded: true,
			}

			var rawScratch []byte
			var partBuf globalSortTypedPartBuffer
			defer partBuf.resetRefs()
			var partIDs globalSortPartIDs
			perBucketRefs := make([][]spillRowRef, bucketCount)
			keyBuf := make([]globalSortKeyAtom, len(sortColIdxInTyped))
			var chunkRaw []byte
			var chunkComp []byte
			var encodeScratch globalSortSpillEncodeScratch

			for {
				if workCtx.Err() != nil {
					return
				}
				idx := int(nextIdx.Add(1) - 1)
				if idx >= numParts {
					return
				}
				assetRef := view.AssetRefs[idx]
				if assetRef.Reason == ColumnPublishOperationDelete {
					continue
				}
				ref := assetRef.Ref

				partIDs.reset()
				var rowAssetVals [][]columnDeclaredValue
				var physBytes int64
				var rowCount int

				// Fast path for encoded-ID physical assets with zero inline row columns.
				usedFastIDs := false
				if expectedRowCols == 0 && view.Config.Enabled && view.Config.ActiveManifest != nil {
					raw, err := readCache.read(ref, rawScratch)
					if err != nil {
						setErr(fmt.Errorf("collections: global sort-merge read generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
						return
					}
					rawScratch = raw
					physBytes = int64(len(raw))
					meta, ok, err := parseColumnPhysicalAssetEncodedIDMeta(raw, ref, &view, assetRef.Reason)
					if err != nil {
						setErr(fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
						return
					}
					if ok {
						if meta.RowCount > 0 && meta.Operation == ColumnPublishOperationDelete {
							setErr(errors.New("collections: unexpected delete row during global sort-merge"))
							return
						}
						rowCount = meta.RowCount
						if rowCount > 0 {
							if meta.IsDenseIDRange {
								partIDs.isDenseRange = true
								partIDs.baseID = meta.BaseID
							} else if meta.IsFixedIDBlocksZSTD {
								idArena, err := decodeColumnPhysicalFixedIDBlocksIntoArena(workCtx, raw, meta.FixedIDBlocks)
								if err != nil {
									if workCtx.Err() != nil {
										return
									}
									setErr(fmt.Errorf("collections: global sort-merge decode generation=%d part_id=%d: %w", ref.Generation, ref.PartID, err))
									return
								}
								partIDs.fixedWidth = meta.IDWidth
								partIDs.arena = idArena
							} else {
								partIDs.fixedWidth = meta.IDWidth
								need := rowCount * meta.IDWidth
								if cap(partIDs.arena) < need {
									partIDs.arena = make([]byte, need)
								} else {
									partIDs.arena = partIDs.arena[:need]
								}
								copy(partIDs.arena, meta.FixedIDBytes)
							}
						}
						usedFastIDs = true
					}
				}
				if !usedFastIDs {
					subView := view
					subView.AssetRefs = view.AssetRefs[idx : idx+1]
					var genTyped []columnManifestAssetRefForScan
					if tref, ok := typedRefsByGen[ref.Generation]; ok {
						genTyped = []columnManifestAssetRefForScan{tref}
					}
					subView.TypedColumnPartRefs = genTyped
					diag, err := c.scanColumnPhysicalRowsInSnapshotView(subView, columnPhysicalScanRequest{
						ReadIntegrity: readIntegrity,
						ReadCache:     &readCache,
						ShouldCancel:  func() bool { return workCtx.Err() != nil },
						Visitor: func(row columnPhysicalScanRowView) error {
							if row.Operation == ColumnPublishOperationDelete {
								return errors.New("collections: unexpected delete row during global sort-merge")
							}
							if len(row.Values) != expectedRowCols {
								return fmt.Errorf("collections: global sort-merge row values=%d want %d", len(row.Values), expectedRowCols)
							}
							if err := partIDs.appendID(row.ID); err != nil {
								return err
							}
							if expectedRowCols > 0 {
								cloned := make([]columnDeclaredValue, expectedRowCols)
								for ci := range cloned {
									cloneColumnDeclaredValueInto(&cloned[ci], row.Values[ci])
								}
								rowAssetVals = append(rowAssetVals, cloned)
							}
							rowCount++
							return nil
						},
					})
					if err != nil {
						setErr(err)
						return
					}
					physBytes = diag.PhysicalBytesScanned
				}
				totalBytes.Add(physBytes)
				if rowCount == 0 {
					continue
				}

				if err := c.loadInsertOnlyPointerFreePart(state, ref.Generation, typedFields, typedDictModes, &typedCache, &partBuf); err != nil {
					setErr(err)
					return
				}
				if rowCount > partBuf.rows {
					partBuf.resetRefs()
					setErr(fmt.Errorf("collections: global sort-merge row_count=%d > typed_column_part rows=%d", rowCount, partBuf.rows))
					return
				}

				for b := range perBucketRefs {
					perBucketRefs[b] = perBucketRefs[b][:0]
				}
				if len(splitters) == 0 {
					if !partBuf.hasRowByPrimaryID {
						refs0 := slices.Grow(perBucketRefs[0], rowCount)
						for physRow := 0; physRow < rowCount; physRow++ {
							refs0 = append(refs0, spillRowRef{physRow: uint32(physRow), partRow: uint32(physRow)})
						}
						perBucketRefs[0] = refs0
					} else {
						refs0 := slices.Grow(perBucketRefs[0], rowCount)
						for physRow := 0; physRow < rowCount; physRow++ {
							partRow, err := partBuf.resolveRow(physRow)
							if err != nil {
								partBuf.resetRefs()
								setErr(err)
								return
							}
							refs0 = append(refs0, spillRowRef{physRow: uint32(physRow), partRow: uint32(partRow)})
						}
						perBucketRefs[0] = refs0
					}
				} else {
					identityRows := !partBuf.hasRowByPrimaryID
					for physRow := 0; physRow < rowCount; physRow++ {
						partRow := physRow
						if !identityRows {
							var err error
							partRow, err = partBuf.resolveRow(physRow)
							if err != nil {
								partBuf.resetRefs()
								setErr(err)
								return
							}
						}
						b, bErr := splitterPlan.findBucketFast(&partBuf, sortColIdxInTyped, partRow, keyBuf)
						if bErr != nil {
							partBuf.resetRefs()
							setErr(bErr)
							return
						}
						perBucketRefs[b] = append(perBucketRefs[b], spillRowRef{physRow: uint32(physRow), partRow: uint32(partRow)})
					}
				}

				for b, refs := range perBucketRefs {
					if len(refs) == 0 {
						continue
					}
					chunkRaw, err = encodeGlobalSortSpillChunk(chunkRaw, state.cfg.Columns, colRoutes, &partIDs, rowAssetVals, &partBuf, refs, &encodeScratch)
					if err != nil {
						partBuf.resetRefs()
						setErr(err)
						return
					}
					maxComp := s2.MaxEncodedLen(len(chunkRaw))
					if cap(chunkComp) < maxComp {
						chunkComp = make([]byte, maxComp)
					}
					comp := s2.Encode(chunkComp[:maxComp], chunkRaw)
					if err := writers[b].appendCompressed(comp, len(refs)); err != nil {
						partBuf.resetRefs()
						setErr(err)
						return
					}
				}
				partBuf.resetRefs()
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return totalBytes.Load(), firstErr
	}
	return totalBytes.Load(), ctx.Err()
}
