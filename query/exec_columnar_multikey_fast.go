package query

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/collections"
)

// ============================================================================
// General Columnar Fast Multi-Key GROUP BY Executor
// ============================================================================
//
// Handles arbitrary N-key columnar GROUP BY queries combining:
//   - Direct integer (int8/16/32/64, uint8/16/32/64) columns,
//   - Direct boolean columns,
//   - Direct string columns (dictionary-encoded or flat),
//   - Constant literal keys, and/or
//   - Conditional CASE WHEN ... THEN ... ELSE ... END expressions (either
//     inline in groupKeys or via preProject aliases),
// with COUNT(*), numeric aggregates (COUNT(col), SUM, MIN, MAX, AVG), and
// string MIN/MAX aggregates, including arbitrary fast WHERE filters with
// ZonePredicates, FilterOnlyColumns, PreFilterGranule, ZeroCopyGranules, and
// allColumnarFastPredsAlwaysTrue.
//
// Execution eliminates per-row fillTupleFromColumnBatch, []Value boxing,
// generic CompiledExpr.Eval, and RowArena allocations by:
//   1. Evaluating CASE WHEN branches directly on typed column slices.
//   2. Encoding each surviving row's canonical composite key into a reusable
//      stack/scratch binary buffer (null bitmask + fixed int64/bool fields +
//      varint-length-prefixed raw dictionary/string bytes).
//   3. Hashing once with xxh3.Hash, collapsing duplicates in an adaptive
//      L1-resident worker-local pre-aggregation table (auto-bailing on
//      high-cardinality streams), and scattering into 64 hash-disjoint
//      worker-private chunked slab buffers (zero growBuf memmove copies).
//   4. Parallel Phase-2 L2-resident 4-byte-bucket pointer-free aggregation per
//      partition with in-partition HAVING + bounded Top-K harvesting, handing
//      surviving owned tuples to finalizeGroupedTuples.

const (
	mkDefaultParts             = 64            // default L2-resident partitions for <= 16 workers
	mkMaxParts                 = 1024          // upper partition cap for 192+ core hosts (5.33 parts/worker at 192c)
	mkLazyLikeMaxPhase1Workers = 192           // Phase-1 scan scaling cap for selective lazy-LIKE queries
	mkLazyLikeMaxParts         = 64            // bounded scatter partitions when scaling Phase-1 > phase1ScatterMaxWorkers
	mkMaxGroupsPerTbl          = (1 << 24) - 2 // 24-bit group index in 4-byte packed bucket
	mkLocalBuckets             = 2048          // 8 KiB buckets -> L1d resident
	mkLocalMaxEntries          = 1024          // 50% load factor -> zero rehashes
	mkLocalEarlyCheck          = 256           // bail early on near-unique streams
	mkSlabSmallCap             = 4 << 10       // 4 KiB first chunk per partition
	mkSlabLargeCap             = 64 << 10      // 64 KiB subsequent chunks per partition
	mkTopKMaxKeep              = 65536
	mkMaxPooledP2Mem           = 4 << 20
	mkDictRefMaxPinBytes       = int64(256 << 20)
	mkWordMaxKeys              = 8
	mkWordLocalBuckets         = 8192 // 32 KiB -> L1/L2 resident
	mkWordLocalMaxEntries      = 4096 // 50% load factor -> ~1.1 avg probe
	mkWordLocalEarlyCheck      = 512  // per-part adaptive bailout threshold
	mkWordSlabSmallWords       = 512  // 4 KiB
	mkWordSlabLargeWords       = 8192 // 64 KiB
)

type mkFlushTestObserver struct {
	activeWorkers           atomic.Int64
	hadPendingLocal         atomic.Bool
	serialByBudgetGuard     atomic.Bool
	rejectedLocalTables     atomic.Int64
	rejectedWordLocalTables atomic.Int64
}

var mkFlushObserver atomic.Pointer[mkFlushTestObserver]

func decideMultiKeyParallelFlush(
	activeWorkers []*mkPhase1Worker,
	numParts int,
	wordModePhase2 bool,
	planWordCapable bool,
	largeSlabOK bool,
	maxMem int64,
	curMemBytes int64,
) (canParallelFlush bool, hadPendingLocal bool, serialByBudgetGuard bool, worstDestBytes int64) {
	canParallelFlush = len(activeWorkers) > 1
	byteSlabUnit := int64(mkSlabSmallCap)
	wordSlabUnit := int64(mkWordSlabSmallWords * 8)
	if largeSlabOK {
		byteSlabUnit = int64(mkSlabLargeCap)
		wordSlabUnit = int64(mkWordSlabLargeWords * 8)
	}
	for _, ws := range activeWorkers {
		workerHasWork := false
		if ws.wordLocal != nil && ws.wordLocal.accounted > 0 {
			worstDestBytes += ws.wordLocal.accounted * 2
			workerHasWork = true
			hadPendingLocal = true
		}
		if ws.local != nil && ws.local.accounted > 0 {
			worstDestBytes += ws.local.accounted * 2
			workerHasWork = true
			hadPendingLocal = true
		}
		if !wordModePhase2 && planWordCapable {
			for p := 0; p < numParts; p++ {
				if p < len(ws.wordParts) && ws.wordParts[p].accounted > 0 {
					worstDestBytes += ws.wordParts[p].accounted * 2
					workerHasWork = true
				}
			}
		}
		if workerHasWork && maxMem > 0 {
			// Conservatively cover a full slab allocation or rollover per
			// destination partition (both cur and curSingle in word mode).
			if wordModePhase2 {
				worstDestBytes += int64(numParts) * wordSlabUnit * 2
			} else {
				worstDestBytes += int64(numParts) * byteSlabUnit
			}
		}
	}
	if canParallelFlush && maxMem > 0 {
		headroom := maxMem - curMemBytes
		if headroom <= 0 || headroom < worstDestBytes {
			canParallelFlush = false
			serialByBudgetGuard = true
		}
	}
	return canParallelFlush, hadPendingLocal, serialByBudgetGuard, worstDestBytes
}

func chooseMKParts(workers int, maxMem int64) (numParts int, partShift uint) {
	if workers < 1 {
		workers = 1
	}
	p1Workers := phase1ScatterWorkers(workers)
	numParts = phase2TargetParts(workers, mkDefaultParts, mkMaxParts)
	if maxMem > 0 {
		// Account for actual first-slab occupancy (mkSlabSmallCap = 4 KiB per
		// active worker-partition slot) within maxMem/2 so well-distributed
		// workloads stay on the fast path without exhausting maxMem; keep halving
		// all the way down to 1 under tight budgets (e.g. 16 workers at 192 KiB).
		slabBudget := maxMem / 2
		for numParts > 1 && int64(p1Workers)*int64(numParts) > slabBudget/mkSlabSmallCap {
			numParts >>= 1
		}
	}
	partShift = uint(64 - bits.TrailingZeros(uint(numParts)))
	return numParts, partShift
}

// chooseMKPhase1Layout computes (phase1Workers, numParts, partShift).
// For selective lazy-LIKE queries on high-core hosts (>48 vCPU), Phase-1 scan
// throughput is dominated by per-part dictionary LIKE filtering while output
// cardinality is small; scaling phase1Workers up to min(workers, 192) while
// capping scatter partitions at mkLazyLikeMaxParts (64) keeps the scatter
// matrix compact (<= 192*64 = 12,288 slots) and bounded under maxMem.
func chooseMKPhase1Layout(workers int, maxMem int64, useLazyDictLike bool) (phase1Workers, numParts int, partShift uint) {
	if workers < 1 {
		workers = 1
	}
	baseP1 := phase1ScatterWorkers(workers)
	if !useLazyDictLike || workers <= baseP1 {
		numParts, partShift = chooseMKParts(workers, maxMem)
		return baseP1, numParts, partShift
	}
	phase1Workers = workers
	if phase1Workers > mkLazyLikeMaxPhase1Workers {
		phase1Workers = mkLazyLikeMaxPhase1Workers
	}
	if maxMem > 0 {
		memCapWorkers := int(maxMem / (2 << 20))
		if memCapWorkers < baseP1 {
			memCapWorkers = baseP1
		}
		if phase1Workers > memCapWorkers {
			phase1Workers = memCapWorkers
		}
	}
	if phase1Workers <= baseP1 {
		numParts, partShift = chooseMKParts(workers, maxMem)
		return phase1Workers, numParts, partShift
	}
	numParts = mkLazyLikeMaxParts
	if maxMem > 0 {
		slabBudget := maxMem / 2
		for numParts > 1 && int64(phase1Workers)*int64(numParts) > slabBudget/mkSlabSmallCap {
			numParts >>= 1
		}
	}
	partShift = uint(64 - bits.TrailingZeros(uint(numParts)))
	return phase1Workers, numParts, partShift
}

var (
	errMultiKeyFallback = errors.New("multikey groupby fallback")

	// Internal test/benchmark hooks (unexported).
	multiKeyFastForceDisable     atomic.Bool
	multiKeyFastExecHits         atomic.Int64
	mkFastLastNumParts           atomic.Int64
	mkFastLastPhase1Workers      atomic.Int64
	mkDictRefForceDisable        atomic.Bool
	mkDictRefLastPassRefs        atomic.Int64
	mkDictRefLastPassPinnedBytes atomic.Int64
	mkStrAggDictRefForceDisable  atomic.Bool
	mkStrAggDictRefExecHits      atomic.Int64
	mkWordFastForceDisable       atomic.Bool
	mkWordFastExecHits           atomic.Int64
)

// mkDictRef holds an immutable per-part flat string dictionary backing slice
// pair (plus optional precomputed XXH3 hashes and verified lexicographic sort
// flag) pinned for the duration of a single multi-key GROUP BY query pass.
type mkDictRef struct {
	arena   []byte
	offsets []uint32
	hashes  []uint64
	sorted  bool
}

type mkDictRefKey struct {
	offPtr   unsafe.Pointer
	offLen   int
	arenaPtr unsafe.Pointer
	arenaLen int
}

// mkDictRefRegistry pins immutable per-part (DictArena, DictOffsets) slices
// during Phase 1 and exposes a lock-free immutable snapshot to Phase 1 local
// pre-aggregation and Phase 2 partition aggregation.
// Index 0 is reserved as an unused sentinel; valid refIDs are 1..len(refs)-1.
// Pinned backing storage is strictly capped at maxPinBytes and accounted
// against curMem/peakMem/maxMem via mkTryReserveMem; parts exceeding either
// bound are declined so Phase 1 seamlessly falls back to inline string bytes.
// Strictly query-scoped: never retained in any pool.
type mkDictRefRegistry struct {
	mu           sync.Mutex
	refs         []mkDictRef
	snap         atomic.Pointer[[]mkDictRef]
	byKey        map[mkDictRefKey]uint32
	pinnedData   int64
	refsCapBytes int64
	accounted    int64
	maxPinBytes  int64
	maxMem       int64
	curMem       *atomic.Int64
	peakMem      *atomic.Int64
}

func newMKDictRefRegistry(maxPinBytes, maxMem int64, curMem, peakMem *atomic.Int64) *mkDictRefRegistry {
	const initCap = 16
	r := &mkDictRefRegistry{
		refs:        make([]mkDictRef, 1, initCap),
		byKey:       make(map[mkDictRefKey]uint32, initCap),
		maxPinBytes: maxPinBytes,
		maxMem:      maxMem,
		curMem:      curMem,
		peakMem:     peakMem,
	}
	initSnap := r.refs
	r.snap.Store(&initSnap)
	return r
}

func (r *mkDictRefRegistry) register(arena []byte, offsets []uint32) (uint32, bool) {
	return r.registerWithMeta(arena, offsets, nil, false)
}

func (r *mkDictRefRegistry) registerWithHashes(arena []byte, offsets []uint32, hashes []uint64) (uint32, bool) {
	return r.registerWithMeta(arena, offsets, hashes, false)
}

func (r *mkDictRefRegistry) registerWithMeta(arena []byte, offsets []uint32, hashes []uint64, sorted bool) (uint32, bool) {
	if r == nil || len(offsets) < 2 || len(offsets)-1 > math.MaxUint32 {
		return 0, false
	}
	key := mkDictRefKey{
		offPtr:   unsafe.Pointer(unsafe.SliceData(offsets)),
		offLen:   len(offsets),
		arenaPtr: unsafe.Pointer(unsafe.SliceData(arena)),
		arenaLen: len(arena),
	}
	entryData := int64(len(arena)) + int64(len(offsets))*4
	const refElemBytes = int64(unsafe.Sizeof(mkDictRef{}))

	r.mu.Lock()
	if existing, ok := r.byKey[key]; ok {
		r.mu.Unlock()
		return existing, true
	}
	if len(r.refs) >= math.MaxUint32 {
		r.mu.Unlock()
		return 0, false
	}
	needGrow := len(r.refs)+1 > cap(r.refs)
	nextCap := cap(r.refs)
	if needGrow {
		nextCap *= 2
		if nextCap < 16 {
			nextCap = 16
		}
	}
	nextRefsCapBytes := int64(nextCap) * refElemBytes
	delta := entryData + (nextRefsCapBytes - r.refsCapBytes)
	if r.maxPinBytes > 0 && r.accounted+delta > r.maxPinBytes {
		r.mu.Unlock()
		return 0, false
	}
	if !mkTryReserveMem(r.curMem, r.peakMem, delta, r.maxMem) {
		r.mu.Unlock()
		return 0, false
	}
	if needGrow {
		grown := make([]mkDictRef, len(r.refs), nextCap)
		copy(grown, r.refs)
		r.refs = grown
	}
	id := uint32(len(r.refs))
	var refHashes []uint64
	if len(hashes) >= len(offsets)-1 {
		refHashes = hashes[:len(offsets)-1]
	}
	r.refs = append(r.refs, mkDictRef{
		arena:   arena,
		offsets: offsets,
		hashes:  refHashes,
		sorted:  sorted,
	})
	snapCopy := r.refs
	r.snap.Store(&snapCopy)
	r.byKey[key] = id
	r.pinnedData += entryData
	r.refsCapBytes = nextRefsCapBytes
	r.accounted += delta
	r.mu.Unlock()
	return id, true
}

func (r *mkDictRefRegistry) loadSnapshot() []mkDictRef {
	if r == nil {
		return nil
	}
	if p := r.snap.Load(); p != nil {
		return *p
	}
	return nil
}

func (r *mkDictRefRegistry) snapshot() []mkDictRef {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	refs := r.refs
	r.byKey = nil
	r.mu.Unlock()
	return refs
}

func (r *mkDictRefRegistry) pinnedBytes() int64 {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	total := r.accounted
	r.mu.Unlock()
	return total
}

func (r *mkDictRefRegistry) release() {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.accounted > 0 && r.curMem != nil {
		r.curMem.Add(-r.accounted)
	}
	r.accounted = 0
	r.pinnedData = 0
	r.refsCapBytes = 0
	r.refs = nil
	r.byKey = nil
	r.snap.Store(nil)
	r.mu.Unlock()
}

func resolveMKDictRef(refs []mkDictRef, refCode uint64) []byte {
	refID := uint32(refCode >> 32)
	if refID == 0 || int(refID) >= len(refs) {
		return nil
	}
	code := uint32(refCode)
	d := &refs[refID]
	sStart := d.offsets[code]
	sEnd := d.offsets[code+1]
	if sStart == sEnd {
		return nil
	}
	return d.arena[sStart:sEnd]
}

type mkWorkerDictCacheEntry struct {
	offPtr   unsafe.Pointer
	offLen   int
	arenaPtr unsafe.Pointer
	arenaLen int
	refID    uint32
	declined bool
}

type mkValKind uint8

const (
	mkValUnknown mkValKind = iota
	mkValInt64
	mkValBool
	mkValString
	mkValFloat64
)

type mkKeyKind uint8

const (
	mkKeyDirectInt64 mkKeyKind = iota
	mkKeyDirectBool
	mkKeyDirectString
	mkKeyConst
	mkKeyCase
)

type mkCondKind uint8

const (
	mkCondAnd mkCondKind = iota
	mkCondOr
	mkCondNot
	mkCondIsNull
	mkCondIsNotNull
	mkCondIntCmpLit  // intCol <op> intLit
	mkCondIntCmpCol  // intColA <op> intColB
	mkCondIntIn      // intCol [NOT] IN (intSet)
	mkCondIntTruthy  // intCol != 0
	mkCondBoolTruthy // boolCol
	mkCondBoolEqLit  // boolCol == boolLit (or !=)
	mkCondStrCmpLit  // strCol <op> strLit
	mkCondStrIn      // strCol [NOT] IN (strSet)
	mkCondConstBool  // constant triBool (-1, 0, 1)
)

type mkCmpOp uint8

const (
	mkCmpEq mkCmpOp = iota + 1
	mkCmpNeq
	mkCmpLt
	mkCmpLte
	mkCmpGt
	mkCmpGte
)

type mkCondNode struct {
	kind    mkCondKind
	left    *mkCondNode
	right   *mkCondNode
	slot    int
	slotB   int
	op      mkCmpOp
	intVal  int64
	boolVal bool
	negated bool
	triVal  int8
	strVal  []byte
	intSet  map[int64]struct{}
	strSet  map[string]struct{}
}

// mkFastIntPred is a flattened AND-conjunct predicate for the hottest CASE WHEN
// pattern (e.g., colA = 0 AND colB = 0).
type mkFastIntPred struct {
	slot   int
	op     mkCmpOp
	intVal int64
	isBool bool // true => boolCol == boolVal (if op == mkCmpEq) or != boolVal
	bVal   bool
}

type mkCaseValKind uint8

const (
	mkCaseValNull mkCaseValKind = iota
	mkCaseValColInt64
	mkCaseValColBool
	mkCaseValColString
	mkCaseValConstInt64
	mkCaseValConstBool
	mkCaseValConstString
)

type mkCaseVal struct {
	kind     mkCaseValKind
	slot     int
	intVal   int64
	boolVal  bool
	strBytes []byte
	strHash  uint64 // precomputed xxh3.Hash(strBytes) for mkCaseValConstString
}

type mkCaseBranch struct {
	fastConj    []mkFastIntPred // non-nil when cond is a pure AND of fast int/bool comparisons
	isSimpleEq1 bool            // fast path: 1 int64 == lit comparison
	isSimpleEq2 bool            // fast path: 2 int64 == lit comparisons
	eqSlot0     int
	eqVal0      int64
	eqSlot1     int
	eqVal1      int64
	cond        *mkCondNode // general 3-valued SQL condition tree (used when fastConj == nil)
	thenVal     mkCaseVal
}

type mkKeySpec struct {
	kind     mkKeyKind
	valKind  mkValKind // mkValInt64, mkValBool, or mkValString
	slot     int       // for direct column keys
	constVal mkCaseVal // for mkKeyConst
	branches []mkCaseBranch
	elseVal  mkCaseVal
}

type mkAggKind uint8

const (
	mkAggCountStar         mkAggKind = iota // 1 word: [count]
	mkAggCountCol                           // 1 word: [count]
	mkAggSumInt64                           // 3 words: [count, sumLo, sumHi] (signed 128-bit)
	mkAggSumFloat64                         // 2 words: [count, float64bits]
	mkAggAvgInt64                           // 2 words: [count, float64bits]
	mkAggAvgFloat64                         // 2 words: [count, float64bits]
	mkAggMinInt64                           // 2 words: [count, minInt64]
	mkAggMaxInt64                           // 2 words: [count, maxInt64]
	mkAggMinFloat64                         // 2 words: [count, float64bits]
	mkAggMaxFloat64                         // 2 words: [count, float64bits]
	mkAggMinString                          // 0 words in aggWords; stored in strAggs[strAggIdx]
	mkAggMaxString                          // 0 words in aggWords; stored in strAggs[strAggIdx]
	mkAggBitmaskDistinct64                  // 1 word: [uint64 bitmask of (val - arithVal) in 0..63]
)

type mkAggSpec struct {
	kind      mkAggKind
	slot      int
	colKind   mkValKind // expected ProjectedColumnKind for slot (or mkValUnknown for COUNT(*))
	wordOff   int
	strAggIdx int         // >= 0 for mkAggMinString / mkAggMaxString, -1 otherwise
	arithKind aggFastKind // aggFastField, aggFastFieldAddInt, aggFastFieldSubInt, aggFastFieldMulInt
	arithVal  int64
}

type mkPlan struct {
	keys             []mkKeySpec
	aggs             []mkAggSpec
	strAggs          []mkAggSpec // subset of aggs with mkAggMinString / mkAggMaxString
	nullBytes        int         // (len(keys) + 7) / 8
	aggStride        int         // total uint64 words across numeric/count aggs
	numStrAggs       int         // len(strAggs)
	countStarOnly    bool
	countStarAggIdx  int
	hasStrColKey     bool   // true when any group key reads a string column (direct or CASE)
	numStrKeys       int    // count of keys with valKind == mkValString
	strKeyIdx        []int  // per-key dense index 0..numStrKeys-1 for string keys, else -1
	dictRefBytes     int    // (numStrKeys + 7) / 8 when hasStrColKey && numStrKeys > 0, else 0
	dictRefSlots     []bool // indexed by slot: true for string keys and string MIN/MAX aggs
	referencedSlots  []int
	referencedSlotMk []mkValKind // indexed by slot (len == numCols)
	virtualCols      []cb1b11VColSpec
	hasVirtualStrKey bool
}

func mkValKindForSchemaType(vt collections.ColumnStoreValueType) mkValKind {
	switch vt {
	case collections.ColumnStoreValueInt8,
		collections.ColumnStoreValueInt16,
		collections.ColumnStoreValueInt32,
		collections.ColumnStoreValueInt64,
		collections.ColumnStoreValueUint8,
		collections.ColumnStoreValueUint16,
		collections.ColumnStoreValueUint32,
		collections.ColumnStoreValueUint64:
		return mkValInt64
	case collections.ColumnStoreValueBool:
		return mkValBool
	case collections.ColumnStoreValueString:
		return mkValString
	case collections.ColumnStoreValueDouble, collections.ColumnStoreValueFloat32:
		return mkValFloat64
	default:
		return mkValUnknown
	}
}

func mkProjectedKindMatches(got collections.ProjectedColumnKind, want mkValKind) bool {
	switch want {
	case mkValInt64:
		return got == collections.ProjectedColumnInt64
	case mkValBool:
		return got == collections.ProjectedColumnBool
	case mkValString:
		return got == collections.ProjectedColumnString
	case mkValFloat64:
		return got == collections.ProjectedColumnFloat64
	case mkValUnknown:
		// Any supported scalar kind (used by COUNT(col) when schema allows any type).
		return got == collections.ProjectedColumnInt64 ||
			got == collections.ProjectedColumnFloat64 ||
			got == collections.ProjectedColumnBool ||
			got == collections.ProjectedColumnString ||
			got == collections.ProjectedColumnBytes
	default:
		return false
	}
}

func (cp *CompiledPlan) compileColumnarMultiKeyPlan() (*mkPlan, bool) {
	if multiKeyFastForceDisable.Load() {
		return nil, false
	}
	if !cp.hasGroupBy || len(cp.groupKeys) == 0 || cp.col == nil || len(cp.columnarFields) == 0 {
		return nil, false
	}
	// Resolve schema column value types. When projecting <= 8 columns (the
	// common ClickBench case over a 105-column schema), scan layout.Fields
	// linearly instead of allocating a 200+ entry map on every query.
	layout, err := collections.ResolveTypedStorageLayout(cp.col.MetaView())
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 {
		return nil, false
	}
	numCols := len(cp.columnarFields)
	slotKinds := make([]mkValKind, numCols)
	slotOwnerOK := make([]bool, numCols)
	slotValTypes := make([]collections.ColumnStoreValueType, numCols)
	if numCols <= 8 {
		for s := 0; s < numCols; s++ {
			colName := cp.columnarFields[s]
			projName := ""
			if s < len(cp.projectedFields) {
				projName = cp.projectedFields[s]
			}
			var fallback collections.TypedStorageField
			hasFallback := false
			found := false
			for fi := range layout.Fields {
				f := &layout.Fields[fi]
				if (f.Name != "" && f.Name == colName) || (f.Path != "" && f.Path == colName) {
					slotKinds[s] = mkValKindForSchemaType(f.ValueType)
					slotOwnerOK[s] = f.Owner == collections.TypedStorageOwnerColumnPart
					slotValTypes[s] = f.ValueType
					found = true
					break
				}
				if !hasFallback && projName != "" && ((f.Name != "" && f.Name == projName) || (f.Path != "" && f.Path == projName)) {
					fallback = *f
					hasFallback = true
				}
			}
			if !found && hasFallback {
				slotKinds[s] = mkValKindForSchemaType(fallback.ValueType)
				slotOwnerOK[s] = fallback.Owner == collections.TypedStorageOwnerColumnPart
				slotValTypes[s] = fallback.ValueType
			}
		}
	} else {
		fieldByName := make(map[string]collections.TypedStorageField, len(layout.Fields)*2)
		for _, f := range layout.Fields {
			if f.Name != "" {
				fieldByName[f.Name] = f
			}
			if f.Path != "" {
				fieldByName[f.Path] = f
			}
		}
		for s := 0; s < numCols; s++ {
			f, ok := fieldByName[cp.columnarFields[s]]
			if !ok && s < len(cp.projectedFields) {
				f, ok = fieldByName[cp.projectedFields[s]]
			}
			if ok {
				slotKinds[s] = mkValKindForSchemaType(f.ValueType)
				slotOwnerOK[s] = f.Owner == collections.TypedStorageOwnerColumnPart
				slotValTypes[s] = f.ValueType
			}
		}
	}
	mkColTypeAt := func(slot int) (collections.ColumnStoreValueType, bool) {
		if slot < 0 || slot >= numCols || !slotOwnerOK[slot] {
			return "", false
		}
		return slotValTypes[slot], true
	}

	// Build PreProject lookup map only when preProject expressions exist.
	var preProjBySlot map[int]*CompiledExpr
	var preProjReferenced map[int]bool
	if len(cp.preProject) > 0 {
		preProjBySlot = make(map[int]*CompiledExpr, len(cp.preProject))
		preProjReferenced = make(map[int]bool, len(cp.preProject))
		for _, pp := range cp.preProject {
			preProjBySlot[pp.slotIdx] = pp.expr
		}
	}

	var resolvePreProj func(e *CompiledExpr, depth int) (*CompiledExpr, bool)
	resolvePreProj = func(e *CompiledExpr, depth int) (*CompiledExpr, bool) {
		if e == nil || depth > 4 {
			return nil, false
		}
		if len(preProjBySlot) > 0 && e.kind == ExprFieldRef && len(e.subPath) == 0 {
			if ppExpr, ok := preProjBySlot[e.slotIdx]; ok {
				preProjReferenced[e.slotIdx] = true
				return resolvePreProj(ppExpr, depth+1)
			}
		}
		return e, true
	}

	var refSeenStack [16]bool
	var refSeen []bool
	if numCols <= len(refSeenStack) {
		refSeen = refSeenStack[:numCols]
	} else {
		refSeen = make([]bool, numCols)
	}
	refSlotMk := make([]mkValKind, numCols)
	refSlotCount := 0
	recordSlot := func(slot int, want mkValKind) bool {
		if slot < 0 || slot >= numCols {
			return false
		}
		sk := slotKinds[slot]
		if want != mkValKind(mkValUnknown) {
			if sk == mkValUnknown || sk != want {
				return false
			}
		}
		if refSeen[slot] {
			prev := refSlotMk[slot]
			if prev == mkValUnknown && want != mkValUnknown {
				refSlotMk[slot] = want
			} else if want != mkValUnknown && prev != want {
				return false
			}
		} else {
			refSeen[slot] = true
			refSlotCount++
			if want != mkValUnknown {
				refSlotMk[slot] = want
			} else {
				refSlotMk[slot] = sk
			}
		}
		return true
	}

	// Helper to compile a CASE THEN/ELSE result expression.
	compileCaseVal := func(raw *CompiledExpr) (mkCaseVal, mkValKind, bool) {
		e, ok := resolvePreProj(raw, 0)
		if !ok || e == nil {
			return mkCaseVal{}, mkValUnknown, false
		}
		switch e.kind {
		case ExprLiteral:
			switch e.lit.Kind {
			case KindNull, KindMissing:
				return mkCaseVal{kind: mkCaseValNull}, mkValUnknown, true
			case KindInt64:
				return mkCaseVal{kind: mkCaseValConstInt64, intVal: e.lit.I64}, mkValInt64, true
			case KindBool:
				return mkCaseVal{kind: mkCaseValConstBool, boolVal: e.lit.Bool}, mkValBool, true
			case KindString:
				var cpBytes []byte
				if len(e.lit.Bytes) > 0 {
					cpBytes = append([]byte(nil), e.lit.Bytes...)
				}
				return mkCaseVal{kind: mkCaseValConstString, strBytes: cpBytes, strHash: radixHashStrBytes(cpBytes)}, mkValString, true
			default:
				return mkCaseVal{}, mkValUnknown, false
			}
		case ExprFieldRef:
			if len(e.subPath) != 0 || e.slotIdx < 0 || e.slotIdx >= numCols {
				return mkCaseVal{}, mkValUnknown, false
			}
			sk := slotKinds[e.slotIdx]
			switch sk {
			case mkValInt64:
				if !recordSlot(e.slotIdx, mkValInt64) {
					return mkCaseVal{}, mkValUnknown, false
				}
				return mkCaseVal{kind: mkCaseValColInt64, slot: e.slotIdx}, mkValInt64, true
			case mkValBool:
				if !recordSlot(e.slotIdx, mkValBool) {
					return mkCaseVal{}, mkValUnknown, false
				}
				return mkCaseVal{kind: mkCaseValColBool, slot: e.slotIdx}, mkValBool, true
			case mkValString:
				if !recordSlot(e.slotIdx, mkValString) {
					return mkCaseVal{}, mkValUnknown, false
				}
				return mkCaseVal{kind: mkCaseValColString, slot: e.slotIdx}, mkValString, true
			default:
				return mkCaseVal{}, mkValUnknown, false
			}
		default:
			return mkCaseVal{}, mkValUnknown, false
		}
	}

	// Helper to compile a CASE WHEN boolean condition under SQL 3-valued logic.
	var compileCond func(raw *CompiledExpr, depth int) (*mkCondNode, bool)
	compileCond = func(raw *CompiledExpr, depth int) (*mkCondNode, bool) {
		if depth > 16 {
			return nil, false
		}
		e, ok := resolvePreProj(raw, 0)
		if !ok || e == nil {
			return nil, false
		}
		switch e.kind {
		case ExprLiteral:
			return &mkCondNode{
				kind:   mkCondConstBool,
				triVal: valueTriBoolWith(e.lit, NullSemanticsSQL),
			}, true
		case ExprFieldRef:
			if len(e.subPath) != 0 || e.slotIdx < 0 || e.slotIdx >= numCols {
				return nil, false
			}
			switch slotKinds[e.slotIdx] {
			case mkValInt64:
				if !recordSlot(e.slotIdx, mkValInt64) {
					return nil, false
				}
				return &mkCondNode{kind: mkCondIntTruthy, slot: e.slotIdx}, true
			case mkValBool:
				if !recordSlot(e.slotIdx, mkValBool) {
					return nil, false
				}
				return &mkCondNode{kind: mkCondBoolTruthy, slot: e.slotIdx}, true
			default:
				return nil, false
			}
		case ExprUnary:
			switch e.unOp {
			case OpNot:
				ch, ok := compileCond(e.child, depth+1)
				if !ok {
					return nil, false
				}
				return &mkCondNode{kind: mkCondNot, left: ch}, true
			case OpIsNull, OpIsNotNull:
				ch, ok := resolvePreProj(e.child, 0)
				if !ok || ch == nil || ch.kind != ExprFieldRef || len(ch.subPath) != 0 || ch.slotIdx < 0 || ch.slotIdx >= numCols {
					return nil, false
				}
				if !recordSlot(ch.slotIdx, slotKinds[ch.slotIdx]) {
					return nil, false
				}
				k := mkCondIsNull
				if e.unOp == OpIsNotNull {
					k = mkCondIsNotNull
				}
				return &mkCondNode{kind: k, slot: ch.slotIdx}, true
			default:
				return nil, false
			}
		case ExprInList:
			if e.inHasNull || e.matchArrayElem || len(e.inList) == 0 {
				return nil, false
			}
			ch, ok := resolvePreProj(e.child, 0)
			if !ok || ch == nil || ch.kind != ExprFieldRef || len(ch.subPath) != 0 || ch.slotIdx < 0 || ch.slotIdx >= numCols {
				return nil, false
			}
			sk := slotKinds[ch.slotIdx]
			if sk == mkValInt64 {
				set := make(map[int64]struct{}, len(e.inList))
				for _, v := range e.inList {
					if v.Kind != KindInt64 {
						return nil, false
					}
					set[v.I64] = struct{}{}
				}
				if !recordSlot(ch.slotIdx, mkValInt64) {
					return nil, false
				}
				return &mkCondNode{kind: mkCondIntIn, slot: ch.slotIdx, intSet: set, negated: e.negated}, true
			}
			if sk == mkValString {
				set := make(map[string]struct{}, len(e.inList))
				for _, v := range e.inList {
					if v.Kind != KindString {
						return nil, false
					}
					set[v.AsString()] = struct{}{}
				}
				if !recordSlot(ch.slotIdx, mkValString) {
					return nil, false
				}
				return &mkCondNode{kind: mkCondStrIn, slot: ch.slotIdx, strSet: set, negated: e.negated}, true
			}
			return nil, false
		case ExprBinary:
			if e.binOp == OpAnd || e.binOp == OpOr {
				l, lok := compileCond(e.left, depth+1)
				r, rok := compileCond(e.right, depth+1)
				if !lok || !rok {
					return nil, false
				}
				k := mkCondAnd
				if e.binOp == OpOr {
					k = mkCondOr
				}
				return &mkCondNode{kind: k, left: l, right: r}, true
			}
			cmpOp, isCmp := binOpToMKCmp(e.binOp)
			if !isCmp {
				return nil, false
			}
			le, lok := resolvePreProj(e.left, 0)
			re, rok := resolvePreProj(e.right, 0)
			if !lok || !rok || le == nil || re == nil {
				return nil, false
			}
			// col <op> col (int64 vs int64)
			if le.kind == ExprFieldRef && len(le.subPath) == 0 && re.kind == ExprFieldRef && len(re.subPath) == 0 {
				if le.slotIdx >= 0 && le.slotIdx < numCols && re.slotIdx >= 0 && re.slotIdx < numCols &&
					slotKinds[le.slotIdx] == mkValInt64 && slotKinds[re.slotIdx] == mkValInt64 {
					if !recordSlot(le.slotIdx, mkValInt64) || !recordSlot(re.slotIdx, mkValInt64) {
						return nil, false
					}
					return &mkCondNode{kind: mkCondIntCmpCol, slot: le.slotIdx, slotB: re.slotIdx, op: cmpOp}, true
				}
				return nil, false
			}
			// col <op> lit or lit <op> col
			var slot int
			var lit Value
			op := cmpOp
			if le.kind == ExprFieldRef && len(le.subPath) == 0 && re.kind == ExprLiteral {
				slot = le.slotIdx
				lit = re.lit
			} else if re.kind == ExprFieldRef && len(re.subPath) == 0 && le.kind == ExprLiteral {
				slot = re.slotIdx
				lit = le.lit
				op = flipMKCmp(cmpOp)
			} else {
				return nil, false
			}
			if slot < 0 || slot >= numCols {
				return nil, false
			}
			if lit.IsNullOrMissing() {
				// SQL: any comparison with NULL yields Unknown (-1).
				return &mkCondNode{kind: mkCondConstBool, triVal: -1}, true
			}
			switch slotKinds[slot] {
			case mkValInt64:
				if lit.Kind != KindInt64 {
					return nil, false
				}
				if !recordSlot(slot, mkValInt64) {
					return nil, false
				}
				return &mkCondNode{kind: mkCondIntCmpLit, slot: slot, op: op, intVal: lit.I64}, true
			case mkValBool:
				if lit.Kind != KindBool || (op != mkCmpEq && op != mkCmpNeq) {
					return nil, false
				}
				if !recordSlot(slot, mkValBool) {
					return nil, false
				}
				return &mkCondNode{kind: mkCondBoolEqLit, slot: slot, op: op, boolVal: lit.Bool}, true
			case mkValString:
				if lit.Kind != KindString {
					return nil, false
				}
				if !recordSlot(slot, mkValString) {
					return nil, false
				}
				var sb []byte
				if len(lit.Bytes) > 0 {
					sb = append([]byte(nil), lit.Bytes...)
				}
				return &mkCondNode{kind: mkCondStrCmpLit, slot: slot, op: op, strVal: sb}, true
			default:
				return nil, false
			}
		default:
			return nil, false
		}
	}

	// Flatten a pure AND conjunction of fast int/bool literal comparisons into a slice.
	var extractFastConj func(n *mkCondNode, out *[]mkFastIntPred) bool
	extractFastConj = func(n *mkCondNode, out *[]mkFastIntPred) bool {
		if n == nil {
			return false
		}
		switch n.kind {
		case mkCondAnd:
			return extractFastConj(n.left, out) && extractFastConj(n.right, out)
		case mkCondIntCmpLit:
			*out = append(*out, mkFastIntPred{slot: n.slot, op: n.op, intVal: n.intVal})
			return true
		case mkCondIntTruthy:
			*out = append(*out, mkFastIntPred{slot: n.slot, op: mkCmpNeq, intVal: 0})
			return true
		case mkCondBoolTruthy:
			*out = append(*out, mkFastIntPred{slot: n.slot, op: mkCmpEq, isBool: true, bVal: true})
			return true
		case mkCondBoolEqLit:
			*out = append(*out, mkFastIntPred{slot: n.slot, op: n.op, isBool: true, bVal: n.boolVal})
			return true
		default:
			return false
		}
	}

	var (
		cb1b11SC       *cb1b11SchemaCtx
		cb1b11SCInited bool
		virtualCols    []cb1b11VColSpec
		vColPhysSeen   []bool
	)
	getCB1B11SC := func() (*cb1b11SchemaCtx, bool) {
		if cb1b11ForceDisable.Load() || cp.opts.NullSemantics != NullSemanticsSQL {
			return nil, false
		}
		if !cb1b11SCInited {
			cb1b11SCInited = true
			sc, ok := newCB1B11SchemaCtx(cp)
			if ok {
				cb1b11SC = sc
			}
		}
		return cb1b11SC, cb1b11SC != nil
	}
	addVirtualCol := func(spec cb1b11VColSpec) (int, bool) {
		if vColPhysSeen == nil {
			vColPhysSeen = make([]bool, numCols)
		} else {
			clear(vColPhysSeen)
		}
		switch spec.kind {
		case cb1b11VColTrimString:
			if spec.trimSpec.slot >= 0 && spec.trimSpec.slot < numCols {
				vColPhysSeen[spec.trimSpec.slot] = true
			}
		case cb1b11VColIntExpr:
			collectCB1B11IntSlots(spec.intExpr, vColPhysSeen)
		case cb1b11VColCastFloat64:
			if spec.castSlot >= 0 && spec.castSlot < numCols {
				vColPhysSeen[spec.castSlot] = true
			}
		}
		if spec.filterCond != nil {
			collectCB1B11CondSlots(spec.filterCond, vColPhysSeen)
		}
		for s := 0; s < numCols; s++ {
			if vColPhysSeen[s] && !recordSlot(s, slotKinds[s]) {
				return -1, false
			}
		}
		vSlot := numCols + len(virtualCols)
		virtualCols = append(virtualCols, spec)
		return vSlot, true
	}
	tryCompileVirtualKey := func(ke *CompiledExpr) (mkKeySpec, bool) {
		sc, ok := getCB1B11SC()
		if !ok {
			return mkKeySpec{}, false
		}
		if ts, tok := sc.matchTrimExpr(ke); tok {
			vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts})
			if !vok {
				return mkKeySpec{}, false
			}
			return mkKeySpec{kind: mkKeyDirectString, valKind: mkValString, slot: vSlot}, true
		}
		if ie, iok := sc.compileIntExpr(ke, 0); iok {
			vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie})
			if !vok {
				return mkKeySpec{}, false
			}
			return mkKeySpec{kind: mkKeyDirectInt64, valKind: mkValInt64, slot: vSlot}, true
		}
		return mkKeySpec{}, false
	}

	keys := make([]mkKeySpec, len(cp.groupKeys))
	for i, gk := range cp.groupKeys {
		ke, ok := resolvePreProj(gk.expr, 0)
		if !ok || ke == nil {
			return nil, false
		}
		switch ke.kind {
		case ExprFieldRef:
			if len(ke.subPath) != 0 || ke.slotIdx < 0 || ke.slotIdx >= numCols {
				return nil, false
			}
			sk := slotKinds[ke.slotIdx]
			switch sk {
			case mkValInt64:
				if !recordSlot(ke.slotIdx, mkValInt64) {
					return nil, false
				}
				keys[i] = mkKeySpec{kind: mkKeyDirectInt64, valKind: mkValInt64, slot: ke.slotIdx}
			case mkValBool:
				if !recordSlot(ke.slotIdx, mkValBool) {
					return nil, false
				}
				keys[i] = mkKeySpec{kind: mkKeyDirectBool, valKind: mkValBool, slot: ke.slotIdx}
			case mkValString:
				if !recordSlot(ke.slotIdx, mkValString) {
					return nil, false
				}
				keys[i] = mkKeySpec{kind: mkKeyDirectString, valKind: mkValString, slot: ke.slotIdx}
			default:
				return nil, false
			}
		case ExprLiteral:
			cv, vk, ok := compileCaseVal(ke)
			if !ok {
				return nil, false
			}
			if vk == mkValUnknown {
				vk = mkValInt64 // always-null key; null bit always set
			}
			keys[i] = mkKeySpec{kind: mkKeyConst, valKind: vk, constVal: cv}
		case ExprFunc:
			if cp.opts.NullSemantics != NullSemanticsSQL {
				return nil, false
			}
			var branches []mkCaseBranch
			var elseVal mkCaseVal
			var elseKind mkValKind
			var commonKind mkValKind
			mergeKind := func(k mkValKind) bool {
				if k == mkValUnknown {
					return true // NULL branch is compatible with any output kind
				}
				if commonKind == mkValUnknown {
					commonKind = k
					return true
				}
				return commonKind == k
			}
			if ke.fn == fnCase && len(ke.args) >= 2 {
				nArgs := len(ke.args)
				branches = make([]mkCaseBranch, 0, nArgs/2)
				caseOK := true
				for j := 0; j+1 < nArgs; j += 2 {
					cond, cok := compileCond(ke.args[j], 0)
					if !cok {
						caseOK = false
						break
					}
					tv, tk, tok := compileCaseVal(ke.args[j+1])
					if !tok || !mergeKind(tk) {
						caseOK = false
						break
					}
					var fast []mkFastIntPred
					if extractFastConj(cond, &fast) && len(fast) > 0 {
						br := mkCaseBranch{fastConj: fast, thenVal: tv}
						if len(fast) == 1 && !fast[0].isBool && fast[0].op == mkCmpEq {
							br.isSimpleEq1 = true
							br.eqSlot0 = fast[0].slot
							br.eqVal0 = fast[0].intVal
						} else if len(fast) == 2 && !fast[0].isBool && !fast[1].isBool && fast[0].op == mkCmpEq && fast[1].op == mkCmpEq {
							br.isSimpleEq2 = true
							br.eqSlot0 = fast[0].slot
							br.eqVal0 = fast[0].intVal
							br.eqSlot1 = fast[1].slot
							br.eqVal1 = fast[1].intVal
						}
						branches = append(branches, br)
					} else {
						branches = append(branches, mkCaseBranch{cond: cond, thenVal: tv})
					}
				}
				if caseOK && nArgs%2 == 1 {
					var eok bool
					elseVal, elseKind, eok = compileCaseVal(ke.args[nArgs-1])
					if !eok || !mergeKind(elseKind) {
						caseOK = false
					}
				} else if caseOK {
					elseVal = mkCaseVal{kind: mkCaseValNull}
				}
				if !caseOK {
					if vk, vok := tryCompileVirtualKey(ke); vok {
						keys[i] = vk
						continue
					}
					return nil, false
				}
			} else if ke.fn == fnCond && len(ke.args) == 3 {
				cond, cok := compileCond(ke.args[0], 0)
				tv, tk, tok := compileCaseVal(ke.args[1])
				var eok bool
				if cok && tok && mergeKind(tk) {
					elseVal, elseKind, eok = compileCaseVal(ke.args[2])
				}
				if !cok || !tok || !eok || !mergeKind(elseKind) {
					if vk, vok := tryCompileVirtualKey(ke); vok {
						keys[i] = vk
						continue
					}
					return nil, false
				}
				var fast []mkFastIntPred
				if extractFastConj(cond, &fast) && len(fast) > 0 {
					br := mkCaseBranch{fastConj: fast, thenVal: tv}
					if len(fast) == 1 && !fast[0].isBool && fast[0].op == mkCmpEq {
						br.isSimpleEq1 = true
						br.eqSlot0 = fast[0].slot
						br.eqVal0 = fast[0].intVal
					} else if len(fast) == 2 && !fast[0].isBool && !fast[1].isBool && fast[0].op == mkCmpEq && fast[1].op == mkCmpEq {
						br.isSimpleEq2 = true
						br.eqSlot0 = fast[0].slot
						br.eqVal0 = fast[0].intVal
						br.eqSlot1 = fast[1].slot
						br.eqVal1 = fast[1].intVal
					}
					branches = []mkCaseBranch{br}
				} else {
					branches = []mkCaseBranch{{cond: cond, thenVal: tv}}
				}
			} else {
				if vk, vok := tryCompileVirtualKey(ke); vok {
					keys[i] = vk
					continue
				}
				return nil, false
			}
			if commonKind == mkValUnknown {
				commonKind = mkValInt64 // all branches are NULL
			}
			keys[i] = mkKeySpec{
				kind:     mkKeyCase,
				valKind:  commonKind,
				branches: branches,
				elseVal:  elseVal,
			}
		default:
			if vk, vok := tryCompileVirtualKey(ke); vok {
				keys[i] = vk
				continue
			}
			return nil, false
		}
	}

	// Compile aggregates: COUNT(*), COUNT(col), SUM, AVG, MIN, MAX (numeric & string).
	aggs := make([]mkAggSpec, len(cp.groupAggs))
	var strAggs []mkAggSpec
	wordOff := 0
	countStarOnly := len(cp.groupAggs) == 1 && cp.groupAggs[0].op == AggCountStar
	for i, a := range cp.groupAggs {
		switch a.op {
		case AggCountStar:
			aggs[i] = mkAggSpec{kind: mkAggCountStar, slot: -1, wordOff: wordOff, strAggIdx: -1}
			wordOff++
		case AggCount:
			ae, ok := resolvePreProj(a.expr, 0)
			if !ok || ae == nil {
				return nil, false
			}
			if ae.kind == ExprFieldRef && len(ae.subPath) == 0 && ae.slotIdx >= 0 && ae.slotIdx < numCols {
				sk := slotKinds[ae.slotIdx]
				if !recordSlot(ae.slotIdx, sk) {
					return nil, false
				}
				aggs[i] = mkAggSpec{kind: mkAggCountCol, slot: ae.slotIdx, colKind: sk, wordOff: wordOff, strAggIdx: -1}
				wordOff++
				continue
			}
			if len(cp.preProject) == 0 && cp.opts.MaxScanDocs <= 0 {
				if cSlot, _, _, cok := unwrapCB1B14NumericAggCast(ae, numCols, mkColTypeAt, cp.opts.NullSemantics); cok {
					sk := slotKinds[cSlot]
					if !recordSlot(cSlot, sk) {
						return nil, false
					}
					aggs[i] = mkAggSpec{kind: mkAggCountCol, slot: cSlot, colKind: sk, wordOff: wordOff, strAggIdx: -1}
					wordOff++
					continue
				}
			}
			sc, sok := getCB1B11SC()
			if !sok {
				return nil, false
			}
			if target, fCond, hasF, uok := sc.unwrapFilteredDistinct(ae); uok && hasF {
				if ts, tok := sc.matchStrOperand(target); tok {
					vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts, filterCond: fCond})
					if !vok {
						return nil, false
					}
					aggs[i] = mkAggSpec{kind: mkAggCountCol, slot: vSlot, colKind: mkValString, wordOff: wordOff, strAggIdx: -1}
					wordOff++
					continue
				}
				if ie, iok := sc.compileIntExpr(target, 0); iok {
					vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie, filterCond: fCond})
					if !vok {
						return nil, false
					}
					aggs[i] = mkAggSpec{kind: mkAggCountCol, slot: vSlot, colKind: mkValInt64, wordOff: wordOff, strAggIdx: -1}
					wordOff++
					continue
				}
			}
			if ts, tok := sc.matchTrimExpr(ae); tok {
				vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts})
				if !vok {
					return nil, false
				}
				aggs[i] = mkAggSpec{kind: mkAggCountCol, slot: vSlot, colKind: mkValString, wordOff: wordOff, strAggIdx: -1}
				wordOff++
				continue
			}
			if ie, iok := sc.compileIntExpr(ae, 0); iok {
				vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie})
				if !vok {
					return nil, false
				}
				aggs[i] = mkAggSpec{kind: mkAggCountCol, slot: vSlot, colKind: mkValInt64, wordOff: wordOff, strAggIdx: -1}
				wordOff++
				continue
			}
			return nil, false
		case AggSum, AggAvg, AggMin, AggMax:
			// Resolve PreProject alias if agg references a PreProject slot directly.
			ae, ok := resolvePreProj(a.expr, 0)
			if !ok || ae == nil {
				return nil, false
			}
			fk, fslot, fconst := classifyAggFastExpr(ae)
			var sk mkValKind
			isVirtualSlot := false
			if (fk == aggFastNone || fslot < 0 || fslot >= numCols) && len(cp.preProject) == 0 && cp.opts.MaxScanDocs <= 0 {
				if cSlot, cMode, isFltOut, cok := unwrapCB1B14NumericAggCast(ae, numCols, mkColTypeAt, cp.opts.NullSemantics); cok {
					if cMode == cb1b14AggCastIdentity {
						fk = aggFastField
						fslot = cSlot
						sk = slotKinds[cSlot]
						if isFltOut {
							sk = mkValFloat64
						}
					} else if len(cp.preProject) == 0 {
						vSlot, vok := addVirtualCol(cb1b11VColSpec{
							kind:     cb1b11VColCastFloat64,
							castSlot: cSlot,
							castMode: cMode,
						})
						if !vok {
							return nil, false
						}
						fk = aggFastField
						fslot = vSlot
						sk = mkValFloat64
						isVirtualSlot = true
					}
				}
			}
			if !isVirtualSlot {
				if fk == aggFastNone || fslot < 0 || fslot >= numCols {
					sc, sok := getCB1B11SC()
					if !sok {
						return nil, false
					}
					if (a.op == AggMin || a.op == AggMax) && sc != nil {
						if target, fCond, hasF, uok := sc.unwrapFilteredDistinct(ae); uok && hasF {
							if ts, tok := sc.matchStrOperand(target); tok {
								vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts, filterCond: fCond})
								if !vok {
									return nil, false
								}
								fk = aggFastField
								fslot = vSlot
								sk = mkValString
								isVirtualSlot = true
							}
						}
						if !isVirtualSlot {
							if ts, tok := sc.matchTrimExpr(ae); tok {
								vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColTrimString, trimSpec: ts})
								if !vok {
									return nil, false
								}
								fk = aggFastField
								fslot = vSlot
								sk = mkValString
								isVirtualSlot = true
							}
						}
					}
					if !isVirtualSlot {
						ie, iok := sc.compileIntExpr(ae, 0)
						if !iok {
							return nil, false
						}
						vSlot, vok := addVirtualCol(cb1b11VColSpec{kind: cb1b11VColIntExpr, intExpr: ie})
						if !vok {
							return nil, false
						}
						fk = aggFastField
						fslot = vSlot
						fconst = 0
						sk = mkValInt64
						isVirtualSlot = true
					}
				} else {
					sk = slotKinds[fslot]
				}
			}
			// Arithmetic fast exprs (col +/-/* const) only apply to int64 SUM/AVG under non-Mongo semantics.
			if fk != aggFastField {
				if cp.opts.NullSemantics == NullSemanticsMongo || sk != mkValInt64 || (a.op != AggSum && a.op != AggAvg) {
					return nil, false
				}
			}
			if sk == mkValString && (a.op == AggMin || a.op == AggMax) {
				if !isVirtualSlot && !recordSlot(fslot, mkValString) {
					return nil, false
				}
				k := mkAggMinString
				if a.op == AggMax {
					k = mkAggMaxString
				}
				spec := mkAggSpec{
					kind:      k,
					slot:      fslot,
					colKind:   mkValString,
					wordOff:   -1,
					strAggIdx: len(strAggs),
					arithKind: fk,
				}
				strAggs = append(strAggs, spec)
				aggs[i] = spec
				continue
			}
			if sk != mkValInt64 && sk != mkValFloat64 {
				return nil, false
			}
			if !isVirtualSlot && !recordSlot(fslot, sk) {
				return nil, false
			}
			spec := mkAggSpec{
				slot:      fslot,
				colKind:   sk,
				wordOff:   wordOff,
				strAggIdx: -1,
				arithKind: fk,
				arithVal:  fconst,
			}
			switch a.op {
			case AggSum:
				if sk == mkValInt64 {
					spec.kind = mkAggSumInt64
					wordOff += 3
				} else {
					spec.kind = mkAggSumFloat64
					wordOff += 2
				}
			case AggAvg:
				if sk == mkValInt64 {
					spec.kind = mkAggAvgInt64
				} else {
					spec.kind = mkAggAvgFloat64
				}
				wordOff += 2
			case AggMin:
				if sk == mkValInt64 {
					spec.kind = mkAggMinInt64
				} else {
					spec.kind = mkAggMinFloat64
				}
				wordOff += 2
			case AggMax:
				if sk == mkValInt64 {
					spec.kind = mkAggMaxInt64
				} else {
					spec.kind = mkAggMaxFloat64
				}
				wordOff += 2
			}
			aggs[i] = spec
		case AggCountDistinct:
			sc, sok := getCB1B11SC()
			if !sok {
				return nil, false
			}
			target, fCond, hasF, uok := sc.unwrapFilteredDistinct(a.expr)
			if !uok {
				return nil, false
			}
			// Keep plain single-column ExprFieldRef COUNT(DISTINCT) on dedicated
			// PairHash / DictDistinctPart / Roaring executors unless computed or filtered.
			isPlainField := !hasF && target.kind == ExprFieldRef && len(target.subPath) == 0
			if isPlainField {
				return nil, false
			}
			ie, iok := sc.compileIntExpr(target, 0)
			if !iok {
				return nil, false
			}
			if !ie.allNull {
				if ie.maxVal < ie.minVal || uint64(ie.maxVal)-uint64(ie.minVal) >= 64 {
					return nil, false
				}
			}
			vSlot, vok := addVirtualCol(cb1b11VColSpec{
				kind:       cb1b11VColIntExpr,
				intExpr:    ie,
				filterCond: fCond,
			})
			if !vok {
				return nil, false
			}
			aggs[i] = mkAggSpec{
				kind:      mkAggBitmaskDistinct64,
				slot:      vSlot,
				colKind:   mkValInt64,
				wordOff:   wordOff,
				strAggIdx: -1,
				arithVal:  ie.minVal,
			}
			wordOff++
		default:
			return nil, false
		}
	}

	// Ensure any unreferenced PreProject expressions are infallible so we never
	// suppress a runtime evaluation error.
	for _, pp := range cp.preProject {
		if !preProjReferenced[pp.slotIdx] && !isInfallibleTopNExpr(pp.expr) {
			return nil, false
		}
	}

	refSlots := make([]int, 0, refSlotCount)
	for s := 0; s < numCols; s++ {
		if refSeen[s] {
			refSlots = append(refSlots, s)
		}
	}

	hasStrColKey := false
	hasVirtualStrKey := false
	numStrKeys := 0
	strKeyIdx := make([]int, len(keys))
	dictRefSlots := make([]bool, numCols+len(virtualCols))
	for i := range keys {
		if keys[i].valKind == mkValString {
			strKeyIdx[i] = numStrKeys
			numStrKeys++
		} else {
			strKeyIdx[i] = -1
		}
		switch keys[i].kind {
		case mkKeyDirectString:
			hasStrColKey = true
			if keys[i].slot < numCols {
				dictRefSlots[keys[i].slot] = true
			} else {
				hasVirtualStrKey = true
			}
		case mkKeyCase:
			if keys[i].elseVal.kind == mkCaseValColString {
				hasStrColKey = true
				if keys[i].elseVal.slot < numCols {
					dictRefSlots[keys[i].elseVal.slot] = true
				}
			}
			for j := range keys[i].branches {
				if keys[i].branches[j].thenVal.kind == mkCaseValColString {
					hasStrColKey = true
					if keys[i].branches[j].thenVal.slot < numCols {
						dictRefSlots[keys[i].branches[j].thenVal.slot] = true
					}
				}
			}
		}
	}
	for i := range strAggs {
		if strAggs[i].slot < numCols {
			dictRefSlots[strAggs[i].slot] = true
		}
	}
	dictRefBytes := 0
	if hasStrColKey && numStrKeys > 0 {
		dictRefBytes = (numStrKeys + 7) / 8
	}

	return &mkPlan{
		keys:             keys,
		aggs:             aggs,
		strAggs:          strAggs,
		nullBytes:        (len(keys) + 7) / 8,
		aggStride:        wordOff,
		numStrAggs:       len(strAggs),
		countStarOnly:    countStarOnly,
		countStarAggIdx:  0,
		hasStrColKey:     hasStrColKey,
		numStrKeys:       numStrKeys,
		strKeyIdx:        strKeyIdx,
		dictRefBytes:     dictRefBytes,
		dictRefSlots:     dictRefSlots,
		referencedSlots:  refSlots,
		referencedSlotMk: refSlotMk,
		virtualCols:      virtualCols,
		hasVirtualStrKey: hasVirtualStrKey,
	}, true
}

func binOpToMKCmp(op BinaryOp) (mkCmpOp, bool) {
	switch op {
	case OpEq:
		return mkCmpEq, true
	case OpNeq:
		return mkCmpNeq, true
	case OpLt:
		return mkCmpLt, true
	case OpLte:
		return mkCmpLte, true
	case OpGt:
		return mkCmpGt, true
	case OpGte:
		return mkCmpGte, true
	default:
		return 0, false
	}
}

func flipMKCmp(op mkCmpOp) mkCmpOp {
	switch op {
	case mkCmpLt:
		return mkCmpGt
	case mkCmpLte:
		return mkCmpGte
	case mkCmpGt:
		return mkCmpLt
	case mkCmpGte:
		return mkCmpLte
	default:
		return op
	}
}

// ============================================================================
// Per-batch typed column accessors & CASE WHEN fast evaluators
// ============================================================================

type mkStrRepr uint8

const (
	mkStrReprFlatDict  mkStrRepr = iota // DictArena + DictOffsets + DictCodes
	mkStrReprDictBytes                  // DictBytes + DictCodes
	mkStrReprDictStr                    // Dict + DictCodes
	mkStrReprFlatStr                    // Strings
)

type mkBatchStrCol struct {
	repr         mkStrRepr
	nullable     bool
	valid        []bool
	missing      []bool
	dictCodes    []int64
	dictCodesU32 []uint32
	dictArena    []byte
	dictOffsets  []uint32
	dictBytes    [][]byte
	dictStrs     []string
	dictHashes   []uint64
	flatStrs     []string
	dictRefID    uint32 // >0 when backed by a query-scoped pinned immutable flat dictionary
	dictSorted   bool   // true when dictionary codes are verified lexicographically non-decreasing
	emptyCode    uint64 // code of "" when known (e.g. 0), else ^uint64(0)
}

func prepareMKBatchStrCol(col *collections.ProjectedColumnSlice) mkBatchStrCol {
	sc := mkBatchStrCol{
		nullable:   col.Valid != nil || col.Missing != nil,
		valid:      col.Valid,
		missing:    col.Missing,
		dictHashes: col.DictHashes,
		dictSorted: col.DictSorted,
		emptyCode:  ^uint64(0),
	}
	switch {
	case len(col.DictOffsets) > 1:
		sc.repr = mkStrReprFlatDict
		sc.dictCodes = col.DictCodes
		sc.dictCodesU32 = col.DictCodesU32
		sc.dictArena = col.DictArena
		sc.dictOffsets = col.DictOffsets
	case col.DictBytes != nil:
		sc.repr = mkStrReprDictBytes
		sc.dictCodes = col.DictCodes
		sc.dictCodesU32 = col.DictCodesU32
		sc.dictBytes = col.DictBytes
	case col.Dict != nil:
		sc.repr = mkStrReprDictStr
		sc.dictCodes = col.DictCodes
		sc.dictCodesU32 = col.DictCodesU32
		sc.dictStrs = col.Dict
	default:
		sc.repr = mkStrReprFlatStr
		sc.flatStrs = col.Strings
	}
	return sc
}

func (sc *mkBatchStrCol) hasCodes(rows int) bool {
	return len(sc.dictCodesU32) >= rows || len(sc.dictCodes) >= rows
}

func (sc *mkBatchStrCol) codeAt(r int) (int64, bool) {
	if r < len(sc.dictCodesU32) {
		return int64(sc.dictCodesU32[r]), true
	}
	if r < len(sc.dictCodes) {
		return sc.dictCodes[r], true
	}
	return 0, false
}

// readWithHash returns (bytes, str, useStr, strHash, ok). ok==false means NULL/Missing.
// When ok==true, strHash equals xxh3.Hash(bytes) (with empty string = radixEmptyStrHash),
// using precomputed DictHashes when available and falling back to xxh3 otherwise.
func (sc *mkBatchStrCol) readWithHash(r int) ([]byte, string, bool, uint64, bool) {
	if sc.nullable {
		if (sc.missing != nil && sc.missing[r]) || (sc.valid != nil && !sc.valid[r]) {
			return nil, "", false, 0, false
		}
	}
	switch sc.repr {
	case mkStrReprFlatDict:
		if code, ok := sc.codeAt(r); ok {
			if uint64(code) < uint64(len(sc.dictOffsets)-1) {
				b := sc.dictArena[sc.dictOffsets[code]:sc.dictOffsets[code+1]]
				if uint64(code) < uint64(len(sc.dictHashes)) {
					return b, "", false, sc.dictHashes[code], true
				}
				return b, "", false, radixHashStrBytes(b), true
			}
		}
		return nil, "", false, 0, false
	case mkStrReprDictBytes:
		if code, ok := sc.codeAt(r); ok {
			if uint64(code) < uint64(len(sc.dictBytes)) {
				b := sc.dictBytes[code]
				if uint64(code) < uint64(len(sc.dictHashes)) {
					return b, "", false, sc.dictHashes[code], true
				}
				return b, "", false, radixHashStrBytes(b), true
			}
		}
		return nil, "", false, 0, false
	case mkStrReprDictStr:
		if code, ok := sc.codeAt(r); ok {
			if uint64(code) < uint64(len(sc.dictStrs)) {
				s := sc.dictStrs[code]
				if uint64(code) < uint64(len(sc.dictHashes)) {
					return nil, s, true, sc.dictHashes[code], true
				}
				return nil, s, true, radixHashStrString(s), true
			}
		}
		return nil, "", false, 0, false
	default:
		if r < len(sc.flatStrs) {
			s := sc.flatStrs[r]
			return nil, s, true, radixHashStrString(s), true
		}
		return nil, "", false, 0, false
	}
}

// readStr returns (bytes, str, useStr, ok). ok==false means NULL/Missing.
func (sc *mkBatchStrCol) read(r int) ([]byte, string, bool, bool) {
	if sc.nullable {
		if (sc.missing != nil && sc.missing[r]) || (sc.valid != nil && !sc.valid[r]) {
			return nil, "", false, false
		}
	}
	switch sc.repr {
	case mkStrReprFlatDict:
		if code, ok := sc.codeAt(r); ok {
			if code >= 0 && int(code)+1 < len(sc.dictOffsets) {
				return sc.dictArena[sc.dictOffsets[code]:sc.dictOffsets[code+1]], "", false, true
			}
		}
		return nil, "", false, false
	case mkStrReprDictBytes:
		if code, ok := sc.codeAt(r); ok {
			if code >= 0 && int(code) < len(sc.dictBytes) {
				return sc.dictBytes[code], "", false, true
			}
		}
		return nil, "", false, false
	case mkStrReprDictStr:
		if code, ok := sc.codeAt(r); ok {
			if code >= 0 && int(code) < len(sc.dictStrs) {
				return nil, sc.dictStrs[code], true, true
			}
		}
		return nil, "", false, false
	default:
		if r < len(sc.flatStrs) {
			return nil, sc.flatStrs[r], true, true
		}
		return nil, "", false, false
	}
}

func mkEvalIntCmp(a, b int64, op mkCmpOp) bool {
	switch op {
	case mkCmpEq:
		return a == b
	case mkCmpNeq:
		return a != b
	case mkCmpLt:
		return a < b
	case mkCmpLte:
		return a <= b
	case mkCmpGt:
		return a > b
	case mkCmpGte:
		return a >= b
	default:
		return false
	}
}

func mkEvalBytesCmp(a []byte, aStr string, useStr bool, b []byte, op mkCmpOp) bool {
	var c int
	if !useStr {
		if op == mkCmpEq {
			return bytes.Equal(a, b)
		}
		if op == mkCmpNeq {
			return !bytes.Equal(a, b)
		}
		c = bytes.Compare(a, b)
	} else {
		if op == mkCmpEq {
			return len(aStr) == len(b) && aStr == string(b)
		}
		if op == mkCmpNeq {
			return len(aStr) != len(b) || aStr != string(b)
		}
		c = bytes.Compare([]byte(aStr), b)
	}
	switch op {
	case mkCmpLt:
		return c < 0
	case mkCmpLte:
		return c <= 0
	case mkCmpGt:
		return c > 0
	case mkCmpGte:
		return c >= 0
	default:
		return false
	}
}

func evalMKFastConj(cols []collections.ProjectedColumnSlice, preds []mkFastIntPred, r int) bool {
	for i := range preds {
		p := &preds[i]
		col := &cols[p.slot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) {
			return false
		}
		if p.isBool {
			if r >= len(col.Bools) {
				return false
			}
			v := col.Bools[r]
			if p.op == mkCmpEq {
				if v != p.bVal {
					return false
				}
			} else if v == p.bVal {
				return false
			}
			continue
		}
		if r >= len(col.Int64s) || !mkEvalIntCmp(col.Int64s[r], p.intVal, p.op) {
			return false
		}
	}
	return true
}

// evalMKFastConjNonNull is the zero-null-check fast path when all columns
// referenced by preds have Valid==nil && Missing==nil and len>=batch.Rows.
func evalMKFastConjNonNull(cols []collections.ProjectedColumnSlice, preds []mkFastIntPred, r int) bool {
	for i := range preds {
		p := &preds[i]
		if p.isBool {
			v := cols[p.slot].Bools[r]
			if p.op == mkCmpEq {
				if v != p.bVal {
					return false
				}
			} else if v == p.bVal {
				return false
			}
			continue
		}
		if !mkEvalIntCmp(cols[p.slot].Int64s[r], p.intVal, p.op) {
			return false
		}
	}
	return true
}

// evalMKCondTri evaluates a general SQL 3-valued condition tree directly on
// typed column slices: returns -1 (Unknown/NULL), 0 (False), or 1 (True).
func evalMKCondTri(cols []collections.ProjectedColumnSlice, strCols []mkBatchStrCol, n *mkCondNode, r int) int8 {
	switch n.kind {
	case mkCondConstBool:
		return n.triVal
	case mkCondAnd:
		l := evalMKCondTri(cols, strCols, n.left, r)
		if l == 0 {
			return 0
		}
		rv := evalMKCondTri(cols, strCols, n.right, r)
		if rv == 0 {
			return 0
		}
		if l < 0 || rv < 0 {
			return -1
		}
		return 1
	case mkCondOr:
		l := evalMKCondTri(cols, strCols, n.left, r)
		if l == 1 {
			return 1
		}
		rv := evalMKCondTri(cols, strCols, n.right, r)
		if rv == 1 {
			return 1
		}
		if l < 0 || rv < 0 {
			return -1
		}
		return 0
	case mkCondNot:
		v := evalMKCondTri(cols, strCols, n.left, r)
		if v < 0 {
			return -1
		}
		if v == 0 {
			return 1
		}
		return 0
	case mkCondIsNull:
		col := &cols[n.slot]
		isNull := columnarRowIsNullOrMissing(col, r)
		if !isNull && col.Kind == collections.ProjectedColumnString {
			_, _, _, ok := strCols[n.slot].read(r)
			isNull = !ok
		}
		if isNull {
			return 1
		}
		return 0
	case mkCondIsNotNull:
		col := &cols[n.slot]
		isNull := columnarRowIsNullOrMissing(col, r)
		if !isNull && col.Kind == collections.ProjectedColumnString {
			_, _, _, ok := strCols[n.slot].read(r)
			isNull = !ok
		}
		if isNull {
			return 0
		}
		return 1
	case mkCondIntCmpLit:
		col := &cols[n.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
			return -1
		}
		if mkEvalIntCmp(col.Int64s[r], n.intVal, n.op) {
			return 1
		}
		return 0
	case mkCondIntCmpCol:
		ca := &cols[n.slot]
		cb := &cols[n.slotB]
		if columnarRowIsNullOrMissing(ca, r) || columnarRowIsNullOrMissing(cb, r) || r >= len(ca.Int64s) || r >= len(cb.Int64s) {
			return -1
		}
		if mkEvalIntCmp(ca.Int64s[r], cb.Int64s[r], n.op) {
			return 1
		}
		return 0
	case mkCondIntIn:
		col := &cols[n.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
			return -1
		}
		_, found := n.intSet[col.Int64s[r]]
		if found != n.negated {
			return 1
		}
		return 0
	case mkCondIntTruthy:
		col := &cols[n.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
			return -1
		}
		if col.Int64s[r] != 0 {
			return 1
		}
		return 0
	case mkCondBoolTruthy:
		col := &cols[n.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Bools) {
			return -1
		}
		if col.Bools[r] {
			return 1
		}
		return 0
	case mkCondBoolEqLit:
		col := &cols[n.slot]
		if columnarRowIsNullOrMissing(col, r) || r >= len(col.Bools) {
			return -1
		}
		eq := col.Bools[r] == n.boolVal
		if n.op == mkCmpNeq {
			eq = !eq
		}
		if eq {
			return 1
		}
		return 0
	case mkCondStrCmpLit:
		b, s, useStr, ok := strCols[n.slot].read(r)
		if !ok {
			return -1
		}
		if mkEvalBytesCmp(b, s, useStr, n.strVal, n.op) {
			return 1
		}
		return 0
	case mkCondStrIn:
		b, s, useStr, ok := strCols[n.slot].read(r)
		if !ok {
			return -1
		}
		var found bool
		if useStr {
			_, found = n.strSet[s]
		} else {
			_, found = n.strSet[string(b)]
		}
		if found != n.negated {
			return 1
		}
		return 0
	default:
		return -1
	}
}

// ============================================================================
// Canonical Binary Composite Key Codec
// ============================================================================
//
// Format:
//   [nullMask: nullBytes]
//   for each key k in 0..K-1:
//     if bit k of nullMask is 1: (nothing written — 0 bytes!)
//     else:
//       mkValInt64:  8 bytes little-endian uint64(v)
//       mkValBool:   1 byte (0 or 1)
//       mkValString: uvarint(len) + raw bytes
//
// Bijective with ValuesEqualForGroup across all K keys (KindMissing and
// KindNull both set nullMask bit k = 1 and decode to NullValue()).

func appendUvarintSlow(dst []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(dst, tmp[:n]...)
}

func appendUvarintFast(dst []byte, v uint64) []byte {
	if v < 0x80 {
		return append(dst, byte(v))
	}
	return appendUvarintSlow(dst, v)
}

func readUvarintSlow(src []byte) (uint64, int) {
	if len(src) > 1 && src[1] < 0x80 {
		return uint64(src[0]&0x7f) | (uint64(src[1]) << 7), 2
	}
	return binary.Uvarint(src)
}

func readUvarintFast(src []byte) (uint64, int) {
	if len(src) > 0 && src[0] < 0x80 {
		return uint64(src[0]), 1
	}
	return readUvarintSlow(src)
}

func appendMKStrBytes(dst []byte, b []byte) []byte {
	ln := len(b)
	if ln < 0x80 {
		dst = append(dst, byte(ln))
	} else {
		dst = appendUvarintSlow(dst, uint64(ln))
	}
	return append(dst, b...)
}

const (
	mkHashInit      uint64 = 0x2545f4914f6cdd1d
	mkHashNullVal   uint64 = 0xbf58476d1ce4e5b9
	mkHashBoolFalse uint64 = 0x517cc1b727220a95
	mkHashBoolTrue  uint64 = 0x94d049bb133111eb
	mkHashMul       uint64 = 0x9e3779b97f4a7c15
)

func mkMixKeyHash(h, eh uint64) uint64 {
	return (bits.RotateLeft64(h, 27) ^ eh) * mkHashMul
}

func appendMKCaseValWithHash(dst []byte, nullMask []byte, keyIdx int, cv *mkCaseVal, cols []collections.ProjectedColumnSlice, strCols []mkBatchStrCol, r int) ([]byte, uint64) {
	switch cv.kind {
	case mkCaseValNull:
		nullMask[keyIdx>>3] |= 1 << uint(keyIdx&7)
		return dst, mkHashNullVal
	case mkCaseValConstInt64:
		return binary.LittleEndian.AppendUint64(dst, uint64(cv.intVal)), uint64(cv.intVal)
	case mkCaseValConstBool:
		if cv.boolVal {
			return append(dst, 1), mkHashBoolTrue
		}
		return append(dst, 0), mkHashBoolFalse
	case mkCaseValConstString:
		dst = appendUvarintFast(dst, uint64(len(cv.strBytes)))
		return append(dst, cv.strBytes...), cv.strHash
	case mkCaseValColInt64:
		col := &cols[cv.slot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) || r >= len(col.Int64s) {
			nullMask[keyIdx>>3] |= 1 << uint(keyIdx&7)
			return dst, mkHashNullVal
		}
		v := col.Int64s[r]
		return binary.LittleEndian.AppendUint64(dst, uint64(v)), uint64(v)
	case mkCaseValColBool:
		col := &cols[cv.slot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) || r >= len(col.Bools) {
			nullMask[keyIdx>>3] |= 1 << uint(keyIdx&7)
			return dst, mkHashNullVal
		}
		if col.Bools[r] {
			return append(dst, 1), mkHashBoolTrue
		}
		return append(dst, 0), mkHashBoolFalse
	case mkCaseValColString:
		b, s, useStr, sh, ok := strCols[cv.slot].readWithHash(r)
		if !ok {
			nullMask[keyIdx>>3] |= 1 << uint(keyIdx&7)
			return dst, mkHashNullVal
		}
		if !useStr {
			dst = appendUvarintFast(dst, uint64(len(b)))
			return append(dst, b...), sh
		}
		dst = appendUvarintFast(dst, uint64(len(s)))
		return append(dst, s...), sh
	default:
		nullMask[keyIdx>>3] |= 1 << uint(keyIdx&7)
		return dst, mkHashNullVal
	}
}

// ============================================================================
// Per-Batch Hoisted Key Binder (Eliminates Per-Row Struct/Null/Repr Checks)
// ============================================================================

type mkBoundKeyKind uint8

const (
	mkBoundGeneral mkBoundKeyKind = iota
	mkBoundInt64NN
	mkBoundFlatDictStrNNHash
	mkBoundFlatDictStrNN
	mkBoundFlatDictStrNNHashDictRef
	mkBoundFlatDictStrNNDictRef
	mkBoundCaseEqFlatDictOrConstNN
)

type mkBoundKey struct {
	kind mkBoundKeyKind

	// mkBoundInt64NN
	ints []int64

	// mkBoundFlatDictStrNN / mkBoundFlatDictStrNNHash / DictRef / CASE flat-dict branch
	codes          []int64
	codesU32       []uint32
	arena          []byte
	offs           []uint32
	hashes         []uint64
	uDict          uint64
	refIDHi        uint64 // non-zero (uint64(refID)<<32) when zero-copy dict-ref is active
	emptyCode      uint64 // code of "" when known (e.g. 0), else ^uint64(0)
	refMaskByteOff int    // plan.nullBytes + (strKeyIdx >> 3)
	refMaskBit     byte   // 1 << (strKeyIdx & 7)

	// mkBoundCaseEqFlatDictOrConstNN (1-branch non-null eq1/eq2 CASE)
	isEq2      bool
	eq0        []int64
	eq1        []int64
	v0, v1     int64
	thenIsCol  bool   // true: then uses codes/arena/offs/hashes, else uses constBytes/constHash
	hasHashes  bool   // true: len(hashes) >= int(uDict)
	constBytes []byte // const branch bytes
	constHash  uint64 // precomputed xxh3 hash of constBytes
}

func (bk *mkBoundKey) codeAt(r int) int64 {
	if bk.codesU32 != nil {
		return int64(bk.codesU32[r])
	}
	return bk.codes[r]
}

func bindMKBatchKeys(
	dst []mkBoundKey,
	plan *mkPlan,
	cols []collections.ProjectedColumnSlice,
	strCols []mkBatchStrCol,
	caseConjNN [][]bool,
	rows int,
	useDictRef bool,
) []mkBoundKey {
	n := len(plan.keys)
	if cap(dst) < n {
		dst = make([]mkBoundKey, n)
	} else {
		dst = dst[:n]
	}
	nb := plan.nullBytes
	for ki := 0; ki < n; ki++ {
		ks := &plan.keys[ki]
		bk := mkBoundKey{kind: mkBoundGeneral}
		switch ks.kind {
		case mkKeyDirectInt64:
			col := &cols[ks.slot]
			if col.Valid == nil && col.Missing == nil && len(col.Int64s) >= rows {
				bk = mkBoundKey{
					kind: mkBoundInt64NN,
					ints: col.Int64s[:rows],
				}
			}
		case mkKeyDirectString:
			sc := &strCols[ks.slot]
			if sc.repr == mkStrReprFlatDict && !sc.nullable && sc.hasCodes(rows) && len(sc.dictOffsets) > 1 {
				dLen := len(sc.dictOffsets) - 1
				var codes64 []int64
				var codes32 []uint32
				if len(sc.dictCodesU32) >= rows {
					codes32 = sc.dictCodesU32[:rows]
				} else {
					codes64 = sc.dictCodes[:rows]
				}
				if useDictRef && sc.dictRefID != 0 {
					si := plan.strKeyIdx[ki]
					if len(sc.dictHashes) >= dLen {
						bk = mkBoundKey{
							kind:           mkBoundFlatDictStrNNHashDictRef,
							codes:          codes64,
							codesU32:       codes32,
							hashes:         sc.dictHashes[:dLen],
							uDict:          uint64(dLen),
							refIDHi:        uint64(sc.dictRefID) << 32,
							emptyCode:      sc.emptyCode,
							refMaskByteOff: nb + (si >> 3),
							refMaskBit:     byte(1 << uint(si&7)),
						}
					} else {
						bk = mkBoundKey{
							kind:           mkBoundFlatDictStrNNDictRef,
							codes:          codes64,
							codesU32:       codes32,
							arena:          sc.dictArena,
							offs:           sc.dictOffsets[:dLen+1],
							uDict:          uint64(dLen),
							refIDHi:        uint64(sc.dictRefID) << 32,
							emptyCode:      sc.emptyCode,
							refMaskByteOff: nb + (si >> 3),
							refMaskBit:     byte(1 << uint(si&7)),
						}
					}
				} else if len(sc.dictHashes) >= dLen {
					bk = mkBoundKey{
						kind:     mkBoundFlatDictStrNNHash,
						codes:    codes64,
						codesU32: codes32,
						arena:    sc.dictArena,
						offs:     sc.dictOffsets[:dLen+1],
						hashes:   sc.dictHashes[:dLen],
						uDict:    uint64(dLen),
					}
				} else {
					bk = mkBoundKey{
						kind:     mkBoundFlatDictStrNN,
						codes:    codes64,
						codesU32: codes32,
						arena:    sc.dictArena,
						offs:     sc.dictOffsets[:dLen+1],
						uDict:    uint64(dLen),
					}
				}
			}
		case mkKeyCase:
			if len(ks.branches) == 1 && caseConjNN[ki][0] {
				br := &ks.branches[0]
				if br.isSimpleEq1 || br.isSimpleEq2 {
					tv := &br.thenVal
					ev := &ks.elseVal
					if tv.kind == mkCaseValColString && ev.kind == mkCaseValConstString {
						sc := &strCols[tv.slot]
						if sc.repr == mkStrReprFlatDict && !sc.nullable && sc.hasCodes(rows) && len(sc.dictOffsets) > 1 {
							dLen := len(sc.dictOffsets) - 1
							var codes64 []int64
							var codes32 []uint32
							if len(sc.dictCodesU32) >= rows {
								codes32 = sc.dictCodesU32[:rows]
							} else {
								codes64 = sc.dictCodes[:rows]
							}
							bk = mkBoundKey{
								kind:       mkBoundCaseEqFlatDictOrConstNN,
								isEq2:      br.isSimpleEq2,
								eq0:        cols[br.eqSlot0].Int64s[:rows],
								v0:         br.eqVal0,
								thenIsCol:  true,
								codes:      codes64,
								codesU32:   codes32,
								arena:      sc.dictArena,
								offs:       sc.dictOffsets[:dLen+1],
								uDict:      uint64(dLen),
								constBytes: ev.strBytes,
								constHash:  ev.strHash,
							}
							if useDictRef && sc.dictRefID != 0 {
								si := plan.strKeyIdx[ki]
								bk.refIDHi = uint64(sc.dictRefID) << 32
								bk.emptyCode = sc.emptyCode
								bk.refMaskByteOff = nb + (si >> 3)
								bk.refMaskBit = byte(1 << uint(si&7))
							}
							if br.isSimpleEq2 {
								bk.eq1 = cols[br.eqSlot1].Int64s[:rows]
								bk.v1 = br.eqVal1
							}
							if len(sc.dictHashes) >= dLen {
								bk.hashes = sc.dictHashes[:dLen]
								bk.hasHashes = true
							}
						}
					} else if tv.kind == mkCaseValConstString && ev.kind == mkCaseValColString {
						sc := &strCols[ev.slot]
						if sc.repr == mkStrReprFlatDict && !sc.nullable && sc.hasCodes(rows) && len(sc.dictOffsets) > 1 {
							dLen := len(sc.dictOffsets) - 1
							var codes64 []int64
							var codes32 []uint32
							if len(sc.dictCodesU32) >= rows {
								codes32 = sc.dictCodesU32[:rows]
							} else {
								codes64 = sc.dictCodes[:rows]
							}
							bk = mkBoundKey{
								kind:       mkBoundCaseEqFlatDictOrConstNN,
								isEq2:      br.isSimpleEq2,
								eq0:        cols[br.eqSlot0].Int64s[:rows],
								v0:         br.eqVal0,
								thenIsCol:  false,
								codes:      codes64,
								codesU32:   codes32,
								arena:      sc.dictArena,
								offs:       sc.dictOffsets[:dLen+1],
								uDict:      uint64(dLen),
								constBytes: tv.strBytes,
								constHash:  tv.strHash,
							}
							if useDictRef && sc.dictRefID != 0 {
								si := plan.strKeyIdx[ki]
								bk.refIDHi = uint64(sc.dictRefID) << 32
								bk.emptyCode = sc.emptyCode
								bk.refMaskByteOff = nb + (si >> 3)
								bk.refMaskBit = byte(1 << uint(si&7))
							}
							if br.isSimpleEq2 {
								bk.eq1 = cols[br.eqSlot1].Int64s[:rows]
								bk.v1 = br.eqVal1
							}
							if len(sc.dictHashes) >= dLen {
								bk.hashes = sc.dictHashes[:dLen]
								bk.hasHashes = true
							}
						}
					}
				}
			}
		}
		dst[ki] = bk
	}
	return dst
}

// encodeAndHashMKRowKeyFixed is the tight zero-append cursor fast path when
// every bound key in the current batch has a small bounded encoded size
// (non-null int64, dict-ref string, or 1-branch eq1/eq2 CASE dict-ref/short-const).
func encodeAndHashMKRowKeyFixed(buf []byte, boundKeys []mkBoundKey, hdr int, r int) (int, uint64) {
	if hdr == 1 {
		buf[0] = 0
	} else if hdr == 2 {
		buf[0] = 0
		buf[1] = 0
	} else {
		clear(buf[:hdr])
	}
	pos := hdr
	h := mkHashInit
	for ki := range boundKeys {
		bk := &boundKeys[ki]
		var eh uint64
		switch bk.kind {
		case mkBoundInt64NN:
			v := bk.ints[r]
			binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(v))
			pos += 8
			eh = uint64(v)
		case mkBoundFlatDictStrNNHashDictRef:
			code := bk.codeAt(r)
			if uint64(code) < bk.uDict {
				if uint64(code) == bk.emptyCode {
					buf[pos] = 0
					pos++
					eh = radixEmptyStrHash
				} else {
					buf[bk.refMaskByteOff] |= bk.refMaskBit
					binary.LittleEndian.PutUint64(buf[pos:pos+8], bk.refIDHi|uint64(uint32(code)))
					pos += 8
					eh = bk.hashes[code]
				}
			} else {
				buf[ki>>3] |= 1 << uint(ki&7)
				eh = mkHashNullVal
			}
		case mkBoundFlatDictStrNNDictRef:
			code := bk.codeAt(r)
			if uint64(code) < bk.uDict {
				if uint64(code) == bk.emptyCode {
					buf[pos] = 0
					pos++
					eh = radixEmptyStrHash
				} else {
					buf[bk.refMaskByteOff] |= bk.refMaskBit
					binary.LittleEndian.PutUint64(buf[pos:pos+8], bk.refIDHi|uint64(uint32(code)))
					pos += 8
					eh = radixHashStrBytes(bk.arena[bk.offs[code]:bk.offs[code+1]])
				}
			} else {
				buf[ki>>3] |= 1 << uint(ki&7)
				eh = mkHashNullVal
			}
		case mkBoundCaseEqFlatDictOrConstNN:
			var hit bool
			if bk.isEq2 {
				hit = bk.eq0[r] == bk.v0 && bk.eq1[r] == bk.v1
			} else {
				hit = bk.eq0[r] == bk.v0
			}
			if hit == bk.thenIsCol {
				code := bk.codeAt(r)
				if uint64(code) < bk.uDict {
					if uint64(code) == bk.emptyCode {
						buf[pos] = 0
						pos++
						eh = radixEmptyStrHash
					} else {
						buf[bk.refMaskByteOff] |= bk.refMaskBit
						binary.LittleEndian.PutUint64(buf[pos:pos+8], bk.refIDHi|uint64(uint32(code)))
						pos += 8
						if bk.hasHashes {
							eh = bk.hashes[code]
						} else {
							eh = radixHashStrBytes(bk.arena[bk.offs[code]:bk.offs[code+1]])
						}
					}
				} else {
					buf[ki>>3] |= 1 << uint(ki&7)
					eh = mkHashNullVal
				}
			} else {
				cl := len(bk.constBytes)
				if cl == 0 {
					buf[pos] = 0
					pos++
				} else {
					buf[pos] = byte(cl)
					copy(buf[pos+1:pos+1+cl], bk.constBytes)
					pos += 1 + cl
				}
				eh = bk.constHash
			}
		}
		h = mkMixKeyHash(h, eh)
	}
	return pos, fmix64(h)
}

// encodeAndHashMKRowKeyBound is the hoisted per-batch fast path for
// encodeAndHashMKRowKey, avoiding per-row ProjectedColumnSlice indexing,
// null-bitmap checks, and representation dispatch for non-null int64,
// flat-dict string (both inline and zero-copy dict-ref), and 1-branch
// eq1/eq2 CASE keys.
func encodeAndHashMKRowKeyBound(
	dst []byte,
	boundKeys []mkBoundKey,
	plan *mkPlan,
	cols []collections.ProjectedColumnSlice,
	strCols []mkBatchStrCol,
	caseConjNonNull [][]bool,
	r int,
	useDictRef bool,
	fastFixedBound int,
) ([]byte, uint64) {
	nb := plan.nullBytes
	hdr := nb
	if useDictRef {
		hdr += plan.dictRefBytes
	}
	if fastFixedBound > 0 && cap(dst) >= fastFixedBound {
		kl, h := encodeAndHashMKRowKeyFixed(dst[:fastFixedBound], boundKeys, hdr, r)
		return dst[:kl], h
	}
	if cap(dst) < hdr {
		dst = make([]byte, hdr)
	} else {
		dst = dst[:hdr]
		if hdr == 1 {
			dst[0] = 0
		} else if hdr == 2 {
			dst[0] = 0
			dst[1] = 0
		} else {
			clear(dst)
		}
	}
	h := mkHashInit
	for ki := range boundKeys {
		bk := &boundKeys[ki]
		var eh uint64
		switch bk.kind {
		case mkBoundInt64NN:
			v := bk.ints[r]
			dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
			eh = uint64(v)
		case mkBoundFlatDictStrNNHashDictRef:
			code := bk.codeAt(r)
			if uint64(code) < bk.uDict {
				if uint64(code) == bk.emptyCode {
					dst = append(dst, 0)
					eh = radixEmptyStrHash
				} else {
					dst[bk.refMaskByteOff] |= bk.refMaskBit
					dst = binary.LittleEndian.AppendUint64(dst, bk.refIDHi|uint64(uint32(code)))
					eh = bk.hashes[code]
				}
			} else {
				dst[ki>>3] |= 1 << uint(ki&7)
				eh = mkHashNullVal
			}
		case mkBoundFlatDictStrNNDictRef:
			code := bk.codeAt(r)
			if uint64(code) < bk.uDict {
				if uint64(code) == bk.emptyCode {
					dst = append(dst, 0)
					eh = radixEmptyStrHash
				} else {
					dst[bk.refMaskByteOff] |= bk.refMaskBit
					dst = binary.LittleEndian.AppendUint64(dst, bk.refIDHi|uint64(uint32(code)))
					eh = radixHashStrBytes(bk.arena[bk.offs[code]:bk.offs[code+1]])
				}
			} else {
				dst[ki>>3] |= 1 << uint(ki&7)
				eh = mkHashNullVal
			}
		case mkBoundFlatDictStrNNHash:
			code := bk.codeAt(r)
			if uint64(code) < bk.uDict {
				b := bk.arena[bk.offs[code]:bk.offs[code+1]]
				dst = appendMKStrBytes(dst, b)
				eh = bk.hashes[code]
			} else {
				dst[ki>>3] |= 1 << uint(ki&7)
				eh = mkHashNullVal
			}
		case mkBoundFlatDictStrNN:
			code := bk.codeAt(r)
			if uint64(code) < bk.uDict {
				b := bk.arena[bk.offs[code]:bk.offs[code+1]]
				dst = appendMKStrBytes(dst, b)
				eh = radixHashStrBytes(b)
			} else {
				dst[ki>>3] |= 1 << uint(ki&7)
				eh = mkHashNullVal
			}
		case mkBoundCaseEqFlatDictOrConstNN:
			var hit bool
			if bk.isEq2 {
				hit = bk.eq0[r] == bk.v0 && bk.eq1[r] == bk.v1
			} else {
				hit = bk.eq0[r] == bk.v0
			}
			if hit == bk.thenIsCol {
				code := bk.codeAt(r)
				if uint64(code) < bk.uDict {
					if bk.refIDHi != 0 {
						if uint64(code) == bk.emptyCode {
							dst = append(dst, 0)
							eh = radixEmptyStrHash
						} else {
							dst[bk.refMaskByteOff] |= bk.refMaskBit
							dst = binary.LittleEndian.AppendUint64(dst, bk.refIDHi|uint64(uint32(code)))
							if bk.hasHashes {
								eh = bk.hashes[code]
							} else {
								eh = radixHashStrBytes(bk.arena[bk.offs[code]:bk.offs[code+1]])
							}
						}
					} else {
						b := bk.arena[bk.offs[code]:bk.offs[code+1]]
						dst = appendMKStrBytes(dst, b)
						if bk.hasHashes {
							eh = bk.hashes[code]
						} else {
							eh = radixHashStrBytes(b)
						}
					}
				} else {
					dst[ki>>3] |= 1 << uint(ki&7)
					eh = mkHashNullVal
				}
			} else {
				if len(bk.constBytes) == 0 {
					dst = append(dst, 0)
				} else {
					dst = appendMKStrBytes(dst, bk.constBytes)
				}
				eh = bk.constHash
			}
		default:
			dst, eh = encodeSingleMKKeyGeneral(dst, nb, ki, plan, &plan.keys[ki], cols, strCols, caseConjNonNull, r, useDictRef)
		}
		h = mkMixKeyHash(h, eh)
	}
	return dst, fmix64(h)
}

func appendMKDictRefStrCol(dst []byte, nb, ki int, plan *mkPlan, sc *mkBatchStrCol, r int) ([]byte, uint64) {
	if sc.nullable {
		if (sc.missing != nil && sc.missing[r]) || (sc.valid != nil && !sc.valid[r]) {
			dst[ki>>3] |= 1 << uint(ki&7)
			return dst, mkHashNullVal
		}
	}
	if code, ok := sc.codeAt(r); ok {
		if uint64(code) < uint64(len(sc.dictOffsets)-1) {
			if uint64(code) == sc.emptyCode {
				return append(dst, 0), radixEmptyStrHash
			}
			si := plan.strKeyIdx[ki]
			dst[nb+(si>>3)] |= byte(1 << uint(si&7))
			dst = binary.LittleEndian.AppendUint64(dst, (uint64(sc.dictRefID)<<32)|uint64(uint32(code)))
			if uint64(code) < uint64(len(sc.dictHashes)) {
				return dst, sc.dictHashes[code]
			}
			return dst, radixHashStrBytes(sc.dictArena[sc.dictOffsets[code]:sc.dictOffsets[code+1]])
		}
	}
	dst[ki>>3] |= 1 << uint(ki&7)
	return dst, mkHashNullVal
}

func encodeSingleMKKeyGeneral(
	dst []byte,
	nb int,
	ki int,
	plan *mkPlan,
	ks *mkKeySpec,
	cols []collections.ProjectedColumnSlice,
	strCols []mkBatchStrCol,
	caseConjNonNull [][]bool,
	r int,
	useDictRef bool,
) ([]byte, uint64) {
	switch ks.kind {
	case mkKeyDirectInt64:
		col := &cols[ks.slot]
		if col.Valid == nil && col.Missing == nil {
			v := col.Int64s[r]
			return binary.LittleEndian.AppendUint64(dst, uint64(v)), uint64(v)
		}
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) || r >= len(col.Int64s) {
			dst[ki>>3] |= 1 << uint(ki&7)
			return dst, mkHashNullVal
		}
		v := col.Int64s[r]
		return binary.LittleEndian.AppendUint64(dst, uint64(v)), uint64(v)
	case mkKeyDirectBool:
		col := &cols[ks.slot]
		if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) || r >= len(col.Bools) {
			dst[ki>>3] |= 1 << uint(ki&7)
			return dst, mkHashNullVal
		}
		if col.Bools[r] {
			return append(dst, 1), mkHashBoolTrue
		}
		return append(dst, 0), mkHashBoolFalse
	case mkKeyDirectString:
		sc := &strCols[ks.slot]
		if useDictRef && sc.dictRefID != 0 {
			return appendMKDictRefStrCol(dst, nb, ki, plan, sc, r)
		}
		b, s, useStr, sh, ok := sc.readWithHash(r)
		if !ok {
			dst[ki>>3] |= 1 << uint(ki&7)
			return dst, mkHashNullVal
		}
		if !useStr {
			return appendMKStrBytes(dst, b), sh
		}
		dst = appendUvarintFast(dst, uint64(len(s)))
		return append(dst, s...), sh
	case mkKeyConst:
		return appendMKCaseValWithHash(dst, dst[:nb], ki, &ks.constVal, cols, strCols, r)
	case mkKeyCase:
		var chosen *mkCaseVal
		nn := caseConjNonNull[ki]
		if len(ks.branches) == 1 && nn[0] {
			br := &ks.branches[0]
			var hit bool
			if br.isSimpleEq2 {
				hit = cols[br.eqSlot0].Int64s[r] == br.eqVal0 && cols[br.eqSlot1].Int64s[r] == br.eqVal1
			} else if br.isSimpleEq1 {
				hit = cols[br.eqSlot0].Int64s[r] == br.eqVal0
			} else {
				hit = evalMKFastConjNonNull(cols, br.fastConj, r)
			}
			if hit {
				chosen = &br.thenVal
			} else {
				chosen = &ks.elseVal
			}
		} else {
			chosen = &ks.elseVal
			for bi := range ks.branches {
				br := &ks.branches[bi]
				if br.fastConj != nil {
					if nn[bi] {
						if evalMKFastConjNonNull(cols, br.fastConj, r) {
							chosen = &br.thenVal
							break
						}
					} else if evalMKFastConj(cols, br.fastConj, r) {
						chosen = &br.thenVal
						break
					}
				} else if evalMKCondTri(cols, strCols, br.cond, r) == 1 {
					chosen = &br.thenVal
					break
				}
			}
		}
		switch chosen.kind {
		case mkCaseValConstString:
			if len(chosen.strBytes) == 0 {
				return append(dst, 0), chosen.strHash
			}
			return appendMKStrBytes(dst, chosen.strBytes), chosen.strHash
		case mkCaseValColString:
			sc := &strCols[chosen.slot]
			if useDictRef && sc.dictRefID != 0 {
				return appendMKDictRefStrCol(dst, nb, ki, plan, sc, r)
			}
			if sc.repr == mkStrReprFlatDict && !sc.nullable {
				code, ok := sc.codeAt(r)
				if ok && uint64(code) < uint64(len(sc.dictOffsets)-1) {
					b := sc.dictArena[sc.dictOffsets[code]:sc.dictOffsets[code+1]]
					dst = appendMKStrBytes(dst, b)
					if uint64(code) < uint64(len(sc.dictHashes)) {
						return dst, sc.dictHashes[code]
					}
					return dst, radixHashStrBytes(b)
				}
				dst[ki>>3] |= 1 << uint(ki&7)
				return dst, mkHashNullVal
			}
			return appendMKCaseValWithHash(dst, dst[:nb], ki, chosen, cols, strCols, r)
		default:
			return appendMKCaseValWithHash(dst, dst[:nb], ki, chosen, cols, strCols, r)
		}
	default:
		return dst, mkHashNullVal
	}
}

// encodeMKRowKey encodes all K composite keys for row r into dst[:0], returning
// the encoded slice (which may reallocate only if dst capacity is exceeded).
func encodeMKRowKey(
	dst []byte,
	plan *mkPlan,
	cols []collections.ProjectedColumnSlice,
	strCols []mkBatchStrCol,
	caseConjNonNull [][]bool,
	r int,
) []byte {
	out, _ := encodeAndHashMKRowKey(dst, plan, cols, strCols, caseConjNonNull, r)
	return out
}

// encodeAndHashMKRowKey encodes all K composite keys for row r into dst[:0]
// while simultaneously computing a deterministic, representation-independent
// 64-bit composite hash using cached per-code DictHashes whenever available.
func encodeAndHashMKRowKey(
	dst []byte,
	plan *mkPlan,
	cols []collections.ProjectedColumnSlice,
	strCols []mkBatchStrCol,
	caseConjNonNull [][]bool,
	r int,
) ([]byte, uint64) {
	nb := plan.nullBytes
	if cap(dst) < nb {
		dst = make([]byte, nb)
	} else {
		dst = dst[:nb]
		if nb == 1 {
			dst[0] = 0
		} else {
			clear(dst)
		}
	}
	h := mkHashInit
	for ki := range plan.keys {
		ks := &plan.keys[ki]
		var eh uint64
		switch ks.kind {
		case mkKeyDirectInt64:
			col := &cols[ks.slot]
			if col.Valid == nil && col.Missing == nil {
				v := col.Int64s[r]
				dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
				eh = uint64(v)
			} else if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) || r >= len(col.Int64s) {
				dst[ki>>3] |= 1 << uint(ki&7)
				eh = mkHashNullVal
			} else {
				v := col.Int64s[r]
				dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
				eh = uint64(v)
			}
		case mkKeyDirectBool:
			col := &cols[ks.slot]
			if (col.Missing != nil && col.Missing[r]) || (col.Valid != nil && !col.Valid[r]) || r >= len(col.Bools) {
				dst[ki>>3] |= 1 << uint(ki&7)
				eh = mkHashNullVal
			} else if col.Bools[r] {
				dst = append(dst, 1)
				eh = mkHashBoolTrue
			} else {
				dst = append(dst, 0)
				eh = mkHashBoolFalse
			}
		case mkKeyDirectString:
			sc := &strCols[ks.slot]
			if sc.repr == mkStrReprFlatDict && !sc.nullable {
				code, ok := sc.codeAt(r)
				if ok && uint64(code) < uint64(len(sc.dictOffsets)-1) {
					b := sc.dictArena[sc.dictOffsets[code]:sc.dictOffsets[code+1]]
					dst = appendMKStrBytes(dst, b)
					if uint64(code) < uint64(len(sc.dictHashes)) {
						eh = sc.dictHashes[code]
					} else {
						eh = radixHashStrBytes(b)
					}
				} else {
					dst[ki>>3] |= 1 << uint(ki&7)
					eh = mkHashNullVal
				}
			} else {
				b, s, useStr, sh, ok := sc.readWithHash(r)
				if !ok {
					dst[ki>>3] |= 1 << uint(ki&7)
					eh = mkHashNullVal
				} else if !useStr {
					dst = appendMKStrBytes(dst, b)
					eh = sh
				} else {
					dst = appendUvarintFast(dst, uint64(len(s)))
					dst = append(dst, s...)
					eh = sh
				}
			}
		case mkKeyConst:
			dst, eh = appendMKCaseValWithHash(dst, dst[:nb], ki, &ks.constVal, cols, strCols, r)
		case mkKeyCase:
			var chosen *mkCaseVal
			nn := caseConjNonNull[ki]
			if len(ks.branches) == 1 && nn[0] {
				br := &ks.branches[0]
				var hit bool
				if br.isSimpleEq2 {
					hit = cols[br.eqSlot0].Int64s[r] == br.eqVal0 && cols[br.eqSlot1].Int64s[r] == br.eqVal1
				} else if br.isSimpleEq1 {
					hit = cols[br.eqSlot0].Int64s[r] == br.eqVal0
				} else {
					hit = evalMKFastConjNonNull(cols, br.fastConj, r)
				}
				if hit {
					chosen = &br.thenVal
				} else {
					chosen = &ks.elseVal
				}
			} else {
				chosen = &ks.elseVal
				for bi := range ks.branches {
					br := &ks.branches[bi]
					if br.fastConj != nil {
						if nn[bi] {
							if evalMKFastConjNonNull(cols, br.fastConj, r) {
								chosen = &br.thenVal
								break
							}
						} else if evalMKFastConj(cols, br.fastConj, r) {
							chosen = &br.thenVal
							break
						}
					} else if evalMKCondTri(cols, strCols, br.cond, r) == 1 {
						chosen = &br.thenVal
						break
					}
				}
			}
			// Inline the two hottest CASE result kinds (flat-dict string & const string).
			switch chosen.kind {
			case mkCaseValConstString:
				if len(chosen.strBytes) == 0 {
					dst = append(dst, 0)
				} else {
					dst = appendMKStrBytes(dst, chosen.strBytes)
				}
				eh = chosen.strHash
			case mkCaseValColString:
				sc := &strCols[chosen.slot]
				if sc.repr == mkStrReprFlatDict && !sc.nullable {
					code, ok := sc.codeAt(r)
					if ok && uint64(code) < uint64(len(sc.dictOffsets)-1) {
						b := sc.dictArena[sc.dictOffsets[code]:sc.dictOffsets[code+1]]
						dst = appendMKStrBytes(dst, b)
						if uint64(code) < uint64(len(sc.dictHashes)) {
							eh = sc.dictHashes[code]
						} else {
							eh = radixHashStrBytes(b)
						}
					} else {
						dst[ki>>3] |= 1 << uint(ki&7)
						eh = mkHashNullVal
					}
				} else {
					dst, eh = appendMKCaseValWithHash(dst, dst[:nb], ki, chosen, cols, strCols, r)
				}
			default:
				dst, eh = appendMKCaseValWithHash(dst, dst[:nb], ki, chosen, cols, strCols, r)
			}
		}
		h = mkMixKeyHash(h, eh)
	}
	return dst, fmix64(h)
}

// mkEncodedKeysEqual compares two dict-ref-capable encoded composite keys
// semantically, resolving any 8-byte (refID<<32 | code) string dict-refs via
// dictRefs. Callers should first test byte-for-byte equality for the common
// same-part fast path and call this only on hash matches with differing bytes.
func mkEncodedKeysEqual(a, b []byte, plan *mkPlan, dictRefs []mkDictRef) bool {
	nb := plan.nullBytes
	rb := plan.dictRefBytes
	hdr := nb + rb
	if len(a) < hdr || len(b) < hdr {
		return false
	}
	for i := 0; i < nb; i++ {
		if a[i] != b[i] {
			return false
		}
	}
	nullMask := a[:nb]
	refMaskA := a[nb:hdr]
	refMaskB := b[nb:hdr]
	posA := hdr
	posB := hdr
	for ki := range plan.keys {
		if (nullMask[ki>>3] & (1 << uint(ki&7))) != 0 {
			continue
		}
		switch plan.keys[ki].valKind {
		case mkValInt64:
			if binary.LittleEndian.Uint64(a[posA:posA+8]) != binary.LittleEndian.Uint64(b[posB:posB+8]) {
				return false
			}
			posA += 8
			posB += 8
		case mkValBool:
			if a[posA] != b[posB] {
				return false
			}
			posA++
			posB++
		case mkValString:
			si := plan.strKeyIdx[ki]
			bit := byte(1 << uint(si&7))
			isRefA := (refMaskA[si>>3] & bit) != 0
			isRefB := (refMaskB[si>>3] & bit) != 0
			if isRefA && isRefB {
				rcA := binary.LittleEndian.Uint64(a[posA : posA+8])
				rcB := binary.LittleEndian.Uint64(b[posB : posB+8])
				posA += 8
				posB += 8
				if rcA == rcB {
					continue
				}
				if !bytes.Equal(resolveMKDictRef(dictRefs, rcA), resolveMKDictRef(dictRefs, rcB)) {
					return false
				}
				continue
			}
			var sa, sb []byte
			if isRefA {
				rcA := binary.LittleEndian.Uint64(a[posA : posA+8])
				posA += 8
				sa = resolveMKDictRef(dictRefs, rcA)
			} else {
				ln, n := readUvarintFast(a[posA:])
				posA += n
				sa = a[posA : posA+int(ln)]
				posA += int(ln)
			}
			if isRefB {
				rcB := binary.LittleEndian.Uint64(b[posB : posB+8])
				posB += 8
				sb = resolveMKDictRef(dictRefs, rcB)
			} else {
				ln, n := readUvarintFast(b[posB:])
				posB += n
				sb = b[posB : posB+int(ln)]
				posB += int(ln)
			}
			if !bytes.Equal(sa, sb) {
				return false
			}
		}
	}
	return posA == len(a) && posB == len(b)
}

// decodeMKKeyBorrowedWithDictRefs decodes a dict-ref-capable composite key
// slice into dst[0..K-1], borrowing string slices directly from keyBytes or
// dictRefs (zero allocations).
func decodeMKKeyBorrowedWithDictRefs(keyBytes []byte, plan *mkPlan, dictRefs []mkDictRef, dst []Value) {
	nb := plan.nullBytes
	rb := plan.dictRefBytes
	nullMask := keyBytes[:nb]
	refMask := keyBytes[nb : nb+rb]
	pos := nb + rb
	for ki := range plan.keys {
		if (nullMask[ki>>3] & (1 << uint(ki&7))) != 0 {
			dst[ki] = NullValue()
			continue
		}
		switch plan.keys[ki].valKind {
		case mkValInt64:
			v := int64(binary.LittleEndian.Uint64(keyBytes[pos : pos+8]))
			pos += 8
			dst[ki] = Int64Value(v)
		case mkValBool:
			b := keyBytes[pos] != 0
			pos++
			dst[ki] = BoolValue(b)
		case mkValString:
			si := plan.strKeyIdx[ki]
			if (refMask[si>>3] & (1 << uint(si&7))) != 0 {
				rc := binary.LittleEndian.Uint64(keyBytes[pos : pos+8])
				pos += 8
				sb := resolveMKDictRef(dictRefs, rc)
				if len(sb) == 0 {
					dst[ki] = StringBytesValue(mkEmptyNonNilBytes)
				} else {
					dst[ki] = StringBytesValue(sb)
				}
				continue
			}
			ln, n := readUvarintFast(keyBytes[pos:])
			pos += n
			end := pos + int(ln)
			if ln == 0 {
				dst[ki] = StringBytesValue(mkEmptyNonNilBytes)
			} else {
				dst[ki] = StringBytesValue(keyBytes[pos:end])
			}
			pos = end
		}
	}
}

// decodeMKKeyBorrowed decodes a canonical composite key slice into dst[0..K-1].
// String values borrow slices directly from keyBytes (zero allocations).
func decodeMKKeyBorrowed(keyBytes []byte, plan *mkPlan, dst []Value) {
	nb := plan.nullBytes
	nullMask := keyBytes[:nb]
	pos := nb
	for ki := range plan.keys {
		if (nullMask[ki>>3] & (1 << uint(ki&7))) != 0 {
			dst[ki] = NullValue()
			continue
		}
		switch plan.keys[ki].valKind {
		case mkValInt64:
			v := int64(binary.LittleEndian.Uint64(keyBytes[pos : pos+8]))
			pos += 8
			dst[ki] = Int64Value(v)
		case mkValBool:
			b := keyBytes[pos] != 0
			pos++
			dst[ki] = BoolValue(b)
		case mkValString:
			ln, n := readUvarintFast(keyBytes[pos:])
			pos += n
			end := pos + int(ln)
			if ln == 0 {
				dst[ki] = StringBytesValue(mkEmptyNonNilBytes)
			} else {
				dst[ki] = StringBytesValue(keyBytes[pos:end])
			}
			pos = end
		}
	}
}

var mkEmptyNonNilBytes = []byte{}

// ============================================================================
// Aggregate Accumulators (Pointer-Free uint64 Word Layout)
// ============================================================================

func mkCompareFloat64(a, b float64) int {
	aNaN, bNaN := math.IsNaN(a), math.IsNaN(b)
	if aNaN && bNaN {
		return 0
	}
	if aNaN {
		return -1
	}
	if bNaN {
		return 1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func mkApplyIntArith(v int64, kind aggFastKind, c int64) int64 {
	switch kind {
	case aggFastFieldAddInt:
		return v + c
	case aggFastFieldSubInt:
		return v - c
	case aggFastFieldMulInt:
		return v * c
	default:
		return v
	}
}

func mkExtractRowAggWords(
	dst []uint64,
	plan *mkPlan,
	cols []collections.ProjectedColumnSlice,
	strCols []mkBatchStrCol,
	semantics NullSemantics,
	r int,
) {
	for i := range plan.aggs {
		a := &plan.aggs[i]
		off := a.wordOff
		switch a.kind {
		case mkAggCountStar:
			dst[off] = 1
		case mkAggCountCol:
			col := &cols[a.slot]
			if columnarRowIsNullOrMissing(col, r) {
				dst[off] = 0
			} else if col.Kind == collections.ProjectedColumnString {
				if _, _, _, ok := strCols[a.slot].read(r); ok {
					dst[off] = 1
				} else {
					dst[off] = 0
				}
			} else {
				dst[off] = 1
			}
		case mkAggSumInt64:
			col := &cols[a.slot]
			if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
				dst[off] = 0
				dst[off+1] = 0
				dst[off+2] = 0
			} else {
				v := mkApplyIntArith(col.Int64s[r], a.arithKind, a.arithVal)
				dst[off] = 1
				dst[off+1] = uint64(v)
				dst[off+2] = uint64(v >> 63)
			}
		case mkAggSumFloat64:
			col := &cols[a.slot]
			if columnarRowIsNullOrMissing(col, r) || r >= len(col.Float64s) {
				dst[off] = 0
				dst[off+1] = 0
			} else {
				f := col.Float64s[r]
				if semantics != NullSemanticsMongo && math.IsNaN(f) {
					dst[off] = 0
					dst[off+1] = 0
				} else {
					dst[off] = 1
					dst[off+1] = math.Float64bits(f)
				}
			}
		case mkAggAvgInt64:
			col := &cols[a.slot]
			if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
				dst[off] = 0
				dst[off+1] = 0
			} else {
				v := mkApplyIntArith(col.Int64s[r], a.arithKind, a.arithVal)
				dst[off] = 1
				dst[off+1] = math.Float64bits(float64(v))
			}
		case mkAggAvgFloat64:
			col := &cols[a.slot]
			if columnarRowIsNullOrMissing(col, r) || r >= len(col.Float64s) {
				dst[off] = 0
				dst[off+1] = 0
			} else {
				f := col.Float64s[r]
				if semantics != NullSemanticsMongo && math.IsNaN(f) {
					dst[off] = 0
					dst[off+1] = 0
				} else {
					dst[off] = 1
					dst[off+1] = math.Float64bits(f)
				}
			}
		case mkAggMinInt64, mkAggMaxInt64:
			col := &cols[a.slot]
			if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
				dst[off] = 0
				dst[off+1] = 0
			} else {
				v := mkApplyIntArith(col.Int64s[r], a.arithKind, a.arithVal)
				dst[off] = 1
				dst[off+1] = uint64(v)
			}
		case mkAggMinFloat64, mkAggMaxFloat64:
			col := &cols[a.slot]
			if columnarRowIsNullOrMissing(col, r) || r >= len(col.Float64s) {
				dst[off] = 0
				dst[off+1] = 0
			} else {
				dst[off] = 1
				dst[off+1] = math.Float64bits(col.Float64s[r])
			}
		case mkAggBitmaskDistinct64:
			col := &cols[a.slot]
			if columnarRowIsNullOrMissing(col, r) || r >= len(col.Int64s) {
				dst[off] = 0
			} else {
				bit := uint64(col.Int64s[r] - a.arithVal)
				if bit < 64 {
					dst[off] = uint64(1) << bit
				} else {
					dst[off] = 0
				}
			}
		}
	}
}

func mkAccumulateRowAggs(
	dst []uint64,
	plan *mkPlan,
	cols []collections.ProjectedColumnSlice,
	strCols []mkBatchStrCol,
	semantics NullSemantics,
	r int,
	isNew bool,
) {
	if isNew {
		mkExtractRowAggWords(dst, plan, cols, strCols, semantics, r)
		return
	}
	for i := range plan.aggs {
		a := &plan.aggs[i]
		off := a.wordOff
		switch a.kind {
		case mkAggCountStar:
			dst[off]++
		case mkAggCountCol:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) {
				if col.Kind != collections.ProjectedColumnString {
					dst[off]++
				} else if _, _, _, ok := strCols[a.slot].read(r); ok {
					dst[off]++
				}
			}
		case mkAggSumInt64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Int64s) {
				v := mkApplyIntArith(col.Int64s[r], a.arithKind, a.arithVal)
				dst[off]++
				newLo, carry := bits.Add64(dst[off+1], uint64(v), 0)
				dst[off+1] = newLo
				dst[off+2] = uint64(int64(dst[off+2]) + (v >> 63) + int64(carry))
			}
		case mkAggSumFloat64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Float64s) {
				f := col.Float64s[r]
				if semantics == NullSemanticsMongo || !math.IsNaN(f) {
					dst[off]++
					dst[off+1] = math.Float64bits(math.Float64frombits(dst[off+1]) + f)
				}
			}
		case mkAggAvgInt64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Int64s) {
				v := mkApplyIntArith(col.Int64s[r], a.arithKind, a.arithVal)
				dst[off]++
				dst[off+1] = math.Float64bits(math.Float64frombits(dst[off+1]) + float64(v))
			}
		case mkAggAvgFloat64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Float64s) {
				f := col.Float64s[r]
				if semantics == NullSemanticsMongo || !math.IsNaN(f) {
					dst[off]++
					dst[off+1] = math.Float64bits(math.Float64frombits(dst[off+1]) + f)
				}
			}
		case mkAggMinInt64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Int64s) {
				v := mkApplyIntArith(col.Int64s[r], a.arithKind, a.arithVal)
				if dst[off] == 0 || v < int64(dst[off+1]) {
					dst[off+1] = uint64(v)
				}
				dst[off]++
			}
		case mkAggMaxInt64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Int64s) {
				v := mkApplyIntArith(col.Int64s[r], a.arithKind, a.arithVal)
				if dst[off] == 0 || v > int64(dst[off+1]) {
					dst[off+1] = uint64(v)
				}
				dst[off]++
			}
		case mkAggMinFloat64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Float64s) {
				f := col.Float64s[r]
				if dst[off] == 0 || mkCompareFloat64(f, math.Float64frombits(dst[off+1])) < 0 {
					dst[off+1] = math.Float64bits(f)
				}
				dst[off]++
			}
		case mkAggMaxFloat64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Float64s) {
				f := col.Float64s[r]
				if dst[off] == 0 || mkCompareFloat64(f, math.Float64frombits(dst[off+1])) > 0 {
					dst[off+1] = math.Float64bits(f)
				}
				dst[off]++
			}
		case mkAggBitmaskDistinct64:
			col := &cols[a.slot]
			if !columnarRowIsNullOrMissing(col, r) && r < len(col.Int64s) {
				bit := uint64(col.Int64s[r] - a.arithVal)
				if bit < 64 {
					dst[off] |= uint64(1) << bit
				}
			}
		}
	}
}

func mkMergeAggWords(dst, src []uint64, plan *mkPlan) {
	for i := range plan.aggs {
		a := &plan.aggs[i]
		off := a.wordOff
		switch a.kind {
		case mkAggCountStar, mkAggCountCol:
			dst[off] += src[off]
		case mkAggSumInt64:
			if src[off] == 0 {
				continue
			}
			dst[off] += src[off]
			newLo, carry := bits.Add64(dst[off+1], src[off+1], 0)
			dst[off+1] = newLo
			dst[off+2] = uint64(int64(dst[off+2]) + int64(src[off+2]) + int64(carry))
		case mkAggSumFloat64, mkAggAvgInt64, mkAggAvgFloat64:
			if src[off] == 0 {
				continue
			}
			dst[off] += src[off]
			dst[off+1] = math.Float64bits(math.Float64frombits(dst[off+1]) + math.Float64frombits(src[off+1]))
		case mkAggMinInt64:
			if src[off] == 0 {
				continue
			}
			if dst[off] == 0 || int64(src[off+1]) < int64(dst[off+1]) {
				dst[off+1] = src[off+1]
			}
			dst[off] += src[off]
		case mkAggMaxInt64:
			if src[off] == 0 {
				continue
			}
			if dst[off] == 0 || int64(src[off+1]) > int64(dst[off+1]) {
				dst[off+1] = src[off+1]
			}
			dst[off] += src[off]
		case mkAggMinFloat64:
			if src[off] == 0 {
				continue
			}
			if dst[off] == 0 || mkCompareFloat64(math.Float64frombits(src[off+1]), math.Float64frombits(dst[off+1])) < 0 {
				dst[off+1] = src[off+1]
			}
			dst[off] += src[off]
		case mkAggMaxFloat64:
			if src[off] == 0 {
				continue
			}
			if dst[off] == 0 || mkCompareFloat64(math.Float64frombits(src[off+1]), math.Float64frombits(dst[off+1])) > 0 {
				dst[off+1] = src[off+1]
			}
			dst[off] += src[off]
		case mkAggBitmaskDistinct64:
			dst[off] |= src[off]
		}
	}
}

func mkFinalizeSigned128Sum(lo uint64, hi int64, semantics NullSemantics, exactIntSumString bool) Value {
	if int64(lo)>>63 == hi {
		return Int64Value(int64(lo))
	}
	var sb *big.Int
	if hi >= 0 {
		sb = new(big.Int).SetUint64(uint64(hi))
		sb.Lsh(sb, 64)
		sb.Or(sb, new(big.Int).SetUint64(lo))
	} else {
		negLo := -lo
		negHi := ^uint64(hi)
		if lo == 0 {
			negHi++
		}
		sb = new(big.Int).SetUint64(negHi)
		sb.Lsh(sb, 64)
		sb.Or(sb, new(big.Int).SetUint64(negLo))
		sb.Neg(sb)
	}
	if sb.IsInt64() {
		return Int64Value(sb.Int64())
	}
	if semantics != NullSemanticsMongo && sb.IsUint64() {
		return Uint64Value(sb.Uint64())
	}
	if exactIntSumString {
		return StringValue(sb.String())
	}
	f, _ := new(big.Float).SetInt(sb).Float64()
	return Float64Value(f)
}

const (
	mkStrAggUnset            uint64 = ^uint64(0)
	mkStrAggDictRefSorted    uint64 = ^uint64(0) - 1 // len=refID, cap=code, prefix8 unset (lazy)
	mkStrAggDictRefSortedPfx uint64 = ^uint64(0) - 2 // len=refID, cap=code, prefix8 valid
	mkStrAggDictRefUnsorted  uint64 = ^uint64(0) - 3 // len=refID, cap=code, prefix8 valid
	mkStrAggSlotSize         int64  = 24
)

// mkStrAggSlot is a 24-byte pointer-free slot storing the current best string
// for a MIN(str) / MAX(str) aggregate either as an inline byte-arena span
// (off < mkStrAggDictRefUnsorted) or as a zero-copy pinned dictionary reference
// (off in {mkStrAggDictRefSorted, mkStrAggDictRefSortedPfx, mkStrAggDictRefUnsorted},
// with len=refID and cap=code). off == mkStrAggUnset represents SQL/Mongo NULL.
type mkStrAggSlot struct {
	off     uint64
	len     uint32
	cap     uint32
	prefix8 uint64
}

func (s *mkStrAggSlot) isDictRef() bool {
	return s.off >= mkStrAggDictRefUnsorted && s.off != mkStrAggUnset
}

func (s *mkStrAggSlot) refCode() uint64 {
	return (uint64(s.len) << 32) | uint64(s.cap)
}

func mkResolveStrAggSlotBytes(slot *mkStrAggSlot, arena []byte, dictRefs []mkDictRef) []byte {
	if slot.isDictRef() {
		return resolveMKDictRef(dictRefs, slot.refCode())
	}
	return arena[slot.off : slot.off+uint64(slot.len)]
}

func mkEnsureStrAggSlotPrefix(slot *mkStrAggSlot, dictRefs []mkDictRef) {
	if slot.off == mkStrAggDictRefSorted {
		slot.prefix8 = bePrefix8(resolveMKDictRef(dictRefs, slot.refCode()))
		slot.off = mkStrAggDictRefSortedPfx
	}
}

func mkBePrefix8String(s string) uint64 {
	if len(s) >= 8 {
		return uint64(s[0])<<56 | uint64(s[1])<<48 | uint64(s[2])<<40 | uint64(s[3])<<32 |
			uint64(s[4])<<24 | uint64(s[5])<<16 | uint64(s[6])<<8 | uint64(s[7])
	}
	var v uint64
	for i := 0; i < len(s); i++ {
		v |= uint64(s[i]) << (56 - uint(i)*8)
	}
	return v
}

func mkCompareStringBytesAfterPrefix8(s string, b []byte) int {
	if len(s) >= 8 && len(b) >= 8 {
		s = s[8:]
		b = b[8:]
	}
	if s < string(b) {
		return -1
	}
	if s > string(b) {
		return 1
	}
	return 0
}

func mkUpdateStrAggDictRef(
	slot *mkStrAggSlot,
	arena []byte,
	refID, code uint32,
	sorted bool,
	candBytes []byte,
	dictRefs []mkDictRef,
	dictReg *mkDictRefRegistry,
	isMax bool,
) {
	if slot.off == mkStrAggUnset {
		if sorted {
			*slot = mkStrAggSlot{
				off: mkStrAggDictRefSorted,
				len: refID,
				cap: code,
			}
			return
		}
		if candBytes == nil {
			if dictRefs == nil && dictReg != nil {
				dictRefs = dictReg.loadSnapshot()
			}
			candBytes = resolveMKDictRef(dictRefs, (uint64(refID)<<32)|uint64(code))
		}
		*slot = mkStrAggSlot{
			off:     mkStrAggDictRefUnsorted,
			len:     refID,
			cap:     code,
			prefix8: bePrefix8(candBytes),
		}
		return
	}
	if slot.isDictRef() && slot.len == refID {
		if sorted && (slot.off == mkStrAggDictRefSorted || slot.off == mkStrAggDictRefSortedPfx) {
			if !isMax {
				if code < slot.cap {
					slot.cap = code
					slot.off = mkStrAggDictRefSorted
				}
			} else if code > slot.cap {
				slot.cap = code
				slot.off = mkStrAggDictRefSorted
			}
			return
		}
		if slot.cap == code {
			return
		}
	}
	if dictRefs == nil && dictReg != nil {
		dictRefs = dictReg.loadSnapshot()
	}
	if candBytes == nil {
		candBytes = resolveMKDictRef(dictRefs, (uint64(refID)<<32)|uint64(code))
	}
	candPfx := bePrefix8(candBytes)
	mkEnsureStrAggSlotPrefix(slot, dictRefs)
	if !isMax {
		if candPfx > slot.prefix8 {
			return
		}
		if candPfx == slot.prefix8 {
			cur := mkResolveStrAggSlotBytes(slot, arena, dictRefs)
			if compareBytesAfterPrefix8(candBytes, cur) >= 0 {
				return
			}
		}
	} else {
		if candPfx < slot.prefix8 {
			return
		}
		if candPfx == slot.prefix8 {
			cur := mkResolveStrAggSlotBytes(slot, arena, dictRefs)
			if compareBytesAfterPrefix8(candBytes, cur) <= 0 {
				return
			}
		}
	}
	tag := mkStrAggDictRefUnsorted
	if sorted {
		tag = mkStrAggDictRefSortedPfx
	}
	*slot = mkStrAggSlot{
		off:     tag,
		len:     refID,
		cap:     code,
		prefix8: candPfx,
	}
}

func mkUpdateStrAggBytes(slot *mkStrAggSlot, arena *[]byte, cand []byte, dictRefs []mkDictRef, dictReg *mkDictRefRegistry, isMax bool) {
	candPfx := bePrefix8(cand)
	if slot.off == mkStrAggUnset {
		off := uint64(len(*arena))
		*arena = append(*arena, cand...)
		*slot = mkStrAggSlot{
			off:     off,
			len:     uint32(len(cand)),
			cap:     uint32(len(cand)),
			prefix8: candPfx,
		}
		return
	}
	wasDictRef := slot.isDictRef()
	if wasDictRef {
		if dictRefs == nil && dictReg != nil {
			dictRefs = dictReg.loadSnapshot()
		}
		mkEnsureStrAggSlotPrefix(slot, dictRefs)
	}
	if !isMax {
		if candPfx > slot.prefix8 {
			return
		}
		if candPfx == slot.prefix8 {
			cur := mkResolveStrAggSlotBytes(slot, *arena, dictRefs)
			if compareBytesAfterPrefix8(cand, cur) >= 0 {
				return
			}
		}
	} else {
		if candPfx < slot.prefix8 {
			return
		}
		if candPfx == slot.prefix8 {
			cur := mkResolveStrAggSlotBytes(slot, *arena, dictRefs)
			if compareBytesAfterPrefix8(cand, cur) <= 0 {
				return
			}
		}
	}
	if !wasDictRef && uint32(len(cand)) <= slot.cap {
		copy((*arena)[slot.off:slot.off+uint64(len(cand))], cand)
		slot.len = uint32(len(cand))
		slot.prefix8 = candPfx
		return
	}
	off := uint64(len(*arena))
	*arena = append(*arena, cand...)
	slot.off = off
	slot.len = uint32(len(cand))
	slot.cap = uint32(len(cand))
	slot.prefix8 = candPfx
}

func mkUpdateStrAggString(slot *mkStrAggSlot, arena *[]byte, cand string, dictRefs []mkDictRef, dictReg *mkDictRefRegistry, isMax bool) {
	candPfx := mkBePrefix8String(cand)
	if slot.off == mkStrAggUnset {
		off := uint64(len(*arena))
		*arena = append(*arena, cand...)
		*slot = mkStrAggSlot{
			off:     off,
			len:     uint32(len(cand)),
			cap:     uint32(len(cand)),
			prefix8: candPfx,
		}
		return
	}
	wasDictRef := slot.isDictRef()
	if wasDictRef {
		if dictRefs == nil && dictReg != nil {
			dictRefs = dictReg.loadSnapshot()
		}
		mkEnsureStrAggSlotPrefix(slot, dictRefs)
	}
	if !isMax {
		if candPfx > slot.prefix8 {
			return
		}
		if candPfx == slot.prefix8 {
			cur := mkResolveStrAggSlotBytes(slot, *arena, dictRefs)
			if mkCompareStringBytesAfterPrefix8(cand, cur) >= 0 {
				return
			}
		}
	} else {
		if candPfx < slot.prefix8 {
			return
		}
		if candPfx == slot.prefix8 {
			cur := mkResolveStrAggSlotBytes(slot, *arena, dictRefs)
			if mkCompareStringBytesAfterPrefix8(cand, cur) <= 0 {
				return
			}
		}
	}
	if !wasDictRef && uint32(len(cand)) <= slot.cap {
		copy((*arena)[slot.off:slot.off+uint64(len(cand))], cand)
		slot.len = uint32(len(cand))
		slot.prefix8 = candPfx
		return
	}
	off := uint64(len(*arena))
	*arena = append(*arena, cand...)
	slot.off = off
	slot.len = uint32(len(cand))
	slot.cap = uint32(len(cand))
	slot.prefix8 = candPfx
}

func mkAccumulateRowStrAggs(
	dst []mkStrAggSlot,
	arena *[]byte,
	strSpecs []mkAggSpec,
	strCols []mkBatchStrCol,
	useStrAggDictRef bool,
	dictReg *mkDictRefRegistry,
	r int,
) {
	for i := range strSpecs {
		spec := &strSpecs[i]
		sc := &strCols[spec.slot]
		isMax := spec.kind == mkAggMaxString
		if useStrAggDictRef && sc.dictRefID != 0 && sc.repr == mkStrReprFlatDict {
			if sc.nullable && ((sc.missing != nil && sc.missing[r]) || (sc.valid != nil && !sc.valid[r])) {
				continue
			}
			if code, ok := sc.codeAt(r); ok && uint64(code) < uint64(len(sc.dictOffsets)-1) {
				slot := &dst[i]
				uc := uint32(code)
				if sc.dictSorted {
					if slot.off == mkStrAggUnset {
						*slot = mkStrAggSlot{off: mkStrAggDictRefSorted, len: sc.dictRefID, cap: uc}
						continue
					}
					if (slot.off == mkStrAggDictRefSorted || slot.off == mkStrAggDictRefSortedPfx) && slot.len == sc.dictRefID {
						if !isMax {
							if uc < slot.cap {
								slot.cap = uc
								slot.off = mkStrAggDictRefSorted
							}
						} else if uc > slot.cap {
							slot.cap = uc
							slot.off = mkStrAggDictRefSorted
						}
						continue
					}
				}
				b := sc.dictArena[sc.dictOffsets[code]:sc.dictOffsets[code+1]]
				mkUpdateStrAggDictRef(slot, *arena, sc.dictRefID, uc, sc.dictSorted, b, nil, dictReg, isMax)
			}
			continue
		}
		if sc.repr == mkStrReprFlatDict && !sc.nullable {
			if code, ok := sc.codeAt(r); ok {
				if uint64(code) < uint64(len(sc.dictOffsets)-1) {
					b := sc.dictArena[sc.dictOffsets[code]:sc.dictOffsets[code+1]]
					mkUpdateStrAggBytes(&dst[i], arena, b, nil, dictReg, isMax)
				}
			}
			continue
		}
		b, s, useStr, ok := sc.read(r)
		if !ok {
			continue
		}
		if !useStr {
			mkUpdateStrAggBytes(&dst[i], arena, b, nil, dictReg, isMax)
		} else {
			mkUpdateStrAggString(&dst[i], arena, s, nil, dictReg, isMax)
		}
	}
}

func mkFinalizeAggs(words []uint64, strAggs []mkStrAggSlot, strArena []byte, dictRefs []mkDictRef, plan *mkPlan, semantics NullSemantics, exactIntSumString bool, dst []Value) {
	for i := range plan.aggs {
		a := &plan.aggs[i]
		off := a.wordOff
		switch a.kind {
		case mkAggCountStar, mkAggCountCol:
			dst[i] = Int64Value(int64(words[off]))
		case mkAggBitmaskDistinct64:
			dst[i] = Int64Value(int64(bits.OnesCount64(words[off])))
		case mkAggSumInt64:
			if words[off] == 0 {
				if semantics == NullSemanticsMongo {
					dst[i] = Int64Value(0)
				} else {
					dst[i] = NullValue()
				}
			} else {
				dst[i] = mkFinalizeSigned128Sum(words[off+1], int64(words[off+2]), semantics, exactIntSumString)
			}
		case mkAggSumFloat64:
			if words[off] == 0 {
				if semantics == NullSemanticsMongo {
					dst[i] = Int64Value(0)
				} else {
					dst[i] = NullValue()
				}
			} else {
				dst[i] = Float64Value(math.Float64frombits(words[off+1]))
			}
		case mkAggAvgInt64, mkAggAvgFloat64:
			if words[off] == 0 {
				dst[i] = NullValue()
			} else {
				dst[i] = Float64Value(math.Float64frombits(words[off+1]) / float64(words[off]))
			}
		case mkAggMinInt64, mkAggMaxInt64:
			if words[off] == 0 {
				dst[i] = NullValue()
			} else {
				dst[i] = Int64Value(int64(words[off+1]))
			}
		case mkAggMinFloat64, mkAggMaxFloat64:
			if words[off] == 0 {
				dst[i] = NullValue()
			} else {
				dst[i] = Float64Value(math.Float64frombits(words[off+1]))
			}
		case mkAggMinString, mkAggMaxString:
			slot := &strAggs[a.strAggIdx]
			if slot.off == mkStrAggUnset {
				dst[i] = NullValue()
			} else if slot.isDictRef() {
				b := resolveMKDictRef(dictRefs, slot.refCode())
				if len(b) == 0 {
					dst[i] = StringBytesValue(mkEmptyNonNilBytes)
				} else {
					dst[i] = StringBytesValue(b)
				}
			} else if slot.len == 0 {
				dst[i] = StringBytesValue(mkEmptyNonNilBytes)
			} else {
				dst[i] = StringBytesValue(strArena[slot.off : slot.off+uint64(slot.len)])
			}
		}
	}
}

// ============================================================================
// Memory Accounting & Chunked Pooled Partition Buffers (Zero growBuf memmove)
// ============================================================================

func mkTryReserveMem(curMem, peakMem *atomic.Int64, delta, maxMem int64) bool {
	if delta <= 0 {
		return true
	}
	if maxMem <= 0 {
		n := curMem.Add(delta)
		for {
			p := peakMem.Load()
			if n <= p || peakMem.CompareAndSwap(p, n) {
				break
			}
		}
		return true
	}
	for {
		cur := curMem.Load()
		next := cur + delta
		if next > maxMem {
			return false
		}
		if curMem.CompareAndSwap(cur, next) {
			for {
				p := peakMem.Load()
				if next <= p || peakMem.CompareAndSwap(p, next) {
					break
				}
			}
			return true
		}
	}
}

type mkSlabBuf struct {
	data []byte
}

var (
	mkSlabSmallPool = sync.Pool{New: func() any { return &mkSlabBuf{data: make([]byte, 0, mkSlabSmallCap)} }}
	mkSlabLargePool = sync.Pool{New: func() any { return &mkSlabBuf{data: make([]byte, 0, mkSlabLargeCap)} }}
)

func acquireMKSlab(large bool) *mkSlabBuf {
	if large {
		s := mkSlabLargePool.Get().(*mkSlabBuf)
		s.data = s.data[:0]
		return s
	}
	s := mkSlabSmallPool.Get().(*mkSlabBuf)
	s.data = s.data[:0]
	return s
}

func releaseMKSlab(s *mkSlabBuf) {
	if s == nil {
		return
	}
	c := cap(s.data)
	s.data = s.data[:0]
	if c == mkSlabSmallCap {
		mkSlabSmallPool.Put(s)
	} else if c == mkSlabLargeCap {
		mkSlabLargePool.Put(s)
	}
}

type mkPartBuf struct {
	chunks    []*mkSlabBuf
	cur       *mkSlabBuf
	count     int64
	accounted int64
}

func (pb *mkPartBuf) sealCur() {
	if pb.cur != nil && len(pb.cur.data) > 0 {
		pb.chunks = append(pb.chunks, pb.cur)
		pb.cur = nil
	} else if pb.cur != nil {
		releaseMKSlab(pb.cur)
		pb.cur = nil
	}
}

func (pb *mkPartBuf) release(curMem *atomic.Int64) {
	for i := range pb.chunks {
		releaseMKSlab(pb.chunks[i])
		pb.chunks[i] = nil
	}
	if pb.cur != nil {
		releaseMKSlab(pb.cur)
		pb.cur = nil
	}
	pb.chunks = pb.chunks[:0]
	pb.count = 0
	if pb.accounted > 0 && curMem != nil {
		curMem.Add(-pb.accounted)
		pb.accounted = 0
	}
}

func (pb *mkPartBuf) ensureSpace(need int, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if pb.cur != nil && cap(pb.cur.data)-len(pb.cur.data) >= need {
		return true
	}
	if pb.cur != nil {
		pb.chunks = append(pb.chunks, pb.cur)
		pb.cur = nil
	}
	var slab *mkSlabBuf
	switch {
	case need > mkSlabLargeCap:
		if !mkTryReserveMem(curMem, peakMem, int64(need), maxMem) {
			return false
		}
		pb.accounted += int64(need)
		slab = &mkSlabBuf{data: make([]byte, 0, need)}
	case len(pb.chunks) == 0 && need <= mkSlabSmallCap:
		if !mkTryReserveMem(curMem, peakMem, mkSlabSmallCap, maxMem) {
			return false
		}
		pb.accounted += mkSlabSmallCap
		slab = acquireMKSlab(false)
	case largeSlabOK && need <= mkSlabLargeCap:
		if !mkTryReserveMem(curMem, peakMem, mkSlabLargeCap, maxMem) {
			return false
		}
		pb.accounted += mkSlabLargeCap
		slab = acquireMKSlab(true)
	default:
		allocCap := mkSlabSmallCap
		if need > allocCap {
			allocCap = need
		}
		if !mkTryReserveMem(curMem, peakMem, int64(allocCap), maxMem) {
			return false
		}
		pb.accounted += int64(allocCap)
		if allocCap == mkSlabSmallCap {
			slab = acquireMKSlab(false)
		} else {
			slab = &mkSlabBuf{data: make([]byte, 0, allocCap)}
		}
	}
	pb.cur = slab
	return true
}

func (pb *mkPartBuf) appendCountStarRec(h uint64, keyBytes []byte, cnt uint64, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	kl := len(keyBytes)
	if kl < 0x80 && cnt < 0x80 {
		recSize := 10 + kl
		if pb.cur == nil || cap(pb.cur.data)-len(pb.cur.data) < recSize {
			if !pb.ensureSpace(recSize, largeSlabOK, maxMem, curMem, peakMem) {
				return false
			}
		}
		off := len(pb.cur.data)
		b := pb.cur.data[:off+recSize]
		binary.LittleEndian.PutUint64(b[off:off+8], h)
		b[off+8] = byte(kl)
		copy(b[off+9:off+9+kl], keyBytes)
		b[off+9+kl] = byte(cnt)
		pb.cur.data = b
		pb.count++
		return true
	}
	need := 8 + binary.MaxVarintLen64 + kl + binary.MaxVarintLen64
	if pb.cur == nil || cap(pb.cur.data)-len(pb.cur.data) < need {
		if !pb.ensureSpace(need, largeSlabOK, maxMem, curMem, peakMem) {
			return false
		}
	}
	b := pb.cur.data
	b = binary.LittleEndian.AppendUint64(b, h)
	b = appendMKStrBytes(b, keyBytes)
	b = appendUvarintFast(b, cnt)
	pb.cur.data = b
	pb.count++
	return true
}

func (pb *mkPartBuf) appendGeneralRec(h uint64, keyBytes []byte, aggWords []uint64, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	need := 8 + binary.MaxVarintLen64 + len(keyBytes) + len(aggWords)*8
	if pb.cur == nil || cap(pb.cur.data)-len(pb.cur.data) < need {
		if !pb.ensureSpace(need, largeSlabOK, maxMem, curMem, peakMem) {
			return false
		}
	}
	b := pb.cur.data
	b = binary.LittleEndian.AppendUint64(b, h)
	b = appendMKStrBytes(b, keyBytes)
	for _, w := range aggWords {
		b = binary.LittleEndian.AppendUint64(b, w)
	}
	pb.cur.data = b
	pb.count++
	return true
}

func (pb *mkPartBuf) appendGeneralStrRec(h uint64, keyBytes []byte, aggWords []uint64, strAggs []mkStrAggSlot, strArena []byte, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	need := 8 + binary.MaxVarintLen64 + len(keyBytes) + len(aggWords)*8
	for i := range strAggs {
		slot := &strAggs[i]
		if slot.off == mkStrAggUnset {
			need++
		} else if slot.isDictRef() {
			need += 9
		} else {
			need += binary.MaxVarintLen64 + int(slot.len)
		}
	}
	if pb.cur == nil || cap(pb.cur.data)-len(pb.cur.data) < need {
		if !pb.ensureSpace(need, largeSlabOK, maxMem, curMem, peakMem) {
			return false
		}
	}
	b := pb.cur.data
	b = binary.LittleEndian.AppendUint64(b, h)
	b = appendMKStrBytes(b, keyBytes)
	for _, w := range aggWords {
		b = binary.LittleEndian.AppendUint64(b, w)
	}
	for i := range strAggs {
		slot := &strAggs[i]
		if slot.off == mkStrAggUnset {
			b = append(b, 0)
			continue
		}
		if slot.isDictRef() {
			b = append(b, 1)
			b = binary.LittleEndian.AppendUint64(b, slot.refCode())
			continue
		}
		b = appendUvarintFast(b, uint64(slot.len)+2)
		if slot.len > 0 {
			b = append(b, strArena[slot.off:slot.off+uint64(slot.len)]...)
		}
	}
	pb.cur.data = b
	pb.count++
	return true
}

type mkRawStrVal struct {
	b       []byte
	s       string
	refCode uint64
	useStr  bool
	ok      bool
}

func (pb *mkPartBuf) appendGeneralStrRowRec(h uint64, keyBytes []byte, aggWords []uint64, strSpecs []mkAggSpec, strCols []mkBatchStrCol, useStrAggDictRef bool, r int, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	var valsStack [8]mkRawStrVal
	var vals []mkRawStrVal
	if len(strSpecs) <= len(valsStack) {
		vals = valsStack[:len(strSpecs)]
	} else {
		vals = make([]mkRawStrVal, len(strSpecs))
	}
	need := 8 + binary.MaxVarintLen64 + len(keyBytes) + len(aggWords)*8
	for i := range strSpecs {
		sc := &strCols[strSpecs[i].slot]
		if useStrAggDictRef && sc.dictRefID != 0 && sc.repr == mkStrReprFlatDict {
			if sc.nullable && ((sc.missing != nil && sc.missing[r]) || (sc.valid != nil && !sc.valid[r])) {
				vals[i] = mkRawStrVal{}
				need++
				continue
			}
			if code, ok := sc.codeAt(r); ok && uint64(code) < uint64(len(sc.dictOffsets)-1) {
				vals[i] = mkRawStrVal{
					refCode: (uint64(sc.dictRefID) << 32) | uint64(uint32(code)),
					ok:      true,
				}
				need += 9
				continue
			}
			vals[i] = mkRawStrVal{}
			need++
			continue
		}
		b, s, useStr, ok := sc.read(r)
		vals[i] = mkRawStrVal{b: b, s: s, useStr: useStr, ok: ok}
		need += binary.MaxVarintLen64
		if ok {
			if !useStr {
				need += len(b)
			} else {
				need += len(s)
			}
		}
	}
	if pb.cur == nil || cap(pb.cur.data)-len(pb.cur.data) < need {
		if !pb.ensureSpace(need, largeSlabOK, maxMem, curMem, peakMem) {
			return false
		}
	}
	b := pb.cur.data
	b = binary.LittleEndian.AppendUint64(b, h)
	b = appendMKStrBytes(b, keyBytes)
	for _, w := range aggWords {
		b = binary.LittleEndian.AppendUint64(b, w)
	}
	for i := range vals {
		v := &vals[i]
		if !v.ok {
			b = append(b, 0)
			continue
		}
		if v.refCode != 0 {
			b = append(b, 1)
			b = binary.LittleEndian.AppendUint64(b, v.refCode)
			continue
		}
		if !v.useStr {
			b = appendUvarintFast(b, uint64(len(v.b))+2)
			if len(v.b) > 0 {
				b = append(b, v.b...)
			}
		} else {
			b = appendUvarintFast(b, uint64(len(v.s))+2)
			if len(v.s) > 0 {
				b = append(b, v.s...)
			}
		}
	}
	pb.cur.data = b
	pb.count++
	return true
}

// ============================================================================
// Adaptive L1-Resident Worker-Local Pre-Aggregation Table
// ============================================================================

type mkLocalTable struct {
	buckets    []uint32 // 2048 slots -> 8 KiB
	hashes     []uint64
	keyOffs    []uint64 // len == numEntries + 1
	keyArena   []byte
	aggWords   []uint64
	strAggs    []mkStrAggSlot
	strArena   []byte
	stride     int
	numStrAggs int
	rowsSeen   int
	accounted  int64
}

func newMKLocalTable(stride, numStrAggs int) *mkLocalTable {
	t := &mkLocalTable{
		buckets:    make([]uint32, mkLocalBuckets),
		hashes:     make([]uint64, 0, mkLocalMaxEntries),
		keyOffs:    make([]uint64, 1, mkLocalMaxEntries+1),
		keyArena:   make([]byte, 0, 32<<10),
		stride:     stride,
		numStrAggs: numStrAggs,
	}
	if stride > 0 {
		t.aggWords = make([]uint64, 0, mkLocalMaxEntries*stride)
	}
	if numStrAggs > 0 {
		t.strAggs = make([]mkStrAggSlot, 0, mkLocalMaxEntries*numStrAggs)
	}
	return t
}

func (t *mkLocalTable) approxBytes() int64 {
	return int64(len(t.buckets))*4 +
		int64(cap(t.hashes))*8 +
		int64(cap(t.keyOffs))*8 +
		int64(cap(t.keyArena)) +
		int64(cap(t.aggWords))*8 +
		int64(cap(t.strAggs))*mkStrAggSlotSize +
		int64(cap(t.strArena))
}

func (t *mkLocalTable) reset() {
	clear(t.buckets)
	t.hashes = t.hashes[:0]
	t.keyOffs = t.keyOffs[:1]
	t.keyOffs[0] = 0
	t.keyArena = t.keyArena[:0]
	t.aggWords = t.aggWords[:0]
	t.strAggs = t.strAggs[:0]
	t.strArena = t.strArena[:0]
	t.rowsSeen = 0
}

func (t *mkLocalTable) syncMem(maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if maxMem <= 0 {
		return true
	}
	cur := t.approxBytes()
	if cur > t.accounted {
		if !mkTryReserveMem(curMem, peakMem, cur-t.accounted, maxMem) {
			return false
		}
		t.accounted = cur
	}
	return true
}

func (t *mkLocalTable) findOrInsert(h uint64, keyBytes []byte, plan *mkPlan, dictReg *mkDictRefRegistry) (idx int, isNew bool) {
	mask := uint32(mkLocalBuckets - 1)
	tag := uint32((h >> 56) << 24)
	pos := uint32(h) & mask
	for {
		b := t.buckets[pos]
		if b == 0 {
			idx = len(t.hashes)
			t.hashes = append(t.hashes, h)
			t.keyArena = append(t.keyArena, keyBytes...)
			t.keyOffs = append(t.keyOffs, uint64(len(t.keyArena)))
			if t.stride > 0 {
				base := len(t.aggWords)
				t.aggWords = t.aggWords[:base+t.stride]
			}
			if t.numStrAggs > 0 {
				base := len(t.strAggs)
				need := base + t.numStrAggs
				if cap(t.strAggs) < need {
					next := make([]mkStrAggSlot, need, need*2)
					copy(next, t.strAggs)
					t.strAggs = next
				} else {
					t.strAggs = t.strAggs[:need]
				}
				for k := 0; k < t.numStrAggs; k++ {
					t.strAggs[base+k] = mkStrAggSlot{off: mkStrAggUnset}
				}
			}
			t.buckets[pos] = tag | uint32(idx+1)
			return idx, true
		}
		if (b & 0xFF000000) == tag {
			gi := int((b & 0x00FFFFFF) - 1)
			if t.hashes[gi] == h {
				s, e := t.keyOffs[gi], t.keyOffs[gi+1]
				if int(e-s) == len(keyBytes) && dictEvalBytesEqualSameLen(t.keyArena[s:e], keyBytes) {
					return gi, false
				}
				if dictReg != nil && mkEncodedKeysEqual(t.keyArena[s:e], keyBytes, plan, dictReg.loadSnapshot()) {
					if int(e-s) == len(keyBytes) {
						copy(t.keyArena[s:e], keyBytes)
					}
					return gi, false
				}
			}
		}
		pos = (pos + 1) & mask
	}
}

func (t *mkLocalTable) flushToParts(parts []mkPartBuf, partShift uint, countStarOnly bool, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	n := len(t.hashes)
	if n == 0 {
		return true
	}
	if countStarOnly {
		for gi := 0; gi < n; gi++ {
			h := t.hashes[gi]
			kb := t.keyArena[t.keyOffs[gi]:t.keyOffs[gi+1]]
			p := int(h >> partShift)
			if !parts[p].appendCountStarRec(h, kb, t.aggWords[gi], largeSlabOK, maxMem, curMem, peakMem) {
				return false
			}
		}
	} else if t.numStrAggs > 0 {
		stride := t.stride
		nsa := t.numStrAggs
		for gi := 0; gi < n; gi++ {
			h := t.hashes[gi]
			kb := t.keyArena[t.keyOffs[gi]:t.keyOffs[gi+1]]
			p := int(h >> partShift)
			var aw []uint64
			if stride > 0 {
				aw = t.aggWords[gi*stride : (gi+1)*stride]
			}
			sa := t.strAggs[gi*nsa : (gi+1)*nsa]
			if !parts[p].appendGeneralStrRec(h, kb, aw, sa, t.strArena, largeSlabOK, maxMem, curMem, peakMem) {
				return false
			}
		}
	} else {
		stride := t.stride
		for gi := 0; gi < n; gi++ {
			h := t.hashes[gi]
			kb := t.keyArena[t.keyOffs[gi]:t.keyOffs[gi+1]]
			p := int(h >> partShift)
			var aw []uint64
			if stride > 0 {
				aw = t.aggWords[gi*stride : (gi+1)*stride]
			}
			if !parts[p].appendGeneralRec(h, kb, aw, largeSlabOK, maxMem, curMem, peakMem) {
				return false
			}
		}
	}
	t.reset()
	return true
}

// ============================================================================
// Phase-2 L2-Resident Pointer-Free Open-Addressed Partition Table
// ============================================================================

type mkPhase2Table struct {
	buckets    []uint32 // 0=empty; else (topByteHash<<24) | (groupIdx+1)
	hashes     []uint64
	keyOffs    []uint64
	keyArena   []byte
	aggWords   []uint64
	strAggs    []mkStrAggSlot
	strArena   []byte
	stride     int
	numStrAggs int
	accounted  int64
}

var mkPhase2TablePool sync.Pool

func newMKPhase2Table(initBuckets, stride, numStrAggs int) *mkPhase2Table {
	if initBuckets < 64 {
		initBuckets = 64
	}
	entCap := (initBuckets * 7) / 10
	if entCap < 32 {
		entCap = 32
	}
	t := &mkPhase2Table{
		buckets:    make([]uint32, initBuckets),
		hashes:     make([]uint64, 0, entCap),
		keyOffs:    make([]uint64, 1, entCap+1),
		keyArena:   make([]byte, 0, entCap*32),
		stride:     stride,
		numStrAggs: numStrAggs,
	}
	if stride > 0 {
		t.aggWords = make([]uint64, 0, entCap*stride)
	}
	if numStrAggs > 0 {
		t.strAggs = make([]mkStrAggSlot, 0, entCap*numStrAggs)
	}
	return t
}

func acquireMKPhase2Table(stride, numStrAggs int, maxBudget int64) *mkPhase2Table {
	if p := mkPhase2TablePool.Get(); p != nil {
		t := p.(*mkPhase2Table)
		t.stride = stride
		t.numStrAggs = numStrAggs
		t.reset()
		if maxBudget <= 0 || t.approxBytes() <= maxBudget {
			return t
		}
		mkPhase2TablePool.Put(t)
	}
	return newMKPhase2Table(256, stride, numStrAggs)
}

func releaseMKPhase2Table(t *mkPhase2Table) {
	if t == nil {
		return
	}
	if t.approxBytes() <= mkMaxPooledP2Mem {
		t.reset()
		mkPhase2TablePool.Put(t)
	}
}

func (t *mkPhase2Table) approxBytes() int64 {
	return int64(len(t.buckets))*4 +
		int64(cap(t.hashes))*8 +
		int64(cap(t.keyOffs))*8 +
		int64(cap(t.keyArena)) +
		int64(cap(t.aggWords))*8 +
		int64(cap(t.strAggs))*mkStrAggSlotSize +
		int64(cap(t.strArena))
}

func (t *mkPhase2Table) reset() {
	clear(t.buckets)
	t.hashes = t.hashes[:0]
	t.keyOffs = t.keyOffs[:1]
	t.keyOffs[0] = 0
	t.keyArena = t.keyArena[:0]
	t.aggWords = t.aggWords[:0]
	t.strAggs = t.strAggs[:0]
	t.strArena = t.strArena[:0]
}

func (t *mkPhase2Table) syncMem(maxMem int64, curMem, peakMem *atomic.Int64) bool {
	cur := t.approxBytes()
	if cur > t.accounted {
		if !mkTryReserveMem(curMem, peakMem, cur-t.accounted, maxMem) {
			return false
		}
		t.accounted = cur
	} else if cur < t.accounted {
		curMem.Add(cur - t.accounted)
		t.accounted = cur
	}
	return true
}

func (t *mkPhase2Table) preSizeEmpty(wantBuckets int, maxMem int64, curMem, peakMem *atomic.Int64) {
	if wantBuckets <= len(t.buckets) {
		return
	}
	delta := int64(wantBuckets-len(t.buckets)) * 4
	if !mkTryReserveMem(curMem, peakMem, delta, maxMem) {
		return
	}
	t.buckets = make([]uint32, wantBuckets)
	t.accounted += delta
}

func (t *mkPhase2Table) grow(maxMem int64, curMem, peakMem *atomic.Int64) error {
	newCap := len(t.buckets) * 2
	if newCap < 64 {
		newCap = 64
	}
	delta := int64(newCap-len(t.buckets)) * 4
	if !mkTryReserveMem(curMem, peakMem, delta, maxMem) {
		return errMultiKeyFallback
	}
	nb := make([]uint32, newCap)
	mask := uint32(newCap - 1)
	for gi, h := range t.hashes {
		tag := uint32(((h >> 46) & 0xFF) << 24)
		pos := uint32(h) & mask
		for nb[pos] != 0 {
			pos = (pos + 1) & mask
		}
		nb[pos] = tag | uint32(gi+1)
	}
	t.buckets = nb
	t.accounted += delta
	return nil
}

func (t *mkPhase2Table) consumeChunkCountStar(chunk []byte, plan *mkPlan, useDictRef bool, dictRefs []mkDictRef, maxMem int64, curMem, peakMem *atomic.Int64) error {
	pos := 0
	n := len(chunk)
	buckets := t.buckets
	mask := uint32(len(buckets) - 1)
	growAt := (len(buckets) * 7) / 10
	hashes := t.hashes
	keyOffs := t.keyOffs
	keyArena := t.keyArena
	aggWords := t.aggWords

	for pos < n {
		h := binary.LittleEndian.Uint64(chunk[pos : pos+8])
		pos += 8
		var kLen uint64
		if b0 := chunk[pos]; b0 < 0x80 {
			kLen = uint64(b0)
			pos++
		} else {
			var vn int
			kLen, vn = readUvarintSlow(chunk[pos:])
			pos += vn
		}
		kEnd := pos + int(kLen)
		kb := chunk[pos:kEnd]
		pos = kEnd
		var cnt uint64
		if c0 := chunk[pos]; c0 < 0x80 {
			cnt = uint64(c0)
			pos++
		} else {
			var cn int
			cnt, cn = readUvarintSlow(chunk[pos:])
			pos += cn
		}

		// Partition index uses up to top 10 bits (h >> 54), so use bits 46..53
		// for 8 fully independent fingerprint tag bits.
		tag := uint32(((h >> 46) & 0xFF) << 24)
		bi := uint32(h) & mask
		found := -1
		for {
			b := buckets[bi]
			if b == 0 {
				break
			}
			if (b & 0xFF000000) == tag {
				gi := int((b & 0x00FFFFFF) - 1)
				if hashes[gi] == h {
					s, e := keyOffs[gi], keyOffs[gi+1]
					if int(e-s) == len(kb) && dictEvalBytesEqualSameLen(keyArena[s:e], kb) {
						found = gi
						break
					}
					if useDictRef && mkEncodedKeysEqual(keyArena[s:e], kb, plan, dictRefs) {
						if int(e-s) == len(kb) {
							copy(keyArena[s:e], kb)
						}
						found = gi
						break
					}
				}
			}
			bi = (bi + 1) & mask
		}
		if found >= 0 {
			aggWords[found] += cnt
			continue
		}

		if len(hashes) >= mkMaxGroupsPerTbl {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords = hashes, keyOffs, keyArena, aggWords
			return errMultiKeyFallback
		}
		if len(hashes)+1 > growAt {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords = hashes, keyOffs, keyArena, aggWords
			if err := t.grow(maxMem, curMem, peakMem); err != nil {
				return err
			}
			buckets = t.buckets
			mask = uint32(len(buckets) - 1)
			growAt = (len(buckets) * 7) / 10
			bi = uint32(h) & mask
			for buckets[bi] != 0 {
				bi = (bi + 1) & mask
			}
		}

		gi := len(hashes)
		prevArenaCap := cap(keyArena)
		hashes = append(hashes, h)
		keyArena = append(keyArena, kb...)
		keyOffs = append(keyOffs, uint64(len(keyArena)))
		aggWords = append(aggWords, cnt)
		buckets[bi] = tag | uint32(gi+1)

		if maxMem > 0 && (gi&63 == 0 || cap(keyArena) != prevArenaCap) {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords = hashes, keyOffs, keyArena, aggWords
			if !t.syncMem(maxMem, curMem, peakMem) {
				return errMultiKeyFallback
			}
		}
	}
	t.hashes, t.keyOffs, t.keyArena, t.aggWords = hashes, keyOffs, keyArena, aggWords
	if maxMem > 0 && !t.syncMem(maxMem, curMem, peakMem) {
		return errMultiKeyFallback
	}
	return nil
}

func (t *mkPhase2Table) consumeChunkGeneral(chunk []byte, plan *mkPlan, useDictRef bool, dictRefs []mkDictRef, recAggs []uint64, maxMem int64, curMem, peakMem *atomic.Int64) error {
	pos := 0
	n := len(chunk)
	stride := plan.aggStride
	buckets := t.buckets
	mask := uint32(len(buckets) - 1)
	growAt := (len(buckets) * 7) / 10
	hashes := t.hashes
	keyOffs := t.keyOffs
	keyArena := t.keyArena
	aggWords := t.aggWords

	for pos < n {
		h := binary.LittleEndian.Uint64(chunk[pos : pos+8])
		pos += 8
		kLen, vn := readUvarintFast(chunk[pos:])
		pos += vn
		kEnd := pos + int(kLen)
		kb := chunk[pos:kEnd]
		pos = kEnd
		for w := 0; w < stride; w++ {
			recAggs[w] = binary.LittleEndian.Uint64(chunk[pos : pos+8])
			pos += 8
		}

		tag := uint32(((h >> 46) & 0xFF) << 24)
		bi := uint32(h) & mask
		found := -1
		for {
			b := buckets[bi]
			if b == 0 {
				break
			}
			if (b & 0xFF000000) == tag {
				gi := int((b & 0x00FFFFFF) - 1)
				if hashes[gi] == h {
					s, e := keyOffs[gi], keyOffs[gi+1]
					if int(e-s) == len(kb) && dictEvalBytesEqualSameLen(keyArena[s:e], kb) {
						found = gi
						break
					}
					if useDictRef && mkEncodedKeysEqual(keyArena[s:e], kb, plan, dictRefs) {
						if int(e-s) == len(kb) {
							copy(keyArena[s:e], kb)
						}
						found = gi
						break
					}
				}
			}
			bi = (bi + 1) & mask
		}
		if found >= 0 {
			if stride > 0 {
				base := found * stride
				mkMergeAggWords(aggWords[base:base+stride], recAggs, plan)
			}
			continue
		}

		if len(hashes) >= mkMaxGroupsPerTbl {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords = hashes, keyOffs, keyArena, aggWords
			return errMultiKeyFallback
		}
		if len(hashes)+1 > growAt {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords = hashes, keyOffs, keyArena, aggWords
			if err := t.grow(maxMem, curMem, peakMem); err != nil {
				return err
			}
			buckets = t.buckets
			mask = uint32(len(buckets) - 1)
			growAt = (len(buckets) * 7) / 10
			bi = uint32(h) & mask
			for buckets[bi] != 0 {
				bi = (bi + 1) & mask
			}
		}

		gi := len(hashes)
		prevArenaCap := cap(keyArena)
		hashes = append(hashes, h)
		keyArena = append(keyArena, kb...)
		keyOffs = append(keyOffs, uint64(len(keyArena)))
		if stride > 0 {
			aggWords = append(aggWords, recAggs...)
		}
		buckets[bi] = tag | uint32(gi+1)

		if maxMem > 0 && (gi&63 == 0 || cap(keyArena) != prevArenaCap) {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords = hashes, keyOffs, keyArena, aggWords
			if !t.syncMem(maxMem, curMem, peakMem) {
				return errMultiKeyFallback
			}
		}
	}
	t.hashes, t.keyOffs, t.keyArena, t.aggWords = hashes, keyOffs, keyArena, aggWords
	if maxMem > 0 && !t.syncMem(maxMem, curMem, peakMem) {
		return errMultiKeyFallback
	}
	return nil
}

func (t *mkPhase2Table) consumeChunkGeneralWithStr(
	chunk []byte,
	plan *mkPlan,
	useKeyDictRef bool,
	dictRefs []mkDictRef,
	recAggs []uint64,
	recStrs [][]byte,
	recStrRefs []uint64,
	recStrValid []bool,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	pos := 0
	n := len(chunk)
	stride := plan.aggStride
	numStrAggs := plan.numStrAggs
	strSpecs := plan.strAggs
	buckets := t.buckets
	mask := uint32(len(buckets) - 1)
	growAt := (len(buckets) * 7) / 10
	hashes := t.hashes
	keyOffs := t.keyOffs
	keyArena := t.keyArena
	aggWords := t.aggWords
	strAggs := t.strAggs
	strArena := t.strArena

	for pos < n {
		h := binary.LittleEndian.Uint64(chunk[pos : pos+8])
		pos += 8
		kLen, vn := readUvarintFast(chunk[pos:])
		pos += vn
		kEnd := pos + int(kLen)
		kb := chunk[pos:kEnd]
		pos = kEnd
		for w := 0; w < stride; w++ {
			recAggs[w] = binary.LittleEndian.Uint64(chunk[pos : pos+8])
			pos += 8
		}
		for sa := 0; sa < numStrAggs; sa++ {
			encLen, sn := readUvarintFast(chunk[pos:])
			pos += sn
			if encLen == 0 {
				recStrValid[sa] = false
				recStrRefs[sa] = 0
				recStrs[sa] = nil
			} else if encLen == 1 {
				recStrValid[sa] = true
				recStrRefs[sa] = binary.LittleEndian.Uint64(chunk[pos : pos+8])
				recStrs[sa] = nil
				pos += 8
			} else {
				sLen := int(encLen - 2)
				recStrValid[sa] = true
				recStrRefs[sa] = 0
				recStrs[sa] = chunk[pos : pos+sLen]
				pos += sLen
			}
		}

		tag := uint32(((h >> 46) & 0xFF) << 24)
		bi := uint32(h) & mask
		found := -1
		for {
			b := buckets[bi]
			if b == 0 {
				break
			}
			if (b & 0xFF000000) == tag {
				gi := int((b & 0x00FFFFFF) - 1)
				if hashes[gi] == h {
					s, e := keyOffs[gi], keyOffs[gi+1]
					if int(e-s) == len(kb) && dictEvalBytesEqualSameLen(keyArena[s:e], kb) {
						found = gi
						break
					}
					if useKeyDictRef && mkEncodedKeysEqual(keyArena[s:e], kb, plan, dictRefs) {
						if int(e-s) == len(kb) {
							copy(keyArena[s:e], kb)
						}
						found = gi
						break
					}
				}
			}
			bi = (bi + 1) & mask
		}
		if found >= 0 {
			if stride > 0 {
				base := found * stride
				mkMergeAggWords(aggWords[base:base+stride], recAggs, plan)
			}
			prevStrArenaCap := cap(strArena)
			sBase := found * numStrAggs
			for sa := 0; sa < numStrAggs; sa++ {
				if !recStrValid[sa] {
					continue
				}
				isMax := strSpecs[sa].kind == mkAggMaxString
				if rc := recStrRefs[sa]; rc != 0 {
					refID := uint32(rc >> 32)
					code := uint32(rc)
					sorted := refID > 0 && int(refID) < len(dictRefs) && dictRefs[refID].sorted
					slot := &strAggs[sBase+sa]
					if sorted && (slot.off == mkStrAggDictRefSorted || slot.off == mkStrAggDictRefSortedPfx) && slot.len == refID {
						if !isMax {
							if code < slot.cap {
								slot.cap = code
								slot.off = mkStrAggDictRefSorted
							}
						} else if code > slot.cap {
							slot.cap = code
							slot.off = mkStrAggDictRefSorted
						}
						continue
					}
					mkUpdateStrAggDictRef(slot, strArena, refID, code, sorted, nil, dictRefs, nil, isMax)
				} else {
					mkUpdateStrAggBytes(&strAggs[sBase+sa], &strArena, recStrs[sa], dictRefs, nil, isMax)
				}
			}
			if maxMem > 0 && cap(strArena) != prevStrArenaCap {
				t.hashes, t.keyOffs, t.keyArena, t.aggWords, t.strAggs, t.strArena = hashes, keyOffs, keyArena, aggWords, strAggs, strArena
				if !t.syncMem(maxMem, curMem, peakMem) {
					return errMultiKeyFallback
				}
			}
			continue
		}

		if len(hashes) >= mkMaxGroupsPerTbl {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords, t.strAggs, t.strArena = hashes, keyOffs, keyArena, aggWords, strAggs, strArena
			return errMultiKeyFallback
		}
		if len(hashes)+1 > growAt {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords, t.strAggs, t.strArena = hashes, keyOffs, keyArena, aggWords, strAggs, strArena
			if err := t.grow(maxMem, curMem, peakMem); err != nil {
				return err
			}
			buckets = t.buckets
			mask = uint32(len(buckets) - 1)
			growAt = (len(buckets) * 7) / 10
			bi = uint32(h) & mask
			for buckets[bi] != 0 {
				bi = (bi + 1) & mask
			}
		}

		gi := len(hashes)
		prevArenaCap := cap(keyArena)
		prevStrArenaCap := cap(strArena)
		prevStrAggsCap := cap(strAggs)
		hashes = append(hashes, h)
		keyArena = append(keyArena, kb...)
		keyOffs = append(keyOffs, uint64(len(keyArena)))
		if stride > 0 {
			aggWords = append(aggWords, recAggs...)
		}
		for sa := 0; sa < numStrAggs; sa++ {
			if !recStrValid[sa] {
				strAggs = append(strAggs, mkStrAggSlot{off: mkStrAggUnset})
			} else if rc := recStrRefs[sa]; rc != 0 {
				refID := uint32(rc >> 32)
				code := uint32(rc)
				if refID > 0 && int(refID) < len(dictRefs) && dictRefs[refID].sorted {
					strAggs = append(strAggs, mkStrAggSlot{
						off: mkStrAggDictRefSorted,
						len: refID,
						cap: code,
					})
				} else {
					b := resolveMKDictRef(dictRefs, rc)
					strAggs = append(strAggs, mkStrAggSlot{
						off:     mkStrAggDictRefUnsorted,
						len:     refID,
						cap:     code,
						prefix8: bePrefix8(b),
					})
				}
			} else {
				b := recStrs[sa]
				off := uint64(len(strArena))
				strArena = append(strArena, b...)
				strAggs = append(strAggs, mkStrAggSlot{
					off:     off,
					len:     uint32(len(b)),
					cap:     uint32(len(b)),
					prefix8: bePrefix8(b),
				})
			}
		}
		buckets[bi] = tag | uint32(gi+1)

		if maxMem > 0 && (gi&63 == 0 || cap(keyArena) != prevArenaCap || cap(strArena) != prevStrArenaCap || cap(strAggs) != prevStrAggsCap) {
			t.hashes, t.keyOffs, t.keyArena, t.aggWords, t.strAggs, t.strArena = hashes, keyOffs, keyArena, aggWords, strAggs, strArena
			if !t.syncMem(maxMem, curMem, peakMem) {
				return errMultiKeyFallback
			}
		}
	}
	t.hashes, t.keyOffs, t.keyArena, t.aggWords, t.strAggs, t.strArena = hashes, keyOffs, keyArena, aggWords, strAggs, strArena
	if maxMem > 0 && !t.syncMem(maxMem, curMem, peakMem) {
		return errMultiKeyFallback
	}
	return nil
}

// ============================================================================
// Owned Tuple Cloning & Top-K Helpers (Self-Contained, Zero Sibling Coupling)
// ============================================================================

type mkTopKItem struct {
	seq   int
	keys  []Value
	tuple []Value
}

func mkCloneTupleOwned(src []Value) []Value {
	out := make([]Value, len(src))
	for i := range src {
		out[i] = CloneValueOwned(src[i])
	}
	return out
}

func mkCloneTupleOwnedInto(dst, src []Value) {
	for i := range src {
		v := src[i]
		if v.Kind == KindString || v.Kind == KindBytes {
			if len(v.Bytes) == 0 {
				dst[i] = Value{Kind: v.Kind}
			} else if (dst[i].Kind == KindString || dst[i].Kind == KindBytes) && cap(dst[i].Bytes) >= len(v.Bytes) {
				b := dst[i].Bytes[:len(v.Bytes)]
				copy(b, v.Bytes)
				dst[i] = Value{Kind: v.Kind, Bytes: b}
			} else {
				dst[i] = CloneValueOwned(v)
			}
			continue
		}
		dst[i] = CloneValueOwned(v)
	}
}

func mkTupleOwnedApproxBytes(tup []Value) int64 {
	total := int64(len(tup)) * valueElemSize
	for i := range tup {
		total += ValueApproxBytes(tup[i])
	}
	return total
}

func mkNextPow2Buckets(items int64) int {
	b := 64
	for int64(b*7)/10 < items && b < 1<<20 {
		b <<= 1
	}
	return b
}

// ============================================================================
// Fixed-Word [K]uint64 Fast Path (Non-Null Int/Bool/DictRef/CASE + COUNT(*))
// ============================================================================
//
// When a COUNT(*) multi-key GROUP BY has 1 <= K <= mkWordMaxKeys keys and all
// keys in a batch are non-null int64, bool, immutable flat-dict string, or
// 1-branch eq1/eq2 CASE(flat-dict, ''), every key fits in a single uint64 word
// (with 0 representing "" for string keys and (refID<<32)|code for non-empty
// dict entries). Phase 1 pre-aggregates per part in code space without reading
// DictHashes on duplicate rows and scatters aligned []uint64 records; Phase 2
// aggregates directly in a flat word-addressed hash table with zero byte
// arena parsing or keyOffs indirection. Any batch that is nullable, non-dict,
// or exceeds the dict pin budget seamlessly drains to the canonical byte path.

type mkWordKeyKind uint8

const (
	mkWordKeyInt64 mkWordKeyKind = iota
	mkWordKeyBool
	mkWordKeyConst
	mkWordKeyDictU32
	mkWordKeyDictI64
	mkWordKeyCaseEq1U32
	mkWordKeyCaseEq2U32
	mkWordKeyCaseEq1I64
	mkWordKeyCaseEq2I64
)

type mkWordBoundKey struct {
	kind      mkWordKeyKind
	ints      []int64
	bools     []bool
	codesU32  []uint32
	codesI64  []int64
	eq0       []int64
	eq1       []int64
	v0, v1    int64
	thenIsCol bool
	uDict     uint64
	refIDHi   uint64
	emptyCode uint64
	constWord uint64
	constHash uint64
	hashes    []uint64
	arena     []byte
	offs      []uint32
}

func bindMKWordBatchKeys(
	dst []mkWordBoundKey,
	plan *mkPlan,
	cols []collections.ProjectedColumnSlice,
	strCols []mkBatchStrCol,
	caseConjNN [][]bool,
	rows int,
) ([]mkWordBoundKey, bool) {
	n := len(plan.keys)
	if n == 0 || n > mkWordMaxKeys {
		return dst[:0], false
	}
	if cap(dst) < n {
		dst = make([]mkWordBoundKey, n)
	} else {
		dst = dst[:n]
	}
	for ki := 0; ki < n; ki++ {
		ks := &plan.keys[ki]
		switch ks.kind {
		case mkKeyDirectInt64:
			col := &cols[ks.slot]
			if col.Valid != nil || col.Missing != nil || len(col.Int64s) < rows {
				return dst[:0], false
			}
			dst[ki] = mkWordBoundKey{
				kind: mkWordKeyInt64,
				ints: col.Int64s[:rows],
			}
		case mkKeyDirectBool:
			col := &cols[ks.slot]
			if col.Valid != nil || col.Missing != nil || len(col.Bools) < rows {
				return dst[:0], false
			}
			dst[ki] = mkWordBoundKey{
				kind:  mkWordKeyBool,
				bools: col.Bools[:rows],
			}
		case mkKeyConst:
			switch ks.constVal.kind {
			case mkCaseValConstInt64:
				w := uint64(ks.constVal.intVal)
				dst[ki] = mkWordBoundKey{kind: mkWordKeyConst, constWord: w, constHash: w}
			case mkCaseValConstBool:
				if ks.constVal.boolVal {
					dst[ki] = mkWordBoundKey{kind: mkWordKeyConst, constWord: 1, constHash: mkHashBoolTrue}
				} else {
					dst[ki] = mkWordBoundKey{kind: mkWordKeyConst, constWord: 0, constHash: mkHashBoolFalse}
				}
			case mkCaseValConstString:
				if len(ks.constVal.strBytes) != 0 {
					return dst[:0], false
				}
				dst[ki] = mkWordBoundKey{kind: mkWordKeyConst, constWord: 0, constHash: radixEmptyStrHash}
			default:
				return dst[:0], false
			}
		case mkKeyDirectString:
			sc := &strCols[ks.slot]
			if sc.dictRefID == 0 || sc.repr != mkStrReprFlatDict || sc.nullable || !sc.hasCodes(rows) || len(sc.dictOffsets) < 2 {
				return dst[:0], false
			}
			dLen := len(sc.dictOffsets) - 1
			var hashes []uint64
			if len(sc.dictHashes) >= dLen {
				hashes = sc.dictHashes[:dLen]
			}
			if len(sc.dictCodesU32) >= rows {
				dst[ki] = mkWordBoundKey{
					kind:      mkWordKeyDictU32,
					codesU32:  sc.dictCodesU32[:rows],
					uDict:     uint64(dLen),
					refIDHi:   uint64(sc.dictRefID) << 32,
					emptyCode: sc.emptyCode,
					hashes:    hashes,
					arena:     sc.dictArena,
					offs:      sc.dictOffsets[:dLen+1],
				}
			} else {
				dst[ki] = mkWordBoundKey{
					kind:      mkWordKeyDictI64,
					codesI64:  sc.dictCodes[:rows],
					uDict:     uint64(dLen),
					refIDHi:   uint64(sc.dictRefID) << 32,
					emptyCode: sc.emptyCode,
					hashes:    hashes,
					arena:     sc.dictArena,
					offs:      sc.dictOffsets[:dLen+1],
				}
			}
		case mkKeyCase:
			if len(ks.branches) != 1 || !caseConjNN[ki][0] {
				return dst[:0], false
			}
			br := &ks.branches[0]
			if !br.isSimpleEq1 && !br.isSimpleEq2 {
				return dst[:0], false
			}
			tv := &br.thenVal
			ev := &ks.elseVal
			var sc *mkBatchStrCol
			var thenIsCol bool
			if tv.kind == mkCaseValColString && ev.kind == mkCaseValConstString && len(ev.strBytes) == 0 {
				sc = &strCols[tv.slot]
				thenIsCol = true
			} else if tv.kind == mkCaseValConstString && len(tv.strBytes) == 0 && ev.kind == mkCaseValColString {
				sc = &strCols[ev.slot]
				thenIsCol = false
			} else {
				return dst[:0], false
			}
			if sc.dictRefID == 0 || sc.repr != mkStrReprFlatDict || sc.nullable || !sc.hasCodes(rows) || len(sc.dictOffsets) < 2 {
				return dst[:0], false
			}
			dLen := len(sc.dictOffsets) - 1
			var hashes []uint64
			if len(sc.dictHashes) >= dLen {
				hashes = sc.dictHashes[:dLen]
			}
			wk := mkWordBoundKey{
				eq0:       cols[br.eqSlot0].Int64s[:rows],
				v0:        br.eqVal0,
				thenIsCol: thenIsCol,
				uDict:     uint64(dLen),
				refIDHi:   uint64(sc.dictRefID) << 32,
				emptyCode: sc.emptyCode,
				constWord: 0,
				hashes:    hashes,
				arena:     sc.dictArena,
				offs:      sc.dictOffsets[:dLen+1],
			}
			if br.isSimpleEq2 {
				wk.eq1 = cols[br.eqSlot1].Int64s[:rows]
				wk.v1 = br.eqVal1
				if len(sc.dictCodesU32) >= rows {
					wk.kind = mkWordKeyCaseEq2U32
					wk.codesU32 = sc.dictCodesU32[:rows]
				} else {
					wk.kind = mkWordKeyCaseEq2I64
					wk.codesI64 = sc.dictCodes[:rows]
				}
			} else {
				if len(sc.dictCodesU32) >= rows {
					wk.kind = mkWordKeyCaseEq1U32
					wk.codesU32 = sc.dictCodesU32[:rows]
				} else {
					wk.kind = mkWordKeyCaseEq1I64
					wk.codesI64 = sc.dictCodes[:rows]
				}
			}
			dst[ki] = wk
		default:
			return dst[:0], false
		}
	}
	return dst, true
}

func extractMKWordRow(dst *[mkWordMaxKeys]uint64, wordKeys []mkWordBoundKey, r int) bool {
	for ki := range wordKeys {
		wk := &wordKeys[ki]
		switch wk.kind {
		case mkWordKeyInt64:
			dst[ki] = uint64(wk.ints[r])
		case mkWordKeyBool:
			if wk.bools[r] {
				dst[ki] = 1
			} else {
				dst[ki] = 0
			}
		case mkWordKeyConst:
			dst[ki] = wk.constWord
		case mkWordKeyDictU32:
			c := uint64(wk.codesU32[r])
			if c >= wk.uDict {
				return false
			}
			if c == wk.emptyCode {
				dst[ki] = 0
			} else {
				dst[ki] = wk.refIDHi | c
			}
		case mkWordKeyDictI64:
			c := uint64(wk.codesI64[r])
			if c >= wk.uDict {
				return false
			}
			if c == wk.emptyCode {
				dst[ki] = 0
			} else {
				dst[ki] = wk.refIDHi | c
			}
		case mkWordKeyCaseEq2U32:
			if (wk.eq0[r] == wk.v0 && wk.eq1[r] == wk.v1) == wk.thenIsCol {
				c := uint64(wk.codesU32[r])
				if c >= wk.uDict {
					return false
				}
				if c == wk.emptyCode {
					dst[ki] = 0
				} else {
					dst[ki] = wk.refIDHi | c
				}
			} else {
				dst[ki] = wk.constWord
			}
		case mkWordKeyCaseEq1U32:
			if (wk.eq0[r] == wk.v0) == wk.thenIsCol {
				c := uint64(wk.codesU32[r])
				if c >= wk.uDict {
					return false
				}
				if c == wk.emptyCode {
					dst[ki] = 0
				} else {
					dst[ki] = wk.refIDHi | c
				}
			} else {
				dst[ki] = wk.constWord
			}
		case mkWordKeyCaseEq2I64:
			if (wk.eq0[r] == wk.v0 && wk.eq1[r] == wk.v1) == wk.thenIsCol {
				c := uint64(wk.codesI64[r])
				if c >= wk.uDict {
					return false
				}
				if c == wk.emptyCode {
					dst[ki] = 0
				} else {
					dst[ki] = wk.refIDHi | c
				}
			} else {
				dst[ki] = wk.constWord
			}
		case mkWordKeyCaseEq1I64:
			if (wk.eq0[r] == wk.v0) == wk.thenIsCol {
				c := uint64(wk.codesI64[r])
				if c >= wk.uDict {
					return false
				}
				if c == wk.emptyCode {
					dst[ki] = 0
				} else {
					dst[ki] = wk.refIDHi | c
				}
			} else {
				dst[ki] = wk.constWord
			}
		}
	}
	return true
}

func extractAndHashMKWordRow(dst *[mkWordMaxKeys]uint64, wordKeys []mkWordBoundKey, r int) (uint64, bool) {
	h := mkHashInit
	for ki := range wordKeys {
		wk := &wordKeys[ki]
		var eh uint64
		switch wk.kind {
		case mkWordKeyInt64:
			v := uint64(wk.ints[r])
			dst[ki] = v
			eh = v
		case mkWordKeyBool:
			if wk.bools[r] {
				dst[ki] = 1
				eh = mkHashBoolTrue
			} else {
				dst[ki] = 0
				eh = mkHashBoolFalse
			}
		case mkWordKeyConst:
			dst[ki] = wk.constWord
			eh = wk.constHash
		case mkWordKeyDictU32:
			c := uint64(wk.codesU32[r])
			if c >= wk.uDict {
				return 0, false
			}
			if c == wk.emptyCode {
				dst[ki] = 0
				eh = radixEmptyStrHash
			} else {
				dst[ki] = wk.refIDHi | c
				if wk.hashes != nil {
					eh = wk.hashes[c]
				} else {
					eh = radixHashStrBytes(wk.arena[wk.offs[c]:wk.offs[c+1]])
				}
			}
		case mkWordKeyDictI64:
			c := uint64(wk.codesI64[r])
			if c >= wk.uDict {
				return 0, false
			}
			if c == wk.emptyCode {
				dst[ki] = 0
				eh = radixEmptyStrHash
			} else {
				dst[ki] = wk.refIDHi | c
				if wk.hashes != nil {
					eh = wk.hashes[c]
				} else {
					eh = radixHashStrBytes(wk.arena[wk.offs[c]:wk.offs[c+1]])
				}
			}
		case mkWordKeyCaseEq2U32:
			if (wk.eq0[r] == wk.v0 && wk.eq1[r] == wk.v1) == wk.thenIsCol {
				c := uint64(wk.codesU32[r])
				if c >= wk.uDict {
					return 0, false
				}
				if c == wk.emptyCode {
					dst[ki] = 0
					eh = radixEmptyStrHash
				} else {
					dst[ki] = wk.refIDHi | c
					if wk.hashes != nil {
						eh = wk.hashes[c]
					} else {
						eh = radixHashStrBytes(wk.arena[wk.offs[c]:wk.offs[c+1]])
					}
				}
			} else {
				dst[ki] = 0
				eh = radixEmptyStrHash
			}
		case mkWordKeyCaseEq1U32:
			if (wk.eq0[r] == wk.v0) == wk.thenIsCol {
				c := uint64(wk.codesU32[r])
				if c >= wk.uDict {
					return 0, false
				}
				if c == wk.emptyCode {
					dst[ki] = 0
					eh = radixEmptyStrHash
				} else {
					dst[ki] = wk.refIDHi | c
					if wk.hashes != nil {
						eh = wk.hashes[c]
					} else {
						eh = radixHashStrBytes(wk.arena[wk.offs[c]:wk.offs[c+1]])
					}
				}
			} else {
				dst[ki] = 0
				eh = radixEmptyStrHash
			}
		case mkWordKeyCaseEq2I64:
			if (wk.eq0[r] == wk.v0 && wk.eq1[r] == wk.v1) == wk.thenIsCol {
				c := uint64(wk.codesI64[r])
				if c >= wk.uDict {
					return 0, false
				}
				if c == wk.emptyCode {
					dst[ki] = 0
					eh = radixEmptyStrHash
				} else {
					dst[ki] = wk.refIDHi | c
					if wk.hashes != nil {
						eh = wk.hashes[c]
					} else {
						eh = radixHashStrBytes(wk.arena[wk.offs[c]:wk.offs[c+1]])
					}
				}
			} else {
				dst[ki] = 0
				eh = radixEmptyStrHash
			}
		case mkWordKeyCaseEq1I64:
			if (wk.eq0[r] == wk.v0) == wk.thenIsCol {
				c := uint64(wk.codesI64[r])
				if c >= wk.uDict {
					return 0, false
				}
				if c == wk.emptyCode {
					dst[ki] = 0
					eh = radixEmptyStrHash
				} else {
					dst[ki] = wk.refIDHi | c
					if wk.hashes != nil {
						eh = wk.hashes[c]
					} else {
						eh = radixHashStrBytes(wk.arena[wk.offs[c]:wk.offs[c+1]])
					}
				}
			} else {
				dst[ki] = 0
				eh = radixEmptyStrHash
			}
		}
		h = mkMixKeyHash(h, eh)
	}
	return fmix64(h), true
}

func mkWordCanonicalHash(words []uint64, keyKinds []mkValKind, dictRefs []mkDictRef) uint64 {
	h := mkHashInit
	for ki, kind := range keyKinds {
		w := words[ki]
		var eh uint64
		switch kind {
		case mkValInt64:
			eh = w
		case mkValBool:
			if w != 0 {
				eh = mkHashBoolTrue
			} else {
				eh = mkHashBoolFalse
			}
		case mkValString:
			if w == 0 {
				eh = radixEmptyStrHash
			} else {
				refID := uint32(w >> 32)
				code := uint32(w)
				d := &dictRefs[refID]
				if uint64(code) < uint64(len(d.hashes)) {
					eh = d.hashes[code]
				} else {
					eh = radixHashStrBytes(d.arena[d.offsets[code]:d.offsets[code+1]])
				}
			}
		}
		h = mkMixKeyHash(h, eh)
	}
	return fmix64(h)
}

func mkWordLocalHash(k int, rec *[mkWordMaxKeys]uint64) uint64 {
	var h uint64
	switch k {
	case 2:
		h = rec[0]*0x9e3779b97f4a7c15 ^ rec[1]*0xbf58476d1ce4e5b9
	case 3:
		h = rec[0]*0x9e3779b97f4a7c15 ^ rec[1]*0xbf58476d1ce4e5b9 ^ rec[2]*0x94d049bb133111eb
	case 4:
		h = rec[0]*0x9e3779b97f4a7c15 ^ rec[1]*0xbf58476d1ce4e5b9 ^ rec[2]*0x94d049bb133111eb ^ rec[3]*0xff51afd7ed558ccd
	case 5:
		h = rec[0]*0x9e3779b97f4a7c15 ^ rec[1]*0xbf58476d1ce4e5b9 ^ rec[2]*0x94d049bb133111eb ^ rec[3]*0xff51afd7ed558ccd ^ rec[4]*0xc4ceb9fe1a85ec53
	default:
		h = mkHashInit
		for i := 0; i < k; i++ {
			h = (bits.RotateLeft64(h, 27) ^ rec[i]) * mkHashMul
		}
	}
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	return h ^ (h >> 33)
}

func encodeMKWordTupleToBytes(dst []byte, words []uint64, plan *mkPlan) []byte {
	nb := plan.nullBytes
	hdr := nb + plan.dictRefBytes
	if cap(dst) < hdr {
		dst = make([]byte, hdr)
	} else {
		dst = dst[:hdr]
		clear(dst)
	}
	for ki := range plan.keys {
		w := words[ki]
		switch plan.keys[ki].valKind {
		case mkValInt64:
			dst = binary.LittleEndian.AppendUint64(dst, w)
		case mkValBool:
			dst = append(dst, byte(w&1))
		case mkValString:
			if w == 0 {
				dst = append(dst, 0)
			} else {
				si := plan.strKeyIdx[ki]
				dst[nb+(si>>3)] |= byte(1 << uint(si&7))
				dst = binary.LittleEndian.AppendUint64(dst, w)
			}
		}
	}
	return dst
}

func decodeMKWordKeyBorrowed(words []uint64, plan *mkPlan, dictRefs []mkDictRef, dst []Value) {
	for ki := range plan.keys {
		w := words[ki]
		switch plan.keys[ki].valKind {
		case mkValInt64:
			dst[ki] = Int64Value(int64(w))
		case mkValBool:
			dst[ki] = BoolValue(w != 0)
		case mkValString:
			if w == 0 {
				dst[ki] = StringBytesValue(mkEmptyNonNilBytes)
			} else {
				sb := resolveMKDictRef(dictRefs, w)
				if len(sb) == 0 {
					dst[ki] = StringBytesValue(mkEmptyNonNilBytes)
				} else {
					dst[ki] = StringBytesValue(sb)
				}
			}
		}
	}
}

func mkWordKeysEqualCrossDict(a, b []uint64, isStr []bool, dictRefs []mkDictRef) bool {
	for i := range isStr {
		if !isStr[i] && a[i] != b[i] {
			return false
		}
	}
	for i := range isStr {
		if !isStr[i] || a[i] == b[i] {
			continue
		}
		ra, rb := a[i], b[i]
		idA, cA := uint32(ra>>32), uint32(ra)
		idB, cB := uint32(rb>>32), uint32(rb)
		var sa, sb []byte
		if idA != 0 && int(idA) < len(dictRefs) {
			d := &dictRefs[idA]
			s0, s1 := d.offsets[cA], d.offsets[cA+1]
			if s0 != s1 {
				sa = d.arena[s0:s1]
			}
		}
		if idB != 0 && int(idB) < len(dictRefs) {
			d := &dictRefs[idB]
			s0, s1 := d.offsets[cB], d.offsets[cB+1]
			if s0 != s1 {
				sb = d.arena[s0:s1]
			}
		}
		if len(sa) != len(sb) || (len(sa) > 0 && !dictEvalBytesEqualSameLen(sa, sb)) {
			return false
		}
	}
	return true
}

const mkVecBatch = 256

// extractAndHashMKWordBlock extracts and hashes bn (<= mkVecBatch) rows
// column-at-a-time so the per-key kind switch runs ONCE per 256 rows instead
// of K times per row. Returns (-1) on success, or the first local index j
// where an out-of-range dictionary code requires nullable byte fallback.
func extractAndHashMKWordBlock(
	colBuf *[mkWordMaxKeys][mkVecBatch]uint64,
	hBuf *[mkVecBatch]uint64,
	wordKeys []mkWordBoundKey,
	useMatched bool,
	matched []int,
	baseIdx int,
	bn int,
) int {
	for j := 0; j < bn; j++ {
		hBuf[j] = mkHashInit
	}
	if !useMatched {
		for ki := range wordKeys {
			wk := &wordKeys[ki]
			cb := &colBuf[ki]
			switch wk.kind {
			case mkWordKeyInt64:
				ints := wk.ints[baseIdx : baseIdx+bn]
				for j := 0; j < bn; j++ {
					v := uint64(ints[j])
					cb[j] = v
					hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ v) * mkHashMul
				}
			case mkWordKeyBool:
				bools := wk.bools[baseIdx : baseIdx+bn]
				for j := 0; j < bn; j++ {
					if bools[j] {
						cb[j] = 1
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ mkHashBoolTrue) * mkHashMul
					} else {
						cb[j] = 0
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ mkHashBoolFalse) * mkHashMul
					}
				}
			case mkWordKeyConst:
				cw := wk.constWord
				ch := wk.constHash
				for j := 0; j < bn; j++ {
					cb[j] = cw
					hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ ch) * mkHashMul
				}
			case mkWordKeyDictU32:
				codes := wk.codesU32[baseIdx : baseIdx+bn]
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				if hashes := wk.hashes; hashes != nil {
					for j := 0; j < bn; j++ {
						c := uint64(codes[j])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ hashes[c]) * mkHashMul
						}
					}
				} else {
					arena, offs := wk.arena, wk.offs
					for j := 0; j < bn; j++ {
						c := uint64(codes[j])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							eh := radixHashStrBytes(arena[offs[c]:offs[c+1]])
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
						}
					}
				}
			case mkWordKeyDictI64:
				codes := wk.codesI64[baseIdx : baseIdx+bn]
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				if hashes := wk.hashes; hashes != nil {
					for j := 0; j < bn; j++ {
						c := uint64(codes[j])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ hashes[c]) * mkHashMul
						}
					}
				} else {
					arena, offs := wk.arena, wk.offs
					for j := 0; j < bn; j++ {
						c := uint64(codes[j])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							eh := radixHashStrBytes(arena[offs[c]:offs[c+1]])
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
						}
					}
				}
			case mkWordKeyCaseEq2U32:
				eq0 := wk.eq0[baseIdx : baseIdx+bn]
				eq1 := wk.eq1[baseIdx : baseIdx+bn]
				v0, v1 := wk.v0, wk.v1
				thenIsCol := wk.thenIsCol
				codes := wk.codesU32[baseIdx : baseIdx+bn]
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				if hashes := wk.hashes; hashes != nil {
					for j := 0; j < bn; j++ {
						if (eq0[j] == v0 && eq1[j] == v1) == thenIsCol {
							c := uint64(codes[j])
							if c >= uDict {
								return j
							}
							if c == emptyCode {
								cb[j] = 0
								hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
							} else {
								cb[j] = refIDHi | c
								hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ hashes[c]) * mkHashMul
							}
						} else {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						}
					}
				} else {
					arena, offs := wk.arena, wk.offs
					for j := 0; j < bn; j++ {
						if (eq0[j] == v0 && eq1[j] == v1) == thenIsCol {
							c := uint64(codes[j])
							if c >= uDict {
								return j
							}
							if c == emptyCode {
								cb[j] = 0
								hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
							} else {
								cb[j] = refIDHi | c
								eh := radixHashStrBytes(arena[offs[c]:offs[c+1]])
								hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
							}
						} else {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						}
					}
				}
			case mkWordKeyCaseEq1U32:
				eq0 := wk.eq0[baseIdx : baseIdx+bn]
				v0 := wk.v0
				thenIsCol := wk.thenIsCol
				codes := wk.codesU32[baseIdx : baseIdx+bn]
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				hashes := wk.hashes
				arena, offs := wk.arena, wk.offs
				for j := 0; j < bn; j++ {
					if (eq0[j] == v0) == thenIsCol {
						c := uint64(codes[j])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							var eh uint64
							if hashes != nil {
								eh = hashes[c]
							} else {
								eh = radixHashStrBytes(arena[offs[c]:offs[c+1]])
							}
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
						}
					} else {
						cb[j] = 0
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
					}
				}
			case mkWordKeyCaseEq2I64, mkWordKeyCaseEq1I64:
				eq0, eq1 := wk.eq0, wk.eq1
				v0, v1 := wk.v0, wk.v1
				isEq2 := wk.kind == mkWordKeyCaseEq2I64
				thenIsCol := wk.thenIsCol
				codes := wk.codesI64
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				hashes := wk.hashes
				arena, offs := wk.arena, wk.offs
				for j := 0; j < bn; j++ {
					r := baseIdx + j
					hit := eq0[r] == v0
					if isEq2 && hit {
						hit = eq1[r] == v1
					}
					if hit == thenIsCol {
						c := uint64(codes[r])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							var eh uint64
							if hashes != nil {
								eh = hashes[c]
							} else {
								eh = radixHashStrBytes(arena[offs[c]:offs[c+1]])
							}
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
						}
					} else {
						cb[j] = 0
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
					}
				}
			}
		}
	} else {
		rows := matched[baseIdx : baseIdx+bn]
		for ki := range wordKeys {
			wk := &wordKeys[ki]
			cb := &colBuf[ki]
			switch wk.kind {
			case mkWordKeyInt64:
				ints := wk.ints
				for j, r := range rows {
					v := uint64(ints[r])
					cb[j] = v
					hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ v) * mkHashMul
				}
			case mkWordKeyBool:
				bools := wk.bools
				for j, r := range rows {
					if bools[r] {
						cb[j] = 1
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ mkHashBoolTrue) * mkHashMul
					} else {
						cb[j] = 0
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ mkHashBoolFalse) * mkHashMul
					}
				}
			case mkWordKeyConst:
				cw := wk.constWord
				ch := wk.constHash
				for j := 0; j < bn; j++ {
					cb[j] = cw
					hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ ch) * mkHashMul
				}
			case mkWordKeyDictU32:
				codes := wk.codesU32
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				if hashes := wk.hashes; hashes != nil {
					for j, r := range rows {
						c := uint64(codes[r])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ hashes[c]) * mkHashMul
						}
					}
				} else {
					arena, offs := wk.arena, wk.offs
					for j, r := range rows {
						c := uint64(codes[r])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							eh := radixHashStrBytes(arena[offs[c]:offs[c+1]])
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
						}
					}
				}
			case mkWordKeyDictI64:
				codes := wk.codesI64
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				hashes := wk.hashes
				arena, offs := wk.arena, wk.offs
				for j, r := range rows {
					c := uint64(codes[r])
					if c >= uDict {
						return j
					}
					if c == emptyCode {
						cb[j] = 0
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
					} else {
						cb[j] = refIDHi | c
						var eh uint64
						if hashes != nil {
							eh = hashes[c]
						} else {
							eh = radixHashStrBytes(arena[offs[c]:offs[c+1]])
						}
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
					}
				}
			case mkWordKeyCaseEq2U32:
				eq0, eq1 := wk.eq0, wk.eq1
				v0, v1 := wk.v0, wk.v1
				thenIsCol := wk.thenIsCol
				codes := wk.codesU32
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				if hashes := wk.hashes; hashes != nil {
					for j, r := range rows {
						if (eq0[r] == v0 && eq1[r] == v1) == thenIsCol {
							c := uint64(codes[r])
							if c >= uDict {
								return j
							}
							if c == emptyCode {
								cb[j] = 0
								hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
							} else {
								cb[j] = refIDHi | c
								hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ hashes[c]) * mkHashMul
							}
						} else {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						}
					}
				} else {
					arena, offs := wk.arena, wk.offs
					for j, r := range rows {
						if (eq0[r] == v0 && eq1[r] == v1) == thenIsCol {
							c := uint64(codes[r])
							if c >= uDict {
								return j
							}
							if c == emptyCode {
								cb[j] = 0
								hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
							} else {
								cb[j] = refIDHi | c
								eh := radixHashStrBytes(arena[offs[c]:offs[c+1]])
								hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
							}
						} else {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						}
					}
				}
			case mkWordKeyCaseEq1U32:
				eq0 := wk.eq0
				v0 := wk.v0
				thenIsCol := wk.thenIsCol
				codes := wk.codesU32
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				hashes := wk.hashes
				arena, offs := wk.arena, wk.offs
				for j, r := range rows {
					if (eq0[r] == v0) == thenIsCol {
						c := uint64(codes[r])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							var eh uint64
							if hashes != nil {
								eh = hashes[c]
							} else {
								eh = radixHashStrBytes(arena[offs[c]:offs[c+1]])
							}
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
						}
					} else {
						cb[j] = 0
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
					}
				}
			case mkWordKeyCaseEq2I64, mkWordKeyCaseEq1I64:
				eq0, eq1 := wk.eq0, wk.eq1
				v0, v1 := wk.v0, wk.v1
				isEq2 := wk.kind == mkWordKeyCaseEq2I64
				thenIsCol := wk.thenIsCol
				codes := wk.codesI64
				uDict := wk.uDict
				emptyCode := wk.emptyCode
				refIDHi := wk.refIDHi
				hashes := wk.hashes
				arena, offs := wk.arena, wk.offs
				for j, r := range rows {
					hit := eq0[r] == v0
					if isEq2 && hit {
						hit = eq1[r] == v1
					}
					if hit == thenIsCol {
						c := uint64(codes[r])
						if c >= uDict {
							return j
						}
						if c == emptyCode {
							cb[j] = 0
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
						} else {
							cb[j] = refIDHi | c
							var eh uint64
							if hashes != nil {
								eh = hashes[c]
							} else {
								eh = radixHashStrBytes(arena[offs[c]:offs[c+1]])
							}
							hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ eh) * mkHashMul
						}
					} else {
						cb[j] = 0
						hBuf[j] = (bits.RotateLeft64(hBuf[j], 27) ^ radixEmptyStrHash) * mkHashMul
					}
				}
			}
		}
	}
	for j := 0; j < bn; j++ {
		hBuf[j] = fmix64(hBuf[j])
	}
	return -1
}

// mkWordTopKEntry is a 72-byte pointer-free entry for zero-allocation Phase-2
// Top-K harvesting on single-ORDER-BY COUNT(*) fixed-word queries. Keys are
// decoded into owned Values ONLY for the final <= Limit output rows!
type mkWordTopKEntry struct {
	cnt   int64
	words [mkWordMaxKeys]uint64
}

type mkWordSlabBuf struct {
	data []uint64
}

var (
	mkWordSlabSmallPool = sync.Pool{New: func() any { return &mkWordSlabBuf{data: make([]uint64, 0, mkWordSlabSmallWords)} }}
	mkWordSlabLargePool = sync.Pool{New: func() any { return &mkWordSlabBuf{data: make([]uint64, 0, mkWordSlabLargeWords)} }}
)

func acquireMKWordSlab(large bool) *mkWordSlabBuf {
	if large {
		s := mkWordSlabLargePool.Get().(*mkWordSlabBuf)
		s.data = s.data[:0]
		return s
	}
	s := mkWordSlabSmallPool.Get().(*mkWordSlabBuf)
	s.data = s.data[:0]
	return s
}

func releaseMKWordSlab(s *mkWordSlabBuf) {
	if s == nil {
		return
	}
	c := cap(s.data)
	s.data = s.data[:0]
	if c == mkWordSlabSmallWords {
		mkWordSlabSmallPool.Put(s)
	} else if c == mkWordSlabLargeWords {
		mkWordSlabLargePool.Put(s)
	}
}

type mkWordPartBuf struct {
	chunks       []*mkWordSlabBuf // records of [h, cnt, k0..k_{K-1}] (recWords = k+2)
	cur          *mkWordSlabBuf
	singleChunks []*mkWordSlabBuf // compact count-1 records of [h, k0..k_{K-1}] (recWords = k+1)
	curSingle    *mkWordSlabBuf
	count        int64
	accounted    int64
}

func (pb *mkWordPartBuf) sealCur() {
	if pb.cur != nil && len(pb.cur.data) > 0 {
		pb.chunks = append(pb.chunks, pb.cur)
		pb.cur = nil
	} else if pb.cur != nil {
		releaseMKWordSlab(pb.cur)
		pb.cur = nil
	}
	if pb.curSingle != nil && len(pb.curSingle.data) > 0 {
		pb.singleChunks = append(pb.singleChunks, pb.curSingle)
		pb.curSingle = nil
	} else if pb.curSingle != nil {
		releaseMKWordSlab(pb.curSingle)
		pb.curSingle = nil
	}
}

func (pb *mkWordPartBuf) release(curMem *atomic.Int64) {
	for i := range pb.chunks {
		releaseMKWordSlab(pb.chunks[i])
		pb.chunks[i] = nil
	}
	if pb.cur != nil {
		releaseMKWordSlab(pb.cur)
		pb.cur = nil
	}
	for i := range pb.singleChunks {
		releaseMKWordSlab(pb.singleChunks[i])
		pb.singleChunks[i] = nil
	}
	if pb.curSingle != nil {
		releaseMKWordSlab(pb.curSingle)
		pb.curSingle = nil
	}
	pb.chunks = pb.chunks[:0]
	pb.singleChunks = pb.singleChunks[:0]
	pb.count = 0
	if pb.accounted > 0 && curMem != nil {
		curMem.Add(-pb.accounted)
		pb.accounted = 0
	}
}

func (pb *mkWordPartBuf) ensureSingleSpace(needWords int, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if pb.curSingle != nil && cap(pb.curSingle.data)-len(pb.curSingle.data) >= needWords {
		return true
	}
	if pb.curSingle != nil {
		pb.singleChunks = append(pb.singleChunks, pb.curSingle)
		pb.curSingle = nil
	}
	var slab *mkWordSlabBuf
	switch {
	case len(pb.singleChunks) == 0 && needWords <= mkWordSlabSmallWords:
		bytesNeed := int64(mkWordSlabSmallWords) * 8
		if !mkTryReserveMem(curMem, peakMem, bytesNeed, maxMem) {
			return false
		}
		pb.accounted += bytesNeed
		slab = acquireMKWordSlab(false)
	case largeSlabOK && needWords <= mkWordSlabLargeWords:
		bytesNeed := int64(mkWordSlabLargeWords) * 8
		if !mkTryReserveMem(curMem, peakMem, bytesNeed, maxMem) {
			return false
		}
		pb.accounted += bytesNeed
		slab = acquireMKWordSlab(true)
	default:
		words := mkWordSlabSmallWords
		if needWords > words {
			words = needWords
		}
		bytesNeed := int64(words) * 8
		if !mkTryReserveMem(curMem, peakMem, bytesNeed, maxMem) {
			return false
		}
		pb.accounted += bytesNeed
		if words == mkWordSlabSmallWords {
			slab = acquireMKWordSlab(false)
		} else {
			slab = &mkWordSlabBuf{data: make([]uint64, 0, words)}
		}
	}
	pb.curSingle = slab
	return true
}

func (pb *mkWordPartBuf) ensureSpace(needWords int, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	if pb.cur != nil && cap(pb.cur.data)-len(pb.cur.data) >= needWords {
		return true
	}
	if pb.cur != nil {
		pb.chunks = append(pb.chunks, pb.cur)
		pb.cur = nil
	}
	var slab *mkWordSlabBuf
	switch {
	case len(pb.chunks) == 0 && needWords <= mkWordSlabSmallWords:
		bytesNeed := int64(mkWordSlabSmallWords) * 8
		if !mkTryReserveMem(curMem, peakMem, bytesNeed, maxMem) {
			return false
		}
		pb.accounted += bytesNeed
		slab = acquireMKWordSlab(false)
	case largeSlabOK && needWords <= mkWordSlabLargeWords:
		bytesNeed := int64(mkWordSlabLargeWords) * 8
		if !mkTryReserveMem(curMem, peakMem, bytesNeed, maxMem) {
			return false
		}
		pb.accounted += bytesNeed
		slab = acquireMKWordSlab(true)
	default:
		words := mkWordSlabSmallWords
		if needWords > words {
			words = needWords
		}
		bytesNeed := int64(words) * 8
		if !mkTryReserveMem(curMem, peakMem, bytesNeed, maxMem) {
			return false
		}
		pb.accounted += bytesNeed
		if words == mkWordSlabSmallWords {
			slab = acquireMKWordSlab(false)
		} else {
			slab = &mkWordSlabBuf{data: make([]uint64, 0, words)}
		}
	}
	pb.cur = slab
	return true
}

func (pb *mkWordPartBuf) appendWordRec(h, cnt uint64, k int, words []uint64, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	recWords := k + 2
	if pb.cur == nil || cap(pb.cur.data)-len(pb.cur.data) < recWords {
		if !pb.ensureSpace(recWords, largeSlabOK, maxMem, curMem, peakMem) {
			return false
		}
	}
	off := len(pb.cur.data)
	d := pb.cur.data[:off+recWords]
	d[off] = h
	d[off+1] = cnt
	switch k {
	case 2:
		d[off+2] = words[0]
		d[off+3] = words[1]
	case 3:
		d[off+2] = words[0]
		d[off+3] = words[1]
		d[off+4] = words[2]
	case 4:
		d[off+2] = words[0]
		d[off+3] = words[1]
		d[off+4] = words[2]
		d[off+5] = words[3]
	case 5:
		d[off+2] = words[0]
		d[off+3] = words[1]
		d[off+4] = words[2]
		d[off+5] = words[3]
		d[off+6] = words[4]
	default:
		copy(d[off+2:off+recWords], words[:k])
	}
	pb.cur.data = d
	pb.count++
	return true
}

type mkWordLocalTable struct {
	buckets   []uint32 // mkWordLocalBuckets (32 KiB)
	keys      []uint64 // flat stride k
	counts    []uint64
	k         int
	rowsSeen  int
	accounted int64
}

var mkWordLocalTablePool sync.Pool

func mkWordLocalTableFreshBytes(k int) int64 {
	return int64(mkWordLocalBuckets)*4 +
		int64(mkWordLocalMaxEntries*k)*8 +
		int64(mkWordLocalMaxEntries)*8
}

func (t *mkWordLocalTable) approxBytesAfterGrow(k int) int64 {
	keysCap := cap(t.keys)
	if keysCap < mkWordLocalMaxEntries*k {
		keysCap = mkWordLocalMaxEntries * k
	}
	return int64(len(t.buckets))*4 +
		int64(keysCap)*8 +
		int64(cap(t.counts))*8
}

func tryReuseMKWordLocalTable(t *mkWordLocalTable, k int, maxBudget int64) bool {
	if t == nil {
		return false
	}
	if maxBudget > 0 {
		limit := max(maxBudget, mkWordLocalTableFreshBytes(k))
		if t.approxBytesAfterGrow(k) > limit {
			return false
		}
	}
	t.k = k
	if cap(t.keys) < mkWordLocalMaxEntries*k {
		t.keys = make([]uint64, 0, mkWordLocalMaxEntries*k)
	}
	t.reset()
	return true
}

func acquireMKWordLocalTableWithCandidate(p any, k int, maxBudget int64) *mkWordLocalTable {
	if p != nil {
		t := p.(*mkWordLocalTable)
		if tryReuseMKWordLocalTable(t, k, maxBudget) {
			return t
		}
		// Drop oversized candidate instead of returning it to the calling P's
		// private sync.Pool slot where it would block compatible reuse.
		if obs := mkFlushObserver.Load(); obs != nil {
			obs.rejectedWordLocalTables.Add(1)
		}
	}
	return &mkWordLocalTable{
		buckets: make([]uint32, mkWordLocalBuckets),
		keys:    make([]uint64, 0, mkWordLocalMaxEntries*k),
		counts:  make([]uint64, 0, mkWordLocalMaxEntries),
		k:       k,
	}
}

func acquireMKWordLocalTable(k int, maxBudget int64) *mkWordLocalTable {
	return acquireMKWordLocalTableWithCandidate(mkWordLocalTablePool.Get(), k, maxBudget)
}

func releaseMKWordLocalTable(t *mkWordLocalTable) {
	if t == nil {
		return
	}
	t.reset()
	mkWordLocalTablePool.Put(t)
}

func (t *mkWordLocalTable) approxBytes() int64 {
	return int64(len(t.buckets))*4 + int64(cap(t.keys))*8 + int64(cap(t.counts))*8
}

func (t *mkWordLocalTable) reset() {
	clear(t.buckets)
	t.keys = t.keys[:0]
	t.counts = t.counts[:0]
	t.rowsSeen = 0
}

func (t *mkWordLocalTable) insert(k int, rec *[mkWordMaxKeys]uint64) int {
	lh := mkWordLocalHash(k, rec)
	mask := uint32(mkWordLocalBuckets - 1)
	tag := uint32((lh >> 56) << 24)
	pos := uint32(lh) & mask
	buckets := t.buckets
	keys := t.keys
	for {
		b := buckets[pos]
		if b == 0 {
			idx := len(t.counts)
			t.counts = append(t.counts, 1)
			t.keys = append(t.keys, rec[:k]...)
			buckets[pos] = tag | uint32(idx+1)
			t.rowsSeen++
			return idx + 1
		}
		if (b & 0xFF000000) == tag {
			gi := int((b & 0x00FFFFFF) - 1)
			off := gi * k
			var eq bool
			switch k {
			case 2:
				s := keys[off : off+2 : off+2]
				eq = s[0] == rec[0] && s[1] == rec[1]
			case 3:
				s := keys[off : off+3 : off+3]
				eq = s[0] == rec[0] && s[1] == rec[1] && s[2] == rec[2]
			case 4:
				s := keys[off : off+4 : off+4]
				eq = s[0] == rec[0] && s[1] == rec[1] && s[2] == rec[2] && s[3] == rec[3]
			case 5:
				s := keys[off : off+5 : off+5]
				eq = s[0] == rec[0] && s[1] == rec[1] && s[2] == rec[2] && s[3] == rec[3] && s[4] == rec[4]
			default:
				eq = true
				for j := 0; j < k; j++ {
					if keys[off+j] != rec[j] {
						eq = false
						break
					}
				}
			}
			if eq {
				t.counts[gi]++
				t.rowsSeen++
				return len(t.counts)
			}
		}
		pos = (pos + 1) & mask
	}
}

func (t *mkWordLocalTable) flushToWordParts(
	parts []mkWordPartBuf,
	partShift uint,
	keyKinds []mkValKind,
	dictRefs []mkDictRef,
	largeSlabOK bool,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) bool {
	n := len(t.counts)
	if n == 0 {
		return true
	}
	k := t.k
	keys := t.keys
	counts := t.counts
	for gi := 0; gi < n; gi++ {
		off := gi * k
		kw := keys[off : off+k]
		h := mkWordCanonicalHash(kw, keyKinds, dictRefs)
		if !parts[h>>partShift].appendWordRec(h, counts[gi], k, kw, largeSlabOK, maxMem, curMem, peakMem) {
			return false
		}
	}
	t.reset()
	return true
}

func (t *mkWordLocalTable) flushToByteParts(
	parts []mkPartBuf,
	partShift uint,
	plan *mkPlan,
	keyKinds []mkValKind,
	dictRefs []mkDictRef,
	keyBuf []byte,
	largeSlabOK bool,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) ([]byte, bool) {
	n := len(t.counts)
	if n == 0 {
		return keyBuf, true
	}
	k := t.k
	keys := t.keys
	counts := t.counts
	for gi := 0; gi < n; gi++ {
		off := gi * k
		kw := keys[off : off+k]
		h := mkWordCanonicalHash(kw, keyKinds, dictRefs)
		keyBuf = encodeMKWordTupleToBytes(keyBuf[:0], kw, plan)
		if !parts[h>>partShift].appendCountStarRec(h, keyBuf, counts[gi], largeSlabOK, maxMem, curMem, peakMem) {
			return keyBuf, false
		}
	}
	t.reset()
	return keyBuf, true
}

func drainMKWordPartsToByteParts(
	wordParts []mkWordPartBuf,
	byteParts []mkPartBuf,
	plan *mkPlan,
	keyBuf []byte,
	largeSlabOK bool,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) ([]byte, bool) {
	k := len(plan.keys)
	recWords := k + 2
	for p := 0; p < len(wordParts); p++ {
		wpb := &wordParts[p]
		wpb.sealCur()
		if wpb.count == 0 {
			wpb.release(curMem)
			continue
		}
		bpb := &byteParts[p]
		for ci := range wpb.chunks {
			data := wpb.chunks[ci].data
			for pos := 0; pos+recWords <= len(data); pos += recWords {
				h := data[pos]
				cnt := data[pos+1]
				keyBuf = encodeMKWordTupleToBytes(keyBuf[:0], data[pos+2:pos+recWords], plan)
				if !bpb.appendCountStarRec(h, keyBuf, cnt, largeSlabOK, maxMem, curMem, peakMem) {
					return keyBuf, false
				}
			}
		}
		singleRecWords := k + 1
		for ci := range wpb.singleChunks {
			data := wpb.singleChunks[ci].data
			for pos := 0; pos+singleRecWords <= len(data); pos += singleRecWords {
				h := data[pos]
				keyBuf = encodeMKWordTupleToBytes(keyBuf[:0], data[pos+1:pos+singleRecWords], plan)
				if !bpb.appendCountStarRec(h, keyBuf, 1, largeSlabOK, maxMem, curMem, peakMem) {
					return keyBuf, false
				}
			}
		}
		wpb.release(curMem)
	}
	return keyBuf, true
}

type mkWordPhase2Table struct {
	buckets       []uint32 // 0=empty; else (tag8<<24) | (gi+1)
	activeBuckets int
	hashes        []uint64
	counts        []uint64
	keys          []uint64 // flat stride k
	k             int
	accounted     int64
}

var mkWordPhase2TablePool sync.Pool

func newMKWordPhase2Table(initBuckets, k int) *mkWordPhase2Table {
	if initBuckets < 64 {
		initBuckets = 64
	}
	entCap := (initBuckets * 7) / 10
	if entCap < 32 {
		entCap = 32
	}
	return &mkWordPhase2Table{
		buckets:       make([]uint32, initBuckets),
		activeBuckets: initBuckets,
		hashes:        make([]uint64, 0, entCap),
		counts:        make([]uint64, 0, entCap),
		keys:          make([]uint64, 0, entCap*k),
		k:             k,
	}
}

func acquireMKWordPhase2Table(k int, maxBudget int64) *mkWordPhase2Table {
	if p := mkWordPhase2TablePool.Get(); p != nil {
		t := p.(*mkWordPhase2Table)
		t.k = k
		t.reset(64)
		if maxBudget <= 0 || t.approxBytes() <= maxBudget {
			return t
		}
		mkWordPhase2TablePool.Put(t)
	}
	return newMKWordPhase2Table(256, k)
}

func releaseMKWordPhase2Table(t *mkWordPhase2Table) {
	if t == nil {
		return
	}
	if t.approxBytes() <= mkMaxPooledP2Mem {
		t.reset(64)
		mkWordPhase2TablePool.Put(t)
	}
}

func (t *mkWordPhase2Table) approxBytes() int64 {
	return int64(len(t.buckets))*4 +
		int64(cap(t.hashes))*8 +
		int64(cap(t.counts))*8 +
		int64(cap(t.keys))*8
}

func (t *mkWordPhase2Table) reset(wantBuckets int) {
	if wantBuckets < 64 {
		wantBuckets = 64
	}
	if wantBuckets > len(t.buckets) {
		wantBuckets = len(t.buckets)
	}
	clear(t.buckets[:wantBuckets])
	t.activeBuckets = wantBuckets
	t.hashes = t.hashes[:0]
	t.counts = t.counts[:0]
	t.keys = t.keys[:0]
}

func (t *mkWordPhase2Table) syncMem(maxMem int64, curMem, peakMem *atomic.Int64) bool {
	cur := t.approxBytes()
	if cur > t.accounted {
		if !mkTryReserveMem(curMem, peakMem, cur-t.accounted, maxMem) {
			return false
		}
		t.accounted = cur
	} else if cur < t.accounted {
		curMem.Add(cur - t.accounted)
		t.accounted = cur
	}
	return true
}

func (t *mkWordPhase2Table) preSizeEmpty(wantBuckets, wantGroups int, maxMem int64, curMem, peakMem *atomic.Int64) {
	if wantBuckets < 64 {
		wantBuckets = 64
	}
	t.hashes = t.hashes[:0]
	t.counts = t.counts[:0]
	t.keys = t.keys[:0]
	if wantBuckets <= len(t.buckets) {
		clear(t.buckets[:wantBuckets])
		t.activeBuckets = wantBuckets
	} else {
		delta := int64(wantBuckets-len(t.buckets)) * 4
		if mkTryReserveMem(curMem, peakMem, delta, maxMem) {
			t.buckets = make([]uint32, wantBuckets)
			t.activeBuckets = wantBuckets
			t.accounted += delta
		} else {
			clear(t.buckets)
			t.activeBuckets = len(t.buckets)
		}
	}
	if wantGroups > cap(t.hashes) || wantGroups > cap(t.counts) || wantGroups*t.k > cap(t.keys) {
		hCap := max(cap(t.hashes), wantGroups)
		cCap := max(cap(t.counts), wantGroups)
		kCap := max(cap(t.keys), wantGroups*t.k)
		newTotal := int64(len(t.buckets))*4 + int64(hCap)*8 + int64(cCap)*8 + int64(kCap)*8
		delta := newTotal - t.accounted
		if delta <= 0 || mkTryReserveMem(curMem, peakMem, delta, maxMem) {
			if hCap > cap(t.hashes) {
				t.hashes = make([]uint64, 0, hCap)
			}
			if cCap > cap(t.counts) {
				t.counts = make([]uint64, 0, cCap)
			}
			if kCap > cap(t.keys) {
				t.keys = make([]uint64, 0, kCap)
			}
			if delta > 0 {
				t.accounted += delta
			}
		}
	}
}

func (t *mkWordPhase2Table) grow(maxMem int64, curMem, peakMem *atomic.Int64) error {
	newCap := t.activeBuckets * 2
	if newCap < 64 {
		newCap = 64
	}
	var nb []uint32
	if newCap <= len(t.buckets) {
		nb = t.buckets[:newCap]
		clear(nb)
	} else {
		delta := int64(newCap-len(t.buckets)) * 4
		if !mkTryReserveMem(curMem, peakMem, delta, maxMem) {
			return errMultiKeyFallback
		}
		nb = make([]uint32, newCap)
		t.buckets = nb
		t.accounted += delta
	}
	mask := uint32(newCap - 1)
	for gi, h := range t.hashes {
		tag := uint32(((h >> 46) & 0xFF) << 24)
		pos := uint32(h) & mask
		for nb[pos] != 0 {
			pos = (pos + 1) & mask
		}
		nb[pos] = tag | uint32(gi+1)
	}
	t.activeBuckets = newCap
	return nil
}

// consumeSingleChunk consumes compact count-1 records [h, k0..k_{K-1}]
// with hoisted width-specialized inner loops for common multi-key widths.
func (t *mkWordPhase2Table) consumeSingleChunk(
	chunk []uint64,
	k int,
	isStr []bool,
	dictRefs []mkDictRef,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	if k == 5 {
		return t.consumeSingleChunk5(chunk, isStr, dictRefs, maxMem, curMem, peakMem)
	}
	recWords := k + 1
	n := len(chunk)
	buckets := t.buckets[:t.activeBuckets]
	mask := uint32(len(buckets) - 1)
	growAt := (len(buckets) * 7) / 10
	hashes := t.hashes
	counts := t.counts
	keys := t.keys

	for pos := 0; pos+recWords <= n; pos += recWords {
		h := chunk[pos]
		recKeys := chunk[pos+1 : pos+recWords]

		tag := uint32(((h >> 46) & 0xFF) << 24)
		bi := uint32(h) & mask
		found := -1
		for {
			b := buckets[bi]
			if b == 0 {
				break
			}
			if (b & 0xFF000000) == tag {
				gi := int((b & 0x00FFFFFF) - 1)
				if hashes[gi] == h {
					off := gi * k
					eq := true
					for j := 0; j < k; j++ {
						if keys[off+j] != recKeys[j] {
							eq = false
							break
						}
					}
					if eq {
						found = gi
						break
					}
					if mkWordKeysEqualCrossDict(keys[off:off+k], recKeys, isStr, dictRefs) {
						copy(keys[off:off+k], recKeys)
						found = gi
						break
					}
				}
			}
			bi = (bi + 1) & mask
		}
		if found >= 0 {
			counts[found]++
			continue
		}

		if len(hashes) >= mkMaxGroupsPerTbl {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			return errMultiKeyFallback
		}
		if len(hashes)+1 > growAt {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			if err := t.grow(maxMem, curMem, peakMem); err != nil {
				return err
			}
			buckets = t.buckets[:t.activeBuckets]
			mask = uint32(len(buckets) - 1)
			growAt = (len(buckets) * 7) / 10
			bi = uint32(h) & mask
			for buckets[bi] != 0 {
				bi = (bi + 1) & mask
			}
		}

		gi := len(hashes)
		prevKeysCap := cap(keys)
		hashes = append(hashes, h)
		counts = append(counts, 1)
		keys = append(keys, recKeys...)
		buckets[bi] = tag | uint32(gi+1)

		if maxMem > 0 && (gi&63 == 0 || cap(keys) != prevKeysCap) {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			if !t.syncMem(maxMem, curMem, peakMem) {
				return errMultiKeyFallback
			}
		}
	}
	t.hashes, t.counts, t.keys = hashes, counts, keys
	if maxMem > 0 && !t.syncMem(maxMem, curMem, peakMem) {
		return errMultiKeyFallback
	}
	return nil
}

func (t *mkWordPhase2Table) consumeSingleChunk5(
	chunk []uint64,
	isStr []bool,
	dictRefs []mkDictRef,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	n := len(chunk)
	buckets := t.buckets[:t.activeBuckets]
	mask := uint32(len(buckets) - 1)
	growAt := (len(buckets) * 7) / 10
	hashes := t.hashes
	counts := t.counts
	keys := t.keys

	for pos := 0; pos+6 <= n; pos += 6 {
		rec := chunk[pos : pos+6 : pos+6]
		h := rec[0]
		k0, k1, k2, k3, k4 := rec[1], rec[2], rec[3], rec[4], rec[5]

		tag := uint32(((h >> 46) & 0xFF) << 24)
		bi := uint32(h) & mask
		found := -1
		for {
			b := buckets[bi]
			if b == 0 {
				break
			}
			if d := b ^ tag; d < (1 << 24) {
				gi := int(d - 1)
				if hashes[gi] == h {
					off := gi * 5
					s := keys[off : off+5 : off+5]
					if s[0] == k0 && s[1] == k1 && s[2] == k2 && s[3] == k3 && s[4] == k4 {
						found = gi
						break
					}
					if mkWordKeysEqualCrossDict(s, rec[1:], isStr, dictRefs) {
						s[0], s[1], s[2], s[3], s[4] = k0, k1, k2, k3, k4
						found = gi
						break
					}
				}
			}
			bi = (bi + 1) & mask
		}
		if found >= 0 {
			counts[found]++
			continue
		}

		if len(hashes) >= mkMaxGroupsPerTbl {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			return errMultiKeyFallback
		}
		if len(hashes)+1 > growAt {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			if err := t.grow(maxMem, curMem, peakMem); err != nil {
				return err
			}
			buckets = t.buckets[:t.activeBuckets]
			mask = uint32(len(buckets) - 1)
			growAt = (len(buckets) * 7) / 10
			bi = uint32(h) & mask
			for buckets[bi] != 0 {
				bi = (bi + 1) & mask
			}
		}

		gi := len(hashes)
		prevKeysCap := cap(keys)
		hashes = append(hashes, h)
		counts = append(counts, 1)
		off := len(keys)
		if off+5 <= cap(keys) {
			keys = keys[:off+5]
			ks := keys[off : off+5 : off+5]
			ks[0], ks[1], ks[2], ks[3], ks[4] = k0, k1, k2, k3, k4
		} else {
			keys = append(keys, k0, k1, k2, k3, k4)
		}
		buckets[bi] = tag | uint32(gi+1)

		if maxMem > 0 && (gi&63 == 0 || cap(keys) != prevKeysCap) {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			if !t.syncMem(maxMem, curMem, peakMem) {
				return errMultiKeyFallback
			}
		}
	}
	t.hashes, t.counts, t.keys = hashes, counts, keys
	if maxMem > 0 && !t.syncMem(maxMem, curMem, peakMem) {
		return errMultiKeyFallback
	}
	return nil
}

func (t *mkWordPhase2Table) consumeChunk(
	chunk []uint64,
	k int,
	isStr []bool,
	dictRefs []mkDictRef,
	maxMem int64,
	curMem, peakMem *atomic.Int64,
) error {
	recWords := k + 2
	n := len(chunk)
	buckets := t.buckets[:t.activeBuckets]
	mask := uint32(len(buckets) - 1)
	growAt := (len(buckets) * 7) / 10
	hashes := t.hashes
	counts := t.counts
	keys := t.keys

	for pos := 0; pos+recWords <= n; pos += recWords {
		h := chunk[pos]
		cnt := chunk[pos+1]
		recKeys := chunk[pos+2 : pos+recWords]

		tag := uint32(((h >> 46) & 0xFF) << 24)
		bi := uint32(h) & mask
		found := -1
		for {
			b := buckets[bi]
			if b == 0 {
				break
			}
			if (b & 0xFF000000) == tag {
				gi := int((b & 0x00FFFFFF) - 1)
				if hashes[gi] == h {
					off := gi * k
					var eq bool
					switch k {
					case 2:
						s := keys[off : off+2 : off+2]
						eq = s[0] == recKeys[0] && s[1] == recKeys[1]
					case 3:
						s := keys[off : off+3 : off+3]
						eq = s[0] == recKeys[0] && s[1] == recKeys[1] && s[2] == recKeys[2]
					case 4:
						s := keys[off : off+4 : off+4]
						eq = s[0] == recKeys[0] && s[1] == recKeys[1] && s[2] == recKeys[2] && s[3] == recKeys[3]
					case 5:
						s := keys[off : off+5 : off+5]
						eq = s[0] == recKeys[0] && s[1] == recKeys[1] && s[2] == recKeys[2] && s[3] == recKeys[3] && s[4] == recKeys[4]
					default:
						eq = true
						for j := 0; j < k; j++ {
							if keys[off+j] != recKeys[j] {
								eq = false
								break
							}
						}
					}
					if eq {
						found = gi
						break
					}
					if mkWordKeysEqualCrossDict(keys[off:off+k], recKeys, isStr, dictRefs) {
						copy(keys[off:off+k], recKeys)
						found = gi
						break
					}
				}
			}
			bi = (bi + 1) & mask
		}
		if found >= 0 {
			counts[found] += cnt
			continue
		}

		if len(hashes) >= mkMaxGroupsPerTbl {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			return errMultiKeyFallback
		}
		if len(hashes)+1 > growAt {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			if err := t.grow(maxMem, curMem, peakMem); err != nil {
				return err
			}
			buckets = t.buckets[:t.activeBuckets]
			mask = uint32(len(buckets) - 1)
			growAt = (len(buckets) * 7) / 10
			bi = uint32(h) & mask
			for buckets[bi] != 0 {
				bi = (bi + 1) & mask
			}
		}

		gi := len(hashes)
		prevKeysCap := cap(keys)
		hashes = append(hashes, h)
		counts = append(counts, cnt)
		keys = append(keys, recKeys...)
		buckets[bi] = tag | uint32(gi+1)

		if maxMem > 0 && (gi&63 == 0 || cap(keys) != prevKeysCap) {
			t.hashes, t.counts, t.keys = hashes, counts, keys
			if !t.syncMem(maxMem, curMem, peakMem) {
				return errMultiKeyFallback
			}
		}
	}
	t.hashes, t.counts, t.keys = hashes, counts, keys
	if maxMem > 0 && !t.syncMem(maxMem, curMem, peakMem) {
		return errMultiKeyFallback
	}
	return nil
}

// mkTopKCountItem is a 16-byte pointer-free entry for lightweight partition-local
// count-only Top-K pre-filtering before decoding string/composite keys.
type mkTopKCountItem struct {
	cnt int64
	gi  uint32
}

// mkSelectTopKCountIndices filters nGroups by primary COUNT(*)/COUNT(col)
// before decoding keys. When singleOrderKey is true, returns at most keep
// winning group indices directly in scratch; when false (secondary ORDER BY
// columns exist), tightens the count cutoff to the partition's keep-th best
// count so the caller skips all strictly-worse groups without decoding.
func mkSelectTopKCountIndices(
	aggWords []uint64,
	nGroups, stride, countWordOff, keep int,
	desc, singleOrderKey bool,
	hasCutoff, strictEqual bool,
	cutoff int64,
	scratch []mkTopKCountItem,
) (selected []mkTopKCountItem, outHasCutoff bool, outCutoff int64) {
	heap := scratch[:0]
	if !singleOrderKey && nGroups <= keep {
		return nil, hasCutoff, cutoff
	}

	// worseCnt(a, b) reports whether a is worse than b (min-heap for DESC, max-heap for ASC).
	siftUp := func(i int) {
		for i > 0 {
			p := (i - 1) / 2
			if desc {
				if heap[i].cnt >= heap[p].cnt {
					break
				}
			} else if heap[i].cnt <= heap[p].cnt {
				break
			}
			heap[i], heap[p] = heap[p], heap[i]
			i = p
		}
	}
	siftDown := func(i int) {
		hn := len(heap)
		for {
			l := 2*i + 1
			if l >= hn {
				break
			}
			best := l
			if r := l + 1; r < hn {
				if desc {
					if heap[r].cnt < heap[l].cnt {
						best = r
					}
				} else if heap[r].cnt > heap[l].cnt {
					best = r
				}
			}
			if desc {
				if heap[best].cnt >= heap[i].cnt {
					break
				}
			} else if heap[best].cnt <= heap[i].cnt {
				break
			}
			heap[i], heap[best] = heap[best], heap[i]
			i = best
		}
	}

	if stride == 1 && countWordOff == 0 {
		for gi := 0; gi < nGroups; gi++ {
			cnt := int64(aggWords[gi])
			if hasCutoff {
				if desc {
					if strictEqual {
						if cnt <= cutoff {
							continue
						}
					} else if cnt < cutoff {
						continue
					}
				} else {
					if strictEqual {
						if cnt >= cutoff {
							continue
						}
					} else if cnt > cutoff {
						continue
					}
				}
			}
			if len(heap) < keep {
				heap = append(heap, mkTopKCountItem{cnt: cnt, gi: uint32(gi)})
				siftUp(len(heap) - 1)
				if len(heap) == keep {
					root := heap[0].cnt
					if !hasCutoff || (desc && root > cutoff) || (!desc && root < cutoff) {
						hasCutoff = true
						cutoff = root
						if singleOrderKey {
							strictEqual = true
						}
					}
				}
			} else if (desc && cnt > heap[0].cnt) || (!desc && cnt < heap[0].cnt) {
				heap[0] = mkTopKCountItem{cnt: cnt, gi: uint32(gi)}
				siftDown(0)
				root := heap[0].cnt
				if (desc && root > cutoff) || (!desc && root < cutoff) {
					cutoff = root
				}
			}
		}
	} else {
		for gi := 0; gi < nGroups; gi++ {
			cnt := int64(aggWords[gi*stride+countWordOff])
			if hasCutoff {
				if desc {
					if strictEqual {
						if cnt <= cutoff {
							continue
						}
					} else if cnt < cutoff {
						continue
					}
				} else {
					if strictEqual {
						if cnt >= cutoff {
							continue
						}
					} else if cnt > cutoff {
						continue
					}
				}
			}
			if len(heap) < keep {
				heap = append(heap, mkTopKCountItem{cnt: cnt, gi: uint32(gi)})
				siftUp(len(heap) - 1)
				if len(heap) == keep {
					root := heap[0].cnt
					if !hasCutoff || (desc && root > cutoff) || (!desc && root < cutoff) {
						hasCutoff = true
						cutoff = root
						if singleOrderKey {
							strictEqual = true
						}
					}
				}
			} else if (desc && cnt > heap[0].cnt) || (!desc && cnt < heap[0].cnt) {
				heap[0] = mkTopKCountItem{cnt: cnt, gi: uint32(gi)}
				siftDown(0)
				root := heap[0].cnt
				if (desc && root > cutoff) || (!desc && root < cutoff) {
					cutoff = root
				}
			}
		}
	}

	if singleOrderKey {
		return heap, hasCutoff, cutoff
	}
	return nil, hasCutoff, cutoff
}

func publishMKGlobalTopKCutoff(val *atomic.Int64, candidate int64, desc bool) {
	for {
		cur := val.Load()
		if desc {
			if candidate <= cur {
				return
			}
		} else if candidate >= cur {
			return
		}
		if val.CompareAndSwap(cur, candidate) {
			return
		}
	}
}

// ============================================================================
// Main Entrypoint: tryExecColumnarMultiKeyGroupBy
// ============================================================================

var (
	mkPhase1WorkerPool      sync.Pool // *mkPhase1Worker (64-part default tier)
	mkPhase1WorkerTierPools [maxPhase2PartTiers]sync.Pool
)

func mkPhase1WorkerPoolFor(numParts int) *sync.Pool {
	if numParts == mkDefaultParts {
		return &mkPhase1WorkerPool
	}
	if tier := partTierIndex(numParts); tier >= 0 {
		return &mkPhase1WorkerTierPools[tier]
	}
	return nil
}

func acquireMKPhase1Worker(numParts, numCols, numKeys, aggStride int) *mkPhase1Worker {
	var ws *mkPhase1Worker
	if pool := mkPhase1WorkerPoolFor(numParts); pool != nil {
		if p := pool.Get(); p != nil {
			ws = p.(*mkPhase1Worker)
		}
	}
	if ws == nil {
		ws = &mkPhase1Worker{
			parts:       make([]mkPartBuf, numParts),
			wordParts:   make([]mkWordPartBuf, numParts),
			wordPartCur: make([][]uint64, numParts),
			keyScratch:  make([]byte, 0, 512),
		}
	} else if len(ws.parts) != numParts {
		ws.parts = make([]mkPartBuf, numParts)
		ws.wordParts = make([]mkWordPartBuf, numParts)
		ws.wordPartCur = make([][]uint64, numParts)
	}
	ws.localDisabled = false
	ws.wordMode = false
	ws.wordLocalDisabled = false
	ws.wordHasPart = false
	ws.wordLastGen = 0
	ws.wordLastPartID = 0
	ws.wordLastPartIdx = 0
	clear(ws.wordPartCur)
	if cap(ws.strCols) < numCols {
		ws.strCols = make([]mkBatchStrCol, numCols)
	} else {
		ws.strCols = ws.strCols[:numCols]
	}
	if cap(ws.slotDictCache) < numCols {
		ws.slotDictCache = make([]mkWorkerDictCacheEntry, numCols)
	} else {
		ws.slotDictCache = ws.slotDictCache[:numCols]
		clear(ws.slotDictCache)
	}
	ws.dictReg = nil
	if cap(ws.caseConjNN) < numKeys {
		ws.caseConjNN = make([][]bool, numKeys)
	} else {
		ws.caseConjNN = ws.caseConjNN[:numKeys]
	}
	if aggStride > 0 {
		if cap(ws.aggScratch) < aggStride {
			ws.aggScratch = make([]uint64, aggStride)
		} else {
			ws.aggScratch = ws.aggScratch[:aggStride]
		}
	} else {
		ws.aggScratch = ws.aggScratch[:0]
	}
	ws.selRows = ws.selRows[:0]
	ws.lutScratch = ws.lutScratch[:0]
	ws.keyScratch = ws.keyScratch[:0]
	ws.partLUTs.release()
	ws.partLUTs.setMemoryBudget(nil, 0)
	ws.partLUTs = columnarPartLUTCache{}
	ws.lazyLike.release()
	ws.lazyLike.setMemoryBudget(nil, nil, 0)
	ws.lazyLike.reset()
	return ws
}

func releaseMKPhase1Worker(ws *mkPhase1Worker) {
	if ws == nil {
		return
	}
	clear(ws.strCols)
	clear(ws.slotDictCache)
	ws.dictReg = nil
	clear(ws.boundKeys)
	clear(ws.wordKeys)
	ws.wordKeys = ws.wordKeys[:0]
	clear(ws.wordPartCur)
	if cap(ws.keyScratch) > 64<<10 {
		ws.keyScratch = make([]byte, 0, 512)
	}
	ws.partLUTs.release()
	ws.partLUTs.setMemoryBudget(nil, 0)
	ws.partLUTs = columnarPartLUTCache{}
	ws.lazyLike.release()
	ws.lazyLike.setMemoryBudget(nil, nil, 0)
	ws.vcols.release(nil)
	clear(ws.sortedCols)
	ws.sortedCols = ws.sortedCols[:0]
	ws.sortedBatch = collections.ProjectedColumnBatch{}
	if pool := mkPhase1WorkerPoolFor(len(ws.parts)); pool != nil {
		pool.Put(ws)
	}
}

var mkLocalTablePool sync.Pool

func mkLocalTableFreshBytes(stride, numStrAggs int) int64 {
	bytes := int64(mkLocalBuckets)*4 +
		int64(mkLocalMaxEntries)*8 +
		int64(mkLocalMaxEntries+1)*8 +
		int64(32<<10)
	if stride > 0 {
		bytes += int64(mkLocalMaxEntries*stride) * 8
	}
	if numStrAggs > 0 {
		bytes += int64(mkLocalMaxEntries*numStrAggs) * mkStrAggSlotSize
	}
	return bytes
}

func (t *mkLocalTable) approxBytesAfterGrow(stride, numStrAggs int) int64 {
	bytes := int64(len(t.buckets))*4 +
		int64(cap(t.hashes))*8 +
		int64(cap(t.keyOffs))*8 +
		int64(cap(t.keyArena))
	aggWordsCap := cap(t.aggWords)
	if stride > 0 && aggWordsCap < mkLocalMaxEntries*stride {
		aggWordsCap = mkLocalMaxEntries * stride
	}
	bytes += int64(aggWordsCap) * 8
	strAggsCap := cap(t.strAggs)
	strArenaCap := cap(t.strArena)
	if numStrAggs > 0 && strAggsCap < mkLocalMaxEntries*numStrAggs {
		strAggsCap = mkLocalMaxEntries * numStrAggs
	}
	bytes += int64(strAggsCap)*mkStrAggSlotSize + int64(strArenaCap)
	return bytes
}

func tryReuseMKLocalTable(t *mkLocalTable, stride, numStrAggs int, maxBudget int64) bool {
	if t == nil {
		return false
	}
	if maxBudget > 0 {
		limit := max(maxBudget, mkLocalTableFreshBytes(stride, numStrAggs))
		if t.approxBytesAfterGrow(stride, numStrAggs) > limit {
			return false
		}
	}
	t.stride = stride
	t.numStrAggs = numStrAggs
	if stride > 0 && cap(t.aggWords) < mkLocalMaxEntries*stride {
		t.aggWords = make([]uint64, 0, mkLocalMaxEntries*stride)
	}
	if numStrAggs > 0 && cap(t.strAggs) < mkLocalMaxEntries*numStrAggs {
		t.strAggs = make([]mkStrAggSlot, 0, mkLocalMaxEntries*numStrAggs)
	}
	t.reset()
	return true
}

func acquireMKLocalTableWithCandidate(p any, stride, numStrAggs int, maxBudget int64) *mkLocalTable {
	if p != nil {
		t := p.(*mkLocalTable)
		if tryReuseMKLocalTable(t, stride, numStrAggs, maxBudget) {
			return t
		}
		// Drop oversized candidate instead of returning it to the calling P's
		// private sync.Pool slot where it would block compatible reuse.
		if obs := mkFlushObserver.Load(); obs != nil {
			obs.rejectedLocalTables.Add(1)
		}
	}
	return newMKLocalTable(stride, numStrAggs)
}

func acquireMKLocalTable(stride, numStrAggs int, maxBudget int64) *mkLocalTable {
	return acquireMKLocalTableWithCandidate(mkLocalTablePool.Get(), stride, numStrAggs, maxBudget)
}

func releaseMKLocalTable(t *mkLocalTable) {
	if t == nil {
		return
	}
	if cap(t.keyArena) <= 512<<10 && cap(t.strArena) <= 512<<10 &&
		cap(t.aggWords) <= mkLocalMaxEntries*16 && cap(t.strAggs) <= mkLocalMaxEntries*8 {
		t.reset()
		mkLocalTablePool.Put(t)
	}
}

type mkPhase1Worker struct {
	parts             []mkPartBuf
	wordParts         []mkWordPartBuf
	wordPartCur       [][]uint64 // L1d-resident active single-rec slab cursors
	local             *mkLocalTable
	localDisabled     bool
	wordLocal         *mkWordLocalTable
	wordLocalDisabled bool
	wordMode          bool
	wordHasPart       bool
	wordLastGen       uint64
	wordLastPartID    uint64
	wordLastPartIdx   int
	selRows           []int
	lutScratch        []uint8
	partLUTs          columnarPartLUTCache
	lazyLike          columnarLazyDictLikeCache
	sortedCols        []collections.ProjectedColumnSlice
	sortedBatch       collections.ProjectedColumnBatch
	strCols           []mkBatchStrCol
	slotDictCache     []mkWorkerDictCacheEntry
	dictReg           *mkDictRefRegistry
	caseConjNN        [][]bool
	boundKeys         []mkBoundKey
	wordKeys          []mkWordBoundKey
	vecCols           [mkWordMaxKeys][mkVecBatch]uint64
	vecHashes         [mkVecBatch]uint64
	keyScratch        []byte
	aggScratch        []uint64
	vcols             cb1b11VColWorkerState
}

func (ws *mkPhase1Worker) ensureWordPartSingle(p, k int, largeSlabOK bool, maxMem int64, curMem, peakMem *atomic.Int64) bool {
	pb := &ws.wordParts[p]
	recWords := k + 1
	if d := ws.wordPartCur[p]; d != nil && pb.curSingle != nil {
		added := len(d) - len(pb.curSingle.data)
		pb.curSingle.data = d
		if added > 0 {
			pb.count += int64(added / recWords)
		}
	}
	if !pb.ensureSingleSpace(recWords, largeSlabOK, maxMem, curMem, peakMem) {
		ws.wordPartCur[p] = nil
		return false
	}
	ws.wordPartCur[p] = pb.curSingle.data
	return true
}

func (ws *mkPhase1Worker) syncWordPartCurAll(k int) {
	recWords := k + 1
	for p := 0; p < len(ws.wordPartCur); p++ {
		if d := ws.wordPartCur[p]; d != nil {
			pb := &ws.wordParts[p]
			if pb.curSingle != nil {
				added := len(d) - len(pb.curSingle.data)
				pb.curSingle.data = d
				if added > 0 {
					pb.count += int64(added / recWords)
				}
			}
			ws.wordPartCur[p] = nil
		}
	}
}

func (ws *mkPhase1Worker) tryRegisterImmutableDict(slot int, col *collections.ProjectedColumnSlice) (uint32, bool) {
	if ws == nil || ws.dictReg == nil || !col.DictImmutable {
		return 0, false
	}
	dLen := len(col.DictOffsets) - 1
	if dLen <= 0 || dLen > math.MaxUint32 || int(col.DictOffsets[dLen]) > len(col.DictArena) {
		return 0, false
	}
	offPtr := unsafe.Pointer(unsafe.SliceData(col.DictOffsets))
	arenaPtr := unsafe.Pointer(unsafe.SliceData(col.DictArena))
	ce := &ws.slotDictCache[slot]
	if ce.offPtr == offPtr && ce.offLen == len(col.DictOffsets) &&
		ce.arenaPtr == arenaPtr && ce.arenaLen == len(col.DictArena) {
		if ce.declined {
			return 0, false
		}
		if ce.refID != 0 {
			return ce.refID, true
		}
	}
	id, registered := ws.dictReg.registerWithMeta(col.DictArena, col.DictOffsets, col.DictHashes, col.DictSorted)
	ce.offPtr = offPtr
	ce.offLen = len(col.DictOffsets)
	ce.arenaPtr = arenaPtr
	ce.arenaLen = len(col.DictArena)
	if !registered {
		ce.refID = 0
		ce.declined = true
		return 0, false
	}
	ce.refID = id
	ce.declined = false
	return id, true
}

func (cp *CompiledPlan) tryExecColumnarMultiKeyGroupBy(
	ctx context.Context,
	workers int,
	maxMem int64,
	maxScan int64,
	stats *ExecutionStats,
) ([]Row, bool, error) {
	plan, ok := cp.compileColumnarMultiKeyPlan()
	if !ok {
		return nil, false, nil
	}

	// Run fast path when filter is absent, covered by fastFilter, or splits
	// into fastFilter + infallible CB1B-11 typed residual conjuncts.
	zonePreds := cp.extractColumnarZonePredicates()
	var fastFilter []columnarFastPred
	var residualExprs []*CompiledExpr
	var residualConds []*cb1b11CondNode
	var hasFastFilter bool
	var useLazyDictLike bool
	var useAdaptiveReorder bool
	var dictReqs map[string]collections.ProjectedDictRequirement
	if cp.filterExpr != nil {
		fastFilter, hasFastFilter = compileColumnarFastFilter(cp.filterExpr)
		if hasFastFilter && maxScan > 0 && cp.opts.NullSemantics == NullSemanticsSQL {
			// Under MaxScanDocs > 0, validate schema compatibility of fastFilter up front
			// so mixed-type predicates (e.g. double_col = 1) demote cleanly to residualConds
			// (or decline if PreProject is active) before charging rows against maxScan.
			if sc, sok := newCB1B11SchemaCtxAllowPreProj(cp, true); sok {
				for i := range fastFilter {
					if !sc.fastPredMatchesSchema(&fastFilter[i]) {
						hasFastFilter = false
						break
					}
				}
			}
		}
		if !hasFastFilter {
			if cb1b11ForceDisable.Load() || cp.opts.NullSemantics != NullSemanticsSQL {
				return nil, false, nil
			}
			sc, sok := newCB1B11SchemaCtx(cp)
			if !sok {
				return nil, false, nil
			}
			var hasFallible bool
			var fok bool
			fastFilter, residualExprs, residualConds, hasFallible, fok = sc.splitSchemaValidatedFilter(cp.filterExpr)
			if !fok {
				return nil, false, nil
			}
			zonePreds = sc.extractValidatedZonePreds(cp, hasFallible)
			hasFastFilter = len(fastFilter) > 0
		}
		dictReqs = cp.computeGroupByDictRequirements(fastFilter, residualExprs, false)
		zonePreds, dictReqs = stripLightDictZonePreds(zonePreds, dictReqs, maxScan)
		useLazyDictLike = !lazyDictLikeForceDisable.Load() && len(residualConds) == 0 && fastFilterHasCheapAndExpensiveDictLike(fastFilter)
		useAdaptiveReorder = useLazyDictLike && !adaptiveConjunctReorderDisable.Load()
		if useLazyDictLike && len(zonePreds) > 0 {
			// Drop substring ColumnZoneOpLike from zonePreds when lazy 3-state
			// dict-LIKE is active: otherwise evalStringColumnZonePredicate would
			// eagerly scan 100% of huge URL/Title dictionaries with matchSimpleLike
			// before cheap-predicate PREWHERE and lazy dict-LIKE even run.
			filteredZone := make([]collections.ColumnZonePredicate, 0, len(zonePreds))
			for _, zp := range zonePreds {
				if zp.Op != collections.ColumnZoneOpLike {
					filteredZone = append(filteredZone, zp)
				}
			}
			zonePreds = filteredZone
		}
		bindColumnarFastPredsToZone(fastFilter, cp.columnarFields, zonePreds)
	}
	// Yield 1-key virtual-column queries already handled by dictEvalPlan (e.g.
	// ClickBench Q27 untrimmed AVG(LENGTH(URL)) GROUP BY CounterID) so DLEN v1
	// ProjectedDictLengthsOnly and fusedDictNeqFastPath bypass dictionary I/O.
	if len(plan.virtualCols) > 0 && len(residualExprs) == 0 {
		if _, hasDictEval := cp.compileColumnarDictEvalPlan(); hasDictEval {
			return nil, false, nil
		}
	}

	if workers < 1 {
		workers = 1
	}
	phase1Workers, numParts, partShift := chooseMKPhase1Layout(workers, maxMem, useLazyDictLike)
	mkFastLastPhase1Workers.Store(int64(phase1Workers))

	var filterOnlyCols []bool
	if hasFastFilter && len(zonePreds) > 0 {
		nonFilterSlots := make(map[int]bool, len(cp.columnarFields))
		for _, re := range residualExprs {
			collectCompiledExprSlots(re, nonFilterSlots)
		}
		for _, pp := range cp.preProject {
			collectCompiledExprSlots(pp.expr, nonFilterSlots)
		}
		for _, gk := range cp.groupKeys {
			collectCompiledExprSlots(gk.expr, nonFilterSlots)
		}
		for _, a := range cp.groupAggs {
			collectCompiledExprSlots(a.expr, nonFilterSlots)
		}
		filterOnlyCols = computeColumnarFilterOnlyColumns(
			cp.col.MetaView(),
			cp.projectedFields,
			cp.columnarFields,
			fastFilter,
			zonePreds,
			cp.opts.NullSemantics,
			nonFilterSlots,
		)
	}

	var preFilter *columnarPreFilterSpec
	if hasFastFilter {
		preFilter = buildColumnarPreFilterSpecWithLazyLike(cp.columnarFields, cp.filterExpr, fastFilter, cp.opts.NullSemantics, phase1Workers, false)
	}

	// Always prefer zero-copy granule decoding: PreFilterGranule when preFilter
	// is active, ZeroCopyGranules when unfiltered (or all columns are filter cols).
	usePreFilterGranule := preFilter != nil
	useZeroCopyGranules := preFilter == nil

	// Under tight memory budgets, use smaller 4 KiB slabs to minimize overhead.
	largeSlabOK := maxMem == 0 || int64(phase1Workers)*int64(numParts) <= maxMem/(mkSlabLargeCap*2)
	var localPoolBudget int64
	if maxMem > 0 {
		localPoolBudget = maxMem / int64(phase1Workers*2)
		if localPoolBudget < 1 {
			localPoolBudget = 1
		}
	}

	var (
		scanCount         atomic.Int64
		curMem            atomic.Int64
		peakMem           atomic.Int64
		anyWordFallback   atomic.Bool
		strAggDictRefUsed atomic.Bool
		workerState       = make([]*mkPhase1Worker, phase1Workers)
	)
	if preFilter != nil {
		preFilter.setMemoryBudget(&curMem, maxMem)
		defer preFilter.release()
	}

	var dictReg *mkDictRefRegistry
	wantKeyDictRef := plan.hasStrColKey && plan.dictRefBytes > 0 && !mkDictRefForceDisable.Load()
	wantStrAggDictRef := plan.numStrAggs > 0 && !mkStrAggDictRefForceDisable.Load() && !mkDictRefForceDisable.Load()
	if wantKeyDictRef || wantStrAggDictRef {
		maxPinBytes := mkDictRefMaxPinBytes
		if maxMem > 0 {
			maxPinBytes = maxMem / 4
			if maxPinBytes > mkDictRefMaxPinBytes {
				maxPinBytes = mkDictRefMaxPinBytes
			}
		}
		if maxMem == 0 || maxPinBytes >= 4096 {
			dictReg = newMKDictRefRegistry(maxPinBytes, maxMem, &curMem, &peakMem)
			defer dictReg.release()
		}
	}
	useDictRef := dictReg != nil && wantKeyDictRef
	useStrAggDictRef := dictReg != nil && wantStrAggDictRef
	planWordCapable := plan.countStarOnly && useDictRef && !plan.hasVirtualStrKey && len(plan.keys) >= 1 && len(plan.keys) <= mkWordMaxKeys && !mkWordFastForceDisable.Load()
	var keyValKinds []mkValKind
	var keyIsStr []bool
	if planWordCapable {
		keyValKinds = make([]mkValKind, len(plan.keys))
		keyIsStr = make([]bool, len(plan.keys))
		for ki := range plan.keys {
			keyValKinds[ki] = plan.keys[ki].valKind
			keyIsStr[ki] = plan.keys[ki].valKind == mkValString
		}
	}

	releaseAllPhase1 := func() {
		for wi, ws := range workerState {
			if ws == nil {
				continue
			}
			for p := 0; p < len(ws.parts); p++ {
				ws.parts[p].release(&curMem)
				ws.wordParts[p].release(&curMem)
			}
			if ws.local != nil {
				if ws.local.accounted > 0 {
					curMem.Add(-ws.local.accounted)
					ws.local.accounted = 0
				}
				releaseMKLocalTable(ws.local)
				ws.local = nil
			}
			if ws.wordLocal != nil {
				if ws.wordLocal.accounted > 0 {
					curMem.Add(-ws.wordLocal.accounted)
					ws.wordLocal.accounted = 0
				}
				releaseMKWordLocalTable(ws.wordLocal)
				ws.wordLocal = nil
			}
			ws.vcols.release(&curMem)
			releaseMKPhase1Worker(ws)
			workerState[wi] = nil
		}
	}
	defer releaseAllPhase1()

	getWorker := func(workerID int) (*mkPhase1Worker, error) {
		if workerID < 0 || workerID >= len(workerState) {
			return nil, errMultiKeyFallback
		}
		if ws := workerState[workerID]; ws != nil {
			return ws, nil
		}
		ws := acquireMKPhase1Worker(numParts, len(cp.columnarFields)+len(plan.virtualCols), len(plan.keys), plan.aggStride)
		ws.partLUTs.setMemoryBudget(&curMem, maxMem)
		ws.lazyLike.setMemoryBudget(&curMem, &peakMem, maxMem)
		ws.lazyLike.setAdaptiveReorder(useAdaptiveReorder)
		ws.dictReg = dictReg
		for ki := range plan.keys {
			if plan.keys[ki].kind == mkKeyCase && len(plan.keys[ki].branches) > 0 {
				if cap(ws.caseConjNN[ki]) < len(plan.keys[ki].branches) {
					ws.caseConjNN[ki] = make([]bool, len(plan.keys[ki].branches))
				} else {
					ws.caseConjNN[ki] = ws.caseConjNN[ki][:len(plan.keys[ki].branches)]
				}
			}
		}
		if planWordCapable && !anyWordFallback.Load() {
			ws.wordMode = true
			wlt := acquireMKWordLocalTable(len(plan.keys), localPoolBudget)
			wltBytes := wlt.approxBytes()
			if maxMem == 0 || mkTryReserveMem(&curMem, &peakMem, wltBytes, maxMem) {
				wlt.accounted = wltBytes
				ws.wordLocal = wlt
			} else {
				releaseMKWordLocalTable(wlt)
				ws.wordLocalDisabled = true
			}
		} else {
			// Enable adaptive L1 local pre-agg when budget comfortably permits it.
			lt := acquireMKLocalTable(plan.aggStride, plan.numStrAggs, localPoolBudget)
			ltBytes := lt.approxBytes()
			if maxMem == 0 || mkTryReserveMem(&curMem, &peakMem, ltBytes, maxMem) {
				lt.accounted = ltBytes
				ws.local = lt
			} else {
				releaseMKLocalTable(lt)
				ws.localDisabled = true
			}
		}
		workerState[workerID] = ws
		return ws, nil
	}

	populateHashes := plan.hasStrColKey && len(dictReqs) == 0
	if populateHashes && (preFilter != nil || useLazyDictLike) {
		// PreFilterColumns carries filter-only dict columns (e.g. URL/Title for
		// LIKE '%needle%'). PopulateDictHashes hashes every dict column decoded
		// during pre-filtering (even on 0-hit parts), so skip it when a dict
		// substring filter is active and hash only surviving key rows on demand.
		for i := range fastFilter {
			k := fastFilter[i].kind
			if k == colPredDictLike || k == colPredDictMultiLike {
				populateHashes = false
				break
			}
		}
	}

	scanOpts := collections.ColumnarBatchScanOptions{
		EnforceRLS:                    true,
		Workers:                       phase1Workers,
		ZonePredicates:                zonePreds,
		FilterOnlyColumns:             filterOnlyCols,
		SkipStringDictMaterialization: true,
		SkipDictBytesMaterialization:  true,
		PopulateDictHashes:            wantPopulateDictHashes(populateHashes),
		DictRequirements:              dictReqs,
		ZeroCopyGranules:              useZeroCopyGranules,
		AcceptDictCodesU32:            wantAcceptDictCodesU32(),
		PreFilterColumns:              preFilter.preFilterColumns(),
	}
	if usePreFilterGranule {
		scanOpts.PreFilterGranule = preFilter.makePreFilterGranuleFn(ctx, &scanCount, maxScan, nil)
	}

	semantics := cp.opts.NullSemantics
	countStarOnly := plan.countStarOnly
	aggStride := plan.aggStride
	numStrAggs := plan.numStrAggs

	scanStats, err := cp.col.ScanProjectedColumnsParallel(ctx, cp.columnarFields, scanOpts, func(workerID int, batch *collections.ProjectedColumnBatch) error {
		if preFilter == nil {
			visCount := columnarBatchVisibleRows(batch)
			if n := scanCount.Add(visCount); maxScan > 0 && n > maxScan {
				return ErrScanLimitExceeded
			}
		}
		if batch.Rows == 0 {
			return nil
		}
		if len(batch.Columns) < len(cp.columnarFields) {
			return errMultiKeyFallback
		}
		// Validate all referenced column kinds on this batch.
		for _, slot := range plan.referencedSlots {
			if !mkProjectedKindMatches(batch.Columns[slot].Kind, plan.referencedSlotMk[slot]) {
				return errMultiKeyFallback
			}
		}

		ws, err := getWorker(workerID)
		if err != nil {
			return err
		}

		// Determine surviving rows.
		var matched []int
		useMatched := false
		if hasFastFilter {
			allPredsTrue := allColumnarFastPredsAlwaysTrue(batch, fastFilter, semantics)
			if allPredsTrue {
				if batch.Visible != nil {
					matched = fillAllVisibleRowIndices(batch, ws.selRows[:0])
					ws.selRows = matched[:0]
					useMatched = true
				}
			} else {
				var ok bool
				if luts, order, cached := preFilter.consumeCachedActiveLUTs(workerID, batch); cached {
					matched = evalColumnarDictFilterMaskWithLUTs(batch, fastFilter, luts, order, ws.selRows[:0])
					useMatched = true
					ok = true
				} else if useLazyDictLike {
					matched, ok = ws.lazyLike.evalFilter(batch, fastFilter, ws.selRows[:0], semantics)
					if err := ws.lazyLike.takeBudgetErr(); err != nil {
						return err
					}
					if ok {
						useMatched = true
					}
				} else if (useZeroCopyGranules || usePreFilterGranule) && fastFilterHasDictPred(fastFilter) {
					evalBatch := enrichBatchSortedDictEmptyCodes(batch, fastFilter, &ws.sortedCols, &ws.sortedBatch)
					luts, order, allTrue, impossible, valid := ws.partLUTs.evalActiveLUTs(evalBatch, fastFilter, semantics)
					if err := ws.partLUTs.takeBudgetErr(); err != nil {
						return err
					}
					if valid {
						if allTrue {
							if evalBatch.Visible == nil {
								ok = true
							} else {
								matched = fillAllVisibleRowIndices(evalBatch, ws.selRows[:0])
								useMatched = true
								ok = true
							}
						} else if impossible {
							return nil
						} else {
							matched = evalColumnarDictFilterMaskWithLUTs(evalBatch, fastFilter, luts, order, ws.selRows[:0])
							useMatched = true
							ok = true
						}
					}
				} else {
					evalBatch := enrichBatchSortedDictEmptyCodes(batch, fastFilter, &ws.sortedCols, &ws.sortedBatch)
					matched, ok = evalColumnarDictFilterMask(evalBatch, fastFilter, ws.selRows[:0], &ws.lutScratch, semantics)
					if ok {
						useMatched = true
					}
				}
				if !ok {
					return errMultiKeyFallback
				}
				if useMatched {
					ws.selRows = matched[:0]
				}
			}
		} else if batch.Visible != nil {
			matched = fillAllVisibleRowIndices(batch, ws.selRows[:0])
			ws.selRows = matched[:0]
			useMatched = true
		}

		rowCount := batch.Rows
		if useMatched {
			rowCount = len(matched)
		}
		if rowCount == 0 {
			return nil
		}

		if len(residualConds) > 0 {
			if useMatched {
				w := 0
				for _, r := range matched {
					keep := true
					for _, rc := range residualConds {
						tri, cerr := ws.vcols.eval.evalCondTriRow(batch, rc, r, maxMem, &curMem, &peakMem)
						if cerr != nil {
							return cerr
						}
						if tri != 1 {
							keep = false
							break
						}
					}
					if keep {
						matched[w] = r
						w++
					}
				}
				matched = matched[:w]
			} else {
				dst, serr := ws.vcols.eval.ensureSelRows(batch.Rows, maxMem, &curMem, &peakMem)
				if serr != nil {
					return serr
				}
				for r := 0; r < batch.Rows; r++ {
					keep := true
					for _, rc := range residualConds {
						tri, cerr := ws.vcols.eval.evalCondTriRow(batch, rc, r, maxMem, &curMem, &peakMem)
						if cerr != nil {
							return cerr
						}
						if tri != 1 {
							keep = false
							break
						}
					}
					if keep {
						dst = append(dst, r)
					}
				}
				matched = dst
				useMatched = true
			}
			rowCount = len(matched)
			if rowCount == 0 {
				return nil
			}
		}

		// Prepare per-batch string column descriptors and non-null CASE fast-conj flags.
		cols := batch.Columns
		numPhys := len(cp.columnarFields)
		if len(plan.virtualCols) > 0 {
			var verr error
			cols, verr = ws.vcols.prepareBatch(batch, numPhys, plan.virtualCols, useMatched, matched, maxMem, &curMem, &peakMem)
			if verr != nil {
				return verr
			}
		}
		strCols := ws.strCols
		for _, slot := range plan.referencedSlots {
			if cols[slot].Kind == collections.ProjectedColumnString {
				sc := prepareMKBatchStrCol(&cols[slot])
				if dictReg != nil && plan.dictRefSlots[slot] && sc.repr == mkStrReprFlatDict && cols[slot].DictImmutable {
					if refID, regOK := ws.tryRegisterImmutableDict(slot, &cols[slot]); regOK {
						sc.dictRefID = refID
						if len(sc.dictOffsets) >= 2 && sc.dictOffsets[0] == sc.dictOffsets[1] {
							sc.emptyCode = 0
						}
					}
				}
				strCols[slot] = sc
			}
		}
		for vi := range plan.virtualCols {
			vSlot := numPhys + vi
			if cols[vSlot].Kind == collections.ProjectedColumnString {
				strCols[vSlot] = prepareMKBatchStrCol(&cols[vSlot])
			}
		}
		if useStrAggDictRef && !strAggDictRefUsed.Load() {
			for i := range plan.strAggs {
				if strCols[plan.strAggs[i].slot].dictRefID != 0 {
					strAggDictRefUsed.Store(true)
					break
				}
			}
		}
		for ki := range plan.keys {
			ks := &plan.keys[ki]
			if ks.kind != mkKeyCase {
				continue
			}
			nn := ws.caseConjNN[ki]
			for bi := range ks.branches {
				fc := ks.branches[bi].fastConj
				if fc == nil {
					nn[bi] = false
					continue
				}
				allNN := true
				for pi := range fc {
					c := &cols[fc[pi].slot]
					if c.Valid != nil || c.Missing != nil {
						allNN = false
						break
					}
					if fc[pi].isBool {
						if len(c.Bools) < batch.Rows {
							allNN = false
							break
						}
					} else if len(c.Int64s) < batch.Rows {
						allNN = false
						break
					}
				}
				nn[bi] = allNN
			}
		}

		startRow := 0
		keyBuf := ws.keyScratch[:0]

		if ws.wordMode {
			fallbackToByte := anyWordFallback.Load()
			var wordKeys []mkWordBoundKey
			if !fallbackToByte {
				var wordOK bool
				wordKeys, wordOK = bindMKWordBatchKeys(ws.wordKeys, plan, cols, strCols, ws.caseConjNN, batch.Rows)
				ws.wordKeys = wordKeys
				if !wordOK {
					fallbackToByte = true
				}
			}
			if !fallbackToByte {
				samePart := ws.wordHasPart &&
					(batch.Generation != 0 || batch.PartID != 0) &&
					ws.wordLastGen == batch.Generation &&
					ws.wordLastPartID == batch.PartID &&
					ws.wordLastPartIdx == batch.PartIdx
				if !samePart {
					if ws.wordLocal != nil && len(ws.wordLocal.counts) > 0 {
						if !ws.wordLocal.flushToWordParts(ws.wordParts, partShift, keyValKinds, dictReg.loadSnapshot(), largeSlabOK, maxMem, &curMem, &peakMem) {
							return errMultiKeyFallback
						}
					}
					ws.wordHasPart = true
					ws.wordLastGen = batch.Generation
					ws.wordLastPartID = batch.PartID
					ws.wordLastPartIdx = batch.PartIdx
					if ws.wordLocal != nil {
						ws.wordLocalDisabled = false
					}
				}

				k := len(wordKeys)
				var rec [mkWordMaxKeys]uint64
				wi := 0
				if !ws.wordLocalDisabled && ws.wordLocal != nil {
					wlt := ws.wordLocal
					for ; wi < rowCount; wi++ {
						if wi&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						r := wi
						if useMatched {
							r = matched[wi]
						}
						if !extractMKWordRow(&rec, wordKeys, r) {
							fallbackToByte = true
							break
						}
						nEnt := wlt.insert(k, &rec)
						if nEnt == mkWordLocalEarlyCheck && wlt.rowsSeen*100 < nEnt*115 {
							if !wlt.flushToWordParts(ws.wordParts, partShift, keyValKinds, dictReg.loadSnapshot(), largeSlabOK, maxMem, &curMem, &peakMem) {
								return errMultiKeyFallback
							}
							ws.wordLocalDisabled = true
							wi++
							break
						} else if nEnt >= mkWordLocalMaxEntries {
							keepLocal := wlt.rowsSeen*100 >= nEnt*115
							if !wlt.flushToWordParts(ws.wordParts, partShift, keyValKinds, dictReg.loadSnapshot(), largeSlabOK, maxMem, &curMem, &peakMem) {
								return errMultiKeyFallback
							}
							if !keepLocal {
								ws.wordLocalDisabled = true
								wi++
								break
							}
						}
					}
				}
				if !fallbackToByte && wi < rowCount {
					singleRecWords := k + 1
					for wi < rowCount {
						if err := ctx.Err(); err != nil {
							return err
						}
						bn := rowCount - wi
						if bn > mkVecBatch {
							bn = mkVecBatch
						}
						badJ := extractAndHashMKWordBlock(&ws.vecCols, &ws.vecHashes, wordKeys, useMatched, matched, wi, bn)
						if badJ >= 0 {
							// Abandon the incomplete block cleanly and resume from wi
							// in the canonical byte fallback path.
							fallbackToByte = true
							break
						}
						hBuf := ws.vecHashes[:bn]
						partCur := ws.wordPartCur
						switch k {
						case 2:
							c0, c1 := ws.vecCols[0][:bn], ws.vecCols[1][:bn]
							for j := 0; j < bn; j++ {
								h := hBuf[j]
								p := int(h >> partShift)
								d := partCur[p]
								if len(d)+3 > cap(d) {
									if !ws.ensureWordPartSingle(p, 2, largeSlabOK, maxMem, &curMem, &peakMem) {
										return errMultiKeyFallback
									}
									d = partCur[p]
								}
								off := len(d)
								d = d[:off+3]
								d[off] = h
								d[off+1] = c0[j]
								d[off+2] = c1[j]
								partCur[p] = d
							}
						case 3:
							c0, c1, c2 := ws.vecCols[0][:bn], ws.vecCols[1][:bn], ws.vecCols[2][:bn]
							for j := 0; j < bn; j++ {
								h := hBuf[j]
								p := int(h >> partShift)
								d := partCur[p]
								if len(d)+4 > cap(d) {
									if !ws.ensureWordPartSingle(p, 3, largeSlabOK, maxMem, &curMem, &peakMem) {
										return errMultiKeyFallback
									}
									d = partCur[p]
								}
								off := len(d)
								d = d[:off+4]
								d[off] = h
								d[off+1] = c0[j]
								d[off+2] = c1[j]
								d[off+3] = c2[j]
								partCur[p] = d
							}
						case 4:
							c0, c1, c2, c3 := ws.vecCols[0][:bn], ws.vecCols[1][:bn], ws.vecCols[2][:bn], ws.vecCols[3][:bn]
							for j := 0; j < bn; j++ {
								h := hBuf[j]
								p := int(h >> partShift)
								d := partCur[p]
								if len(d)+5 > cap(d) {
									if !ws.ensureWordPartSingle(p, 4, largeSlabOK, maxMem, &curMem, &peakMem) {
										return errMultiKeyFallback
									}
									d = partCur[p]
								}
								off := len(d)
								d = d[:off+5]
								d[off] = h
								d[off+1] = c0[j]
								d[off+2] = c1[j]
								d[off+3] = c2[j]
								d[off+4] = c3[j]
								partCur[p] = d
							}
						case 5:
							c0, c1, c2, c3, c4 := ws.vecCols[0][:bn], ws.vecCols[1][:bn], ws.vecCols[2][:bn], ws.vecCols[3][:bn], ws.vecCols[4][:bn]
							for j := 0; j < bn; j++ {
								h := hBuf[j]
								p := int(h >> partShift)
								d := partCur[p]
								if len(d)+6 > cap(d) {
									if !ws.ensureWordPartSingle(p, 5, largeSlabOK, maxMem, &curMem, &peakMem) {
										return errMultiKeyFallback
									}
									d = partCur[p]
								}
								off := len(d)
								d = d[:off+6]
								d[off] = h
								d[off+1] = c0[j]
								d[off+2] = c1[j]
								d[off+3] = c2[j]
								d[off+4] = c3[j]
								d[off+5] = c4[j]
								partCur[p] = d
							}
						default:
							for j := 0; j < bn; j++ {
								h := hBuf[j]
								p := int(h >> partShift)
								d := partCur[p]
								if len(d)+singleRecWords > cap(d) {
									if !ws.ensureWordPartSingle(p, k, largeSlabOK, maxMem, &curMem, &peakMem) {
										return errMultiKeyFallback
									}
									d = partCur[p]
								}
								off := len(d)
								d = d[:off+singleRecWords]
								d[off] = h
								for ki := 0; ki < k; ki++ {
									d[off+1+ki] = ws.vecCols[ki][j]
								}
								partCur[p] = d
							}
						}
						wi += bn
					}
				}
				if !fallbackToByte {
					return nil
				}
				startRow = wi
			}

			// Seamless fallback from fixed-word mode to canonical byte mode.
			anyWordFallback.Store(true)
			ws.wordMode = false
			if ws.wordLocal != nil {
				var ok bool
				keyBuf, ok = ws.wordLocal.flushToByteParts(ws.parts, partShift, plan, keyValKinds, dictReg.loadSnapshot(), keyBuf, largeSlabOK, maxMem, &curMem, &peakMem)
				if !ok {
					return errMultiKeyFallback
				}
				if ws.wordLocal.accounted > 0 {
					curMem.Add(-ws.wordLocal.accounted)
					ws.wordLocal.accounted = 0
				}
				releaseMKWordLocalTable(ws.wordLocal)
				ws.wordLocal = nil
			}
			ws.syncWordPartCurAll(len(plan.keys))
			var drainOK bool
			keyBuf, drainOK = drainMKWordPartsToByteParts(ws.wordParts, ws.parts, plan, keyBuf, largeSlabOK, maxMem, &curMem, &peakMem)
			if !drainOK {
				return errMultiKeyFallback
			}
			if ws.local == nil && !ws.localDisabled {
				lt := acquireMKLocalTable(plan.aggStride, plan.numStrAggs, localPoolBudget)
				ltBytes := lt.approxBytes()
				if maxMem == 0 || mkTryReserveMem(&curMem, &peakMem, ltBytes, maxMem) {
					lt.accounted = ltBytes
					ws.local = lt
				} else {
					releaseMKLocalTable(lt)
					ws.localDisabled = true
				}
			}
		}

		ws.boundKeys = bindMKBatchKeys(ws.boundKeys, plan, cols, strCols, ws.caseConjNN, batch.Rows, useDictRef)
		boundKeys := ws.boundKeys

		// Compute bounded encoded key size if every bound key in this batch is
		// fixed-width int64, dict-ref string, or CASE(dict-ref / short const).
		fastFixedBound := plan.nullBytes
		if useDictRef {
			fastFixedBound += plan.dictRefBytes
		}
		for ki := range boundKeys {
			bk := &boundKeys[ki]
			switch bk.kind {
			case mkBoundInt64NN, mkBoundFlatDictStrNNHashDictRef, mkBoundFlatDictStrNNDictRef:
				fastFixedBound += 8
			case mkBoundCaseEqFlatDictOrConstNN:
				if bk.refIDHi == 0 || len(bk.constBytes) >= 0x80 {
					fastFixedBound = 0
				} else if 1+len(bk.constBytes) > 8 {
					fastFixedBound += 1 + len(bk.constBytes)
				} else {
					fastFixedBound += 8
				}
			default:
				fastFixedBound = 0
			}
			if fastFixedBound == 0 {
				break
			}
		}

		if fastFixedBound > cap(keyBuf) {
			fastFixedBound = 0
		}

		i := startRow
		if !ws.localDisabled && ws.local != nil {
			lt := ws.local
			for ; i < rowCount; i++ {
				if i&1023 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				r := i
				if useMatched {
					r = matched[i]
				}
				var h uint64
				keyBuf, h = encodeAndHashMKRowKeyBound(keyBuf, boundKeys, plan, cols, strCols, ws.caseConjNN, r, useDictRef, fastFixedBound)

				prevArenaCap := cap(lt.keyArena)
				prevStrArenaCap := cap(lt.strArena)
				keyDictReg := dictReg
				if !useDictRef {
					keyDictReg = nil
				}
				gi, isNew := lt.findOrInsert(h, keyBuf, plan, keyDictReg)
				lt.rowsSeen++
				if countStarOnly {
					if isNew {
						lt.aggWords[gi] = 1
					} else {
						lt.aggWords[gi]++
					}
				} else {
					if aggStride > 0 {
						base := gi * aggStride
						mkAccumulateRowAggs(lt.aggWords[base:base+aggStride], plan, cols, strCols, semantics, r, isNew)
					}
					if numStrAggs > 0 {
						sBase := gi * numStrAggs
						mkAccumulateRowStrAggs(lt.strAggs[sBase:sBase+numStrAggs], &lt.strArena, plan.strAggs, strCols, useStrAggDictRef, dictReg, r)
					}
				}
				if maxMem > 0 && (cap(lt.keyArena) != prevArenaCap || cap(lt.strArena) != prevStrArenaCap) {
					if !lt.syncMem(maxMem, &curMem, &peakMem) {
						return errMultiKeyFallback
					}
				}
				nEnt := len(lt.hashes)
				if nEnt == mkLocalEarlyCheck && lt.rowsSeen*100 < nEnt*115 {
					// Near-unique stream (< ~13% hit rate): flush & disable local pre-agg.
					if !lt.flushToParts(ws.parts, partShift, countStarOnly, largeSlabOK, maxMem, &curMem, &peakMem) {
						return errMultiKeyFallback
					}
					if lt.accounted > 0 {
						curMem.Add(-lt.accounted)
						lt.accounted = 0
					}
					releaseMKLocalTable(lt)
					ws.local = nil
					ws.localDisabled = true
					i++
					break
				} else if nEnt >= mkLocalMaxEntries || len(lt.keyArena)+len(lt.strArena) >= 512<<10 {
					keepLocal := lt.rowsSeen*100 >= nEnt*115
					if !lt.flushToParts(ws.parts, partShift, countStarOnly, largeSlabOK, maxMem, &curMem, &peakMem) {
						return errMultiKeyFallback
					}
					if !keepLocal {
						if lt.accounted > 0 {
							curMem.Add(-lt.accounted)
							lt.accounted = 0
						}
						releaseMKLocalTable(lt)
						ws.local = nil
						ws.localDisabled = true
						i++
						break
					}
				}
			}
		}

		// Direct 64-way scatter for remaining rows when local pre-agg is disabled.
		if i < rowCount {
			if countStarOnly {
				if fastFixedBound > 0 && fastFixedBound < 0x80 {
					hdr := plan.nullBytes
					if useDictRef {
						hdr += plan.dictRefBytes
					}
					fixedBuf := keyBuf[:fastFixedBound]
					for ; i < rowCount; i++ {
						if i&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						r := i
						if useMatched {
							r = matched[i]
						}
						kl, h := encodeAndHashMKRowKeyFixed(fixedBuf, boundKeys, hdr, r)
						pb := &ws.parts[h>>partShift]
						if cur := pb.cur; cur != nil && len(cur.data)+10+kl <= cap(cur.data) {
							off := len(cur.data)
							b := cur.data[:off+10+kl]
							binary.LittleEndian.PutUint64(b[off:off+8], h)
							b[off+8] = byte(kl)
							copy(b[off+9:off+9+kl], fixedBuf[:kl])
							b[off+9+kl] = 1
							cur.data = b
							pb.count++
						} else if !pb.appendCountStarRec(h, fixedBuf[:kl], 1, largeSlabOK, maxMem, &curMem, &peakMem) {
							return errMultiKeyFallback
						}
					}
				} else {
					for ; i < rowCount; i++ {
						if i&1023 == 0 {
							if err := ctx.Err(); err != nil {
								return err
							}
						}
						r := i
						if useMatched {
							r = matched[i]
						}
						var h uint64
						keyBuf, h = encodeAndHashMKRowKeyBound(keyBuf, boundKeys, plan, cols, strCols, ws.caseConjNN, r, useDictRef, fastFixedBound)
						pb := &ws.parts[h>>partShift]
						kl := len(keyBuf)
						if cur := pb.cur; cur != nil && kl < 0x80 && len(cur.data)+10+kl <= cap(cur.data) {
							off := len(cur.data)
							b := cur.data[:off+10+kl]
							binary.LittleEndian.PutUint64(b[off:off+8], h)
							b[off+8] = byte(kl)
							copy(b[off+9:off+9+kl], keyBuf)
							b[off+9+kl] = 1
							cur.data = b
							pb.count++
						} else if !pb.appendCountStarRec(h, keyBuf, 1, largeSlabOK, maxMem, &curMem, &peakMem) {
							return errMultiKeyFallback
						}
					}
				}
			} else if numStrAggs > 0 {
				for ; i < rowCount; i++ {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					r := i
					if useMatched {
						r = matched[i]
					}
					var h uint64
					keyBuf, h = encodeAndHashMKRowKeyBound(keyBuf, boundKeys, plan, cols, strCols, ws.caseConjNN, r, useDictRef, fastFixedBound)
					if aggStride > 0 {
						mkExtractRowAggWords(ws.aggScratch, plan, cols, strCols, semantics, r)
					}
					if !ws.parts[h>>partShift].appendGeneralStrRowRec(h, keyBuf, ws.aggScratch, plan.strAggs, strCols, useStrAggDictRef, r, largeSlabOK, maxMem, &curMem, &peakMem) {
						return errMultiKeyFallback
					}
				}
			} else {
				for ; i < rowCount; i++ {
					if i&1023 == 0 {
						if err := ctx.Err(); err != nil {
							return err
						}
					}
					r := i
					if useMatched {
						r = matched[i]
					}
					var h uint64
					keyBuf, h = encodeAndHashMKRowKeyBound(keyBuf, boundKeys, plan, cols, strCols, ws.caseConjNN, r, useDictRef, fastFixedBound)
					if aggStride > 0 {
						mkExtractRowAggWords(ws.aggScratch, plan, cols, strCols, semantics, r)
					}
					if !ws.parts[h>>partShift].appendGeneralRec(h, keyBuf, ws.aggScratch, largeSlabOK, maxMem, &curMem, &peakMem) {
						return errMultiKeyFallback
					}
				}
			}
		}
		ws.keyScratch = keyBuf[:0]
		return nil
	})
	if err != nil {
		if errors.Is(err, errMultiKeyFallback) {
			return nil, false, nil
		}
		return nil, true, err
	}

	var dictRefs []mkDictRef
	if dictReg != nil {
		dictRefs = dictReg.snapshot()
		if len(dictRefs) > 1 {
			mkDictRefLastPassRefs.Store(int64(len(dictRefs) - 1))
		} else {
			mkDictRefLastPassRefs.Store(0)
		}
		mkDictRefLastPassPinnedBytes.Store(dictReg.pinnedBytes())
	} else if plan.hasStrColKey {
		mkDictRefLastPassRefs.Store(0)
		mkDictRefLastPassPinnedBytes.Store(0)
	}

	// Release scan-only LUT caches before flushing worker partitions so
	// flush slab reservations have full headroom under MaxMemoryBytes.
	preFilter.release()
	for _, ws := range workerState {
		if ws != nil {
			ws.partLUTs.release()
			ws.lazyLike.release()
			ws.vcols.release(&curMem)
		}
	}

	wordModePhase2 := planWordCapable && !anyWordFallback.Load()

	// Flush all remaining worker-local pre-agg tables into their partition
	// buffers and seal open chunks in parallel across active Phase-1 workers.
	var partCountsStack [mkDefaultParts]int64
	partCounts := partCountsStack[:]
	if numParts > mkDefaultParts {
		partCounts = make([]int64, numParts)
	} else {
		partCounts = partCounts[:numParts]
	}
	activeWorkers := make([]*mkPhase1Worker, 0, len(workerState))
	for _, ws := range workerState {
		if ws != nil {
			activeWorkers = append(activeWorkers, ws)
		}
	}
	var flushFallback atomic.Bool
	flushWorker := func(ws *mkPhase1Worker) {
		if flushFallback.Load() {
			return
		}
		if wordModePhase2 {
			if ws.wordLocal != nil {
				if !ws.wordLocal.flushToWordParts(ws.wordParts, partShift, keyValKinds, dictRefs, largeSlabOK, maxMem, &curMem, &peakMem) {
					flushFallback.Store(true)
					return
				}
				if ws.wordLocal.accounted > 0 {
					curMem.Add(-ws.wordLocal.accounted)
					ws.wordLocal.accounted = 0
				}
				releaseMKWordLocalTable(ws.wordLocal)
				ws.wordLocal = nil
			}
			ws.syncWordPartCurAll(len(plan.keys))
			for p := 0; p < numParts; p++ {
				ws.wordParts[p].sealCur()
			}
			return
		}
		var drainBuf []byte
		if ws.wordLocal != nil {
			var ok bool
			drainBuf, ok = ws.wordLocal.flushToByteParts(ws.parts, partShift, plan, keyValKinds, dictRefs, drainBuf, largeSlabOK, maxMem, &curMem, &peakMem)
			if !ok {
				flushFallback.Store(true)
				return
			}
			if ws.wordLocal.accounted > 0 {
				curMem.Add(-ws.wordLocal.accounted)
				ws.wordLocal.accounted = 0
			}
			releaseMKWordLocalTable(ws.wordLocal)
			ws.wordLocal = nil
		}
		if planWordCapable {
			ws.syncWordPartCurAll(len(plan.keys))
			var ok bool
			drainBuf, ok = drainMKWordPartsToByteParts(ws.wordParts, ws.parts, plan, drainBuf, largeSlabOK, maxMem, &curMem, &peakMem)
			if !ok {
				flushFallback.Store(true)
				return
			}
		}
		if ws.local != nil {
			if !ws.local.flushToParts(ws.parts, partShift, countStarOnly, largeSlabOK, maxMem, &curMem, &peakMem) {
				flushFallback.Store(true)
				return
			}
			if ws.local.accounted > 0 {
				curMem.Add(-ws.local.accounted)
				ws.local.accounted = 0
			}
			releaseMKLocalTable(ws.local)
			ws.local = nil
		}
		for p := 0; p < numParts; p++ {
			ws.parts[p].sealCur()
		}
	}
	// Parallelize post-Phase-1 flush when memory is unbounded or headroom
	// conservatively covers worst-case concurrent destination-slab allocations
	// (including local-table payloads, word-to-byte drains, and per-partition
	// first-slab or rollover allocations under largeSlabOK) before source local
	// tables are released; under tighter finite budgets, flush serially so each
	// worker releases its local table before the next worker allocates slabs.
	flushObs := mkFlushObserver.Load()
	canParallelFlush, hadPendingLocal, serialByBudgetGuard, _ := decideMultiKeyParallelFlush(
		activeWorkers,
		numParts,
		wordModePhase2,
		planWordCapable,
		largeSlabOK,
		maxMem,
		curMem.Load(),
	)
	if flushObs != nil {
		flushObs.activeWorkers.Store(int64(len(activeWorkers)))
		flushObs.hadPendingLocal.Store(hadPendingLocal)
		flushObs.serialByBudgetGuard.Store(serialByBudgetGuard)
	}
	if !canParallelFlush {
		for _, ws := range activeWorkers {
			flushWorker(ws)
			if flushFallback.Load() {
				break
			}
		}
	} else {
		var flushWG sync.WaitGroup
		flushWG.Add(len(activeWorkers) - 1)
		for i := 1; i < len(activeWorkers); i++ {
			ws := activeWorkers[i]
			go func() {
				defer flushWG.Done()
				flushWorker(ws)
			}()
		}
		flushWorker(activeWorkers[0])
		flushWG.Wait()
	}
	if flushFallback.Load() {
		return nil, false, nil
	}
	if wordModePhase2 {
		for _, ws := range activeWorkers {
			for p := 0; p < numParts; p++ {
				partCounts[p] += ws.wordParts[p].count
			}
		}
	} else {
		for _, ws := range activeWorkers {
			for p := 0; p < numParts; p++ {
				partCounts[p] += ws.parts[p].count
			}
		}
	}

	// Collect non-empty partitions sorted largest-first for balanced Phase-2 work stealing.
	var nonEmptyStack [mkDefaultParts]int
	nonEmptyParts := nonEmptyStack[:]
	if numParts > mkDefaultParts {
		nonEmptyParts = make([]int, numParts)
	} else {
		nonEmptyParts = nonEmptyParts[:numParts]
	}
	nonEmptyCount := 0
	for p := 0; p < numParts; p++ {
		if partCounts[p] > 0 {
			nonEmptyParts[nonEmptyCount] = p
			nonEmptyCount++
		}
	}

	if nonEmptyCount == 0 {
		// Release pinned dictionary references immediately now that all surviving
		// tuples have been cloned as owned values.
		dictRefs = nil
		if dictReg != nil {
			dictReg.release()
		}

		multiKeyFastExecHits.Add(1)
		mkFastLastNumParts.Store(int64(numParts))
		if wordModePhase2 {
			mkWordFastExecHits.Add(1)
		}
		stats.RowsExamined = scanCount.Load()
		stats.PrimaryDocsRead = 0
		stats.FullDocsMaterialized = 0
		recordColumnarScanStats(stats, scanStats)
		notifyColumnarPreFilterStatsHook(scanStats)
		stats.GroupsCreated = 0
		stats.MemoryBytesUsed = peakMem.Load()
		return nil, true, nil
	}

	sort.Slice(nonEmptyParts[:nonEmptyCount], func(i, j int) bool {
		return partCounts[nonEmptyParts[i]] > partCounts[nonEmptyParts[j]]
	})

	phase2Workers := workers
	if phase2Workers > nonEmptyCount {
		phase2Workers = nonEmptyCount
	}
	if phase2Workers < 1 {
		phase2Workers = 1
	}

	// Check if bounded Top-K harvesting applies.
	useSink := cp.canStreamGroupRowsNoDistinct()
	var (
		sinkMu   sync.Mutex
		sinkRows atomic.Int64
		sinkErr  error
	)
	emitToSink := func(tup []Value, rowArena *ByteArena) error {
		var vals []Value
		if len(cp.postProject) > 0 {
			vals = make([]Value, len(cp.postProject))
			for pi, pp := range cp.postProject {
				v, err := pp.expr.Eval(tup, RowMeta{}, rowArena, cp.opts.NullSemantics)
				rowArena.Reset()
				if err != nil {
					return err
				}
				vals[pi] = CloneValueOwned(v)
			}
		} else {
			vals = tup
		}
		sinkMu.Lock()
		if sinkErr != nil {
			err := sinkErr
			sinkMu.Unlock()
			return err
		}
		sinkRows.Add(1)
		err := cp.opts.GroupRowSink(Row{Columns: cp.outputCols, Values: vals})
		if err != nil {
			sinkErr = err
		}
		sinkMu.Unlock()
		return err
	}
	useTopK := false
	keep := 0
	if !useSink && len(cp.orderBy) > 0 && cp.plan.Limit > 0 && !cp.plan.Distinct {
		off := cp.plan.Offset
		if off < 0 {
			off = 0
		}
		if off <= math.MaxInt-cp.plan.Limit {
			k := off + cp.plan.Limit
			if k > 0 && k <= mkTopKMaxKeep {
				useTopK = true
				keep = k
			}
		}
	}

	// Detect fast primary integer ORDER BY slot for O(1) Top-K rejection.
	// Guard on infallible secondary ORDER BY expressions so O(1) pruning never
	// skips a fallible secondary expression (e.g. division/modulo by zero).
	fastTopKSlot := -1
	fastTopKDesc := false
	if useTopK && len(cp.orderBy) > 0 && cp.orderBy[0].expr != nil &&
		cp.orderBy[0].expr.kind == ExprFieldRef && len(cp.orderBy[0].expr.subPath) == 0 {
		allOrderInfallible := true
		for oi := 1; oi < len(cp.orderBy); oi++ {
			if !isInfallibleRadixExpr(cp.orderBy[oi].expr) {
				allOrderInfallible = false
				break
			}
		}
		if allOrderInfallible {
			s := cp.orderBy[0].expr.slotIdx
			if s >= 0 && s < len(plan.keys)+len(plan.aggs) {
				fastTopKSlot = s
				fastTopKDesc = cp.orderBy[0].desc
			}
		}
	}

	var p2PoolBudget int64
	if maxMem > 0 {
		p2PoolBudget = maxMem / int64(phase2Workers*2)
		if p2PoolBudget < 1 {
			p2PoolBudget = 1
		}
	}

	var (
		nextPartIdx   atomic.Int64
		totalGroups   atomic.Int64
		cancelPhase2  atomic.Bool
		phase2ErrOnce sync.Once
		phase2Err     error
		workerResults = make([][][]Value, phase2Workers)
	)
	setPhase2Err := func(e error) {
		if e != nil {
			phase2ErrOnce.Do(func() {
				phase2Err = e
				cancelPhase2.Store(true)
			})
		}
	}

	numKeys := len(plan.keys)
	numAggs := len(plan.aggs)
	exactIntSumString := cp.opts.ExactIntSumString

	fastTopKCountWordOff := -1
	if fastTopKSlot >= numKeys && fastTopKSlot < numKeys+numAggs {
		a := &plan.aggs[fastTopKSlot-numKeys]
		if a.kind == mkAggCountStar || a.kind == mkAggCountCol {
			fastTopKCountWordOff = a.wordOff
		}
	}
	singleOrderKey := len(cp.orderBy) == 1
	var orderKeySlotsStack [8]int
	var orderKeySlots []int
	if useTopK && len(cp.orderBy) > 0 {
		if len(cp.orderBy) <= len(orderKeySlotsStack) {
			orderKeySlots = orderKeySlotsStack[:len(cp.orderBy)]
		} else {
			orderKeySlots = make([]int, len(cp.orderBy))
		}
		for oi, ob := range cp.orderBy {
			if ob.expr != nil && ob.expr.kind == ExprFieldRef && len(ob.expr.subPath) == 0 &&
				ob.expr.slotIdx >= 0 && ob.expr.slotIdx < numKeys+numAggs {
				orderKeySlots[oi] = ob.expr.slotIdx
			} else {
				orderKeySlots[oi] = -1
			}
		}
	}
	wordTopKFast := wordModePhase2 && fastTopKCountWordOff == 0 && cp.havingExpr == nil && useTopK && singleOrderKey
	var workerWordTopK [][]mkWordTopKEntry
	if wordTopKFast {
		workerWordTopK = make([][]mkWordTopKEntry, phase2Workers)
	}
	var globalTopKCutoff atomic.Int64
	if fastTopKDesc {
		globalTopKCutoff.Store(-1)
	} else {
		globalTopKCutoff.Store(math.MaxInt64)
	}

	runPhase2Worker := func(pw int) {
		var (
			tbl              *mkPhase2Table
			wtbl             *mkWordPhase2Table
			tupStack         [16]Value
			tupScratch       []Value
			recAggsStack     [16]uint64
			recAggs          []uint64
			recStrsStack     [8][]byte
			recStrs          [][]byte
			recStrRefsStack  [8]uint64
			recStrRefs       []uint64
			recStrValidStack [8]bool
			recStrValid      []bool
			keyScratchStack  [8]Value
			keyScratch       []Value
			rowArena         ByteArena
			heapStack        [32]mkTopKItem
			heapItems        []mkTopKItem
			wordTopK         []mkWordTopKEntry
			wordTopKAcct     int64
			countTopKStack   [32]mkTopKCountItem
			countTopKScratch []mkTopKCountItem
			outTuples        [][]Value
			seqCounter       int
		)
		if numKeys+numAggs <= len(tupStack) {
			tupScratch = tupStack[:numKeys+numAggs]
		} else {
			tupScratch = make([]Value, numKeys+numAggs)
		}
		if !countStarOnly && aggStride > 0 {
			if aggStride <= len(recAggsStack) {
				recAggs = recAggsStack[:aggStride]
			} else {
				recAggs = make([]uint64, aggStride)
			}
		}
		if numStrAggs > 0 {
			if numStrAggs <= len(recStrsStack) {
				recStrs = recStrsStack[:numStrAggs]
				recStrRefs = recStrRefsStack[:numStrAggs]
				recStrValid = recStrValidStack[:numStrAggs]
			} else {
				recStrs = make([][]byte, numStrAggs)
				recStrRefs = make([]uint64, numStrAggs)
				recStrValid = make([]bool, numStrAggs)
			}
		}
		if wordTopKFast {
			initCap := min(keep, 1024)
			if maxMem > 0 {
				need := int64(keep) * int64(unsafe.Sizeof(mkWordTopKEntry{}))
				if !mkTryReserveMem(&curMem, &peakMem, need, maxMem) {
					setPhase2Err(errMultiKeyFallback)
					return
				}
				wordTopKAcct = need
			}
			wordTopK = make([]mkWordTopKEntry, 0, initCap)
			if keep <= len(countTopKStack) {
				countTopKScratch = countTopKStack[:0]
			}
		} else if useTopK {
			if len(cp.orderBy) <= len(keyScratchStack) {
				keyScratch = keyScratchStack[:len(cp.orderBy)]
			} else {
				keyScratch = make([]Value, len(cp.orderBy))
			}
			if keep <= len(heapStack) {
				heapItems = heapStack[:0]
				countTopKScratch = countTopKStack[:0]
			} else {
				heapItems = make([]mkTopKItem, 0, min(keep, 1024))
			}
		}
		defer func() {
			rowArena.Release()
			if wordTopKAcct > 0 {
				curMem.Add(-wordTopKAcct)
				wordTopKAcct = 0
			}
			if tbl != nil {
				if tbl.accounted > 0 {
					curMem.Add(-tbl.accounted)
					tbl.accounted = 0
				}
				releaseMKPhase2Table(tbl)
			}
			if wtbl != nil {
				if wtbl.accounted > 0 {
					curMem.Add(-wtbl.accounted)
					wtbl.accounted = 0
				}
				releaseMKWordPhase2Table(wtbl)
			}
		}()

		siftUpWord := func(i int) {
			for i > 0 {
				p := (i - 1) / 2
				if fastTopKDesc {
					if wordTopK[i].cnt >= wordTopK[p].cnt {
						break
					}
				} else if wordTopK[i].cnt <= wordTopK[p].cnt {
					break
				}
				wordTopK[i], wordTopK[p] = wordTopK[p], wordTopK[i]
				i = p
			}
		}
		siftDownWord := func(i int) {
			hn := len(wordTopK)
			for {
				l := 2*i + 1
				if l >= hn {
					break
				}
				best := l
				if r := l + 1; r < hn {
					if fastTopKDesc {
						if wordTopK[r].cnt < wordTopK[l].cnt {
							best = r
						}
					} else if wordTopK[r].cnt > wordTopK[l].cnt {
						best = r
					}
				}
				if fastTopKDesc {
					if wordTopK[best].cnt >= wordTopK[i].cnt {
						break
					}
				} else if wordTopK[best].cnt <= wordTopK[i].cnt {
					break
				}
				wordTopK[i], wordTopK[best] = wordTopK[best], wordTopK[i]
				i = best
			}
		}

		worse := func(i, j int) bool {
			return cp.compareTopKGroup(heapItems[i].keys, heapItems[i].seq, heapItems[j].keys, heapItems[j].seq) > 0
		}
		siftUp := func(i int) {
			for i > 0 {
				p := (i - 1) / 2
				if !worse(i, p) {
					break
				}
				heapItems[i], heapItems[p] = heapItems[p], heapItems[i]
				i = p
			}
		}
		siftDown := func(i int) {
			hn := len(heapItems)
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
				heapItems[i], heapItems[best] = heapItems[best], heapItems[i]
				i = best
			}
		}

		harvestDecodedTuple := func() bool {
			if cp.havingExpr != nil {
				ok, err := cp.havingExpr.EvalBool(tupScratch, RowMeta{}, &rowArena, semantics)
				if err != nil {
					setPhase2Err(err)
					return false
				}
				rowArena.Reset()
				if !ok {
					return true
				}
			}

			if useTopK {
				if len(heapItems) == keep && fastTopKSlot >= 0 &&
					tupScratch[fastTopKSlot].Kind == KindInt64 && heapItems[0].keys[0].Kind == KindInt64 {
					v := tupScratch[fastTopKSlot].I64
					worst := heapItems[0].keys[0].I64
					if fastTopKDesc {
						if singleOrderKey {
							if v <= worst {
								return true
							}
						} else if v < worst {
							return true
						}
					} else {
						if singleOrderKey {
							if v >= worst {
								return true
							}
						} else if v > worst {
							return true
						}
					}
				}

				for oi, ob := range cp.orderBy {
					if slot := orderKeySlots[oi]; slot >= 0 {
						keyScratch[oi] = tupScratch[slot]
						continue
					}
					v, err := ob.expr.Eval(tupScratch, RowMeta{}, &rowArena, semantics)
					if err != nil {
						setPhase2Err(err)
						return false
					}
					keyScratch[oi] = v
				}
				seqCounter++
				if len(heapItems) < keep {
					nTup := len(tupScratch)
					nKeys := len(keyScratch)
					backing := make([]Value, nTup+nKeys)
					ownedTup := backing[:nTup:nTup]
					ownedKeys := backing[nTup:]
					for j := range tupScratch {
						ownedTup[j] = CloneValueOwned(tupScratch[j])
					}
					entryBytes := int64(nTup+nKeys) * valueElemSize
					for j := range ownedTup {
						entryBytes += ValueApproxBytes(ownedTup[j])
					}
					for oi := range keyScratch {
						if slot := orderKeySlots[oi]; slot >= 0 {
							ownedKeys[oi] = ownedTup[slot]
						} else {
							ownedKeys[oi] = CloneValueOwned(keyScratch[oi])
							entryBytes += ValueApproxBytes(ownedKeys[oi])
						}
					}
					rowArena.Reset()
					if !mkTryReserveMem(&curMem, &peakMem, entryBytes, maxMem) {
						setPhase2Err(errMultiKeyFallback)
						return false
					}
					heapItems = append(heapItems, mkTopKItem{
						seq:   seqCounter,
						keys:  ownedKeys,
						tuple: ownedTup,
					})
					siftUp(len(heapItems) - 1)
				} else if cp.compareTopKGroup(keyScratch, seqCounter, heapItems[0].keys, heapItems[0].seq) < 0 {
					oldBytes := int64(len(heapItems[0].tuple)+len(heapItems[0].keys)) * valueElemSize
					for j := range heapItems[0].tuple {
						oldBytes += ValueApproxBytes(heapItems[0].tuple[j])
					}
					for oi := range heapItems[0].keys {
						if orderKeySlots[oi] < 0 {
							oldBytes += ValueApproxBytes(heapItems[0].keys[oi])
						}
					}
					mkCloneTupleOwnedInto(heapItems[0].tuple, tupScratch)
					newBytes := int64(len(heapItems[0].tuple)+len(heapItems[0].keys)) * valueElemSize
					for j := range heapItems[0].tuple {
						newBytes += ValueApproxBytes(heapItems[0].tuple[j])
					}
					for oi := range keyScratch {
						if slot := orderKeySlots[oi]; slot >= 0 {
							heapItems[0].keys[oi] = heapItems[0].tuple[slot]
						} else {
							mkCloneTupleOwnedInto(heapItems[0].keys[oi:oi+1], keyScratch[oi:oi+1])
							newBytes += ValueApproxBytes(heapItems[0].keys[oi])
						}
					}
					rowArena.Reset()
					if delta := newBytes - oldBytes; delta > 0 {
						if !mkTryReserveMem(&curMem, &peakMem, delta, maxMem) {
							setPhase2Err(errMultiKeyFallback)
							return false
						}
					} else if delta < 0 {
						curMem.Add(delta)
					}
					heapItems[0].seq = seqCounter
					siftDown(0)
				} else {
					rowArena.Reset()
				}
				return true
			}

			ownedTup := mkCloneTupleOwned(tupScratch)
			if useSink {
				if err := emitToSink(ownedTup, &rowArena); err != nil {
					setPhase2Err(err)
					return false
				}
				return true
			}
			if maxMem > 0 {
				entryBytes := mkTupleOwnedApproxBytes(ownedTup)
				if !mkTryReserveMem(&curMem, &peakMem, entryBytes, maxMem) {
					setPhase2Err(errMultiKeyFallback)
					return false
				}
			}
			outTuples = append(outTuples, ownedTup)
			return true
		}

		currentCountCutoff := func() (hasCutoff, strictEq bool, cutoff int64) {
			if gc := globalTopKCutoff.Load(); (fastTopKDesc && gc >= 0) || (!fastTopKDesc && gc < math.MaxInt64) {
				hasCutoff = true
				cutoff = gc
			}
			if wordTopKFast {
				if len(wordTopK) == keep {
					w := wordTopK[0].cnt
					if !hasCutoff || (fastTopKDesc && w >= cutoff) || (!fastTopKDesc && w <= cutoff) {
						hasCutoff = true
						cutoff = w
						strictEq = true
					}
				}
				return hasCutoff, strictEq, cutoff
			}
			if len(heapItems) == keep && heapItems[0].keys[0].Kind == KindInt64 {
				w := heapItems[0].keys[0].I64
				if !hasCutoff || (fastTopKDesc && w >= cutoff) || (!fastTopKDesc && w <= cutoff) {
					hasCutoff = true
					cutoff = w
					strictEq = singleOrderKey
				}
			}
			return hasCutoff, strictEq, cutoff
		}

		for {
			if cancelPhase2.Load() {
				return
			}
			idx := int(nextPartIdx.Add(1) - 1)
			if idx >= nonEmptyCount {
				break
			}
			if err := ctx.Err(); err != nil {
				setPhase2Err(err)
				return
			}
			p := nonEmptyParts[idx]

			if wordModePhase2 {
				if wtbl == nil {
					wtbl = acquireMKWordPhase2Table(numKeys, p2PoolBudget)
					initBytes := wtbl.approxBytes()
					if !mkTryReserveMem(&curMem, &peakMem, initBytes, maxMem) {
						releaseMKWordPhase2Table(wtbl)
						wtbl = newMKWordPhase2Table(64, numKeys)
						initBytes = wtbl.approxBytes()
						if !mkTryReserveMem(&curMem, &peakMem, initBytes, maxMem) {
							wtbl = nil
							setPhase2Err(errMultiKeyFallback)
							return
						}
					}
					wtbl.accounted = initBytes
				}

				wantBuckets := mkNextPow2Buckets(max(partCounts[p]/2, 64))
				if wantBuckets > 65536 {
					wantBuckets = 65536
				}
				wantGroups := int(min(partCounts[p], int64((wantBuckets*7)/10)))
				wtbl.preSizeEmpty(wantBuckets, wantGroups, maxMem, &curMem, &peakMem)

				for w := 0; w < phase1Workers; w++ {
					ws := workerState[w]
					if ws == nil || ws.wordParts[p].count == 0 {
						continue
					}
					wpb := &ws.wordParts[p]
					for ci := range wpb.chunks {
						if err := wtbl.consumeChunk(wpb.chunks[ci].data, numKeys, keyIsStr, dictRefs, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					}
					for ci := range wpb.singleChunks {
						if err := wtbl.consumeSingleChunk(wpb.singleChunks[ci].data, numKeys, keyIsStr, dictRefs, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					}
					wpb.release(&curMem)
				}

				nGroups := len(wtbl.hashes)
				totalGroups.Add(int64(nGroups))

				if wordTopKFast {
					hasCut, strictEq, cut := currentCountCutoff()
					selected, _, _ := mkSelectTopKCountIndices(
						wtbl.counts, nGroups, 1, 0, keep,
						fastTopKDesc, true, hasCut, strictEq, cut, countTopKScratch,
					)
					countTopKScratch = selected[:0]
					keys := wtbl.keys
					for si := range selected {
						cnt := selected[si].cnt
						gi := int(selected[si].gi)
						if len(wordTopK) < keep {
							var e mkWordTopKEntry
							e.cnt = cnt
							copy(e.words[:numKeys], keys[gi*numKeys:(gi+1)*numKeys])
							wordTopK = append(wordTopK, e)
							siftUpWord(len(wordTopK) - 1)
						} else if (fastTopKDesc && cnt > wordTopK[0].cnt) || (!fastTopKDesc && cnt < wordTopK[0].cnt) {
							wordTopK[0].cnt = cnt
							copy(wordTopK[0].words[:numKeys], keys[gi*numKeys:(gi+1)*numKeys])
							siftDownWord(0)
						}
					}
					if len(wordTopK) == keep {
						publishMKGlobalTopKCutoff(&globalTopKCutoff, wordTopK[0].cnt, fastTopKDesc)
					}
					continue
				}

				if fastTopKCountWordOff == 0 && cp.havingExpr == nil && useTopK {
					hasCut, strictEq, cut := currentCountCutoff()
					selected, outHasCut, outCut := mkSelectTopKCountIndices(
						wtbl.counts, nGroups, 1, 0, keep,
						fastTopKDesc, singleOrderKey, hasCut, strictEq, cut, countTopKScratch,
					)
					if singleOrderKey {
						countTopKScratch = selected[:0]
						for si := range selected {
							if si&1023 == 0 {
								if err := ctx.Err(); err != nil {
									setPhase2Err(err)
									return
								}
								if cancelPhase2.Load() {
									return
								}
							}
							gi := int(selected[si].gi)
							decodeMKWordKeyBorrowed(wtbl.keys[gi*numKeys:(gi+1)*numKeys], plan, dictRefs, tupScratch[:numKeys])
							tupScratch[numKeys] = Int64Value(int64(wtbl.counts[gi]))
							if !harvestDecodedTuple() {
								return
							}
						}
					} else {
						for gi := 0; gi < nGroups; gi++ {
							if gi&1023 == 0 {
								if err := ctx.Err(); err != nil {
									setPhase2Err(err)
									return
								}
								if cancelPhase2.Load() {
									return
								}
							}
							cnt := int64(wtbl.counts[gi])
							if outHasCut {
								if fastTopKDesc {
									if cnt < outCut {
										continue
									}
								} else if cnt > outCut {
									continue
								}
							}
							decodeMKWordKeyBorrowed(wtbl.keys[gi*numKeys:(gi+1)*numKeys], plan, dictRefs, tupScratch[:numKeys])
							tupScratch[numKeys] = Int64Value(cnt)
							if !harvestDecodedTuple() {
								return
							}
						}
					}
					if len(heapItems) == keep && heapItems[0].keys[0].Kind == KindInt64 {
						publishMKGlobalTopKCutoff(&globalTopKCutoff, heapItems[0].keys[0].I64, fastTopKDesc)
					}
					continue
				}

				for gi := 0; gi < nGroups; gi++ {
					if gi&1023 == 0 {
						if err := ctx.Err(); err != nil {
							setPhase2Err(err)
							return
						}
						if cancelPhase2.Load() {
							return
						}
					}
					decodeMKWordKeyBorrowed(wtbl.keys[gi*numKeys:(gi+1)*numKeys], plan, dictRefs, tupScratch[:numKeys])
					tupScratch[numKeys] = Int64Value(int64(wtbl.counts[gi]))
					if !harvestDecodedTuple() {
						return
					}
				}
				continue
			}

			if tbl == nil {
				tbl = acquireMKPhase2Table(aggStride, numStrAggs, p2PoolBudget)
				initBytes := tbl.approxBytes()
				if !mkTryReserveMem(&curMem, &peakMem, initBytes, maxMem) {
					releaseMKPhase2Table(tbl)
					tbl = newMKPhase2Table(64, aggStride, numStrAggs)
					initBytes = tbl.approxBytes()
					if !mkTryReserveMem(&curMem, &peakMem, initBytes, maxMem) {
						tbl = nil
						setPhase2Err(errMultiKeyFallback)
						return
					}
				}
				tbl.accounted = initBytes
			} else {
				tbl.reset()
			}

			wantBuckets := mkNextPow2Buckets(partCounts[p])
			if wantBuckets > 65536 {
				wantBuckets = 65536
			}
			tbl.preSizeEmpty(wantBuckets, maxMem, &curMem, &peakMem)

			// Stream all workers' sealed chunks for partition p into tbl, releasing
			// each partition buffer immediately after consumption.
			for w := 0; w < phase1Workers; w++ {
				ws := workerState[w]
				if ws == nil || ws.parts[p].count == 0 {
					continue
				}
				pb := &ws.parts[p]
				for ci := range pb.chunks {
					if countStarOnly {
						if err := tbl.consumeChunkCountStar(pb.chunks[ci].data, plan, useDictRef, dictRefs, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					} else if numStrAggs > 0 {
						if err := tbl.consumeChunkGeneralWithStr(pb.chunks[ci].data, plan, useDictRef, dictRefs, recAggs, recStrs, recStrRefs, recStrValid, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					} else {
						if err := tbl.consumeChunkGeneral(pb.chunks[ci].data, plan, useDictRef, dictRefs, recAggs, maxMem, &curMem, &peakMem); err != nil {
							setPhase2Err(err)
							return
						}
					}
				}
				pb.release(&curMem)
			}

			nGroups := len(tbl.hashes)
			totalGroups.Add(int64(nGroups))

			decodeByteGroup := func(gi int) {
				kb := tbl.keyArena[tbl.keyOffs[gi]:tbl.keyOffs[gi+1]]
				if useDictRef {
					decodeMKKeyBorrowedWithDictRefs(kb, plan, dictRefs, tupScratch[:numKeys])
				} else {
					decodeMKKeyBorrowed(kb, plan, tupScratch[:numKeys])
				}
				if countStarOnly {
					tupScratch[numKeys] = Int64Value(int64(tbl.aggWords[gi]))
				} else if numAggs > 0 {
					var words []uint64
					if aggStride > 0 {
						base := gi * aggStride
						words = tbl.aggWords[base : base+aggStride]
					}
					var sAggs []mkStrAggSlot
					if numStrAggs > 0 {
						sBase := gi * numStrAggs
						sAggs = tbl.strAggs[sBase : sBase+numStrAggs]
					}
					mkFinalizeAggs(words, sAggs, tbl.strArena, dictRefs, plan, semantics, exactIntSumString, tupScratch[numKeys:])
				}
			}

			if fastTopKCountWordOff >= 0 && cp.havingExpr == nil && useTopK {
				hasCut, strictEq, cut := currentCountCutoff()
				selected, outHasCut, outCut := mkSelectTopKCountIndices(
					tbl.aggWords, nGroups, aggStride, fastTopKCountWordOff, keep,
					fastTopKDesc, singleOrderKey, hasCut, strictEq, cut, countTopKScratch,
				)
				if singleOrderKey {
					countTopKScratch = selected[:0]
					for si := range selected {
						if si&1023 == 0 {
							if err := ctx.Err(); err != nil {
								setPhase2Err(err)
								return
							}
							if cancelPhase2.Load() {
								return
							}
						}
						decodeByteGroup(int(selected[si].gi))
						if !harvestDecodedTuple() {
							return
						}
					}
				} else {
					for gi := 0; gi < nGroups; gi++ {
						if gi&1023 == 0 {
							if err := ctx.Err(); err != nil {
								setPhase2Err(err)
								return
							}
							if cancelPhase2.Load() {
								return
							}
						}
						cnt := int64(tbl.aggWords[gi*aggStride+fastTopKCountWordOff])
						if outHasCut {
							if fastTopKDesc {
								if cnt < outCut {
									continue
								}
							} else if cnt > outCut {
								continue
							}
						}
						decodeByteGroup(gi)
						if !harvestDecodedTuple() {
							return
						}
					}
				}
				if len(heapItems) == keep && heapItems[0].keys[0].Kind == KindInt64 {
					publishMKGlobalTopKCutoff(&globalTopKCutoff, heapItems[0].keys[0].I64, fastTopKDesc)
				}
				continue
			}

			for gi := 0; gi < nGroups; gi++ {
				if gi&1023 == 0 {
					if err := ctx.Err(); err != nil {
						setPhase2Err(err)
						return
					}
					if cancelPhase2.Load() {
						return
					}
				}
				decodeByteGroup(gi)
				if !harvestDecodedTuple() {
					return
				}
			}
		}

		if wordTopKFast {
			workerWordTopK[pw] = wordTopK
		} else if useTopK {
			res := make([][]Value, len(heapItems))
			for i := range heapItems {
				clear(heapItems[i].keys)
				res[i] = heapItems[i].tuple
			}
			workerResults[pw] = res
		} else {
			workerResults[pw] = outTuples
		}
	}

	if phase2Workers == 1 {
		runPhase2Worker(0)
	} else {
		var wg sync.WaitGroup
		wg.Add(phase2Workers - 1)
		for pw := 1; pw < phase2Workers; pw++ {
			go func(id int) {
				defer wg.Done()
				runPhase2Worker(id)
			}(pw)
		}
		runPhase2Worker(0)
		wg.Wait()
	}

	if phase2Err != nil {
		if errors.Is(phase2Err, errMultiKeyFallback) {
			if delivered := sinkRows.Load(); delivered > 0 {
				return nil, true, fmt.Errorf("query: cannot fall back after GroupRowSink delivery (%d rows): %w", delivered, phase2Err)
			}
			return nil, false, nil
		}
		return nil, true, phase2Err
	}

	var combined [][]Value
	wordTopKSliced := false
	if wordTopKFast {
		totalEntries := 0
		for pw := range workerWordTopK {
			totalEntries += len(workerWordTopK[pw])
		}
		if totalEntries > 0 {
			merged := make([]mkWordTopKEntry, 0, totalEntries)
			for pw := range workerWordTopK {
				merged = append(merged, workerWordTopK[pw]...)
			}
			if fastTopKDesc {
				sort.Slice(merged, func(i, j int) bool { return merged[i].cnt > merged[j].cnt })
			} else {
				sort.Slice(merged, func(i, j int) bool { return merged[i].cnt < merged[j].cnt })
			}
			off := cp.plan.Offset
			if off < 0 {
				off = 0
			}
			if off < len(merged) {
				end := off + cp.plan.Limit
				if end > len(merged) {
					end = len(merged)
				}
				page := merged[off:end]
				combined = make([][]Value, len(page))
				tupScratch := make([]Value, numKeys+numAggs)
				for i := range page {
					decodeMKWordKeyBorrowed(page[i].words[:numKeys], plan, dictRefs, tupScratch[:numKeys])
					tupScratch[numKeys] = Int64Value(page[i].cnt)
					combined[i] = mkCloneTupleOwned(tupScratch)
				}
			}
		}
		wordTopKSliced = true
	} else {
		totalOut := 0
		for pw := range workerResults {
			totalOut += len(workerResults[pw])
		}
		combined = make([][]Value, 0, totalOut)
		for pw := range workerResults {
			combined = append(combined, workerResults[pw]...)
		}
	}

	if strAggDictRefUsed.Load() {
		mkStrAggDictRefExecHits.Add(1)
	}
	// Release pinned dictionary references immediately now that all surviving
	// tuples have been cloned as owned values.
	dictRefs = nil
	if dictReg != nil {
		dictReg.release()
	}

	multiKeyFastExecHits.Add(1)
	mkFastLastNumParts.Store(int64(numParts))
	if wordModePhase2 {
		mkWordFastExecHits.Add(1)
	}
	stats.RowsExamined = scanCount.Load()
	stats.PrimaryDocsRead = 0
	stats.FullDocsMaterialized = 0
	recordColumnarScanStats(stats, scanStats)
	notifyColumnarPreFilterStatsHook(scanStats)
	stats.GroupsCreated = totalGroups.Load()
	stats.MemoryBytesUsed = peakMem.Load()
	if useSink || len(combined) == 0 {
		return nil, true, nil
	}

	// HAVING was already evaluated during Phase-2 harvest; avoid running it twice.
	cpNoHaving := *cp
	cpNoHaving.havingExpr = nil
	if wordTopKSliced {
		cpNoHaving.plan.Offset = 0
	}
	rows, err := cpNoHaving.finalizeGroupedTuples(ctx, combined, stats)
	return rows, true, err
}
