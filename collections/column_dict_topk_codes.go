package collections

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/internal/typedcolumn"
)

const (
	defaultDictTopKMaxCandidates = 65536
	defaultDictTopKMaxK          = 4096
	defaultDictTopKRawHoldCap    = 512 << 20 // 512 MiB cap for holding decompressed raw dict blocks between Phase 2 & Phase 3
)

// ClearColumnBlockCacheForTesting clears the global column block cache so
// cross-package tests and benchmarks can measure cold dictionary decode paths.
func ClearColumnBlockCacheForTesting() {
	if bc := activeColumnBlockCache(); bc != nil {
		bc.Clear()
	}
}

func dictTopKRawPointLookupStatsForTesting() (blocksExtracted, bytesDecompressed int64) {
	return typedcolumn.RawDictPointLookupStatsSnapshot()
}

// ColumnarDictTopKSecondaryOrder describes optional secondary tie-breaking on
// the grouped dictionary string column when COUNT(*) values tie at rank K.
type ColumnarDictTopKSecondaryOrder uint8

const (
	// ColumnarDictTopKSecondaryNone indicates no secondary ORDER BY expression.
	ColumnarDictTopKSecondaryNone ColumnarDictTopKSecondaryOrder = iota
	// ColumnarDictTopKSecondaryColAsc indicates ORDER BY COUNT(*) DESC, col ASC.
	ColumnarDictTopKSecondaryColAsc
	// ColumnarDictTopKSecondaryColDesc indicates ORDER BY COUNT(*) DESC, col DESC.
	ColumnarDictTopKSecondaryColDesc
	// ColumnarDictTopKSecondaryGeneral indicates any other infallible secondary
	// ORDER BY expression requiring all ties at rank K to be materialized.
	ColumnarDictTopKSecondaryGeneral
)

// ColumnarDictTopKFreqOptions configures the exact pigeonhole/threshold Top-K
// frequency fast path for single-string-column GROUP BY col ORDER BY COUNT(*)
// DESC LIMIT K queries.
type ColumnarDictTopKFreqOptions struct {
	GroupColumn    string
	ExcludeEmpty   bool // true for col <> ''
	ExcludeNull    bool // true for col IS NOT NULL or col <> ''
	FilterColumns  []string
	ZonePredicates []ColumnZonePredicate
	// FilterGranule evaluates FilterColumns on a single granule (or part) batch
	// and writes matching row indices into selBuf, or returns allMatch=true when
	// every row in batch matches. lutBuf is a worker-owned scratch buffer sized
	// to the active worker count.
	FilterGranule func(workerID int, batch *ProjectedColumnBatch, selBuf []int, lutBuf *[]uint8) (matched []int, allMatch bool, err error)

	TopK           int // K = limit + offset (1 <= TopK <= 4096)
	MaxCandidates  int // candidate cap before graceful fallback (default 65536)
	MinDictEntries int // minimum sum of active part dictionary cardinalities before activating (0 = no minimum)
	SecondaryOrder ColumnarDictTopKSecondaryOrder
	Workers        int
	MaxMem         int64
	ReadIntegrity  ColumnAssetReadIntegrity
}

// ColumnarDictTopKGroup is a single exact (group value, global count) entry
// returned by ExecuteColumnarDictTopKFreq.
type ColumnarDictTopKGroup struct {
	Value  string
	IsNull bool
	Count  int64
}

// ColumnarDictTopKFreqResult summarizes an ExecuteColumnarDictTopKFreq run.
// When Used is false and err is nil, the caller should fall back cleanly to
// the general columnar GROUP BY executor.
type ColumnarDictTopKFreqResult struct {
	Groups              []ColumnarDictTopKGroup
	ScanStats           ColumnarBatchScanStats
	Used                bool
	ActiveParts         int
	CandidatesEvaluated int
	ThresholdTau        int64
	LowerBound          int64
	HotDictParts        int
	ColdDictParts       int
}

type dictTopKCodeCount struct {
	code  uint32
	count uint32
}

type dictTopKMinHeap []dictTopKCodeCount

func (h dictTopKMinHeap) Len() int { return len(h) }
func (h dictTopKMinHeap) Less(i, j int) bool {
	if h[i].count != h[j].count {
		return h[i].count < h[j].count
	}
	return h[i].code > h[j].code
}
func (h dictTopKMinHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *dictTopKMinHeap) Push(x any)   { *h = append(*h, x.(dictTopKCodeCount)) }
func (h *dictTopKMinHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

type dictTopKPartState struct {
	partIdx          int
	ref              ColumnAssetRef
	partKey          columnBlockPartKey
	partCacheable    bool
	physColName      string
	cardinality      uint32
	counts           []uint32
	nonNullRows      int64
	startedHot       bool
	dictCached       bool
	dictVerified     bool
	dictSortedKnown  bool
	dictSorted       bool
	ownedCachedDict  *columnBlockCachedDict
	rawBlock         *typedcolumn.RawDictionaryColumnBlock
	rawChargedBytes  int64
	rawHeldBytes     int64
	lc               *columnPartLayoutChecksums
	allNonZeroSeeded bool
	seedCodes        []dictTopKCodeCount
	seedSet          map[uint32]struct{}
	knownStrings     map[string]uint32
	extraCodes       []uint32
}

func (p *dictTopKPartState) releaseRawBlock(releaseMem func(int64), heldRawBytes *atomic.Int64) {
	if p == nil {
		return
	}
	if p.rawBlock != nil {
		p.rawBlock.Release()
		p.rawBlock = nil
	}
	p.ownedCachedDict = nil
	if p.rawChargedBytes > 0 && releaseMem != nil {
		releaseMem(p.rawChargedBytes)
	}
	p.rawChargedBytes = 0
	if p.rawHeldBytes > 0 && heldRawBytes != nil {
		heldRawBytes.Add(-p.rawHeldBytes)
	}
	p.rawHeldBytes = 0
}

func cachedDictValueAtCode(d *columnBlockCachedDict, code uint32) (string, bool) {
	if d == nil {
		return "", false
	}
	if len(d.dictOffsets) > 1 {
		idx := int(code)
		if idx >= 0 && idx+1 < len(d.dictOffsets) {
			return string(d.dictArena[d.dictOffsets[idx]:d.dictOffsets[idx+1]]), true
		}
		return "", false
	}
	if len(d.dictOffsets64) > 1 {
		idx := int(code)
		if idx >= 0 && idx+1 < len(d.dictOffsets64) {
			return string(d.dictArena[d.dictOffsets64[idx]:d.dictOffsets64[idx+1]]), true
		}
		return "", false
	}
	if d.reverse != nil {
		s, ok := d.reverse[int64(code)]
		return s, ok
	}
	return "", false
}

func cachedDictEmptyCode(d *columnBlockCachedDict) (int32, bool) {
	if d == nil {
		return -1, false
	}
	if d.count() == 0 {
		return -1, true
	}
	if d.sorted {
		s, ok := cachedDictValueAtCode(d, 0)
		if !ok {
			return -1, false
		}
		if s == "" {
			return 0, true
		}
		return -1, true
	}
	if d.forward != nil {
		if code, ok := d.forward[""]; ok && code >= 0 && code <= math.MaxInt32 {
			return int32(code), true
		}
		return -1, true
	}
	return -1, false
}

func cachedDictLookupSortedStrings(d *columnBlockCachedDict, sortedTargets []string) ([]int32, bool) {
	if d == nil {
		return nil, false
	}
	if d.sorted && len(d.dictOffsets) > 1 {
		return typedcolumn.LookupFlatSortedDictCodes(d.dictArena, d.dictOffsets, sortedTargets), true
	}
	if d.sorted && len(d.dictOffsets64) > 1 {
		return typedcolumn.LookupFlatSortedDictCodes64(d.dictArena, d.dictOffsets64, sortedTargets), true
	}
	if d.forward != nil {
		res := make([]int32, len(sortedTargets))
		for i, s := range sortedTargets {
			if code, ok := d.forward[s]; ok && code >= 0 && code <= math.MaxInt32 {
				res[i] = int32(code)
			} else {
				res[i] = -1
			}
		}
		return res, true
	}
	return nil, false
}

// ExecuteColumnarDictTopKFreq executes an exact 3-phase pigeonhole/threshold
// Top-K frequency aggregation over a single dictionary-encoded string column
// within a single pinned physical snapshot view:
//
//  1. Phase 1 counts per-part dictionary code frequencies without decoding the
//     grouped column's string dictionary.
//  2. Phase 2 point-decodes top-M seed codes per active part to compute an
//     exact global count lower bound T_lb and exact pigeonhole threshold
//     tau = ceil(T_lb / P_active), then collects every (part, code) with
//     count >= tau.
//  3. Phase 3 resolves the exact global count of every candidate string across
//     all active parts via binary search (hot cached dict) or streaming
//     front-coded/dense/FSST point lookup (cold disk dict).
//
// Any unsupported condition (non-bypass RLS, mutations, non-dict column,
// uniform flat counts with tau < 2, candidate overflow, tight memory budget)
// returns Used=false, err=nil for clean fallback. Corruption and I/O errors
// always fail closed with a non-nil error.
func (c *Collection) ExecuteColumnarDictTopKFreq(
	ctx context.Context,
	opts ColumnarDictTopKFreqOptions,
) (ColumnarDictTopKFreqResult, error) {
	if c == nil {
		return ColumnarDictTopKFreqResult{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnarDictTopKFreqResult{}, err
	}
	if opts.GroupColumn == "" || opts.TopK <= 0 || opts.TopK > defaultDictTopKMaxK {
		return ColumnarDictTopKFreqResult{}, nil
	}
	if len(opts.FilterColumns) > 0 && opts.FilterGranule == nil {
		return ColumnarDictTopKFreqResult{}, nil
	}
	maxCandidates := opts.MaxCandidates
	if maxCandidates <= 0 {
		maxCandidates = defaultDictTopKMaxCandidates
	}

	// Non-bypass RLS falls back cleanly to ScanProjectedColumnsParallel.
	if c.RLSEnabled() {
		rlsResolved, err := c.ResolveRLSRead(ctx)
		if err != nil {
			return ColumnarDictTopKFreqResult{}, err
		}
		if !rlsResolved.Bypass {
			return ColumnarDictTopKFreqResult{}, nil
		}
	}

	if err := c.flushBufferedWrites(); err != nil {
		return ColumnarDictTopKFreqResult{}, err
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return ColumnarDictTopKFreqResult{}, nil
		}
		return ColumnarDictTopKFreqResult{}, err
	}
	if !view.ColumnStoreEnabled {
		return ColumnarDictTopKFreqResult{}, nil
	}
	// Honor RLS captured on the physical snapshot view fail-closed before any
	// Used=true early exit or row counting.
	if view.rlsEnforced {
		return ColumnarDictTopKFreqResult{}, nil
	}
	if len(view.AssetRefs) == 0 {
		return ColumnarDictTopKFreqResult{Used: true}, nil
	}
	if len(view.TypedColumnPartRefs) == 0 || view.MutationParts != 0 {
		return ColumnarDictTopKFreqResult{}, nil
	}

	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	fieldByName := make(map[string]TypedStorageField, len(fields)*2)
	for _, f := range fields {
		if f.Name != "" {
			fieldByName[f.Name] = f
		}
		if f.Path != "" {
			fieldByName[f.Path] = f
		}
	}

	groupField, ok := fieldByName[opts.GroupColumn]
	if !ok || groupField.ValueType != ColumnStoreValueString || !groupField.Dictionary || groupField.Owner != TypedStorageOwnerColumnPart {
		return ColumnarDictTopKFreqResult{}, nil
	}
	groupColName := groupField.Name
	if groupColName == "" {
		groupColName = groupField.Path
	}

	var (
		filterNames  []string
		filterFields []TypedStorageField
		preDictModes map[string]typedColumnAdapterDictionaryMode
	)
	if len(opts.FilterColumns) > 0 {
		filterNames = make([]string, len(opts.FilterColumns))
		filterFields = make([]TypedStorageField, len(opts.FilterColumns))
		for i, rawName := range opts.FilterColumns {
			f, ok := fieldByName[rawName]
			if !ok || !ColumnarProjectedScanSupportsType(f.ValueType) {
				return ColumnarDictTopKFreqResult{}, nil
			}
			colName := f.Name
			if colName == "" {
				colName = f.Path
			}
			if colName == groupColName {
				return ColumnarDictTopKFreqResult{}, nil
			}
			filterNames[i] = colName
			filterFields[i] = f
			if projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
				if preDictModes == nil {
					preDictModes = make(map[string]typedColumnAdapterDictionaryMode, len(opts.FilterColumns))
				}
				preDictModes[colName] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
			}
		}
	}

	// Partition zone predicates into non-string and string predicates (never on
	// groupColName, which would force full dictionary decoding).
	var (
		nonStringZonePreds   []ColumnZonePredicate
		nonStringZoneIndices []int
		stringZonePreds      []ColumnZonePredicate
		stringZoneIndices    []int
	)
	for zi, zp := range opts.ZonePredicates {
		if zp.Op == ColumnZoneOpContainsAny {
			return ColumnarDictTopKFreqResult{}, nil
		}
		if f, ok := fieldByName[zp.Column]; ok {
			colName := f.Name
			if colName == "" {
				colName = f.Path
			}
			if colName == groupColName {
				return ColumnarDictTopKFreqResult{}, nil
			}
			if f.ValueType == ColumnStoreValueStringList {
				return ColumnarDictTopKFreqResult{}, nil
			}
		}
		if zp.IsString {
			stringZonePreds = append(stringZonePreds, zp)
			stringZoneIndices = append(stringZoneIndices, zi)
		} else {
			nonStringZonePreds = append(nonStringZonePreds, zp)
			nonStringZoneIndices = append(nonStringZoneIndices, zi)
		}
	}

	refsByGeneration, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return ColumnarDictTopKFreqResult{}, nil
	}
	if err := validateTypedColumnMultipartAssetPairing(refsByGeneration, view.AssetRefs); err != nil {
		return ColumnarDictTopKFreqResult{}, nil
	}

	readIntegrity := opts.ReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityCachedVerify
	}
	if _, err := columnAssetReadIntegrityVerifyChecksum(readIntegrity); err != nil {
		return ColumnarDictTopKFreqResult{}, err
	}

	tasks := make([]projectedScanPartTask, 0, len(view.AssetRefs))
	for i, physical := range view.AssetRefs {
		if physical.Reason == ColumnPublishOperationDelete {
			continue
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnarDictTopKFreqResult{}, nil
		}
		tasks = append(tasks, projectedScanPartTask{partIdx: i, physical: physical, typedRef: typedRef})
	}
	if len(tasks) == 0 {
		return ColumnarDictTopKFreqResult{Used: true}, nil
	}
	totalParts := len(tasks)

	var (
		genSummaryPrunedParts int64
		genSummaryPrunedGran  int64
	)
	if len(opts.ZonePredicates) > 0 && readIntegrity != ColumnAssetReadIntegrityVerify {
		gs, hasGS, gsErr := loadColumnGenerationSummaryForView(view)
		if gsErr != nil {
			return ColumnarDictTopKFreqResult{}, gsErr
		}
		if err := ctx.Err(); err != nil {
			return ColumnarDictTopKFreqResult{}, err
		}
		if hasGS {
			surviving := tasks[:0]
			for _, task := range tasks {
				partSum, ok := gs.partByRef(task.typedRef.Ref)
				if ok && (partSum.HasIntStats || partSum.HasStrStats) && !columnGenerationPartSummaryMatchesZone(gs, partSum, fieldByName, opts.ZonePredicates) {
					genSummaryPrunedParts++
					genSummaryPrunedGran += int64(partSum.Granules)
					continue
				}
				surviving = append(surviving, task)
			}
			tasks = surviving
			if len(tasks) == 0 {
				return ColumnarDictTopKFreqResult{
					Used: true,
					ScanStats: ColumnarBatchScanStats{
						PartsTotal:     int64(totalParts),
						PartsPruned:    genSummaryPrunedParts,
						GranulesPruned: genSummaryPrunedGran,
					},
				}, nil
			}
		}
	}

	blockCache := activeColumnBlockCache()
	allowBlockCache := blockCache != nil && readIntegrity != ColumnAssetReadIntegritySkipChecksums
	allowHeaderMetaCache := readIntegrity != ColumnAssetReadIntegritySkipChecksums && view.ColumnAssetRootDir != ""
	cleanRootDir := ""
	if view.ColumnAssetRootDir != "" {
		cleanRootDir = filepath.Clean(view.ColumnAssetRootDir)
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers < 1 {
		workers = 1
	}
	if workers > len(tasks) {
		workers = len(tasks)
	}

	allowSchemaEvolution := view.FullConfig.Enabled && view.FullConfig.RetainedPayload == ColumnRetainedPayloadFull && len(view.FullConfig.Columns) > 1
	var evolutionCfg *ColumnStoreConfig
	if allowSchemaEvolution {
		evolutionCfg = &view.FullConfig
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:                fields,
		SchemaVersion:         uint32(view.FullConfig.SchemaHash),
		DictionaryModes:       preDictModes,
		AllowSchemaEvolution:  allowSchemaEvolution,
		SchemaEvolutionConfig: evolutionCfg,
	}
	payloadAdapterOpts := typedColumnAdapterOptions{
		Fields:                fields,
		SchemaVersion:         uint32(view.FullConfig.SchemaHash),
		AllowSchemaEvolution:  allowSchemaEvolution,
		SchemaEvolutionConfig: evolutionCfg,
	}
	schemaCtx, err := newTypedColumnAdapterProjectedSchemaContext(adapterOpts)
	if err != nil {
		return ColumnarDictTopKFreqResult{}, err
	}

	rawHoldBudget := int64(defaultDictTopKRawHoldCap)
	if opts.MaxMem > 0 && opts.MaxMem/2 < rawHoldBudget {
		rawHoldBudget = opts.MaxMem / 2
	}

	// Metadata-only minimum dictionary cardinality pre-check: avoid decoding
	// row codes on low-cardinality tables that cannot activate this fast path.
	// Stops on the very first part that pushes the running cardinality sum to
	// opts.MinDictEntries (typically part 0 in <50us on high-cardinality data).
	if opts.MinDictEntries > 0 {
		meetsMin, preErr := checkDictTopKMinEntriesMetadataOnly(
			ctx, view, readIntegrity, tasks, groupColName,
			adapterOpts, schemaCtx, allowHeaderMetaCache, cleanRootDir,
			int64(opts.MinDictEntries),
		)
		if preErr != nil {
			return ColumnarDictTopKFreqResult{}, preErr
		}
		if !meetsMin {
			return ColumnarDictTopKFreqResult{}, nil
		}
	}

	var (
		nextTask                atomic.Int64
		rowsScanned             atomic.Int64
		visibleRows             atomic.Int64
		granulesScanned         atomic.Int64
		granulesPruned          atomic.Int64
		partsScanned            atomic.Int64
		partsPruned             atomic.Int64
		preFilterPartsPruned    atomic.Int64
		preFilterGranulesPruned atomic.Int64
		totalNullCount          atomic.Int64
		memUsed                 atomic.Int64
		heldRawBytes            atomic.Int64
		cancelFlag              atomic.Bool
		fallbackFlag            atomic.Bool
		firstErr                error
		errOnce                 sync.Once
	)
	partsPruned.Store(genSummaryPrunedParts)
	granulesPruned.Store(genSummaryPrunedGran)

	reserveMem := func(delta int64) bool {
		if delta <= 0 || opts.MaxMem <= 0 {
			return true
		}
		if memUsed.Add(delta) > opts.MaxMem {
			memUsed.Add(-delta)
			return false
		}
		return true
	}
	releaseMem := func(delta int64) {
		if delta <= 0 || opts.MaxMem <= 0 {
			return
		}
		memUsed.Add(-delta)
	}

	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}
	triggerFallback := func() {
		fallbackFlag.Store(true)
		cancelFlag.Store(true)
	}

	partStates := make([]*dictTopKPartState, len(tasks))
	defer func() {
		for _, ps := range partStates {
			ps.releaseRawBlock(releaseMem, &heldRawBytes)
		}
	}()

	groupOnlyNames := []string{groupColName}
	groupOnlyFields := []TypedStorageField{groupField}
	var unionNames []string
	var unionFields []TypedStorageField
	if len(filterNames) > 0 {
		unionNames = append(append(make([]string, 0, len(filterNames)+1), filterNames...), groupColName)
		unionFields = append(append(make([]TypedStorageField, 0, len(filterFields)+1), filterFields...), groupField)
	}

	// Phase 1: parallel per-part DictCodes frequency counting (ZERO full
	// dictionary decoding for GroupColumn).
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		workerID := w
		go func() {
			defer wg.Done()
			rc, rcErr := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
			if rcErr != nil {
				setErr(rcErr)
				return
			}
			rc.returnViews = true
			if columnProjectedScanForceReadAtFallback.Load() {
				rc.forceReadAtFallback = true
			}
			hasFilter := len(filterNames) > 0
			ws := acquireProjectedWorkerState(
				rc,
				max(len(unionNames), 1),
				1,
				len(filterNames),
				1,
				true,
				hasFilter,
				hasFilter,
				true, // SkipStringDictMaterialization
				true, // SkipDictBytesMaterialization
				false,
				false,
				true, // AcceptDictCodesU32
			)
			// FilterColumns may be evaluated by evalColumnarFastFilterMask,
			// which requires DictCodes ([]int64) for non-empty dict predicates.
			ws.preBatchScratch.acceptDictCodesU32 = false
			defer func() {
				_ = ws.rc.close()
				releaseProjectedWorkerState(ws)
			}()
			var (
				selBuf            []int
				lutBuf            []uint8
				partAlwaysTrueBuf []bool
				unionBatch        ProjectedColumnBatch
			)
			finalFromPre := []int{-1}
			finalFromPayload := []int{0}

			for {
				if cancelFlag.Load() || ctx.Err() != nil {
					if ctx.Err() != nil {
						setErr(ctx.Err())
					}
					return
				}
				idx := int(nextTask.Add(1) - 1)
				if idx >= len(tasks) {
					return
				}
				task := tasks[idx]

				partKey, partCacheable := columnBlockPartKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
				cacheable := allowBlockCache && partCacheable
				metaCacheable := allowHeaderMetaCache && partCacheable

				pview, usedLazy, lazyErr := ws.rc.acquireProjectedMappedView(task.typedRef.Ref)
				if lazyErr != nil {
					setErr(fmt.Errorf("collections: dict topk read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, lazyErr))
					return
				}

				var (
					raw []byte
					lc  *columnPartLayoutChecksums
				)
				if usedLazy {
					raw = pview.raw
					if pview.sectionScoped {
						var (
							hk        columnPartHeaderCacheKey
							hasHK     bool
							hdrImg    typedcolumn.ColumnPartImage
							hasHdrImg bool
						)
						if metaCacheable {
							hk, hasHK = columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
							if hasHK && columnAssetVerifiedSectionCacheContains(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0) {
								if cachedLC, ok := globalColumnPartHeaderCache.getLayoutChecksums(hk); ok {
									lc = cachedLC
								}
								if snap, ok := globalColumnPartHeaderCache.get(hk); ok {
									hdrImg = snap.imageHeader
									hdrImg.Bytes = raw
									hasHdrImg = true
								}
							}
						}
						tryStatsBeforeDesc := len(nonStringZonePreds) > 0
						if lc == nil {
							var parseErr error
							hdrImg, parseErr = typedcolumn.ParseColumnPartImage(raw)
							if parseErr != nil {
								setErr(fmt.Errorf("collections: dict topk parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr))
								return
							}
							hasHdrImg = true
							var metaErr error
							lc, metaErr = verifyColumnPartMetadataSections(&ws.rc, task.typedRef.Ref, pview, hdrImg, !tryStatsBeforeDesc, metaCacheable)
							if metaErr != nil {
								setErr(fmt.Errorf("collections: dict topk verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, metaErr))
								return
							}
							if hasHK {
								globalColumnPartHeaderCache.putHeader(hk, hdrImg)
							}
						}
						if tryStatsBeforeDesc && lc != nil {
							if lc.HasColumnStats {
								if !hasHdrImg {
									var parseErr error
									hdrImg, parseErr = typedcolumn.ParseColumnPartImage(raw)
									if parseErr != nil {
										setErr(fmt.Errorf("collections: dict topk parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr))
										return
									}
									hasHdrImg = true
									if hasHK {
										globalColumnPartHeaderCache.putHeader(hk, hdrImg)
									}
								}
								if err := verifyColumnPartColumnStatsSection(&ws.rc, task.typedRef.Ref, pview, hdrImg, lc); err != nil {
									setErr(fmt.Errorf("collections: dict topk stats verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
									return
								}
								if hasHK {
									lc = globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
								}
								columnAssetVerifiedSectionCacheStore(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
								statsVerif := columnPartStatsVerification{
									verified:     true,
									fileIdentity: pview.fileIdentity,
									statsOffset:  lc.ColumnStats.Offset,
									statsLength:  lc.ColumnStats.Length,
									statsCRC32:   lc.ColumnStats.Checksum,
								}
								partStats, hasPartStats, statsErr := lookupOrParseColumnPartStatsCached(cleanRootDir, task.typedRef.Ref, hdrImg, raw, metaCacheable, statsVerif)
								if statsErr != nil {
									setErr(fmt.Errorf("collections: dict topk stats decode generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, statsErr))
									return
								}
								if hasPartStats && !columnPartStatsMatchesNonStringZone(partStats, hdrImg.Rows, fieldByName, nonStringZonePreds, nil, false, true, false) {
									partsPruned.Add(1)
									granulesPruned.Add(int64(columnPartImageGranuleCount(hdrImg)))
									continue
								}
							}
							if err := verifyColumnPartSectionChecksum(&ws.rc, task.typedRef.Ref, pview, "descriptor", lc.Descriptor); err != nil {
								setErr(fmt.Errorf("collections: dict topk verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return
							}
							if hasHK {
								lc = globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
							}
							columnAssetVerifiedSectionCacheStore(ws.rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0)
						} else if lc != nil {
							if err := verifyColumnPartSectionChecksum(&ws.rc, task.typedRef.Ref, pview, "descriptor", lc.Descriptor); err != nil {
								setErr(fmt.Errorf("collections: dict topk verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return
							}
						}
					}
				} else {
					var readErr error
					raw, readErr = ws.rc.read(task.typedRef.Ref, ws.rawScratch)
					if readErr != nil {
						setErr(fmt.Errorf("collections: dict topk read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, readErr))
						return
					}
					ws.rawScratch = raw
				}

				parsed, parseErr := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(
					adapterOpts,
					schemaCtx,
					view.ColumnAssetRootDir,
					task.typedRef.Ref,
					raw,
					false,
					metaCacheable,
					&ws.reusePart,
				)
				if parseErr != nil {
					setErr(fmt.Errorf("collections: dict topk parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr))
					return
				}
				part, rowCount, granuleCount := parsed.part, parsed.rowCount, parsed.granuleCount
				if rowCount == 0 {
					partsScanned.Add(1)
					continue
				}
				if uint64(rowCount) > math.MaxUint32 {
					triggerFallback()
					return
				}
				if !part.hasPhysicalColumn(groupColName) {
					triggerFallback()
					return
				}
				for _, fn := range filterNames {
					if !part.hasPhysicalColumn(fn) {
						triggerFallback()
						return
					}
				}
				groupIdx, hasGroupIdx := part.colIndex[groupColName]
				if !hasGroupIdx || groupIdx < 0 || groupIdx >= len(part.Columns) {
					triggerFallback()
					return
				}
				groupCol := part.columnByIndex(groupIdx)
				physGroupName := groupCol.Definition.Name
				groupPartCol, hasGroupPartCol := part.Part.Columns[physGroupName]
				if !hasGroupPartCol || groupPartCol.Definition.Type != typedcolumn.ColumnTypeLowCardinalityCode {
					triggerFallback()
					return
				}
				cardinality := groupPartCol.Definition.Cardinality

				// Non-string part & granule zone pruning.
				var (
					partAlwaysTrueMask uint64
					keepBlock          []bool
				)
				partAlwaysTrueBuf = partAlwaysTrueBuf[:0]
				if len(nonStringZonePreds) > 0 {
					if !typedColumnAdapterPartMatchesZone(part, nonStringZonePreds, nil, false) {
						partsPruned.Add(1)
						granulesPruned.Add(int64(granuleCount))
						continue
					}
					for ni, zp := range nonStringZonePreds {
						if typedColumnAdapterPartIntZoneAlwaysTrue(part, zp) {
							zoneMaskSetIndex(&partAlwaysTrueMask, &partAlwaysTrueBuf, len(opts.ZonePredicates), nonStringZoneIndices[ni])
						}
					}
					mask, keptBlocks, _, active := typedColumnAdapterComputeBlockMaskWithTopKInto(part, nonStringZonePreds, nil, false, nil, ws.zoneKeepBlock)
					if active {
						ws.zoneKeepBlock = mask
						if keptBlocks == 0 {
							partsPruned.Add(1)
							granulesPruned.Add(int64(granuleCount))
							continue
						}
						keepBlock = mask
					}
				}

				// Decode dictionaries ONLY for string FilterColumns (never GroupColumn).
				if len(preDictModes) > 0 {
					if usedLazy && pview.sectionScoped && lc != nil {
						if err := verifyColumnPartDictionaryModesIfCompact(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, preDictModes); err != nil {
							setErr(fmt.Errorf("collections: dict topk filter dict verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
							return
						}
					}
					if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, blockCache, partKey, cacheable); err != nil {
						setErr(fmt.Errorf("collections: dict topk filter dict decode generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return
					}
					if len(stringZonePreds) > 0 {
						if !typedColumnAdapterPartMatchesZone(part, stringZonePreds, nil, false) {
							partsPruned.Add(1)
							granulesPruned.Add(int64(granuleCount))
							continue
						}
						for si, zp := range stringZonePreds {
							if typedColumnAdapterPartStringZoneAlwaysTrue(part, zp) {
								zoneMaskSetIndex(&partAlwaysTrueMask, &partAlwaysTrueBuf, len(opts.ZonePredicates), stringZoneIndices[si])
							}
						}
						mask, keptBlocks, _, active := typedColumnAdapterComputeBlockMaskWithTopKInto(part, stringZonePreds, nil, false, keepBlock, ws.zoneKeepBlock)
						if active {
							ws.zoneKeepBlock = mask
							if keptBlocks == 0 {
								partsPruned.Add(1)
								granulesPruned.Add(int64(granuleCount))
								continue
							}
							keepBlock = mask
						}
					}
				}

				// Check if GroupColumn's dictionary is already warm in columnBlockCache.
				// On section-scoped reads, verify the current file identity's dictionary
				// section checksum before trusting a cached dictionary hit. Do not retain
				// a strong reference across phases so evicted cache entries can be reclaimed
				// immediately under blockCache's global budget.
				var (
					startedHot      bool
					dictVerified    bool
					dictSortedKnown bool
					dictSorted      bool
					warmEmptyCode   = int32(-1)
					hasWarmEmpty    bool
				)
				if cacheable && blockCache != nil && blockCache.enabled() && cardinality > 0 {
					blockCache.pruneMu.RLock()
					compactPart := blockCache.internPartKey(partKey)
					colID := blockCache.internCol(physGroupName)
					cd, okCD := blockCache.getDictCompact(compactPart, colID, columnBlockDictModeValuesByCode)
					blockCache.pruneMu.RUnlock()
					if okCD && cd != nil && cd.count() == int(cardinality) {
						if usedLazy && pview.sectionScoped && lc != nil {
							if err := verifyColumnPartDictionarySectionIfCompact(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, []string{physGroupName}); err != nil {
								setErr(fmt.Errorf("collections: dict topk warm dict verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return
							}
						}
						startedHot = true
						dictVerified = true
						dictSortedKnown = true
						dictSorted = cd.sorted
						if opts.ExcludeEmpty {
							if ec, ok := cachedDictEmptyCode(cd); ok {
								warmEmptyCode = ec
								hasWarmEmpty = true
							}
						}
					}
				}

				// Resolve empty-string dictionary code without reading part_dictionaries.
				emptyCode := int32(-1)
				hasEmptyCode := !opts.ExcludeEmpty || cardinality == 0
				if opts.ExcludeEmpty && cardinality > 0 {
					if hasWarmEmpty {
						emptyCode = warmEmptyCode
						hasEmptyCode = true
					}
					if !hasEmptyCode {
						_, dlenIdx, hasDLEN, dlenErr := verifyAndParseColumnPartDictLengthsIndex(&ws.rc, task.typedRef.Ref, pview, parsed.image, raw, lc)
						if dlenErr != nil {
							setErr(fmt.Errorf("collections: dict topk dlen verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, dlenErr))
							return
						}
						if hasDLEN {
							if meta, okMeta := dlenIdx.Column(physGroupName); okMeta {
								emptyCode = meta.EmptyCode
								hasEmptyCode = true
							}
						}
					}
				}

				// Mark GroupColumn as light-dict-only so zero-copy and fallback
				// decoders decode DictCodesU32 without requiring part_dictionaries.
				groupMut := part.columnMutPtrByIndex(groupIdx)
				groupMut.dictReq = ProjectedDictEmptyOnly
				groupMut.hasDictEmptyCode = true
				groupMut.dictEmptyCode = emptyCode

				// Reserve memory for per-part frequency counts against the unified budget.
				countsBytes := int64(cardinality) * 4
				if !reserveMem(countsBytes) {
					triggerFallback()
					return
				}
				var counts []uint32
				if cardinality > 0 {
					counts = make([]uint32, cardinality)
				}
				var (
					partNullCount   int64
					partNonNullRows int64
				)

				ws.batch.Rows = rowCount
				ws.batch.PartIdx = task.partIdx
				ws.batch.Granules = granuleCount
				ws.batch.Generation = task.typedRef.Ref.Generation
				ws.batch.PartID = task.typedRef.Ref.PartID
				ws.batch.Visible = nil
				ws.batch.DocIDs = nil
				ws.batch.AlwaysTrueZoneMask = partAlwaysTrueMask
				if len(partAlwaysTrueBuf) > 0 {
					ws.batch.AlwaysTrueZonePreds = partAlwaysTrueBuf
				} else {
					ws.batch.AlwaysTrueZonePreds = nil
				}
				if partAlwaysTrueMask != 0 || len(partAlwaysTrueBuf) > 0 {
					ws.batch.ZonePredicates = opts.ZonePredicates
				} else {
					ws.batch.ZonePredicates = nil
				}

				if !hasFilter {
					// Unfiltered / col <> '' fast path: decode ONLY GroupColumn codes.
					if usedLazy && pview.sectionScoped && lc != nil {
						if err := verifyColumnPartSelectedBlockChecksums(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, groupOnlyNames, nil, keepBlock); err != nil {
							setErr(fmt.Errorf("collections: dict topk block verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
							return
						}
					}
					zcRes, zcErr := typedColumnAdapterScanZeroCopyGranulesWithCacheRange(
						part,
						groupOnlyNames,
						groupOnlyFields,
						nil,
						nil,
						nil,
						keepBlock,
						rowCount,
						nil,
						ws.batch,
						&ws.zcBatch,
						blockCache,
						partKey,
						cacheable,
						&ws.batchScratch,
						&cancelFlag,
						workerID,
						0,
						0,
						func(_ int, batch *ProjectedColumnBatch) error {
							if batch.Rows == 0 || len(batch.Columns) == 0 {
								return nil
							}
							tallyDictTopKSlice(counts, &partNullCount, &partNonNullRows, &batch.Columns[0], batch.Rows, nil, true, opts.ExcludeNull)
							return nil
						},
					)
					if zcRes.used {
						if zcErr != nil {
							setErr(zcErr)
							return
						}
						rowsScanned.Add(zcRes.rowsScanned)
						visibleRows.Add(zcRes.visibleRows)
						granulesScanned.Add(zcRes.granulesScanned)
						granulesPruned.Add(zcRes.granulesPruned)
						partsScanned.Add(1)
					} else {
						if zcErr != nil {
							setErr(zcErr)
							return
						}
						if usedLazy && pview.sectionScoped && lc != nil {
							if err := verifyColumnPartProjectedColumnSections(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, groupOnlyNames, nil); err != nil {
								setErr(fmt.Errorf("collections: dict topk verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return
							}
						}
						decRows, _, decErr := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
							part,
							groupOnlyNames,
							groupOnlyFields,
							nil,
							ws.scanDst,
							&ws.scanColNames,
							keepBlock,
							&ws.batch,
							blockCache,
							partKey,
							cacheable,
							&ws.batchScratch,
						)
						if decErr != nil {
							setErr(fmt.Errorf("collections: dict topk decode generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, decErr))
							return
						}
						ws.batch.Rows = decRows
						if decRows > 0 && len(ws.batch.Columns) > 0 {
							tallyDictTopKSlice(counts, &partNullCount, &partNonNullRows, &ws.batch.Columns[0], decRows, nil, true, opts.ExcludeNull)
						}
						rowsScanned.Add(int64(decRows))
						visibleRows.Add(int64(decRows))
						granulesScanned.Add(int64(granuleCount))
						partsScanned.Add(1)
					}
				} else {
					// Filtered path: PREWHERE granules over FilterColumns before decoding GroupColumn.
					var (
						lastMatched  []int
						lastAllMatch bool
					)
					var payloadBlockVerifier *columnPartBlockVerifyState
					if usedLazy && pview.sectionScoped && lc != nil {
						preZCVerifyKeepBlock := keepBlock
						if !typedColumnAdapterCanZeroCopyGranulesColumns(part, filterNames, filterFields, nil, preZCVerifyKeepBlock, blockCache, cacheable, &ws.preBatchScratch) {
							preZCVerifyKeepBlock = nil
						}
						if err := verifyColumnPartSelectedBlockChecksums(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, filterNames, nil, preZCVerifyKeepBlock); err != nil {
							setErr(fmt.Errorf("collections: dict topk prefilter verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
							return
						}
						partNumBlocks := 0
						if firstCol, ok := part.columnByName(filterNames[0]); ok {
							if pc, ok := part.Part.Columns[firstCol.Definition.Name]; ok {
								partNumBlocks = len(pc.Blocks)
							}
						}
						payloadBlockVerifier = newColumnPartBlockVerifyState(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, groupOnlyNames, nil, partNumBlocks)
					}
					zcPreRes, zcPreErr := typedColumnAdapterScanZeroCopyGranulesWithPreFilterRange(
						&parsed,
						payloadAdapterOpts,
						filterNames,
						filterFields,
						nil,
						nil,
						groupOnlyNames,
						groupOnlyFields,
						nil,
						opts.ZonePredicates,
						groupOnlyNames,
						finalFromPre,
						finalFromPayload,
						keepBlock,
						rowCount,
						nil,
						ws.batch,
						&ws.zcPreBatch,
						&ws.zcBatch,
						&ws.zcPayloadCols,
						blockCache,
						partKey,
						cacheable,
						&ws.preBatchScratch,
						&ws.batchScratch,
						&cancelFlag,
						workerID,
						0,
						0,
						func(wID int, preBatch *ProjectedColumnBatch) (bool, error) {
							if preBatch.Rows == 0 {
								lastMatched = nil
								lastAllMatch = false
								return false, nil
							}
							m, allM, err := opts.FilterGranule(wID, preBatch, selBuf[:0], &lutBuf)
							if err != nil {
								return false, err
							}
							selBuf = m
							lastMatched = m
							lastAllMatch = allM
							return allM || len(m) > 0, nil
						},
						nil,
						nil,
						nil,
						nil,
						nil,
						nil,
						nil,
						payloadBlockVerifier,
						func(_ int, batch *ProjectedColumnBatch) error {
							if batch.Rows == 0 || len(batch.Columns) == 0 {
								return nil
							}
							tallyDictTopKSlice(counts, &partNullCount, &partNonNullRows, &batch.Columns[0], batch.Rows, lastMatched, lastAllMatch, opts.ExcludeNull)
							return nil
						},
					)
					if zcPreRes.used {
						if zcPreErr != nil {
							setErr(zcPreErr)
							return
						}
						if zcPreRes.anyMatched || zcPreRes.rowsScanned > 0 {
							rowsScanned.Add(zcPreRes.rowsScanned)
							visibleRows.Add(zcPreRes.visibleRows)
							granulesScanned.Add(zcPreRes.granulesScanned)
							granulesPruned.Add(zcPreRes.granulesPruned)
							preFilterGranulesPruned.Add(zcPreRes.preFilterGranulesPruned)
							partsScanned.Add(1)
						} else {
							partsPruned.Add(1)
							preFilterPartsPruned.Add(1)
							granulesPruned.Add(int64(granuleCount))
							preFilterGranulesPruned.Add(zcPreRes.preFilterGranulesPruned)
						}
					} else {
						if zcPreErr != nil {
							setErr(zcPreErr)
							return
						}
						if usedLazy && pview.sectionScoped && lc != nil {
							if err := verifyColumnPartProjectedColumnSections(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, unionNames, nil); err != nil {
								setErr(fmt.Errorf("collections: dict topk verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return
							}
						}
						unionBatch.Rows = rowCount
						unionBatch.PartIdx = task.partIdx
						unionBatch.Granules = granuleCount
						unionBatch.Generation = task.typedRef.Ref.Generation
						unionBatch.PartID = task.typedRef.Ref.PartID
						unionBatch.ZonePredicates = ws.batch.ZonePredicates
						unionBatch.AlwaysTrueZoneMask = ws.batch.AlwaysTrueZoneMask
						unionBatch.AlwaysTrueZonePreds = ws.batch.AlwaysTrueZonePreds
						prevAcceptU32 := ws.batchScratch.acceptDictCodesU32
						ws.batchScratch.acceptDictCodesU32 = false
						decRows, _, decErr := typedColumnAdapterDecodeProjectedBatchWithCacheAndSkip(
							part,
							unionNames,
							unionFields,
							nil,
							ws.scanDst,
							&ws.scanColNames,
							keepBlock,
							&unionBatch,
							blockCache,
							partKey,
							cacheable,
							&ws.batchScratch,
						)
						ws.batchScratch.acceptDictCodesU32 = prevAcceptU32
						if decErr != nil {
							setErr(fmt.Errorf("collections: dict topk decode generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, decErr))
							return
						}
						unionBatch.Rows = decRows
						if decRows > 0 && len(unionBatch.Columns) == len(unionNames) {
							filterBatch := unionBatch
							filterBatch.Columns = unionBatch.Columns[:len(filterNames)]
							m, allM, fErr := opts.FilterGranule(workerID, &filterBatch, selBuf[:0], &lutBuf)
							if fErr != nil {
								setErr(fErr)
								return
							}
							selBuf = m
							if allM || len(m) > 0 {
								tallyDictTopKSlice(counts, &partNullCount, &partNonNullRows, &unionBatch.Columns[len(filterNames)], decRows, m, allM, opts.ExcludeNull)
							}
						}
						rowsScanned.Add(int64(decRows))
						visibleRows.Add(int64(decRows))
						granulesScanned.Add(int64(granuleCount))
						partsScanned.Add(1)
					}
				}

				// Exclude empty string ("") count if requested.
				var (
					rawBlock        *typedcolumn.RawDictionaryColumnBlock
					rawChargedBytes int64
					rawHeldBytes    int64
				)
				if opts.ExcludeEmpty && cardinality > 0 {
					if hasEmptyCode {
						if emptyCode >= 0 && uint32(emptyCode) < cardinality {
							partNonNullRows -= int64(counts[emptyCode])
							counts[emptyCode] = 0
						}
					} else if counts[0] > 0 {
						// Legacy part lacking DLEN v1 and not cached: check code 0
						// directly (in any strictly ascending dictionary, "" can
						// only reside at code 0).
						if usedLazy && pview.sectionScoped && lc != nil {
							if err := verifyColumnPartDictionarySectionIfCompact(&ws.rc, task.typedRef.Ref, pview, parsed.image, part, lc, []string{physGroupName}); err != nil {
								setErr(fmt.Errorf("collections: dict topk dict verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return
							}
						}
						rb, rbReserved, rbErr := parsed.image.ExtractDictionaryColumnBlockWithReserve(physGroupName, cardinality, reserveMem, releaseMem)
						if rbErr != nil {
							if errors.Is(rbErr, typedcolumn.ErrDictPointLookupBudgetExceeded) {
								releaseMem(countsBytes)
								triggerFallback()
								return
							}
							setErr(fmt.Errorf("collections: dict topk dict extract generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, rbErr))
							return
						}
						vals, probeBytes, lvErr := rb.LookupValuesByCodesWithReserve([]uint32{0}, true, reserveMem, releaseMem)
						if lvErr != nil {
							rb.Release()
							releaseMem(rbReserved)
							if errors.Is(lvErr, typedcolumn.ErrDictPointLookupBudgetExceeded) {
								releaseMem(countsBytes)
								triggerFallback()
								return
							}
							setErr(fmt.Errorf("collections: dict topk dict lookup generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, lvErr))
							return
						}
						isEmptyCode0 := vals[0] == ""
						releaseMem(probeBytes)
						if isEmptyCode0 {
							partNonNullRows -= int64(counts[0])
							counts[0] = 0
						}
						rbCap := int64(rb.RawBytesLen())
						if partNonNullRows > 0 && rb.Owned && rbCap > 0 {
							if heldRawBytes.Add(rbCap) <= rawHoldBudget {
								rawBlock = rb
								rawChargedBytes = rbReserved
								rawHeldBytes = rbCap
							} else {
								heldRawBytes.Add(-rbCap)
								rb.Release()
								releaseMem(rbReserved)
							}
						} else {
							rb.Release()
							releaseMem(rbReserved)
						}
					}
				}

				if !opts.ExcludeNull && partNullCount > 0 {
					totalNullCount.Add(partNullCount)
				}
				if partNonNullRows > 0 {
					partStates[idx] = &dictTopKPartState{
						partIdx:         task.partIdx,
						ref:             task.typedRef.Ref,
						partKey:         partKey,
						partCacheable:   cacheable,
						physColName:     physGroupName,
						cardinality:     cardinality,
						counts:          counts,
						nonNullRows:     partNonNullRows,
						startedHot:      startedHot,
						dictCached:      startedHot,
						dictVerified:    dictVerified,
						dictSortedKnown: dictSortedKnown,
						dictSorted:      dictSorted,
						rawBlock:        rawBlock,
						rawChargedBytes: rawChargedBytes,
						rawHeldBytes:    rawHeldBytes,
						lc:              lc,
					}
				} else {
					releaseMem(countsBytes)
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return ColumnarDictTopKFreqResult{}, firstErr
	}
	if err := ctx.Err(); err != nil {
		return ColumnarDictTopKFreqResult{}, err
	}
	if fallbackFlag.Load() {
		return ColumnarDictTopKFreqResult{}, nil
	}

	scanStats := ColumnarBatchScanStats{
		RowsScanned:             rowsScanned.Load(),
		VisibleRows:             visibleRows.Load(),
		GranulesScanned:         granulesScanned.Load(),
		GranulesPruned:          granulesPruned.Load(),
		PartsTotal:              int64(totalParts),
		PartsScanned:            partsScanned.Load(),
		PartsPruned:             partsPruned.Load(),
		PreFilterPartsPruned:    preFilterPartsPruned.Load(),
		PreFilterGranulesPruned: preFilterGranulesPruned.Load(),
	}

	activeParts := make([]*dictTopKPartState, 0, len(partStates))
	hotDictParts := 0
	coldDictParts := 0
	var totalActiveDictEntries int64
	for _, ps := range partStates {
		if ps != nil && ps.nonNullRows > 0 {
			activeParts = append(activeParts, ps)
			totalActiveDictEntries += int64(ps.cardinality)
			if ps.startedHot {
				hotDictParts++
			} else {
				coldDictParts++
			}
		}
	}
	if opts.MinDictEntries > 0 && len(activeParts) > 0 && totalActiveDictEntries < int64(opts.MinDictEntries) {
		return ColumnarDictTopKFreqResult{}, nil
	}

	nullTotal := totalNullCount.Load()
	numActive := len(activeParts)
	K := opts.TopK

	// Helper to open & verify a cold part's RawDictionaryColumnBlock on demand.
	// Uncompressed blocks point directly into rc's pinned mmap view (valid
	// until rc.close()); compressed blocks reserve decompression memory BEFORE
	// decompressing and return reservedBytes for the caller to release via
	// releaseMem once rb.Release() is called.
	openPartRawDict := func(rc *columnPhysicalAssetReadCache, ps *dictTopKPartState, rawScratch *[]byte) (rb *typedcolumn.RawDictionaryColumnBlock, freshlyOpened bool, reservedBytes int64, err error) {
		if ps.rawBlock != nil {
			return ps.rawBlock, false, 0, nil
		}
		pview, usedLazy, lazyErr := rc.acquireProjectedMappedView(ps.ref)
		if lazyErr != nil {
			return nil, false, 0, fmt.Errorf("collections: dict topk open dict generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, lazyErr)
		}

		var raw []byte
		if usedLazy {
			raw = pview.raw
		} else {
			var rErr error
			raw, rErr = rc.read(ps.ref, *rawScratch)
			if rErr != nil {
				return nil, false, 0, fmt.Errorf("collections: dict topk read dict generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, rErr)
			}
			*rawScratch = raw
		}
		img, parseErr := typedcolumn.ParseColumnPartImage(raw)
		if parseErr != nil {
			return nil, false, 0, fmt.Errorf("collections: dict topk parse dict image generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, parseErr)
		}
		if usedLazy && pview.sectionScoped {
			lc := ps.lc
			if lc == nil {
				var metaErr error
				lc, metaErr = verifyColumnPartMetadataSections(rc, ps.ref, pview, img, true, allowHeaderMetaCache)
				if metaErr != nil {
					return nil, false, 0, fmt.Errorf("collections: dict topk verify meta generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, metaErr)
				}
			}
			if lc != nil {
				if err := verifyColumnPartDictionarySectionIfCompact(rc, ps.ref, pview, img, nil, lc, []string{ps.physColName}); err != nil {
					return nil, false, 0, fmt.Errorf("collections: dict topk verify dict generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, err)
				}
			}
		}
		rb, reserved, rbErr := img.ExtractDictionaryColumnBlockWithReserve(ps.physColName, ps.cardinality, reserveMem, releaseMem)
		if rbErr != nil {
			if errors.Is(rbErr, typedcolumn.ErrDictPointLookupBudgetExceeded) {
				return nil, false, 0, rbErr
			}
			return nil, false, 0, fmt.Errorf("collections: dict topk extract dict generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, rbErr)
		}
		return rb, true, reserved, nil
	}

	// Helper to resolve a part's dictionary with blockCache-first semantics,
	// single-pass decompression, automatic blockCache population, and strict
	// memory bounding:
	//   1. Returns budgeted local ps.ownedCachedDict or ps.rawBlock if retained.
	//   2. Looks up blockCache on demand without pinning strong unbudgeted
	//      references on ps across phases (so evicted cache entries remain
	//      reclaimable under blockCache's global budget).
	//   3. On a cold miss, decompresses ONCE via openPartRawDict, decodes into a
	//      pointer-free FlatDictionary under a transient MaxMem reservation, and
	//      publishes into blockCache (columnBlockDictModeValuesByCode).
	//   4. If cache admission fails:
	//      - When retainRaw is true, tries to retain the flat dict under BOTH
	//        rawHoldBudget and MaxMem; if that does not fit, discards the flat
	//        dict and preserves the still-open, still-reserved raw block so it
	//        can be used and retained under its own smaller budget.
	//      - When retainRaw is false, keeps the flat dict reservation active
	//        (returned as cachedReserved) until the caller finishes using it.
	ensurePartDict := func(
		getRC lazyReadCacheFn,
		ps *dictTopKPartState,
		rawScratch *[]byte,
		retainRaw bool,
	) (cached *columnBlockCachedDict, cachedReserved int64, rb *typedcolumn.RawDictionaryColumnBlock, freshlyOpened bool, reservedBytes int64, err error) {
		if ps.ownedCachedDict != nil {
			return ps.ownedCachedDict, 0, nil, false, 0, nil
		}
		if ps.rawBlock != nil {
			return nil, 0, ps.rawBlock, false, 0, nil
		}
		if ps.partCacheable && blockCache != nil && blockCache.enabled() && ps.cardinality > 0 {
			blockCache.pruneMu.RLock()
			compactPart := blockCache.internPartKey(ps.partKey)
			colID := blockCache.internCol(ps.physColName)
			cd, okCD := blockCache.getDictCompact(compactPart, colID, columnBlockDictModeValuesByCode)
			blockCache.pruneMu.RUnlock()
			if okCD && cd != nil && cd.count() == int(ps.cardinality) {
				if !ps.dictVerified && readIntegrity == ColumnAssetReadIntegrityCachedVerify {
					rc, rcErr := getRC()
					if rcErr != nil {
						return nil, 0, nil, false, 0, rcErr
					}
					pview, usedLazy, lazyErr := rc.acquireProjectedMappedView(ps.ref)
					if lazyErr != nil {
						return nil, 0, nil, false, 0, fmt.Errorf("collections: dict topk open dict generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, lazyErr)
					}
					if usedLazy && pview.sectionScoped {
						img, parseErr := typedcolumn.ParseColumnPartImage(pview.raw)
						if parseErr != nil {
							return nil, 0, nil, false, 0, fmt.Errorf("collections: dict topk parse dict image generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, parseErr)
						}
						lc := ps.lc
						if lc == nil {
							var metaErr error
							lc, metaErr = verifyColumnPartMetadataSections(rc, ps.ref, pview, img, true, allowHeaderMetaCache)
							if metaErr != nil {
								return nil, 0, nil, false, 0, fmt.Errorf("collections: dict topk verify meta generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, metaErr)
							}
						}
						if lc != nil {
							if vErr := verifyColumnPartDictionarySectionIfCompact(rc, ps.ref, pview, img, nil, lc, []string{ps.physColName}); vErr != nil {
								return nil, 0, nil, false, 0, fmt.Errorf("collections: dict topk verify dict generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, vErr)
							}
						}
					}
					ps.dictVerified = true
				}
				ps.dictCached = true
				return cd, 0, nil, false, 0, nil
			}
		}

		rc, rcErr := getRC()
		if rcErr != nil {
			return nil, 0, nil, false, 0, rcErr
		}
		rb, freshlyOpened, reservedBytes, err = openPartRawDict(rc, ps, rawScratch)
		if err != nil {
			return nil, 0, nil, false, 0, err
		}
		ps.dictVerified = true

		// Promote cold dictionary into blockCache (FlatDictionary) in one pass so
		// Phase 3 uses O(log D) binary search with zero re-decompression and
		// subsequent hot queries achieve 100% blockCache hits.
		if freshlyOpened && ps.partCacheable && blockCache != nil && blockCache.enabled() && ps.cardinality > 0 {
			estFlat := rb.EstimatedFlatBytes()
			if estFlat > 0 && estFlat <= blockCache.maxBytes && reserveMem(estFlat) {
				flat, fallbackVals, decErr := rb.DecodeFlatDictionary(true, true)
				if decErr != nil {
					rb.Release()
					releaseMem(reservedBytes)
					releaseMem(estFlat)
					return nil, 0, nil, false, 0, fmt.Errorf("collections: dict topk decode flat dict generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, decErr)
				}
				utf8State := columnBlockDictUTF8Unknown
				if flat.AllASCII {
					utf8State = columnBlockDictUTF8Valid
				} else if flat.ValidUTF8Known {
					if flat.ValidUTF8 {
						utf8State = columnBlockDictUTF8Valid
					} else {
						utf8State = columnBlockDictUTF8Invalid
					}
				}
				knownSorted := flat.StrictlyAscending || len(fallbackVals) > 0
				cd := newColumnBlockCachedDictFromFlatWithState(flat.Arena, flat.Offsets, flat.AllASCII, utf8State, knownSorted, fallbackVals, nil, nil)
				blockCache.pruneMu.RLock()
				compactPart := blockCache.internPartKey(ps.partKey)
				colID := blockCache.internCol(ps.physColName)
				admitted := blockCache.putDictCompact(compactPart, colID, columnBlockDictModeValuesByCode, cd)
				blockCache.pruneMu.RUnlock()
				blockCache.maybePruneUnusedInterners()
				if admitted {
					// Cache owns cd; release raw scratch and transient decode budget.
					rb.Release()
					releaseMem(reservedBytes)
					releaseMem(estFlat)
					ps.dictCached = true
					return cd, 0, nil, false, 0, nil
				}
				cd.cacheRejected.Store(true)
				if retainRaw {
					// Cache rejected admission: try to retain cd under BOTH
					// rawHoldBudget and MaxMem while keeping it charged.
					if cd.approxBytes > 0 {
						if heldRawBytes.Add(cd.approxBytes) <= rawHoldBudget {
							delta := cd.approxBytes - estFlat
							if delta <= 0 || reserveMem(delta) {
								if delta < 0 {
									releaseMem(-delta)
								}
								rb.Release()
								releaseMem(reservedBytes)
								ps.ownedCachedDict = cd
								ps.rawChargedBytes = cd.approxBytes
								ps.rawHeldBytes = cd.approxBytes
								return cd, 0, nil, false, 0, nil
							}
							heldRawBytes.Add(-cd.approxBytes)
						} else {
							heldRawBytes.Add(-cd.approxBytes)
						}
					}
					// Neither cache nor local flat retention accepted cd: release
					// the flat decode budget and fall back to the still-open,
					// still-reserved raw block (which may fit rawHoldBudget).
					releaseMem(estFlat)
					return nil, 0, rb, freshlyOpened, reservedBytes, nil
				}
				// Transient lookup (!retainRaw): release raw scratch now and keep
				// estFlat charged until the caller finishes reading cd.
				rb.Release()
				releaseMem(reservedBytes)
				return cd, estFlat, nil, false, 0, nil
			}
		}
		return nil, 0, rb, freshlyOpened, reservedBytes, nil
	}

	// Case 0: Zero active non-null parts.
	if numActive == 0 {
		var groups []ColumnarDictTopKGroup
		if nullTotal > 0 {
			groups = []ColumnarDictTopKGroup{{IsNull: true, Count: nullTotal}}
		}
		return ColumnarDictTopKFreqResult{
			Groups:        groups,
			ScanStats:     scanStats,
			Used:          true,
			ActiveParts:   0,
			HotDictParts:  hotDictParts,
			ColdDictParts: coldDictParts,
		}, nil
	}

	// Case 1: Single active part — exact O(dictLen) Top-K with zero cross-part lookup.
	if numActive == 1 {
		if K > maxCandidates {
			return ColumnarDictTopKFreqResult{}, nil
		}
		ps := activeParts[0]
		dictSorted := !ps.dictSortedKnown || ps.dictSorted
		selectedCodes, okSelect := selectSinglePartTopKCodes(ps.counts, K, opts.SecondaryOrder, dictSorted, maxCandidates)
		if !okSelect || len(selectedCodes) > maxCandidates {
			return ColumnarDictTopKFreqResult{}, nil
		}
		var (
			rc1        columnPhysicalAssetReadCache
			rc1Open    bool
			rawScratch []byte
		)
		defer func() {
			if rc1Open {
				_ = rc1.close()
			}
		}()
		getRC1 := func() (*columnPhysicalAssetReadCache, error) {
			if !rc1Open {
				var rcErr error
				rc1, rcErr = newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
				if rcErr != nil {
					return nil, rcErr
				}
				rc1.returnViews = true
				rc1Open = true
			}
			return &rc1, nil
		}
		vals, usedBytes, err := lookupPartCodesWithLazyRC(getRC1, &rawScratch, ensurePartDict, ps, selectedCodes, false, reserveMem, releaseMem, nil, 0)
		if err != nil {
			if errors.Is(err, typedcolumn.ErrDictPointLookupBudgetExceeded) {
				return ColumnarDictTopKFreqResult{}, nil
			}
			return ColumnarDictTopKFreqResult{}, err
		}
		defer releaseMem(usedBytes)
		groups := make([]ColumnarDictTopKGroup, 0, len(selectedCodes)+1)
		for _, code := range selectedCodes {
			groups = append(groups, ColumnarDictTopKGroup{
				Value: vals[code],
				Count: int64(ps.counts[code]),
			})
		}
		if nullTotal > 0 {
			groups = append(groups, ColumnarDictTopKGroup{IsNull: true, Count: nullTotal})
		}
		return ColumnarDictTopKFreqResult{
			Groups:              groups,
			ScanStats:           scanStats,
			Used:                true,
			ActiveParts:         1,
			CandidatesEvaluated: len(selectedCodes),
			HotDictParts:        hotDictParts,
			ColdDictParts:       coldDictParts,
		}, nil
	}

	// Case 2: Multi-part Exact Pigeonhole / Threshold Top-K.
	// Step 2a: Extract top-M seed codes per active part and point-decode in parallel.
	// Strictly bound total seed entries across all active parts by maxCandidates.
	maxSeedPerPart := maxCandidates / numActive
	if maxSeedPerPart < 1 {
		return ColumnarDictTopKFreqResult{}, nil
	}
	seedM := min(max(64, 4*K), maxSeedPerPart)

	p2Workers := min(workers, numActive)
	if p2Workers < 1 {
		p2Workers = 1
	}
	// On cold runs under a bounded MaxMem budget, cap concurrent cold dictionary
	// decompressions so transient per-worker scratch + flat decode buffers fit
	// cleanly inside remaining headroom instead of colliding into fallback.
	// Hot runs (coldDictParts == 0) and generous budgets run at full worker fanout.
	if coldDictParts > 0 && opts.MaxMem > 0 && p2Workers > 1 {
		avail := opts.MaxMem - memUsed.Load()
		var maxCard uint32
		for _, ps := range activeParts {
			if !ps.startedHot && ps.cardinality > maxCard {
				maxCard = ps.cardinality
			}
		}
		estPerColdWorker := int64(maxCard) * 320
		if estPerColdWorker < 1<<20 {
			estPerColdWorker = 1 << 20
		}
		if avail <= 0 {
			p2Workers = 1
		} else if maxConcurrent := int(avail / estPerColdWorker); maxConcurrent < p2Workers {
			if maxConcurrent < 1 {
				maxConcurrent = 1
			}
			p2Workers = maxConcurrent
		}
	}
	var (
		p2Next     atomic.Int64
		p2Err      error
		p2ErrOnce  sync.Once
		p2Cancel   atomic.Bool
		p2Fallback atomic.Bool
		p2WG       sync.WaitGroup
	)
	setP2Err := func(e error) {
		if e != nil {
			p2ErrOnce.Do(func() {
				p2Err = e
				p2Cancel.Store(true)
			})
		}
	}
	triggerP2Fallback := func() {
		p2Fallback.Store(true)
		p2Cancel.Store(true)
	}
	p2WG.Add(p2Workers)
	for w := 0; w < p2Workers; w++ {
		go func() {
			defer p2WG.Done()
			var (
				rc         columnPhysicalAssetReadCache
				rcOpen     bool
				rawScratch []byte
			)
			defer func() {
				if rcOpen {
					_ = rc.close()
				}
			}()
			getRC := func() (*columnPhysicalAssetReadCache, error) {
				if !rcOpen {
					var rcErr error
					rc, rcErr = newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
					if rcErr != nil {
						return nil, rcErr
					}
					rc.returnViews = true
					rcOpen = true
				}
				return &rc, nil
			}
			for {
				if p2Cancel.Load() || ctx.Err() != nil {
					if ctx.Err() != nil {
						setP2Err(ctx.Err())
					}
					return
				}
				i := int(p2Next.Add(1) - 1)
				if i >= numActive {
					return
				}
				ps := activeParts[i]
				seeds, allNonZero := extractTopMCodes(ps.counts, seedM)
				ps.seedCodes = seeds
				ps.allNonZeroSeeded = allNonZero
				if len(seeds) == 0 {
					continue
				}
				metaBytes := int64(len(seeds)) * 48
				if !reserveMem(metaBytes) {
					triggerP2Fallback()
					return
				}
				codes := make([]uint32, len(seeds))
				ps.seedSet = make(map[uint32]struct{}, len(seeds))
				for si, sc := range seeds {
					codes[si] = sc.code
					ps.seedSet[sc.code] = struct{}{}
				}
				vals, _, err := lookupPartCodesWithLazyRC(getRC, &rawScratch, ensurePartDict, ps, codes, true, reserveMem, releaseMem, &heldRawBytes, rawHoldBudget)
				if err != nil {
					if errors.Is(err, typedcolumn.ErrDictPointLookupBudgetExceeded) {
						triggerP2Fallback()
						return
					}
					setP2Err(err)
					return
				}
				ps.knownStrings = make(map[string]uint32, len(vals))
				for _, sc := range seeds {
					ps.knownStrings[vals[sc.code]] = sc.code
				}
			}
		}()
	}
	p2WG.Wait()
	if p2Err != nil {
		return ColumnarDictTopKFreqResult{}, p2Err
	}
	if err := ctx.Err(); err != nil {
		return ColumnarDictTopKFreqResult{}, err
	}
	if p2Fallback.Load() {
		return ColumnarDictTopKFreqResult{}, nil
	}

	// Step 2b: Merge seed counts to compute exact lower bound T_lb and tau.
	partialCap := min(numActive*seedM, maxCandidates)
	partialSumBytes := int64(partialCap) * 48
	if !reserveMem(partialSumBytes) {
		return ColumnarDictTopKFreqResult{}, nil
	}
	defer releaseMem(partialSumBytes)
	partialSums := make(map[string]int64, partialCap)
	allPartsFullySeeded := true
	for _, ps := range activeParts {
		if !ps.allNonZeroSeeded {
			allPartsFullySeeded = false
		}
		for s, code := range ps.knownStrings {
			partialSums[s] += int64(ps.counts[code])
		}
	}

	// Bonus exact exit: every non-zero code in every active part was already
	// decoded in Step 2a, so partialSums holds 100% exact global counts for all
	// distinct strings in the table!
	if allPartsFullySeeded {
		if len(partialSums) > maxCandidates {
			return ColumnarDictTopKFreqResult{}, nil
		}
		groups := make([]ColumnarDictTopKGroup, 0, len(partialSums)+1)
		for s, cnt := range partialSums {
			groups = append(groups, ColumnarDictTopKGroup{Value: s, Count: cnt})
		}
		if nullTotal > 0 {
			groups = append(groups, ColumnarDictTopKGroup{IsNull: true, Count: nullTotal})
		}
		return ColumnarDictTopKFreqResult{
			Groups:              groups,
			ScanStats:           scanStats,
			Used:                true,
			ActiveParts:         numActive,
			CandidatesEvaluated: len(partialSums),
			HotDictParts:        hotDictParts,
			ColdDictParts:       coldDictParts,
		}, nil
	}

	seedCounts := make([]int64, 0, len(partialSums)+1)
	for _, cnt := range partialSums {
		seedCounts = append(seedCounts, cnt)
	}
	if nullTotal > 0 {
		seedCounts = append(seedCounts, nullTotal)
	}
	if len(seedCounts) < K {
		return ColumnarDictTopKFreqResult{}, nil
	}
	// Sort descending to extract the K-th largest guaranteed lower bound T_lb.
	slices.SortFunc(seedCounts, func(a, b int64) int {
		if a > b {
			return -1
		}
		if a < b {
			return 1
		}
		return 0
	})
	tLB := seedCounts[K-1]
	// Require tau = ceil(T_lb / P_active) >= 2 so singletons (count == 1) are
	// strictly pruned.
	if tLB <= int64(numActive) {
		return ColumnarDictTopKFreqResult{}, nil
	}
	tau := (tLB + int64(numActive) - 1) / int64(numActive)
	if tau < 2 {
		return ColumnarDictTopKFreqResult{}, nil
	}
	if tau > math.MaxUint32 {
		// No single uint32 part count can reach tau (impossible since tLB <= sum of part counts).
		return ColumnarDictTopKFreqResult{}, nil
	}
	tauU32 := uint32(tau)

	// Step 2c: Scan per-part counts for every (part, code) with count >= tau.
	totalSurviving := 0
	anyExtra := false
	for _, ps := range activeParts {
		for code, cnt := range ps.counts {
			if cnt >= tauU32 {
				totalSurviving++
				if totalSurviving > maxCandidates {
					return ColumnarDictTopKFreqResult{}, nil
				}
				cU32 := uint32(code)
				if _, already := ps.seedSet[cU32]; !already {
					ps.extraCodes = append(ps.extraCodes, cU32)
					anyExtra = true
				}
			}
		}
	}

	if anyExtra {
		var (
			exNext     atomic.Int64
			exErr      error
			exErrOnce  sync.Once
			exCancel   atomic.Bool
			exFallback atomic.Bool
			exWG       sync.WaitGroup
		)
		setExErr := func(e error) {
			if e != nil {
				exErrOnce.Do(func() {
					exErr = e
					exCancel.Store(true)
				})
			}
		}
		triggerExFallback := func() {
			exFallback.Store(true)
			exCancel.Store(true)
		}
		exWorkers := min(workers, numActive)
		if exWorkers < 1 {
			exWorkers = 1
		}
		exWG.Add(exWorkers)
		for w := 0; w < exWorkers; w++ {
			go func() {
				defer exWG.Done()
				var (
					rc         columnPhysicalAssetReadCache
					rcOpen     bool
					rawScratch []byte
				)
				defer func() {
					if rcOpen {
						_ = rc.close()
					}
				}()
				getRC := func() (*columnPhysicalAssetReadCache, error) {
					if !rcOpen {
						var rcErr error
						rc, rcErr = newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
						if rcErr != nil {
							return nil, rcErr
						}
						rc.returnViews = true
						rcOpen = true
					}
					return &rc, nil
				}
				for {
					if exCancel.Load() || ctx.Err() != nil {
						if ctx.Err() != nil {
							setExErr(ctx.Err())
						}
						return
					}
					i := int(exNext.Add(1) - 1)
					if i >= numActive {
						return
					}
					ps := activeParts[i]
					if len(ps.extraCodes) == 0 {
						continue
					}
					vals, _, err := lookupPartCodesWithLazyRC(getRC, &rawScratch, ensurePartDict, ps, ps.extraCodes, true, reserveMem, releaseMem, &heldRawBytes, rawHoldBudget)
					if err != nil {
						if errors.Is(err, typedcolumn.ErrDictPointLookupBudgetExceeded) {
							triggerExFallback()
							return
						}
						setExErr(err)
						return
					}
					if ps.knownStrings == nil {
						ps.knownStrings = make(map[string]uint32, len(vals))
					}
					for _, c := range ps.extraCodes {
						ps.knownStrings[vals[c]] = c
					}
				}
			}()
		}
		exWG.Wait()
		if exErr != nil {
			return ColumnarDictTopKFreqResult{}, exErr
		}
		if err := ctx.Err(); err != nil {
			return ColumnarDictTopKFreqResult{}, err
		}
		if exFallback.Load() {
			return ColumnarDictTopKFreqResult{}, nil
		}
	}

	// Deduplicate all candidate strings that had count >= tau in >= 1 part.
	candSet := make(map[string]struct{}, min(totalSurviving, maxCandidates))
	for _, ps := range activeParts {
		for s, code := range ps.knownStrings {
			if ps.counts[code] >= tauU32 {
				candSet[s] = struct{}{}
			}
		}
	}
	if len(candSet) > maxCandidates {
		return ColumnarDictTopKFreqResult{}, nil
	}
	candidates := make([]string, 0, len(candSet))
	for s := range candSet {
		candidates = append(candidates, s)
	}
	sort.Strings(candidates)

	// Step 3: Parallel cross-part exact lookup for every candidate string.
	// Once Phase 2 has populated blockCache, all parts hit ps.cachedDict with
	// O(|candidates| log D) binary search and zero decompression, so Phase 3
	// fans out cleanly across all min(workers, numActive) cores.
	p3Workers := min(workers, numActive)
	if p3Workers < 1 {
		p3Workers = 1
	}
	if opts.MaxMem > 0 && p3Workers > 1 {
		var maxColdCard uint32
		remainingCold := 0
		for _, ps := range activeParts {
			if !ps.dictCached && ps.ownedCachedDict == nil && ps.rawBlock == nil {
				remainingCold++
				if ps.cardinality > maxColdCard {
					maxColdCard = ps.cardinality
				}
			}
		}
		if remainingCold > 0 {
			avail := opts.MaxMem - memUsed.Load()
			estPerColdWorker := int64(maxColdCard) * 320
			if estPerColdWorker < 1<<20 {
				estPerColdWorker = 1 << 20
			}
			if avail <= 0 {
				p3Workers = 1
			} else if maxConcurrent := int(avail / estPerColdWorker); maxConcurrent < p3Workers {
				if maxConcurrent < 1 {
					maxConcurrent = 1
				}
				p3Workers = maxConcurrent
			}
		}
	}
	// Accumulate into bounded worker-local totals (O(p3Workers * |candidates|))
	// rather than retaining one vector per active part, charging the totals and
	// per-worker lookup scratch against the unified memory budget.
	// Per-worker cost: totals (8B) + missingIdx (8B) + missingTargets (16B) + lookup codes (4B) = 36B/candidate.
	p3Bytes := int64(len(candidates)) * (8 + int64(p3Workers)*36)
	if !reserveMem(p3Bytes) {
		return ColumnarDictTopKFreqResult{}, nil
	}
	defer releaseMem(p3Bytes)

	workerTotals := make([][]int64, p3Workers)
	for w := 0; w < p3Workers; w++ {
		workerTotals[w] = make([]int64, len(candidates))
	}
	var (
		p3Next     atomic.Int64
		p3Err      error
		p3ErrOnce  sync.Once
		p3Cancel   atomic.Bool
		p3Fallback atomic.Bool
		p3WG       sync.WaitGroup
	)
	setP3Err := func(e error) {
		if e != nil {
			p3ErrOnce.Do(func() {
				p3Err = e
				p3Cancel.Store(true)
			})
		}
	}
	triggerP3Fallback := func() {
		p3Fallback.Store(true)
		p3Cancel.Store(true)
	}
	p3WG.Add(p3Workers)
	for w := 0; w < p3Workers; w++ {
		workerID := w
		go func() {
			defer p3WG.Done()
			var (
				rc             columnPhysicalAssetReadCache
				rcOpen         bool
				rawScratch     []byte
				missingIdx     = make([]int, 0, len(candidates))
				missingTargets = make([]string, 0, len(candidates))
			)
			defer func() {
				if rcOpen {
					_ = rc.close()
				}
			}()
			getRC := func() (*columnPhysicalAssetReadCache, error) {
				if !rcOpen {
					var rcErr error
					rc, rcErr = newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
					if rcErr != nil {
						return nil, rcErr
					}
					rc.returnViews = true
					rcOpen = true
				}
				return &rc, nil
			}
			totals := workerTotals[workerID]
			for {
				if p3Cancel.Load() || ctx.Err() != nil {
					if ctx.Err() != nil {
						setP3Err(ctx.Err())
					}
					return
				}
				i := int(p3Next.Add(1) - 1)
				if i >= numActive {
					return
				}
				ps := activeParts[i]
				missingIdx = missingIdx[:0]
				missingTargets = missingTargets[:0]
				for ci, s := range candidates {
					if code, known := ps.knownStrings[s]; known {
						totals[ci] += int64(ps.counts[code])
					} else {
						missingIdx = append(missingIdx, ci)
						missingTargets = append(missingTargets, s)
					}
				}
				if len(missingTargets) > 0 {
					cd, cdReserved, rb, freshlyOpened, reservedBytes, dErr := ensurePartDict(getRC, ps, &rawScratch, false)
					if dErr != nil {
						if errors.Is(dErr, typedcolumn.ErrDictPointLookupBudgetExceeded) {
							triggerP3Fallback()
							return
						}
						setP3Err(dErr)
						return
					}
					var (
						codes  []int32
						hitHot bool
					)
					if cd != nil {
						codes, hitHot = cachedDictLookupSortedStrings(cd, missingTargets)
						if cdReserved > 0 {
							releaseMem(cdReserved)
						}
					}
					if !hitHot {
						if rb == nil {
							rcPtr, rcErr := getRC()
							if rcErr != nil {
								setP3Err(rcErr)
								return
							}
							var rbErr error
							rb, freshlyOpened, reservedBytes, rbErr = openPartRawDict(rcPtr, ps, &rawScratch)
							if rbErr != nil {
								if errors.Is(rbErr, typedcolumn.ErrDictPointLookupBudgetExceeded) {
									triggerP3Fallback()
									return
								}
								setP3Err(rbErr)
								return
							}
						}
						var lkErr error
						codes, lkErr = rb.LookupCodesBySortedStrings(missingTargets, true)
						if freshlyOpened {
							rb.Release()
							releaseMem(reservedBytes)
						}
						if lkErr != nil {
							setP3Err(fmt.Errorf("collections: dict topk lookup strings generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, lkErr))
							return
						}
					}
					for k, code := range codes {
						if code >= 0 && uint32(code) < ps.cardinality {
							totals[missingIdx[k]] += int64(ps.counts[code])
						}
					}
				}
				ps.releaseRawBlock(releaseMem, &heldRawBytes)
			}
		}()
	}
	p3WG.Wait()
	if p3Err != nil {
		return ColumnarDictTopKFreqResult{}, p3Err
	}
	if err := ctx.Err(); err != nil {
		return ColumnarDictTopKFreqResult{}, err
	}
	if p3Fallback.Load() {
		return ColumnarDictTopKFreqResult{}, nil
	}

	globalCounts := workerTotals[0]
	for w := 1; w < p3Workers; w++ {
		wt := workerTotals[w]
		for ci, v := range wt {
			globalCounts[ci] += v
		}
	}

	// Step 4: Emit every candidate with exact global count >= T_lb (plus NULL if
	// nullTotal >= T_lb). By the Pigeonhole Theorem this set is 100% guaranteed
	// to contain the entire Top-K and every group tied at rank K.
	groups := make([]ColumnarDictTopKGroup, 0, len(candidates)+1)
	for ci, cnt := range globalCounts {
		if cnt >= tLB {
			groups = append(groups, ColumnarDictTopKGroup{
				Value: candidates[ci],
				Count: cnt,
			})
		}
	}
	if nullTotal >= tLB {
		groups = append(groups, ColumnarDictTopKGroup{IsNull: true, Count: nullTotal})
	}
	if len(groups) < K {
		// Defensive guard: mathematically unreachable when dictionaries are
		// consistent; fall back cleanly if ever triggered.
		return ColumnarDictTopKFreqResult{}, nil
	}

	return ColumnarDictTopKFreqResult{
		Groups:              groups,
		ScanStats:           scanStats,
		Used:                true,
		ActiveParts:         numActive,
		CandidatesEvaluated: len(candidates),
		ThresholdTau:        tau,
		LowerBound:          tLB,
		HotDictParts:        hotDictParts,
		ColdDictParts:       coldDictParts,
	}, nil
}

func tallyDictTopKSlice(
	counts []uint32,
	nullCount *int64,
	nonNullRows *int64,
	col *ProjectedColumnSlice,
	rows int,
	matched []int,
	allMatch bool,
	excludeNull bool,
) {
	uDict := uint32(len(counts))
	valid := col.Valid
	missing := col.Missing
	nullable := valid != nil || missing != nil

	if len(col.DictCodesU32) >= rows {
		tallyDictTopKCodes(counts, nullCount, nonNullRows, col.DictCodesU32[:rows], valid, missing, nullable, uDict, rows, matched, allMatch, excludeNull)
		return
	}
	if len(col.DictCodes) >= rows {
		tallyDictTopKCodes(counts, nullCount, nonNullRows, col.DictCodes[:rows], valid, missing, nullable, uDict, rows, matched, allMatch, excludeNull)
		return
	}
	// All-null column with zero dictionary cardinality.
	if !excludeNull {
		if allMatch {
			*nullCount += int64(rows)
		} else {
			*nullCount += int64(len(matched))
		}
	}
}

func tallyDictTopKCodes[C ~uint32 | ~int64](
	counts []uint32,
	nullCount *int64,
	nonNullRows *int64,
	codes []C,
	valid []bool,
	missing []bool,
	nullable bool,
	uDict uint32,
	rows int,
	matched []int,
	allMatch bool,
	excludeNull bool,
) {
	if allMatch {
		if !nullable {
			if rows == 0 {
				return
			}
			var nNull int64
			prev := codes[0]
			var run uint32 = 1
			for _, c := range codes[1:rows] {
				if c == prev {
					run++
					continue
				}
				if uc := uint32(prev); uc < uDict {
					counts[uc] += run
				} else {
					nNull += int64(run)
				}
				prev = c
				run = 1
			}
			if uc := uint32(prev); uc < uDict {
				counts[uc] += run
			} else {
				nNull += int64(run)
			}
			*nonNullRows += int64(rows) - nNull
			if !excludeNull {
				*nullCount += nNull
			}
			return
		}
		var nNull int64
		var nValid int64
		for r := 0; r < rows; r++ {
			if (missing != nil && missing[r]) || (valid != nil && !valid[r]) {
				nNull++
				continue
			}
			if uc := uint32(codes[r]); uc < uDict {
				counts[uc]++
				nValid++
			} else {
				nNull++
			}
		}
		*nonNullRows += nValid
		if !excludeNull {
			*nullCount += nNull
		}
		return
	}

	if len(matched) == 0 {
		return
	}
	if !nullable {
		var nNull int64
		prev := codes[matched[0]]
		var run uint32 = 1
		for _, r := range matched[1:] {
			c := codes[r]
			if c == prev {
				run++
				continue
			}
			if uc := uint32(prev); uc < uDict {
				counts[uc] += run
			} else {
				nNull += int64(run)
			}
			prev = c
			run = 1
		}
		if uc := uint32(prev); uc < uDict {
			counts[uc] += run
		} else {
			nNull += int64(run)
		}
		*nonNullRows += int64(len(matched)) - nNull
		if !excludeNull {
			*nullCount += nNull
		}
		return
	}
	var nNull int64
	var nValid int64
	for _, r := range matched {
		if (missing != nil && missing[r]) || (valid != nil && !valid[r]) {
			nNull++
			continue
		}
		if uc := uint32(codes[r]); uc < uDict {
			counts[uc]++
			nValid++
		} else {
			nNull++
		}
	}
	*nonNullRows += nValid
	if !excludeNull {
		*nullCount += nNull
	}
}

func extractTopMCodes(counts []uint32, m int) ([]dictTopKCodeCount, bool) {
	if m <= 0 || len(counts) == 0 {
		return nil, true
	}
	h := make(dictTopKMinHeap, 0, min(m, len(counts)))
	nonZero := 0
	for code, cnt := range counts {
		if cnt == 0 {
			continue
		}
		nonZero++
		if len(h) < m {
			heap.Push(&h, dictTopKCodeCount{code: uint32(code), count: cnt})
			continue
		}
		if cnt > h[0].count {
			h[0] = dictTopKCodeCount{code: uint32(code), count: cnt}
			heap.Fix(&h, 0)
		}
	}
	return h, nonZero <= m
}

func selectSinglePartTopKCodes(
	counts []uint32,
	k int,
	secOrder ColumnarDictTopKSecondaryOrder,
	dictSorted bool,
	maxCandidates int,
) ([]uint32, bool) {
	top, allNonZero := extractTopMCodes(counts, k)
	if len(top) == 0 {
		return nil, true
	}
	if allNonZero || len(top) < k || secOrder == ColumnarDictTopKSecondaryNone {
		out := make([]uint32, len(top))
		for i, item := range top {
			out[i] = item.code
		}
		return out, true
	}
	// Exact tie-breaking at boundary count cK = top[0].count (min-heap root).
	cK := top[0].count
	var strictlyGT []uint32
	tiedCount := 0
	for code, cnt := range counts {
		if cnt > cK {
			strictlyGT = append(strictlyGT, uint32(code))
		} else if cnt == cK {
			tiedCount++
		}
	}
	if len(strictlyGT)+tiedCount <= maxCandidates {
		out := make([]uint32, 0, len(strictlyGT)+tiedCount)
		out = append(out, strictlyGT...)
		for code, cnt := range counts {
			if cnt == cK {
				out = append(out, uint32(code))
			}
		}
		return out, true
	}
	if !dictSorted {
		return nil, false
	}
	// For direct col ASC / col DESC on a strictly ascending dictionary, code
	// order equals string order, so we only need the first/last needTied codes!
	needTied := k - len(strictlyGT)
	if needTied <= 0 {
		return strictlyGT, true
	}
	switch secOrder {
	case ColumnarDictTopKSecondaryColAsc:
		out := make([]uint32, 0, k)
		out = append(out, strictlyGT...)
		for code := 0; code < len(counts) && len(out) < k; code++ {
			if counts[code] == cK {
				out = append(out, uint32(code))
			}
		}
		return out, true
	case ColumnarDictTopKSecondaryColDesc:
		out := make([]uint32, 0, k)
		out = append(out, strictlyGT...)
		for code := len(counts) - 1; code >= 0 && len(out) < k; code-- {
			if counts[code] == cK {
				out = append(out, uint32(code))
			}
		}
		return out, true
	default:
		return nil, false
	}
}

type lazyReadCacheFn func() (*columnPhysicalAssetReadCache, error)

type ensurePartDictFn func(
	getRC lazyReadCacheFn,
	ps *dictTopKPartState,
	rawScratch *[]byte,
	retainRaw bool,
) (cached *columnBlockCachedDict, cachedReserved int64, rb *typedcolumn.RawDictionaryColumnBlock, freshlyOpened bool, reservedBytes int64, err error)

func lookupPartCodesFromCachedDict(
	cd *columnBlockCachedDict,
	codes []uint32,
	reserveMem func(int64) bool,
	releaseMem func(int64),
) (map[uint32]string, int64, bool, error) {
	const perEntryOverhead = 48
	baseBytes := int64(len(codes)) * perEntryOverhead
	var reserved int64
	if reserveMem != nil && !reserveMem(baseBytes) {
		return nil, 0, false, typedcolumn.ErrDictPointLookupBudgetExceeded
	}
	reserved += baseBytes
	out := make(map[uint32]string, len(codes))
	for _, c := range codes {
		s, ok := cachedDictValueAtCode(cd, c)
		if !ok {
			if releaseMem != nil {
				releaseMem(reserved)
			}
			return nil, 0, false, nil
		}
		sLen := int64(len(s))
		if reserveMem != nil && !reserveMem(sLen) {
			if releaseMem != nil {
				releaseMem(reserved)
			}
			return nil, 0, false, typedcolumn.ErrDictPointLookupBudgetExceeded
		}
		reserved += sLen
		out[c] = s
	}
	return out, reserved, true, nil
}

func lookupPartCodesWithLazyRC(
	getRC lazyReadCacheFn,
	rawScratch *[]byte,
	ensurePartDict ensurePartDictFn,
	ps *dictTopKPartState,
	codes []uint32,
	retainRaw bool,
	reserveMem func(int64) bool,
	releaseMem func(int64),
	heldRawBytes *atomic.Int64,
	rawHoldBudget int64,
) (map[uint32]string, int64, error) {
	if len(codes) == 0 {
		return nil, 0, nil
	}
	cd, cdReserved, rb, freshlyOpened, reservedRaw, err := ensurePartDict(getRC, ps, rawScratch, retainRaw)
	if err != nil {
		return nil, 0, err
	}
	if cd != nil {
		out, usedBytes, ok, cErr := lookupPartCodesFromCachedDict(cd, codes, reserveMem, releaseMem)
		if cdReserved > 0 && releaseMem != nil {
			releaseMem(cdReserved)
		}
		if cErr != nil {
			return nil, 0, cErr
		}
		if ok {
			return out, usedBytes, nil
		}
		return nil, 0, fmt.Errorf("collections: dict topk cached lookup code out of range generation=%d part_id=%d", ps.ref.Generation, ps.ref.PartID)
	}
	vals, usedBytes, err := rb.LookupValuesByCodesWithReserve(codes, true, reserveMem, releaseMem)
	if err != nil {
		if freshlyOpened {
			rb.Release()
			if releaseMem != nil {
				releaseMem(reservedRaw)
			}
		}
		if errors.Is(err, typedcolumn.ErrDictPointLookupBudgetExceeded) {
			return nil, 0, err
		}
		return nil, 0, fmt.Errorf("collections: dict topk lookup codes generation=%d part_id=%d: %w", ps.ref.Generation, ps.ref.PartID, err)
	}
	if freshlyOpened {
		rbCap := int64(rb.RawBytesLen())
		if retainRaw && rb.Owned && heldRawBytes != nil && rbCap > 0 {
			if heldRawBytes.Add(rbCap) <= rawHoldBudget {
				ps.rawBlock = rb
				ps.rawChargedBytes = reservedRaw
				ps.rawHeldBytes = rbCap
			} else {
				heldRawBytes.Add(-rbCap)
				rb.Release()
				if releaseMem != nil {
					releaseMem(reservedRaw)
				}
			}
		} else {
			rb.Release()
			if releaseMem != nil {
				releaseMem(reservedRaw)
			}
		}
	}
	return vals, usedBytes, nil
}

// checkDictTopKMinEntriesMetadataOnly inspects only part descriptors/headers
// (zero row-code block reads) to determine whether the sum of groupColName's
// dictionary cardinalities across tasks can reach minEntries. It stops as soon
// as the threshold is met (typically on part 0 for high-cardinality columns).
func checkDictTopKMinEntriesMetadataOnly(
	ctx context.Context,
	view columnPhysicalScanSnapshotView,
	readIntegrity ColumnAssetReadIntegrity,
	tasks []projectedScanPartTask,
	groupColName string,
	adapterOpts typedColumnAdapterOptions,
	schemaCtx *typedColumnAdapterProjectedSchemaContext,
	allowHeaderMetaCache bool,
	cleanRootDir string,
	minEntries int64,
) (bool, error) {
	if minEntries <= 0 || len(tasks) == 0 {
		return true, nil
	}
	rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
	if err != nil {
		return false, err
	}
	rc.returnViews = true
	if columnProjectedScanForceReadAtFallback.Load() {
		rc.forceReadAtFallback = true
	}
	defer func() { _ = rc.close() }()

	var (
		rawScratch []byte
		reusePart  typedColumnAdapterPart
		sumCard    int64
	)
	for _, task := range tasks {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		_, partCacheable := columnBlockPartKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
		metaCacheable := allowHeaderMetaCache && partCacheable

		pview, usedLazy, lazyErr := rc.acquireProjectedMappedView(task.typedRef.Ref)
		if lazyErr != nil {
			return false, fmt.Errorf("collections: dict topk meta check read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, lazyErr)
		}
		var raw []byte
		if usedLazy {
			raw = pview.raw
			if pview.sectionScoped {
				var (
					hk    columnPartHeaderCacheKey
					hasHK bool
					lc    *columnPartLayoutChecksums
				)
				if metaCacheable {
					hk, hasHK = columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
					if hasHK && columnAssetVerifiedSectionCacheContains(rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0) {
						if cachedLC, ok := globalColumnPartHeaderCache.getLayoutChecksums(hk); ok {
							lc = cachedLC
						}
					}
				}
				if lc == nil {
					hdrImg, parseErr := typedcolumn.ParseColumnPartImage(raw)
					if parseErr != nil {
						return false, fmt.Errorf("collections: dict topk meta check parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr)
					}
					var metaErr error
					lc, metaErr = verifyColumnPartMetadataSections(&rc, task.typedRef.Ref, pview, hdrImg, true, metaCacheable)
					if metaErr != nil {
						return false, fmt.Errorf("collections: dict topk meta check verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, metaErr)
					}
					if hasHK {
						globalColumnPartHeaderCache.putHeader(hk, hdrImg)
						if lc != nil {
							lc = globalColumnPartHeaderCache.putLayoutChecksums(hk, lc)
						}
					}
				}
				if lc != nil {
					if err := verifyColumnPartSectionChecksum(&rc, task.typedRef.Ref, pview, "descriptor", lc.Descriptor); err != nil {
						return false, fmt.Errorf("collections: dict topk meta check verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err)
					}
				}
			}
		} else {
			var readErr error
			raw, readErr = rc.read(task.typedRef.Ref, rawScratch)
			if readErr != nil {
				return false, fmt.Errorf("collections: dict topk meta check read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, readErr)
			}
			rawScratch = raw
		}

		parsed, parseErr := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(
			adapterOpts,
			schemaCtx,
			view.ColumnAssetRootDir,
			task.typedRef.Ref,
			raw,
			false,
			metaCacheable,
			&reusePart,
		)
		if parseErr != nil {
			return false, fmt.Errorf("collections: dict topk meta check parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr)
		}
		part := parsed.part
		if parsed.rowCount == 0 || !part.hasPhysicalColumn(groupColName) {
			continue
		}
		groupIdx, ok := part.colIndex[groupColName]
		if !ok || groupIdx < 0 || groupIdx >= len(part.Columns) {
			continue
		}
		physName := part.columnByIndex(groupIdx).Definition.Name
		partCol, ok := part.Part.Columns[physName]
		if !ok || partCol.Definition.Type != typedcolumn.ColumnTypeLowCardinalityCode {
			continue
		}
		sumCard += int64(partCol.Definition.Cardinality)
		if sumCard >= minEntries {
			return true, nil
		}
	}
	return sumCard >= minEntries, nil
}
