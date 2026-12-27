package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"treedb.dev/internal/typedcolumn"
)

// ErrColumnPartNotFound is returned by FetchProjectedColumnRows when a
// requested (Generation, PartID) typed_column_part is no longer present in the
// active collection manifest (for example, after a concurrent compaction).
var ErrColumnPartNotFound = errors.New("collections: typed column part not found in active manifest")

// ErrColumnRowFetchMemoryLimitExceeded is returned by FetchProjectedColumnRows
// when retained materialized column buffers exceed ColumnarRowFetchOptions.MaxMemoryBytes.
var ErrColumnRowFetchMemoryLimitExceeded = errors.New("collections: targeted column row fetch exceeded memory limit")

// ColumnarPartRowRequest specifies the physical row indices to materialize from
// a single typed_column_part identified by (Generation, PartID).
type ColumnarPartRowRequest struct {
	Generation uint64
	PartID     uint64
	Rows       []int
}

// ColumnarPartRowBatch holds the materialized column slices for a single
// ColumnarPartRowRequest, aligned 1:1 with the caller's request.Rows slice.
// All returned slices and strings are owned copies safe to retain after
// FetchProjectedColumnRows returns.
type ColumnarPartRowBatch struct {
	Generation uint64
	PartID     uint64
	Rows       int
	Columns    []ProjectedColumnSlice
}

// ColumnarRowFetchOptions controls targeted multi-column row materialization.
type ColumnarRowFetchOptions struct {
	ReadIntegrity  ColumnAssetReadIntegrity
	MaxMemoryBytes int64
	Workers        int
}

// ColumnarRowFetchStats summarizes a completed targeted multi-column row fetch.
type ColumnarRowFetchStats struct {
	PartsFetched    int64
	RowsFetched     int64
	GranulesDecoded int64
	BytesAllocated  int64
}

type columnarPartKey struct {
	generation uint64
	partID     uint64
}

// FetchProjectedColumnRows materializes only the requested columns for the
// requested (Generation, PartID, rowIdx) coordinates directly from
// typed_column_part assets, decoding only the granules/blocks that cover the
// requested rows.
func (c *Collection) FetchProjectedColumnRows(
	ctx context.Context,
	columnNames []string,
	requests []ColumnarPartRowRequest,
	opts ColumnarRowFetchOptions,
) ([]ColumnarPartRowBatch, ColumnarRowFetchStats, error) {
	if c == nil {
		return nil, ColumnarRowFetchStats{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, ColumnarRowFetchStats{}, err
	}
	if len(requests) == 0 {
		return nil, ColumnarRowFetchStats{}, nil
	}
	if len(columnNames) == 0 {
		out := make([]ColumnarPartRowBatch, len(requests))
		for i, req := range requests {
			out[i] = ColumnarPartRowBatch{
				Generation: req.Generation,
				PartID:     req.PartID,
				Rows:       len(req.Rows),
			}
		}
		return out, ColumnarRowFetchStats{}, nil
	}
	if c.RLSEnabled() {
		_, _, bypass, err := c.ResolveRLSPrincipal(ctx)
		if err != nil {
			return nil, ColumnarRowFetchStats{}, err
		}
		if !bypass {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: targeted column row fetch is disabled when RLS is enforced", ErrColumnQueryPlanUnsupported)
		}
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
		}
		return nil, ColumnarRowFetchStats{}, err
	}
	if !view.ColumnStoreEnabled {
		return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: typed storage not enabled", ErrColumnQueryPlanUnsupported)
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnPartNotFound)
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
	resolvedNames := make([]string, len(columnNames))
	resolvedFields := make([]TypedStorageField, len(columnNames))
	dictModes := make(map[string]typedColumnAdapterDictionaryMode, len(columnNames))
	for i, name := range columnNames {
		f, ok := fieldByName[name]
		if !ok {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: column %q not declared in typed storage", ErrColumnQueryPlanUnsupported, name)
		}
		if !ColumnarProjectedScanSupportsType(f.ValueType) {
			return nil, ColumnarRowFetchStats{}, fmt.Errorf("%w: column %q value_type %q unsupported for columnar projection", ErrColumnQueryPlanUnsupported, name, f.ValueType)
		}
		colName := f.Name
		if colName == "" {
			colName = f.Path
		}
		resolvedNames[i] = colName
		resolvedFields[i] = f
		if projectedColumnKindForValueType(f.ValueType) == ProjectedColumnString {
			dictModes[colName] = typedColumnAdapterDictionaryMode{ValuesByCode: true}
		}
	}

	typedRefByKey := make(map[columnarPartKey]columnManifestAssetRefForScan, len(view.TypedColumnPartRefs))
	for _, ref := range view.TypedColumnPartRefs {
		typedRefByKey[columnarPartKey{
			generation: ref.Ref.Generation,
			partID:     ref.Ref.PartID,
		}] = ref
	}

	readIntegrity := opts.ReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityCachedVerify
	}

	evolutionCfg := columnPhysicalScanEvolutionConfig(view)
	adapterOpts := typedColumnAdapterOptions{
		Fields:                fields,
		SchemaVersion:         uint32(view.FullConfig.SchemaHash),
		DictionaryModes:       dictModes,
		AllowSchemaEvolution:  evolutionCfg != nil,
		SchemaEvolutionConfig: evolutionCfg,
	}
	schemaCtx, err := newTypedColumnAdapterProjectedSchemaContext(adapterOpts)
	if err != nil {
		return nil, ColumnarRowFetchStats{}, err
	}

	blockCache := activeColumnBlockCache()
	allowMetaCache := readIntegrity != ColumnAssetReadIntegrityVerify &&
		readIntegrity != ColumnAssetReadIntegritySkipChecksums &&
		view.ColumnAssetRootDir != ""
	allowBlockCache := blockCache != nil && blockCache.enabled() && allowMetaCache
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
	reqWorkers := workers
	if reqWorkers > len(requests) {
		reqWorkers = len(requests)
	}
	colWorkers := 1
	if len(resolvedNames) >= 16 && workers > 1 {
		colWorkers = workers / reqWorkers
		if colWorkers < 1 {
			colWorkers = 1
		}
		if colWorkers > len(resolvedNames) {
			colWorkers = len(resolvedNames)
		}
	}

	out := make([]ColumnarPartRowBatch, len(requests))
	var (
		retainedBytes   atomic.Int64
		partsFetched    atomic.Int64
		rowsFetched     atomic.Int64
		granulesDecoded atomic.Int64
		firstErr        error
		errOnce         sync.Once
		cancelFlag      atomic.Bool
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}
	chargeMem := func(delta int64) error {
		if delta <= 0 {
			return nil
		}
		total := retainedBytes.Add(delta)
		if opts.MaxMemoryBytes > 0 && total > opts.MaxMemoryBytes {
			return ErrColumnRowFetchMemoryLimitExceeded
		}
		return nil
	}

	processRequest := func(reqIdx int, rc *columnPhysicalAssetReadCache, rawScratch *[]byte, reusePart *typedColumnAdapterPart) bool {
		if cancelFlag.Load() || ctx.Err() != nil {
			if ctx.Err() != nil {
				setErr(ctx.Err())
			}
			return false
		}
		req := requests[reqIdx]
		if len(req.Rows) == 0 {
			out[reqIdx] = ColumnarPartRowBatch{
				Generation: req.Generation,
				PartID:     req.PartID,
				Rows:       0,
				Columns:    make([]ProjectedColumnSlice, len(resolvedNames)),
			}
			return true
		}

		typedRef, ok := typedRefByKey[columnarPartKey{
			generation: req.Generation,
			partID:     req.PartID,
		}]
		if !ok {
			setErr(fmt.Errorf("%w: generation=%d part_id=%d", ErrColumnPartNotFound, req.Generation, req.PartID))
			return false
		}

		raw, err := rc.read(typedRef.Ref, *rawScratch)
		if err != nil {
			setErr(fmt.Errorf("collections: targeted row fetch read generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
			return false
		}
		*rawScratch = raw

		partKey, partCacheable := columnBlockPartKeyForCleanRoot(cleanRootDir, typedRef.Ref)
		metaCacheable := allowMetaCache && partCacheable
		cacheable := allowBlockCache && partCacheable

		parsed, err := typedColumnAdapterParseProjectedPartMetadataCachedWithSchema(
			adapterOpts,
			schemaCtx,
			view.ColumnAssetRootDir,
			typedRef.Ref,
			raw,
			false,
			metaCacheable,
			reusePart,
		)
		if err != nil {
			setErr(fmt.Errorf("collections: targeted row fetch parse generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
			return false
		}
		if parsed.part.isPreEvolution() {
			for _, name := range resolvedNames {
				if !parsed.part.hasPhysicalColumn(name) {
					setErr(fmt.Errorf("%w: pre-evolution typed_column_part missing column %q", ErrColumnQueryPlanUnsupported, name))
					return false
				}
			}
		}
		if len(dictModes) > 0 {
			if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, blockCache, partKey, cacheable); err != nil {
				setErr(fmt.Errorf("collections: targeted row fetch dictionaries generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
				return false
			}
		}
		part, rowCount := parsed.part, parsed.rowCount

		sortedRows, remap, err := normalizeRequestedPartRows(req.Rows, rowCount)
		if err != nil {
			setErr(fmt.Errorf("collections: targeted row fetch generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
			return false
		}

		// Determine if any requested column requires attached block payloads
		// (i.e., cannot be served by the block-cacheable granule path). If so,
		// attach once on this goroutine before any parallel column decode.
		needAttach := !cacheable
		if !needAttach {
			for i, name := range resolvedNames {
				if !isBlockCacheableRowFetchColumn(part, name, resolvedFields[i]) {
					needAttach = true
					break
				}
			}
		}
		if needAttach && part.detachedPayloads {
			if err := part.ensureAttachedColumnPart(); err != nil {
				setErr(fmt.Errorf("collections: targeted row fetch attach generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
				return false
			}
		}

		cols, partGranules, err := decodeTypedColumnSelectedRowsParallel(
			ctx,
			part,
			resolvedNames,
			resolvedFields,
			sortedRows,
			remap,
			blockCache,
			partKey,
			cacheable,
			colWorkers,
			&cancelFlag,
			chargeMem,
		)
		if err != nil {
			if errors.Is(err, ErrColumnRowFetchMemoryLimitExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				setErr(err)
			} else {
				setErr(fmt.Errorf("collections: targeted row fetch decode generation=%d part_id=%d: %w", req.Generation, req.PartID, err))
			}
			return false
		}

		out[reqIdx] = ColumnarPartRowBatch{
			Generation: req.Generation,
			PartID:     req.PartID,
			Rows:       len(req.Rows),
			Columns:    cols,
		}
		partsFetched.Add(1)
		rowsFetched.Add(int64(len(req.Rows)))
		granulesDecoded.Add(int64(partGranules))
		return true
	}

	if reqWorkers == 1 {
		rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
		if err != nil {
			return nil, ColumnarRowFetchStats{}, err
		}
		rc.returnViews = true
		defer func() { _ = rc.close() }()
		var rawScratch []byte
		var reusePart typedColumnAdapterPart
		for reqIdx := range requests {
			if !processRequest(reqIdx, &rc, &rawScratch, &reusePart) {
				break
			}
		}
	} else {
		var nextReq atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < reqWorkers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rc, err := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
				if err != nil {
					setErr(err)
					return
				}
				rc.returnViews = true
				defer func() { _ = rc.close() }()
				var rawScratch []byte
				var reusePart typedColumnAdapterPart
				for {
					if cancelFlag.Load() || ctx.Err() != nil {
						if ctx.Err() != nil {
							setErr(ctx.Err())
						}
						return
					}
					reqIdx := int(nextReq.Add(1) - 1)
					if reqIdx >= len(requests) {
						return
					}
					if !processRequest(reqIdx, &rc, &rawScratch, &reusePart) {
						return
					}
				}
			}()
		}
		wg.Wait()
	}

	stats := ColumnarRowFetchStats{
		PartsFetched:    partsFetched.Load(),
		RowsFetched:     rowsFetched.Load(),
		GranulesDecoded: granulesDecoded.Load(),
		BytesAllocated:  retainedBytes.Load(),
	}
	if firstErr != nil {
		return nil, stats, firstErr
	}
	return out, stats, nil
}

// normalizeRequestedPartRows validates row indices against rowCount and returns
// strictly increasing unique row indices. If reqRows is already strictly
// increasing, remap is nil and sortedRows aliases reqRows. Otherwise remap[i]
// gives the index in sortedRows corresponding to reqRows[i].
func normalizeRequestedPartRows(reqRows []int, rowCount int) (sortedRows []int, remap []int, err error) {
	strictlyInc := true
	prev := -1
	for i, r := range reqRows {
		if r < 0 || r >= rowCount {
			return nil, nil, fmt.Errorf("row[%d]=%d outside part rows=%d", i, r, rowCount)
		}
		if r <= prev {
			strictlyInc = false
		}
		prev = r
	}
	if strictlyInc {
		return reqRows, nil, nil
	}

	type rowPos struct {
		row int
		pos int
	}
	pairs := make([]rowPos, len(reqRows))
	for i, r := range reqRows {
		pairs[i] = rowPos{row: r, pos: i}
	}
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].row != pairs[j].row {
			return pairs[i].row < pairs[j].row
		}
		return pairs[i].pos < pairs[j].pos
	})
	sortedRows = make([]int, 0, len(reqRows))
	remap = make([]int, len(reqRows))
	for _, p := range pairs {
		if len(sortedRows) == 0 || sortedRows[len(sortedRows)-1] != p.row {
			sortedRows = append(sortedRows, p.row)
		}
		remap[p.pos] = len(sortedRows) - 1
	}
	return sortedRows, remap, nil
}

func adapterColumnHasDictValues(col typedColumnAdapterColumn) bool {
	return (col.cachedProjectedDict != nil && col.cachedProjectedDict.count() > 0) || len(col.DictionaryValuesByCode) > 0
}

func adapterColumnDictValueAt(col typedColumnAdapterColumn, code int64) (string, bool) {
	if code < 0 {
		return "", false
	}
	if col.cachedProjectedDict != nil {
		return col.cachedProjectedDict.valueAt(int(code))
	}
	if int(code) < len(col.DictionaryValuesByCode) {
		return col.DictionaryValuesByCode[code], true
	}
	return "", false
}

func isBlockCacheableRowFetchColumn(part *typedColumnAdapterPart, name string, field TypedStorageField) bool {
	if part == nil || part.Part == nil {
		return false
	}
	col, ok := part.columnByName(name)
	if !ok {
		return false
	}
	partCol, ok := part.Part.Columns[col.Definition.Name]
	if !ok {
		return false
	}
	allowNativeFloatPCO := !field.Nullable &&
		((field.ValueType == ColumnStoreValueFloat32 && col.Definition.Type == typedcolumn.ColumnTypeFloat32) ||
			(field.ValueType == ColumnStoreValueDouble && col.Definition.Type == typedcolumn.ColumnTypeFloat64))
	for _, blk := range partCol.Blocks {
		if !allowNativeFloatPCO && (blk.Descriptor.Encoding == typedcolumn.EncodingPCO || blk.Granule.Encoding == typedcolumn.EncodingPCO) {
			return false
		}
		if blk.Descriptor.Encoding != partCol.Definition.Encoding || blk.Granule.Encoding != partCol.Definition.Encoding {
			return false
		}
	}
	if !field.Nullable {
		switch field.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueBool:
			return true
		case ColumnStoreValueDouble:
			return col.Definition.Type == typedcolumn.ColumnTypeInt64 ||
				(col.Definition.Type == typedcolumn.ColumnTypeFloat64 && isTypedColumnNativeFloat64Encoding(col.Definition.Encoding))
		case ColumnStoreValueFloat32:
			return col.Definition.Type == typedcolumn.ColumnTypeInt64 ||
				(col.Definition.Type == typedcolumn.ColumnTypeFloat32 && isTypedColumnNativeFloat32Encoding(col.Definition.Encoding))
		case ColumnStoreValueString:
			return field.Dictionary && isTypedColumnLowCardinalityCodeEncoding(col.Definition.Encoding) && adapterColumnHasDictValues(col)
		default:
			return false
		}
	}
	if partCol.Definition.Encoding != typedcolumn.EncodingNullableInt64 {
		return false
	}
	switch field.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueDouble, ColumnStoreValueFloat32, ColumnStoreValueBool:
		return true
	case ColumnStoreValueString:
		return field.Dictionary && adapterColumnHasDictValues(col)
	default:
		return false
	}
}

func decodeSelectedColumnFromBlockCache(
	part *typedColumnAdapterPart,
	blockCache *columnBlockCache,
	partKey columnBlockPartKey,
	name string,
	field TypedStorageField,
	sortedRows []int,
	scratch *typedColumnProjectedBatchScratch,
	chargeMem func(int64) error,
) (ProjectedColumnSlice, int, bool, error) {
	if blockCache == nil || !blockCache.enabled() {
		return ProjectedColumnSlice{}, 0, false, nil
	}
	col, ok := part.columnByName(name)
	if !ok {
		return ProjectedColumnSlice{}, 0, false, fmt.Errorf("missing column %q", name)
	}
	partCol, ok := part.Part.Columns[col.Definition.Name]
	if !ok {
		return ProjectedColumnSlice{}, 0, false, fmt.Errorf("missing column %q", name)
	}

	nRows := len(sortedRows)
	dst := ProjectedColumnSlice{
		Name: name,
		Kind: projectedColumnKindForValueType(field.ValueType),
	}

	var (
		ints     []int64
		flts     []float64
		bools    []bool
		strs     []string
		valid    []bool
		missing  []bool
		allValid = true
		anyMiss  = false
	)
	switch field.ValueType {
	case ColumnStoreValueInt64:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		ints = make([]int64, nRows)
	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		flts = make([]float64, nRows)
	case ColumnStoreValueBool:
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		bools = make([]bool, nRows)
	case ColumnStoreValueString:
		if !field.Dictionary || !adapterColumnHasDictValues(col) {
			return ProjectedColumnSlice{}, 0, false, nil
		}
		if err := chargeMem(int64(nRows) * 16); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		strs = make([]string, nRows)
	default:
		return ProjectedColumnSlice{}, 0, false, nil
	}
	if field.Nullable {
		valid = make([]bool, nRows)
		missing = make([]bool, nRows)
	}

	blockCache.pruneMu.RLock()
	compactPart := blockCache.internPartKey(partKey)
	partHash := hashColumnBlockPartPrefix(compactPart)
	colID := blockCache.internCol(col.Definition.Name)
	defer blockCache.pruneMu.RUnlock()

	rowPos := 0
	granules := 0
	for blockIdx := range partCol.Blocks {
		block := &partCol.Blocks[blockIdx]
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < nRows && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: row %d before column %q block %d first row %d", sortedRows[rowPos], col.Definition.Name, blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}

		gKey := columnBlockCompactKey{
			part:       compactPart,
			colID:      colID,
			granuleIdx: int32(blockIdx),
			kind:       columnBlockCacheKindGranule,
		}
		cg, hit := blockCache.getGranuleCompactWithPartHash(partHash, gKey)
		if !hit {
			var err error
			cg, err = typedColumnAdapterDecodeGranuleMiss(part, blockCache, gKey, &col, &partCol, blockIdx, block, scratch)
			if err != nil {
				return ProjectedColumnSlice{}, 0, false, err
			}
			if cg == nil {
				return ProjectedColumnSlice{}, 0, false, nil
			}
		}
		if cg.rows != block.Descriptor.RowCount {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: cached granule column %q block %d rows=%d want %d", col.Definition.Name, blockIdx, cg.rows, block.Descriptor.RowCount)
		}

		if !field.Nullable {
			switch field.ValueType {
			case ColumnStoreValueInt64:
				for k := start; k < rowPos; k++ {
					ints[k] = cg.int64At(sortedRows[k] - first)
				}
			case ColumnStoreValueDouble, ColumnStoreValueFloat32:
				for k := start; k < rowPos; k++ {
					flts[k] = cg.float64s[sortedRows[k]-first]
				}
			case ColumnStoreValueBool:
				for k := start; k < rowPos; k++ {
					bools[k] = cg.bools[sortedRows[k]-first]
				}
			case ColumnStoreValueString:
				for k := start; k < rowPos; k++ {
					code := cg.int64At(sortedRows[k] - first)
					if s, ok := adapterColumnDictValueAt(col, code); ok {
						if err := chargeMem(int64(len(s))); err != nil {
							return ProjectedColumnSlice{}, 0, false, err
						}
						strs[k] = strings.Clone(s)
						if valid != nil {
							valid[k] = true
						}
					} else if valid == nil {
						if err := chargeMem(int64(nRows)); err != nil {
							return ProjectedColumnSlice{}, 0, false, err
						}
						valid = make([]bool, nRows)
						for prev := 0; prev < k; prev++ {
							valid[prev] = true
						}
					}
				}
			}
		} else {
			for k := start; k < rowPos; k++ {
				j := sortedRows[k] - first
				if cg.missing != nil && cg.missing[j] {
					allValid = false
					anyMiss = true
					missing[k] = true
					continue
				}
				if cg.valid != nil && !cg.valid[j] {
					allValid = false
					continue
				}
				switch field.ValueType {
				case ColumnStoreValueInt64:
					valid[k] = true
					ints[k] = cg.int64At(j)
				case ColumnStoreValueDouble, ColumnStoreValueFloat32:
					valid[k] = true
					flts[k] = cg.float64s[j]
				case ColumnStoreValueBool:
					valid[k] = true
					bools[k] = cg.bools[j]
				case ColumnStoreValueString:
					code := cg.int64At(j)
					if s, ok := adapterColumnDictValueAt(col, code); ok {
						if err := chargeMem(int64(len(s))); err != nil {
							return ProjectedColumnSlice{}, 0, false, err
						}
						valid[k] = true
						strs[k] = strings.Clone(s)
					} else {
						allValid = false
					}
				}
			}
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != nRows {
		return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: %d rows outside column %q blocks", nRows-rowPos, col.Definition.Name)
	}

	dst.Int64s = ints
	dst.Float64s = flts
	dst.Bools = bools
	dst.Strings = strs
	if field.Nullable {
		if !allValid {
			if err := chargeMem(int64(nRows)); err != nil {
				return ProjectedColumnSlice{}, 0, false, err
			}
			dst.Valid = valid
		}
		if anyMiss {
			if err := chargeMem(int64(nRows)); err != nil {
				return ProjectedColumnSlice{}, 0, false, err
			}
			dst.Missing = missing
		}
	} else if valid != nil {
		dst.Valid = valid
	}
	return dst, granules, true, nil
}

func applyRemapWithMem(slice ProjectedColumnSlice, remap []int, chargeMem func(int64) error) (ProjectedColumnSlice, error) {
	if remap == nil {
		return slice, nil
	}
	before := projectedColumnSliceApproxBytes(slice)
	remapped := remapProjectedColumnSlice(slice, remap)
	after := projectedColumnSliceApproxBytes(remapped)
	if after > before {
		if err := chargeMem(after - before); err != nil {
			return ProjectedColumnSlice{}, err
		}
	}
	return remapped, nil
}

func decodeTypedColumnSelectedRowsParallel(
	ctx context.Context,
	part *typedColumnAdapterPart,
	names []string,
	fields []TypedStorageField,
	sortedRows []int,
	remap []int,
	blockCache *columnBlockCache,
	partKey columnBlockPartKey,
	cacheable bool,
	colWorkers int,
	cancelFlag *atomic.Bool,
	chargeMem func(int64) error,
) ([]ProjectedColumnSlice, int, error) {
	if colWorkers <= 1 {
		if !cacheable {
			scanDst := make(map[string][]int64, len(names))
			var scanColNames []string
			cols, granules, err := decodeTypedColumnSelectedRows(part, names, fields, sortedRows, scanDst, &scanColNames, chargeMem)
			if err != nil {
				return nil, 0, err
			}
			if remap != nil {
				for ci := range cols {
					cols[ci], err = applyRemapWithMem(cols[ci], remap, chargeMem)
					if err != nil {
						return nil, 0, err
					}
				}
			}
			return cols, granules, nil
		}

		cols := make([]ProjectedColumnSlice, len(names))
		var scratch typedColumnProjectedBatchScratch
		var scanDst map[string][]int64
		var scanColNames []string
		maxGranules := 0
		for ci, name := range names {
			if cancelFlag.Load() || ctx.Err() != nil {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
				return nil, 0, nil
			}
			if isBlockCacheableRowFetchColumn(part, name, fields[ci]) {
				slice, g, handled, err := decodeSelectedColumnFromBlockCache(part, blockCache, partKey, name, fields[ci], sortedRows, &scratch, chargeMem)
				if err != nil {
					return nil, 0, err
				}
				if handled {
					slice, err = applyRemapWithMem(slice, remap, chargeMem)
					if err != nil {
						return nil, 0, err
					}
					cols[ci] = slice
					if g > maxGranules {
						maxGranules = g
					}
					continue
				}
			}
			if scanDst == nil {
				scanDst = make(map[string][]int64, 4)
			}
			one, g, err := decodeTypedColumnSelectedRows(part, names[ci:ci+1], fields[ci:ci+1], sortedRows, scanDst, &scanColNames, chargeMem)
			if err != nil {
				return nil, 0, err
			}
			slice, err := applyRemapWithMem(one[0], remap, chargeMem)
			if err != nil {
				return nil, 0, err
			}
			cols[ci] = slice
			if g > maxGranules {
				maxGranules = g
			}
		}
		if blockCache != nil {
			blockCache.maybePruneUnusedInterners()
		}
		return cols, maxGranules, nil
	}

	cols := make([]ProjectedColumnSlice, len(names))
	workerGranules := make([]int, colWorkers)
	var (
		nextCol atomic.Int64
		colErr  error
		errOnce sync.Once
		wg      sync.WaitGroup
	)
	setColErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				colErr = e
				cancelFlag.Store(true)
			})
		}
	}

	for w := 0; w < colWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			var scratch typedColumnProjectedBatchScratch
			var scanDst map[string][]int64
			var scanColNames []string
			localMaxG := 0
			for {
				if cancelFlag.Load() || ctx.Err() != nil {
					if err := ctx.Err(); err != nil {
						setColErr(err)
					}
					break
				}
				ci := int(nextCol.Add(1) - 1)
				if ci >= len(names) {
					break
				}
				name := names[ci]
				field := fields[ci]
				if cacheable && isBlockCacheableRowFetchColumn(part, name, field) {
					slice, g, handled, err := decodeSelectedColumnFromBlockCache(part, blockCache, partKey, name, field, sortedRows, &scratch, chargeMem)
					if err != nil {
						setColErr(err)
						break
					}
					if handled {
						slice, err = applyRemapWithMem(slice, remap, chargeMem)
						if err != nil {
							setColErr(err)
							break
						}
						cols[ci] = slice
						if g > localMaxG {
							localMaxG = g
						}
						continue
					}
				}
				if scanDst == nil {
					scanDst = make(map[string][]int64, 4)
				}
				one, g, err := decodeTypedColumnSelectedRows(part, names[ci:ci+1], fields[ci:ci+1], sortedRows, scanDst, &scanColNames, chargeMem)
				if err != nil {
					setColErr(err)
					break
				}
				slice, err := applyRemapWithMem(one[0], remap, chargeMem)
				if err != nil {
					setColErr(err)
					break
				}
				cols[ci] = slice
				if g > localMaxG {
					localMaxG = g
				}
			}
			workerGranules[workerID] = localMaxG
		}(w)
	}
	wg.Wait()
	if cacheable && blockCache != nil {
		blockCache.maybePruneUnusedInterners()
	}
	if colErr != nil {
		return nil, 0, colErr
	}
	maxGranules := 0
	for _, g := range workerGranules {
		if g > maxGranules {
			maxGranules = g
		}
	}
	return cols, maxGranules, nil
}

func decodeTypedColumnSelectedRows(
	part *typedColumnAdapterPart,
	names []string,
	fields []TypedStorageField,
	sortedRows []int,
	scanDst map[string][]int64,
	scanColNames *[]string,
	chargeMem func(int64) error,
) ([]ProjectedColumnSlice, int, error) {
	scanner := part.Part.NewScanner()
	nRows := len(sortedRows)

	batchNames := (*scanColNames)[:0]
	seenBatch := make(map[string]struct{}, len(names))
	addBatchName := func(colName string) {
		if _, ok := seenBatch[colName]; ok {
			return
		}
		seenBatch[colName] = struct{}{}
		batchNames = append(batchNames, colName)
	}
	for i, name := range names {
		field := fields[i]
		if field.Nullable {
			continue
		}
		col, ok := part.columnByName(name)
		if !ok {
			return nil, 0, fmt.Errorf("missing column %q", name)
		}
		switch field.ValueType {
		case ColumnStoreValueInt64, ColumnStoreValueBool:
			addBatchName(col.Definition.Name)
		case ColumnStoreValueDouble, ColumnStoreValueFloat32:
			if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
				addBatchName(col.Definition.Name)
			}
		case ColumnStoreValueString:
			if field.Dictionary && isTypedColumnLowCardinalityCodeEncoding(col.Definition.Encoding) {
				addBatchName(col.Definition.Name)
			}
		}
	}
	*scanColNames = batchNames

	var scanned typedcolumn.ProjectedScanResult
	maxGranules := 0
	if len(batchNames) > 0 {
		var err error
		scanned, err = scanner.ScanProjectedRowsInto(scanDst, batchNames, sortedRows)
		if err != nil {
			return nil, 0, err
		}
		if scanned.Diagnostics.GranulesDecoded > maxGranules {
			maxGranules = scanned.Diagnostics.GranulesDecoded
		}
	}

	cols := make([]ProjectedColumnSlice, len(names))
	for i, name := range names {
		field := fields[i]
		col, ok := part.columnByName(name)
		if !ok {
			return nil, 0, fmt.Errorf("missing column %q", name)
		}
		dst := ProjectedColumnSlice{
			Name: name,
			Kind: projectedColumnKindForValueType(field.ValueType),
		}

		if !field.Nullable {
			switch field.ValueType {
			case ColumnStoreValueInt64:
				raw := scanned.Columns[col.Definition.Name]
				if err := chargeMem(int64(len(raw)) * 8); err != nil {
					return nil, 0, err
				}
				ints := make([]int64, len(raw))
				copy(ints, raw)
				dst.Int64s = ints
				cols[i] = dst
				continue

			case ColumnStoreValueDouble:
				if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
					raw := scanned.Columns[col.Definition.Name]
					if err := chargeMem(int64(len(raw)) * 8); err != nil {
						return nil, 0, err
					}
					flts := make([]float64, len(raw))
					for r, v := range raw {
						flts[r] = math.Float64frombits(uint64(v))
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}
				if col.Definition.Type == typedcolumn.ColumnTypeFloat64 && isTypedColumnNativeFloat64Encoding(col.Definition.Encoding) {
					if err := chargeMem(int64(nRows) * 8); err != nil {
						return nil, 0, err
					}
					flts, granules, err := decodeSelectedFloat64Column(part.Part, col.Definition.Name, sortedRows)
					if err != nil {
						return nil, 0, err
					}
					if granules > maxGranules {
						maxGranules = granules
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}

			case ColumnStoreValueFloat32:
				if col.Definition.Type == typedcolumn.ColumnTypeInt64 {
					raw := scanned.Columns[col.Definition.Name]
					if err := chargeMem(int64(len(raw)) * 8); err != nil {
						return nil, 0, err
					}
					flts := make([]float64, len(raw))
					for r, v := range raw {
						if v < 0 || v > int64(^uint32(0)) {
							return nil, 0, fmt.Errorf("float32 encoded bits %d outside uint32", v)
						}
						flts[r] = float64(math.Float32frombits(uint32(v)))
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}
				if col.Definition.Type == typedcolumn.ColumnTypeFloat32 && isTypedColumnNativeFloat32Encoding(col.Definition.Encoding) {
					if err := chargeMem(int64(nRows) * 8); err != nil {
						return nil, 0, err
					}
					flts, granules, err := decodeSelectedFloat32Column(part.Part, col.Definition.Name, sortedRows)
					if err != nil {
						return nil, 0, err
					}
					if granules > maxGranules {
						maxGranules = granules
					}
					dst.Float64s = flts
					cols[i] = dst
					continue
				}

			case ColumnStoreValueBool:
				raw := scanned.Columns[col.Definition.Name]
				if err := chargeMem(int64(len(raw))); err != nil {
					return nil, 0, err
				}
				bools := make([]bool, len(raw))
				for r, v := range raw {
					bools[r] = v != 0
				}
				dst.Bools = bools
				cols[i] = dst
				continue

			case ColumnStoreValueString:
				if field.Dictionary && isTypedColumnLowCardinalityCodeEncoding(col.Definition.Encoding) {
					if adapterColumnHasDictValues(col) {
						rawCodes := scanned.Columns[col.Definition.Name]
						if err := chargeMem(int64(len(rawCodes)) * 16); err != nil {
							return nil, 0, err
						}
						strs := make([]string, len(rawCodes))
						var valid []bool
						for r, code := range rawCodes {
							if s, ok := adapterColumnDictValueAt(col, code); ok {
								if err := chargeMem(int64(len(s))); err != nil {
									return nil, 0, err
								}
								strs[r] = strings.Clone(s)
								if valid != nil {
									valid[r] = true
								}
							} else if valid == nil {
								if err := chargeMem(int64(len(rawCodes))); err != nil {
									return nil, 0, err
								}
								valid = make([]bool, len(rawCodes))
								for k := 0; k < r; k++ {
									valid[k] = true
								}
							}
						}
						dst.Strings = strs
						dst.Valid = valid
						cols[i] = dst
						continue
					}
				}
				if col.Definition.Encoding == typedcolumn.EncodingRawBytesOffsets {
					bc, err := part.Part.BytesColumn(col.Definition.Name, nil, nil)
					if err != nil {
						return nil, 0, err
					}
					if err := chargeMem(int64(nRows) * 16); err != nil {
						return nil, 0, err
					}
					strs := make([]string, nRows)
					for r, rowIdx := range sortedRows {
						rowBytes, err := bc.Row(rowIdx)
						if err != nil {
							return nil, 0, err
						}
						if err := chargeMem(int64(len(rowBytes))); err != nil {
							return nil, 0, err
						}
						strs[r] = string(rowBytes)
					}
					dst.Strings = strs
					cols[i] = dst
					continue
				}

			case ColumnStoreValueBytes:
				bc, err := part.Part.BytesColumn(col.Definition.Name, nil, nil)
				if err != nil {
					return nil, 0, err
				}
				if err := chargeMem(int64(nRows) * 24); err != nil {
					return nil, 0, err
				}
				outBytes := make([][]byte, nRows)
				for r, rowIdx := range sortedRows {
					rowBytes, err := bc.Row(rowIdx)
					if err != nil {
						return nil, 0, err
					}
					if err := chargeMem(int64(len(rowBytes))); err != nil {
						return nil, 0, err
					}
					outBytes[r] = bytes.Clone(rowBytes)
				}
				dst.Bytes = outBytes
				cols[i] = dst
				continue
			}
		}

		if field.Nullable {
			partCol, pOK := part.Part.Columns[col.Definition.Name]
			if pOK && partCol.Definition.Encoding == typedcolumn.EncodingNullableInt64 {
				slice, granules, handled, err := decodeSelectedNullableInt64Column(col, partCol, field, sortedRows, chargeMem)
				if err != nil {
					return nil, 0, err
				}
				if handled {
					if granules > maxGranules {
						maxGranules = granules
					}
					cols[i] = slice
					continue
				}
			}
		}

		// Granule-targeted scalar path for narrow integer / primitive scalar columns.
		if !field.Nullable && typedColumnAdapterPrimitiveScalarColumnType(col.Definition.Type) {
			vals, diag, err := part.scanColumnValuesRows(col.Definition.Name, sortedRows)
			if err != nil {
				return nil, 0, err
			}
			if diag.GranulesDecoded > maxGranules {
				maxGranules = diag.GranulesDecoded
			}
			slice, err := declaredValuesToProjectedSlice(name, field, vals)
			if err != nil {
				return nil, 0, err
			}
			if err := chargeMem(projectedColumnSliceApproxBytes(slice)); err != nil {
				return nil, 0, err
			}
			cols[i] = slice
			continue
		}

		// Generic fallback for any remaining nullable or alternative encodings.
		allVals, err := part.scanColumnValues(col.Definition.Name)
		if err != nil {
			return nil, 0, err
		}
		selVals := make([]columnDeclaredValue, nRows)
		for r, rowIdx := range sortedRows {
			if rowIdx < 0 || rowIdx >= len(allVals) {
				return nil, 0, fmt.Errorf("column %q row %d out of range [0,%d)", name, rowIdx, len(allVals))
			}
			selVals[r] = allVals[rowIdx]
		}
		slice, err := declaredValuesToProjectedSlice(name, field, selVals)
		if err != nil {
			return nil, 0, err
		}
		if err := chargeMem(projectedColumnSliceApproxBytes(slice)); err != nil {
			return nil, 0, err
		}
		cols[i] = slice
	}

	return cols, maxGranules, nil
}

func decodeSelectedFloat64Column(part *typedcolumn.ColumnPart, colName string, sortedRows []int) ([]float64, int, error) {
	partCol, ok := part.Columns[colName]
	if !ok {
		return nil, 0, fmt.Errorf("collections: typed-column adapter missing column %q", colName)
	}
	out := make([]float64, len(sortedRows))
	var reader typedcolumn.GranuleReader
	var blockScratch []float64
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < len(sortedRows) && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return nil, 0, fmt.Errorf("collections: row %d before block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		values, err := reader.DecodeFloat64Into(blockScratch[:0], block.Granule)
		if err != nil {
			return nil, 0, fmt.Errorf("collections: native float64 column %q block %d: %w", colName, blockIdx, err)
		}
		blockScratch = values
		if len(values) != block.Descriptor.RowCount {
			return nil, 0, fmt.Errorf("collections: native float64 column %q block %d decoded rows=%d want %d", colName, blockIdx, len(values), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			out[k] = values[sortedRows[k]-first]
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != len(sortedRows) {
		return nil, 0, fmt.Errorf("collections: %d rows outside float64 column %q blocks", len(sortedRows)-rowPos, colName)
	}
	return out, granules, nil
}

func decodeSelectedFloat32Column(part *typedcolumn.ColumnPart, colName string, sortedRows []int) ([]float64, int, error) {
	partCol, ok := part.Columns[colName]
	if !ok {
		return nil, 0, fmt.Errorf("collections: typed-column adapter missing column %q", colName)
	}
	out := make([]float64, len(sortedRows))
	var reader typedcolumn.GranuleReader
	var blockScratch []float32
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < len(sortedRows) && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return nil, 0, fmt.Errorf("collections: row %d before block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		values, err := reader.DecodeFloat32Into(blockScratch[:0], block.Granule)
		if err != nil {
			return nil, 0, fmt.Errorf("collections: native float32 column %q block %d: %w", colName, blockIdx, err)
		}
		blockScratch = values
		if len(values) != block.Descriptor.RowCount {
			return nil, 0, fmt.Errorf("collections: native float32 column %q block %d decoded rows=%d want %d", colName, blockIdx, len(values), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			out[k] = float64(values[sortedRows[k]-first])
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != len(sortedRows) {
		return nil, 0, fmt.Errorf("collections: %d rows outside float32 column %q blocks", len(sortedRows)-rowPos, colName)
	}
	return out, granules, nil
}

func decodeSelectedNullableInt64Column(
	col typedColumnAdapterColumn,
	partCol typedcolumn.ColumnPartColumn,
	field TypedStorageField,
	sortedRows []int,
	chargeMem func(int64) error,
) (ProjectedColumnSlice, int, bool, error) {
	nRows := len(sortedRows)
	dst := ProjectedColumnSlice{
		Name: col.Definition.Name,
		Kind: projectedColumnKindForValueType(field.ValueType),
	}
	if field.Name != "" {
		dst.Name = field.Name
	} else if field.Path != "" {
		dst.Name = field.Path
	}

	var ints []int64
	var flts []float64
	var bools []bool
	var strs []string

	switch field.ValueType {
	case ColumnStoreValueInt64:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		ints = make([]int64, nRows)
	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		if err := chargeMem(int64(nRows) * 8); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		flts = make([]float64, nRows)
	case ColumnStoreValueBool:
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		bools = make([]bool, nRows)
	case ColumnStoreValueString:
		if !field.Dictionary || !adapterColumnHasDictValues(col) {
			return ProjectedColumnSlice{}, 0, false, nil
		}
		if err := chargeMem(int64(nRows) * 16); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		strs = make([]string, nRows)
	default:
		return ProjectedColumnSlice{}, 0, false, nil
	}

	valid := make([]bool, nRows)
	missing := make([]bool, nRows)
	allValid := true
	anyMissing := false
	isF32 := field.ValueType == ColumnStoreValueFloat32

	var nScratch typedColumnAdapterNullableScanScratch
	rowPos := 0
	granules := 0
	for blockIdx, block := range partCol.Blocks {
		first := block.Descriptor.FirstRow
		limit := first + block.Descriptor.RowCount
		start := rowPos
		for rowPos < nRows && sortedRows[rowPos] < limit {
			if sortedRows[rowPos] < first {
				return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: row %d before nullable block %d first row %d", sortedRows[rowPos], blockIdx, first)
			}
			rowPos++
		}
		if start == rowPos {
			continue
		}
		dVals, dNulls, dDefs, err := nScratch.reader.DecodeNullableInt64Into(nScratch.values[:0], nScratch.nulls[:0], nScratch.defaults[:0], block.Granule)
		if err != nil {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: nullable column %q block %d: %w", col.Definition.Name, blockIdx, err)
		}
		nScratch.values, nScratch.nulls, nScratch.defaults = dVals, dNulls, dDefs
		if len(dVals) != block.Descriptor.RowCount {
			return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: nullable column %q block %d decoded rows=%d want %d", col.Definition.Name, blockIdx, len(dVals), block.Descriptor.RowCount)
		}
		for k := start; k < rowPos; k++ {
			j := sortedRows[k] - first
			if dDefs[j] {
				allValid = false
				anyMissing = true
				missing[k] = true
				continue
			}
			if dNulls[j] {
				allValid = false
				continue
			}
			raw := dVals[j]
			switch field.ValueType {
			case ColumnStoreValueInt64:
				valid[k] = true
				ints[k] = raw
			case ColumnStoreValueDouble, ColumnStoreValueFloat32:
				valid[k] = true
				if isF32 {
					flts[k] = float64(math.Float32frombits(uint32(raw)))
				} else {
					flts[k] = math.Float64frombits(uint64(raw))
				}
			case ColumnStoreValueBool:
				valid[k] = true
				bools[k] = raw != 0
			case ColumnStoreValueString:
				if s, ok := adapterColumnDictValueAt(col, raw); ok {
					if err := chargeMem(int64(len(s))); err != nil {
						return ProjectedColumnSlice{}, 0, false, err
					}
					valid[k] = true
					strs[k] = strings.Clone(s)
				} else {
					allValid = false
				}
			}
		}
		granules += block.Descriptor.LastGranule - block.Descriptor.FirstGranule + 1
	}
	if rowPos != nRows {
		return ProjectedColumnSlice{}, 0, false, fmt.Errorf("collections: %d rows outside nullable column %q blocks", nRows-rowPos, col.Definition.Name)
	}

	dst.Int64s = ints
	dst.Float64s = flts
	dst.Bools = bools
	dst.Strings = strs
	if !allValid {
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		dst.Valid = valid
	}
	if anyMissing {
		if err := chargeMem(int64(nRows)); err != nil {
			return ProjectedColumnSlice{}, 0, false, err
		}
		dst.Missing = missing
	}
	return dst, granules, true, nil
}

func projectedColumnSliceApproxBytes(s ProjectedColumnSlice) int64 {
	var total int64
	total += int64(len(s.Int64s)) * 8
	total += int64(len(s.Float64s)) * 8
	total += int64(len(s.Bools))
	total += int64(len(s.Valid))
	total += int64(len(s.Missing))
	if len(s.Strings) > 0 {
		total += int64(len(s.Strings)) * 16
		for _, v := range s.Strings {
			total += int64(len(v))
		}
	}
	if len(s.Bytes) > 0 {
		total += int64(len(s.Bytes)) * 24
		for _, v := range s.Bytes {
			total += int64(len(v))
		}
	}
	return total
}

func declaredValuesToProjectedSlice(name string, field TypedStorageField, vals []columnDeclaredValue) (ProjectedColumnSlice, error) {
	n := len(vals)
	dst := ProjectedColumnSlice{
		Name: name,
		Kind: projectedColumnKindForValueType(field.ValueType),
	}
	valid := make([]bool, n)
	missing := make([]bool, n)
	allValid := true
	anyMissing := false

	switch field.ValueType {
	case ColumnStoreValueInt64, ColumnStoreValueInt32, ColumnStoreValueInt16, ColumnStoreValueInt8,
		ColumnStoreValueUint64, ColumnStoreValueUint32, ColumnStoreValueUint16, ColumnStoreValueUint8:
		ints := make([]int64, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			switch field.ValueType {
			case ColumnStoreValueInt64:
				ints[r] = v.Int64
			case ColumnStoreValueInt32:
				ints[r] = int64(v.Int32)
			case ColumnStoreValueInt16:
				ints[r] = int64(v.Int16)
			case ColumnStoreValueInt8:
				ints[r] = int64(v.Int8)
			case ColumnStoreValueUint64:
				if v.Uint64 > math.MaxInt64 {
					return ProjectedColumnSlice{}, fmt.Errorf("%w: uint64 value %d in column %q exceeds int64 range", ErrColumnQueryPlanUnsupported, v.Uint64, name)
				}
				ints[r] = int64(v.Uint64)
			case ColumnStoreValueUint32:
				ints[r] = int64(v.Uint32)
			case ColumnStoreValueUint16:
				ints[r] = int64(v.Uint16)
			case ColumnStoreValueUint8:
				ints[r] = int64(v.Uint8)
			}
		}
		dst.Kind = ProjectedColumnInt64
		dst.Int64s = ints

	case ColumnStoreValueDouble, ColumnStoreValueFloat32:
		flts := make([]float64, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			if field.ValueType == ColumnStoreValueFloat32 {
				flts[r] = float64(v.Float32)
			} else {
				flts[r] = v.Double
			}
		}
		dst.Kind = ProjectedColumnFloat64
		dst.Float64s = flts

	case ColumnStoreValueBool:
		bools := make([]bool, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			bools[r] = v.Bool
		}
		dst.Kind = ProjectedColumnBool
		dst.Bools = bools

	case ColumnStoreValueString:
		strs := make([]string, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			strs[r] = strings.Clone(v.String)
		}
		dst.Kind = ProjectedColumnString
		dst.Strings = strs

	case ColumnStoreValueBytes:
		bs := make([][]byte, n)
		for r, v := range vals {
			if !v.Present {
				allValid = false
				anyMissing = true
				missing[r] = true
				continue
			}
			if v.Null {
				allValid = false
				continue
			}
			valid[r] = true
			bs[r] = bytes.Clone(v.Bytes)
		}
		dst.Kind = ProjectedColumnBytes
		dst.Bytes = bs

	default:
		return ProjectedColumnSlice{}, fmt.Errorf("%w: unsupported value_type %q for column %q", ErrColumnQueryPlanUnsupported, field.ValueType, name)
	}

	if !allValid {
		dst.Valid = valid
	}
	if anyMissing {
		dst.Missing = missing
	}
	return dst, nil
}

func remapProjectedColumnSlice(src ProjectedColumnSlice, remap []int) ProjectedColumnSlice {
	n := len(remap)
	out := ProjectedColumnSlice{
		Name: src.Name,
		Kind: src.Kind,
	}
	if src.Int64s != nil {
		out.Int64s = make([]int64, n)
		for i, idx := range remap {
			out.Int64s[i] = src.Int64s[idx]
		}
	}
	if src.Float64s != nil {
		out.Float64s = make([]float64, n)
		for i, idx := range remap {
			out.Float64s[i] = src.Float64s[idx]
		}
	}
	if src.Bools != nil {
		out.Bools = make([]bool, n)
		for i, idx := range remap {
			out.Bools[i] = src.Bools[idx]
		}
	}
	if src.Strings != nil {
		out.Strings = make([]string, n)
		for i, idx := range remap {
			out.Strings[i] = src.Strings[idx]
		}
	}
	if src.Bytes != nil {
		out.Bytes = make([][]byte, n)
		for i, idx := range remap {
			out.Bytes[i] = src.Bytes[idx]
		}
	}
	if src.Valid != nil {
		out.Valid = make([]bool, n)
		for i, idx := range remap {
			out.Valid[i] = src.Valid[idx]
		}
	}
	if src.Missing != nil {
		out.Missing = make([]bool, n)
		for i, idx := range remap {
			out.Missing[i] = src.Missing[idx]
		}
	}
	return out
}
