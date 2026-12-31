package collections

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

// ColumnStringDictScanOptions controls ScanColumnStringDictionariesParallel.
type ColumnStringDictScanOptions struct {
	// Workers controls parallel part processing (<= 0 defaults to GOMAXPROCS).
	Workers int
	// ReadIntegrity controls checksum verification (empty defaults to CachedVerify).
	ReadIntegrity ColumnAssetReadIntegrity
	// PopulateDictHashes requests cached/precomputed per-entry XXH3-64 hashes.
	PopulateDictHashes bool
	// SkipHashesIfSinglePart skips computing/attaching DictHashes when the
	// snapshot contains only a single part (e.g. O(1) single-part COUNT(DISTINCT)).
	SkipHashesIfSinglePart bool
}

// ColumnStringDictionaryPart delivers the verified, live dictionary of a single
// insert-only, non-nullable dictionary-encoded string column part without
// reading or decoding any row-level DictCodes blocks.
//
// Exactness invariant (proven across all typed_column_part writers):
//   - Standard publication (prepareTypedColumnAdapterBatchFromSource ->
//     typedColumnAdapterStringDictionaryBuildState) only interns strings
//     observed in live non-null rows; it never inserts synthetic "" sentinels.
//   - Compact-bucket publication (Parquet/TSV ingest, global-sort compaction,
//     insert-only merge -> prepareTypedColumnPartBatchFromCompactBucketViewWithScratch)
//     computes exact used-code masks whenever reordered, nullable, rolled back
//     (dictDirty), or empty, and otherwise emits only live interned strings.
//   - BuildColumnPartImage writes strictly ascending unique codes 0..Cardinality-1,
//     validated fail-closed on decode.
//
// Therefore, when MutationParts == 0, RLS is bypassed/disabled, and the column
// is non-nullable dictionary-encoded string present in every part, the set of
// live string values in each part with Rows > 0 is exactly dict[0..DictLen-1].
//
// When DictImmutable is true, DictArena and DictOffsets reference an immutable
// cached dictionary safe to pin across parts. Otherwise they are backed by
// worker-reused scratch valid only for the duration of the callback.
type ColumnStringDictionaryPart struct {
	Generation    uint64
	PartID        uint64
	PartIdx       int
	PartCount     int
	Rows          int
	DictLen       int
	DictArena     []byte
	DictOffsets   []uint32
	DictBytes     [][]byte
	Dict          []string
	DictHashes    []uint64
	DictImmutable bool
}

// ScanColumnStringDictionariesParallel streams ONLY the per-part string
// dictionary of colName across all typed_column_part assets in parallel,
// performing zero row-code decompression and zero row-code scanning.
//
// On local plaintext mmap-backed parts with a writer-certified layout contract
// (the default CachedVerify mode), reads and CRC32C verification are strictly
// section-scoped to the part header, layout contract, descriptor, and target
// column dictionary (zero row-code I/O and zero whole-part checksums). When
// section-scoped mapped views are unavailable (explicit Verify mode, encrypted
// or remote refs, readAt fallback, or legacy parts without a layout contract),
// it falls back to full-part read/checksum verification while still skipping
// all row-code decoding.
//
// It fails closed with ErrColumnQueryPlanUnsupported whenever:
//   - RLS is enabled and not bypassed by the caller context (checked both
//     before flushing and on the acquired snapshot view),
//   - the collection does not use typed storage / active column manifest,
//   - view.MutationParts != 0 or any part is not an insert-only base part,
//   - colName is not a declared non-nullable dictionary-encoded string column
//     owned by typed_column_part, or
//   - any pre-evolution part physically lacks colName.
//
// Corrupted metadata or dictionary CRCs, or manifest-to-image row/partID
// mismatches, fail closed with an error identical in policy to
// ScanProjectedColumnsParallel and decodeTypedColumnPhysicalQueryPart.
var scanColumnStringDictsBeforeSnapshotHook atomic.Pointer[func()]

func validateColumnStringDictScanSnapshotView(view columnPhysicalScanSnapshotView) error {
	if view.rlsEnforced {
		return fmt.Errorf("%w: dictionary-only scan is disabled when RLS is enforced", ErrColumnQueryPlanUnsupported)
	}
	if !view.ColumnStoreEnabled {
		return fmt.Errorf("%w: typed storage not enabled", ErrColumnQueryPlanUnsupported)
	}
	if view.MutationParts != 0 {
		return fmt.Errorf("%w: dictionary-only scan requires insert-only collection (mutation_parts=%d)", ErrColumnQueryPlanUnsupported, view.MutationParts)
	}
	return nil
}

func validateColumnStringDictPartManifestMatch(typedRef, physical columnManifestAssetRefForScan, imagePartID uint64, imageRows, decodedRowCount int) error {
	if imagePartID != typedRef.Ref.PartID || imageRows != decodedRowCount || decodedRowCount != typedRef.Rows {
		return fmt.Errorf("collections: dict-only scan typed_column_part image/ref mismatch generation=%d image_part=%d ref_part=%d image_rows=%d decoded_rows=%d manifest_rows=%d",
			typedRef.Ref.Generation, imagePartID, typedRef.Ref.PartID, imageRows, decodedRowCount, typedRef.Rows)
	}
	if physical.Rows != 0 && decodedRowCount != physical.Rows {
		return fmt.Errorf("collections: dict-only scan typed_column_part generation=%d part_id=%d image_rows=%d do not match physical_rows=%d",
			typedRef.Ref.Generation, typedRef.Ref.PartID, decodedRowCount, physical.Rows)
	}
	return nil
}

func (c *Collection) ScanColumnStringDictionariesParallel(
	ctx context.Context,
	colName string,
	opts ColumnStringDictScanOptions,
	fn func(workerID int, part *ColumnStringDictionaryPart) error,
) (ColumnarBatchScanStats, error) {
	if c == nil {
		return ColumnarBatchScanStats{}, errCollectionNil
	}
	if fn == nil {
		return ColumnarBatchScanStats{}, errors.New("collections: nil dictionary scan visitor")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ColumnarBatchScanStats{}, err
	}

	if c.RLSEnabled() {
		rlsResolved, rlsErr := c.ResolveRLSRead(ctx)
		if rlsErr != nil {
			return ColumnarBatchScanStats{}, rlsErr
		}
		if !rlsResolved.Bypass {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: dictionary-only scan is disabled when RLS is enforced", ErrColumnQueryPlanUnsupported)
		}
	}

	if err := c.flushBufferedWrites(); err != nil {
		return ColumnarBatchScanStats{}, err
	}

	if hook := scanColumnStringDictsBeforeSnapshotHook.Load(); hook != nil {
		(*hook)()
	}

	view, closeView, err := c.prepareColumnPhysicalScanSnapshotViewWithContextAndSidecars(ctx, columnManifestScanNoSidecars())
	if closeView != nil {
		defer closeView()
	}
	if err != nil {
		if strings.Contains(err.Error(), "requires active column manifest") {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
		}
		return ColumnarBatchScanStats{}, err
	}
	if err := validateColumnStringDictScanSnapshotView(view); err != nil {
		return ColumnarBatchScanStats{}, err
	}
	if len(view.AssetRefs) == 0 {
		return ColumnarBatchScanStats{}, nil
	}
	if len(view.TypedColumnPartRefs) == 0 {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: no typed_column_part assets in manifest", ErrColumnQueryPlanUnsupported)
	}

	if colName == "" {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: empty column name", ErrColumnQueryPlanUnsupported)
	}

	fields := columnStoreTypedColumnPartFields(view.FullConfig)
	var (
		targetField TypedStorageField
		foundField  bool
	)
	for _, f := range fields {
		if f.Name != "" && f.Name == colName {
			targetField = f
			foundField = true
			break
		}
	}
	if !foundField {
		for _, f := range fields {
			if f.Path != "" && f.Path == colName {
				targetField = f
				foundField = true
				break
			}
		}
	}
	if !foundField {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q not declared in typed_column_part storage", ErrColumnQueryPlanUnsupported, colName)
	}
	if targetField.ValueType != ColumnStoreValueString || !targetField.Dictionary || targetField.Nullable {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: column %q requires non-nullable dictionary-encoded string (type=%s dict=%v nullable=%v)",
			ErrColumnQueryPlanUnsupported, colName, targetField.ValueType, targetField.Dictionary, targetField.Nullable)
	}
	resolvedName := targetField.Name
	if resolvedName == "" {
		resolvedName = targetField.Path
	}

	refsByGeneration, err := typedColumnPhysicalQueryRefsByGeneration(view)
	if err != nil {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}
	if err := validateTypedColumnMultipartAssetPairing(refsByGeneration, view.AssetRefs); err != nil {
		return ColumnarBatchScanStats{}, fmt.Errorf("%w: %v", ErrColumnQueryPlanUnsupported, err)
	}

	readIntegrity := opts.ReadIntegrity
	if readIntegrity == "" {
		readIntegrity = ColumnAssetReadIntegrityCachedVerify
	}
	if _, err := columnAssetReadIntegrityVerifyChecksum(readIntegrity); err != nil {
		return ColumnarBatchScanStats{}, err
	}

	tasks := make([]projectedScanPartTask, 0, len(view.AssetRefs))
	for i, physical := range view.AssetRefs {
		if physical.Role != ColumnManifestPartRoleBase || physical.Reason != ColumnPublishOperationInsert {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: non-insert base part generation=%d role=%q reason=%q",
				ErrColumnQueryPlanUnsupported, physical.Ref.Generation, physical.Role, physical.Reason)
		}
		typedRef, ok := refsByGeneration[physical.Ref.Generation]
		if !ok {
			return ColumnarBatchScanStats{}, fmt.Errorf("%w: missing typed_column_part for generation %d", ErrColumnQueryPlanUnsupported, physical.Ref.Generation)
		}
		tasks = append(tasks, projectedScanPartTask{partIdx: i, physical: physical, typedRef: typedRef})
	}
	if len(tasks) == 0 {
		return ColumnarBatchScanStats{}, nil
	}
	totalParts := len(tasks)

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
	if workers > totalParts {
		workers = totalParts
	}

	partPrefetchCapBytes := currentColumnLookaheadPrefetchBudget(workers, totalParts).perPartCapBytes
	if partPrefetchCapBytes <= 0 {
		partPrefetchCapBytes = columnLookaheadMinPerPartBytes
	}

	dictModes := map[string]typedColumnAdapterDictionaryMode{
		resolvedName: {ValuesByCode: true},
	}
	allowSchemaEvolution := view.FullConfig.Enabled && view.FullConfig.RetainedPayload == ColumnRetainedPayloadFull && len(view.FullConfig.Columns) > 1
	var evolutionCfg *ColumnStoreConfig
	if allowSchemaEvolution {
		evolutionCfg = &view.FullConfig
	}
	adapterOpts := typedColumnAdapterOptions{
		Fields:                fields,
		SchemaVersion:         uint32(view.FullConfig.SchemaHash),
		DictionaryModes:       dictModes,
		AllowSchemaEvolution:  allowSchemaEvolution,
		SchemaEvolutionConfig: evolutionCfg,
	}
	schemaCtx, err := newTypedColumnAdapterProjectedSchemaContext(adapterOpts)
	if err != nil {
		return ColumnarBatchScanStats{PartsTotal: int64(totalParts)}, err
	}

	wantHashes := opts.PopulateDictHashes && !(opts.SkipHashesIfSinglePart && totalParts == 1)

	var (
		scanPrefetcher       *columnPartLookaheadPrefetcher
		scanPrefetchSeedOnce sync.Once
	)
	if readIntegrity == ColumnAssetReadIntegrityCachedVerify && !columnProjectedScanForceReadAtFallback.Load() {
		taskRefs := make([]ColumnAssetRef, totalParts)
		for i := range tasks {
			taskRefs[i] = tasks[i].typedRef.Ref
		}
		// Stage-1 header prefix lookahead ONLY (enableStage2=false so zero
		// row-code column data sections are ever advised). Each part advises
		// only its own dictionary section upfront once metadata is parsed.
		scanPrefetcher = newColumnPartLookaheadPrefetcher(
			taskRefs,
			workers,
			nil,
			false,
			false,
			cleanRootDir,
			allowHeaderMetaCache,
		)
	}

	var (
		nextTask     atomic.Int64
		rowsScanned  atomic.Int64
		visibleRows  atomic.Int64
		partsScanned atomic.Int64
		firstErr     error
		errOnce      sync.Once
		cancelFlag   atomic.Bool
	)
	setErr := func(e error) {
		if e != nil {
			errOnce.Do(func() {
				firstErr = e
				cancelFlag.Store(true)
			})
		}
	}

	runWorker := func(workerID int) {
		rc, rcErr := newColumnPhysicalAssetReadCacheForView(view, readIntegrity)
		if rcErr != nil {
			setErr(rcErr)
			return
		}
		rc.returnViews = true
		if columnProjectedScanForceReadAtFallback.Load() {
			rc.forceReadAtFallback = true
		}
		defer func() { _ = rc.close() }()

		if scanPrefetcher != nil {
			scanPrefetchSeedOnce.Do(func() {
				scanPrefetcher.seedInitial(&rc)
			})
		}

		var (
			rawScratch      []byte
			reusePart       typedColumnAdapterPart
			prevSlice       ProjectedColumnSlice
			dictPrefetchBuf [8]columnAssetByteRange
		)

		for {
			if cancelFlag.Load() || ctx.Err() != nil {
				if ctx.Err() != nil {
					setErr(ctx.Err())
				}
				return
			}
			idx := int(nextTask.Add(1) - 1)
			if idx >= totalParts {
				return
			}
			if scanPrefetcher != nil {
				scanPrefetcher.onTaskStart(idx, &rc)
			}
			task := tasks[idx]
			ok := func() bool {
				if scanPrefetcher != nil {
					defer scanPrefetcher.onTaskDone(idx)
				}
				partKey, partCacheable := columnBlockPartKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
				cacheable := allowBlockCache && partCacheable
				metaCacheable := allowHeaderMetaCache && partCacheable

				pview, usedLazy, lazyErr := rc.acquireProjectedMappedView(task.typedRef.Ref)
				if lazyErr != nil {
					setErr(fmt.Errorf("collections: dict-only scan read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, lazyErr))
					return false
				}

				var (
					raw []byte
					lc  *columnPartLayoutChecksums
				)
				if usedLazy {
					raw = pview.raw
					if pview.sectionScoped {
						var hk columnPartHeaderCacheKey
						var hasHK bool
						if metaCacheable {
							hk, hasHK = columnPartHeaderCacheKeyForCleanRoot(cleanRootDir, task.typedRef.Ref)
							if hasHK && columnAssetVerifiedSectionCacheContains(rc.rootDir, task.typedRef.Ref, pview.fileIdentity, columnAssetVerifiedPartMetaSentinelOffset, 0, 0) {
								if cachedLC, ok := globalColumnPartHeaderCache.getLayoutChecksums(hk); ok {
									lc = cachedLC
								}
							}
						}
						if lc == nil {
							hdrImg, _, parseErr := lookupOrParseColumnPartImageInCache(nil, "", task.typedRef.Ref, raw)
							if parseErr != nil {
								setErr(fmt.Errorf("collections: dict-only scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr))
								return false
							}
							if pview.reader != nil && len(pview.reader.mmap) > 0 {
								adviseColumnPartMetadataBatch(
									pview.reader.mmap,
									task.typedRef.Ref,
									len(raw),
									hdrImg,
									false,
									true,
									partPrefetchCapBytes,
								)
							}
							var metaErr error
							lc, metaErr = verifyColumnPartMetadataSections(&rc, task.typedRef.Ref, pview, hdrImg, true, metaCacheable)
							if metaErr != nil {
								setErr(fmt.Errorf("collections: dict-only scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, metaErr))
								return false
							}
							if hasHK {
								globalColumnPartHeaderCache.putHeader(hk, hdrImg)
							}
						}
						if lc != nil {
							if err := verifyColumnPartSectionChecksum(&rc, task.typedRef.Ref, pview, "descriptor", lc.Descriptor); err != nil {
								setErr(fmt.Errorf("collections: dict-only scan verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
								return false
							}
						}
					}
				} else {
					var readErr error
					raw, readErr = rc.read(task.typedRef.Ref, rawScratch)
					if readErr != nil {
						setErr(fmt.Errorf("collections: dict-only scan read generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, readErr))
						return false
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
					setErr(fmt.Errorf("collections: dict-only scan parse generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, parseErr))
					return false
				}
				part, rowCount := parsed.part, parsed.rowCount
				if err := validateColumnStringDictPartManifestMatch(task.typedRef, task.physical, parsed.image.PartID, parsed.image.Rows, rowCount); err != nil {
					setErr(err)
					return false
				}
				if part.isPreEvolution() && !part.hasPhysicalColumn(resolvedName) {
					setErr(fmt.Errorf("%w: pre-evolution part generation=%d lacks column %q", ErrColumnQueryPlanUnsupported, task.typedRef.Ref.Generation, resolvedName))
					return false
				}
				colIdx, hasColIdx := part.colIndex[resolvedName]
				if !hasColIdx || colIdx < 0 || colIdx >= len(part.Columns) {
					setErr(fmt.Errorf("%w: part generation=%d missing column %q", ErrColumnQueryPlanUnsupported, task.typedRef.Ref.Generation, resolvedName))
					return false
				}
				col := part.columnByIndex(colIdx)
				if !typedColumnAdapterFusedStringDictionaryColumn(*col) {
					setErr(fmt.Errorf("%w: part generation=%d column %q physical type=%s is not dictionary-encoded", ErrColumnQueryPlanUnsupported, task.typedRef.Ref.Generation, resolvedName, col.Definition.Type))
					return false
				}
				partCol, hasPartCol := part.Part.Columns[col.Definition.Name]
				if !hasPartCol {
					setErr(fmt.Errorf("%w: part generation=%d missing physical column %q", ErrColumnQueryPlanUnsupported, task.typedRef.Ref.Generation, col.Definition.Name))
					return false
				}
				if rowCount == 0 {
					if partCol.Definition.Cardinality != 0 {
						setErr(fmt.Errorf("collections: dict-only scan generation=%d part_id=%d col=%q: zero-row part has non-zero cardinality=%d",
							task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, col.Definition.Name, partCol.Definition.Cardinality))
						return false
					}
					partsScanned.Add(1)
					return true
				}
				if partCol.Definition.Cardinality == 0 {
					setErr(fmt.Errorf("collections: dict-only scan generation=%d part_id=%d col=%q: non-nullable part with %d rows has zero cardinality",
						task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, col.Definition.Name, rowCount))
					return false
				}

				if usedLazy && pview.sectionScoped && lc != nil {
					if pview.reader != nil && len(pview.reader.mmap) > 0 {
						ranges := appendColumnPartDictPrefetchRanges(
							&rc,
							task.typedRef.Ref,
							pview,
							parsed.image,
							part,
							lc,
							dictModes,
							false,
							partPrefetchCapBytes,
							dictPrefetchBuf[:0],
						)
						if len(ranges) > 0 {
							madviseCoalescedColumnAssetRanges(pview.reader.mmap, ranges, partPrefetchCapBytes)
						}
					}
					if err := verifyColumnPartDictionaryModesIfCompact(&rc, task.typedRef.Ref, pview, parsed.image, part, lc, dictModes); err != nil {
						setErr(fmt.Errorf("collections: dict-only scan dictionary verify generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
						return false
					}
				}

				if err := typedColumnAdapterDecodeProjectedPartDictionariesCached(&parsed, adapterOpts, blockCache, partKey, cacheable); err != nil {
					setErr(fmt.Errorf("collections: dict-only scan dictionary decode generation=%d part_id=%d: %w", task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, err))
					return false
				}

				col = part.columnByIndex(colIdx)
				outPart := ColumnStringDictionaryPart{
					Generation: task.typedRef.Ref.Generation,
					PartID:     task.typedRef.Ref.PartID,
					PartIdx:    task.partIdx,
					PartCount:  totalParts,
					Rows:       rowCount,
				}
				if col.cachedProjectedDict.count() > 0 {
					cd := col.cachedProjectedDict
					outPart.DictLen = cd.count()
					if wantHashes {
						if cacheable && blockCache != nil && blockCache.enabled() {
							blockCache.pruneMu.RLock()
							compactPart := blockCache.internPartKey(partKey)
							cachedColID := blockCache.internCol(col.Definition.Name)
							outPart.DictHashes = blockCache.getOrBuildDictXXH3HashesCompact(compactPart, cachedColID, cd)
							blockCache.pruneMu.RUnlock()
							blockCache.maybePruneUnusedInterners()
						} else if !cd.cacheRejected.Load() {
							outPart.DictHashes = cd.getOrBuildXXH3HashesUncached()
						}
					}
					if len(cd.dictOffsets) > 1 {
						outPart.DictArena = cd.dictArena
						outPart.DictOffsets = cd.dictOffsets
						outPart.DictImmutable = true
					} else {
						dictBytes, dictArena, dictOffsets := cd.materializeProjectedBytesSlice(prevSlice.DictBytes)
						prevSlice.DictBytes = dictBytes
						outPart.DictBytes = dictBytes
						outPart.DictArena = dictArena
						outPart.DictOffsets = dictOffsets
					}
				} else {
					dict, dictBytes, dictArena, dictOffsets, _, _, dictImmutable, _, _, dictHashes, haveDict := populateProjectedDictSlicesWithOptions(
						*col,
						prevSlice,
						true,
						true,
						false,
						wantHashes,
					)
					if !haveDict {
						setErr(fmt.Errorf("collections: dict-only scan generation=%d part_id=%d col=%q: missing decoded dictionary",
							task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, col.Definition.Name))
						return false
					}
					prevSlice.Dict = dict
					prevSlice.DictBytes = dictBytes
					prevSlice.DictArena = dictArena
					prevSlice.DictOffsets = dictOffsets
					prevSlice.DictImmutable = dictImmutable
					outPart.Dict = dict
					outPart.DictBytes = dictBytes
					outPart.DictArena = dictArena
					outPart.DictOffsets = dictOffsets
					outPart.DictHashes = dictHashes
					outPart.DictImmutable = dictImmutable
					switch {
					case len(dictOffsets) > 1:
						outPart.DictLen = len(dictOffsets) - 1
					case dictBytes != nil:
						outPart.DictLen = len(dictBytes)
					default:
						outPart.DictLen = len(dict)
					}
				}
				if uint64(outPart.DictLen) != uint64(partCol.Definition.Cardinality) {
					setErr(fmt.Errorf("collections: dict-only scan generation=%d part_id=%d col=%q: dictionary len=%d != cardinality=%d",
						task.typedRef.Ref.Generation, task.typedRef.Ref.PartID, col.Definition.Name, outPart.DictLen, partCol.Definition.Cardinality))
					return false
				}

				if err := fn(workerID, &outPart); err != nil {
					setErr(err)
					return false
				}
				partsScanned.Add(1)
				rowsScanned.Add(int64(rowCount))
				visibleRows.Add(int64(rowCount))
				return true
			}()
			if !ok {
				return
			}
		}
	}

	if workers == 1 {
		runWorker(0)
	} else {
		var wg sync.WaitGroup
		wg.Add(workers)
		for w := 0; w < workers; w++ {
			go func(workerID int) {
				defer wg.Done()
				runWorker(workerID)
			}(w)
		}
		wg.Wait()
	}

	stats := ColumnarBatchScanStats{
		RowsScanned:     rowsScanned.Load(),
		VisibleRows:     visibleRows.Load(),
		GranulesScanned: 0,
		PartsTotal:      int64(totalParts),
		PartsScanned:    partsScanned.Load(),
	}
	if firstErr != nil {
		return stats, firstErr
	}
	return stats, nil
}
