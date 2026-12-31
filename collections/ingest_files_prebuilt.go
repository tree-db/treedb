package collections

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"sync/atomic"
	"time"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/commitlog"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/storagemaintenance"
)

var errIngestPrebuiltSchemaChanged = errors.New("collections: ingest prebuilt schema changed")

type ingestColumnPrebuildOptions struct {
	trustedValidJSON     bool
	allProjectedDeclared bool
	omittedDocuments     bool
	bulkAtomicCommit     bool
	declaredSchemaHash   uint64
	declaredRows         []columnDeclaredRow
	declaredValueSlabs   [][]columnDeclaredValue
	compactBucket        *compactSortBucket
	compactPresorted     bool
	compactScratch       *compactBucketBatchScratch
}

// ingestPrebuiltColumnBatch holds CPU-heavy columnar preparation work computed
// lock-free on parallel IngestFiles worker goroutines before handing off to the
// serial committer goroutine. Unlike PreparedInsertBatch, it is package-private
// to IngestFiles and publishes via the normal ordered column-publish path so it
// scales across arbitrarily large databases without 16K-row publication caps.
type ingestPrebuiltColumnBatch struct {
	meta               CollectionMeta
	rowCount           int
	ids                [][]byte
	documents          [][]byte
	omittedDocuments   bool
	bulkAtomicCommit   bool
	compactBucket      *compactSortBucket
	compactBucketPool  *compactSortBucketPool
	compactOrder       []uint32
	entries            []noIndexBatchEntry
	retained           columnRetainedPayloadStorageDocuments
	typedBatch         *typedColumnAdapterPreparedBatch
	preparedTypedImage *preparedTypedColumnPartImage
	preparedRowAsset   *preparedColumnRowAssetImage
	walPayload         []byte
	walPayloadLease    *commandWALPayloadBufLease
	walDurability      backenddb.DurabilityMode
	prepareElapsed     time.Duration
	released           atomic.Bool
}

func (p *ingestPrebuiltColumnBatch) release() {
	if p == nil || !p.released.CompareAndSwap(false, true) {
		return
	}
	if p.retained.semanticStreamBlocks != nil {
		resetCollectionRunTable(p.retained.semanticStreamBlocks)
	}
	if len(p.retained.declaredValueSlabs) > 0 {
		releaseColumnDeclaredValueSlabs(p.retained.declaredValueSlabs)
	}
	p.typedBatch.release()
	if p.walPayloadLease != nil {
		releaseCommandWALPayloadBuf(p.walPayloadLease)
		p.walPayloadLease = nil
	}
	p.rowCount = 0
	p.ids = nil
	p.documents = nil
	p.omittedDocuments = false
	p.bulkAtomicCommit = false
	if p.compactBucket != nil && p.compactBucketPool != nil {
		p.compactBucketPool.release(p.compactBucket)
	}
	p.compactBucket = nil
	p.compactBucketPool = nil
	p.compactOrder = nil
	p.entries = nil
	p.retained = columnRetainedPayloadStorageDocuments{}
	p.typedBatch = nil
	p.preparedTypedImage = nil
	p.preparedRowAsset = nil
	p.walPayload = nil
	p.meta = CollectionMeta{}
}

func (c *Collection) canPrebuildIngestColumnBatch(meta CollectionMeta) bool {
	if c == nil || c.nativeJSON != nil || c.RLSEnabled() {
		return false
	}
	if c.manager != nil && c.manager.changeStreamEnabled() {
		return false
	}
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled ||
		normalizedDocumentFormat(meta.Options.DocumentFormat) != DocumentFormatJSON ||
		len(meta.Indexes) != 0 || len(meta.TextIndexes) != 0 || len(meta.VectorIndexes) != 0 ||
		cfg.RetainedPayload != ColumnRetainedPayloadNonColumn ||
		columnRetainedPayloadEffectiveEncoding(cfg) != ColumnRetainedPayloadEncodingSemanticStreamV1 {
		return false
	}
	if _, normalized := cosineNormalizedF32V1Definition(meta); normalized {
		return false
	}
	return true
}

// canBulkAtomicCommitIngestColumnBatch reports whether an append-only column
// collection is eligible for crash-safe direct columnar bulk commit under
// durable command-WAL mode: immutable checksummed column assets are fsynced and
// published directly to the column manifest root (omitting JSON document
// construction and per-batch JSON command-WAL payloads), and IngestFiles seals
// the resulting durable root via DB.Checkpoint() before returning.
func (c *Collection) canBulkAtomicCommitIngestColumnBatch(meta CollectionMeta) bool {
	if c == nil || c.db == nil || !c.canPrebuildIngestColumnBatch(meta) {
		return false
	}
	if c.manager != nil && c.manager.changeStreamEnabled() {
		return false
	}
	if !c.db.CommandWALEnabled() || c.db.DurabilityMode() != backenddb.DurabilityDurable {
		return false
	}
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.OmitPrimaryKeyIndex || len(cfg.AggregateMetadata) != 0 {
		return false
	}
	if cfg.ActiveManifest != nil && cfg.ActiveManifest.Format == columnSourceDirectoryFormatV2 {
		return false
	}
	if !columnStoreHasTypedColumnPartOwners(*cfg) {
		return false
	}
	layout, err := ResolveTypedStorageLayout(meta)
	if err != nil || layout.EnsurePublicationSupported() != nil {
		return false
	}
	return true
}

func reconstructIngestPrebuiltDocuments(cfg ColumnStoreConfig, entries []noIndexBatchEntry, declaredRows []columnDeclaredRow) ([][]byte, [][]byte, error) {
	if len(entries) != len(declaredRows) {
		return nil, nil, errors.New("collections: ingest prebuilt omitted documents length mismatch")
	}
	outIDs := make([][]byte, len(entries))
	outDocs := make([][]byte, len(entries))
	var arena []byte
	for i := range entries {
		var err error
		var doc []byte
		arena, doc, err = reconstructColumnJSONDocumentProjectedInto(arena, cfg, nil, declaredRows[i].Values, nil, nil)
		if err != nil {
			return nil, nil, err
		}
		outIDs[i] = entries[i].id
		outDocs[i] = doc
	}
	return outIDs, outDocs, nil
}

func (c *Collection) prepareIngestColumnBatch(ids, documents [][]byte, maxWorkers int) (*ingestPrebuiltColumnBatch, error) {
	return c.prepareIngestColumnBatchWithOptions(ids, documents, maxWorkers, ingestColumnPrebuildOptions{})
}

func (c *Collection) prepareIngestColumnBatchWithOptions(ids, documents [][]byte, maxWorkers int, opts ingestColumnPrebuildOptions) (*ingestPrebuiltColumnBatch, error) {
	start := time.Now()
	meta := c.currentMeta()
	if !c.canPrebuildIngestColumnBatch(meta) {
		return nil, ErrPreparedInsertIneligible
	}
	cfg := meta.Options.ColumnStore
	useBulkAtomicCommit := opts.bulkAtomicCommit && opts.omittedDocuments && opts.allProjectedDeclared && c.canBulkAtomicCommitIngestColumnBatch(meta)

	if opts.compactBucket != nil {
		bucket := opts.compactBucket
		rowCount := bucket.rows
		if !opts.omittedDocuments || !opts.allProjectedDeclared ||
			cfg.SchemaHash != opts.declaredSchemaHash || len(cfg.Columns) == 0 || len(bucket.cols) != len(cfg.Columns) {
			return nil, ErrPreparedInsertIneligible
		}
		if rowCount == 0 {
			return nil, nil
		}
		order, err := compactBucketDuplicateCheckAndOrder(bucket, opts.compactPresorted)
		if err != nil {
			return nil, err
		}
		if !useBulkAtomicCommit {
			// Eligibility changed concurrently (e.g. change stream enabled) or bulk
			// atomic commit is inactive: reconstruct JSON documents and fall through
			// to the standard prebuilt path without building discarded images.
			recIDs, recDocs, recErr := reconstructIngestDocumentsFromCompactBucket(*cfg, bucket, order)
			if recErr != nil {
				return nil, recErr
			}
			return c.prepareIngestColumnBatchWithOptions(recIDs, recDocs, maxWorkers, ingestColumnPrebuildOptions{
				trustedValidJSON: true,
			})
		}
		rowAssetConfig := columnStoreRowAssetConfig(*cfg)
		rowAssetIdx, err := compactBucketRowAssetIndices(cfg.Columns, rowAssetConfig.Columns)
		if err != nil {
			return nil, err
		}
		view := &compactBucketRowView{
			bucket:                       bucket,
			order:                        order,
			rowAssetIdx:                  rowAssetIdx,
			implicitEmptyRetainedLocator: columnStoreUsesImplicitRetainedLocator(*cfg),
		}
		var preparedTypedImage *preparedTypedColumnPartImage
		if columnStoreHasTypedColumnPartOwners(*cfg) {
			typedBatch, prepErr := prepareTypedColumnPartBatchFromCompactBucketViewForConfigWithVectorIndexFields(*cfg, 0, view, maxWorkers, opts.compactScratch, vectorIndexFieldsFromMeta(meta))
			if prepErr != nil {
				return nil, prepErr
			}
			preparedTypedImage, prepErr = prepareTypedColumnPartImageFromPreparedBatch(typedBatch)
			typedBatch.release()
			if prepErr != nil {
				return nil, prepErr
			}
		}
		var preparedRowAsset *preparedColumnRowAssetImage
		if cfg.AssetManager != nil && cfg.AssetManager.Namespace != "" {
			preparedRowAsset, err = encodePreparedColumnRowAssetImageFromSource(columnPhysicalAssetEncodeInput{
				Collection: meta.Name,
				Namespace:  cfg.AssetManager.Namespace,
				Operation:  ColumnPublishOperationInsert,
				SchemaHash: cfg.SchemaHash,
				Columns:    rowAssetConfig.Columns,
			}, view)
			if err != nil {
				return nil, err
			}
		}
		return &ingestPrebuiltColumnBatch{
			meta:               preparedInsertSchemaMeta(meta),
			rowCount:           rowCount,
			omittedDocuments:   true,
			bulkAtomicCommit:   useBulkAtomicCommit,
			compactBucket:      bucket,
			compactOrder:       order,
			preparedTypedImage: preparedTypedImage,
			preparedRowAsset:   preparedRowAsset,
			prepareElapsed:     time.Since(start),
		}, nil
	}

	rowCount := len(ids)
	omittedDocuments := opts.omittedDocuments
	if omittedDocuments {
		if len(documents) != rowCount {
			documents = make([][]byte, rowCount)
		}
	} else if len(documents) != rowCount {
		return nil, errors.New("collections: ingest prebuilt batch ids/documents length mismatch")
	}

	hasPreDecoded := len(opts.declaredRows) == rowCount && rowCount > 0
	if hasPreDecoded {
		if cfg.SchemaHash != opts.declaredSchemaHash || len(cfg.Columns) == 0 || len(opts.declaredRows[0].Values) != len(cfg.Columns) {
			if omittedDocuments {
				return nil, ErrPreparedInsertIneligible
			}
			hasPreDecoded = false
		}
	}
	if omittedDocuments && !hasPreDecoded {
		return nil, ErrPreparedInsertIneligible
	}

	entries := make([]noIndexBatchEntry, rowCount)
	presorted := true
	for i := 0; i < rowCount; i++ {
		if presorted && i > 0 && bytes.Compare(ids[i-1], ids[i]) > 0 {
			presorted = false
		}
	}

	var orderedDeclaredRows []columnDeclaredRow
	if presorted {
		for i := 0; i < rowCount; i++ {
			entries[i] = noIndexBatchEntry{id: ids[i], document: documents[i]}
		}
		if hasPreDecoded {
			orderedDeclaredRows = opts.declaredRows
		}
	} else {
		order := make([]int, rowCount)
		for i := range order {
			order[i] = i
		}
		sort.Slice(order, func(i, j int) bool { return bytes.Compare(ids[order[i]], ids[order[j]]) < 0 })
		if hasPreDecoded {
			orderedDeclaredRows = make([]columnDeclaredRow, rowCount)
		}
		for i, origIdx := range order {
			entries[i] = noIndexBatchEntry{id: ids[origIdx], document: documents[origIdx]}
			if hasPreDecoded {
				orderedDeclaredRows[i] = opts.declaredRows[origIdx]
			}
		}
	}
	for i := 1; i < len(entries); i++ {
		if bytes.Equal(entries[i-1].id, entries[i].id) {
			return nil, ErrDuplicateDocumentID
		}
	}

	if omittedDocuments && !useBulkAtomicCommit && ((c.db != nil && c.db.CommandWALEnabled()) || (c.manager != nil && c.manager.changeStreamEnabled())) {
		recIDs, recDocs, recErr := reconstructIngestPrebuiltDocuments(*cfg, entries, orderedDeclaredRows)
		if recErr != nil {
			return nil, recErr
		}
		for i := range entries {
			entries[i].document = recDocs[i]
		}
		ids = recIDs
		documents = recDocs
		omittedDocuments = false
	}

	if useBulkAtomicCommit && hasPreDecoded && omittedDocuments {
		if columnStoreUsesImplicitRetainedLocator(*cfg) {
			for i := range orderedDeclaredRows {
				if orderedDeclaredRows[i].RetainedLocator == 0 {
					orderedDeclaredRows[i].RetainedLocator = semanticStreamPackedLocatorEmptyObject
				}
			}
		}
		var preparedTypedImage *preparedTypedColumnPartImage
		if columnStoreHasTypedColumnPartOwners(*cfg) {
			typedBatch, prepErr := prepareTypedColumnPartBatchFromSourceWithVectorIndexFields(*cfg, 0, newTypedColumnDeclaredRowSource(cfg.Columns, orderedDeclaredRows), vectorIndexFieldsFromMeta(meta))
			if prepErr != nil {
				return nil, prepErr
			}
			preparedTypedImage, prepErr = prepareTypedColumnPartImageFromPreparedBatch(typedBatch)
			typedBatch.release()
			if prepErr != nil {
				return nil, prepErr
			}
		}
		var preparedRowAsset *preparedColumnRowAssetImage
		if cfg.AssetManager != nil && cfg.AssetManager.Namespace != "" {
			rowAssetConfig := columnStoreRowAssetConfig(*cfg)
			rowAssetRows, releaseRows, projErr := projectColumnDeclaredRowsForColumnsPooled(cfg.Columns, rowAssetConfig.Columns, orderedDeclaredRows)
			if projErr != nil {
				return nil, projErr
			}
			var rowErr error
			preparedRowAsset, rowErr = encodePreparedColumnRowAssetImage(columnPhysicalAssetEncodeInput{
				Collection: meta.Name,
				Namespace:  cfg.AssetManager.Namespace,
				Operation:  ColumnPublishOperationInsert,
				SchemaHash: cfg.SchemaHash,
				Columns:    rowAssetConfig.Columns,
				Rows:       rowAssetRows,
			})
			if releaseRows != nil {
				releaseRows()
			}
			if rowErr != nil {
				return nil, rowErr
			}
		}
		return &ingestPrebuiltColumnBatch{
			meta:             preparedInsertSchemaMeta(meta),
			rowCount:         rowCount,
			ids:              ids,
			documents:        documents,
			omittedDocuments: true,
			bulkAtomicCommit: true,
			entries:          entries,
			retained: columnRetainedPayloadStorageDocuments{
				declaredRows:       orderedDeclaredRows,
				declaredValueSlabs: opts.declaredValueSlabs,
				declaredRowsReady:  true,
			},
			preparedTypedImage: preparedTypedImage,
			preparedRowAsset:   preparedRowAsset,
			prepareElapsed:     time.Since(start),
		}, nil
	}

	orderedIDs := make([][]byte, len(entries))
	orderedDocs := make([][]byte, len(entries))
	for i := range entries {
		orderedIDs[i] = entries[i].id
		orderedDocs[i] = entries[i].document
	}

	type prebuiltWALResult struct {
		payload    []byte
		lease      *commandWALPayloadBufLease
		durability backenddb.DurabilityMode
		err        error
	}
	var walDone chan prebuiltWALResult
	if c.db != nil && c.db.CommandWALEnabled() {
		walDB := c.db
		walDurability := walDB.DurabilityMode()
		walName := meta.Name
		walDone = make(chan prebuiltWALResult, 1)
		go func() {
			docs := collectionDocumentsFromNoIndexEntries(entries)
			lease := acquireCommandWALPayloadBuf()
			payload, encodeErr := encodeCollectionInsertBatchWALWithStats(lease.buf[:0], walDB, walName, docs, walDurability)
			if encodeErr != nil {
				releaseCommandWALPayloadBuf(lease)
				lease = nil
			} else {
				lease.buf = payload
			}
			walDone <- prebuiltWALResult{payload: payload, lease: lease, durability: walDurability, err: encodeErr}
		}()
	}
	waitWAL := func() prebuiltWALResult {
		if walDone == nil {
			return prebuiltWALResult{}
		}
		res := <-walDone
		walDone = nil
		return res
	}
	defer func() {
		res := waitWAL()
		releaseCommandWALPayloadBuf(res.lease)
	}()

	var preDecodedSlabs [][]columnDeclaredValue
	if hasPreDecoded {
		preDecodedSlabs = opts.declaredValueSlabs
	}
	retained, err := prepareColumnRetainedSemanticStreamV1StorageDocumentsWithIDsConstructionOptions(
		*cfg,
		orderedIDs,
		orderedDocs,
		0,
		false,
		maxWorkers,
		c.semanticStreamBlockIDAllocator(nil, nil),
		columnRetainedSemanticStreamV1PrepareOptions{
			trustedValidJSON:       opts.trustedValidJSON,
			allProjectedDeclared:   hasPreDecoded && opts.allProjectedDeclared,
			preDecodedDeclaredRows: orderedDeclaredRows,
			preDecodedValueSlabs:   preDecodedSlabs,
		},
	)
	if err != nil {
		return nil, err
	}

	var typedBatch *typedColumnAdapterPreparedBatch
	var preparedTypedImage *preparedTypedColumnPartImage
	var preparedRowAsset *preparedColumnRowAssetImage
	typedBatchOwned := false
	retainedOwned := false
	defer func() {
		if !typedBatchOwned {
			typedBatch.release()
		}
		if !retainedOwned {
			if retained.semanticStreamBlocks != nil {
				resetCollectionRunTable(retained.semanticStreamBlocks)
			}
			// On error, caller retains ownership of opts.declaredValueSlabs.
			if !hasPreDecoded && len(retained.declaredValueSlabs) > 0 {
				releaseColumnDeclaredValueSlabs(retained.declaredValueSlabs)
			}
		}
	}()
	if retained.declaredRowsReady && len(retained.declaredRows) == len(entries) {
		if columnStoreHasTypedColumnPartOwners(*cfg) {
			typedBatch, err = prepareTypedColumnPartBatchFromSourceWithVectorIndexFields(*cfg, 0, newTypedColumnDeclaredRowSource(cfg.Columns, retained.declaredRows), vectorIndexFieldsFromMeta(meta))
			if err != nil {
				return nil, err
			}
			preparedTypedImage, err = prepareTypedColumnPartImageFromPreparedBatch(typedBatch)
			if err != nil {
				return nil, err
			}
		}
		if cfg.AssetManager.Namespace != "" {
			rowAssetConfig := columnStoreRowAssetConfig(*cfg)
			rowAssetRows, releaseRows, projErr := projectColumnDeclaredRowsForColumnsPooled(cfg.Columns, rowAssetConfig.Columns, retained.declaredRows)
			if projErr != nil {
				return nil, projErr
			}
			preparedRowAsset, err = encodePreparedColumnRowAssetImage(columnPhysicalAssetEncodeInput{
				Collection: meta.Name,
				Namespace:  cfg.AssetManager.Namespace,
				Operation:  ColumnPublishOperationInsert,
				SchemaHash: cfg.SchemaHash,
				Columns:    rowAssetConfig.Columns,
				Rows:       rowAssetRows,
			})
			if releaseRows != nil {
				releaseRows()
			}
			if err != nil {
				return nil, err
			}
		}
	}

	walRes := waitWAL()
	if walRes.err != nil {
		return nil, walRes.err
	}

	typedBatchOwned = true
	retainedOwned = true
	return &ingestPrebuiltColumnBatch{
		meta:               preparedInsertSchemaMeta(meta),
		rowCount:           rowCount,
		ids:                ids,
		documents:          documents,
		omittedDocuments:   omittedDocuments,
		entries:            entries,
		retained:           retained,
		typedBatch:         typedBatch,
		preparedTypedImage: preparedTypedImage,
		preparedRowAsset:   preparedRowAsset,
		walPayload:         walRes.payload,
		walPayloadLease:    walRes.lease,
		walDurability:      walRes.durability,
		prepareElapsed:     time.Since(start),
	}, nil
}

// commitIngestBulkColumnBatch publishes an eligible prebuilt append-only column
// batch directly to the collection's column manifest root without writing a
// JSON command-WAL payload. Immutable checksummed column assets are fsynced and
// attached as stable durable resources on the published root; callers MUST call
// DB.Checkpoint() before acknowledging durable ingest completion.
//
// When usedBulk is false and err is nil, prebuilt was NOT released and the
// caller should fall back to commitIngestPrebuiltColumnBatch.
func (c *Collection) commitIngestBulkColumnBatch(ctx context.Context, prebuilt *ingestPrebuiltColumnBatch, releaseFn func(*ingestPrebuiltColumnBatch)) (inserted int64, usedBulk bool, retErr error) {
	if prebuilt == nil || prebuilt.rowCount == 0 {
		if prebuilt != nil && !prebuilt.released.Load() {
			if releaseFn != nil {
				releaseFn(prebuilt)
			} else {
				prebuilt.release()
			}
		}
		return 0, true, nil
	}
	if !prebuilt.bulkAtomicCommit || !prebuilt.omittedDocuments || prebuilt.preparedTypedImage == nil || prebuilt.preparedRowAsset == nil {
		return 0, false, nil
	}
	if err := ctx.Err(); err != nil {
		if !prebuilt.released.Load() {
			if releaseFn != nil {
				releaseFn(prebuilt)
			} else {
				prebuilt.release()
			}
		}
		return 0, true, err
	}

	releasePrebuilt := func() {
		if !prebuilt.released.Load() {
			if releaseFn != nil {
				releaseFn(prebuilt)
			} else {
				prebuilt.release()
			}
		}
	}
	defer func() {
		if usedBulk {
			releasePrebuilt()
		}
	}()

	unlockSchema := c.lockCollectionSchemaRead()
	defer unlockSchema()
	if c == nil {
		usedBulk = true
		return 0, true, errCollectionNil
	}
	if c.db == nil {
		usedBulk = true
		return 0, true, errCollectionDBNil
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		usedBulk = true
		return 0, true, err
	}
	admissionState := c.lockCollectionCommandWALAdmission()
	defer admissionState.unlock()

	c.ensureAutoCompactionStartedSchemaLocked()
	c.notifyBackgroundColumnCompactionWrite()
	defer func() {
		if usedBulk && retErr == nil {
			c.notifyBackgroundColumnCompactionWrite()
		}
	}()

	var (
		rowSource         columnDeclaredRowSource
		declaredRows      []columnDeclaredRow
		declaredRowsReady bool
	)
	if prebuilt.compactBucket != nil {
		var rowAssetIdx []int
		if cfg := prebuilt.meta.Options.ColumnStore; cfg != nil {
			rowAssetCfg := columnStoreRowAssetConfig(*cfg)
			var idxErr error
			rowAssetIdx, idxErr = compactBucketRowAssetIndices(cfg.Columns, rowAssetCfg.Columns)
			if idxErr != nil {
				return 0, false, nil
			}
		}
		rowSource = &compactBucketRowView{
			bucket:      prebuilt.compactBucket,
			order:       prebuilt.compactOrder,
			rowAssetIdx: rowAssetIdx,
		}
	} else if prebuilt.retained.declaredRowsReady && len(prebuilt.retained.declaredRows) == prebuilt.rowCount {
		declaredRows = prebuilt.retained.declaredRows
		declaredRowsReady = true
	} else {
		return 0, false, nil
	}

	if coord := c.collectionSchemaCoordinator(); coord != nil {
		coord.liveDocCount.beginMutation()
		defer func() {
			if !usedBulk {
				coord.liveDocCount.endMutationNoop()
				return
			}
			if retErr == nil {
				coord.liveDocCount.endMutation(int64(prebuilt.rowCount))
			} else if backenddb.CommitPublicationAccepted(retErr) || errors.Is(retErr, ErrCommitAmbiguous) {
				coord.liveDocCount.endMutationInvalidate()
			} else {
				coord.liveDocCount.endMutationNoop()
			}
		}()
	}

	unlockMutation := c.lockMutation()
	defer unlockMutation.Unlock()

	var lastErr error
	var activePlanLease *columnPublishPlanLease
	defer func() {
		activePlanLease.releaseActiveBuildOnExit()
	}()
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			usedBulk = true
			return 0, true, err
		}
		snap := c.db.AcquireSnapshot()
		if snap == nil {
			usedBulk = true
			return 0, true, backenddb.ErrClosed
		}
		state, stateOK := snap.StateToken()
		catalog, catErr := c.catalogForSnapshot(snap)
		_ = snap.Close()
		if !stateOK {
			usedBulk = true
			return 0, true, backenddb.ErrClosed
		}
		if catErr != nil {
			if isRetriableCollectionMutationError(catErr) {
				lastErr = catErr
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			usedBulk = true
			return 0, true, catErr
		}
		if catalog == nil {
			usedBulk = true
			return 0, true, errCollectionNotFound
		}
		baseMeta := catalog.meta
		if !sameCollectionMetaIgnoringColumnManifestProgress(baseMeta, prebuilt.meta) {
			return 0, false, nil
		}
		if !c.canBulkAtomicCommitIngestColumnBatch(baseMeta) {
			return 0, false, nil
		}
		appliedLSN := state.AppliedCommandLSN
		if appliedLSN == 0 || (baseMeta.Options.ColumnStore != nil && baseMeta.Options.ColumnStore.RecoveryAuthoritativeAppliedCommandLSN > appliedLSN) {
			// No durable command-WAL baseline LSN yet (e.g. collection created
			// before command WAL was enabled). Fall back once to the standard
			// command-WAL path to establish LSN >= 1.
			return 0, false, nil
		}

		columnRootName := collectionColumnManifestRootName(baseMeta.Name)
		columnBaseRoot := catalog.rootID(columnRootName)
		rootNames := []string{columnRootName}
		baseRootIDs := map[string]uint64{columnRootName: columnBaseRoot}

		pubInput := columnWritePublishInput{
			meta:               baseMeta,
			catalog:            catalog,
			baseCommitSeq:      state.CommitSeq,
			baseSystemRoot:     state.SystemRootPageID,
			rootNames:          rootNames,
			baseRootIDs:        baseRootIDs,
			operation:          ColumnPublishOperationInsert,
			rows:               prebuilt.rowCount,
			declaredRows:       declaredRows,
			declaredRowsReady:  declaredRowsReady,
			rowSource:          rowSource,
			preparedTypedImage: prebuilt.preparedTypedImage,
			preparedRowAsset:   prebuilt.preparedRowAsset,
		}
		planLease, err := c.prepareColumnPublishPlanLease(pubInput, columnBaseRoot, appliedLSN)
		if err != nil {
			if isRetriableCollectionMutationError(err) {
				lastErr = err
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			usedBulk = true
			return 0, true, err
		}
		activePlanLease = planLease
		plan, err := planLease.beginInstall(baseMeta.Name, appliedLSN, columnBaseRoot)
		if err != nil {
			err = errors.Join(err, planLease.finishFailure(err))
			usedBulk = true
			return 0, true, err
		}
		columnDelta, err := plan.RootDelta.OrderedRootDeltaPublishInput()
		if err != nil {
			err = errors.Join(err, planLease.finishFailure(err))
			usedBulk = true
			return 0, true, err
		}
		stableResources, durableRequirements, err := planLease.takeDurableClosureForMaintenance()
		if err != nil {
			_ = columnDelta.Iter.Close()
			err = errors.Join(err, planLease.finishFailure(err))
			usedBulk = true
			return 0, true, err
		}
		updatedMeta, err := columnPublishUpdatedMeta(baseMeta, plan)
		if err != nil {
			_ = columnDelta.Iter.Close()
			stableResources.Release()
			err = errors.Join(err, planLease.finishFailure(err))
			usedBulk = true
			return 0, true, err
		}
		preflight := c.columnPublishRootDescriptorPreflight(pubInput, rootNames, baseRootIDs)
		orderedInputs := []backenddb.StorageMaintenanceRootDeltaPublishInput{{
			BaseRoot:                    columnBaseRoot,
			Iter:                        columnDelta.Iter,
			StoragePolicy:               columnDelta.StoragePolicy,
			DurableResources:            stableResources,
			DurableResourceRequirements: durableRequirements,
		}}
		var (
			newSystemRoot uint64
			rootIDs       []uint64
			pubErr        error
			csActive      bool
		)
		func() {
			csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
			defer c.manager.exitChangeStreamCommit(csExclusive)
			if csCaptured {
				csActive = true
				return
			}
			newSystemRoot, rootIDs, pubErr = c.db.PublishOrderedRootDeltaGroupWithPreflightMaintenanceSystemDeltaBuilder(
				storagemaintenance.ColumnAssetRewritePlan(),
				orderedInputs,
				preflight,
				func(rootIDs []uint64) (iterator.UnsafeIterator, error) {
					return c.buildColumnAssetRewriteSystemDeltaIteratorForMetaNoSummaryRefresh(
						baseMeta, updatedMeta, state.CommitSeq, state.SystemRootPageID, rootNames, baseRootIDs, rootIDs,
					)
				},
			)
		}()
		if csActive {
			_ = columnDelta.Iter.Close()
			stableResources.Release()
			if finishErr := planLease.finishFailure(errors.New("collections: change stream active before bulk column publish")); finishErr != nil {
				usedBulk = true
				return 0, true, finishErr
			}
			return 0, false, nil
		}
		if pubErr != nil {
			finishErr := planLease.finishFailure(pubErr)
			if finishErr == nil && columnAssetRewritePublishFailedBeforeApply(pubErr) && isRetriableCollectionMutationError(pubErr) {
				lastErr = pubErr
				waitBeforeCollectionMutationRetry(attempt)
				continue
			}
			usedBulk = true
			return 0, true, errors.Join(pubErr, finishErr)
		}
		if err := planLease.finishCommit(); err != nil {
			usedBulk = true
			return 0, true, err
		}
		if len(rootIDs) != len(rootNames) || rootIDs[0] == 0 {
			usedBulk = true
			return 0, true, unexpectedOrderedRootCountError(baseMeta.Name, len(rootNames), len(rootIDs))
		}
		nextCatalog := cloneCatalogWithRootUpdates(catalog, updatedMeta, rootNames, rootIDs)
		c.setMeta(updatedMeta)
		c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
		c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
		c.invalidateTypedGraphPublication()
		usedBulk = true
		return int64(prebuilt.rowCount), true, nil
	}
	usedBulk = true
	return 0, true, collectionMutationRetryExhausted(lastErr)
}

func (c *Collection) commitIngestPrebuiltColumnBatch(ctx context.Context, prebuilt *ingestPrebuiltColumnBatch, releaseFn func(*ingestPrebuiltColumnBatch)) (int64, PreparedInsertSealReceipt, error) {
	if prebuilt == nil {
		return 0, PreparedInsertSealReceipt{sealed: true}, nil
	}
	if prebuilt.compactBucket != nil {
		if prebuilt.meta.Options.ColumnStore == nil {
			if releaseFn != nil {
				releaseFn(prebuilt)
			} else {
				prebuilt.release()
			}
			return 0, PreparedInsertSealReceipt{}, errors.New("collections: ingest prebuilt missing schema for compact bucket fallback reconstruction")
		}
		recIDs, recDocs, recErr := reconstructIngestDocumentsFromCompactBucket(*prebuilt.meta.Options.ColumnStore, prebuilt.compactBucket, prebuilt.compactOrder)
		if releaseFn != nil {
			releaseFn(prebuilt)
		} else {
			prebuilt.release()
		}
		if recErr != nil {
			return 0, PreparedInsertSealReceipt{}, recErr
		}
		if _, fallbackErr := c.InsertBatchContext(ctx, recIDs, recDocs); fallbackErr != nil {
			return 0, PreparedInsertSealReceipt{}, fallbackErr
		}
		return int64(len(recIDs)), PreparedInsertSealReceipt{sealed: true}, nil
	}
	ids := prebuilt.ids
	docs := prebuilt.documents
	rowCount := int64(len(ids))

	var intent *backenddb.CommandWALIntent
	receiptReturned := false
	defer func() {
		if !receiptReturned && intent != nil {
			intent.ReleaseSealedReceipt()
		}
		if !prebuilt.released.Load() {
			if releaseFn != nil {
				releaseFn(prebuilt)
			} else {
				prebuilt.release()
			}
		}
	}()

	err := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		unlockSchema := c.lockCollectionSchemaRead()
		defer unlockSchema()
		admissionState := c.lockCollectionCommandWALAdmission()
		admission := &admissionState
		defer admission.unlock()

		if prebuilt.omittedDocuments &&
			((c.db != nil && c.db.CommandWALEnabled()) || (c.manager != nil && c.manager.changeStreamEnabled())) {
			if prebuilt.meta.Options.ColumnStore == nil {
				return errors.New("collections: ingest prebuilt missing schema for omitted document reconstruction")
			}
			recIDs, recDocs, recErr := reconstructIngestPrebuiltDocuments(*prebuilt.meta.Options.ColumnStore, prebuilt.entries, prebuilt.retained.declaredRows)
			if recErr != nil {
				return recErr
			}
			for i := range prebuilt.entries {
				prebuilt.entries[i].document = recDocs[i]
			}
			ids = recIDs
			docs = recDocs
			prebuilt.ids = recIDs
			prebuilt.documents = recDocs
			prebuilt.omittedDocuments = false
		}

		if c.manager != nil && c.manager.changeStreamEnabled() {
			// Active change streams require live event emission; passing a nil
			// commandWALIntent causes insertBatchWithCommandWALIntentSchemaLocked
			// to create its own WAL intent and emit change-stream events atomically.
			_, err := c.insertBatchWithCommandWALIntentSchemaLocked(
				ids,
				docs,
				false,
				nil,
				nil,
				insertBatchExecutionOptions{
					admission:       admission,
					returnResultIDs: false,
				},
			)
			return err
		}

		var err error
		if c.db != nil && c.db.CommandWALEnabled() {
			if prebuilt.walPayload != nil &&
				c.db.DurabilityMode() == prebuilt.walDurability &&
				c.currentMeta().Name == prebuilt.meta.Name {
				intent, err = c.db.NewTrustedCommandWALIntent(
					commitlog.CommandKindCollectionInsertBatchByID,
					commitlog.CommandScopeCollection,
					commitlog.PayloadFormatCollectionInsertBatchByIDV1,
					prebuilt.walPayload,
				)
			} else {
				intent, err = c.newCollectionInsertCommandWALIntent(collectionDocumentsFromNoIndexEntries(prebuilt.entries), nil, nil)
			}
			if err != nil {
				return err
			}
			if intent != nil {
				if err = intent.PrepareSealedReceipt(); err != nil {
					return err
				}
			}
		}

		_, err = c.insertBatchWithCommandWALIntentSchemaLocked(
			ids,
			docs,
			false,
			nil,
			intent,
			insertBatchExecutionOptions{
				admission:       admission,
				returnResultIDs: false,
				prebuilt:        prebuilt,
			},
		)
		return err
	}()
	if err != nil {
		if errors.Is(err, errIngestPrebuiltSchemaChanged) {
			if intent != nil {
				intent.ReleaseSealedReceipt()
				intent = nil
			}
			fallbackIDs, fallbackDocs := ids, docs
			if prebuilt.omittedDocuments {
				if prebuilt.meta.Options.ColumnStore == nil {
					prebuilt.release()
					return 0, PreparedInsertSealReceipt{}, errors.New("collections: ingest prebuilt missing schema for fallback reconstruction")
				}
				recIDs, recDocs, recErr := reconstructIngestPrebuiltDocuments(*prebuilt.meta.Options.ColumnStore, prebuilt.entries, prebuilt.retained.declaredRows)
				if recErr != nil {
					prebuilt.release()
					return 0, PreparedInsertSealReceipt{}, recErr
				}
				fallbackIDs, fallbackDocs = recIDs, recDocs
			}
			prebuilt.release()
			if _, fallbackErr := c.InsertBatchContext(ctx, fallbackIDs, fallbackDocs); fallbackErr != nil {
				return 0, PreparedInsertSealReceipt{}, fallbackErr
			}
			return rowCount, PreparedInsertSealReceipt{sealed: true}, nil
		}
		return 0, PreparedInsertSealReceipt{}, err
	}
	if intent != nil {
		receiptReturned = true
		return rowCount, PreparedInsertSealReceipt{receipt: intent.ExactSealedReceipt()}, nil
	}
	return rowCount, PreparedInsertSealReceipt{sealed: true}, nil
}
