package collections

import (
	"context"
	"errors"
	"fmt"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/node"
)

// CreateTextIndex adds a collection-native text index and backfills persistent
// roots from the current documents. Explicit v1 indexes backfill postings,
// text-state, and text-stats roots. V2 indexes (the default for new text index
// declarations) backfill document ordinals, docmap, term/stat shells, posting
// blocks, packed norms, optional positions, and status/format roots for v2 BM25F
// serving.
func (c *Collection) CreateTextIndex(def TextIndexDefinition) (*CollectionMeta, TextIndexBackfillStats, error) {
	var emptyStats TextIndexBackfillStats
	if c == nil {
		return nil, emptyStats, errCollectionNil
	}
	if columnStoreOmitPrimaryKeyIndex(c.currentMeta()) {
		return nil, emptyStats, fmt.Errorf("%w: text indexes are unsupported when omit_primary_key_index is enabled", ErrPrimaryKeyIndexOmitted)
	}
	if c.nativeJSON != nil {
		request := nativeTextIndexDDL{create: &def}
		meta, err := c.nativeMutateTextIndex(&request)
		if err != nil && meta == nil {
			return nil, emptyStats, err
		}
		return meta, request.stats, err
	}
	if c.db == nil {
		return nil, emptyStats, errCollectionDBNil
	}
	if c.db.CommandWALEnabled() {
		return nil, emptyStats, fmt.Errorf("%w: collection catalog text index mutation is rejected under command_wal_v2 until catalog text index commands are supported", backenddb.ErrCommandWALRejected)
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		return nil, emptyStats, err
	}
	return c.createTextIndexWithRetry(def, c.createTextIndexOnce)
}

func (c *Collection) createTextIndexWithRetry(def TextIndexDefinition, run func(TextIndexDefinition) (*CollectionMeta, TextIndexBackfillStats, error)) (*CollectionMeta, TextIndexBackfillStats, error) {
	var emptyStats TextIndexBackfillStats
	var lastErr error
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		meta, stats, err := run(def)
		if err == nil {
			return meta, stats, nil
		}
		if backenddb.CommitPublicationAccepted(err) {
			if !isRetriableOrderedRootPublishConflict(err) {
				return nil, emptyStats, err
			}
			return c.reconcileAcceptedTextIndexCreate(def.Name, meta, stats, err)
		}
		if !isRetriableTextIndexMutationError(err) {
			return nil, emptyStats, err
		}
		lastErr = err
		waitBeforeCollectionMutationRetry(attempt)
	}
	return nil, emptyStats, collectionMutationRetryExhausted(lastErr)
}

func (c *Collection) createTextIndexOnce(def TextIndexDefinition) (*CollectionMeta, TextIndexBackfillStats, error) {
	var emptyStats TextIndexBackfillStats
	unlockSchema := c.lockCollectionSchemaWrite()
	defer unlockSchema()
	if err := c.flushCollectionWriteDomainsForSchemaMutation(); err != nil {
		return nil, emptyStats, err
	}

	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, emptyStats, backenddb.ErrClosed
	}
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		_ = snap.Close()
		return nil, emptyStats, err
	}
	if catalog == nil {
		_ = snap.Close()
		return nil, emptyStats, errCollectionNotFound
	}
	if err := rejectCatalogRootOverlaysForWrite(catalog); err != nil {
		_ = snap.Close()
		return nil, emptyStats, err
	}
	baseMeta := catalog.meta
	c.setMeta(baseMeta)
	baseOptions, err := collectionPlannerOptionsForDB(c.db, baseMeta)
	if err != nil {
		_ = snap.Close()
		return nil, emptyStats, err
	}
	baseOptions = collectionOptionsWithTemplateV1Resolver(baseOptions, snap, catalog)
	newMeta, normalizedDef, err := addTextIndexToCollectionMeta(baseMeta, def)
	if err != nil {
		_ = snap.Close()
		return nil, emptyStats, err
	}
	if err := rejectCreateTextIndexOnRetainedColumnField(baseMeta, normalizedDef); err != nil {
		_ = snap.Close()
		return nil, emptyStats, err
	}
	defer func() { _ = snap.Close() }()

	if hook := testBeforeSchemaBackfillPublishHook.ptr.Load(); hook != nil && hook.fn != nil {
		hook.fn("text_index")
	}

	group, err := c.db.BeginRootPublicationBuildGroupFromSnapshot(snap)
	if err != nil {
		return nil, emptyStats, err
	}
	groupClosed := false
	defer func() {
		if !groupClosed {
			_ = group.Close()
		}
	}()

	if err := c.validateMutationRootDescriptors(snap.Pager(), snapshotUserRoot(snap), snapshotSystemRoot(snap), snapshotCommitSeq(snap)); err != nil {
		return nil, emptyStats, err
	}

	primaryRootName := collectionPrimaryRootName(baseMeta.Name)
	var primaryIter iterator.UnsafeIterator
	if catalog.rootID(primaryRootName) != 0 || catalog.nativeText != nil {
		primaryIter, err = collectionIteratorAtCatalogRoot(snap, catalog, primaryRootName, nil, nil, false)
		if err != nil {
			return nil, emptyStats, err
		}
		if primaryIter != nil {
			defer func() { _ = primaryIter.Close() }()
		}
	}

	res, err := buildTextV2PhysicalRootsInGroup(context.Background(), group, textV2ColdBackfillInput{
		PrimaryIter:          primaryIter,
		Meta:                 baseMeta,
		Def:                  normalizedDef,
		PlannerOpts:          baseOptions,
		CheckInlineThreshold: c.db.HasValueLogAppender(),
	})
	if err != nil {
		return nil, emptyStats, err
	}
	if len(res.RootIDs) != len(res.RootNames) {
		return nil, emptyStats, unexpectedOrderedRootCountError(newMeta.Name, len(res.RootNames), len(res.RootIDs))
	}

	baseRootIDs := make(map[string]uint64, len(res.RootNames)+1)
	baseRootIDs[primaryRootName] = catalog.rootID(primaryRootName)
	for _, rootName := range res.RootNames {
		baseRootIDs[rootName] = catalog.rootID(rootName)
	}
	sysIter, err := c.buildSchemaAndRootDescriptorSystemIterator(baseMeta, newMeta, res.RootNames, baseRootIDs, res.RootIDs)
	if err != nil {
		return nil, emptyStats, err
	}
	system := batch.New(nil, int(^uint(0)>>1))
	defer func() { _ = system.Close() }()
	sysErr := drainSystemIteratorToBatch(sysIter, system)
	if closeErr := sysIter.Close(); sysErr == nil && closeErr != nil {
		sysErr = closeErr
	}
	if sysErr != nil {
		return nil, emptyStats, sysErr
	}
	if err := group.BuildNativeSystemDelta(system); err != nil {
		return nil, emptyStats, err
	}

	physical := c.db.NewPhysicalBatch().(*backenddb.Batch)
	defer func() { _ = physical.Close() }()
	if err := physical.SetRootPublicationBuildGroup(group, true); err != nil {
		return nil, emptyStats, err
	}
	if c.db.DurabilityMode() == backenddb.DurabilityDurable {
		err = physical.WriteSync()
	} else {
		err = physical.Write()
	}
	if err != nil {
		return newMeta.copy(), res.Stats, err
	}
	groupClosed = true
	if err := group.Close(); err != nil {
		return newMeta.copy(), res.Stats, err
	}

	var newSystemRoot uint64
	if postSnap := c.db.AcquireSnapshot(); postSnap != nil {
		newSystemRoot = snapshotSystemRoot(postSnap)
		_ = postSnap.Close()
	}
	c.setMeta(newMeta)
	nextCatalog := cloneCatalogAfterSchemaChange(catalog, newMeta, res.RootNames, res.RootIDs)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
	return newMeta.copy(), res.Stats, nil
}

// DropTextIndex removes text index metadata and clears the persistent v1 and
// v2 text root descriptors for the index.
func (c *Collection) DropTextIndex(name string) (*CollectionMeta, error) {
	if err := ValidateIndexName(name); err != nil {
		return nil, err
	}
	if c == nil {
		return nil, errCollectionNil
	}
	if c.nativeJSON != nil {
		return c.nativeMutateTextIndex(&nativeTextIndexDDL{drop: name})
	}
	if c.db == nil {
		return nil, errCollectionDBNil
	}
	if c.db.CommandWALEnabled() {
		return nil, fmt.Errorf("%w: collection catalog text index mutation is rejected under command_wal_v2 until catalog text index commands are supported", backenddb.ErrCommandWALRejected)
	}
	if err := c.ensureWriteDomainOpen(); err != nil {
		return nil, err
	}
	return c.dropTextIndexWithRetry(name, c.dropTextIndexOnce)
}

func (c *Collection) dropTextIndexWithRetry(name string, run func(string) (*CollectionMeta, error)) (*CollectionMeta, error) {
	var lastErr error
	for attempt := 0; attempt < maxCollectionMutationRetries; attempt++ {
		meta, err := run(name)
		if err == nil {
			return meta, nil
		}
		if backenddb.CommitPublicationAccepted(err) {
			if !isRetriableOrderedRootPublishConflict(err) {
				return nil, err
			}
			return c.reconcileAcceptedTextIndexDrop(name, err)
		}
		if !isRetriableTextIndexMutationError(err) {
			return nil, err
		}
		lastErr = err
		waitBeforeCollectionMutationRetry(attempt)
	}
	return nil, collectionMutationRetryExhausted(lastErr)
}

func drainSystemIteratorToBatch(sysIter iterator.UnsafeIterator, dst *batch.Batch) error {
	for sysIter.Valid() {
		key := sysIter.UnsafeKey()
		val, ptr, flags := sysIter.UnsafeEntry()
		if flags&node.FlagTombstone != 0 || sysIter.IsDeleted() {
			if err := dst.Delete(key); err != nil {
				return err
			}
		} else if flags&node.FlagPointer != 0 {
			if err := dst.SetPointer(key, ptr); err != nil {
				return err
			}
		} else {
			if err := dst.Set(key, val); err != nil {
				return err
			}
		}
		sysIter.Next()
	}
	return sysIter.Error()
}

func isRetriableTextIndexMutationError(err error) bool {
	if backenddb.CommitPublicationAccepted(err) {
		return false
	}
	if isRetriableCollectionMutationError(err) {
		return true
	}
	return errors.Is(err, errConcurrentSchemaModification) || errors.Is(err, backenddb.ErrRootPublicationBasisMismatch)
}

func (c *Collection) dropTextIndexOnce(name string) (*CollectionMeta, error) {
	unlockSchema := c.lockCollectionSchemaWrite()
	defer unlockSchema()
	if err := c.flushCollectionWriteDomainsForSchemaMutation(); err != nil {
		return nil, err
	}

	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		_ = snap.Close()
		return nil, err
	}
	if catalog == nil {
		_ = snap.Close()
		return nil, errCollectionNotFound
	}
	if err := rejectCatalogRootOverlaysForWrite(catalog); err != nil {
		_ = snap.Close()
		return nil, err
	}
	baseMeta := catalog.meta
	c.setMeta(baseMeta)
	_ = snap.Close()

	nextTextIndexes := make([]TextIndexDefinition, 0, len(baseMeta.TextIndexes))
	dropped := false
	for _, idx := range baseMeta.TextIndexes {
		if idx.Name == name {
			dropped = true
			continue
		}
		nextTextIndexes = append(nextTextIndexes, idx)
	}
	if !dropped {
		return nil, ErrIndexNotFound
	}
	newMeta, err := normalizeCollectionMeta(CollectionMeta{
		Name:          baseMeta.Name,
		Options:       baseMeta.Options,
		Indexes:       baseMeta.Indexes,
		VectorIndexes: baseMeta.VectorIndexes,
		TextIndexes:   nextTextIndexes,
	})
	if err != nil {
		return nil, err
	}
	encodedMeta, err := encodeCollectionMeta(newMeta)
	if err != nil {
		return nil, err
	}
	clearedRootNames := collectionTextAllRootNames(baseMeta.Name, name)
	newSystemRoot, _, err := c.db.PublishOrderedRootDeltaGroupWithSystemDeltaBuilder(nil, func([]uint64) (iterator.UnsafeIterator, error) {
		return c.buildSchemaOnlySystemDeltaIterator(baseMeta, encodedMeta, clearedRootNames)
	})
	if err != nil {
		return newMeta.copy(), err
	}
	c.setMeta(newMeta)
	clearedRootIDs := make([]uint64, len(clearedRootNames))
	nextCatalog := cloneCatalogAfterSchemaChange(catalog, newMeta, clearedRootNames, clearedRootIDs)
	c.rememberCatalogAtSystemRoot(newSystemRoot, nextCatalog)
	c.noteWriteDomainCatalog(newSystemRoot, nextCatalog)
	return newMeta.copy(), nil
}

func (c *Collection) reconcileAcceptedTextIndexCreate(name string, desired *CollectionMeta, stats TextIndexBackfillStats, publicationErr error) (*CollectionMeta, TextIndexBackfillStats, error) {
	var emptyStats TextIndexBackfillStats
	if desired == nil {
		return nil, emptyStats, publicationErr
	}
	desiredDef, ok := findTextIndex(desired.TextIndexes, name)
	if !ok {
		return nil, emptyStats, publicationErr
	}
	unlockSchema := c.lockCollectionSchemaWrite()
	defer unlockSchema()
	if err := c.db.Checkpoint(); err != nil {
		return nil, emptyStats, errors.Join(publicationErr, fmt.Errorf("collections: settle accepted text index create: %w", err))
	}
	catalog, err := c.loadCurrentCatalogForAcceptedTextIndexMutation()
	if err != nil {
		return nil, emptyStats, errors.Join(publicationErr, err)
	}
	got, ok := findTextIndex(catalog.meta.TextIndexes, desiredDef.Name)
	if !ok || !textIndexDefinitionValuesEqual(got, desiredDef) {
		return nil, emptyStats, errors.Join(publicationErr, fmt.Errorf("collections: accepted text index create did not reconcile exact index %q", desiredDef.Name))
	}
	return catalog.meta.copy(), stats, nil
}

func (c *Collection) reconcileAcceptedTextIndexDrop(name string, publicationErr error) (*CollectionMeta, error) {
	unlockSchema := c.lockCollectionSchemaWrite()
	defer unlockSchema()
	if err := c.db.Checkpoint(); err != nil {
		return nil, errors.Join(publicationErr, fmt.Errorf("collections: settle accepted text index drop: %w", err))
	}
	catalog, err := c.loadCurrentCatalogForAcceptedTextIndexMutation()
	if err != nil {
		return nil, errors.Join(publicationErr, err)
	}
	if _, ok := findTextIndex(catalog.meta.TextIndexes, name); ok {
		return nil, errors.Join(publicationErr, fmt.Errorf("collections: accepted text index drop left index %q present", name))
	}
	return catalog.meta.copy(), nil
}

func (c *Collection) loadCurrentCatalogForAcceptedTextIndexMutation() (*collectionCatalog, error) {
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return nil, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := loadCollectionCatalog(snap, c.currentMeta().Name)
	if err != nil {
		return nil, err
	}
	if catalog == nil {
		return nil, errCollectionNotFound
	}
	c.setMeta(catalog.meta)
	c.rememberCatalog(snap, catalog)
	c.noteWriteDomainCatalog(snapshotSystemRoot(snap), catalog)
	return catalog, nil
}

// TextIndexStorageStats validates and summarizes persistent text roots for a
// declared text index. It scans durable text roots and is intended for
// maintenance/accounting/benchmark use; serving health paths should prefer the
// lightweight TextIndexStatus.
func (c *Collection) TextIndexStorageStats(indexName string) (TextIndexStorageStats, error) {
	return c.textIndexStorageStatsWithOptions(indexName, true)
}

func (c *Collection) textIndexStorageStatsForMaintenance(indexName string) (TextIndexStorageStats, error) {
	return c.textIndexStorageStatsWithOptionsContext(context.Background(), indexName, false)
}

func (c *Collection) textIndexStorageStatsForMaintenanceContext(ctx context.Context, indexName string) (TextIndexStorageStats, error) {
	return c.textIndexStorageStatsWithOptionsContext(ctx, indexName, false)
}

func (c *Collection) textIndexStorageStatsWithOptions(indexName string, validatePositions bool) (TextIndexStorageStats, error) {
	return c.textIndexStorageStatsWithOptionsContext(context.Background(), indexName, validatePositions)
}

func (c *Collection) textIndexStorageStatsWithOptionsContext(ctx context.Context, indexName string, validatePositions bool) (TextIndexStorageStats, error) {
	var stats TextIndexStorageStats
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
	}
	if err := ValidateIndexName(indexName); err != nil {
		return stats, err
	}
	if c == nil {
		return stats, errCollectionNil
	}
	if c.nativeJSON != nil {
		return c.nativeTextStorageStatsContext(ctx, indexName)
	}
	if c.db == nil {
		return stats, errCollectionDBNil
	}
	snap := c.db.AcquireSnapshot()
	if snap == nil {
		return stats, backenddb.ErrClosed
	}
	defer func() { _ = snap.Close() }()
	catalog, err := c.catalogForSnapshot(snap)
	if err != nil {
		return stats, err
	}
	if catalog == nil {
		return stats, errCollectionNotFound
	}
	def, ok := findTextIndex(catalog.meta.TextIndexes, indexName)
	if !ok {
		return stats, ErrIndexNotFound
	}
	if def.Version == TextIndexVersionV2 {
		return inspectTextV2IndexStorageWithOptionsContext(ctx, snap, catalog, def, nil, validatePositions)
	}
	return inspectTextIndexStorageContext(ctx, snap, catalog, def)
}

func addTextIndexToCollectionMeta(meta CollectionMeta, def TextIndexDefinition) (CollectionMeta, TextIndexDefinition, error) {
	if _, ok := findIndex(meta.Indexes, def.Name); ok {
		return CollectionMeta{}, TextIndexDefinition{}, fmt.Errorf("collections: duplicate index %q", def.Name)
	}
	if _, ok := findVectorIndex(meta.VectorIndexes, def.Name); ok {
		return CollectionMeta{}, TextIndexDefinition{}, fmt.Errorf("collections: duplicate index %q", def.Name)
	}
	if _, ok := findTextIndex(meta.TextIndexes, def.Name); ok {
		return CollectionMeta{}, TextIndexDefinition{}, fmt.Errorf("collections: duplicate index %q", def.Name)
	}
	candidate := CollectionMeta{
		Name:          meta.Name,
		Options:       meta.Options,
		Indexes:       append([]IndexDefinition(nil), meta.Indexes...),
		VectorIndexes: copyVectorIndexDefinitions(meta.VectorIndexes),
		TextIndexes:   append(copyTextIndexDefinitions(meta.TextIndexes), def),
	}
	normalized, err := normalizeCollectionMeta(candidate)
	if err != nil {
		return CollectionMeta{}, TextIndexDefinition{}, err
	}
	normalizedDef, ok := findTextIndex(normalized.TextIndexes, def.Name)
	if !ok {
		return CollectionMeta{}, TextIndexDefinition{}, fmt.Errorf("collections: normalized text index %q not found", def.Name)
	}
	return normalized, normalizedDef, nil
}

func rejectCreateTextIndexOnRetainedColumnField(meta CollectionMeta, def TextIndexDefinition) error {
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled || cfg.RetainedPayload == ColumnRetainedPayloadFull {
		return nil
	}
	if cfg.RetainedPayload == ColumnRetainedPayloadNone {
		return fmt.Errorf("collections: CreateTextIndex on retained-payload-none collection is unsupported because primary rows retain no JSON payload for text index backfill")
	}
	for _, field := range def.Fields {
		fieldPath := field.Field
		for _, col := range cfg.Columns {
			columnPath := col.Path
			if columnRetainedPayloadPathOverlaps(fieldPath, columnPath) {
				return fmt.Errorf("collections: CreateTextIndex on retained-payload column field %q is unsupported because primary rows omit declared column payloads", fieldPath)
			}
		}
	}
	return nil
}
