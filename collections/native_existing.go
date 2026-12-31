package collections

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
	"weak"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/dictdb"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
)

type nativeOpenCacheEntry struct {
	incarnation      uint64
	schema           weak.Pointer[nativeSchemaState]
	meta             CollectionMeta
	coord            *collectionSchemaCoordinator
	rowTemplateCache catalogRowTemplateCache
	sharedCol        atomic.Pointer[Collection]
}

func (e *nativeOpenCacheEntry) sharedCollection(m *CollectionManager, name string) *Collection {
	if col := e.sharedCol.Load(); col != nil {
		return col
	}
	col := newOpenedNativeCollection(m, name, e)
	if e.sharedCol.CompareAndSwap(nil, col) {
		return col
	}
	return e.sharedCol.Load()
}

type nativeCollectionNotFoundError struct{}

var (
	nativeCollectionNotFoundMsg       = ErrCollectionNotFound.Error() + "\n" + tree.ErrKeyNotFound.Error()
	errNativeCollectionNotFound error = nativeCollectionNotFoundError{}
)

func (nativeCollectionNotFoundError) Error() string {
	return nativeCollectionNotFoundMsg
}

func (nativeCollectionNotFoundError) Is(target error) bool {
	return target == ErrCollectionNotFound || target == tree.ErrKeyNotFound
}

func (nativeCollectionNotFoundError) Unwrap() []error {
	return []error{ErrCollectionNotFound, tree.ErrKeyNotFound}
}

func newOpenedNativeCollection(m *CollectionManager, name string, entry *nativeOpenCacheEntry) *Collection {
	col := &Collection{
		manager:                 m,
		nativeJSON:              m.nativeJSON,
		nativeIncarnation:       entry.incarnation,
		nativeSchemaCoordinator: entry.coord,
		name:                    name,
		rowTemplateCache:        &entry.rowTemplateCache,
	}
	col.setMetaPtr(&entry.meta)
	if tid := entry.rowTemplateCache.rowTemplateID.Load(); tid != 0 {
		col.rowTemplateID.Store(tid)
	}
	if compiled := entry.rowTemplateCache.rowSchemaCompiled.Load(); compiled != nil {
		col.rowSchemaCompiled.Store(compiled)
	}
	return col
}

var nativeBulkCapacityDrainHook atomic.Pointer[func()]

func setNativeBulkCapacityDrainHookForTest(fn func()) func() {
	var next *func()
	if fn != nil {
		f := fn
		next = &f
	}
	prev := nativeBulkCapacityDrainHook.Swap(next)
	return func() {
		nativeBulkCapacityDrainHook.Store(prev)
	}
}

func isRetryableBulkCapacityRefusal(err error, journal *nativeOperationJournal) bool {
	if !errors.Is(err, memtable.ErrCOWCapacity) && !errors.Is(err, dictdb.ErrReadDefinitionCapacity) {
		return false
	}
	if errors.Is(err, ErrCommitAmbiguous) || errors.Is(err, backenddb.ErrClosed) || backenddb.CommitPublicationAccepted(err) {
		return false
	}
	if journal != nil && (journal.completion.AssignedLSN() != 0 || journal.completion.Attempted()) {
		return false
	}
	return true
}

// OpenCollectionShared opens a collection by name and, for native collections
// on a warm semantic cut, returns a shared cached *Collection handle without
// allocating a per-open wrapper.
//
// Callers MUST treat the returned handle as shared across openers: handle-scoped
// diagnostic fields such as LastInsertStats, LastUpdateStats, and
// LastDocumentScanStats are NOT isolated per caller. Intended for internal SQL
// and transaction execution paths that never read per-handle stats. Exported
// OpenCollection continues to return an independent handle per call.
func (m *CollectionManager) OpenCollectionShared(name string) (*Collection, error) {
	if m != nil && m.isPrivateStagingCollection(name) {
		return nil, ErrCollectionNotFound
	}
	if m != nil && m.nativeJSON != nil {
		if m.isClosing() {
			return nil, backenddb.ErrClosed
		}
		col, err := m.openNativeCollectionWithShared(name, true)
		if err != nil {
			return nil, err
		}
		if m.isPrivateStagingCollection(name) || col.currentMeta().PrivateStaging || m.collectionRequiresUnavailableRLS(col.currentMeta()) {
			return nil, ErrCollectionNotFound
		}
		return col, nil
	}
	return m.OpenCollection(name)
}

func nativeCachedMetaFromCut(cut backenddb.NativeSemanticBorrowedCut, db *backenddb.DB, name string) (meta *CollectionMeta, found bool, knownMissing bool) {
	defer func() { _ = cut.Release() }()
	engine, ok := cut.State().(*nativeEngineVersion)
	if !ok || engine == nil || engine.inventory != nil {
		return nil, false, false
	}
	colState, ok := engine.names.Get(name)
	if !ok {
		return nil, false, true
	}
	if colState == nil || colState.schema == nil {
		return nil, false, false
	}
	if meta = colState.schema.immutableMetaCopy(); meta != nil {
		if meta.PrivateStaging || isPrivateStagingCollectionOnDB(db, name) {
			return nil, false, true
		}
		return meta, true, false
	}
	return nil, false, false
}

func (n *NativeJSONManager) cachedMeta(name string) (*CollectionMeta, bool) {
	if n == nil || n.db == nil || name == "" {
		return nil, false
	}
	if isPrivateStagingCollectionOnDB(n.db, name) {
		return nil, false
	}
	if cut, err := n.db.BorrowNativeSemanticCut(); err == nil {
		meta, found, knownMissing := nativeCachedMetaFromCut(cut, n.db, name)
		if found {
			if meta.PrivateStaging || isPrivateStagingCollectionOnDB(n.db, name) {
				return nil, false
			}
			return meta, true
		}
		if knownMissing {
			return nil, false
		}
	} else if errors.Is(err, backenddb.ErrClosed) {
		return nil, false
	} else {
		var (
			meta         *CollectionMeta
			found        bool
			knownMissing bool
		)
		n.db.WithNativeSemanticStateReadOnly(func(state backenddb.NativeSemanticState) bool {
			engine, ok := state.(*nativeEngineVersion)
			if !ok || engine == nil || engine.inventory != nil {
				return false
			}
			colState, ok := engine.names.Get(name)
			if !ok {
				knownMissing = true
				return true
			}
			if colState == nil || colState.schema == nil {
				return false
			}
			if meta = colState.schema.immutableMetaCopy(); meta != nil {
				if meta.PrivateStaging || isPrivateStagingCollectionOnDB(n.db, name) {
					meta = nil
					knownMissing = true
					return true
				}
				found = true
				return true
			}
			return false
		})
		if found {
			if meta.PrivateStaging || isPrivateStagingCollectionOnDB(n.db, name) {
				return nil, false
			}
			return meta, true
		}
		if knownMissing {
			return nil, false
		}
	}
	read, err := n.captureCatalog(name)
	if err != nil {
		return nil, false
	}
	var meta *CollectionMeta
	if read.collection != nil && read.collection.schema != nil {
		meta = read.collection.schema.immutableMetaCopy()
	}
	_ = read.Close()
	if meta == nil || meta.PrivateStaging || isPrivateStagingCollectionOnDB(n.db, name) {
		return nil, false
	}
	return meta, true
}

// CachedMeta returns an immutable read-only *CollectionMeta snapshot for the
// named collection without allocating a *Collection handle or deep-copying
// RowSchema/Indexes on steady-state reads. Callers MUST NOT mutate the returned
// *CollectionMeta or any slice/map reachable from it.
func (m *CollectionManager) CachedMeta(name string) (*CollectionMeta, bool) {
	if m == nil || m.isClosing() || name == "" {
		return nil, false
	}
	if m.isPrivateStagingCollection(name) {
		return nil, false
	}
	if m.nativeJSON != nil {
		if err := ValidateCollectionName(name); err != nil {
			return nil, false
		}
		meta, ok := m.nativeJSON.cachedMeta(name)
		if !ok || meta == nil || meta.PrivateStaging || m.isPrivateStagingCollection(name) {
			return nil, false
		}
		return meta, true
	}
	if m.db == nil || m.initializationError != nil {
		return nil, false
	}
	if err := ValidateCollectionName(name); err != nil {
		return nil, false
	}
	if state, ok := m.db.StateToken(); ok && state.SystemRootPageID != 0 {
		currentPager := m.db.Pager()
		if domain := m.existingWriteDomainForCollection(name); domain != nil {
			if catalog := cachedWriteDomainCatalogForState(domain, state.SystemRootPageID, state.CommitSeq); catalog != nil && catalog.pager == currentPager {
				if currentState, ok := m.db.StateToken(); ok &&
					currentState.SystemRootPageID == state.SystemRootPageID &&
					currentState.CommitSeq == state.CommitSeq &&
					m.db.Pager() == currentPager {
					if catalog.meta.PrivateStaging || m.isPrivateStagingCollection(name) {
						return nil, false
					}
					return &catalog.meta, true
				}
			}
		}
	}
	col, err := m.OpenCollection(name)
	if err != nil {
		return nil, false
	}
	meta := col.loadMetaPtr()
	if meta == nil || meta.PrivateStaging || m.isPrivateStagingCollection(name) {
		return nil, false
	}
	return meta, true
}

// The existing API's native role owns no legacy coordinator, write domain or
// raw barrier. Both public frontends use the same NativeJSONTxn preparation.
func (m *CollectionManager) openNativeCollection(name string) (collection *Collection, resultErr error) {
	return m.openNativeCollectionWithShared(name, false)
}

func (m *CollectionManager) openNativeCollectionWithShared(name string, shared bool) (collection *Collection, resultErr error) {
	if err := ValidateCollectionName(name); err != nil {
		return nil, err
	}
	if m.nativeJSON == nil || m.nativeJSON.db == nil {
		return nil, backenddb.ErrClosed
	}
	var entry *nativeOpenCacheEntry
	if cached, ok := m.nativeJSON.openCache.Load(name); ok {
		entry = cached.(*nativeOpenCacheEntry)
	}
	cut, err := m.nativeJSON.db.BorrowNativeSemanticCut()
	if errors.Is(err, backenddb.ErrClosed) {
		return nil, err
	}
	if err == nil {
		engine, engineOK := cut.State().(*nativeEngineVersion)
		if engineOK && engine != nil {
			state, found := engine.names.Get(name)
			if !found {
				if engine.inventory == nil {
					if relErr := cut.Release(); relErr != nil {
						return nil, relErr
					}
					if entry != nil {
						m.nativeJSON.openCache.CompareAndDelete(name, entry)
					}
					return nil, errNativeCollectionNotFound
				}
			} else if entry != nil && entry.coord != nil && state != nil &&
				state.incarnation == entry.incarnation &&
				state.schema == entry.schema.Value() {
				domainOK := true
				if domain, hasDomain := state.domains.Get("primary"); hasDomain {
					domainOK = domain != nil && domain.refs.Load() > 0
				}
				if domainOK {
					if relErr := cut.Release(); relErr != nil {
						return nil, relErr
					}
					if shared {
						return entry.sharedCollection(m, name), nil
					}
					return newOpenedNativeCollection(m, name, entry), nil
				}
			}
		}
		if relErr := cut.Release(); relErr != nil {
			return nil, relErr
		}
	}
	capture, err := m.nativeJSON.db.CaptureNativeSemanticState()
	if err != nil {
		return nil, err
	}
	_, state, privateEngine, err := resolveNativeCatalog(capture, name)
	defer func() { resultErr = joinErrors(resultErr, closeNativeCatalog(capture, privateEngine)) }()
	if errors.Is(err, tree.ErrKeyNotFound) {
		m.nativeJSON.openCache.Delete(name)
		if err == tree.ErrKeyNotFound {
			return nil, errNativeCollectionNotFound
		}
		return nil, joinErrors(ErrCollectionNotFound, err)
	}
	if err != nil {
		return nil, err
	}
	if err := nativeTypedProfilePtr(m.nativeJSON.db, state.schema.meta); err != nil {
		return nil, err
	}
	if domain, ok := state.domains.Get("primary"); ok {
		if _, err = newNativeDomainRead(domain, capture.Snapshot()); err != nil {
			return nil, err
		}
	}
	if cached, ok := m.nativeJSON.openCache.Load(name); ok {
		entry := cached.(*nativeOpenCacheEntry)
		if entry.incarnation == state.incarnation && entry.schema.Value() == state.schema && entry.coord != nil {
			if shared {
				return entry.sharedCollection(m, name), nil
			}
			return newOpenedNativeCollection(m, name, entry), nil
		}
	}
	meta := state.schema.meta.copy()
	coord := collectionSchemaCoordinatorForDBCollection(m.nativeJSON.db, name)
	if coord == nil {
		return nil, backenddb.ErrClosed
	}
	if len(meta.VectorIndexes) != 0 {
		coord.hasNativeVectorIndexes.Store(true)
	}
	coord.secondaryIndexCount.Store(int32(len(meta.Indexes)))
	entry = &nativeOpenCacheEntry{
		incarnation: state.incarnation,
		schema:      weak.Make(state.schema),
		meta:        *meta,
		coord:       coord,
	}
	m.nativeJSON.openCache.Store(name, entry)
	if shared {
		return entry.sharedCollection(m, name), nil
	}
	return newOpenedNativeCollection(m, name, entry), nil
}

// InsertBatchValidatedBSONNoResultIDs inserts validated BSON documents without
// cloning response document IDs when the caller discards the returned slice.
func (c *Collection) InsertBatchValidatedBSONNoResultIDs(ids, documents [][]byte) error {
	if c.RLSEnabled() {
		return ErrRLSMissingPrincipal
	}
	if c != nil && c.nativeJSON != nil {
		_, err := c.nativeInsertBatchWithJournalTrustedOwned(ids, documents, nil, nil, false, true, true, nil, nil, 0)
		return err
	}
	_, err := c.InsertBatchValidatedBSON(ids, documents)
	return err
}

// InsertBatchValidatedBSONOwnedNoResultIDs is like InsertBatchValidatedBSONNoResultIDs,
// except the caller transfers immutable ownership of documents' shared backing
// buffer (of capacity ownedBackingBytes) if consumedOwned returns true. Callers
// MUST NOT reuse or mutate that buffer whenever consumedOwned is true.
func (c *Collection) InsertBatchValidatedBSONOwnedNoResultIDs(ids, documents [][]byte, ownedBackingBytes uint64) (bool, error) {
	if c.RLSEnabled() {
		return false, ErrRLSMissingPrincipal
	}
	if c != nil && c.nativeJSON != nil {
		var consumed bool
		_, err := c.nativeInsertBatchWithJournalTrustedOwned(ids, documents, nil, nil, false, true, true, nil, &consumed, ownedBackingBytes)
		return consumed, err
	}
	_, err := c.InsertBatchValidatedBSON(ids, documents)
	return false, err
}

func (c *Collection) nativeInsertBatch(ids, documents [][]byte, retryProjectedGeneration bool) ([][]byte, error) {
	return c.nativeInsertBatchWithResultIDs(ids, documents, nil, nil, true, retryProjectedGeneration)
}

func (c *Collection) nativeInsertBatchWithAccess(ids, documents [][]byte, retryProjectedGeneration, allowRequiresRLS bool) ([][]byte, error) {
	return c.nativeInsertBatchWithJournalTrustedOwnedAccess(ids, documents, nil, nil, true, retryProjectedGeneration, false, nil, nil, 0, allowRequiresRLS)
}

func (c *Collection) nativeInsertBatchWithStats(ids, documents [][]byte, requested *CollectionInsertStats) ([][]byte, error) {
	return c.nativeInsertBatchWithResultIDs(ids, documents, requested, nil, true, true)
}

func (c *Collection) nativeInsertBatchWithStatsProjection(ids, documents [][]byte, requested *CollectionInsertStats, projection *trustedFloat32Projection) ([][]byte, error) {
	return c.nativeInsertBatchWithResultIDs(ids, documents, requested, projection, true, false)
}

// The transaction owns mutation inputs independently of optional response IDs.
// Omitted-ID gateways share preparation, validation and publication with the
// ordinary API, without allocating a response-only ID vector and byte arena.
func (c *Collection) nativeInsertBatchWithResultIDs(ids, documents [][]byte, requested *CollectionInsertStats, projection *trustedFloat32Projection, returnResultIDs, retryProjectedGeneration bool) ([][]byte, error) {
	return c.nativeInsertBatchWithJournalTrusted(ids, documents, requested, projection, returnResultIDs, retryProjectedGeneration, false, nil)
}

// nativeOperationJournal belongs to this one synchronous operation. It is never
// stored on a Collection or read from a last-result/cache diagnostic.
type nativeOperationJournal struct {
	requested  bool
	completion backenddb.NativeJournalCompletion
}

// selectCapturedBSON authenticates the schema of the actual transaction. The
// completion owner is authenticated independently by CommitNative's bridge.
func (j *nativeOperationJournal) selectCapturedBSON(meta CollectionMeta) {
	if j != nil {
		j.requested = j.requested && normalizedDocumentFormat(meta.Options.DocumentFormat) == DocumentFormatBSON &&
			meta.Options.ColumnStore == nil && len(meta.VectorIndexes) == 0 && len(meta.TextIndexes) == 0
	}
}

func (c *Collection) nativeInsertBatchWithJournal(ids, documents [][]byte, requested *CollectionInsertStats, projection *trustedFloat32Projection, returnResultIDs, retryProjectedGeneration bool, journal *nativeOperationJournal) ([][]byte, error) {
	return c.nativeInsertBatchWithJournalTrusted(ids, documents, requested, projection, returnResultIDs, retryProjectedGeneration, false, journal)
}

func (c *Collection) nativeInsertBatchWithJournalTrusted(ids, documents [][]byte, requested *CollectionInsertStats, projection *trustedFloat32Projection, returnResultIDs, retryProjectedGeneration, trustedBSON bool, journal *nativeOperationJournal) ([][]byte, error) {
	return c.nativeInsertBatchWithJournalTrustedOwned(ids, documents, requested, projection, returnResultIDs, retryProjectedGeneration, trustedBSON, journal, nil, 0)
}

func (c *Collection) nativeInsertBatchWithJournalTrustedOwned(ids, documents [][]byte, requested *CollectionInsertStats, projection *trustedFloat32Projection, returnResultIDs, retryProjectedGeneration, trustedBSON bool, journal *nativeOperationJournal, consumedOwned *bool, ownedBackingBytes uint64) ([][]byte, error) {
	return c.nativeInsertBatchWithJournalTrustedOwnedAccess(ids, documents, requested, projection, returnResultIDs, retryProjectedGeneration, trustedBSON, journal, consumedOwned, ownedBackingBytes, c.privateStagingLease != nil)
}

func (c *Collection) nativeInsertBatchWithJournalTrustedOwnedAccess(ids, documents [][]byte, requested *CollectionInsertStats, projection *trustedFloat32Projection, returnResultIDs, retryProjectedGeneration, trustedBSON bool, journal *nativeOperationJournal, consumedOwned *bool, ownedBackingBytes uint64, allowRequiresRLS bool) ([][]byte, error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	if len(ids) != len(documents) {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	var stats CollectionInsertStats
	if len(ids) == 0 {
		read, err := c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, c.privateStagingLease != nil || allowRequiresRLS)
		if err != nil {
			return nil, err
		}
		ordinary := read.meta.Options.ColumnStore == nil || nativeOrdinaryColumnGraphMeta(read.meta)
		if projection != nil {
			if !nativeOrdinaryColumnGraphMeta(read.meta) {
				err = backenddb.ErrNativeSemanticUnsupported
			} else {
				err = validateTrustedFloat32ProjectionMeta(read.meta, projection)
			}
			if err != nil {
				return nil, joinErrors(err, read.Close())
			}
		}
		stats.Indexes = len(read.meta.Indexes)
		if err = read.Close(); err != nil {
			return nil, err
		}
		if !ordinary {
			if requested != nil {
				return nil, backenddb.ErrNativeSemanticUnsupported
			}
			return nil, nil
		}
		c.recordInsertBatchStats(stats, insertBatchExecutionOptions{insertStats: requested})
		return nil, nil
	}
	// Returned IDs and diagnostics are caller/handle-owned outputs, like the
	// legacy planner result; neither borrows the transaction's captured schema.
	var result [][]byte
	if returnResultIDs {
		var err error
		result, err = cloneBatchDocumentIDs(ids)
		if err != nil {
			return nil, err
		}
	}
	var refusal *nativeInsertProjectedRefusal
	var observeProjection **nativeInsertProjectedRefusal
	if retryProjectedGeneration {
		observeProjection = &refusal
	}
	var refusedPrepare, refusedPublish time.Duration
	historyExpiryRetries := 0
	capacityRetried := false
	allowBulkPreimage := true
	for attempt := 0; ; {
		stats = CollectionInsertStats{}
		recordStats, retry, capacityRetry, err := c.nativeInsertPreparedOnceWithJournalTrustedOwnedAccess(ids, documents, &stats, requested != nil, projection, observeProjection, journal, allowBulkPreimage, trustedBSON, consumedOwned, ownedBackingBytes, allowRequiresRLS)
		// The original history/projection refusal is retryable only before a
		// physical attempt. Preserve the same original owner and bound.
		if journal != nil && (journal.completion.AssignedLSN() != 0 || journal.completion.Attempted()) {
			retry, refusal, capacityRetry = false, nil, false
		}
		if capacityRetry && !capacityRetried {
			// Both unlockVector and the bulk preimage slot have been released.
			// Drain producer pressure outside unlockVector before retrying once
			// with pre == nil so two preimages cannot double-charge COW budget.
			if c.manager.isClosing() {
				return nil, backenddb.ErrClosed
			}
			if hook := nativeBulkCapacityDrainHook.Load(); hook != nil && *hook != nil {
				(*hook)()
			}
			if joinErr := c.nativeJSON.db.JoinNativeSemanticCleanup(); joinErr != nil && !errors.Is(joinErr, backenddb.ErrNativeSemanticUnsupported) {
				return nil, joinErrors(err, joinErr)
			}
			if reliefErr := c.nativeJSON.db.PrepareNativeProducer(); reliefErr != nil {
				return nil, joinErrors(err, reliefErr)
			}
			capacityRetried = true
			allowBulkPreimage = false
			refusedPrepare += stats.PrepareDocuments
			refusedPublish += stats.Publish
			if journal != nil {
				journal.completion = backenddb.NativeJournalCompletion{}
			}
			continue
		}
		if attempt+1 < nativeInsertAttempts && (retry || refusal != nil) {
			if refusal != nil {
				// The first transaction and its capture, lease and producer
				// gate are gone. The maintenance request owns only its stamp.
				if c.manager.isClosing() {
					return nil, backenddb.ErrClosed
				}
				if reliefErr := c.nativeJSON.db.PrepareNativeProjectedGeneration(refusal.pressure); reliefErr != nil {
					return nil, joinErrors(err, reliefErr)
				}
			}
			if retry {
				historyExpiryRetries++
			}
			attempt++
			refusedPrepare += stats.PrepareDocuments
			refusedPublish += stats.Publish
			if journal != nil {
				journal.completion = backenddb.NativeJournalCompletion{}
			}
			continue
		}
		if err != nil {
			if journal != nil && journal.completion.Installed() {
				return result, err
			}
			return nil, err
		}
		if recordStats {
			stats.HistoryExpiryRetries = historyExpiryRetries
			stats.PrepareDocuments += refusedPrepare
			stats.Publish += refusedPublish
			c.recordInsertBatchStats(stats, insertBatchExecutionOptions{insertStats: requested})
		}
		return result, nil
	}
}

// End the original producer admission before fresh maintenance/capture. The
// deferred unlock also covers panic/error paths; no private attempt survives it.
func (c *Collection) nativeInsertPreparedOnce(ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal) (bool, bool, error) {
	recordStats, retry, _, err := c.nativeInsertPreparedOnceWithJournal(ids, documents, stats, ordinaryOnly, projection, projected, nil, true)
	return recordStats, retry, err
}

func (c *Collection) nativeInsertPreparedOnceWithJournal(ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, allowBulkPreimage bool) (bool, bool, bool, error) {
	return c.nativeInsertPreparedOnceWithJournalTrusted(ids, documents, stats, ordinaryOnly, projection, projected, journal, allowBulkPreimage, false)
}

func (c *Collection) nativeInsertPreparedOnceWithJournalTrusted(ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, allowBulkPreimage, trustedBSON bool) (bool, bool, bool, error) {
	return c.nativeInsertPreparedOnceWithJournalTrustedOwned(ids, documents, stats, ordinaryOnly, projection, projected, journal, allowBulkPreimage, trustedBSON, nil, 0)
}

func (c *Collection) nativeInsertPreparedOnceWithJournalTrustedOwned(ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, allowBulkPreimage, trustedBSON bool, consumedOwned *bool, ownedBackingBytes uint64) (bool, bool, bool, error) {
	return c.nativeInsertPreparedOnceWithJournalTrustedOwnedAccess(ids, documents, stats, ordinaryOnly, projection, projected, journal, allowBulkPreimage, trustedBSON, consumedOwned, ownedBackingBytes, c.privateStagingLease != nil)
}

func (c *Collection) nativeInsertPreparedOnceWithJournalTrustedOwnedAccess(ids, documents [][]byte, stats *CollectionInsertStats, ordinaryOnly bool, projection *trustedFloat32Projection, projected **nativeInsertProjectedRefusal, journal *nativeOperationJournal, allowBulkPreimage, trustedBSON bool, consumedOwned *bool, ownedBackingBytes uint64, allowRequiresRLS bool) (bool, bool, bool, error) {
	allowRLS := c.privateStagingLease != nil || allowRequiresRLS
	if len(ids) > 1 && projection == nil {
		// Bound concurrent bulk producers before prepareNativeProducerMutation so
		// queued writers neither hold vectorDDLMutationMu while waiting nor carry
		// a stale pre-wait pressure observation across intervening commits.
		coord := c.collectionSchemaCoordinator()
		releaseSlot := coord.acquireBulkPreimageSlotForCount(coord.bulkPreimageWorkCount(len(ids)))
		defer releaseSlot()
		var prepToken durableBulkPrepToken
		if c.nativeJSON != nil {
			prepToken = coord.enterDurableBulkPrep(c.nativeJSON.db)
			defer prepToken.Release()
		}
		unlockVector, _, err := c.prepareNativeProducerMutation()
		if err != nil {
			return false, false, false, err
		}
		defer unlockVector()
		var pre *nativeBulkInsertPreimage
		var preElapsed time.Duration
		if allowBulkPreimage {
			var preStarted time.Time
			if stats != nil {
				preStarted = time.Now()
			}
			var preErr error
			pre, preErr = prepareNativeBulkInsertPreimageOwned(c.nativeJSON, c.name, ids, documents, stats != nil, trustedBSON, consumedOwned != nil, ownedBackingBytes)
			if pre != nil && pre.consumedOwned && consumedOwned != nil {
				*consumedOwned = true
			}
			if preErr != nil {
				preErr = mutationNotAcceptedError(preErr)
				return false, false, isRetryableBulkCapacityRefusal(preErr, journal), preErr
			}
			if stats != nil {
				preElapsed = time.Since(preStarted)
			}
		}
		csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
		defer c.manager.exitChangeStreamCommit(csExclusive)
		recordStats, retry, err := c.nativeJSON.commitBulkInsertAttemptWithRLS(coord, c.name, c.nativeIncarnation, ids, documents, pre, preElapsed, stats, ordinaryOnly, projection, projected, journal, trustedBSON, &prepToken, c.privateStagingLease, allowRLS)
		installed := err == nil || (journal != nil && journal.completion.Installed()) || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
		if installed && csCaptured && len(documents) > 0 {
			c.emitInsertBatchChangeEvents(nil, ids, documents)
		}
		capacityRetry := err != nil && !retry && (projected == nil || *projected == nil) && isRetryableBulkCapacityRefusal(err, journal)
		return recordStats, retry, capacityRetry, err
	}
	unlockVector, _, err := c.prepareNativeProducerMutation()
	if err != nil {
		return false, false, false, err
	}
	defer unlockVector()
	csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
	defer c.manager.exitChangeStreamCommit(csExclusive)
	recordStats, retry, err := c.nativeJSON.insertPreparedTrustedWithRLS(c.name, c.nativeIncarnation, ids, documents, stats, ordinaryOnly, projection, projected, journal, trustedBSON, c.privateStagingLease, allowRLS)
	installed := err == nil || (journal != nil && journal.completion.Installed()) || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
	if installed && csCaptured && len(documents) > 0 {
		c.emitInsertBatchChangeEvents(nil, ids, documents)
	}
	capacityRetry := err != nil && !retry && (projected == nil || *projected == nil) && isRetryableBulkCapacityRefusal(err, journal)
	return recordStats, retry, capacityRetry, err
}

func (c *Collection) nativeGetInto(id, dst []byte) ([]byte, bool, error) {
	return c.nativeGetIntoWithAccess(id, dst, c.privateStagingLease != nil)
}

func (c *Collection) nativeGetIntoWithAccess(id, dst []byte, allowRequiresRLS bool) ([]byte, bool, error) {
	value, _, found, err := c.nativeGetIntoWithFormatAccess(id, dst, allowRequiresRLS)
	return value, found, err
}

func (c *Collection) nativeGetIntoWithFormat(id, dst []byte) ([]byte, DocumentFormat, bool, error) {
	return c.nativeGetIntoWithFormatAccess(id, dst, c.privateStagingLease != nil)
}

func (c *Collection) nativeGetIntoWithFormatAccess(id, dst []byte, allowRequiresRLS bool) ([]byte, DocumentFormat, bool, error) {
	if c.manager.isClosing() {
		return dst[:0], "", false, backenddb.ErrClosed
	}
	if len(id) == 0 {
		return dst[:0], "", false, errors.New("collections: document id cannot be empty")
	}
	value, format, err := c.nativeJSON.getIntoWithFormatAndLeaseAndRLS(c.name, id, dst, c.privateStagingLease, allowRequiresRLS)
	if errors.Is(err, ErrRLSMissingPrincipal) {
		return dst[:0], format, false, ErrRLSMissingPrincipal
	}
	if errors.Is(err, tree.ErrKeyNotFound) {
		return dst[:0], format, false, nil
	}
	if err != nil {
		return dst[:0], format, false, err
	}
	return value, format, true, nil
}

type nativeGetManyBatchScratch struct {
	entries    []node.LeafEntry
	found      []bool
	baseKeys   [][]byte
	baseIdx    []int
	valSlab    []byte
	ptrBuf     []byte
	rlsScratch []byte
}

var nativeGetManyBatchScratchPool = sync.Pool{
	New: func() any {
		return &nativeGetManyBatchScratch{}
	},
}

func getNativeGetManyBatchScratch() *nativeGetManyBatchScratch {
	sc := nativeGetManyBatchScratchPool.Get().(*nativeGetManyBatchScratch)
	sc.entries = sc.entries[:0]
	sc.found = sc.found[:0]
	sc.baseKeys = sc.baseKeys[:0]
	sc.baseIdx = sc.baseIdx[:0]
	sc.valSlab = sc.valSlab[:0]
	sc.ptrBuf = sc.ptrBuf[:0]
	return sc
}

func putNativeGetManyBatchScratch(sc *nativeGetManyBatchScratch) {
	if sc == nil {
		return
	}
	clear(sc.entries)
	clear(sc.baseKeys)
	if cap(sc.entries) > 1024 {
		sc.entries = nil
	} else {
		sc.entries = sc.entries[:0]
	}
	if cap(sc.found) > 1024 {
		sc.found = nil
	} else {
		sc.found = sc.found[:0]
	}
	if cap(sc.baseKeys) > 1024 {
		sc.baseKeys = nil
	} else {
		sc.baseKeys = sc.baseKeys[:0]
	}
	if cap(sc.baseIdx) > 1024 {
		sc.baseIdx = nil
	} else {
		sc.baseIdx = sc.baseIdx[:0]
	}
	if cap(sc.valSlab) > 256<<10 {
		sc.valSlab = nil
	} else {
		sc.valSlab = sc.valSlab[:0]
	}
	if cap(sc.ptrBuf) > 64<<10 {
		sc.ptrBuf = nil
	} else {
		sc.ptrBuf = sc.ptrBuf[:0]
	}
	if cap(sc.rlsScratch) > 64<<10 {
		sc.rlsScratch = nil
	} else {
		sc.rlsScratch = sc.rlsScratch[:0]
	}
	nativeGetManyBatchScratchPool.Put(sc)
}

func (c *Collection) nativeDeliverGetManyRow(
	ctx context.Context,
	index int,
	id, doc []byte,
	format, normFmt DocumentFormat,
	found bool,
	fnNoFmt func(index int, id, doc []byte, found bool) error,
	fnWithFmt func(index int, id, doc []byte, format DocumentFormat, found bool) error,
	rlsActive bool,
	rlsP Principal,
	rlsPolicy RLSPolicy,
	rlsMat *StoredDocumentJSONMaterializer,
	rlsScratch *[]byte,
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if found && rlsActive {
		allowed, err := c.checkRLSReadBorrowed(ctx, rlsP, rlsPolicy, normFmt, doc, rlsMat, rlsScratch)
		if err != nil {
			return err
		}
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if !allowed {
			doc = nil
			found = false
		}
	}
	if !found {
		doc = nil
	} else if len(doc) == 0 {
		doc = emptyCollectionDocBytes
	} else {
		doc = doc[:len(doc):len(doc)]
	}
	if fnWithFmt != nil {
		return fnWithFmt(index, id, doc, format, found)
	}
	return fnNoFmt(index, id, doc, found)
}

func (c *Collection) nativeGetManyViewWithFormat(
	ctx context.Context,
	ids [][]byte,
	fnNoFmt func(index int, id, doc []byte, found bool) error,
	fnWithFmt func(index int, id, doc []byte, format DocumentFormat, found bool) error,
	rlsActive bool,
	rlsP Principal,
	rlsPolicy RLSPolicy,
) (DocumentFormat, error) {
	if c.manager.isClosing() || c.nativeJSON == nil || c.nativeJSON.db == nil {
		return "", backenddb.ErrClosed
	}
	for _, id := range ids {
		if len(id) == 0 {
			return "", errors.New("collections: document id cannot be empty")
		}
	}
	if len(ids) == 0 {
		return c.currentMeta().Options.DocumentFormat, nil
	}
	var declinedReleaseErr error
	if cut, err := c.nativeJSON.db.BorrowNativeSemanticCut(); err == nil {
		format, handled, readErr := c.nativeGetManyViewBorrowedCut(ctx, cut, ids, fnNoFmt, fnWithFmt, rlsActive, rlsP, rlsPolicy)
		if handled {
			if readErr != nil {
				return "", readErr
			}
			return format, nil
		}
		declinedReleaseErr = readErr
	} else if errors.Is(err, backenddb.ErrClosed) {
		return "", err
	}
	format, err := c.nativeGetManyViewCapture(ctx, ids, fnNoFmt, fnWithFmt, rlsActive, rlsP, rlsPolicy)
	if err = joinReleaseErr(err, declinedReleaseErr); err != nil {
		return "", err
	}
	return format, nil
}

func (c *Collection) nativeGetManyViewBorrowedCut(
	ctx context.Context,
	cut backenddb.NativeSemanticBorrowedCut,
	ids [][]byte,
	fnNoFmt func(index int, id, doc []byte, found bool) error,
	fnWithFmt func(index int, id, doc []byte, format DocumentFormat, found bool) error,
	rlsActive bool,
	rlsP Principal,
	rlsPolicy RLSPolicy,
) (format DocumentFormat, handled bool, resultErr error) {
	defer func() {
		relErr := cut.Release()
		resultErr = joinReleaseErr(resultErr, relErr)
	}()

	engine, ok := cut.State().(*nativeEngineVersion)
	if !ok || engine == nil {
		return "", false, nil
	}
	col, ok := engine.names.Get(c.name)
	if !ok {
		if c.nativeIncarnation != 0 {
			handled = true
			return "", true, fmt.Errorf("%w: collection %q was dropped", ErrCollectionNotFound, c.name)
		}
		if err := ValidateCollectionName(c.name); err != nil {
			handled = true
			return "", true, err
		}
		handled = true
		format = c.currentMeta().Options.DocumentFormat
		normFmt := normalizedDocumentFormat(format)
		for i, id := range ids {
			if err := c.nativeDeliverGetManyRow(ctx, i, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); err != nil {
				return "", true, err
			}
		}
		return format, true, nil
	}
	if c.nativeIncarnation != 0 && col.incarnation != c.nativeIncarnation {
		handled = true
		return "", true, fmt.Errorf("%w: collection %q was replaced", ErrCollectionNotFound, c.name)
	}
	meta := col.schema.meta
	if !nativeCollectionStateAccessible(c.nativeJSON.db, meta.Name, col.incarnation, meta.PrivateStaging, c.privateStagingLease, false) {
		handled = true
		return "", true, fmt.Errorf("%w: collection %q was replaced", ErrCollectionNotFound, c.name)
	}
	if columnStoreOmitPrimaryKeyIndex(*meta) {
		handled = true
		return "", true, ErrPrimaryKeyIndexOmitted
	}
	format = meta.Options.DocumentFormat
	normFmt := normalizedDocumentFormat(format)
	var typed bool
	if enabled, retainedFull := nativeTypedStorageFlags(meta); enabled {
		typed = nativeTypedMeta(*meta)
		if (typed && !retainedFull) || columnStoreCanReconstructDocument(*meta) {
			return "", false, nil
		}
	}
	if rlsActive && normFmt == DocumentFormatTemplateV1 {
		// Fall through to Capture so RLS template decoding shares the exact same cut.
		return "", false, nil
	}

	handled = true
	d, ok := col.domains.Get("primary")
	if !ok {
		for i, id := range ids {
			if err := c.nativeDeliverGetManyRow(ctx, i, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); err != nil {
				return "", true, err
			}
		}
		return format, true, nil
	}
	if d == nil || d.refs.Load() <= 0 {
		return "", true, backenddb.ErrNativeSemanticUnsupported
	}

	sc := getNativeGetManyBatchScratch()
	defer putNativeGetManyBatchScratch(sc)

	hasMemOverlay := typed || d.pending != nil || d.captured != nil
	var (
		queryKeys [][]byte
		queryIdx  []int
	)
	if !hasMemOverlay {
		if d.baseRoot == 0 {
			for i, id := range ids {
				if err := c.nativeDeliverGetManyRow(ctx, i, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); err != nil {
					return "", true, err
				}
			}
			return format, true, nil
		}
		queryKeys = ids
	} else {
		for i, id := range ids {
			if typed {
				if row, residual, found := d.typed.find(id); found {
					if row == nil {
						if err := c.nativeDeliverGetManyRow(ctx, i, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); err != nil {
							return "", true, err
						}
					} else {
						if err := c.nativeDeliverGetManyRow(ctx, i, id, residual, format, normFmt, true, fnNoFmt, fnWithFmt, rlsActive, rlsP, rlsPolicy, nil, &sc.rlsScratch); err != nil {
							return "", true, err
						}
					}
					continue
				}
			}
			var entry node.LeafEntry
			var resolved bool
			if d.pending != nil {
				if row, found := d.pending.Get(id); found {
					entry, resolved = nativeDomainRecordEntry(row), true
				}
			}
			if !resolved && d.captured != nil {
				if row, found := d.captured.get(id); found {
					entry, resolved = nativeDomainRecordEntry(row), true
				}
			}
			if resolved {
				if entry.Flags&node.FlagTombstone != 0 {
					if err := c.nativeDeliverGetManyRow(ctx, i, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); err != nil {
						return "", true, err
					}
					continue
				}
				var doc []byte
				if entry.Flags&node.FlagPointer != 0 {
					val, err := cut.NativeValueAtPointerInto(entry.ValuePtr, sc.ptrBuf[:0], nil)
					if err != nil {
						return "", true, err
					}
					if cap(val) <= 64<<10 {
						sc.ptrBuf = val[:0]
					}
					doc = val
				} else {
					doc = entry.Value
				}
				if err := c.nativeDeliverGetManyRow(ctx, i, id, doc, format, normFmt, true, fnNoFmt, fnWithFmt, rlsActive, rlsP, rlsPolicy, nil, &sc.rlsScratch); err != nil {
					return "", true, err
				}
				continue
			}
			if d.baseRoot == 0 {
				if err := c.nativeDeliverGetManyRow(ctx, i, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); err != nil {
					return "", true, err
				}
				continue
			}
			sc.baseIdx = append(sc.baseIdx, i)
			sc.baseKeys = append(sc.baseKeys, id)
		}
		if len(sc.baseKeys) == 0 {
			return format, true, nil
		}
		queryKeys = sc.baseKeys
		queryIdx = sc.baseIdx
	}

	if batchInto, ok := cut.(nativePhysicalBatchEntryIntoReader); ok && len(queryKeys) > 1 {
		n := len(queryKeys)
		if cap(sc.entries) < n {
			sc.entries = make([]node.LeafEntry, n)
		} else {
			sc.entries = sc.entries[:n]
			clear(sc.entries)
		}
		if cap(sc.found) < n {
			sc.found = make([]bool, n)
		} else {
			sc.found = sc.found[:n]
			clear(sc.found)
		}
		var batchErr error
		sc.valSlab, batchErr = batchInto.NativeEntriesAtRootInto(d.baseRoot, queryKeys, sc.entries, sc.found, sc.valSlab)
		if batchErr != nil {
			return "", true, batchErr
		}
		for j, id := range queryKeys {
			origIdx := j
			if len(queryIdx) > 0 {
				origIdx = queryIdx[j]
			}
			if !sc.found[j] || sc.entries[j].Flags&node.FlagTombstone != 0 {
				if err := c.nativeDeliverGetManyRow(ctx, origIdx, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); err != nil {
					return "", true, err
				}
				continue
			}
			var doc []byte
			if sc.entries[j].Flags&node.FlagPointer != 0 {
				val, err := cut.NativeValueAtPointerInto(sc.entries[j].ValuePtr, sc.ptrBuf[:0], nil)
				if err != nil {
					return "", true, err
				}
				if cap(val) <= 64<<10 {
					sc.ptrBuf = val[:0]
				}
				doc = val
			} else {
				doc = sc.entries[j].Value
			}
			if err := c.nativeDeliverGetManyRow(ctx, origIdx, id, doc, format, normFmt, true, fnNoFmt, fnWithFmt, rlsActive, rlsP, rlsPolicy, nil, &sc.rlsScratch); err != nil {
				return "", true, err
			}
		}
		return format, true, nil
	}

	for j, id := range queryKeys {
		origIdx := j
		if len(queryIdx) > 0 {
			origIdx = queryIdx[j]
		}
		entry, err := cut.NativeEntryAtRootInto(d.baseRoot, id, sc.ptrBuf[:0])
		if errors.Is(err, tree.ErrKeyNotFound) {
			if cbErr := c.nativeDeliverGetManyRow(ctx, origIdx, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); cbErr != nil {
				return "", true, cbErr
			}
			continue
		}
		if err != nil {
			return "", true, err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			if cbErr := c.nativeDeliverGetManyRow(ctx, origIdx, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); cbErr != nil {
				return "", true, cbErr
			}
			continue
		}
		var doc []byte
		if entry.Flags&node.FlagPointer != 0 {
			val, vErr := cut.NativeValueAtPointerInto(entry.ValuePtr, sc.ptrBuf[:0], nil)
			if vErr != nil {
				return "", true, vErr
			}
			if cap(val) <= 64<<10 {
				sc.ptrBuf = val[:0]
			}
			doc = val
		} else {
			doc = entry.Value
			if cap(entry.Value) <= 64<<10 {
				sc.ptrBuf = entry.Value[:0]
			}
		}
		if cbErr := c.nativeDeliverGetManyRow(ctx, origIdx, id, doc, format, normFmt, true, fnNoFmt, fnWithFmt, rlsActive, rlsP, rlsPolicy, nil, &sc.rlsScratch); cbErr != nil {
			return "", true, cbErr
		}
	}
	return format, true, nil
}

func (c *Collection) nativeGetManyViewCapture(
	ctx context.Context,
	ids [][]byte,
	fnNoFmt func(index int, id, doc []byte, found bool) error,
	fnWithFmt func(index int, id, doc []byte, format DocumentFormat, found bool) error,
	rlsActive bool,
	rlsP Principal,
	rlsPolicy RLSPolicy,
) (format DocumentFormat, resultErr error) {
	read, err := c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, c.privateStagingLease != nil || c.RLSEnabled())
	if errors.Is(err, tree.ErrKeyNotFound) {
		if c.nativeIncarnation != 0 {
			return "", fmt.Errorf("%w: collection %q was dropped", ErrCollectionNotFound, c.name)
		}
		format = c.currentMeta().Options.DocumentFormat
		normFmt := normalizedDocumentFormat(format)
		for i, id := range ids {
			if cbErr := c.nativeDeliverGetManyRow(ctx, i, id, nil, format, normFmt, false, fnNoFmt, fnWithFmt, false, Principal{}, RLSPolicy{}, nil, nil); cbErr != nil {
				return "", cbErr
			}
		}
		return format, nil
	}
	if err != nil {
		return "", err
	}
	defer func() {
		resultErr = joinReleaseErr(resultErr, read.Close())
		if resultErr != nil {
			format = ""
		}
	}()
	if c.nativeIncarnation != 0 && (read.collection == nil || read.collection.incarnation != c.nativeIncarnation) {
		return "", fmt.Errorf("%w: collection %q was replaced", ErrCollectionNotFound, c.name)
	}
	if columnStoreOmitPrimaryKeyIndex(read.meta) {
		return "", ErrPrimaryKeyIndexOmitted
	}
	format = read.meta.Options.DocumentFormat
	normFmt := normalizedDocumentFormat(format)
	var rlsMat *StoredDocumentJSONMaterializer
	if rlsActive && normFmt == DocumentFormatTemplateV1 {
		matVal := StoredDocumentJSONMaterializer{
			documentFormat: DocumentFormatTemplateV1,
			nativeRead:     read,
		}
		rlsMat = &matVal
	}
	var (
		docScratch []byte
		rlsScratch []byte
	)
	for i, id := range ids {
		val, _, found, readErr := read.getIntoWithFormat(id, docScratch[:0])
		if readErr != nil {
			return "", readErr
		}
		if cap(val) <= 64<<10 {
			docScratch = val[:0]
		}
		if cbErr := c.nativeDeliverGetManyRow(ctx, i, id, val, format, normFmt, found, fnNoFmt, fnWithFmt, rlsActive, rlsP, rlsPolicy, rlsMat, &rlsScratch); cbErr != nil {
			return "", cbErr
		}
	}
	return format, nil
}

func (c *Collection) openNativeReadView() (*CollectionReadView, error) {
	return c.openNativeReadViewContext(context.Background())
}

func (c *Collection) openNativeReadViewContext(ctx context.Context) (*CollectionReadView, error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		read, err := c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, c.privateStagingLease != nil || c.RLSEnabled())
		if err != nil {
			return nil, err
		}
		if read.collection != nil && read.collection.pendingTextBackfill != nil {
			pending := read.collection.pendingTextBackfill
			if closeErr := read.Close(); closeErr != nil {
				return nil, closeErr
			}
			if err := pending.wait(ctx); err != nil {
				return nil, err
			}
			continue
		}
		charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(CollectionReadView{})))
		leaseVal, leasePtr, useVal, err := admitNativeResizableValueOrPointer(reclaimAwareAllocator(read.capture, read.capture.NativeAllocator()), charge)
		if err != nil {
			return nil, joinErrors(err, read.Close())
		}
		v := &CollectionReadView{collection: c, nativeRead: read}
		if useVal {
			v.nativeLeaseVal = leaseVal
			v.nativeLease = &v.nativeLeaseVal
		} else {
			v.nativeLease = leasePtr
		}
		return v, nil
	}
}

func admitNativeResizableValueOrPointer(alloc backenddb.NativeSemanticAllocator, charge uint64) (memtable.COWExternalLease, *memtable.COWExternalLease, bool, error) {
	if alloc == nil {
		return memtable.COWExternalLease{}, nil, false, backenddb.ErrNativeSemanticUnsupported
	}
	if resAlloc, ok := alloc.(nativeExternalResizableValueAllocator); ok {
		v, err := resAlloc.AcquireExternalResizableValue(charge)
		if err != nil {
			return memtable.COWExternalLease{}, nil, false, err
		}
		return v, nil, true, nil
	}
	p, err := alloc.AdmitNativeBytes(charge)
	if err != nil {
		return memtable.COWExternalLease{}, nil, false, err
	}
	return memtable.COWExternalLease{}, p, false, nil
}

var collectionReadViewPool = sync.Pool{
	New: func() any {
		return new(CollectionReadView)
	},
}

func (c *Collection) openNativeReadViewFromCapture(capture backenddb.NativeSemanticCapture) (*CollectionReadView, error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.captureFromSharedCapturePooled(capture, c.name)
	if err != nil {
		return nil, err
	}
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(CollectionReadView{})))
	leaseVal, leasePtr, useVal, err := admitNativeResizableValueOrPointer(reclaimAwareAllocator(capture, capture.NativeAllocator()), charge)
	if err != nil {
		return nil, joinErrors(err, read.releasePooled())
	}
	v := &CollectionReadView{collection: c, nativeRead: read}
	if useVal {
		v.nativeLeaseVal = leaseVal
		v.nativeLease = &v.nativeLeaseVal
	} else {
		v.nativeLease = leasePtr
	}
	return v, nil
}

func (m *NativeJSONManager) openNativeReadViewFromCapturePooled(capture backenddb.NativeSemanticCapture, name string) (*CollectionReadView, error) {
	read, err := m.captureFromSharedCapturePooled(capture, name)
	if err != nil {
		return nil, err
	}
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(CollectionReadView{})))
	leaseVal, leasePtr, useVal, err := admitNativeResizableValueOrPointer(capture.NativeAllocator(), charge)
	if err != nil {
		return nil, joinErrors(err, read.releasePooled())
	}
	v := collectionReadViewPool.Get().(*CollectionReadView)
	*v = CollectionReadView{collection: nil, nativeRead: read, pooled: true}
	if useVal {
		v.nativeLeaseVal = leaseVal
		v.nativeLease = &v.nativeLeaseVal
	} else {
		v.nativeLease = leasePtr
	}
	return v, nil
}

// openNativeReadViewFromCapturePooled opens a single-owner pooled
// CollectionReadView backed by collectionReadViewPool and nativeJSONReadPool.
// Callers MUST NOT expose the view externally and MUST terminate it with a
// single final releasePooled() call.
func (c *Collection) openNativeReadViewFromCapturePooled(capture backenddb.NativeSemanticCapture) (*CollectionReadView, error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.captureFromSharedCapturePooled(capture, c.name)
	if err != nil {
		return nil, err
	}
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(CollectionReadView{})))
	leaseVal, leasePtr, useVal, err := admitNativeResizableValueOrPointer(reclaimAwareAllocator(capture, capture.NativeAllocator()), charge)
	if err != nil {
		return nil, joinErrors(err, read.releasePooled())
	}
	v := collectionReadViewPool.Get().(*CollectionReadView)
	*v = CollectionReadView{collection: c, nativeRead: read, pooled: true}
	if useVal {
		v.nativeLeaseVal = leaseVal
		v.nativeLease = &v.nativeLeaseVal
	} else {
		v.nativeLease = leasePtr
	}
	return v, nil
}

// releasePooled closes v (if still open) and returns a single-owner pooled
// CollectionReadView to collectionReadViewPool. Exported Close() never pools v
// so callers that double-close an externally visible view remain race-free.
func (v *CollectionReadView) releasePooled() error {
	if v == nil {
		return nil
	}
	pooled := v.pooled
	v.pooled = false
	err := v.Close()
	if !pooled || err != nil {
		return err
	}
	*v = CollectionReadView{}
	collectionReadViewPool.Put(v)
	return nil
}

// Clone returns an independent deep copy of m whose slices and nested pointers
// do not alias m.
func (m CollectionMeta) Clone() CollectionMeta {
	return m.copyValue()
}

// InspectNativeCatalogMetas borrows the current pinned native semantic cut and
// invokes fn with each collection's name and a read-only view of its
// CollectionMeta in lexicographic name order without allocating copies of
// RowSchema, CollectionOptions, or IndexDefinitions.
//
// Callers MUST treat meta as strictly read-only and MUST NOT retain meta or any
// slices or pointers inside meta past fn. Returning false from fn stops
// iteration early.
//
// Returns (true, err) when the manager is native and a complete borrowed cut
// was inspected, or (false, err) when the manager is non-native, closing, or a
// complete borrowed cut is unavailable so the caller should fall back to
// ListCollections.
func (m *CollectionManager) InspectNativeCatalogMetas(fn func(name string, meta *CollectionMeta) bool) (handled bool, resultErr error) {
	if m == nil || m.nativeJSON == nil || m.nativeJSON.db == nil {
		return false, nil
	}
	if fn == nil {
		return false, errors.New("collections: nil native catalog metadata inspector")
	}
	if m.isClosing() {
		return false, backenddb.ErrClosed
	}
	cut, err := m.nativeJSON.db.BorrowNativeSemanticCut()
	if err != nil {
		if errors.Is(err, backenddb.ErrClosed) {
			return false, err
		}
		return false, nil
	}
	defer func() {
		relErr := cut.Release()
		if handled {
			resultErr = joinErrors(resultErr, relErr)
		}
	}()
	engine, ok := cut.State().(*nativeEngineVersion)
	if !ok || engine == nil || engine.inventory != nil || engine.names == nil {
		return false, nil
	}
	handled = true
	engine.names.Scan(func(name string, col *nativeCollectionState) bool {
		if col == nil || col.schema == nil || col.schema.meta == nil {
			return true
		}
		if col.schema.meta.PrivateStaging || isPrivateStagingIncarnationOnDB(m.db, name, col.incarnation) {
			return true
		}
		return fn(name, col.schema.meta)
	})
	return true, nil
}

// InspectNativeMeta borrows the current pinned native semantic cut and invokes
// fn with a read-only view of the collection's CollectionMeta without
// allocating a CollectionReadView, capturing a new handle, or copying
// IndexDefinitions.
//
// Callers MUST treat meta as strictly read-only and MUST NOT retain meta or any
// slices or pointers inside meta past fn.
//
// Returns (true, err) when the collection is native and a borrowed cut was
// inspected (including ErrCollectionNotFound when the collection no longer
// exists in the cut), or (false, nil) when the collection is non-native or a
// borrowed cut is unavailable so the caller should fall back to
// OpenCollectionReadView.
func (c *Collection) InspectNativeMeta(fn func(meta *CollectionMeta) error) (handled bool, resultErr error) {
	if c == nil {
		return false, errCollectionNil
	}
	if c.nativeJSON == nil || c.nativeJSON.db == nil {
		return false, nil
	}
	if fn == nil {
		return false, errors.New("collections: nil native metadata inspector")
	}
	if c.manager.isClosing() {
		return false, backenddb.ErrClosed
	}
	cut, err := c.nativeJSON.db.BorrowNativeSemanticCut()
	if err != nil {
		if errors.Is(err, backenddb.ErrClosed) {
			return false, err
		}
		return false, nil
	}
	defer func() {
		relErr := cut.Release()
		if handled {
			resultErr = joinErrors(resultErr, relErr)
		}
	}()
	engine, ok := cut.State().(*nativeEngineVersion)
	if !ok || engine == nil {
		return false, nil
	}
	col, ok := engine.names.Get(c.name)
	if !ok {
		handled = true
		return true, joinErrors(ErrCollectionNotFound, tree.ErrKeyNotFound)
	}
	if col.schema == nil || col.schema.meta == nil {
		return false, nil
	}
	if !nativeCollectionStateAccessible(c.nativeJSON.db, col.schema.meta.Name, col.incarnation, col.schema.meta.PrivateStaging, c.privateStagingLease, false) {
		handled = true
		return true, joinErrors(ErrCollectionNotFound, tree.ErrKeyNotFound)
	}
	handled = true
	return true, fn(col.schema.meta)
}

func (v *CollectionReadView) fetchNativeDocuments(ids [][]byte, opts DocumentFetchOptions) (DocumentFetchResponse, error) {
	if v.closed || v.nativeRead == nil {
		return DocumentFetchResponse{}, backenddb.ErrClosed
	}
	// The stored-format and JSON projection contracts are shared with legacy
	// materialization; Get already returns independent caller-owned documents.
	var admitOutput func(uint64) error
	if v.catalog != nil && v.catalog.nativeText != nil {
		admitOutput = v.catalog.nativeText.admit
		if nativeColumnNeedsReconstruct(&v.nativeRead.meta) {
			return DocumentFetchResponse{}, backenddb.ErrNativeSemanticUnsupported
		}
		if uint64(len(ids)) > ^uint64(0)/uint64(unsafe.Sizeof(DocumentFetchResult{})) {
			return DocumentFetchResponse{}, memtable.ErrCOWCapacity
		}
		if err := admitOutput(memtable.COWAllocationCharge(uint64(len(ids)) * uint64(unsafe.Sizeof(DocumentFetchResult{})))); err != nil {
			return DocumentFetchResponse{}, err
		}
	}
	projection, err := normalizeDocumentFetchProjection(v.nativeRead.meta, opts)
	if err != nil {
		return DocumentFetchResponse{}, err
	}
	out := DocumentFetchResponse{Results: make([]DocumentFetchResult, len(ids))}
	out.Stats.DocumentsRequested = uint64(len(ids))
	for i, id := range ids {
		if opts.Context != nil {
			if err := opts.Context.Err(); err != nil {
				return DocumentFetchResponse{}, err
			}
		}
		if admitOutput != nil {
			if err := admitOutput(memtable.COWAllocationCharge(uint64(len(id)))); err != nil {
				return DocumentFetchResponse{}, err
			}
		}
		value, err := v.nativeRead.getAdmitted(id, admitOutput)
		out.Results[i].ID = append([]byte(nil), id...)
		if errors.Is(err, tree.ErrKeyNotFound) {
			out.Stats.DocumentsMissing++
			continue
		}
		if err != nil {
			return DocumentFetchResponse{}, err
		}
		if projection.active() {
			if normalizedDocumentFormat(v.nativeRead.meta.Options.DocumentFormat) == DocumentFormatTemplateV1 {
				value, err = v.nativeRead.templateJSONProjected(value, projection, &out.Stats)
			} else {
				value, err = projectJSONDocument(value, projection, &out.Stats)
			}
			if err != nil {
				return DocumentFetchResponse{}, err
			}
		}
		out.Results[i].Found = true
		out.Results[i].Document = value
		out.Stats.DocumentsFetched++
		out.Stats.DocumentBytes += uint64(len(value))
		out.Stats.OutputBytes += uint64(len(value))
	}
	return out, nil
}

// The existing public encoder uses the SAME private native transaction. Learned
// IDs become caller state only after original publication succeeds.
func (c *Collection) nativeInsertTemplateBatch(ids, documents [][]byte, encoder *TemplateV1Encoder) (result [][]byte, resultErr error) {
	if c.manager.isClosing() {
		return nil, backenddb.ErrClosed
	}
	tx, err := c.nativeJSON.beginWithPrivateLease(c.privateStagingLease, c.name)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = joinErrors(resultErr, tx.Close()) }()
	g := tx.binding(c.name)
	if c.nativeIncarnation != 0 && g.incarnation != c.nativeIncarnation {
		return nil, fmt.Errorf("%w: collection %q was replaced", ErrCollectionNotFound, c.name)
	}
	if normalizedDocumentFormat(g.probe.meta.Options.DocumentFormat) != DocumentFormatTemplateV1 {
		return nil, errors.New("collections: InsertBatchWithTemplateV1Encoder requires a template-v1 collection")
	}
	if encoder.learnedTemplateV1ScopeMismatch(c) {
		return nil, errors.New("collections: template-v1 encoder is bound to a different collection")
	}
	if len(ids) != len(documents) {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	if len(ids) == 0 {
		return nil, nil
	}
	g.allowStored = encoder.allowsTemplateV1StoredDocuments(c)
	g.learnTemplates = true
	if err = tx.InsertBatch(ids, documents); err != nil {
		return nil, err
	}
	result, err = cloneBatchDocumentIDs(ids)
	if err != nil {
		return nil, err
	}
	// Commit detaches and refunds the stage. Keep only caller-owned scalar
	// hash/ID pairs for teaching the encoder after publication succeeds.
	learned := append([]templateV1LearnedTemplate(nil), g.templateLearned...)
	func() {
		csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
		defer c.manager.exitChangeStreamCommit(csExclusive)
		err = tx.Commit()
		accepted := err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)
		if accepted && csCaptured && len(documents) > 0 {
			c.emitInsertBatchChangeEvents(result, ids, documents)
		}
	}()
	if err != nil {
		return nil, err
	}
	encoder.learnTemplateV1Templates(c, learned)
	return result, nil
}
