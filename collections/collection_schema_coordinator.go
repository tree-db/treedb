package collections

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"time"

	backenddb "treedb.dev/engine/db"
)

type chunkLifecycleLock struct {
	token chan struct{}
	refs  int
}

// collectionLiveDocCount maintains a shared, lazy-initialized O(1) live
// document count per (db, collection) across all Collection handles.
//
// Zero value is valid and uninitialized: val stores count+1 when initialized
// (0 means uninitialized/invalidated). Hot reads perform a single atomic load
// with zero locks and zero allocations.
type collectionLiveDocCount struct {
	val      atomic.Int64
	inFlight atomic.Int64
	mu       sync.Mutex
	initCh   chan struct{}
	mutSeq   uint64
}

func (lc *collectionLiveDocCount) getOrInit(ctx context.Context, scanFn func() (int64, error)) (int64, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
	}
	if encoded := lc.val.Load(); encoded > 0 {
		return encoded - 1, nil
	}
	for {
		lc.mu.Lock()
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				lc.mu.Unlock()
				return 0, err
			}
		}
		if encoded := lc.val.Load(); encoded > 0 {
			lc.mu.Unlock()
			return encoded - 1, nil
		}
		if lc.initCh != nil {
			waitCh := lc.initCh
			lc.mu.Unlock()
			if ctx == nil {
				<-waitCh
			} else {
				select {
				case <-waitCh:
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			}
			continue
		}
		ch := make(chan struct{})
		lc.initCh = ch
		seqBefore := lc.mutSeq
		inFlightBefore := lc.inFlight.Load()
		lc.mu.Unlock()

		var (
			count int64
			err   error
		)
		func() {
			defer func() {
				lc.mu.Lock()
				if err == nil && count >= 0 && lc.val.Load() == 0 && inFlightBefore == 0 && lc.inFlight.Load() == 0 && lc.mutSeq == seqBefore {
					lc.val.Store(count + 1)
				}
				lc.initCh = nil
				close(ch)
				lc.mu.Unlock()
			}()
			count, err = scanFn()
		}()
		if err != nil {
			return 0, err
		}
		return count, nil
	}
}

func (lc *collectionLiveDocCount) beginMutation() {
	lc.inFlight.Add(1)
}

func (lc *collectionLiveDocCount) endMutation(delta int64) {
	if delta != 0 {
		lc.mu.Lock()
		lc.mutSeq++
		if cur := lc.val.Load(); cur > 0 {
			next := cur + delta
			if next <= 0 {
				lc.val.Store(0)
			} else {
				lc.val.Store(next)
			}
		}
		lc.mu.Unlock()
	}
	lc.inFlight.Add(-1)
}

func (lc *collectionLiveDocCount) endMutationInvalidate() {
	lc.mu.Lock()
	lc.mutSeq++
	lc.val.Store(0)
	lc.mu.Unlock()
	lc.inFlight.Add(-1)
}

func (lc *collectionLiveDocCount) endMutationNoop() {
	lc.inFlight.Add(-1)
}

func (lc *collectionLiveDocCount) invalidate() {
	lc.mu.Lock()
	lc.mutSeq++
	lc.val.Store(0)
	lc.mu.Unlock()
}

// beginCreateEmpty records the current mutation sequence before a fresh
// CreateCollection publishes, preventing a racing writer from being overwritten.
func (lc *collectionLiveDocCount) beginCreateEmpty() uint64 {
	lc.inFlight.Add(1)
	lc.mu.Lock()
	seq := lc.mutSeq
	lc.mu.Unlock()
	return seq
}

// endCreateEmpty initializes the live document count to 0 (encoded as 1) when a
// fresh collection is created with no intervening or concurrent mutations.
func (lc *collectionLiveDocCount) endCreateEmpty(seqBefore uint64, tracked bool) {
	lc.mu.Lock()
	if tracked {
		if lc.val.Load() == 0 && lc.inFlight.Load() == 1 && lc.mutSeq == seqBefore {
			lc.val.Store(1)
		}
	} else {
		if lc.val.Load() == 0 && lc.inFlight.Load() == 0 && lc.mutSeq == 0 {
			lc.val.Store(1)
		}
	}
	lc.mu.Unlock()
	if tracked {
		lc.inFlight.Add(-1)
	}
}

func (lc *collectionLiveDocCount) abortCreateEmpty(tracked bool) {
	if tracked {
		lc.inFlight.Add(-1)
	}
}

type collectionSchemaCoordinator struct {
	liveDocCount            collectionLiveDocCount
	semanticStreamBlockIDs  semanticStreamBlockIDAllocatorState
	typedGraphFoldActive    atomic.Bool // one unpublished candidate per collection, across managers
	typedGraphOwners        typedGraphReadOwnerAccounting
	typedGraphPhysical      typedGraphPhysicalResourceLedger
	typedPublication        atomic.Pointer[typedGraphPublicationState]
	typedGraphServing       atomic.Pointer[typedGraphServingPolicy]
	typedPublicationDebtMu  sync.Mutex
	typedPublicationDebt    typedGraphPublicationCost
	typedPublicationPending typedGraphPublicationCost

	// Protected by typedPublicationDebtMu. Buffered acknowledgments still need
	// a drain before read admission; immediate publications do not.
	typedPublicationBuffered int
	typedPublicationChanged  chan struct{}
	typedPublicationClosed   bool

	// Native scalar producers share admission through durable completion. DDL
	// and vector/carrier mutations exclude every producer for the same namespace.
	vectorDDLMutationMu sync.RWMutex
	// Multi-row ordinary bulk InsertBatch commits coordinate capture+commit on
	// this per-collection gate after parallel preparation and outside producer
	// pressure maintenance, preventing cross-batch history expiry and barrier
	// collapse without blocking single-row group commit coalescing.
	nativeBulkInsertMu            sync.Mutex
	activeDurablePrepCount        atomic.Int64
	durablePrepMu                 sync.Mutex
	durablePrepActive             int
	durablePrepWaiters            []func()
	durablePrepAfterEnterHook     atomic.Pointer[func()]
	nativeBulkPreimageOnce        sync.Once
	nativeBulkPreimageCap         int
	nativeBulkPreimageTokens      chan struct{}
	nativeLargeBulkPreimageOnce   sync.Once
	nativeLargeBulkPreimageTokens chan struct{}
	nativeBSONSetMu               sync.Mutex
	nativeBSONSetActive           bool
	nativeBSONSetPending          []*nativeBSONSetCoalescerItem
	nativeUpdateCommitMu          sync.Mutex
	nativeUpdateCommitActive      bool
	nativeUpdateCommitPending     []*nativeUpdateCommitItem
	nativeSingleRetryKeyMu        [64]nativeSingleRetryStripe
	schemaMu                      sync.RWMutex
	// namespaceEpoch is incremented under schemaMu.Lock whenever this
	// collection name is dropped or renamed away, fencing stale handles from
	// installing background workers for an older incarnation.
	namespaceEpoch                         atomic.Uint64
	nativeVectorIndexLoadMu                sync.Mutex
	nativeVectorAdmissionMu                sync.RWMutex
	nativeVectorBaseline                   atomic.Pointer[uint64]
	hasNativeVectorIndexes                 atomic.Bool
	secondaryIndexCount                    atomic.Int32
	partitionLiveMu                        sync.RWMutex
	partitionLiveCarriers                  map[string]*columnGraphPartitionLiveCarrier
	partitionLiveReplayFinalizerRegistered bool
	partitionLivePublishMu                 sync.RWMutex
	partitionLiveSearchPins                map[vectorPartitionLiveSearchPinKeyV1]int
	domainsMu                              sync.Mutex
	domains                                map[*collectionWriteDomain]struct{}
	// No-WAL sync drains pause workers across current and newly registered domains.
	indexedSyncDrainWaiters atomic.Int64
	chunkLifecycleMu        sync.Mutex
	chunkLifecycles         map[string]*chunkLifecycleLock
	chunkMutationOnce       sync.Once
	chunkMutationToken      chan struct{}

	// Includes reserved and attempted encoded work within the current explicit
	// maintenance epoch. Reconciliation and pointer-pin release do not renew it.
	typedPublicationEncodedBytes int64
	typedGraphCandidateLimits    typedGraphFoldAssetLimits
	typedGraphCandidateBytes     int64
	typedGraphCandidateAttempts  int64
	typedGraphWorkEpochLimits    *typedGraphWorkEpochLimits
	typedGraphWorkEpoch          uint64
	storageBarrierRootOnce       sync.Once
	storageBarrierRoot           string
	storageBarrierRootErr        error

	// Foreground ColumnStoreCompact preemption of autonomous bgStorageMaintain
	// typed-storage compaction on this collection.
	autoMaintainTypedCompactMu       sync.Mutex
	autoMaintainTypedCompactPreempts int
	autoMaintainTypedCompactActive   *autoMaintainTypedCompactSlot
}

type autoMaintainTypedCompactSlot struct {
	ctx       context.Context
	cancel    context.CancelFunc
	preempted atomic.Bool
}

func (c *collectionSchemaCoordinator) canonicalStorageBarrierRoot(root string) (string, error) {
	c.storageBarrierRootOnce.Do(func() {
		c.storageBarrierRoot, c.storageBarrierRootErr = canonicalVectorPartitionStorageRootV1(root)
	})
	return c.storageBarrierRoot, c.storageBarrierRootErr
}

const (
	nativeBulkPreimageMaxConcurrent        = 8
	nativeBulkPreimageMaxConcurrentDurable = 16
	nativeLargeBulkPreimageMinDocs         = 4000
)

// bulkPreimageWorkCount scales a bulk insert batch's document count by the
// collection's known secondary index count (docCount * (1 + secondaryIndexes))
// so high-index medium batches (e.g. 1000 docs x 8..32 indexes) are bounded
// just like multi-thousand-doc batches and do not spike COW in-flight bytes
// into capacity-refusal fallback at high producer counts.
func (coord *collectionSchemaCoordinator) bulkPreimageWorkCount(docCount int) int {
	if coord == nil || docCount <= 0 {
		return docCount
	}
	idxCount := int(coord.secondaryIndexCount.Load())
	if idxCount <= 0 {
		return docCount
	}
	if idxCount >= math.MaxInt {
		return math.MaxInt
	}
	if docCount > math.MaxInt/(1+idxCount) {
		return math.MaxInt
	}
	return docCount * (1 + idxCount)
}

type durableBulkPrepToken struct {
	coord  *collectionSchemaCoordinator
	active bool
}

func (t *durableBulkPrepToken) Held() bool {
	return t != nil && t.active
}

// enterDurableBulkPrep registers a bulk durable producer in the collection's
// active durable prep cohort. Solo producers (active == 1) announce zero
// waiters so they preserve the immediate zero-delay singleton fast path. Once
// >=2 bulk producers overlap in the cohort, all active members (including the
// first producer) are backed by announced durable waiters so durableIntents
// never transiently drops to 0 while any peer is still preparing or queued on
// nativeBulkInsertMu.
//
// Callers must always invoke token.Release() via defer (and may also release
// early on beforeDurableWait after WAL registration). Release is idempotent and
// safe on error, retry, cancellation, or panic.
func (coord *collectionSchemaCoordinator) enterDurableBulkPrep(db *backenddb.DB) durableBulkPrepToken {
	if coord == nil || db == nil || !db.NativeCommandWALGroupCommitActive() {
		return durableBulkPrepToken{}
	}
	coord.durablePrepMu.Lock()
	coord.durablePrepActive++
	active := coord.durablePrepActive
	if active >= 2 {
		for len(coord.durablePrepWaiters) < active {
			fn := db.AnnounceNativeDurableWaiter()
			if fn == nil {
				break
			}
			coord.durablePrepWaiters = append(coord.durablePrepWaiters, fn)
		}
	}
	coord.activeDurablePrepCount.Store(int64(active))
	coord.durablePrepMu.Unlock()
	token := durableBulkPrepToken{coord: coord, active: true}
	if hook := coord.durablePrepAfterEnterHook.Load(); hook != nil && *hook != nil {
		completed := false
		defer func() {
			if !completed {
				token.Release()
			}
		}()
		(*hook)()
		completed = true
	}
	return token
}

// Release removes this producer from the active durable prep cohort and
// releases any surplus announced durable waiters outside durablePrepMu. When
// active reaches 0, all cohort waiters are guaranteed released. Idempotent.
func (t *durableBulkPrepToken) Release() {
	if t == nil || !t.active || t.coord == nil {
		return
	}
	t.active = false
	coord := t.coord
	t.coord = nil

	var singleRelease func()
	var multiRelease []func()

	coord.durablePrepMu.Lock()
	if coord.durablePrepActive > 0 {
		coord.durablePrepActive--
	}
	active := coord.durablePrepActive
	coord.activeDurablePrepCount.Store(int64(active))
	if n := len(coord.durablePrepWaiters); n > active {
		excess := n - active
		if excess == 1 {
			singleRelease = coord.durablePrepWaiters[n-1]
			coord.durablePrepWaiters[n-1] = nil
			coord.durablePrepWaiters = coord.durablePrepWaiters[:n-1]
		} else {
			multiRelease = make([]func(), excess)
			copy(multiRelease, coord.durablePrepWaiters[active:n])
			clear(coord.durablePrepWaiters[active:n])
			coord.durablePrepWaiters = coord.durablePrepWaiters[:active]
		}
	}
	coord.durablePrepMu.Unlock()

	if singleRelease != nil {
		singleRelease()
	}
	for _, fn := range multiRelease {
		if fn != nil {
			fn()
		}
	}
}

// acquireBulkPreimageSlotForCount bounds concurrent off-gate bulk insert
// preimages per collection. Under durable group commit, small batches (<4000
// total doc+index entries) may use up to nativeBulkPreimageMaxConcurrentDurable
// slots to feed high producer counts, while larger batches stay bounded to
// nativeBulkPreimageMaxConcurrent so concurrent large or high-index preimages
// do not spike COW in-flight bytes into capacity-refusal fallback.
func (coord *collectionSchemaCoordinator) acquireBulkPreimageSlotForCount(workCount int) func() {
	if coord == nil {
		return func() {}
	}
	if workCount >= nativeLargeBulkPreimageMinDocs && coord.nativeBulkPreimageCap > nativeBulkPreimageMaxConcurrent {
		coord.nativeLargeBulkPreimageOnce.Do(func() {
			tokens := make(chan struct{}, nativeBulkPreimageMaxConcurrent)
			for range nativeBulkPreimageMaxConcurrent {
				tokens <- struct{}{}
			}
			coord.nativeLargeBulkPreimageTokens = tokens
		})
		<-coord.nativeLargeBulkPreimageTokens
		releaseInner := coord.acquireBulkPreimageSlot()
		var releaseOnce sync.Once
		return func() {
			releaseOnce.Do(func() {
				releaseInner()
				coord.nativeLargeBulkPreimageTokens <- struct{}{}
			})
		}
	}
	return coord.acquireBulkPreimageSlot()
}

// acquireBulkPreimageSlot bounds concurrent off-gate bulk insert preimages per
// collection so parallel producers overlap CPU preparation with serialized
// commit without exhausting finite COW in-flight headroom. Lazy sync.Once
// initialization keeps zero-value coordinators usable without deadlocking.
func (coord *collectionSchemaCoordinator) acquireBulkPreimageSlot() func() {
	if coord == nil {
		return func() {}
	}
	coord.nativeBulkPreimageOnce.Do(func() {
		capSlots := coord.nativeBulkPreimageCap
		if capSlots <= 0 {
			capSlots = nativeBulkPreimageMaxConcurrent
		}
		tokens := make(chan struct{}, capSlots)
		for range capSlots {
			tokens <- struct{}{}
		}
		coord.nativeBulkPreimageTokens = tokens
	})
	<-coord.nativeBulkPreimageTokens
	var releaseOnce sync.Once
	return func() {
		releaseOnce.Do(func() {
			coord.nativeBulkPreimageTokens <- struct{}{}
		})
	}
}

func (coord *collectionSchemaCoordinator) registerPartitionLiveSearchPin(key vectorPartitionLiveSearchPinKeyV1) {
	coord.partitionLiveMu.Lock()
	if coord.partitionLiveSearchPins == nil {
		coord.partitionLiveSearchPins = make(map[vectorPartitionLiveSearchPinKeyV1]int)
	}
	coord.partitionLiveSearchPins[key]++
	coord.partitionLiveMu.Unlock()
}

func (coord *collectionSchemaCoordinator) unregisterPartitionLiveSearchPin(key vectorPartitionLiveSearchPinKeyV1) {
	coord.partitionLiveMu.Lock()
	if count := coord.partitionLiveSearchPins[key]; count <= 1 {
		delete(coord.partitionLiveSearchPins, key)
	} else {
		coord.partitionLiveSearchPins[key] = count - 1
	}
	coord.partitionLiveMu.Unlock()
}

func (coord *collectionSchemaCoordinator) hasPartitionLiveSearchPin(key vectorPartitionLiveSearchPinKeyV1) bool {
	if coord == nil {
		return false
	}
	coord.partitionLiveMu.RLock()
	has := coord.partitionLiveSearchPins[key] > 0
	coord.partitionLiveMu.RUnlock()
	return has
}

func (coord *collectionSchemaCoordinator) partitionLiveCarrier(name string) *columnGraphPartitionLiveCarrier {
	if coord == nil || name == "" {
		return nil
	}
	coord.partitionLiveMu.RLock()
	carrier := coord.partitionLiveCarriers[name]
	coord.partitionLiveMu.RUnlock()
	return carrier
}

func (coord *collectionSchemaCoordinator) partitionLiveCarrierList() []*columnGraphPartitionLiveCarrier {
	if coord == nil {
		return nil
	}
	coord.partitionLiveMu.RLock()
	if len(coord.partitionLiveCarriers) == 0 {
		coord.partitionLiveMu.RUnlock()
		return nil
	}
	out := make([]*columnGraphPartitionLiveCarrier, 0, len(coord.partitionLiveCarriers))
	for _, carrier := range coord.partitionLiveCarriers {
		out = append(out, carrier)
	}
	coord.partitionLiveMu.RUnlock()
	return out
}

func (coord *collectionSchemaCoordinator) partitionLiveCarrierListContext(ctx context.Context) ([]*columnGraphPartitionLiveCarrier, error) {
	if coord == nil {
		return nil, nil
	}
	if err := tryRWMutexRLockWithContext(ctx, &coord.partitionLiveMu); err != nil {
		return nil, err
	}
	if len(coord.partitionLiveCarriers) == 0 {
		coord.partitionLiveMu.RUnlock()
		return nil, nil
	}
	out := make([]*columnGraphPartitionLiveCarrier, 0, len(coord.partitionLiveCarriers))
	for _, carrier := range coord.partitionLiveCarriers {
		out = append(out, carrier)
	}
	coord.partitionLiveMu.RUnlock()
	return out, nil
}

func (coord *collectionSchemaCoordinator) tryPartitionLiveCarrierList() ([]*columnGraphPartitionLiveCarrier, bool) {
	if coord == nil {
		return nil, true
	}
	if !coord.partitionLiveMu.TryRLock() {
		return nil, false
	}
	if len(coord.partitionLiveCarriers) == 0 {
		coord.partitionLiveMu.RUnlock()
		return nil, true
	}
	out := make([]*columnGraphPartitionLiveCarrier, 0, len(coord.partitionLiveCarriers))
	for _, carrier := range coord.partitionLiveCarriers {
		out = append(out, carrier)
	}
	coord.partitionLiveMu.RUnlock()
	return out, true
}

func (coord *collectionSchemaCoordinator) hasPartitionLiveCarrier() bool {
	if coord == nil {
		return false
	}
	coord.partitionLiveMu.RLock()
	has := len(coord.partitionLiveCarriers) != 0
	coord.partitionLiveMu.RUnlock()
	return has
}

func (coord *collectionSchemaCoordinator) hasPartitionLiveCarrierContext(ctx context.Context) (bool, error) {
	if coord == nil {
		return false, nil
	}
	if err := tryRWMutexRLockWithContext(ctx, &coord.partitionLiveMu); err != nil {
		return false, err
	}
	has := len(coord.partitionLiveCarriers) != 0
	coord.partitionLiveMu.RUnlock()
	return has, nil
}

func (coord *collectionSchemaCoordinator) registerPartitionLiveCarrier(carrier *columnGraphPartitionLiveCarrier) {
	if coord == nil || carrier == nil || carrier.name == "" {
		return
	}
	coord.partitionLiveMu.Lock()
	if coord.partitionLiveCarriers == nil {
		coord.partitionLiveCarriers = make(map[string]*columnGraphPartitionLiveCarrier)
	}
	coord.partitionLiveCarriers[carrier.name] = carrier
	registerReplayFinalizer := !coord.partitionLiveReplayFinalizerRegistered
	coord.partitionLiveMu.Unlock()
	if registerReplayFinalizer && carrier.collection != nil && carrier.collection.db != nil && carrier.collection.db.RegisterCommandWALReplayFinalizer(coord.persistPartitionLiveReplayCarriers) {
		coord.partitionLiveMu.Lock()
		coord.partitionLiveReplayFinalizerRegistered = true
		coord.partitionLiveMu.Unlock()
	}
}

func (coord *collectionSchemaCoordinator) persistPartitionLiveReplayCarriers() error {
	if coord == nil {
		return nil
	}
	var persistErr error
	for _, carrier := range coord.partitionLiveCarrierList() {
		if _, err := carrier.saveColumnGraphPartitionLiveDelta(); err != nil {
			persistErr = errors.Join(persistErr, err)
		}
	}
	return persistErr
}

func (coord *collectionSchemaCoordinator) unregisterPartitionLiveCarrier(name string, expected *columnGraphPartitionLiveCarrier) {
	if coord == nil || name == "" || expected == nil {
		return
	}
	coord.partitionLiveMu.Lock()
	if coord.partitionLiveCarriers[name] == expected {
		delete(coord.partitionLiveCarriers, name)
	}
	coord.partitionLiveMu.Unlock()
}

type collectionDBSchemaCoordinators struct {
	mu          sync.Mutex
	collections map[string]*collectionSchemaCoordinator
	// Create status needs one DB-scoped owner, without retaining a namespace
	// coordinator for every fresh name refused before native admission.
	nativeCreateMu sync.Mutex
	sourceMu       sync.Mutex
	sourceManager  *CollectionManager
}

var collectionSchemaCoordinators sync.Map

var collectionSchemaMutationFlushHook struct {
	mu sync.Mutex
	fn func()
}

var collectionSchemaMutationBeforeLockHook struct {
	mu sync.Mutex
	fn func()
}

// setCollectionSchemaMutationFlushHookForTest temporarily replaces the flush
// hook and returns a closure that restores the previous hook.
func setCollectionSchemaMutationFlushHookForTest(fn func()) func() {
	collectionSchemaMutationFlushHook.mu.Lock()
	prev := collectionSchemaMutationFlushHook.fn
	collectionSchemaMutationFlushHook.fn = fn
	collectionSchemaMutationFlushHook.mu.Unlock()
	return func() {
		collectionSchemaMutationFlushHook.mu.Lock()
		collectionSchemaMutationFlushHook.fn = prev
		collectionSchemaMutationFlushHook.mu.Unlock()
	}
}

func runCollectionSchemaMutationFlushHookForTest() {
	collectionSchemaMutationFlushHook.mu.Lock()
	fn := collectionSchemaMutationFlushHook.fn
	collectionSchemaMutationFlushHook.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// setCollectionSchemaMutationBeforeLockHookForTest temporarily replaces the
// pre-lock hook and returns a closure that restores the previous hook.
func setCollectionSchemaMutationBeforeLockHookForTest(fn func()) func() {
	collectionSchemaMutationBeforeLockHook.mu.Lock()
	prev := collectionSchemaMutationBeforeLockHook.fn
	collectionSchemaMutationBeforeLockHook.fn = fn
	collectionSchemaMutationBeforeLockHook.mu.Unlock()
	return func() {
		collectionSchemaMutationBeforeLockHook.mu.Lock()
		collectionSchemaMutationBeforeLockHook.fn = prev
		collectionSchemaMutationBeforeLockHook.mu.Unlock()
	}
}

func runCollectionSchemaMutationBeforeLockHookForTest() {
	collectionSchemaMutationBeforeLockHook.mu.Lock()
	fn := collectionSchemaMutationBeforeLockHook.fn
	collectionSchemaMutationBeforeLockHook.mu.Unlock()
	if fn != nil {
		fn()
	}
}

func existingCollectionSchemaCoordinatorForDBCollection(db *backenddb.DB, collection string) *collectionSchemaCoordinator {
	if db == nil || collection == "" {
		return nil
	}
	dbCoord := collectionDBSchemaCoordinatorForDB(db)
	if dbCoord == nil {
		return nil
	}
	dbCoord.mu.Lock()
	coord := dbCoord.collections[collection]
	dbCoord.mu.Unlock()
	return coord
}

func collectionSchemaCoordinatorForDBCollection(db *backenddb.DB, collection string) *collectionSchemaCoordinator {
	if db == nil || collection == "" {
		return nil
	}
	dbCoord := collectionDBSchemaCoordinatorForDB(db)
	if dbCoord == nil {
		return nil
	}
	dbCoord.mu.Lock()
	defer dbCoord.mu.Unlock()
	if dbCoord.collections == nil {
		dbCoord.collections = make(map[string]*collectionSchemaCoordinator)
	}
	coord := dbCoord.collections[collection]
	if coord == nil {
		coord = &collectionSchemaCoordinator{
			nativeBulkPreimageCap: nativeBulkPreimageMaxConcurrentDurable,
		}
		dbCoord.collections[collection] = coord
	}
	return coord
}

func collectionDBSchemaCoordinatorForDB(db *backenddb.DB) *collectionDBSchemaCoordinators {
	if db == nil {
		return nil
	}
	// Close hooks may still need the established coordinator after new hook
	// registration is closed. Its lifetime ends only after those hooks finish.
	if existing, ok := collectionSchemaCoordinators.Load(db); ok {
		return existing.(*collectionDBSchemaCoordinators)
	}
	coord := &collectionDBSchemaCoordinators{}
	var actual any
	var loaded bool
	var unregisterRelocation func()
	if _, ok := db.RegisterCloseHookIfOpenAfter(func() bool {
		actual, loaded = collectionSchemaCoordinators.LoadOrStore(db, coord)
		if !loaded {
			unregisterRelocation = db.RegisterCollectionRootRelocation(coord.prepareRootRelocation(db.Dir()))
		}
		return !loaded
	}, func() error {
		type namedCoordinator struct {
			name  string
			value *collectionSchemaCoordinator
		}
		coord.mu.Lock()
		collections := make([]namedCoordinator, 0, len(coord.collections))
		for name, collection := range coord.collections {
			collections = append(collections, namedCoordinator{name: name, value: collection})
		}
		coord.mu.Unlock()
		var closeErr error
		for _, named := range collections {
			collection := named.value
			// Command-WAL replay managers are intentionally hookless, but their
			// restored standalone partition carriers are owned by this DB-scoped
			// coordinator. Persist replay-reconciled carriers at the real DB close
			// boundary so a later checkpoint/reopen does not lose the overlay.
			for _, carrier := range collection.partitionLiveCarrierList() {
				if _, err := carrier.saveColumnGraphPartitionLiveDelta(); err != nil {
					closeErr = errors.Join(closeErr, err)
				}
			}
			collection.typedPublicationDebtMu.Lock()
			collection.typedPublicationClosed = true
			collection.wakeTypedGraphPublicationWaitersLocked()
			collection.typedPublicationDebtMu.Unlock()
			closeErr = errors.Join(closeErr, collection.typedGraphPhysical.closeForDB(db, db.ColumnAssetRootDir(), named.name))
		}
		unregisterRelocation()
		collectionSchemaCoordinators.Delete(db)
		return closeErr
	}); !ok {
		return nil
	}
	if loaded {
		return actual.(*collectionDBSchemaCoordinators)
	}
	return coord
}

func (coord *collectionSchemaCoordinator) registerDomain(domain *collectionWriteDomain) {
	if coord == nil || domain == nil {
		return
	}
	coord.domainsMu.Lock()
	defer coord.domainsMu.Unlock()
	if coord.domains == nil {
		coord.domains = make(map[*collectionWriteDomain]struct{})
	}
	coord.domains[domain] = struct{}{}
}

func (coord *collectionSchemaCoordinator) unregisterDomain(domain *collectionWriteDomain) {
	if coord == nil || domain == nil {
		return
	}
	coord.domainsMu.Lock()
	delete(coord.domains, domain)
	coord.domainsMu.Unlock()
}

func (coord *collectionSchemaCoordinator) snapshotDomains() []*collectionWriteDomain {
	domains, _ := coord.snapshotDomainsContext(context.Background())
	return domains
}

func (coord *collectionSchemaCoordinator) snapshotDomainsContext(ctx context.Context) ([]*collectionWriteDomain, error) {
	if coord == nil {
		return nil, nil
	}
	if err := tryMutexLockWithContext(ctx, &coord.domainsMu); err != nil {
		return nil, err
	}
	defer coord.domainsMu.Unlock()
	out := make([]*collectionWriteDomain, 0, len(coord.domains))
	for domain := range coord.domains {
		if domain != nil {
			out = append(out, domain)
		}
	}
	return out, nil
}

func (coord *collectionSchemaCoordinator) lockChunkLifecycle(ctx context.Context, parentID string) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	coord.chunkLifecycleMu.Lock()
	if coord.chunkLifecycles == nil {
		coord.chunkLifecycles = make(map[string]*chunkLifecycleLock)
	}
	entry := coord.chunkLifecycles[parentID]
	if entry == nil {
		entry = &chunkLifecycleLock{token: make(chan struct{}, 1)}
		entry.token <- struct{}{}
		coord.chunkLifecycles[parentID] = entry
	}
	entry.refs++
	coord.chunkLifecycleMu.Unlock()

	select {
	case <-entry.token:
		var once sync.Once
		return func() {
			once.Do(func() {
				entry.token <- struct{}{}
				coord.releaseChunkLifecycleRef(parentID, entry)
			})
		}, nil
	case <-ctx.Done():
		coord.releaseChunkLifecycleRef(parentID, entry)
		return nil, ctx.Err()
	}
}

func (coord *collectionSchemaCoordinator) releaseChunkLifecycleRef(parentID string, entry *chunkLifecycleLock) {
	coord.chunkLifecycleMu.Lock()
	defer coord.chunkLifecycleMu.Unlock()
	entry.refs--
	if entry.refs == 0 {
		delete(coord.chunkLifecycles, parentID)
	}
}

func (c *Collection) collectionSchemaCoordinator() *collectionSchemaCoordinator {
	if c != nil && c.nativeSchemaCoordinator != nil {
		return c.nativeSchemaCoordinator
	}
	if c == nil {
		return nil
	}
	if c.writeDomain != nil && c.writeDomain.schemaCoordinator != nil {
		return c.writeDomain.schemaCoordinator
	}
	name := c.name
	if name == "" {
		name = c.currentMeta().Name
	}
	if c.nativeJSON != nil {
		return collectionSchemaCoordinatorForDBCollection(c.nativeJSON.db, name)
	}
	return collectionSchemaCoordinatorForDBCollection(c.db, name)
}

func (c *Collection) lockCollectionSchemaRead() func() {
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return func() {}
	}
	coord.schemaMu.RLock()
	return coord.schemaMu.RUnlock
}

func (c *Collection) lockCollectionSchemaReadWithContext(ctx context.Context) (func(), error) {
	if ctx == nil || ctx.Done() == nil {
		return c.lockCollectionSchemaRead(), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return func() {}, nil
	}
	if coord.schemaMu.TryRLock() {
		return coord.schemaMu.RUnlock, nil
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			if coord.schemaMu.TryRLock() {
				return coord.schemaMu.RUnlock, nil
			}
		}
	}
}

func (c *Collection) lockCollectionSchemaWrite() func() {
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return func() {}
	}
	coord.schemaMu.Lock()
	return coord.schemaMu.Unlock
}

func (c *Collection) lockCollectionSchemaWriteWithContext(ctx context.Context) (func(), error) {
	if ctx == nil || ctx.Done() == nil {
		return c.lockCollectionSchemaWrite(), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return func() {}, nil
	}
	if coord.schemaMu.TryLock() {
		return coord.schemaMu.Unlock, nil
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			if coord.schemaMu.TryLock() {
				return coord.schemaMu.Unlock, nil
			}
		}
	}
}

func (c *Collection) lockNativeVectorAdmissionWrite() func() {
	admissionMu := c.nativeVectorAdmissionMutex()
	if admissionMu == nil {
		return func() {}
	}
	domains := []*collectionWriteDomain{c.writeDomain}
	if coord := c.collectionSchemaCoordinator(); coord != nil {
		domains = coord.snapshotDomains()
	}
	for {
		for _, domain := range domains {
			domain.waitIndexedAsyncFlush()
		}
		admissionMu.Lock()
		running := false
		for _, domain := range domains {
			running = running || domain.indexedAsyncFlushRunning()
		}
		if !running {
			return admissionMu.Unlock
		}
		admissionMu.Unlock()
	}
}

func (c *Collection) flushCollectionWriteDomainsForSchemaMutation() error {
	if c == nil || c.db == nil {
		return nil
	}
	runCollectionSchemaMutationFlushHookForTest()
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return c.flushBufferedWrites()
	}
	for _, domain := range coord.snapshotDomains() {
		if domain == nil {
			continue
		}
		if err := flushCollectionWriteDomain(c.db, domain); err != nil {
			return err
		}
	}
	return nil
}

func (c *Collection) flushCollectionWriteDomainsWithVectorAdmissionLocked() error {
	if c == nil || c.db == nil {
		return nil
	}
	runCollectionSchemaMutationFlushHookForTest()
	coord := c.collectionSchemaCoordinator()
	if coord == nil {
		return c.flushBufferedWritesWithVectorAdmissionLocked()
	}
	for _, domain := range coord.snapshotDomains() {
		if domain == nil {
			continue
		}
		collection := collectionForWriteDomainPublication(c.db, domain)
		unlockMutation := lockCollectionDomainMutation(domain)
		err := collection.flushBufferedWritesWithVectorAdmissionLocked()
		unlockMutation.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}
