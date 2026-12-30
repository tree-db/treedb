package caching

import (
	"context"
	"sync"
	"sync/atomic"
	"unsafe"

	"treedb.dev/engine/batch"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/durabilitycut"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
	"treedb.dev/internal/transactionowner"
)

// NativeSemanticCapture retains the exact raw+semantic+disk cut, never a new
// backend capture. State and Snapshot are borrowed until Close. This internal
// capability is admitted before allocation and belongs to this public owner.
type NativeSemanticCapture struct {
	projectionMu sync.Mutex // derived initialization versus this capture's Close and cut refresh
	cache        *cowCache
	cut          *cowReadCut
	prevCut      *cowReadCut // non-nil only between BeginRefreshNativeCut and Commit/AbortRefreshNativeCut
	leaseStorage memtable.COWExternalLease
	dictionary   cowDictionaryReadProvider // immutable provider capability; shared decoders own copied definitions
	prevDict     cowDictionaryReadProvider
	pooled       atomic.Bool // true only for single-owner captures acquired via CapturePooledNativeSemanticState
}

var nativeSemanticCapturePool = sync.Pool{
	New: func() any {
		return &NativeSemanticCapture{}
	},
}

func (db *DB) CaptureNativeSemanticState(owner *transactionowner.Owner) (*NativeSemanticCapture, error) {
	if db == nil || db.cow == nil || owner == nil || db.cow.txnOwner != owner {
		return nil, ErrCOWUnsupported
	}
	lease, err := db.cow.acquireExternalValue(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(NativeSemanticCapture{}))))
	if err != nil {
		return nil, err
	}
	cut := db.cow.retainCut()
	if cut == nil {
		lease.Close()
		return nil, backenddb.ErrClosed
	}
	provider, _ := db.loadDictStore().(cowDictionaryReadProvider)
	return &NativeSemanticCapture{cache: db.cow, cut: cut, leaseStorage: lease, dictionary: provider}, nil
}

// CapturePooledNativeSemanticState returns a single-owner *NativeSemanticCapture
// backed by a sync.Pool. Unlike CaptureNativeSemanticState (which is not
// recycled, though callers must still serialize State, Snapshot, and
// LogicalSequence against Close and refresh and stop using borrowed state once
// its lifetime ends; only Close, NativeCatalogProjection, and
// BeginRefreshNativeCut serialize on projectionMu), callers MUST release the
// returned capture with Release() once and MUST NOT retain or call any method
// on it after Release() returns. Calling Close() alone safely closes the cut
// without returning the struct to the pool.
func (db *DB) CapturePooledNativeSemanticState(owner *transactionowner.Owner) (*NativeSemanticCapture, error) {
	if db == nil || db.cow == nil || owner == nil || db.cow.txnOwner != owner {
		return nil, ErrCOWUnsupported
	}
	lease, err := db.cow.acquireExternalValue(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(NativeSemanticCapture{}))))
	if err != nil {
		return nil, err
	}
	cut := db.cow.retainCut()
	if cut == nil {
		lease.Close()
		return nil, backenddb.ErrClosed
	}
	provider, _ := db.loadDictStore().(cowDictionaryReadProvider)
	c := nativeSemanticCapturePool.Get().(*NativeSemanticCapture)
	// Never zero projectionMu; only initialize data fields on the unreferenced
	// single-owner pooled instance.
	c.cache = db.cow
	c.cut = cut
	c.prevCut = nil
	c.leaseStorage = lease
	c.dictionary = provider
	c.prevDict = nil
	c.pooled.Store(true)
	return c, nil
}

// Release closes c (if still open) and, if c was acquired from
// CapturePooledNativeSemanticState, scrubs all data/reference fields without
// zeroing projectionMu and returns c to the pool at most once. Callers must
// NOT access c after Release returns. On non-pooled captures from
// CaptureNativeSemanticState, Release behaves identically to Close.
func (c *NativeSemanticCapture) Release() error {
	if c == nil {
		return nil
	}
	if !c.pooled.CompareAndSwap(true, false) {
		return c.Close()
	}
	err := c.Close()
	nativeSemanticCapturePool.Put(c)
	return err
}

// One fixed, separately synchronized derived slot belongs to the original cut.
// It is not inherited by successors, included in State(), or used for native
// publication/OCC. Its containing allocation is admitted by cowCutCharge.
// The imported state owns only its original admitted immutable catalog backing.
type cowNativeCatalogProjection struct {
	mu    sync.Mutex
	state backenddb.NativeSemanticState
}

// NativeCatalogProjection derives the cold catalog once from THIS retained cut.
// build borrows this exact capture synchronously; it must not reenter this method
// or Close this capture. On success it transfers one state reference to the cut;
// on error the partial state is returned to the caller for its existing cleanup.
// The callback must be a preadmitted/static function; no closure is retained. The result
// is borrowed until this capture closes, not a new semantic publication.
func (c *NativeSemanticCapture) NativeCatalogProjection(build func(backenddb.NativeSemanticCapture) (backenddb.NativeSemanticState, error)) (backenddb.NativeSemanticState, error) {
	if c == nil {
		return nil, backenddb.ErrClosed
	}
	c.projectionMu.Lock()
	defer c.projectionMu.Unlock()
	if c.cut == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	if c.cut.semanticRootSet != nil {
		return c.cut.semanticRootSet, nil
	}
	if build == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	projection := &c.cut.catalogProjection
	projection.mu.Lock()
	defer projection.mu.Unlock()
	if projection.state != nil {
		return projection.state, nil
	}
	state, err := build(c)
	if err != nil {
		return state, err
	}
	if state == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	projection.state = state
	return state, nil
}

func (c *NativeSemanticCapture) State() backenddb.NativeSemanticState { return c.cut.semanticRootSet }
func (c *NativeSemanticCapture) Snapshot() *backenddb.Snapshot        { return c.cut.basis.snapshot }
func (c *NativeSemanticCapture) LogicalSequence() uint64              { return c.cut.logicalSeq }

// IsCurrentNativeCut reports whether c still retains the active live COW cut.
// Because c holds a positive refcount on c.cut, c.cut cannot be recycled while
// c is open, so pointer equality against cache.liveCut is exact and allocation-free.
func (c *NativeSemanticCapture) IsCurrentNativeCut() bool {
	if c == nil || c.cache == nil || c.cut == nil {
		return false
	}
	return c.cache.liveCut.Load() == c.cut
}

// BeginRefreshNativeCut advances c in place to the current live COW cut without
// allocating a new NativeSemanticCapture or acquiring a new COWBudget external
// lease. The refresh is revertible until CommitRefreshNativeCut or
// AbortRefreshNativeCut is called:
//   - If c already retains the current live cut, BeginRefreshNativeCut returns
//     nil immediately with zero allocations and c.prevCut left nil.
//   - If a newer cut is installed, c retains it, swaps c.cut and c.dictionary
//     in place, and stashes the prior cut/dictionary until Commit or Abort.
//   - Calling BeginRefreshNativeCut while a previous refresh is still pending
//     fails closed with ErrCOWUnsupported; calling it on a closed capture or
//     database returns backenddb.ErrClosed with c.cut unchanged.
//
// Concurrency contract: State(), Snapshot(), and LogicalSequence() read c.cut
// lock-free, so callers MUST externally serialize BeginRefreshNativeCut,
// CommitRefreshNativeCut, and AbortRefreshNativeCut against concurrent reads
// and open NativeJSONReads on this capture (which collections.Transaction
// guarantees under tx.mu).
func (c *NativeSemanticCapture) BeginRefreshNativeCut() error {
	if c == nil {
		return backenddb.ErrClosed
	}
	c.projectionMu.Lock()
	defer c.projectionMu.Unlock()
	if c.cache == nil || c.cut == nil || c.cache.readClosed.Load() {
		return backenddb.ErrClosed
	}
	if c.prevCut != nil {
		return ErrCOWUnsupported
	}
	if c.cache.liveCut.Load() == c.cut {
		return nil
	}
	newCut := c.cache.retainCut()
	if newCut == nil {
		return backenddb.ErrClosed
	}
	var provider cowDictionaryReadProvider
	if c.cache.ownerDB != nil {
		provider, _ = c.cache.ownerDB.loadDictStore().(cowDictionaryReadProvider)
	}
	c.prevCut = c.cut
	c.prevDict = c.dictionary
	c.cut = newCut
	c.dictionary = provider
	return nil
}

// CommitRefreshNativeCut completes a pending BeginRefreshNativeCut by releasing
// the previously retained cut strictly outside c.projectionMu (matching Close).
// Calling CommitRefreshNativeCut when no refresh is pending is a safe no-op.
func (c *NativeSemanticCapture) CommitRefreshNativeCut() {
	if c == nil {
		return
	}
	c.projectionMu.Lock()
	old, cache := c.prevCut, c.cache
	c.prevCut, c.prevDict = nil, nil
	c.projectionMu.Unlock()
	if old != nil && cache != nil {
		if err := cache.releaseCut(old); err != nil && cache.ownerDB != nil {
			cache.ownerDB.reportError(err)
		}
	}
}

// AbortRefreshNativeCut rolls back a pending BeginRefreshNativeCut, restoring
// the previous cut and dictionary and releasing the newly retained cut strictly
// outside c.projectionMu. Calling AbortRefreshNativeCut when no refresh is
// pending is a safe no-op.
func (c *NativeSemanticCapture) AbortRefreshNativeCut() {
	if c == nil {
		return
	}
	c.projectionMu.Lock()
	var bad *cowReadCut
	var cache *cowCache
	if c.prevCut != nil {
		bad = c.cut
		cache = c.cache
		c.cut = c.prevCut
		c.dictionary = c.prevDict
		c.prevCut = nil
		c.prevDict = nil
	}
	c.projectionMu.Unlock()
	if bad != nil && cache != nil {
		if err := cache.releaseCut(bad); err != nil && cache.ownerDB != nil {
			cache.ownerDB.reportError(err)
		}
	}
}

var _ interface {
	backenddb.NativeSemanticAllocator
	AcquireExternalValue(uint64) (memtable.COWExternalLease, error)
	AcquireExternalResizableValue(uint64) (memtable.COWExternalLease, error)
} = (*memtable.COWBudget)(nil)

func (c *NativeSemanticCapture) AdmitNativeBytes(bytes uint64) (backenddb.NativeAllocationReceipt, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.cache.admitNativeBytes(bytes)
}

func (c *NativeSemanticCapture) AcquireExternalValue(bytes uint64) (memtable.COWExternalLease, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return memtable.COWExternalLease{}, backenddb.ErrClosed
	}
	return c.cache.acquireExternalValue(bytes)
}

func (c *NativeSemanticCapture) AcquireExternalResizableValue(bytes uint64) (memtable.COWExternalLease, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return memtable.COWExternalLease{}, backenddb.ErrClosed
	}
	return c.cache.acquireExternalResizableValue(bytes)
}

func (c *NativeSemanticCapture) WaveWorkerReclaimGen() uint64 {
	if c == nil || c.cut == nil || c.cache == nil {
		return 0
	}
	return c.cache.reclaimGen()
}

func (c *NativeSemanticCapture) ReleaseIdleWaveWorkersSince(gen uint64) bool {
	if c == nil || c.cut == nil || c.cache == nil {
		return false
	}
	return c.cache.releaseIdleWaveWorkersSince(gen)
}

func (c *NativeSemanticCapture) NativeAllocator() backenddb.NativeSemanticAllocator {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil
	}
	return c.cache.budget
}
func (c *NativeSemanticCapture) NativeMaintenanceAllocator() backenddb.NativeSemanticAllocator {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil
	}
	return c.cache.maintenance
}

// This optional operation belongs to the original live capture, never to the
// cache-free allocator or a retained receipt. It changes no captured authority.
func (c *NativeSemanticCapture) TryReleaseIdleNativeReadScratch() bool {
	return c != nil && c.cut != nil && c.cache != nil && c.cache.tryReleaseIdleGenericReadScratch()
}

func (c *NativeSemanticCapture) Close() error {
	if c == nil {
		return nil
	}
	c.projectionMu.Lock()
	if c.cut == nil {
		c.projectionMu.Unlock()
		return nil
	}
	cut, prevCut, cache, lease := c.cut, c.prevCut, c.cache, c.leaseStorage
	c.cut, c.prevCut, c.cache, c.leaseStorage, c.dictionary, c.prevDict = nil, nil, nil, memtable.COWExternalLease{}, nil, nil
	c.projectionMu.Unlock()
	// Release and any last-cut cleanup run outside both projection locks.
	err := cache.releaseCut(cut)
	if prevCut != nil {
		err = joinCOWCleanupError(err, cache.releaseCut(prevCut))
	}
	lease.Close() // final containing-owner access follows alias scrubbing
	return err
}

// NativeSemanticState borrows the immutable state of this original snapshot.
func (s *Snapshot) NativeSemanticState() backenddb.NativeSemanticState {
	if err := s.beginRead(); err != nil {
		return nil
	}
	defer s.endRead()
	if s.cowCut == nil {
		return nil
	}
	return s.cowCut.semanticRootSet
}

// cowNativeOwner is independently admitted before assignment, never reused with
// Batch storage. Accepted custody retains only sparse native plans/assets.
// Single-owner instances acquired from cowNativeOwnerPool MUST only be returned
// via releaseAfterComplete strictly after AcceptedCleanupCompletion.Complete()
// has closed o.lease. Owners handed off through generic rootpublication paths
// or parked on failure (o.failed != nil) are never recycled.
type cowNativeOwner struct {
	cache            *cowCache
	plan             *backenddb.NativePreparedPublication
	custody          backenddb.NativeSemanticCustody
	opening          *cowReadCut
	lease            memtable.COWExternalLease
	failed           error
	failedResult     backenddb.NativeFinalizedPublication
	sealTarget       rootpublication.PhysicalSealTarget
	sealReceipt      *backenddb.NativeSealReceipt
	barrierSpareSlot *rootpublication.AcceptedTicket
	commandWALReq    *cowNativeCommandWALRequest
	pooled           atomic.Bool
}

var cowNativeOwnerPool = sync.Pool{
	New: func() any {
		return &cowNativeOwner{}
	},
}

func acquireCOWNativeOwner(
	cache *cowCache,
	plan *backenddb.NativePreparedPublication,
	custody backenddb.NativeSemanticCustody,
	opening *cowReadCut,
	lease memtable.COWExternalLease,
) *cowNativeOwner {
	o := cowNativeOwnerPool.Get().(*cowNativeOwner)
	o.cache = cache
	o.plan = plan
	o.custody = custody
	o.opening = opening
	o.lease = lease
	o.failed = nil
	o.failedResult = backenddb.NativeFinalizedPublication{}
	o.sealTarget = nil
	o.sealReceipt = nil
	o.barrierSpareSlot = nil
	o.commandWALReq = nil
	o.pooled.Store(true)
	return o
}

// releaseAfterComplete scrubs every field of o and returns it to
// cowNativeOwnerPool at most once. Callers MUST invoke this strictly after
// AcceptedCleanupCompletion.Complete() has closed o.lease and when o is no
// longer referenced by any caller, cut, or rootpublication queue slot.
func (o *cowNativeOwner) releaseAfterComplete() {
	if o == nil || o.failed != nil || o.opening != nil || o.plan != nil {
		return
	}
	if !o.pooled.CompareAndSwap(true, false) {
		return
	}
	o.cache = nil
	o.plan = nil
	o.custody = nil
	o.opening = nil
	o.lease = memtable.COWExternalLease{}
	o.failed = nil
	o.failedResult = backenddb.NativeFinalizedPublication{}
	o.sealTarget = nil
	o.sealReceipt = nil
	o.barrierSpareSlot = nil
	o.commandWALReq = nil
	cowNativeOwnerPool.Put(o)
}

// The generic callback cannot carry containing-owner refunds safely. The
// original queue and cancellation paths consume the by-value completion seam.
func (o *cowNativeOwner) ReleaseAccepted() error { return rootpublication.ErrPublisherProtocol }
func (o *cowNativeOwner) ReleaseAcceptedCompletion() (rootpublication.AcceptedCleanupCompletion, error) {
	cache, record, completion, err := o.detachAcceptedCleanup()
	if record != nil {
		cache.semanticMu.Lock()
		cache.enqueueSemanticLocked(record)
		cache.semanticMu.Unlock()
		cache.wakeSemanticCleanup()
	}
	return completion, err
}

// returnAcceptedAfterUnlock bridges the write-admission fence to the original
// cleanup latch. Close can pass its writer fence as soon as unlock runs, but
// cannot mark cleanup complete or leave only retained-reader work before the
// returned accepted record has reached the worker FIFO.
func (o *cowNativeOwner) returnAcceptedAfterUnlock(unlock func()) (rootpublication.AcceptedCleanupCompletion, error) {
	cache := o.cache
	cache.semanticMu.Lock()
	unlock()
	_, record, completion, err := o.detachAcceptedCleanup()
	if record != nil {
		cache.enqueueSemanticLocked(record)
	}
	cache.semanticMu.Unlock()
	if record != nil {
		cache.wakeSemanticCleanup()
	}
	return completion, err
}

func (o *cowNativeOwner) detachAcceptedCleanup() (*cowCache, *rootpublication.SemanticCleanup, rootpublication.AcceptedCleanupCompletion, error) {
	if o.failed != nil {
		return nil, nil, rootpublication.AcceptedCleanupCompletion{}, o.failed
	}
	// All paths detach the opening cut BEFORE ownership reaches the queue or this
	// destructor. Neither success nor cancellation may use o after this refund.
	if o.opening != nil || o.plan != nil {
		panic("native custody transferred before private aliases detached")
	}
	cache, custody, seal := o.cache, o.custody, o.sealReceipt
	o.cache, o.custody, o.sealReceipt, o.sealTarget, o.barrierSpareSlot, o.commandWALReq = nil, nil, nil, nil, nil, nil
	var record *rootpublication.SemanticCleanup
	if custody != nil {
		record = custody.ReleaseNativeCustody()
	}
	var sealRefund backenddb.NativeAllocationReceipt
	if seal != nil {
		sealRefund = seal.ReleaseNativeSeal()
		seal = nil
	}
	return cache, record, rootpublication.AcceptedCleanupCompletion{Refund: &o.lease, RequestRefund: sealRefund}, nil
}

// SetNativeSemanticPublication attaches a preadmitted native composite to the
// ordinary batch authority. On error the caller retains State and Custody. On
// success the batch consumes State/Custody on installation or cancellation;
// Basis stays borrowed from the caller's retained capture until Write returns.
func (b *Batch) SetNativeSemanticPublication(owner *transactionowner.Owner, native *backenddb.NativePreparedPublication) error {
	if b == nil || b.db == nil || b.db.cow == nil || b.cowState == nil || b.closed || b.cowState.err != nil || b.cowState.native != nil || native == nil || (native.State == nil && native.Finalizer == nil && native.Reprepare == nil) || (native.Finalizer != nil && native.Custody == nil) || owner == nil || b.db.cow.txnOwner != owner {
		return ErrCOWUnsupported
	}
	if native.Reprepare != nil && native.State != nil {
		return ErrCOWUnsupported
	}
	if native.Finalizer != nil {
		if _, ok := native.Custody.(backenddb.NativeAssignedFailureCustody); !ok || native.Resources == nil {
			return ErrCOWUnsupported
		}
	}
	if err := b.AuthorizeCOWAppend(owner); err != nil {
		return err
	}
	c := b.db.cow
	lease, err := c.acquireExternalValue(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeOwner{}))))
	if err != nil {
		return err
	}
	opening := c.retainCut()
	if opening == nil {
		lease.Close()
		return backenddb.ErrClosed
	}
	// Raw effects retain ordinary owned/canonical pointer/revision preparation.
	if err = b.cowSetOps(native.Entries); err != nil {
		_ = c.releaseCut(opening)
		lease.Close()
		return err
	}
	b.cowState.native = acquireCOWNativeOwner(c, native, native.Custody, opening, lease)
	native.Custody = nil
	native.ReturnCustodyOnInstall = false // Only the canonical write path can enable this after attachment.
	return nil
}

func (b *Batch) releaseNativePublication() error {
	owner := b.cowState.native
	if owner == nil {
		return nil
	}
	b.cowState.native = nil
	cache, opening, native := owner.cache, owner.opening, owner.plan
	owner.opening, owner.plan, owner.commandWALReq = nil, nil, nil
	if native != nil {
		native.BeforeLogicalInstall = nil
		native.AfterLogicalInstall = nil
		native.LogicalInstallFenceKey = 0
		native.AcquireLogicalInstallFence = nil
		native.BumpLogicalInstallSeq = nil
		native.ReleaseLogicalInstallFence = nil
		native.BeforeDurableWait = nil
	}
	if native != nil && native.State != nil {
		record := native.State.Release()
		native.State = nil
		cache.semanticMu.Lock()
		cache.enqueueSemanticLocked(record)
		cache.semanticMu.Unlock()
		cache.wakeSemanticCleanup()
	}
	// Opening survives until BOTH private state and sparse custody have queued.
	// ReleaseAccepted refunds owner; no caller reads its fields afterward.
	custody := owner.custody
	owner.custody = nil
	if custody != nil {
		record := custody.ReleaseNativeCustody()
		cache.semanticMu.Lock()
		cache.enqueueSemanticLocked(record)
		cache.semanticMu.Unlock()
		cache.wakeSemanticCleanup()
	}
	closeErr := cache.releaseCut(opening)
	completion, err := owner.ReleaseAcceptedCompletion()
	if err != nil {
		panic(err)
	}
	completion.Complete()
	owner.releaseAfterComplete()
	owner = nil
	return closeErr
}

// releaseInstalledStandaloneOpening detaches and releases the standalone
// transaction's opening snapshot cut (and any lingering native publication
// owner) strictly after logical cut installation has succeeded and MVCC
// BeforeDurableWait callbacks have returned, so physical WAL fdatasync waits
// and exact-seal waits do not pin superseded semanticRootSet cuts.
// Callers MUST invoke this only when b.COWReceipt().LogicalInstalled is true.
func (b *Batch) releaseInstalledStandaloneOpening() error {
	if b == nil || b.cowState == nil {
		return nil
	}
	var err error
	if b.cowState.native != nil {
		err = b.releaseNativePublication()
	}
	if txn := b.cowState.txn; txn != nil && txn.snap != nil && (txn.cow == nil || txn.cow.iterators == nil) {
		snap := txn.snap
		txn.snap = nil
		err = joinCOWCleanupError(err, snap.Close())
	}
	return err
}

// parkAssignedNative transfers the SAME original adapter to its prebound FIFO
// entry. Original raw rollback drains after gates end while opening still holds
// the physical basis. Only actual failed rollback retains that original owner;
// normal assigned failure parks sparse native custody without raw neighbors.
func (b *Batch) parkAssignedNative(p *cowBatchPreparation, err error) (*cowNativeOwner, *cowReadCut) {
	owner := b.cowState.native
	if owner == nil {
		return nil, nil
	}
	b.cowState.native = nil
	owner.failed = err
	owner.pooled.Store(false)
	result := owner.failedResult
	owner.failedResult = backenddb.NativeFinalizedPublication{}
	if ledger, ok := owner.custody.(backenddb.NativeAssignedFailureCustody); ok {
		ledger.RetainAssignedNativeFailure(result, err)
	}
	// An owned State returned before a later carrier failure is distinct from
	// private Next. Sparse original ledger already owns its partial resources.
	if result.State != nil {
		record := result.State.Release()
		result.State = nil
		b.db.cow.semanticMu.Lock()
		b.db.cow.enqueueSemanticLocked(record)
		b.db.cow.semanticMu.Unlock()
		b.db.cow.wakeSemanticCleanup()
	}
	opening := owner.opening
	owner.opening, owner.plan, owner.commandWALReq = nil, nil, nil
	if p != nil {
		if p.mutation.Valid() {
			p.mutation.Cancel()
			p.mutation = txnMutationOwner{}
			b.db.cow.updateTxnStats()
		}
		if p.cut != nil {
			p.cut.native = nil
			p.cut.cancel()
		}
	}
	b.cowState.prepared = nil
	b.cowState.accepted = rootpublication.AcceptedTicket{}
	return owner, opening
}

func (b *Batch) drainAssignedNative(owner *cowNativeOwner, opening *cowReadCut, p *cowBatchPreparation, err error) error {
	if p != nil {
		if cleanupErr := p.drainCancelled(); cleanupErr != nil {
			// A failed basis retains itself through its original registry custody;
			// cancelled raw wrappers and unrelated neighbors have completed.
			err = joinCOWCleanupError(err, cleanupErr)
		}
	}
	if opening != nil {
		err = joinCOWCleanupError(err, b.db.cow.releaseCut(opening))
	}
	return err
}

// CaptureNativeCut implements the one backend-bound complete-cut capability.
func (db *DB) CaptureNativeCut() (backenddb.NativeSemanticCapture, error) {
	if db == nil || db.cow == nil {
		return nil, ErrCOWUnsupported
	}
	return db.CaptureNativeSemanticState(db.cow.txnOwner)
}

// CapturePooledNativeCut is the opt-in pooled counterpart to CaptureNativeCut.
// Callers MUST release the returned capture via Release() (or
// backenddb.ReleaseNativeSemanticCapture) once and MUST NOT retain or access it
// after Release returns. Calling Close() alone safely closes the cut without
// returning the struct to the pool.
func (db *DB) CapturePooledNativeCut() (backenddb.NativeSemanticCapture, error) {
	if db == nil || db.cow == nil {
		return nil, ErrCOWUnsupported
	}
	return db.CapturePooledNativeSemanticState(db.cow.txnOwner)
}

// BorrowNativeSemanticCut pins the current live cut with a lock-free atomic
// refcount and returns it directly without allocating a NativeSemanticCapture
// wrapper or acquiring a COWBudget external lease. Returns ErrNativeSemanticUnsupported
// when the cut has no installed semantic state yet so the caller falls back to
// CaptureNativeCut / cold catalog projection.
func (db *DB) BorrowNativeSemanticCut() (backenddb.NativeSemanticBorrowedCut, error) {
	if db == nil || db.cow == nil {
		return nil, ErrCOWUnsupported
	}
	if !db.cow.budget.HasFastHeadroom(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(NativeSemanticCapture{})))) {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return nil, backenddb.ErrClosed
	}
	if cut.semanticRootSet == nil {
		_ = db.cow.releaseCut(cut)
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	return cut, nil
}

func (c *cowReadCut) State() backenddb.NativeSemanticState { return c.semanticRootSet }

func (c *cowReadCut) NativeAllocator() backenddb.NativeSemanticAllocator {
	if c == nil || c.cache == nil {
		return nil
	}
	return c.cache.budget
}

func (c *cowReadCut) WaveWorkerReclaimGen() uint64 {
	if c == nil || c.cache == nil {
		return 0
	}
	return c.cache.reclaimGen()
}

func (c *cowReadCut) ReleaseIdleWaveWorkersSince(gen uint64) bool {
	if c == nil || c.cache == nil {
		return false
	}
	return c.cache.releaseIdleWaveWorkersSince(gen)
}

func (c *cowReadCut) Release() error {
	if c == nil || c.cache == nil {
		return nil
	}
	return c.cache.releaseCut(c)
}

func (c *cowReadCut) dictionaryProvider() cowDictionaryReadProvider {
	if c == nil || c.cache == nil || c.cache.ownerDB == nil {
		return nil
	}
	provider, _ := c.cache.ownerDB.loadDictStore().(cowDictionaryReadProvider)
	return provider
}

// WithNativeSemanticStateReadOnly synchronously borrows the current retained
// cut's immutable native semantic state without allocating a capture handle or
// external lease. Callers must not retain references derived from state after
// fn returns.
func (db *DB) WithNativeSemanticStateReadOnly(fn func(backenddb.NativeSemanticState) bool) bool {
	if db == nil || db.cow == nil || fn == nil {
		return false
	}
	cut := db.cow.retainCut()
	if cut == nil {
		return false
	}
	ok := false
	if cut.semanticRootSet != nil {
		ok = fn(cut.semanticRootSet)
	}
	_ = db.cow.releaseCut(cut)
	return ok
}

// WriteNativePublication uses the ordinary original batch/P -> raw order. The
// typed finalizer runs privately after the sole canonical frame is assigned;
// logical install follows only a complete successful native+raw preparation.
func (db *DB) WriteNativePublication(native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (result backenddb.NativePublicationResult, err error) {
	if db == nil {
		return result, backenddb.ErrClosed
	}
	if db.cow == nil || native == nil {
		return result, ErrCOWUnsupported
	}
	b := db.NewBatchWithSize(len(native.Entries))
	defer func() { err = joinCOWCleanupError(err, b.Close()) }()
	return db.writeNativePublication(b, native, intent, sync)
}

// writeNativePublication also accepts the original batch of a P1 transaction.
func (db *DB) writeNativePublication(b *Batch, native *backenddb.NativePreparedPublication, intent *backenddb.CommandWALIntent, sync bool) (result backenddb.NativePublicationResult, err error) {
	if db == nil {
		return result, backenddb.ErrClosed
	}
	backend, ok := db.backend.(*backenddb.DB)
	if !ok || db.cow == nil || native == nil || (intent != nil && intent.AssignedLSN() != 0) {
		return result, ErrCOWUnsupported
	}
	owner := db.cow.txnOwner
	defer func() {
		native.ObserveAssigned = nil
		native.BeforeDurableWait = nil
	}()
	if intent == nil {
		if db.externalCommandWAL || native.Finalizer != nil {
			return result, ErrCOWUnsupported
		}
		if err = backend.PreflightPrivateCOWCommand(owner); err != nil {
			return result, err
		}
		var sealed *backenddb.NativeSealReceipt
		defer func() {
			if sealed != nil {
				if !result.Consumed {
					if refund := sealed.ReleaseNativeSeal(); refund != nil {
						panic("untransferred native seal had one edge")
					}
				}
				refund := sealed.ReleaseNativeSeal()
				sealed = nil
				if refund != nil {
					refund.Close()
				}
			}
		}()
		if sync {
			lease, admissionErr := db.cow.admitNativeBytes(backenddb.NativeSealReceiptAllocationBytes())
			if admissionErr != nil {
				return result, admissionErr
			}
			sealed = backenddb.NewNativeSealReceipt(lease)
		}
		returnCustodyOnInstall := native.ReturnCustodyOnInstall
		if err = b.SetNativeSemanticPublication(owner, native); err != nil {
			return result, err
		}
		result.Consumed = true
		if sealed != nil {
			b.cowState.native.sealTarget = sealed
			b.cowState.native.sealReceipt = sealed
			err = b.WriteSync()
		} else {
			native.ReturnCustodyOnInstall = returnCustodyOnInstall &&
				native.Reprepare != nil && native.Finalizer == nil && native.Resources == nil &&
				native.ObserveAssigned == nil && !native.RequireInlineCompositeRaw && len(b.entries) == 0
			err = b.Write()
		}
		if err == nil && native.BeforeDurableWait != nil {
			fn := native.BeforeDurableWait
			native.BeforeDurableWait = nil
			fn()
		}
		receipt := b.COWReceipt()
		result.LogicalInstalled, result.LogicalSequence = receipt.LogicalInstalled, receipt.LogicalSeq
		result.OnlyPointConflict = receipt.OnlyPointConflict
		var openingReleaseErr error
		if receipt.LogicalInstalled && sealed == nil {
			openingReleaseErr = b.releaseInstalledStandaloneOpening()
		}
		if err == nil && sealed != nil {
			result.Seal = sealed.Receipt()
			err = result.Seal.Wait(context.Background())
		}
		err = joinCOWCleanupError(err, openingReleaseErr)
		return result, err
	}
	if !db.externalCommandWAL {
		return result, ErrCOWUnsupported
	}
	if err = backend.ValidateNativeCommandIntent(owner, intent); err != nil {
		return result, err
	}
	if intent.RequestsExactSeal() && !intent.NativeSealedReceiptAdmitted() {
		return result, ErrCOWUnsupported
	}
	if native.RequestJournalCompletion && native.Finalizer == nil && native.Resources == nil && native.ObserveAssigned == nil && !native.RequireInlineCompositeRaw {
		var journalOwner backenddb.NativeJournalCompletionOwner
		result.Journal, journalOwner, err = backend.BeginNativeJournalCompletion(owner, intent)
		if err != nil {
			return result, err
		}
		if journalOwner != nil {
			defer journalOwner.EndNativeJournalCompletion()
			sync = true
		}
	}
	returnCustodyOnInstall := native.ReturnCustodyOnInstall
	if err = b.SetNativeSemanticPublication(owner, native); err != nil {
		return result, err
	}
	result.Consumed = true
	if intent.RequestsExactSeal() {
		sealed, takeErr := intent.TakeNativeSealReceipt()
		if takeErr != nil {
			return result, takeErr
		}
		b.cowState.native.sealReceipt = sealed
	}
	b.cowState.native.sealTarget = intent.NativeSealTarget()
	bridge, effectiveDurable, completionErr := backend.NativeCommandWALCompletionFor(owner, intent, sync)
	if completionErr != nil {
		return result, completionErr
	}
	native.ReturnCustodyOnInstall = returnCustodyOnInstall && bridge == nil && !effectiveDurable && intent.IsNewNativeBSONUpdate() &&
		native.Reprepare != nil && native.Finalizer == nil && native.Resources == nil && native.ObserveAssigned == nil &&
		!native.RequireInlineCompositeRaw && len(b.entries) == 0
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowNativeCommandWALRequest{}))) + 4*memtable.COWAllocationCharge(uint64(unsafe.Sizeof([2]uintptr{})))
	if bridge != nil {
		charge += memtable.COWAllocationCharge(bridge.NativeCommandWALCompletionBytes())
	}
	completionLease, completionErr := db.cow.acquireExternalValue(charge)
	if completionErr != nil {
		return result, completionErr
	}
	r := cowNativeCommandWALRequestPool.Get().(*cowNativeCommandWALRequest)
	r.batch = b
	r.backend = backend
	r.native = native
	r.intent = intent
	r.owner = owner
	r.bridge = bridge
	r.durable = effectiveDurable
	cancelUnconsumedSpare := func() {
		if b.cowState != nil && b.cowState.native != nil {
			b.cowState.native.barrierSpareSlot = nil
		}
		if r.barrierSpare.Valid() {
			spare := r.barrierSpare
			r.barrierSpare = rootpublication.AcceptedTicket{}
			if cancelErr := spare.CancelAccepted(); cancelErr != nil {
				db.reportError(cancelErr)
				err = joinCOWCleanupError(err, cancelErr)
			}
		}
	}
	defer func() {
		if b.cowState != nil && b.cowState.native != nil {
			b.cowState.native.commandWALReq = nil
		}
		cancelUnconsumedSpare()
		if r.completion != nil {
			r.completion.ReleaseNativeCommandWAL()
		}
		regFn, appFn, waveAppFn, waveRecFn := r.registerFn, r.appendFn, r.waveAppendFn, r.waveRecordAssignedFn
		*r = cowNativeCommandWALRequest{registerFn: regFn, appendFn: appFn, waveAppendFn: waveAppFn, waveRecordAssignedFn: waveRecFn}
		cowNativeCommandWALRequestPool.Put(r)
		r = nil
		completionLease.Close()
	}()
	if bridge != nil {
		r.completion, err = bridge.PrepareNativeCommandWAL(intent.PayloadBytes(), effectiveDurable)
		if err != nil {
			return result, err
		}
		if effectiveDurable {
			if _, ok := r.completion.(backenddb.NativeCommandWALSpareCompletion); ok {
				b.cowState.native.barrierSpareSlot = &r.barrierSpare
			}
		}
	}
	b.cowState.native.commandWALReq = r
	intent.PrecomputePayloadCRC()
	err = b.WriteAfterCommandWALAppendWithPreparedRevision(effectiveDurable, r.registerFn)
	if b.cowState != nil && b.cowState.native != nil {
		b.cowState.native.commandWALReq = nil
	}
	cancelUnconsumedSpare()
	if err == nil && native.BeforeDurableWait != nil {
		if tk, ok := r.completion.(backenddb.NativeCommandWALTicketProvider); ok {
			native.BeforeDurableWaitTicket = tk.NativeCommandWALTicket()
		}
		fn := native.BeforeDurableWait
		native.BeforeDurableWait = nil
		fn()
	}
	// Exact-seal commits join the semantic cleanup frontier via
	// checkpointCOWPressure below; releasing opening beforehand would enqueue
	// tx.snap's destructor into that same frontier and self-deadlock if its
	// NotifyError waits for the exact-seal commit to return. Non-exact-seal
	// commits (normal durable OLTP) release opening before fdatasync wait.
	exactSeal := intent.RequestsExactSeal()
	var openingReleaseErr error
	if !exactSeal && b.COWReceipt().LogicalInstalled {
		openingReleaseErr = b.releaseInstalledStandaloneOpening()
	}
	if r.completion != nil {
		r.result, err = r.completion.CompleteNativeCommandWAL(err)
		r.completion = nil
	}
	b.CompleteCOWAcknowledgement(owner, effectiveDurable, err)
	receipt := b.COWReceipt()
	result.AssignedLSN, result.LogicalSequence = receipt.AssignedLSN, receipt.LogicalSeq
	result.Assigned, result.Uncertain, result.LogicalInstalled = receipt.Assigned, receipt.Uncertain, receipt.LogicalInstalled
	result.WALCompleted, result.WALStable = receipt.WALCompleted, receipt.WALStable
	result.OnlyPointConflict = receipt.OnlyPointConflict
	result.Journal = backend.CompleteNativeJournalCompletion(result.Journal, result, r.result)
	if err == nil {
		backend.ObserveNativeInstalledForTest(intent, result)
	}
	if err == nil && exactSeal {
		err = db.checkpointCOWPressure(context.Background(), nil) // all producer/raw/teardown progress gates have ended
		if err == nil {
			openingReleaseErr = b.releaseInstalledStandaloneOpening()
			result.Seal = intent.ExactSealedReceipt()
			err = result.Seal.Wait(context.Background())
		}
	}
	err = joinCOWCleanupError(err, openingReleaseErr)
	return result, err
}

// All escaping callback carriers and the public registration are admitted from
// the original native budget before assignment, and scrubbed only after ACK.
type cowNativeCommandWALRequest struct {
	batch                *Batch
	backend              *backenddb.DB
	native               *backenddb.NativePreparedPublication
	intent               *backenddb.CommandWALIntent
	owner                *transactionowner.Owner
	bridge               backenddb.NativeCommandWALCompletionBridge
	completion           backenddb.NativeCommandWALCompletion
	result               backenddb.NativeCommandWALCompletionResult
	barrierSpare         rootpublication.AcceptedTicket
	durable              bool
	registerFn           func() error
	appendFn             func(bool) (uint64, error)
	waveAppendFn         func(bool) (uint64, error)
	waveRecordAssignedFn func(backenddb.CommandWALLSNRange, error) error
}

var cowNativeCommandWALRequestPool = sync.Pool{
	New: func() any {
		r := new(cowNativeCommandWALRequest)
		r.registerFn = r.register
		r.appendFn = r.append
		r.waveAppendFn = r.appendWave
		r.waveRecordAssignedFn = r.recordWaveAssigned
		return r
	},
}

func noopCOWPrepare() error {
	return nil
}

func (r *cowNativeCommandWALRequest) register() error {
	if r.batch != nil && r.batch.cowState != nil && r.batch.cowState.native != nil {
		r.batch.cowState.native.barrierSpareSlot = nil
	}
	spare := r.barrierSpare
	r.barrierSpare = rootpublication.AcceptedTicket{}
	if r.bridge == nil {
		if spare.Valid() {
			if cancelErr := spare.CancelAccepted(); cancelErr != nil {
				return cancelErr
			}
		}
		_, err := r.append(r.durable)
		return err
	}
	// Pre-prepare native-only COW publication while c.writerMu is held, before
	// acquiring the public/raw command-WAL publication gates so the group-commit
	// leader can capture and launch fdatasync without stalling behind
	// COWWriter.Prepare / txnhistory validation.
	if r.batch != nil && len(r.batch.entries) == 0 && !durabilitycut.Enabled() {
		if err := r.batch.PrepareExternalCommandWALPublication(); err != nil {
			if spare.Valid() {
				if cancelErr := spare.CancelAccepted(); cancelErr != nil {
					return joinCOWCleanupError(err, cancelErr)
				}
			}
			return err
		}
	}
	if spare.Valid() {
		if spareReg, ok := r.completion.(backenddb.NativeCommandWALSpareCompletion); ok {
			return spareReg.RegisterNativeCommandWALWithSpare(r.appendFn, spare)
		}
		if cancelErr := spare.CancelAccepted(); cancelErr != nil {
			return cancelErr
		}
	}
	return r.completion.RegisterNativeCommandWAL(r.appendFn)
}
func emptyCOWBatchReplay(func(batch.Entry) error) error {
	return nil
}

func (r *cowNativeCommandWALRequest) append(sync bool) (uint64, error) {
	b, backend, native, intent, owner := r.batch, r.backend, r.native, r.intent, r.owner

	if err := b.AcquireCOWAppendGuard(owner); err != nil {
		return intent.AssignedLSN(), err
	}
	guard := b.COWAppendGuard()
	var replay func(func(batch.Entry) error) error
	prepare := b.PrepareExternalCommandWALPublication
	if len(b.entries) == 0 {
		replay = emptyCOWBatchReplay
		if b.cowState != nil && b.cowState.prepared != nil {
			prepare = noopCOWPrepare
		}
	} else {
		replay = b.Replay
	}
	if err := backend.FinalizeNativeRawUnderGuard(guard, intent, prepare, b.finalizeCOWPublication, replay, len(b.entries)); err != nil {
		return intent.AssignedLSN(), err
	}
	if err := b.cowState.accepted.BindPreassignedCustody(b.cowState.native); err != nil {
		return intent.AssignedLSN(), err
	}
	var assigned backenddb.CommandWALLSNRange
	var appendErr error
	if r.bridge != nil {
		// The coordinator chooses the captured frame class; physical durability
		// completes only after this same cut is installed and its gates release.
		assigned, appendErr = guard.AppendNativeDurablePrefixParticipant(intent, sync)
	} else {
		assigned, appendErr = guard.AppendWithAssignedRange(intent, sync)
	}
	lsn := assigned.Last
	receiptErr := b.recordCOWAppendRange(owner, assigned, appendErr, r.bridge == nil && sync)
	if appendErr != nil {
		return lsn, appendErr
	}
	if receiptErr != nil {
		return lsn, receiptErr
	}
	if lsn == 0 {
		return 0, backenddb.ErrCommandWALRejected
	}
	if observe := native.ObserveAssigned; observe != nil {
		native.ObserveAssigned = nil
		if err := observe(lsn); err != nil {
			return lsn, err // SAME original assigned ticket retains/poisons custody.
		}
	}
	if native.Finalizer != nil {
		finalized, err := backend.FinalizeNativeUnderGuard(guard, intent, native)
		if err != nil {
			b.cowState.native.failedResult = finalized
			return intent.AssignedLSN(), err
		}
		cut := b.cowState.prepared.cut
		if cut.next.semanticRootSet != nil {
			// Its original complete-version edge ends only after the admitted sparse
			// plan owns all replacement resources. Opening still retains the old cut.
			record := cut.next.semanticRootSet.Release()
			b.db.cow.semanticMu.Lock()
			b.db.cow.enqueueSemanticLocked(record)
			b.db.cow.semanticMu.Unlock()
			b.db.cow.wakeSemanticCleanup()
		}
		cut.next.semanticRootSet = finalized.State
		native.Projections = finalized.Projections
	}
	return lsn, nil
}

// appendWave appends one primary-only native wave member's canonical CommandWAL
// frame under the wave's shared staging guard (acquired once on member 0 and
// reused by members 1..m-1) and binds preassigned custody on its accepted
// ticket without fsyncing inside writerMu.
func (r *cowNativeCommandWALRequest) appendWave(capturedDurable bool) (uint64, error) {
	b, intent, owner := r.batch, r.intent, r.owner
	g := b.db.cowCombiner.activeGroup
	if g == nil {
		return intent.AssignedLSN(), ErrCOWUnsupported
	}
	idx := g.waveMemberIdx
	g.waveMemberIdx++
	if idx == 0 {
		g.member0Attempted = true
	}
	g.cur = b
	defer func() { g.cur = nil }()
	if hook := b.db.cowCombiner.onNativeWaveMidAppendForTest; hook != nil {
		if err := hook(idx); err != nil {
			return intent.AssignedLSN(), err
		}
	}
	if err := b.AcquireCOWAppendGuard(owner); err != nil {
		return intent.AssignedLSN(), err
	}
	guard := b.COWAppendGuard()
	assigned, appendErr := guard.AppendNativeWaveParticipant(intent, r.bridge != nil, capturedDurable)
	lsn := assigned.Last
	receiptErr := b.recordCOWAppendRange(owner, assigned, appendErr, false)
	if appendErr != nil {
		return lsn, appendErr
	}
	if receiptErr != nil {
		return lsn, receiptErr
	}
	if lsn == 0 {
		return 0, backenddb.ErrCommandWALRejected
	}
	return lsn, nil
}

func (r *cowNativeCommandWALRequest) recordWaveAssigned(assigned backenddb.CommandWALLSNRange, appendErr error) error {
	return r.batch.recordCOWAppendRange(r.owner, assigned, appendErr, false)
}
