package collections

import (
	"sync/atomic"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/cowbtree"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/rootpublication"
)

// nativeEngineVersion owns the complete logical catalog. Header retention and
// last-reference release remain constant work regardless of catalog size.
// pending contains only collections with physical work, distinct from the full
// names/incarnation directories. Structural sharing owns actual node edges.
type nativeEngineVersion struct {
	refs        atomic.Int64
	names       *cowbtree.OwnedMap[string, *nativeCollectionState]
	collections *cowbtree.OwnedMap[uint64, *nativeCollectionState]
	pending     *cowbtree.OwnedMap[uint64, *nativeCollectionState]
	// catalog contains actual pending system-tree mutations, independently of
	// touched physical collection domains. Its native generation consumes the
	// same active+captured Sources bound before the first catalog mutation.
	catalog            *nativeDomainState
	inventory          *nativeResourceInventory
	nextIncarnation    uint64
	allocator          backenddb.NativeSemanticAllocator
	maintenance        backenddb.NativeSemanticAllocator
	preparation        *nativeEnginePreparation
	build              *nativeEngineBuild
	cleanup            rootpublication.SemanticCleanup
	refund             *nativeEngineRefund
	deferredWarm       *nativeDeferredWarmRoots
	deferredSingleWarm *stagedNativeWarmRoot
	noPendingTyped     bool
}

type nativeDeferredWarmRoots struct {
	buf             *[nativeMultiPrimaryFastMax]memtable.COWRootPrepared
	count           int
	slots           int
	slotIdx         [nativeMultiPrimaryFastMax]int
	domains         [nativeMultiPrimaryFastMax]*nativeDomainState
	hasStagingVal   bool
	stagingLeaseVal memtable.COWExternalLease
	stagingLeasePtr *memtable.COWExternalLease
	hasSelfVal      bool
	selfLeaseVal    memtable.COWExternalLease
	selfLeasePtr    *memtable.COWExternalLease
}

func (e *nativeEngineVersion) CommitDeferredRoots() {
	if e == nil {
		return
	}
	if sw := e.deferredSingleWarm; sw != nil {
		e.deferredSingleWarm = nil
		sw.publish()
	}
	if e.deferredWarm == nil {
		return
	}
	dw := e.deferredWarm
	e.deferredWarm = nil
	for i := 0; i < dw.slots; i++ {
		if slot := dw.slotIdx[i]; slot >= 0 && dw.domains[i] != nil {
			dw.domains[i].pending = dw.buf[slot].Publish()
			dw.domains[i] = nil
		}
	}
	releaseNativeMultiPrimaryWarmStaging(dw.buf, dw.count)
	dw.buf = nil
	dw.count = 0
	if dw.hasStagingVal {
		l := dw.stagingLeaseVal
		dw.stagingLeaseVal = memtable.COWExternalLease{}
		dw.hasStagingVal = false
		l.Close()
	} else if dw.stagingLeasePtr != nil {
		l := dw.stagingLeasePtr
		dw.stagingLeasePtr = nil
		l.Close()
	}
	if dw.hasSelfVal {
		l := dw.selfLeaseVal
		dw.selfLeaseVal = memtable.COWExternalLease{}
		dw.hasSelfVal = false
		l.Close()
	} else if self := dw.selfLeasePtr; self != nil {
		dw.selfLeasePtr = nil
		self.Close()
	}
}

func (e *nativeEngineVersion) CancelDeferredRoots() {
	if e == nil {
		return
	}
	if sw := e.deferredSingleWarm; sw != nil {
		e.deferredSingleWarm = nil
		sw.cancel()
	}
	if e.deferredWarm == nil {
		return
	}
	dw := e.deferredWarm
	e.deferredWarm = nil
	for i := 0; i < dw.count; i++ {
		dw.buf[i].Cancel()
	}
	for i := 0; i < dw.slots; i++ {
		dw.domains[i] = nil
	}
	releaseNativeMultiPrimaryWarmStaging(dw.buf, dw.count)
	dw.buf = nil
	dw.count = 0
	if dw.hasStagingVal {
		l := dw.stagingLeaseVal
		dw.stagingLeaseVal = memtable.COWExternalLease{}
		dw.hasStagingVal = false
		l.Close()
	} else if dw.stagingLeasePtr != nil {
		l := dw.stagingLeasePtr
		dw.stagingLeasePtr = nil
		l.Close()
	}
	if dw.hasSelfVal {
		l := dw.selfLeaseVal
		dw.selfLeaseVal = memtable.COWExternalLease{}
		dw.hasSelfVal = false
		l.Close()
	} else if self := dw.selfLeasePtr; self != nil {
		dw.selfLeasePtr = nil
		self.Close()
	}
}

// This independently preborn original accounting receipt owns no engine,
// embedded cleanup record, collection, resource or destructor backpointer.
// When embedded inside a nativeMutationCustody, custodyPool is strictly a
// terminal recycling handle cleared before any completion runs and returned to
// nativeMutationCustodyPool only after all children, inventory, control, and
// lease closes finish (never on failed/parked cleanups).
type nativeEngineRefund struct {
	control      cowbtree.OwnedMapLease
	lease        cowbtree.OwnedMapLease
	leaseStorage memtable.COWExternalLease
	children     cowbtree.OwnedMapCompletion
	inventory    rootpublication.SemanticCleanupCompletion
	custodyPool  *nativeMutationCustody
}

func (r *nativeEngineRefund) Close() {
	lease, children, inventory, control := r.lease, r.children, r.inventory, r.control
	custodyPool := r.custodyPool
	var embeddedLease memtable.COWExternalLease
	hasEmbeddedLease := false
	if lease == &r.leaseStorage {
		embeddedLease = r.leaseStorage
		r.leaseStorage = memtable.COWExternalLease{}
		lease = nil
		hasEmbeddedLease = true
	}
	r.lease, r.children, r.inventory = nil, cowbtree.OwnedMapCompletion{}, rootpublication.SemanticCleanupCompletion{}
	r.control = nil
	r.custodyPool = nil
	r = nil
	children.Complete()
	inventory.Complete()
	if control != nil {
		control.Close()
	}
	if hasEmbeddedLease {
		embeddedLease.Close()
	} else if lease != nil {
		lease.Close()
	}
	if custodyPool != nil {
		*custodyPool = nativeMutationCustody{}
		nativeMutationCustodyPool.Put(custodyPool)
	}
}

// newNativeEngineVersion adopts directory references only on success. The
// allocator is the original budget capability, never a bound capture method.
func newNativeEngineVersion(names *cowbtree.OwnedMap[string, *nativeCollectionState], collections, pending *cowbtree.OwnedMap[uint64, *nativeCollectionState], nextIncarnation uint64, allocator, maintenance backenddb.NativeSemanticAllocator) (*nativeEngineVersion, error) {
	if names == nil || collections == nil || pending == nil || nextIncarnation == 0 || allocator == nil || maintenance == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeEngineVersion{}))) + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeEngineRefund{})))
	lease, err := allocator.AdmitNativeBytes(charge)
	if err != nil {
		return nil, err
	}
	refund := &nativeEngineRefund{lease: lease}
	e := &nativeEngineVersion{names: names, collections: collections, pending: pending, nextIncarnation: nextIncarnation, allocator: rawNativeSemanticAllocator(allocator), maintenance: rawNativeSemanticAllocator(maintenance), refund: refund}
	e.refs.Store(1)
	e.cleanup.Work = e
	return e, nil
}
func (e *nativeEngineVersion) Retain() {
	if e == nil || e.refs.Add(1) <= 1 {
		panic("collections: retain released native engine")
	}
}
func (e *nativeEngineVersion) Release() *rootpublication.SemanticCleanup {
	if e == nil {
		return nil
	}
	refs := e.refs.Add(-1)
	if refs < 0 {
		panic("collections: native engine released twice")
	}
	if refs != 0 {
		return nil
	}
	return &e.cleanup
}

// FinishSemanticCleanup is invoked once by the existing worker. It detaches
// successful fields and original independent receipts; failed originals remain
// on this same work. Final accounting follows the worker's record/Work detach.
func (e *nativeEngineVersion) FinishSemanticCleanup() (rootpublication.SemanticCleanupCompletion, error) {
	e.CancelDeferredRoots()
	if e.build != nil {
		child, err := e.build.finish()
		e.refund.children.Append(child)
		if err != nil {
			// This original ledger still borrows exact directory/source edges.
			// Park them together; no sibling cleanup may drop those aliases.
			done := e.refund.children
			e.refund.children = cowbtree.OwnedMapCompletion{}
			child = cowbtree.OwnedMapCompletion{}
			done.Complete()
			return rootpublication.SemanticCleanupCompletion{}, err
		}
		e.build = nil
	}
	var failure error
	child, err := (nativeDomainLifetime{}).Release(e.catalog)
	e.refund.children.Append(child)
	if err == nil {
		e.catalog = nil
	}
	failure = err
	child, err = finishNativeCollectionDirectory(&e.pending)
	e.refund.children.Append(child)
	if failure == nil {
		failure = err
	}
	child, err = finishNativeCollectionDirectory(&e.collections)
	e.refund.children.Append(child)
	if failure == nil {
		failure = err
	}
	child, err = finishNativeNameDirectory(&e.names)
	e.refund.children.Append(child)
	if failure == nil {
		failure = err
	}
	child, err = e.preparation.finish()
	e.refund.children.Append(child)
	if err == nil {
		e.preparation = nil
	}
	if failure == nil {
		failure = err
	}
	child = cowbtree.OwnedMapCompletion{}
	if failure != nil {
		// Independent successful children may finish even while the exact
		// failed graph and this containing allocation remain parked forever.
		done := e.refund.children
		e.refund.children = cowbtree.OwnedMapCompletion{}
		done.Complete()
		return rootpublication.SemanticCleanupCompletion{}, failure
	}
	if e.inventory != nil {
		work := e.inventory.release()
		if work != nil {
			done, err := work.Finish()
			if err != nil {
				children := e.refund.children
				e.refund.children = cowbtree.OwnedMapCompletion{}
				children.Complete()
				return rootpublication.SemanticCleanupCompletion{}, err
			}
			e.refund.inventory = done
		}
		e.inventory = nil
		work = nil
	}
	e.allocator, e.maintenance = nil, nil
	e.nextIncarnation = 0
	refund := e.refund
	e.refund = nil
	return rootpublication.SemanticCleanupCompletion{Refund: refund}, nil
}
func finishNativeCollectionDirectory(slot **cowbtree.OwnedMap[uint64, *nativeCollectionState]) (completion cowbtree.OwnedMapCompletion, err error) {
	m := *slot
	if m == nil {
		return completion, nil
	}
	if m.Release() {
		completion, err = m.Finish()
		if err != nil {
			return completion, err
		}
	}
	*slot = nil
	m = nil
	return completion, nil
}
func finishNativeNameDirectory(slot **cowbtree.OwnedMap[string, *nativeCollectionState]) (completion cowbtree.OwnedMapCompletion, err error) {
	m := *slot
	if m == nil {
		return completion, nil
	}
	if m.Release() {
		completion, err = m.Finish()
		if err != nil {
			return completion, err
		}
	}
	*slot = nil
	m = nil
	return completion, nil
}
