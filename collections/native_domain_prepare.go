package collections

import (
	"errors"
	"strings"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/cowbtree"
	"treedb.dev/internal/memtable"
)

// nativeDomainAllocator is the existing COW budget capability. It carries no
// opening cut, snapshot, engine version or collection-manager backpointer.
// The backend bridge exposes this same capability to actual native producers.
type nativeDomainAllocator interface {
	AdmitNativeBytes(uint64) (*memtable.COWExternalLease, error)
	NewNativeCOWWriter(sourceOwnerBytes uint64) (*memtable.COWWriter, error)
}

// prepareNativeDomainUpdate privately prepares an owned root-local successor.
// Input rows are borrowed only during existing COWWriter.Prepare: new payloads
// are copied once and untouched pending rows/nodes remain shared. Internal
// source Publish establishes the original root ownership, not logical database
// visibility; only the complete engine installation may expose the result.
func prepareNativeDomainUpdate(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator) (*nativeDomainState, error) {
	return prepareNativeDomainUpdateObserved(base, name, baseRoot, interpretation, policy, entries, allocator, false)
}

func prepareNativeDomainUpdateObserved(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, reportProjection bool) (*nativeDomainState, error) {
	return prepareNativeDomainUpdateObservedWithAdmit(base, name, baseRoot, interpretation, policy, entries, allocator, nil, reportProjection, false, nil)
}

func validateNativeDomainPrepareArgs(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, allocator nativeDomainAllocator) error {
	if allocator == nil || name == "" || interpretation == 0 {
		return backenddb.ErrNativeSemanticUnsupported
	}
	if base != nil {
		if name != base.name || interpretation != base.interpretation || baseRoot != base.baseRoot || policy != base.storagePolicy {
			return backenddb.ErrNativeSemanticUnsupported
		}
	}
	return nil
}

func prepareNativeDomainRoot(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk) (*memtable.COWRoot, error) {
	return prepareNativeDomainRootParallel(base, name, baseRoot, interpretation, policy, entries, allocator, reportProjection, knownBrandNewKeys, prebuiltBulk, nil)
}

func prepareNativeDomainRootParallel(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk, runParallel func(tasks, work int, fn func(int))) (*memtable.COWRoot, error) {
	if err := validateNativeDomainPrepareArgs(base, name, baseRoot, interpretation, policy, allocator); err != nil {
		return nil, err
	}
	prepareOpts := memtable.COWPrepareOptions{
		KnownBrandNewKeys: knownBrandNewKeys,
		PrebuiltBulk:      prebuiltBulk,
		RunParallel:       runParallel,
	}
	reclaimer, hasReclaimer := allocator.(nativeWaveWorkerReclaimer)
	if base != nil && base.pending != nil {
		var gen uint64
		if hasReclaimer {
			gen = reclaimer.WaveWorkerReclaimGen()
		}
		root, err := base.pending.PrepareAndPublish(entries, prepareOpts, reportProjection)
		if errors.Is(err, memtable.ErrCOWCapacity) && hasReclaimer && reclaimer.ReleaseIdleWaveWorkersSince(gen) {
			root, err = base.pending.PrepareAndPublish(entries, prepareOpts, reportProjection)
		}
		return root, err
	}
	prepareCold := func() (*memtable.COWRoot, error) {
		writer, err := allocator.NewNativeCOWWriter(nativePendingSourceCharge())
		if err != nil {
			return nil, err
		}
		defer func() {
			if writer != nil {
				retirement := writer.Close()
				writer = nil
				retirement.Drain()
			}
		}()
		var prepared *memtable.COWPrepared
		if reportProjection {
			prepared, err = writer.PrepareNativeProjectedWithOptions(entries, prepareOpts)
		} else {
			prepared, err = writer.Prepare(entries, prepareOpts)
		}
		if err != nil {
			return nil, err
		}
		root := prepared.Publish()
		prepared = nil
		return root, nil
	}
	var gen uint64
	if hasReclaimer {
		gen = reclaimer.WaveWorkerReclaimGen()
	}
	root, err := prepareCold()
	if errors.Is(err, memtable.ErrCOWCapacity) && hasReclaimer && reclaimer.ReleaseIdleWaveWorkersSince(gen) {
		root, err = prepareCold()
	}
	return root, err
}

func newNativeDomainStateFromPreparedRoot(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, root *memtable.COWRoot, refund *cowbtree.OwnedMapRefund) *nativeDomainState {
	ownedName := "primary"
	if name != "primary" {
		ownedName = strings.Clone(name)
	}
	domain := &nativeDomainState{
		name:           ownedName,
		baseRoot:       baseRoot,
		catalogRoot:    baseRoot,
		interpretation: interpretation,
		storagePolicy:  policy,
		pending:        root,
		refund:         refund,
	}
	domain.refs.Store(1)
	if base != nil {
		domain.catalogRoot = base.catalogRoot
		domain.sourceGeneration = base.sourceGeneration
		if base.typed != nil {
			base.typed.retain()
			domain.typed = base.typed
		}
		if base.captured != nil {
			base.captured.retain()
			domain.captured = base.captured
		}
	}
	return domain
}

func admitNativeDomainStateRefund(name string, allocator nativeDomainAllocator, admit cowbtree.OwnedMapAdmit) (*cowbtree.OwnedMapRefund, error) {
	charge := nativeDomainStateCharge(name)
	if valAlloc, ok := allocator.(nativeExternalValueAllocator); ok {
		return admitNativeOwnedMapRefund(charge, valAlloc, nil)
	}
	if admit != nil {
		return admitNativeOwnedMapRefund(charge, nil, admit)
	}
	lease, err := allocator.AdmitNativeBytes(charge)
	if err != nil {
		return nil, err
	}
	refund := new(cowbtree.OwnedMapRefund)
	refund.Init(lease)
	return refund, nil
}

// stagedNativeWarmRoot holds a warm COWRootPrepared staged via PrepareInto
// together with the temporary external lease charging its heap slot until
// publish or cancel completes. Linking nodes via next avoids uncharged
// slice allocations when multiple warm domains are staged in one batch.
type stagedNativeWarmRoot struct {
	domain          *nativeDomainState
	prepared        memtable.COWRootPrepared
	stagingLeaseVal memtable.COWExternalLease
	stagingLeasePtr *memtable.COWExternalLease
	hasStagingVal   bool
	active          bool
	next            *stagedNativeWarmRoot
}

func (s *stagedNativeWarmRoot) closeLease() {
	if s.hasStagingVal {
		s.stagingLeaseVal.Close()
		s.hasStagingVal = false
	} else if s.stagingLeasePtr != nil {
		s.stagingLeasePtr.Close()
		s.stagingLeasePtr = nil
	}
}

func (s *stagedNativeWarmRoot) cancel() {
	if s == nil {
		return
	}
	if s.active {
		s.prepared.Cancel()
		s.active = false
	}
	s.domain = nil
	s.closeLease()
}

func (s *stagedNativeWarmRoot) publish() {
	if s == nil {
		return
	}
	if s.active {
		root := s.prepared.Publish()
		s.active = false
		if s.domain != nil {
			s.domain.pending = root
			s.domain = nil
		}
	}
	s.closeLease()
}

func cancelStagedNativeWarmRoots(head *stagedNativeWarmRoot) {
	for cur := head; cur != nil; {
		next := cur.next
		cur.next = nil
		cur.cancel()
		cur = next
	}
}

func publishStagedNativeWarmRoots(head *stagedNativeWarmRoot) {
	for cur := head; cur != nil; {
		next := cur.next
		cur.next = nil
		cur.publish()
		cur = next
	}
}

// stageNativeDomainUpdateObservedWithAdmit prepares a domain state update
// without publishing warm roots onto their live shared generation.
//   - Warm roots (base != nil && base.pending != nil): admit a temporary
//     external lease for stagedNativeWarmRoot, stage via PrepareInto FIRST
//     (moving the root out of ReservedBytes/MaxInFlightBytes into DeferredBytes
//     and refunding build-only scratch), THEN admit domain-state metadata.
//     Returns (domain_with_nil_pending, staged, nil); the caller must either
//     call staged.publish() once all fallible admissions succeed or
//     staged.cancel() on any failure.
//   - Cold roots (base == nil || base.pending == nil): prepare and publish into
//     a fresh private generation and close its writer FIRST (shedding temporary
//     preparation peak bytes), THEN admit domain metadata (releasing and
//     draining the private generation on metadata refusal). Returns
//     (domain_with_live_pending, nil, nil).
func stageNativeDomainUpdateObservedWithAdmit(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, admit cowbtree.OwnedMapAdmit, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk) (*nativeDomainState, *stagedNativeWarmRoot, error) {
	return stageNativeDomainUpdateObservedWithAdmitParallel(base, name, baseRoot, interpretation, policy, entries, allocator, admit, reportProjection, knownBrandNewKeys, prebuiltBulk, nil)
}

func stageNativeDomainUpdateObservedWithAdmitParallel(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, admit cowbtree.OwnedMapAdmit, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk, runParallel func(tasks, work int, fn func(int))) (*nativeDomainState, *stagedNativeWarmRoot, error) {
	if err := validateNativeDomainPrepareArgs(base, name, baseRoot, interpretation, policy, allocator); err != nil {
		return nil, nil, err
	}
	if base != nil && base.pending != nil {
		stagingCharge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(stagedNativeWarmRoot{})))
		var (
			leaseVal memtable.COWExternalLease
			leasePtr *memtable.COWExternalLease
			hasVal   bool
			err      error
		)
		if valAlloc, ok := allocator.(nativeExternalValueAllocator); ok {
			leaseVal, err = valAlloc.AcquireExternalValue(stagingCharge)
			if err != nil {
				return nil, nil, err
			}
			hasVal = true
		} else {
			leasePtr, err = allocator.AdmitNativeBytes(stagingCharge)
			if err != nil {
				return nil, nil, err
			}
		}
		staged := &stagedNativeWarmRoot{
			stagingLeaseVal: leaseVal,
			stagingLeasePtr: leasePtr,
			hasStagingVal:   hasVal,
		}
		stagedCommitted := false
		defer func() {
			if !stagedCommitted {
				staged.cancel()
			}
		}()
		prepareOpts := memtable.COWPrepareOptions{
			KnownBrandNewKeys: knownBrandNewKeys,
			PrebuiltBulk:      prebuiltBulk,
			RunParallel:       runParallel,
		}
		reclaimer, hasReclaimer := allocator.(nativeWaveWorkerReclaimer)
		var gen uint64
		if hasReclaimer {
			gen = reclaimer.WaveWorkerReclaimGen()
		}
		if err := base.pending.PrepareInto(&staged.prepared, entries, prepareOpts, reportProjection); err != nil {
			if errors.Is(err, memtable.ErrCOWCapacity) && hasReclaimer && reclaimer.ReleaseIdleWaveWorkersSince(gen) {
				err = base.pending.PrepareInto(&staged.prepared, entries, prepareOpts, reportProjection)
			}
			if err != nil {
				return nil, nil, err
			}
		}
		staged.active = true
		// Warm root is now staged in DeferredBytes (out of ReservedBytes /
		// MaxInFlightBytes), so admitting domain metadata does not compete
		// with the root's in-flight preparation peak.
		refund, err := admitNativeDomainStateRefund(name, allocator, admit)
		if err != nil {
			return nil, nil, err
		}
		domain := newNativeDomainStateFromPreparedRoot(base, name, baseRoot, interpretation, policy, nil, refund)
		staged.domain = domain
		stagedCommitted = true
		return domain, staged, nil
	}
	// Cold root: prepare and publish into a fresh private generation and close
	// its writer first so temporary preparation peak bytes are shed before
	// admitting domain metadata. Release+Drain on metadata refusal drops the
	// private generation refcount to 0 and refunds 100% of its bytes.
	root, err := prepareNativeDomainRootParallel(base, name, baseRoot, interpretation, policy, entries, allocator, reportProjection, knownBrandNewKeys, prebuiltBulk, runParallel)
	if err != nil {
		return nil, nil, err
	}
	refund, err := admitNativeDomainStateRefund(name, allocator, admit)
	if err != nil {
		retirement := root.Release()
		retirement.Drain()
		return nil, nil, err
	}
	return newNativeDomainStateFromPreparedRoot(base, name, baseRoot, interpretation, policy, root, refund), nil, nil
}

func prepareNativeDomainUpdateObservedWithAdmit(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, admit cowbtree.OwnedMapAdmit, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk) (*nativeDomainState, error) {
	domain, staged, err := stageNativeDomainUpdateObservedWithAdmit(base, name, baseRoot, interpretation, policy, entries, allocator, admit, reportProjection, knownBrandNewKeys, prebuiltBulk)
	if err != nil {
		return nil, err
	}
	staged.publish()
	return domain, nil
}
