package collections

import (
	"strings"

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
	if err := validateNativeDomainPrepareArgs(base, name, baseRoot, interpretation, policy, allocator); err != nil {
		return nil, err
	}
	prepareOpts := memtable.COWPrepareOptions{
		KnownBrandNewKeys: knownBrandNewKeys,
		PrebuiltBulk:      prebuiltBulk,
	}
	if base != nil && base.pending != nil {
		return base.pending.PrepareAndPublish(entries, prepareOpts, reportProjection)
	}
	writer, err := allocator.NewNativeCOWWriter(nativePendingSourceCharge())
	if err != nil {
		return nil, err
	}
	var prepared *memtable.COWPrepared
	if reportProjection {
		prepared, err = writer.PrepareNativeProjectedWithOptions(entries, prepareOpts)
	} else {
		prepared, err = writer.Prepare(entries, prepareOpts)
	}
	if err != nil {
		retirement := writer.Close()
		writer = nil
		retirement.Drain()
		return nil, err
	}
	root := prepared.Publish()
	prepared = nil
	retirement := writer.Close()
	writer = nil
	retirement.Drain()
	return root, nil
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

func prepareNativeDomainUpdateObservedWithAdmit(base *nativeDomainState, name string, baseRoot, interpretation uint64, policy backenddb.OrderedRootStoragePolicy, entries []memtable.COWMutation, allocator nativeDomainAllocator, admit cowbtree.OwnedMapAdmit, reportProjection, knownBrandNewKeys bool, prebuiltBulk *memtable.COWPrebuiltBulk) (*nativeDomainState, error) {
	if err := validateNativeDomainPrepareArgs(base, name, baseRoot, interpretation, policy, allocator); err != nil {
		return nil, err
	}
	if base != nil && base.pending != nil {
		// Warm root: admit domain-state metadata before publishing onto the
		// live shared generation so a domain admission refusal never leaves
		// unrefunded history on the live base generation.
		refund, err := admitNativeDomainStateRefund(name, allocator, admit)
		if err != nil {
			return nil, err
		}
		root, err := prepareNativeDomainRoot(base, name, baseRoot, interpretation, policy, entries, allocator, reportProjection, knownBrandNewKeys, prebuiltBulk)
		if err != nil {
			refund.Completion().Complete()
			return nil, err
		}
		return newNativeDomainStateFromPreparedRoot(base, name, baseRoot, interpretation, policy, root, refund), nil
	}
	// Cold root: prepare and publish into a fresh private generation and close
	// its writer first so temporary preparation peak bytes are shed before
	// admitting domain metadata. Release+Drain on metadata refusal drops the
	// private generation refcount to 0 and refunds 100% of its bytes.
	root, err := prepareNativeDomainRoot(base, name, baseRoot, interpretation, policy, entries, allocator, reportProjection, knownBrandNewKeys, prebuiltBulk)
	if err != nil {
		return nil, err
	}
	refund, err := admitNativeDomainStateRefund(name, allocator, admit)
	if err != nil {
		retirement := root.Release()
		retirement.Drain()
		return nil, err
	}
	return newNativeDomainStateFromPreparedRoot(base, name, baseRoot, interpretation, policy, root, refund), nil
}
