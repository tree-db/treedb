package collections

import (
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/tree"
)

// nativeCatalogScope owns one fresh complete cut for synchronous metadata use.
// Its collection/engine aliases must be consumed or copied before Close and are
// scrubbed before their capture/private owner retires. It grants no row-reader
// or mutation authority and cannot outlive or lend its schema to the operation.
type nativeCatalogScope struct {
	capture               backenddb.NativeSemanticCapture
	engine, privateEngine *nativeEngineVersion
	collection            *nativeCollectionState
	leaseVal              memtable.COWExternalLease
	lease                 *memtable.COWExternalLease
	failure               error
}

// captureNativeCatalog preserves the shared name, complete-cut and admission
// ordering for both constructors. Each admits its actual containing backing.
func (m *NativeJSONManager) captureNativeCatalog(name string, charge uint64) (backenddb.NativeSemanticCapture, *memtable.COWExternalLease, error) {
	if err := ValidateCollectionName(name); err != nil {
		return nil, nil, err
	}
	if m == nil || m.db == nil {
		return nil, nil, backenddb.ErrClosed
	}
	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return nil, nil, err
	}
	lease, err := capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return nil, nil, joinErrors(err, capture.Close())
	}
	return capture, lease, nil
}

// captureNativeCatalogValue preserves the exact ordering of captureNativeCatalog
// while acquiring an embedded value lease when the allocator supports
// nativeExternalValueAllocator (falling back to AdmitNativeBytes otherwise).
func (m *NativeJSONManager) captureNativeCatalogValue(name string, charge uint64) (backenddb.NativeSemanticCapture, memtable.COWExternalLease, *memtable.COWExternalLease, bool, error) {
	if err := ValidateCollectionName(name); err != nil {
		return nil, memtable.COWExternalLease{}, nil, false, err
	}
	if m == nil || m.db == nil {
		return nil, memtable.COWExternalLease{}, nil, false, backenddb.ErrClosed
	}
	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return nil, memtable.COWExternalLease{}, nil, false, err
	}
	alloc := capture.NativeAllocator()
	if valAlloc, ok := alloc.(nativeExternalValueAllocator); ok {
		leaseVal, err := valAlloc.AcquireExternalValue(charge)
		if err != nil {
			return nil, memtable.COWExternalLease{}, nil, false, joinErrors(err, capture.Close())
		}
		return capture, leaseVal, nil, true, nil
	}
	leasePtr, err := alloc.AdmitNativeBytes(charge)
	if err != nil {
		return nil, memtable.COWExternalLease{}, nil, false, joinErrors(err, capture.Close())
	}
	return capture, memtable.COWExternalLease{}, leasePtr, false, nil
}

func (m *NativeJSONManager) captureCatalog(name string) (result *nativeCatalogScope, resultErr error) {
	return m.captureCatalogWithLease(name, nil)
}

func (m *NativeJSONManager) captureCatalogWithLease(name string, privateLease *PrivateStagingLease) (result *nativeCatalogScope, resultErr error) {
	capture, leaseVal, leasePtr, useVal, err := m.captureNativeCatalogValue(name, memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeCatalogScope{}))))
	if err != nil {
		return nil, err
	}
	scope := &nativeCatalogScope{capture: capture}
	if useVal {
		scope.leaseVal = leaseVal
		scope.lease = &scope.leaseVal
	} else {
		scope.lease = leasePtr
	}
	defer func() {
		if resultErr != nil {
			resultErr = joinErrors(resultErr, scope.Close())
		}
	}()
	scope.engine, scope.collection, scope.privateEngine, err = resolveNativeCatalog(capture, name)
	if err != nil {
		return nil, err
	}
	if scope.collection.schema.meta.PrivateStaging || isPrivateStagingIncarnationOnDB(m.db, scope.collection.schema.meta.Name, scope.collection.incarnation) {
		if privateLease == nil || !privateLease.matchesDB(m.db, scope.collection.schema.meta.Name, scope.collection.incarnation) {
			return nil, tree.ErrKeyNotFound
		}
	}
	if domain, ok := scope.collection.domains.Get("primary"); ok {
		// Preserve the row constructor's refs/snapshot/root validation, including
		// the allowed zero base root, without retaining the large by-value reader.
		if _, err = newNativeDomainRead(domain, capture.Snapshot()); err != nil {
			return nil, err
		}
	}
	return scope, nil
}

func resolveNativeCatalog(capture backenddb.NativeSemanticCapture, name string) (engine *nativeEngineVersion, collection *nativeCollectionState, privateEngine *nativeEngineVersion, err error) {
	base, ok := capture.State().(*nativeEngineVersion)
	if capture.State() != nil && !ok {
		return nil, nil, privateEngine, backenddb.ErrNativeSemanticUnsupported
	}
	if base == nil {
		if projection, ok := capture.(interface {
			NativeCatalogProjection(func(backenddb.NativeSemanticCapture) (backenddb.NativeSemanticState, error)) (backenddb.NativeSemanticState, error)
		}); ok {
			state, projectionErr := projection.NativeCatalogProjection(nativeJSONCatalogProjection)
			base, ok = state.(*nativeEngineVersion)
			if projectionErr != nil {
				// Partial failed construction remains on the original read's
				// cleanup path, outside both projection locks; never shared.
				privateEngine = base
				return nil, nil, privateEngine, projectionErr
			}
			if !ok || base == nil {
				return nil, nil, privateEngine, backenddb.ErrNativeSemanticUnsupported
			}
		} else {
			// Other original capture implementations retain private import
			// ownership. No process/manager cache or alternate capture is used.
			privateEngine, err = importNativeJSONCatalog(capture)
			if err != nil {
				return nil, nil, privateEngine, err
			}
			base = privateEngine
		}
	}

	c, ok := base.names.Get(name)
	if !ok {
		return nil, nil, privateEngine, tree.ErrKeyNotFound
	}

	return base, c, privateEngine, nil
}

// Both callers scrub borrowed aliases before releasing the original owners.
func closeNativeCatalog(capture backenddb.NativeSemanticCapture, privateEngine *nativeEngineVersion) error {
	var err error
	if privateEngine != nil {
		err = finishPrivateNative(privateEngine.Release())
	}
	return joinErrors(err, capture.Close())
}

func (s *nativeCatalogScope) Close() error {
	if s == nil {
		return nil
	}
	if s.capture == nil {
		return s.failure
	}
	capture, privateEngine, lease := s.capture, s.privateEngine, s.lease
	s.capture, s.engine, s.privateEngine, s.collection, s.lease = nil, nil, nil, nil, nil
	s.failure = closeNativeCatalog(capture, privateEngine)
	lease.Close()
	if lease == &s.leaseVal {
		s.leaseVal = memtable.COWExternalLease{}
	}
	return s.failure
}
