package collections

import (
	"bytes"
	"errors"
	"sync"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/iterator"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
	"treedb.dev/internal/tree"
	"treedb.dev/internal/valuelog"
)

// NativeJSONRead owns one exact complete-cut capture. It exposes no mutable
// legacy handle; returned values are copied before the captured scratch is reused.
type NativeJSONRead struct {
	meta            CollectionMeta
	database        *backenddb.DB
	metadataLease   *memtable.COWExternalLease
	mu              sync.Mutex
	visits          uint32
	closing         bool
	capture         backenddb.NativeSemanticCapture
	borrowedCapture bool
	domain          nativeDomainRead
	collection      *nativeCollectionState
	// engine borrows the resolved immutable catalog from capture or privateEngine.
	// Only private successor preparation may produce mutation/publication state.
	engine                     *nativeEngineVersion
	privateEngine              *nativeEngineVersion
	scratch                    *nativeDomainReadScratch
	scratchLeaseVal            memtable.COWExternalLease
	scratchLease               *memtable.COWExternalLease
	inlineTplID                uint64
	inlineTpl                  *templateV1Template
	templateCache              map[uint64]*templateV1Template
	templateCacheLeaseVal      memtable.COWExternalLease
	templateCacheLease         *memtable.COWExternalLease
	templateCacheBytes         uint64
	templateCacheRetainedBytes uint64
	leaseVal                   memtable.COWExternalLease
	lease                      *memtable.COWExternalLease
	failure                    error
	inlineTplSet               bool
	oneShot                    bool
	scratchPooled              bool
	pooled                     bool
}

var nativeJSONReadPool = sync.Pool{
	New: func() any {
		return new(NativeJSONRead)
	},
}

type nativePhysicalEntryIntoReader interface {
	NativeEntryAtRootInto(root uint64, key, dst []byte) (node.LeafEntry, error)
}

type nativePhysicalEntryBoundedReader interface {
	NativeEntryAtRootBounded(root uint64, key []byte, maxInlineBytes uint64) (node.LeafEntry, error)
}

type nativePhysicalValueIntoReader interface {
	NativeValueAtPointerInto(ptr page.ValuePtr, dst []byte, admitOutput func(uint64) error) ([]byte, error)
}

type nativePhysicalValueBoundedReader interface {
	NativeValueAtPointerBounded(ptr page.ValuePtr, maxValueBytes uint64, admitOutput func(uint64) error) ([]byte, error)
}

type nativePhysicalValueBorrowedReader interface {
	NativeValueAtPointerBorrowed(ptr page.ValuePtr, fn func([]byte) error) (bool, error)
}

type nativePhysicalGroupedValueCursorOpener interface {
	OpenNativeGroupedValueCursor() backenddb.NativeGroupedValueCursor
}

type nativeRequiresRLSError struct{}

func (nativeRequiresRLSError) Error() string { return ErrRLSMissingPrincipal.Error() }

func (nativeRequiresRLSError) Is(target error) bool {
	return target == ErrRLSMissingPrincipal || target == tree.ErrKeyNotFound
}

var errNativeRequiresRLS error = nativeRequiresRLSError{}

func (m *NativeJSONManager) Capture(name string) (result *NativeJSONRead, resultErr error) {
	return m.captureWithPrivateLeaseAndRLS(name, nil, false)
}

func (m *NativeJSONManager) captureWithPrivateLease(name string, privateLease *PrivateStagingLease) (result *NativeJSONRead, resultErr error) {
	return m.captureWithPrivateLeaseAndRLS(name, privateLease, true)
}

func (m *NativeJSONManager) captureWithPrivateLeaseAndRLS(name string, privateLease *PrivateStagingLease, allowRequiresRLS bool) (result *NativeJSONRead, resultErr error) {
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(NativeJSONRead{})))
	for _, bytes := range valuelog.COWInspectionMetadataAllocationSizes() {
		charge += memtable.COWAllocationCharge(bytes)
	}
	capture, leaseVal, leasePtr, useVal, err := m.captureNativeCatalogValue(name, charge)
	if err != nil {
		return nil, err
	}
	return m.newReadFromCaptureWithLeaseAndRLS(capture, leaseVal, leasePtr, useVal, false, false, name, privateLease, allowRequiresRLS)
}

// captureFromSharedCapture derives a per-collection NativeJSONRead from an
// already-pinned NativeSemanticCapture owned by a multi-collection Transaction.
// Closing the returned NativeJSONRead releases its private leases/engine without
// closing the shared capture.
func (m *NativeJSONManager) captureFromSharedCapture(capture backenddb.NativeSemanticCapture, name string) (*NativeJSONRead, error) {
	return m.captureFromSharedCaptureWithPool(capture, name, false)
}

// captureFromSharedCapturePooled derives a single-owner pooled NativeJSONRead
// from an already-pinned shared capture. The caller MUST terminate it with a
// single releasePooled() call and MUST NOT expose it externally or retain it
// past releasePooled().
func (m *NativeJSONManager) captureFromSharedCapturePooled(capture backenddb.NativeSemanticCapture, name string) (*NativeJSONRead, error) {
	return m.captureFromSharedCaptureWithPool(capture, name, true)
}

func acquireNativeValueOrPointer(source any, alloc backenddb.NativeSemanticAllocator, charge uint64) (memtable.COWExternalLease, *memtable.COWExternalLease, bool, error) {
	if valAlloc, ok := source.(nativeExternalValueAllocator); ok {
		v, err := valAlloc.AcquireExternalValue(charge)
		return v, nil, true, err
	}
	if valAlloc, ok := alloc.(nativeExternalValueAllocator); ok {
		reclaimer, hasReclaimer := source.(nativeWaveWorkerReclaimer)
		var gen uint64
		if hasReclaimer {
			gen = reclaimer.WaveWorkerReclaimGen()
		}
		v, err := valAlloc.AcquireExternalValue(charge)
		if errors.Is(err, memtable.ErrCOWCapacity) && hasReclaimer && reclaimer.ReleaseIdleWaveWorkersSince(gen) {
			v, err = valAlloc.AcquireExternalValue(charge)
		}
		return v, nil, true, err
	}
	p, err := reclaimAwareAllocator(source, alloc).AdmitNativeBytes(charge)
	return memtable.COWExternalLease{}, p, false, err
}

func (m *NativeJSONManager) captureFromSharedCaptureWithPool(capture backenddb.NativeSemanticCapture, name string, pooled bool) (*NativeJSONRead, error) {
	if err := ValidateCollectionName(name); err != nil {
		return nil, err
	}
	if m == nil || m.db == nil || capture == nil {
		return nil, backenddb.ErrClosed
	}
	charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(NativeJSONRead{})))
	for _, bytes := range valuelog.COWInspectionMetadataAllocationSizes() {
		charge += memtable.COWAllocationCharge(bytes)
	}
	leaseVal, leasePtr, useVal, err := acquireNativeValueOrPointer(capture, capture.NativeAllocator(), charge)
	if err != nil {
		return nil, err
	}
	return m.newReadFromCapture(capture, leaseVal, leasePtr, useVal, true, pooled, name)
}

func (m *NativeJSONManager) newReadFromCapture(capture backenddb.NativeSemanticCapture, leaseVal memtable.COWExternalLease, leasePtr *memtable.COWExternalLease, useVal, borrowedCapture, pooled bool, name string) (result *NativeJSONRead, resultErr error) {
	return m.newReadFromCaptureWithLeaseAndRLS(capture, leaseVal, leasePtr, useVal, borrowedCapture, pooled, name, nil, true)
}

func (m *NativeJSONManager) newReadFromCaptureWithLeaseAndRLS(capture backenddb.NativeSemanticCapture, leaseVal memtable.COWExternalLease, leasePtr *memtable.COWExternalLease, useVal, borrowedCapture, pooled bool, name string, privateLease *PrivateStagingLease, allowRequiresRLS bool) (result *NativeJSONRead, resultErr error) {
	var r *NativeJSONRead
	if pooled {
		r = nativeJSONReadPool.Get().(*NativeJSONRead)
		*r = NativeJSONRead{capture: capture, borrowedCapture: borrowedCapture, database: m.db, pooled: true}
	} else {
		r = &NativeJSONRead{capture: capture, borrowedCapture: borrowedCapture, database: m.db}
	}
	if useVal {
		r.leaseVal = leaseVal
		r.lease = &r.leaseVal
	} else {
		r.lease = leasePtr
	}
	defer func() {
		if resultErr != nil {
			if pooled {
				resultErr = joinErrors(resultErr, r.releasePooled())
			} else {
				resultErr = joinErrors(resultErr, r.Close())
			}
		}
	}()
	var err error
	r.engine, r.collection, r.privateEngine, err = resolveNativeCatalog(capture, name)
	if err != nil {
		return nil, err
	}
	c := r.collection
	if !nativeCollectionStateAccessible(m.db, c.schema.meta.Name, c.incarnation, c.schema.meta.PrivateStaging, privateLease, false) {
		return nil, tree.ErrKeyNotFound
	}
	if !allowRequiresRLS && c.schema.meta.RequiresRLS {
		return nil, errNativeRequiresRLS
	}
	r.meta = *c.schema.meta
	d, ok := c.domains.Get("primary")
	if !ok {
		return r, nil
	} // newly created collection has no rows or physical root
	r.domain, err = newNativeDomainRead(d, capture.Snapshot())
	if err != nil {
		return nil, err
	}
	return r, nil
}

func (c *Collection) captureNativeRead() (*NativeJSONRead, error) {
	if c == nil || c.nativeJSON == nil {
		return nil, backenddb.ErrClosed
	}
	return c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, c.privateStagingLease != nil || c.RLSEnabled())
}

// Static adapter avoids a newly allocated callback closure on every capture.
// Successful import transfers its original reference to the retained cut. On
// error its partial engine returns to the caller's original private cleanup.
func nativeJSONCatalogProjection(capture backenddb.NativeSemanticCapture) (backenddb.NativeSemanticState, error) {
	engine, err := importNativeJSONCatalog(capture)
	if engine == nil {
		return nil, err
	}
	return engine, err
}

func (m *NativeJSONManager) Get(collection string, id []byte) ([]byte, error) {
	return m.getInto(collection, id, nil)
}

// getInto performs a streamlined one-shot point lookup against one pinned
// immutable cut without heap-allocating a NativeJSONRead handle or copying
// CollectionMeta when no reentrant read scope escapes to the caller.
func (m *NativeJSONManager) getInto(collection string, id, dst []byte) (value []byte, resultErr error) {
	value, _, resultErr = m.getIntoWithFormat(collection, id, dst)
	return value, resultErr
}

// getIntoWithFormat performs a one-shot point lookup and also returns the
// collection's DocumentFormat from the exact same pinned cut.
func (m *NativeJSONManager) getIntoWithFormat(collection string, id, dst []byte) (value []byte, format DocumentFormat, resultErr error) {
	return m.getIntoWithFormatAndLeaseAndRLS(collection, id, dst, nil, false)
}

func (m *NativeJSONManager) getIntoWithFormatAndLease(collection string, id, dst []byte, privateLease *PrivateStagingLease) (value []byte, format DocumentFormat, resultErr error) {
	return m.getIntoWithFormatAndLeaseAndRLS(collection, id, dst, privateLease, true)
}

func (m *NativeJSONManager) getIntoWithFormatAndLeaseAndRLS(collection string, id, dst []byte, privateLease *PrivateStagingLease, allowRequiresRLS bool) (value []byte, format DocumentFormat, resultErr error) {
	if m == nil || m.db == nil {
		if err := ValidateCollectionName(collection); err != nil {
			return nil, "", err
		}
		return nil, "", backenddb.ErrClosed
	}
	if cut, err := m.db.BorrowNativeSemanticCut(); err == nil {
		val, fmtOut, handled, readErr := m.getIntoBorrowedCut(cut, collection, id, dst, privateLease, allowRequiresRLS)
		if handled {
			return val, fmtOut, readErr
		}
	} else if errors.Is(err, backenddb.ErrClosed) {
		if nameErr := ValidateCollectionName(collection); nameErr != nil {
			return nil, "", nameErr
		}
		return nil, "", err
	}
	if err := ValidateCollectionName(collection); err != nil {
		return nil, "", err
	}
	return m.getIntoCapture(collection, id, dst, privateLease, allowRequiresRLS)
}

func joinReleaseErr(err, releaseErr error) error {
	if releaseErr == nil {
		return err
	}
	if err == nil {
		return releaseErr
	}
	return joinErrors(err, releaseErr)
}

func nativeTypedStorageFlags(meta *CollectionMeta) (enabled bool, retainedFull bool) {
	if meta == nil {
		return false, false
	}
	cfg := meta.Options.ColumnStore
	if cfg == nil || !cfg.Enabled {
		return false, false
	}
	return true, cfg.RetainedPayload == ColumnRetainedPayloadFull
}

func nativeTypedNeedsReconstruct(meta *CollectionMeta) bool {
	enabled, retainedFull := nativeTypedStorageFlags(meta)
	if !enabled || retainedFull {
		return false
	}
	return nativeTypedMeta(*meta)
}

func nativeColumnNeedsReconstruct(meta *CollectionMeta) bool {
	enabled, retainedFull := nativeTypedStorageFlags(meta)
	if !enabled {
		return false
	}
	return (!retainedFull && nativeTypedMeta(*meta)) || columnStoreCanReconstructDocument(*meta)
}

func (r *NativeJSONRead) reconstructColumnDocument(id, value []byte) ([]byte, error) {
	return r.reconstructColumnDocumentBounded(id, value, 0, 0)
}

func (r *NativeJSONRead) reconstructColumnDocumentBounded(id, value []byte, maxOutputBytes, maxBlockDecodeBytes int64) ([]byte, error) {
	if nativeTypedMeta(r.meta) {
		return r.reconstructTypedBounded(id, value, maxOutputBytes, maxBlockDecodeBytes)
	}
	if !columnStoreCanReconstructDocument(r.meta) {
		if maxOutputBytes > 0 && int64(len(value)) > maxOutputBytes {
			return nil, ErrIndexedRawDocBudgetExceeded
		}
		return value, nil
	}
	if r.database == nil || r.collection == nil {
		return nil, backenddb.ErrNativeSemanticUnsupported
	}
	wrapper := r.nativeTypedReadCollection()
	reconstructed, err := wrapper.reconstructColumnDocumentAtSnapshotBounded(r.capture.Snapshot(), wrapper.catalog, id, value, maxOutputBytes, maxBlockDecodeBytes)
	if err != nil {
		return nil, err
	}
	if reconstructed == nil {
		return nil, errors.New("collections: missing column document reconstruction")
	}
	return reconstructed, nil
}

func (m *NativeJSONManager) getIntoBorrowedCut(cut backenddb.NativeSemanticBorrowedCut, collection string, id, dst []byte, privateLease *PrivateStagingLease, allowRequiresRLS bool) (value []byte, format DocumentFormat, handled bool, resultErr error) {
	engine, ok := cut.State().(*nativeEngineVersion)
	if !ok || engine == nil {
		_ = cut.Release()
		return nil, "", false, nil
	}
	col, ok := engine.names.Get(collection)
	if !ok {
		// Validate only on miss: engine.names exclusively holds validated names,
		// so skipping ValidateCollectionName on hit avoids a per-read scan while
		// preserving exact validation errors for invalid collection names.
		if err := ValidateCollectionName(collection); err != nil {
			return nil, "", true, joinReleaseErr(err, cut.Release())
		}
		return nil, "", true, joinReleaseErr(tree.ErrKeyNotFound, cut.Release())
	}
	meta := col.schema.meta
	if !nativeCollectionStateAccessible(m.db, meta.Name, col.incarnation, meta.PrivateStaging, privateLease, false) {
		return nil, "", true, joinReleaseErr(tree.ErrKeyNotFound, cut.Release())
	}
	if !allowRequiresRLS && meta.RequiresRLS {
		return nil, "", true, joinReleaseErr(errNativeRequiresRLS, cut.Release())
	}
	format = meta.Options.DocumentFormat
	var typed bool
	if enabled, retainedFull := nativeTypedStorageFlags(meta); enabled {
		typed = nativeTypedMeta(*meta)
		if (typed && !retainedFull) || columnStoreCanReconstructDocument(*meta) {
			_ = cut.Release()
			return nil, "", false, nil
		}
	}
	d, ok := col.domains.Get("primary")
	if !ok {
		return nil, format, true, joinReleaseErr(tree.ErrKeyNotFound, cut.Release())
	}
	if d == nil || d.refs.Load() <= 0 {
		return nil, format, true, joinReleaseErr(backenddb.ErrNativeSemanticUnsupported, cut.Release())
	}
	if typed {
		if row, residual, found := d.typed.find(id); found {
			if row == nil {
				return nil, format, true, joinReleaseErr(tree.ErrKeyNotFound, cut.Release())
			}
			var out []byte
			if dst != nil {
				out = append(dst[:0], residual...)
			} else {
				out = make([]byte, len(residual))
				copy(out, residual)
			}
			return out, format, true, cut.Release()
		}
	}
	var entry node.LeafEntry
	var resolved bool
	if d.pending != nil {
		if row, found := d.pending.Get(id); found {
			entry, resolved = nativeDomainRecordEntry(row), true
		}
	}
	if !resolved {
		if row, found := d.captured.get(id); found {
			entry, resolved = nativeDomainRecordEntry(row), true
		}
	}
	owned := false
	copiedToDst := false
	if !resolved {
		if d.baseRoot == 0 {
			return nil, format, true, joinReleaseErr(tree.ErrKeyNotFound, cut.Release())
		}
		var err error
		if dst != nil {
			entry, err = cut.NativeEntryAtRootInto(d.baseRoot, id, dst)
			copiedToDst = true
		} else {
			entry, err = cut.NativeEntryAtRoot(d.baseRoot, id, true)
		}
		if err != nil {
			return nil, format, true, joinReleaseErr(err, cut.Release())
		}
		owned = true
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, format, true, joinReleaseErr(tree.ErrKeyNotFound, cut.Release())
	}
	if entry.Flags&node.FlagPointer != 0 {
		var val []byte
		var err error
		if dst != nil {
			val, err = cut.NativeValueAtPointerInto(entry.ValuePtr, dst, nil)
		} else {
			val, err = cut.NativeValueAtPointer(entry.ValuePtr, nil)
		}
		if err != nil {
			return nil, format, true, joinReleaseErr(err, cut.Release())
		}
		return val, format, true, cut.Release()
	}
	if copiedToDst {
		return entry.Value, format, true, cut.Release()
	}
	if dst != nil {
		out := append(dst[:0], entry.Value...)
		return out, format, true, cut.Release()
	}
	if owned {
		return entry.Value, format, true, cut.Release()
	}
	out := make([]byte, len(entry.Value))
	copy(out, entry.Value)
	return out, format, true, cut.Release()
}

func (m *NativeJSONManager) getIntoCapture(collection string, id, dst []byte, privateLease *PrivateStagingLease, allowRequiresRLS bool) (value []byte, format DocumentFormat, resultErr error) {
	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return nil, "", err
	}
	var col *nativeCollectionState
	var privateEngine *nativeEngineVersion
	defer func() {
		col = nil
		resultErr = joinErrors(resultErr, closeNativeCatalog(capture, privateEngine))
	}()
	_, col, privateEngine, err = resolveNativeCatalog(capture, collection)
	if err != nil {
		return nil, "", err
	}
	meta := col.schema.meta
	if !nativeCollectionStateAccessible(m.db, meta.Name, col.incarnation, meta.PrivateStaging, privateLease, false) {
		return nil, "", tree.ErrKeyNotFound
	}
	if !allowRequiresRLS && meta.RequiresRLS {
		return nil, "", errNativeRequiresRLS
	}
	format = meta.Options.DocumentFormat
	typed := nativeTypedMeta(*meta)
	reconstruct := nativeColumnNeedsReconstruct(meta)
	d, ok := col.domains.Get("primary")
	if !ok {
		return nil, format, tree.ErrKeyNotFound
	}
	if d == nil || d.refs.Load() <= 0 {
		return nil, format, backenddb.ErrNativeSemanticUnsupported
	}
	if typed {
		if row, residual, found := d.typed.find(id); found {
			if row == nil {
				return nil, format, tree.ErrKeyNotFound
			}
			if !reconstruct {
				if dst != nil {
					return append(dst[:0], residual...), format, nil
				}
				out := make([]byte, len(residual))
				copy(out, residual)
				return out, format, nil
			}
			r := NativeJSONRead{meta: *meta, database: m.db, capture: capture, collection: col, oneShot: true}
			out, err := r.reconstructPendingTyped(row, residual)
			if l := r.detachScratch(); l != nil {
				l.Close()
			}
			r = NativeJSONRead{}
			if err != nil {
				return nil, format, err
			}
			if dst != nil {
				return append(dst[:0], out...), format, nil
			}
			return out, format, nil
		}
	}
	var entry node.LeafEntry
	var resolved bool
	if d.pending != nil {
		if row, found := d.pending.Get(id); found {
			entry, resolved = nativeDomainRecordEntry(row), true
		}
	}
	if !resolved {
		if row, found := d.captured.get(id); found {
			entry, resolved = nativeDomainRecordEntry(row), true
		}
	}
	owned := false
	copiedToDst := false
	if !resolved {
		if d.baseRoot == 0 {
			return nil, format, tree.ErrKeyNotFound
		}
		if physicalInto, ok := capture.(nativePhysicalEntryIntoReader); ok && dst != nil && !reconstruct {
			entry, err = physicalInto.NativeEntryAtRootInto(d.baseRoot, id, dst)
			if err != nil {
				return nil, format, err
			}
			owned = true
			copiedToDst = true
		} else if physical, ok := capture.(backenddb.NativePhysicalReader); ok {
			entry, err = physical.NativeEntryAtRoot(d.baseRoot, id, true)
			if err != nil {
				return nil, format, err
			}
			owned = true
		} else {
			domain, domainErr := newNativeDomainRead(d, capture.Snapshot())
			if domainErr != nil {
				return nil, format, domainErr
			}
			r := NativeJSONRead{meta: *meta, database: m.db, capture: capture, collection: col, domain: domain, oneShot: true}
			scratch, scratchErr := r.physicalScratch()
			if scratchErr != nil {
				if l := r.detachScratch(); l != nil {
					l.Close()
				}
				r = NativeJSONRead{}
				return nil, format, scratchErr
			}
			entry, err = domain.baseEntry(id, scratch, r.readLeaf)
			if err != nil {
				if l := r.detachScratch(); l != nil {
					l.Close()
				}
				r = NativeJSONRead{}
				return nil, format, err
			}
			out, matErr := r.materializeEntryLocked(id, entry, false, nil, reconstruct)
			entry = node.LeafEntry{}
			if l := r.detachScratch(); l != nil {
				l.Close()
			}
			r = NativeJSONRead{}
			if matErr != nil {
				return nil, format, matErr
			}
			if dst != nil {
				return append(dst[:0], out...), format, nil
			}
			return out, format, nil
		}
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, format, tree.ErrKeyNotFound
	}
	if entry.Flags&node.FlagPointer != 0 {
		var val []byte
		if physicalValInto, ok := capture.(nativePhysicalValueIntoReader); ok && dst != nil && !reconstruct {
			val, err = physicalValInto.NativeValueAtPointerInto(entry.ValuePtr, dst, nil)
			if err != nil {
				return nil, format, err
			}
			return val, format, nil
		} else if physicalVal, ok := capture.(backenddb.NativePhysicalValueReader); ok {
			val, err = physicalVal.NativeValueAtPointer(entry.ValuePtr, nil)
		} else {
			r := NativeJSONRead{meta: *meta, database: m.db, capture: capture, collection: col, oneShot: true}
			val, err = r.readValue(entry.ValuePtr, nil)
			if l := r.detachScratch(); l != nil {
				l.Close()
			}
			r = NativeJSONRead{}
		}
		if err != nil {
			return nil, format, err
		}
		if reconstruct {
			r := NativeJSONRead{meta: *meta, database: m.db, capture: capture, collection: col, oneShot: true}
			val, err = r.reconstructColumnDocument(id, val)
			if l := r.detachScratch(); l != nil {
				l.Close()
			}
			r = NativeJSONRead{}
			if err != nil {
				return nil, format, err
			}
		}
		if dst != nil {
			return append(dst[:0], val...), format, nil
		}
		return val, format, nil
	}
	if reconstruct {
		r := NativeJSONRead{meta: *meta, database: m.db, capture: capture, collection: col, oneShot: true}
		val, err := r.reconstructColumnDocument(id, entry.Value)
		entry = node.LeafEntry{}
		if l := r.detachScratch(); l != nil {
			l.Close()
		}
		r = NativeJSONRead{}
		if err != nil {
			return nil, format, err
		}
		if dst != nil {
			return append(dst[:0], val...), format, nil
		}
		return val, format, nil
	}
	if copiedToDst {
		return entry.Value, format, nil
	}
	if dst != nil {
		return append(dst[:0], entry.Value...), format, nil
	}
	if owned {
		return entry.Value, format, nil
	}
	out := make([]byte, len(entry.Value))
	copy(out, entry.Value)
	return out, format, nil
}

// withOneShotRead pins one immutable cut and executes fn against a private
// stack-local NativeJSONRead without acquiring a redundant handle lease.
// Callers MUST NOT allow the *NativeJSONRead pointer to escape fn.
func (m *NativeJSONManager) withOneShotRead(name string, fn func(*NativeJSONRead) error) (resultErr error) {
	return m.withOneShotReadWithLease(name, nil, fn)
}

func (c *Collection) withNativeOneShotRead(fn func(*NativeJSONRead) error) error {
	if c == nil || c.nativeJSON == nil {
		return backenddb.ErrClosed
	}
	return c.nativeJSON.withOneShotReadWithLease(c.name, c.privateStagingLease, fn)
}

func (m *NativeJSONManager) withOneShotReadWithLease(name string, privateLease *PrivateStagingLease, fn func(*NativeJSONRead) error) (resultErr error) {
	if err := ValidateCollectionName(name); err != nil {
		return err
	}
	if m == nil || m.db == nil {
		return backenddb.ErrClosed
	}
	capture, err := m.db.CaptureNativeSemanticState()
	if err != nil {
		return err
	}
	var r NativeJSONRead
	r.capture = capture
	r.database = m.db
	r.oneShot = true
	defer func() {
		r.domain = nativeDomainRead{}
		scratchLease := r.detachScratch()
		templateCacheLease := r.clearTemplateCacheFieldsLocked()
		clearTemplateCacheVal := templateCacheLease == &r.templateCacheLeaseVal
		r.meta = CollectionMeta{}
		r.database = nil
		metadataLease := r.metadataLease
		r.metadataLease = nil
		r.collection = nil
		r.engine = nil
		privateEngine := r.privateEngine
		r.privateEngine = nil
		capToClose := r.capture
		r.capture = nil
		resultErr = joinErrors(resultErr, closeNativeCatalog(capToClose, privateEngine))
		if scratchLease != nil {
			scratchLease.Close()
		}
		if templateCacheLease != nil {
			templateCacheLease.Close()
		}
		if clearTemplateCacheVal {
			r.templateCacheLeaseVal = memtable.COWExternalLease{}
		}
		if metadataLease != nil {
			metadataLease.Close()
		}
	}()
	r.engine, r.collection, r.privateEngine, err = resolveNativeCatalog(capture, name)
	if err != nil {
		return err
	}
	c := r.collection
	if !nativeCollectionStateAccessible(m.db, c.schema.meta.Name, c.incarnation, c.schema.meta.PrivateStaging, privateLease, false) {
		return tree.ErrKeyNotFound
	}
	r.meta = *c.schema.meta
	if d, ok := c.domains.Get("primary"); ok {
		r.domain, err = newNativeDomainRead(d, capture.Snapshot())
		if err != nil {
			return err
		}
	}
	return fn(&r)
}

func (r *NativeJSONRead) cursorReadLeaf() func(page.LeafLogPtr, []byte) ([]byte, error) {
	if r.oneShot {
		if physical, ok := r.capture.(backenddb.NativePhysicalLeafReader); ok {
			return physical.NativeLeafPage
		}
	}
	return r.readLeaf
}

var nativeDomainReadScratchPool = sync.Pool{
	New: func() any {
		return new(nativeDomainReadScratch)
	},
}

// physicalScratch is private to this read scope and serialized by its owner.
// Borrowed txn/import probes retain their original capture; only scratch owns
// this independent receipt. No page storage is needed for a logical-source hit.
func (r *NativeJSONRead) physicalScratch() (*nativeDomainReadScratch, error) {
	if r.scratch == nil {
		charge := memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainReadScratch{})))
		v, p, useVal, err := acquireNativeValueOrPointer(r.capture, r.capture.NativeAllocator(), charge)
		if err != nil {
			return nil, err
		}
		var lease *memtable.COWExternalLease
		if useVal {
			r.scratchLeaseVal = v
			lease = &r.scratchLeaseVal
		} else {
			lease = p
		}
		r.scratch = nativeDomainReadScratchPool.Get().(*nativeDomainReadScratch)
		r.scratchLease = lease
		r.scratchPooled = true
	}
	return r.scratch, nil
}

func (r *NativeJSONRead) getEntry(id []byte) (node.LeafEntry, error) {
	entry, _, err := r.lookupEntry(id, false)
	return entry, err
}

func (r *NativeJSONRead) lookupEntry(id []byte, copyValue bool) (node.LeafEntry, bool, error) {
	entry, resolved, err := r.domain.memoryEntry(id)
	if resolved {
		return entry, false, err
	}
	if physical, ok := r.capture.(backenddb.NativePhysicalReader); ok {
		entry, err = physical.NativeEntryAtRoot(r.domain.domain.baseRoot, id, copyValue)
		return entry, copyValue, err
	}
	scratch, err := r.physicalScratch()
	if err != nil {
		return node.LeafEntry{}, false, err
	}
	entry, err = r.domain.baseEntry(id, scratch, r.readLeaf)
	return entry, false, err
}

// rangeAbsent reports whether the closed byte range [minID, maxID] is
// guaranteed to contain no entries (including tombstones) in this pinned cut.
// It fails closed (returning false) on nil/closed/failing reads, typed storage,
// invalid bounds, or scratch/seek errors.
func (r *NativeJSONRead) rangeAbsent(minID, maxID []byte) bool {
	if r == nil {
		return false
	}
	var (
		detachLease  *memtable.COWExternalLease
		leaseCopy    memtable.COWExternalLease
		hasLeaseCopy bool
	)
	defer func() {
		if hasLeaseCopy {
			leaseCopy.Close()
		} else if detachLease != nil {
			detachLease.Close()
		}
	}()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.failure != nil || r.closing || nativeTypedMeta(r.meta) || r.domain.domain == nil || r.domain.domain.typed != nil || len(minID) == 0 || bytes.Compare(minID, maxID) > 0 {
		return false
	}
	if !r.domain.hasBase {
		foundEntry, foundGE := r.domain.domain.seekMemoryGE(minID, nil)
		return !foundGE || bytes.Compare(foundEntry.Key, maxID) > 0
	}
	hadScratch := r.scratch != nil
	scratch, sErr := r.physicalScratch()
	if sErr != nil {
		return false
	}
	foundEntry, foundGE, seekErr := r.domain.seekGE(minID, nil, scratch, r.readLeaf)
	absent := seekErr == nil && (!foundGE || bytes.Compare(foundEntry.Key, maxID) > 0)
	if !hadScratch {
		lease := r.detachScratch()
		if lease == &r.scratchLeaseVal {
			leaseCopy = r.scratchLeaseVal
			r.scratchLeaseVal = memtable.COWExternalLease{}
			hasLeaseCopy = true
		} else {
			detachLease = lease
		}
	}
	return absent
}

// detachScratch ends every scope alias before the independent receipt refunds.
// It never closes a borrowed capture, including the original P1 txn core.
func (r *NativeJSONRead) detachScratch() *memtable.COWExternalLease {
	s := r.scratch
	pooled := r.scratchPooled
	r.scratch = nil
	r.scratchPooled = false
	lease := r.scratchLease
	r.scratchLease = nil
	if s != nil && pooled {
		s.successor.EndLeafBatch()
		s.leafRef = page.LeafLogPtr{}
		s.leafValid = false
		nativeDomainReadScratchPool.Put(s)
	}
	return lease
}

func (r *NativeJSONRead) lookupCachedTemplateLocked(id uint64) (*templateV1Template, bool) {
	if r.inlineTplSet && r.inlineTplID == id {
		return r.inlineTpl, true
	}
	if r.templateCache != nil {
		tpl, ok := r.templateCache[id]
		return tpl, ok
	}
	return nil, false
}

func (r *NativeJSONRead) clearTemplateCacheFieldsLocked() *memtable.COWExternalLease {
	lease := r.templateCacheLease
	r.templateCacheLease = nil
	r.templateCache = nil
	r.inlineTplID = 0
	r.inlineTpl = nil
	r.inlineTplSet = false
	r.templateCacheBytes = 0
	r.templateCacheRetainedBytes = 0
	return lease
}

func (r *NativeJSONRead) detachTemplateCache() *memtable.COWExternalLease {
	lease := r.clearTemplateCacheFieldsLocked()
	if lease == &r.templateCacheLeaseVal {
		// External callers (e.g. api.go releaseRetainedMemoryLocked) release
		// r.mu before calling lease.Close() while r remains live, so copy the
		// embedded lease out to a standalone allocation and clear the slot now.
		out := new(memtable.COWExternalLease)
		*out = r.templateCacheLeaseVal
		r.templateCacheLeaseVal = memtable.COWExternalLease{}
		return out
	}
	return lease
}

func (r *NativeJSONRead) Get(id []byte) ([]byte, error) {
	return r.getAdmitted(id, nil)
}

// getIntoWithFormat reads one document into dst using this pinned native read
// snapshot without acquiring a new capture.
func (r *NativeJSONRead) getIntoWithFormat(id, dst []byte) ([]byte, DocumentFormat, bool, error) {
	return r.getIntoWithFormatBounded(id, dst, 0, nil, nil, 0, nil)
}

func (r *NativeJSONRead) getIntoWithFormatBounded(
	id, dst []byte,
	maxExternalDecodeBytes int64,
	remainingExternalDecodeBytes func() (int64, error),
	remainingInlineLiveBytes func() (int64, error),
	maxReconstructBytes int64,
	chargeLive func(int64) error,
) ([]byte, DocumentFormat, bool, error) {
	return r.getIntoWithFormatBoundedWithInlineAdmit(id, dst, maxExternalDecodeBytes, remainingExternalDecodeBytes, remainingInlineLiveBytes, maxReconstructBytes, chargeLive, nil)
}

func (r *NativeJSONRead) getIntoWithFormatBoundedWithInlineAdmit(
	id, dst []byte,
	maxExternalDecodeBytes int64,
	remainingExternalDecodeBytes func() (int64, error),
	remainingInlineLiveBytes func() (int64, error),
	maxReconstructBytes int64,
	chargeLive func(int64) error,
	admitInlineLive func(int64) error,
) ([]byte, DocumentFormat, bool, error) {
	if r == nil {
		return dst[:0], "", false, backenddb.ErrClosed
	}
	r.mu.Lock()
	locked := true
	unlock := func() {
		if locked {
			r.mu.Unlock()
			locked = false
		}
	}
	defer unlock()
	if r.capture == nil || r.failure != nil || r.closing {
		return dst[:0], "", false, backenddb.ErrClosed
	}
	format := r.meta.Options.DocumentFormat
	typed := nativeTypedMeta(r.meta)
	reconRemFn := remainingExternalDecodeBytes
	if reconRemFn == nil {
		reconRemFn = remainingInlineLiveBytes
	}
	if typed {
		if row, residual, ok := r.lookupPendingTypedLocked(id); ok {
			if row == nil {
				return dst[:0], format, false, nil
			}
			reconCap := maxReconstructBytes
			if reconRemFn != nil {
				// Keep caller budget callbacks strictly outside read locks.
				unlock()
				rem, remErr := reconRemFn()
				if remErr != nil {
					return dst[:0], format, false, remErr
				}
				if rem <= 0 {
					return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
				}
				if reconCap <= 0 || rem < reconCap {
					reconCap = rem
				}
				r.mu.Lock()
				locked = true
				if r.capture == nil || r.failure != nil || r.closing {
					return dst[:0], format, false, backenddb.ErrClosed
				}
				row, residual, ok = r.lookupPendingTypedLocked(id)
				if !ok || row == nil {
					return dst[:0], format, false, nil
				}
			}
			value, err := r.reconstructPendingTypedBounded(row, residual, reconCap)
			if err != nil {
				if errors.Is(err, tree.ErrKeyNotFound) {
					return dst[:0], format, false, nil
				}
				return dst[:0], format, false, err
			}
			// reconstructPendingTypedBounded returns owned bytes; reuse dst
			// only when its existing capacity fits without a second copy.
			if cap(dst) >= len(value) {
				return append(dst[:0], value...), format, true, nil
			}
			return value, format, true, nil
		}
	}
	if r.domain.domain == nil {
		return dst[:0], format, false, nil
	}
	reconstruct := nativeColumnNeedsReconstruct(&r.meta)
	var (
		entry              node.LeafEntry
		owned              bool
		copiedToDst        bool
		inlinePreCap       bool
		preChargedRetained int64
		err                error
	)
	if chargeLive != nil {
		defer func() {
			if preChargedRetained != 0 {
				unlock()
				_ = chargeLive(-preChargedRetained)
				preChargedRetained = 0
			}
		}()
	}
	entry, resolved, memErr := r.domain.memoryEntry(id)
	if resolved {
		err = memErr
	} else if r.domain.domain.baseRoot == 0 {
		return dst[:0], format, false, nil
	} else if remainingInlineLiveBytes != nil || (!reconstruct && admitInlineLive != nil) || (reconstruct && chargeLive != nil) {
		// Probe the persisted entry WITHOUT copying its value first so missing
		// keys, tombstones, and external pointers never invoke the inline
		// headroom or admission callbacks or fail prematurely on inline budget.
		entry, owned, err = r.lookupEntry(id, false)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				return dst[:0], format, false, nil
			}
			return dst[:0], format, false, err
		}
		if entry.Flags&node.FlagTombstone != 0 {
			return dst[:0], format, false, nil
		}
		if entry.Flags&node.FlagPointer == 0 {
			inlineLen := int64(len(entry.Value))
			// Confirmed live persisted inline entry: invoke remainingInlineLiveBytes
			// and live admission strictly outside r.mu BEFORE copying the inline value.
			unlock()
			var rem int64
			if remainingInlineLiveBytes != nil {
				var remErr error
				rem, remErr = remainingInlineLiveBytes()
				if remErr != nil {
					return dst[:0], format, false, remErr
				}
				if rem <= 0 || inlineLen > rem {
					return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
				}
			}
			if !reconstruct && admitInlineLive != nil && inlineLen > 0 {
				if aErr := admitInlineLive(inlineLen); aErr != nil {
					return dst[:0], format, false, aErr
				}
			} else if reconstruct && chargeLive != nil && inlineLen > 0 {
				if cErr := chargeLive(inlineLen); cErr != nil {
					return dst[:0], format, false, cErr
				}
				preChargedRetained = inlineLen
			}
			r.mu.Lock()
			locked = true
			if r.capture == nil || r.failure != nil || r.closing {
				return dst[:0], format, false, backenddb.ErrClosed
			}
			if remainingInlineLiveBytes != nil {
				if physicalBounded, ok := r.capture.(nativePhysicalEntryBoundedReader); ok {
					entry, err = physicalBounded.NativeEntryAtRootBounded(r.domain.domain.baseRoot, id, uint64(rem))
					if errors.Is(err, valuelog.ErrCOWReadCapacity) {
						return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
					}
					if err == nil && entry.Flags&(node.FlagPointer|node.FlagTombstone) == 0 {
						owned = true
						inlinePreCap = true
					}
				} else {
					// Non-physical reader borrows r.scratch.leaf without copying.
					entry, owned, err = r.lookupEntry(id, false)
					if err == nil && entry.Flags&(node.FlagPointer|node.FlagTombstone) == 0 {
						if int64(len(entry.Value)) > rem {
							return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
						}
						inlinePreCap = true
					}
				}
			} else {
				entry, owned, err = r.lookupEntry(id, true)
				if err == nil && entry.Flags&(node.FlagPointer|node.FlagTombstone) == 0 {
					inlinePreCap = true
				}
			}
		}
	} else if physicalInto, ok := r.capture.(nativePhysicalEntryIntoReader); ok && dst != nil && !reconstruct {
		entry, err = physicalInto.NativeEntryAtRootInto(r.domain.domain.baseRoot, id, dst[:0])
		owned = true
		copiedToDst = true
	} else {
		entry, owned, err = r.lookupEntry(id, true)
	}
	if err != nil {
		if errors.Is(err, tree.ErrKeyNotFound) {
			return dst[:0], format, false, nil
		}
		return dst[:0], format, false, err
	}
	if entry.Flags&node.FlagTombstone != 0 {
		return dst[:0], format, false, nil
	}
	var out []byte
	if entry.Flags&node.FlagPointer != 0 {
		extCap := maxExternalDecodeBytes
		if remainingExternalDecodeBytes != nil {
			// Keep the caller's decode-budget hook strictly outside read locks
			// and invoke it ONLY after identifying an external ValuePtr.
			unlock()
			rem, remErr := remainingExternalDecodeBytes()
			if remErr != nil {
				return dst[:0], format, false, remErr
			}
			if rem <= 0 {
				return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
			}
			if extCap <= 0 || rem < extCap {
				extCap = rem
			}
			r.mu.Lock()
			locked = true
			if r.capture == nil || r.failure != nil || r.closing {
				return dst[:0], format, false, backenddb.ErrClosed
			}
		}
		if extCap > 0 {
			admit := func(n uint64) error {
				if n > memtable.COWAllocationCharge(uint64(extCap)) {
					return ErrIndexedRawDocBudgetExceeded
				}
				return nil
			}
			if valBounded, ok := r.capture.(nativePhysicalValueBoundedReader); ok {
				var val []byte
				val, err = valBounded.NativeValueAtPointerBounded(entry.ValuePtr, uint64(extCap), admit)
				if errors.Is(err, valuelog.ErrCOWReadCapacity) {
					err = ErrIndexedRawDocBudgetExceeded
				}
				if err == nil {
					if int64(len(val)) > extCap {
						return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
					}
					if cap(dst) >= len(val) {
						out = append(dst[:0], val...)
					} else {
						out = val
					}
				}
			} else {
				var val []byte
				val, err = r.readValueBounded(entry.ValuePtr, uint64(extCap), admit)
				if errors.Is(err, valuelog.ErrCOWReadCapacity) {
					err = ErrIndexedRawDocBudgetExceeded
				}
				if err == nil {
					if int64(len(val)) > extCap {
						return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
					}
					if cap(dst) >= len(val) {
						out = append(dst[:0], val...)
					} else {
						out = val
					}
				}
			}
		} else if physical, ok := r.capture.(nativePhysicalValueIntoReader); ok {
			out, err = physical.NativeValueAtPointerInto(entry.ValuePtr, dst[:0], nil)
		} else {
			var val []byte
			val, err = r.readValue(entry.ValuePtr, nil)
			if err == nil {
				if cap(dst) >= len(val) {
					out = append(dst[:0], val...)
				} else {
					out = val
				}
			}
		}
		if err != nil {
			return dst[:0], format, false, err
		}
	} else {
		if (remainingInlineLiveBytes != nil || (!reconstruct && admitInlineLive != nil) || (reconstruct && chargeLive != nil)) && !inlinePreCap {
			inlineLen := int64(len(entry.Value))
			unlock()
			var rem int64
			if remainingInlineLiveBytes != nil {
				var remErr error
				rem, remErr = remainingInlineLiveBytes()
				if remErr != nil {
					return dst[:0], format, false, remErr
				}
				if inlineLen > rem {
					return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
				}
			}
			if !reconstruct && admitInlineLive != nil && inlineLen > 0 {
				if aErr := admitInlineLive(inlineLen); aErr != nil {
					return dst[:0], format, false, aErr
				}
			} else if reconstruct && chargeLive != nil && preChargedRetained == 0 && inlineLen > 0 {
				if cErr := chargeLive(inlineLen); cErr != nil {
					return dst[:0], format, false, cErr
				}
				preChargedRetained = inlineLen
			}
			r.mu.Lock()
			locked = true
			if r.capture == nil || r.failure != nil || r.closing {
				return dst[:0], format, false, backenddb.ErrClosed
			}
			if !owned {
				// Re-read borrowed inline entry under r.mu so r.scratch.leaf
				// cannot have been overwritten while unlocked.
				entry, resolved, memErr = r.domain.memoryEntry(id)
				if resolved {
					err = memErr
				} else {
					entry, owned, err = r.lookupEntry(id, true)
				}
				if err != nil {
					if errors.Is(err, tree.ErrKeyNotFound) {
						return dst[:0], format, false, nil
					}
					return dst[:0], format, false, err
				}
				if entry.Flags&node.FlagTombstone != 0 {
					return dst[:0], format, false, nil
				}
				if remainingInlineLiveBytes != nil && int64(len(entry.Value)) > rem {
					return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
				}
			}
		}
		if copiedToDst {
			out = entry.Value
			if out == nil {
				out = dst[:0]
			}
		} else if owned {
			if !reconstruct && cap(dst) >= len(entry.Value) {
				out = append(dst[:0], entry.Value...)
			} else {
				// Pass owned inline payload directly to caller or reconstruction
				// without allocating a second full copy.
				out = entry.Value
			}
		} else {
			out = append(dst[:0], entry.Value...)
		}
	}
	if reconstruct {
		// Account for retained payload bytes while both retained and
		// reconstructed buffers are live, keeping callbacks strictly outside r.mu.
		retLen := int64(len(out))
		retCharged := preChargedRetained
		maxOutputBytes := maxReconstructBytes
		maxBlockDecodeBytes := maxExternalDecodeBytes
		if (chargeLive != nil && retCharged == 0 && retLen > 0) || reconRemFn != nil {
			unlock()
			if chargeLive != nil && retCharged == 0 && retLen > 0 {
				if cErr := chargeLive(retLen); cErr != nil {
					return dst[:0], format, false, cErr
				}
				preChargedRetained = retLen
				retCharged = retLen
			}
			if reconRemFn != nil {
				rem, remErr := reconRemFn()
				if remErr != nil {
					return dst[:0], format, false, remErr
				}
				avail := rem
				if retCharged == 0 {
					avail -= retLen
				}
				if avail <= 0 {
					return dst[:0], format, false, ErrIndexedRawDocBudgetExceeded
				}
				if maxOutputBytes <= 0 || avail < maxOutputBytes {
					maxOutputBytes = avail
				}
				// Only live-memory/decode headroom (remainingExternalDecodeBytes)
				// bounds shared semantic-stream storage blocks; keep returned-row
				// output caps (maxReconstructBytes / remainingInlineLiveBytes) separate.
				if remainingExternalDecodeBytes != nil && (maxBlockDecodeBytes <= 0 || avail < maxBlockDecodeBytes) {
					maxBlockDecodeBytes = avail
				}
			}
			r.mu.Lock()
			locked = true
			if r.capture == nil || r.failure != nil || r.closing {
				return dst[:0], format, false, backenddb.ErrClosed
			}
		}
		reconstructed, rerr := r.reconstructColumnDocumentBounded(id, out, maxOutputBytes, maxBlockDecodeBytes)
		if rerr != nil {
			return dst[:0], format, false, rerr
		}
		// reconstructColumnDocumentBounded returns owned bytes; reuse dst only
		// when its existing capacity fits without allocating a second copy.
		if cap(dst) >= len(reconstructed) {
			out = append(dst[:0], reconstructed...)
		} else {
			out = reconstructed
		}
	}
	return out, format, true, nil
}

// Internal ordinary readers retain their independent output on the enclosing
// operation's original receipt. Public Get keeps its caller-owned output contract.
func (r *NativeJSONRead) getAdmitted(id []byte, admitOutput func(uint64) error) ([]byte, error) {
	if r == nil {
		return nil, backenddb.ErrClosed
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.getAdmittedLocked(id, admitOutput)
}

func (r *NativeJSONRead) getAdmittedLocked(id []byte, admitOutput func(uint64) error) ([]byte, error) {
	if r.capture == nil || r.failure != nil || r.closing {
		return nil, backenddb.ErrClosed
	}
	typed := nativeTypedMeta(r.meta)
	if value, handled, err := r.pendingTypedValueLocked(id, typed, admitOutput); handled {
		return value, err
	}
	if r.domain.domain == nil {
		return nil, tree.ErrKeyNotFound
	}
	var entry node.LeafEntry
	var owned bool
	var err error
	if admitOutput == nil {
		entry, owned, err = r.lookupEntry(id, true)
	} else {
		// The shared physical point reader deliberately returns no inline
		// bytes without copy-out. Borrow the existing domain/page scratch
		// instead, so original admission precedes the independent output.
		var resolved bool
		entry, resolved, err = r.domain.memoryEntry(id)
		if !resolved {
			var scratch *nativeDomainReadScratch
			scratch, err = r.physicalScratch()
			if err == nil {
				entry, err = r.domain.baseEntry(id, scratch, r.readLeaf)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	return r.materializeEntryLocked(id, entry, owned, admitOutput, nativeColumnNeedsReconstruct(&r.meta))
}

// pendingTypedValueLocked preserves the point-read fast path before any
// physical lookup, and is also used for a selected scan entry. A handled result
// includes an eligibility refusal or pending tombstone; neither may fall through.
func (r *NativeJSONRead) lookupPendingTypedLocked(id []byte) (*columnDeclaredRow, []byte, bool) {
	if r.domain.domain == nil {
		return nil, nil, false
	}
	return r.domain.domain.typed.find(id)
}

func (r *NativeJSONRead) pendingTypedValueLocked(id []byte, typed bool, admitOutput func(uint64) error) ([]byte, bool, error) {
	if typed && admitOutput != nil && r.meta.Options.ColumnStore.RetainedPayload != ColumnRetainedPayloadFull {
		return nil, true, backenddb.ErrNativeSemanticUnsupported
	}
	if typed && r.domain.domain != nil {
		if row, residual, ok := r.domain.domain.typed.find(id); ok {
			if admitOutput != nil && row != nil {
				if err := admitOutput(memtable.COWAllocationCharge(uint64(len(residual)))); err != nil {
					return nil, true, err
				}
			}
			value, err := r.reconstructPendingTyped(row, residual)
			return value, true, err
		}
	}
	return nil, false, nil
}

// materializeEntryLocked resolves an already selected entry under this read's
// original mutex/capture. Inline bytes and pointer output become independently
// owned before the caller can move its cursor or unlock for a callback.
func (r *NativeJSONRead) materializeEntryLocked(id []byte, entry node.LeafEntry, owned bool, admitOutput func(uint64) error, reconstruct bool) ([]byte, error) {
	if entry.Flags&node.FlagTombstone != 0 {
		return nil, tree.ErrKeyNotFound
	}
	// Full retains the original whole JSON in primary storage. Preserve the
	// ordinary owned pointer/inline output path without touching typed assets.
	if entry.Flags&node.FlagPointer != 0 {
		value, err := r.readValue(entry.ValuePtr, admitOutput)
		if err != nil {
			return nil, err
		}
		if reconstruct {
			return r.reconstructColumnDocument(id, value)
		}
		return value, nil
	}
	if reconstruct {
		return r.reconstructColumnDocument(id, entry.Value)
	}
	if owned {
		return entry.Value, nil
	}
	if admitOutput != nil {
		if err := admitOutput(memtable.COWAllocationCharge(uint64(len(entry.Value)))); err != nil {
			return nil, err
		}
	}
	// Public nil-admission output belongs to the caller. Internal copies remain
	// admitted until their enclosing consumer releases the original receipt.
	value := make([]byte, len(entry.Value))
	copy(value, entry.Value)
	return value, nil
}

// readValue borrows only this read scope's exact Snapshot file Set. Get holds
// r.mu, so Close cannot detach that Snapshot until decode and scratch cleanup
// finish. Returned bytes are an independent caller-owned copy.
func (r *NativeJSONRead) readValue(ptr page.ValuePtr, admitOutput func(uint64) error) ([]byte, error) {
	if physical, ok := r.capture.(backenddb.NativePhysicalValueReader); ok {
		return physical.NativeValueAtPointer(ptr, admitOutput)
	}
	return r.readValueFromSnapshotBounded(ptr, 0, admitOutput)
}

// readValueBounded enforces maxValueBytes during COW record inspection BEFORE
// allocating decode buffers, never falling back to an unbounded physical decode.
func (r *NativeJSONRead) readValueBounded(ptr page.ValuePtr, maxValueBytes uint64, admitOutput func(uint64) error) ([]byte, error) {
	if valBounded, ok := r.capture.(nativePhysicalValueBoundedReader); ok {
		return valBounded.NativeValueAtPointerBounded(ptr, maxValueBytes, admitOutput)
	}
	return r.readValueFromSnapshotBounded(ptr, maxValueBytes, admitOutput)
}

func (r *NativeJSONRead) readValueFromSnapshotBounded(ptr page.ValuePtr, maxValueBytes uint64, admitOutput func(uint64) error) ([]byte, error) {
	// Capture implementations without shared physical decoding retain their
	// original scoped buffers and Snappy/LZ4-only, dictionary-free eligibility.
	f, _, err := r.capture.Snapshot().PinnedValueLogSegment(ptr.FileID)
	if err != nil {
		return nil, err
	}
	limit := r.capture.NativeAllocator().Limits().MaxInFlightBytes
	valLimit := limit
	if maxValueBytes > 0 && maxValueBytes < valLimit {
		valLimit = maxValueBytes
	}
	recordLimit := limit
	rawLimit := limit
	if !page.ValuePtrIsGrouped(ptr) && valLimit < limit {
		rawLimit = valLimit
		if valLimit <= limit-valuelog.HeaderSize {
			recordLimit = valLimit + valuelog.HeaderSize
		}
	}
	shape, err := f.InspectCOWRecord(ptr, valuelog.COWReadLimits{MaxRecordBytes: recordLimit, MaxRawBytes: rawLimit, MaxValueBytes: valLimit})
	if err != nil {
		return nil, err
	}
	var sizes valuelog.COWDecoderAllocationSizes
	if shape.Compressed {
		sizes, err = nativeCOWDecoderRetentionSizes(shape)
		if err != nil {
			return nil, err
		}
	}
	charge, err := nativeCOWDecoderCharge(sizes, shape.PayloadBytes(), shape.RawBytes, shape.ValueBytes)
	if err != nil {
		return nil, err
	}
	lease, err := reclaimAwareAllocator(r.capture, r.capture.NativeAllocator()).AdmitNativeBytes(charge)
	if err != nil {
		return nil, err
	}
	input, raw, output := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes), make([]byte, shape.ValueBytes)
	var decoder interface {
		Decode(valuelog.FrameHeader, []byte, []byte) ([]byte, error)
		Close()
	}
	var decode valuelog.COWDecodeFunc
	var value []byte
	defer func() {
		if decoder != nil {
			decoder.Close()
			decoder = nil
		}
		decode = nil
		input, raw, output, value = nil, nil, nil, nil
		lease.Close()
	}()
	if shape.Compressed {
		decoder, err = newNativeCOWDecoder(shape, sizes, lease, charge)
		if err != nil {
			return nil, err
		}
		decode = decoder.Decode
	}
	value, err = f.ReadCOWRecord(ptr, shape, input, raw, output, decode)
	if err != nil {
		return nil, err
	}
	// Public Get returns caller-owned memory. An internal retained consumer must
	// instead admit this independent output before allocation, while decoder
	// temporaries remain owned by the original scoped read receipt.
	if admitOutput != nil {
		if err = admitOutput(memtable.COWAllocationCharge(uint64(len(value)))); err != nil {
			return nil, err
		}
	}
	owned := make([]byte, len(value))
	copy(owned, value)
	return owned, nil
}

func (r *NativeJSONRead) readLeaf(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	if r.capture == nil || r.closing || r.failure != nil {
		return nil, backenddb.ErrClosed
	}
	// This scope already retains its exact immutable capture. Reuse only the
	// decoded page still resident in its exclusively admitted point scratch.
	// Importers and iterators also call this reader with OTHER buffers: every
	// such call invalidates the one-page identity before it can write anything.
	// Tree/PRIMARY checksum, type and operand validation still run on each use.
	scratch := r.scratch
	canonical := scratch != nil && cap(dst) == page.PageSize && &dst[:page.PageSize][0] == &scratch.leaf[0]
	if canonical && scratch.leafValid && scratch.leafRef == ptr {
		return scratch.leaf[:], nil
	}
	if scratch != nil {
		scratch.leafValid = false
	}
	data, err := r.loadLeaf(ptr, dst)
	if err == nil && canonical && len(data) == page.PageSize && cap(data) == page.PageSize && &data[0] == &scratch.leaf[0] {
		scratch.leafRef, scratch.leafValid = ptr, true
	}
	return data, err
}

func (r *NativeJSONRead) loadLeaf(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	if physical, ok := r.capture.(backenddb.NativePhysicalLeafReader); ok {
		return physical.NativeLeafPage(ptr, dst)
	}
	return readNativeSnapshotLeaf(r.capture.Snapshot(), reclaimAwareAllocator(r.capture, r.capture.NativeAllocator()), ptr, dst)
}

// The exact enclosing Snapshot and original allocator are borrowed only through
// this synchronous read. Maintenance descriptor reads reuse the same decoder,
// admission and integrity policy without constructing another capture authority.
func readNativeSnapshotLeaf(snapshot *backenddb.Snapshot, allocator backenddb.NativeSemanticAllocator, ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	return readNativeMaintenanceSnapshotLeaf(snapshot, allocator, ptr, dst, nil)
}

func readNativeMaintenanceSnapshotLeaf(snapshot *backenddb.Snapshot, allocator backenddb.NativeSemanticAllocator, ptr page.LeafLogPtr, dst []byte, leaves backenddb.NativeMaintenanceLeafReader) ([]byte, error) {
	return readNativeSnapshotLeafWithReceipt(snapshot, allocator.Limits().MaxInFlightBytes, func(charge uint64) (nativeCOWDecoderReceipt, func(), error) {
		lease, err := allocator.AdmitNativeBytes(charge)
		if err != nil {
			return nil, nil, err
		}
		return lease, lease.Close, nil
	}, ptr, dst, leaves)
}

// Internal synchronous admission may spend a containing preadmitted build
// workspace. It cannot reenter application code or outlive this read.
func readNativeSnapshotLeafWithAdmission(snapshot *backenddb.Snapshot, limit uint64, admit func(uint64) (func(), error), ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	return readNativeSnapshotLeafWithMaintenanceAdmission(snapshot, limit, admit, ptr, dst, nil)
}

func readNativeSnapshotLeafWithMaintenanceAdmission(snapshot *backenddb.Snapshot, limit uint64, admit func(uint64) (func(), error), ptr page.LeafLogPtr, dst []byte, leaves backenddb.NativeMaintenanceLeafReader) ([]byte, error) {
	return readNativeSnapshotLeafWithReceipt(snapshot, limit, func(charge uint64) (nativeCOWDecoderReceipt, func(), error) {
		finish, err := admit(charge)
		if err != nil {
			return nil, nil, err
		}
		receipt := &nativeAdmitCOWDecoderReceipt{admit: admit, finish: finish}
		return receipt, receipt.close, nil
	}, ptr, dst, leaves)
}

type nativeCOWDecoderReceipt interface {
	Resize(uint64) error
	ResizeWork(uint64, *iterator.OrdinalScanWork) (bool, error)
}

type nativeAdmitCOWDecoderReceipt struct {
	admit  func(uint64) (func(), error)
	finish func()
}

func (r *nativeAdmitCOWDecoderReceipt) close() {
	if r.finish != nil {
		r.finish()
		r.finish = nil
	}
}

func (r *nativeAdmitCOWDecoderReceipt) Resize(target uint64) error {
	nextFinish, err := r.admit(target)
	if err != nil {
		return err
	}
	if r.finish != nil {
		r.finish()
	}
	r.finish = nextFinish
	return nil
}

func (r *nativeAdmitCOWDecoderReceipt) ResizeWork(target uint64, w *iterator.OrdinalScanWork) (bool, error) {
	if w == nil {
		return false, memtable.ErrCOWCapacity
	}
	if !w.Reserve(1, memtable.COWRetentionAcquireWorkBytes()) {
		return false, nil
	}
	if err := r.Resize(target); err != nil {
		return false, err
	}
	return true, nil
}

func readNativeSnapshotLeafWithReceipt(snapshot *backenddb.Snapshot, limit uint64, admit func(uint64) (nativeCOWDecoderReceipt, func(), error), ptr page.LeafLogPtr, dst []byte, leaves backenddb.NativeMaintenanceLeafReader) ([]byte, error) {
	f, _, err := snapshot.PinnedValueLogSegment(ptr.ValuePtr().FileID)
	if err != nil {
		return nil, err
	}
	shape, err := f.InspectCOWLeafRecord(ptr.ValuePtr(), valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit})
	if err != nil {
		return nil, err
	}
	var sizes valuelog.COWDecoderAllocationSizes
	if shape.Compressed {
		if shape.DictID != 0 {
			if leaves != nil {
				return leaves.ReadNativeMaintenanceDictionaryLeaf(snapshot, ptr, shape, dst)
			}
			return nil, valuelog.ErrCOWReadUnsupported
		}
		sizes, err = nativeCOWDecoderRetentionSizes(shape)
		if err != nil {
			return nil, err
		}
	}
	charge, err := nativeCOWDecoderCharge(sizes, shape.PayloadBytes(), shape.RawBytes, 0)
	if err != nil {
		return nil, err
	}
	receipt, finish, err := admit(charge)
	if err != nil {
		return nil, err
	}
	input, raw := make([]byte, shape.PayloadBytes()), make([]byte, shape.RawBytes)
	var decoder interface {
		Decode(valuelog.FrameHeader, []byte, []byte) ([]byte, error)
		Close()
	}
	var decode valuelog.COWDecodeFunc
	defer func() {
		if decoder != nil {
			decoder.Close()
			decoder = nil
		}
		decode = nil
		input, raw = nil, nil
		finish()
	}()
	if shape.Compressed {
		decoder, err = newNativeCOWDecoder(shape, sizes, receipt, charge)
		if err != nil {
			return nil, err
		}
		decode = decoder.Decode
	}
	return f.ReadCOWLeafPage(ptr.ValuePtr(), shape, input, raw, dst, decode)
}

func nativeCOWDecoderRetentionSizes(shape valuelog.COWRecordShape) (valuelog.COWDecoderAllocationSizes, error) {
	if shape.DictID != 0 {
		return valuelog.COWDecoderAllocationSizes{}, valuelog.ErrCOWReadUnsupported
	}
	switch shape.Codec {
	case valuelog.BlockCodecSnappy, valuelog.BlockCodecLZ4, valuelog.BlockCodecMinLZ:
		return valuelog.COWBlockDecoderRetentionSizes(shape.Codec, shape.RawBytes, shape.PayloadBytes())
	case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
		return valuelog.COWBoundedDecoderRetentionSizes(shape.RawBytes, shape.PayloadBytes(), valuelog.COWZSTDWindowCap(shape.RawBytes))
	default:
		return valuelog.COWDecoderAllocationSizes{}, valuelog.ErrCOWReadUnsupported
	}
}

func nativeCOWDecoderCharge(sizes valuelog.COWDecoderAllocationSizes, payloadBytes, rawBytes, valueBytes uint64) (uint64, error) {
	charge := uint64(0)
	parts := [6]uint64{payloadBytes, rawBytes, valueBytes, sizes.OwnerWrapper, sizes.DefinitionCopy, sizes.SequenceBacking}
	for _, bytes := range parts {
		if bytes == 0 {
			continue
		}
		part := memtable.COWAllocationCharge(bytes)
		if part > ^uint64(0)-charge {
			return 0, memtable.ErrCOWCapacity
		}
		charge += part
	}
	if sizes.FixedAllocationCount > 0 && sizes.FixedAllocationBytes > 0 {
		fixedOne := memtable.COWAllocationCharge(sizes.FixedAllocationBytes)
		count := uint64(sizes.FixedAllocationCount)
		if fixedOne > 0 && count > (^uint64(0)-charge)/fixedOne {
			return 0, memtable.ErrCOWCapacity
		}
		charge += count * fixedOne
	}
	return charge, nil
}

func newNativeCOWDecoder(shape valuelog.COWRecordShape, sizes valuelog.COWDecoderAllocationSizes, receipt nativeCOWDecoderReceipt, base uint64) (interface {
	Decode(valuelog.FrameHeader, []byte, []byte) ([]byte, error)
	Close()
}, error) {
	admit := func(actual valuelog.COWDecoderAllocationSizes) error {
		if actual != sizes {
			return memtable.ErrCOWCapacity
		}
		return nil
	}
	switch shape.Codec {
	case valuelog.BlockCodecSnappy, valuelog.BlockCodecLZ4, valuelog.BlockCodecMinLZ:
		return valuelog.NewCOWBlockDecoder(shape.Codec, shape.RawBytes, shape.PayloadBytes(), admit)
	case valuelog.BlockCodecZSTD, valuelog.BlockCodecZSTDByteSplit4:
		return valuelog.NewCOWBoundedDecoder(0, nil, nil, shape.RawBytes, shape.PayloadBytes(), valuelog.COWZSTDWindowCap(shape.RawBytes), receipt, base)
	default:
		return nil, valuelog.ErrCOWReadUnsupported
	}
}

func (r *NativeJSONRead) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	// A visitor releases the read mutex while invoking user code. Its original
	// scope keeps the capture and containing receipt until that operation ends;
	// Close invalidates new reads now and the last visitor performs disposal.
	if r.visits != 0 {
		r.closing = true
		r.mu.Unlock()
		return nil
	}
	if r.failure != nil {
		err := r.failure
		r.mu.Unlock()
		return err
	}
	if r.capture == nil {
		r.mu.Unlock()
		return nil
	}
	r.domain = nativeDomainRead{}
	scratchLease := r.detachScratch()
	templateCacheLease := r.clearTemplateCacheFieldsLocked()
	r.meta = CollectionMeta{}
	r.database = nil
	metadataLease := r.metadataLease
	r.metadataLease = nil
	var err error
	r.collection = nil
	r.engine = nil
	privateEngine := r.privateEngine
	r.privateEngine = nil
	if r.borrowedCapture {
		if privateEngine != nil {
			err = finishPrivateNative(privateEngine.Release())
		}
	} else {
		err = closeNativeCatalog(r.capture, privateEngine)
	}
	r.failure = err
	r.capture = nil
	lease := r.lease
	r.lease = nil
	clearScratchVal := scratchLease == &r.scratchLeaseVal
	clearTemplateCacheVal := templateCacheLease == &r.templateCacheLeaseVal
	clearLeaseVal := lease == &r.leaseVal
	r.mu.Unlock()
	if scratchLease != nil {
		scratchLease.Close()
	}
	if templateCacheLease != nil {
		templateCacheLease.Close()
	}
	if metadataLease != nil {
		metadataLease.Close()
	}
	lease.Close()
	if clearScratchVal {
		r.scratchLeaseVal = memtable.COWExternalLease{}
	}
	if clearTemplateCacheVal {
		r.templateCacheLeaseVal = memtable.COWExternalLease{}
	}
	if clearLeaseVal {
		r.leaseVal = memtable.COWExternalLease{}
	}
	r = nil
	return err
}

// releasePooled closes r (if still open) and returns a single-owner pooled read
// handle to nativeJSONReadPool once no active visitors remain and disposal
// succeeded cleanly. Exported Close() never pools r; only internal single-owner
// lifecycles (such as CollectionReadView.Close after detaching v.nativeRead)
// may invoke releasePooled().
func (r *NativeJSONRead) releasePooled() error {
	if r == nil {
		return nil
	}
	err := r.Close()
	r.mu.Lock()
	if !r.pooled || r.visits != 0 || r.closing || r.capture != nil || r.failure != nil || err != nil {
		r.pooled = false
		r.mu.Unlock()
		return err
	}
	r.pooled = false
	r.mu.Unlock()
	*r = NativeJSONRead{}
	nativeJSONReadPool.Put(r)
	return nil
}

// nativeSortedBatchSubReader owns a private stack-local NativeJSONRead clone
// sharing the parent's pinned immutable capture/cut (protected by parent.visits)
// without sharing mutable r.mu, physicalScratch, or templateCache state.
type nativeSortedBatchSubReader struct {
	parent *NativeJSONRead
	child  NativeJSONRead
}

func (r *NativeJSONRead) initSortedBatchSubReader(dst *nativeSortedBatchSubReader) error {
	if r == nil || dst == nil {
		return backenddb.ErrClosed
	}
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return backenddb.ErrClosed
	}
	r.visits++
	dst.parent = r
	dst.child.meta = r.meta
	dst.child.database = r.database
	dst.child.capture = r.capture
	dst.child.borrowedCapture = true
	dst.child.domain = r.domain
	dst.child.collection = r.collection
	dst.child.engine = r.engine
	dst.child.oneShot = true
	r.mu.Unlock()
	return nil
}

func (s *nativeSortedBatchSubReader) release() error {
	parent := s.parent
	if parent == nil {
		return nil
	}
	s.parent = nil
	s.child.domain = nativeDomainRead{}
	scratchLease := s.child.detachScratch()
	templateCacheLease := s.child.clearTemplateCacheFieldsLocked()
	clearTemplateCacheVal := templateCacheLease == &s.child.templateCacheLeaseVal
	s.child.meta = CollectionMeta{}
	s.child.database = nil
	s.child.collection = nil
	s.child.engine = nil
	s.child.capture = nil
	if scratchLease != nil {
		scratchLease.Close()
	}
	if templateCacheLease != nil {
		templateCacheLease.Close()
	}
	if clearTemplateCacheVal {
		s.child.templateCacheLeaseVal = memtable.COWExternalLease{}
	}
	s.child.scratch = nil
	s.child.scratchLease = nil
	s.child.scratchPooled = false
	s.child.scratchLeaseVal = memtable.COWExternalLease{}
	s.child.borrowedCapture = false
	s.child.oneShot = false

	parent.mu.Lock()
	if parent.visits > 0 {
		parent.visits--
	}
	closeRequested := parent.closing && parent.visits == 0
	parent.mu.Unlock()
	if closeRequested {
		return parent.Close()
	}
	return nil
}

// VisitSortedBatch resolves ids (expected in monotonically non-decreasing byte
// order; out-of-order inputs safely reset cursors) against this pinned read cut.
// It uses a stack-allocated memtable.COWSortedBatchCursor on d.pending (preserving
// tombstone shadowing over d.baseRoot) and stateful outer-leaf pinning via
// SeekGEEntryWithFixedScratch + NativePhysicalLeafReader.NativeLeafPage
// (explicitly bypassing stateless single-key NativeEntryAtRoot).
//
// The doc slice passed to visit may alias dst (when non-nil) and is valid only
// until visit returns. Callers must NOT retain doc across callbacks.
func (r *NativeJSONRead) VisitSortedBatch(
	ids [][]byte,
	dst []byte,
	admitOutput func(uint64) error,
	visit func(idx int, id, doc []byte, format DocumentFormat, found bool) error,
) error {
	var sub nativeSortedBatchSubReader
	if err := r.initSortedBatchSubReader(&sub); err != nil {
		return err
	}
	released := false
	defer func() {
		if !released {
			_ = sub.release()
		}
	}()
	visitErr := sub.child.visitSortedBatchOnChild(ids, dst, admitOutput, true, visit)
	released = true
	return joinReleaseErr(visitErr, sub.release())
}

const maxSortedBatchReusedDstCap = 256 << 10

func (r *NativeJSONRead) visitSortedBatchOnChild(
	ids [][]byte,
	dst []byte,
	admitOutput func(uint64) error,
	usePendingCursor bool,
	visit func(idx int, id, doc []byte, format DocumentFormat, found bool) error,
) error {
	if len(ids) == 0 {
		return nil
	}
	format := r.meta.Options.DocumentFormat
	typed := nativeTypedMeta(r.meta)
	reconstruct := nativeColumnNeedsReconstruct(&r.meta)
	d := r.domain.domain
	if d == nil {
		for i, id := range ids {
			if err := visit(i, id, nil, format, false); err != nil {
				return err
			}
		}
		return nil
	}

	var (
		pendingCur    memtable.COWSortedBatchCursor
		pendingActive bool
		hasPending    = d.pending != nil && d.pending.Len() > 0
		capCurs       [4]memtable.COWSortedBatchCursor
		capSrcs       [4]*nativePendingSource
		capInited     [4]bool
		capCount      int
		capTail       *nativePendingSources
	)
	if hasPending && usePendingCursor {
		pendingCur.Init(d.pending)
		pendingActive = true
	}
	if d.captured != nil && usePendingCursor {
		s := d.captured
		for s != nil && capCount < len(capCurs) {
			if s.source != nil && s.source.bounds != nativePendingBoundsEmpty && s.source.root != nil {
				capSrcs[capCount] = s.source
				capCount++
			}
			s = s.older
		}
		capTail = s
	}

	var (
		scratch           *nativeDomainReadScratch
		leafBatchOn       bool
		reconstructRawBuf []byte
	)
	endLeafBatch := func() {
		if leafBatchOn && scratch != nil {
			scratch.successor.EndLeafBatch()
			leafBatchOn = false
		}
	}
	defer endLeafBatch()
	readLeaf := r.readLeaf
	useDst := dst != nil
	curDst := dst
	if useDst {
		curDst = dst[:0]
	}
	hasBase := r.domain.hasBase && d.baseRoot != 0
	hasCaptured := d.captured != nil
	physicalValInto, hasPhysicalValInto := r.capture.(nativePhysicalValueIntoReader)

	for i, id := range ids {
		if typed {
			endLeafBatch()
			if value, handled, err := r.pendingTypedValueLocked(id, typed, admitOutput); handled {
				if err != nil {
					if errors.Is(err, tree.ErrKeyNotFound) {
						if vErr := visit(i, id, nil, format, false); vErr != nil {
							return vErr
						}
						continue
					}
					return err
				}
				if value == nil {
					if vErr := visit(i, id, nil, format, false); vErr != nil {
						return vErr
					}
					continue
				}
				out := value
				if useDst {
					out = append(curDst[:0], value...)
					if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
						curDst = out[:0]
					}
				}
				if vErr := visit(i, id, out, format, true); vErr != nil {
					return vErr
				}
				continue
			}
		}

		var (
			entry    node.LeafEntry
			resolved bool
		)
		if hasPending {
			var (
				row memtable.COWRecord
				ok  bool
			)
			if pendingActive {
				row, ok = pendingCur.LookupRaw(id)
			} else {
				row, ok = d.pending.Get(id)
			}
			if ok {
				entry, resolved = nativeDomainRecordEntry(row), true
			}
		}
		if !resolved && hasCaptured {
			if usePendingCursor {
				for ci := 0; ci < capCount; ci++ {
					src := capSrcs[ci]
					if src.bounds == nativePendingBoundsRange {
						if string(id) < src.minKey || string(id) > src.maxKey {
							continue
						}
					}
					if !capInited[ci] {
						capCurs[ci].Init(src.root)
						capInited[ci] = true
					}
					if row, ok := capCurs[ci].LookupRaw(id); ok {
						entry, resolved = nativeDomainRecordEntry(row), true
						break
					}
				}
				if !resolved && capTail != nil {
					if row, ok := capTail.get(id); ok {
						entry, resolved = nativeDomainRecordEntry(row), true
					}
				}
			} else if row, ok := d.captured.get(id); ok {
				entry, resolved = nativeDomainRecordEntry(row), true
			}
		}
		if !resolved {
			if !hasBase {
				if vErr := visit(i, id, nil, format, false); vErr != nil {
					return vErr
				}
				continue
			}
			if scratch == nil {
				var sErr error
				scratch, sErr = r.physicalScratch()
				if sErr != nil {
					return sErr
				}
			}
			if !leafBatchOn {
				scratch.successor.BeginLeafBatch()
				leafBatchOn = true
			}
			cand, found, err := r.domain.base.SeekGEEntryWithFixedScratch(
				id, nil, scratch.key[:], scratch.leaf[:], &scratch.successor, readLeaf,
			)
			if err != nil {
				return err
			}
			if !found || !bytes.Equal(cand.Key, id) {
				if vErr := visit(i, id, nil, format, false); vErr != nil {
					return vErr
				}
				continue
			}
			entry = cand
		}

		if entry.Flags&node.FlagTombstone != 0 {
			if vErr := visit(i, id, nil, format, false); vErr != nil {
				return vErr
			}
			continue
		}

		var (
			out []byte
			err error
		)
		if entry.Flags&node.FlagPointer != 0 {
			if useDst && !reconstruct && hasPhysicalValInto {
				out, err = physicalValInto.NativeValueAtPointerInto(entry.ValuePtr, curDst[:0], admitOutput)
				if err == nil && cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
					curDst = out[:0]
				}
			} else if useDst && !reconstruct {
				var val []byte
				val, err = r.readValue(entry.ValuePtr, admitOutput)
				if err == nil {
					out = append(curDst[:0], val...)
					if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
						curDst = out[:0]
					}
				}
			} else {
				out, err = r.readValue(entry.ValuePtr, admitOutput)
			}
			if err != nil {
				return err
			}
			if reconstruct {
				endLeafBatch()
				out, err = r.reconstructColumnDocument(id, out)
				if err != nil {
					return err
				}
				if useDst {
					out = append(curDst[:0], out...)
					if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
						curDst = out[:0]
					}
				}
			}
		} else if reconstruct {
			endLeafBatch()
			if admitOutput != nil {
				if err := admitOutput(memtable.COWAllocationCharge(uint64(len(entry.Value)))); err != nil {
					return err
				}
			}
			// Detach inline outer-leaf bytes before reconstruction so nested
			// side-root reads (e.g., sourceReadRecordsV2) that reuse scratch.leaf
			// cannot overwrite entry.Value before reconstruction consumes it.
			reconstructRawBuf = append(reconstructRawBuf[:0], entry.Value...)
			if len(reconstructRawBuf) > 0 && cap(reconstructRawBuf) > maxSortedBatchReusedDstCap {
				raw := reconstructRawBuf
				reconstructRawBuf = nil
				out, err = r.reconstructColumnDocument(id, raw)
			} else {
				out, err = r.reconstructColumnDocument(id, reconstructRawBuf)
			}
			if err != nil {
				return err
			}
			if useDst {
				out = append(curDst[:0], out...)
				if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
					curDst = out[:0]
				}
			} else if len(out) > 0 && len(reconstructRawBuf) > 0 && &out[0] == &reconstructRawBuf[0] {
				out = bytes.Clone(out)
			}
		} else if useDst {
			if admitOutput != nil {
				if err := admitOutput(memtable.COWAllocationCharge(uint64(len(entry.Value)))); err != nil {
					return err
				}
			}
			out = append(curDst[:0], entry.Value...)
			if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
				curDst = out[:0]
			}
		} else {
			if admitOutput != nil {
				if err := admitOutput(memtable.COWAllocationCharge(uint64(len(entry.Value)))); err != nil {
					return err
				}
			}
			out = make([]byte, len(entry.Value))
			copy(out, entry.Value)
		}
		if vErr := visit(i, id, out, format, true); vErr != nil {
			return vErr
		}
	}
	return nil
}
