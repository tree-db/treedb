package collections

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
	"treedb.dev/internal/memtable"
	"treedb.dev/internal/node"
)

func nativeScanNeedsReconstruct(meta CollectionMeta, typed bool) bool {
	return typed && meta.Options.ColumnStore.RetainedPayload != ColumnRetainedPayloadFull
}

// Native scans retain one complete cut for traversal and document resolution.
// The original native owner has no mutable buffered writes to flush.
func (c *Collection) nativeScanDocuments(afterID []byte, maxDocuments int, documents bool, fn func(DocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	return c.nativeScanDocumentsWithAccess(afterID, maxDocuments, documents, c.privateStagingLease != nil, nil, fn)
}

func (c *Collection) nativeScanDocumentsWithAccess(afterID []byte, maxDocuments int, documents, allowRequiresRLS bool, rlsCtx *scanRLSContext, fn func(DocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	if c.manager.isClosing() {
		return false, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, allowRequiresRLS)
	if err != nil {
		if errors.Is(err, ErrRLSMissingPrincipal) {
			return false, ErrRLSMissingPrincipal
		}
		return false, err
	}
	defer func() { resultErr = joinErrors(resultErr, read.Close()) }()
	if rlsCtx != nil {
		if rlsCtx.explicitBypass || c.privateStagingLease != nil {
			rlsCtx.bypass = true
		} else {
			p, policy, bypass, rlsErr := c.resolveRLSPrincipalForMeta(rlsCtx.ctx, read.meta)
			if rlsErr != nil {
				return false, rlsErr
			}
			rlsCtx.p = p
			rlsCtx.policy = policy
			rlsCtx.bypass = bypass
		}
		if rlsCtx.bypass || !rlsCtx.policy.Enabled {
			return read.scanDocuments(afterID, maxDocuments, documents, func(rec DocumentRecord) (bool, error) {
				if err := rlsCtx.ctx.Err(); err != nil {
					return false, err
				}
				return fn(rec)
			})
		}
		rlsCtx.docFormat = normalizedDocumentFormat(read.meta.Options.DocumentFormat)
		if rlsCtx.docFormat == DocumentFormatTemplateV1 {
			rlsCtx.mat = &StoredDocumentJSONMaterializer{
				documentFormat:      DocumentFormatTemplateV1,
				columnReconstructed: columnStoreCanReconstructDocument(read.meta),
				nativeRead:          read,
				ownsNativeRead:      false,
			}
		}
		_, scanErr := read.scanDocuments(afterID, maxCollectionInt, documents, func(rec DocumentRecord) (bool, error) {
			if err := rlsCtx.ctx.Err(); err != nil {
				return false, err
			}
			allowed, checkErr := c.checkRLSReadWithMaterializer(
				rlsCtx.ctx,
				rlsCtx.p,
				rlsCtx.policy,
				rlsCtx.docFormat,
				rec.Document,
				rlsCtx.mat,
				&rlsCtx.rlsScratch,
			)
			if checkErr != nil {
				return false, checkErr
			}
			if !allowed {
				return true, nil
			}
			if rlsCtx.emitted >= rlsCtx.maxDocuments {
				rlsCtx.truncated = true
				return false, nil
			}
			rlsCtx.emitted++
			return fn(rec)
		})
		return rlsCtx.truncated, scanErr
	}
	if !allowRequiresRLS && c.RLSEnabled() {
		return false, ErrRLSMissingPrincipal
	}
	return read.scanDocuments(afterID, maxDocuments, documents, fn)
}

func (r *NativeJSONRead) scanDocuments(afterID []byte, maxDocuments int, documents bool, fn func(DocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return false, backenddb.ErrClosed
	}
	r.visits++
	defer func() {
		r.visits--
		closeRequested := r.closing && r.visits == 0
		r.mu.Unlock()
		if closeRequested {
			resultErr = joinErrors(resultErr, r.Close())
		}
	}()
	if r.domain.domain == nil {
		return false, nil
	}
	if len(afterID) > page.PageSize {
		return false, memtable.ErrCOWCapacity
	}
	charge := memtable.COWAllocationCharge(page.PageSize+1) + memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{}))) + memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0))))
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return false, err
	}
	operation := func() (truncated bool, operationErr error) {
		cursor := make([]byte, page.PageSize+1)
		var start []byte
		if len(afterID) != 0 {
			n := copy(cursor, afterID)
			cursor[n] = 0
			start = cursor[:n+1]
		}
		physical := nativeDomainCursor{read: r.domain}
		defer func() {
			operationErr = joinErrors(operationErr, physical.close())
			cursor, start = nil, nil
		}()
		admit := func(n uint64) error {
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + n); err != nil {
				return err
			}
			charge += n
			return nil
		}
		// The physical projection retains this method value; its two-word
		// cohort was admitted alongside the cursor, as for native text scans.
		readLeaf := r.cursorReadLeaf()
		typed := nativeTypedMeta(r.meta)
		reconstruct := nativeScanNeedsReconstruct(r.meta, typed)
		scanned := 0
		forward := false
		for {
			if r.closing || r.capture == nil || r.failure != nil {
				return false, backenddb.ErrClosed
			}
			entry, found, err := physical.read.seekWithCursor(start, nil, nil, readLeaf, false, nil, &physical, forward, admit)
			if err != nil || !found {
				return false, err
			}
			if entry.Flags&node.FlagTombstone == 0 && scanned == maxDocuments {
				return true, nil
			}
			if len(entry.Key) >= len(cursor) {
				return false, memtable.ErrCOWCapacity
			}
			n := copy(cursor, entry.Key)
			cursor[n] = 0
			start = cursor[:n+1]
			forward = true
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			record := DocumentRecord{ID: bytes.Clone(entry.Key)}
			if documents {
				var handled bool
				record.Document, handled, err = r.pendingTypedValueLocked(record.ID, typed, nil)
				if !handled {
					record.Document, err = r.materializeEntryLocked(record.ID, entry, false, nil, reconstruct)
				}
			}
			entry = node.LeafEntry{}
			if err != nil {
				return false, err
			}
			scanned++
			// The selected entry is materialized before unlock. The callback
			// owns both outputs; reentrant Get/scan/Close can reuse read scratch
			// without changing the cursor's independently owned physical page.
			next, err := func() (bool, error) {
				r.mu.Unlock()
				defer r.mu.Lock()
				return fn(record)
			}()
			record = DocumentRecord{}
			if err != nil || !next {
				return false, err
			}
		}
	}
	truncated, resultErr = operation()
	operation = nil // detach cursor/start aliases before the original refund
	lease.Close()
	return truncated, resultErr
}

// nativeScanBorrowedDocuments scans primary records on one captured cut without
// per-row key/value cloning. The callback runs while r.mu is held and must not
// mutate or retain the borrowed slices or reenter Collection.
func (c *Collection) nativeScanBorrowedDocuments(afterID []byte, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	return c.nativeScanBorrowedDocumentsWithAccess(afterID, maxDocuments, c.privateStagingLease != nil, fn)
}

func (c *Collection) nativeScanBorrowedDocumentsWithAccess(afterID []byte, maxDocuments int, allowRequiresRLS bool, fn func(BorrowedDocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	if maxDocuments <= 0 {
		return false, errors.New("collections: max documents must be positive")
	}
	if fn == nil {
		return false, errors.New("collections: scan callback is nil")
	}
	if c.manager.isClosing() {
		return false, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, allowRequiresRLS)
	if err != nil {
		if errors.Is(err, ErrRLSMissingPrincipal) {
			return false, ErrRLSMissingPrincipal
		}
		return false, err
	}
	defer func() { resultErr = joinErrors(resultErr, read.Close()) }()
	if !allowRequiresRLS && c.RLSEnabled() {
		return false, ErrRLSMissingPrincipal
	}
	return read.scanBorrowedDocuments(afterID, maxDocuments, fn)
}

type nativeBorrowedScanCallback struct {
	id   []byte
	next bool
	fn   func(BorrowedDocumentRecord) (bool, error)
	call func([]byte) error
}

var nativeBorrowedScanCallbackPool = sync.Pool{
	New: func() any {
		cb := new(nativeBorrowedScanCallback)
		cb.call = cb.invoke
		return cb
	},
}

func (cb *nativeBorrowedScanCallback) invoke(val []byte) error {
	var err error
	cb.next, err = cb.fn(BorrowedDocumentRecord{ID: cb.id, Document: val})
	return err
}

// lazyGroupedScanCursor lazily opens a NativeGroupedValueCursor on the first
// grouped value-log pointer so inline/ungrouped scans never reserve cursor
// COWBudget, and releases+disables the cursor on ErrCOWCapacity so fallback
// reads and scratch resizes reclaim the cursor's full COWBudget headroom.
type lazyGroupedScanCursor struct {
	opener   nativePhysicalGroupedValueCursorOpener
	cursor   backenddb.NativeGroupedValueCursor
	disabled bool
}

func (c *lazyGroupedScanCursor) borrow(ptr page.ValuePtr) ([]byte, bool, error) {
	if c.disabled || c.opener == nil || !page.ValuePtrIsGrouped(ptr) {
		return nil, false, nil
	}
	if c.cursor == nil {
		c.cursor = c.opener.OpenNativeGroupedValueCursor()
		if c.cursor == nil {
			c.disabled = true
			return nil, false, nil
		}
	}
	return c.cursor.BorrowGroupedValue(ptr)
}

func (c *lazyGroupedScanCursor) releaseAndDisable() bool {
	c.disabled = true
	if c.cursor == nil {
		return false
	}
	c.cursor.Close()
	c.cursor = nil
	return true
}

func (c *lazyGroupedScanCursor) close() {
	if c.cursor != nil {
		c.cursor.Close()
		c.cursor = nil
	}
	c.disabled = true
}

func (r *NativeJSONRead) scanBorrowedDocuments(afterID []byte, maxDocuments int, fn func(BorrowedDocumentRecord) (bool, error)) (truncated bool, resultErr error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		return false, backenddb.ErrClosed
	}
	if r.domain.domain == nil {
		return false, nil
	}
	if len(afterID) > page.PageSize {
		return false, memtable.ErrCOWCapacity
	}
	const initialValueScratchCap = 512
	valueScratchCharge := memtable.COWAllocationCharge(initialValueScratchCap)
	charge := memtable.COWAllocationCharge(page.PageSize+1) +
		memtable.COWAllocationCharge(uint64(unsafe.Sizeof(nativeDomainCursor{}))) +
		memtable.COWAllocationCharge(2*uint64(unsafe.Sizeof(uintptr(0)))) +
		valueScratchCharge
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(charge)
	if err != nil {
		return false, err
	}
	operation := func() (truncated bool, operationErr error) {
		cursor := make([]byte, page.PageSize+1)
		valueScratch := make([]byte, 0, initialValueScratchCap)
		var start []byte
		if len(afterID) != 0 {
			n := copy(cursor, afterID)
			cursor[n] = 0
			start = cursor[:n+1]
		}
		physical := nativeDomainCursor{read: r.domain}
		defer func() {
			operationErr = joinErrors(operationErr, physical.close())
			cursor, start, valueScratch = nil, nil, nil
		}()
		var groupedCursor lazyGroupedScanCursor
		defer groupedCursor.close()
		admit := func(n uint64) error {
			if n > ^uint64(0)-charge {
				return memtable.ErrCOWCapacity
			}
			if err := lease.Resize(charge + n); err != nil {
				if errors.Is(err, memtable.ErrCOWCapacity) && groupedCursor.releaseAndDisable() {
					err = lease.Resize(charge + n)
				}
				if err != nil {
					return err
				}
			}
			charge += n
			return nil
		}
		readLeaf := r.cursorReadLeaf()
		typed := nativeTypedMeta(r.meta)
		reconstruct := nativeScanNeedsReconstruct(r.meta, typed)
		physicalValInto, hasValInto := r.capture.(nativePhysicalValueIntoReader)
		physicalValCursorOpener, hasValCursor := r.capture.(nativePhysicalGroupedValueCursorOpener)
		if hasValCursor && !reconstruct {
			groupedCursor.opener = physicalValCursorOpener
		}
		physicalValBorrowed, hasValBorrowed := r.capture.(nativePhysicalValueBorrowedReader)
		var borrowedCB *nativeBorrowedScanCallback
		if !hasValCursor && hasValBorrowed && !reconstruct {
			borrowedCB = nativeBorrowedScanCallbackPool.Get().(*nativeBorrowedScanCallback)
			borrowedCB.fn = fn
			defer func() {
				borrowedCB.id = nil
				borrowedCB.fn = nil
				borrowedCB.next = false
				nativeBorrowedScanCallbackPool.Put(borrowedCB)
			}()
		}
		scanned := 0
		forward := false
		for {
			if r.closing || r.capture == nil || r.failure != nil {
				return false, backenddb.ErrClosed
			}
			entry, found, err := physical.read.seekWithCursor(start, nil, nil, readLeaf, false, nil, &physical, forward, admit)
			if err != nil || !found {
				return false, err
			}
			if entry.Flags&node.FlagTombstone == 0 && scanned == maxDocuments {
				return true, nil
			}
			if len(entry.Key) >= len(cursor) {
				return false, memtable.ErrCOWCapacity
			}
			n := copy(cursor, entry.Key)
			cursor[n] = 0
			start = cursor[:n+1]
			forward = true
			if entry.Flags&node.FlagTombstone != 0 {
				continue
			}
			id := cursor[:n]
			var doc []byte
			var handled bool
			doc, handled, err = r.pendingTypedValueLocked(id, typed, nil)
			if err != nil {
				return false, err
			}
			if !handled {
				if !reconstruct {
					if entry.Flags&node.FlagPointer != 0 {
						borrowedOK := false
						if groupedCursor.opener != nil && page.ValuePtrIsGrouped(entry.ValuePtr) {
							var val []byte
							val, borrowedOK, err = groupedCursor.borrow(entry.ValuePtr)
							if err != nil {
								return false, err
							}
							if borrowedOK {
								doc = val
							}
						} else if borrowedCB != nil && page.ValuePtrIsGrouped(entry.ValuePtr) {
							borrowedCB.id = id
							borrowedCB.next = false
							borrowedHandled, err := physicalValBorrowed.NativeValueAtPointerBorrowed(entry.ValuePtr, borrowedCB.call)
							borrowedCB.id = nil
							if err != nil {
								return false, err
							}
							if borrowedHandled {
								entry = node.LeafEntry{}
								scanned++
								if !borrowedCB.next {
									return false, nil
								}
								continue
							}
						}
						if !borrowedOK {
							if hasValInto {
								var val []byte
								val, err = physicalValInto.NativeValueAtPointerInto(entry.ValuePtr, valueScratch[:0], nil)
								if errors.Is(err, memtable.ErrCOWCapacity) && groupedCursor.releaseAndDisable() {
									val, err = physicalValInto.NativeValueAtPointerInto(entry.ValuePtr, valueScratch[:0], nil)
								}
								if err != nil {
									return false, err
								}
								if newCharge := memtable.COWAllocationCharge(uint64(cap(val))); newCharge > valueScratchCharge {
									if err := admit(newCharge - valueScratchCharge); err != nil {
										return false, err
									}
									valueScratchCharge = newCharge
								}
								valueScratch = val
								doc = val
							} else {
								doc, err = r.readValue(entry.ValuePtr, nil)
								if errors.Is(err, memtable.ErrCOWCapacity) && groupedCursor.releaseAndDisable() {
									doc, err = r.readValue(entry.ValuePtr, nil)
								}
								if err != nil {
									return false, err
								}
							}
						}
					} else {
						doc = entry.Value
					}
				} else {
					doc, err = r.materializeEntryLocked(id, entry, false, nil, true)
					if err != nil {
						return false, err
					}
				}
			}
			entry = node.LeafEntry{}
			scanned++
			next, err := fn(BorrowedDocumentRecord{ID: id, Document: doc})
			doc = nil
			if err != nil || !next {
				return false, err
			}
		}
	}
	truncated, resultErr = operation()
	operation = nil // detach cursor/start/valueScratch aliases before refund
	lease.Close()
	return truncated, resultErr
}

func (c *Collection) nativeScanDocumentIDsPhysical(maxEntries int, fn func([]byte) (bool, error)) (inspected int, truncated bool, resultErr error) {
	if maxEntries < 0 {
		return 0, false, errors.New("collections: max physical entries must not be negative")
	}
	if fn == nil {
		return 0, false, errors.New("collections: scan callback is nil")
	}
	if c.manager.isClosing() {
		return 0, false, backenddb.ErrClosed
	}
	read, err := c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, c.privateStagingLease != nil)
	if err != nil {
		if errors.Is(err, ErrRLSMissingPrincipal) {
			return 0, false, ErrRLSMissingPrincipal
		}
		return 0, false, err
	}
	defer func() { resultErr = joinErrors(resultErr, read.Close()) }()
	if c.privateStagingLease == nil && c.RLSEnabled() {
		return 0, false, ErrRLSMissingPrincipal
	}
	return read.scanDocumentIDsPhysical(maxEntries, fn)
}

func (r *NativeJSONRead) scanDocumentIDsPhysical(maxEntries int, fn func([]byte) (bool, error)) (inspected int, truncated bool, resultErr error) {
	r.mu.Lock()
	if r.capture == nil || r.failure != nil || r.closing || r.visits == ^uint32(0) {
		r.mu.Unlock()
		return 0, false, backenddb.ErrClosed
	}
	r.visits++
	defer func() {
		r.visits--
		closeRequested := r.closing && r.visits == 0
		r.mu.Unlock()
		if closeRequested {
			resultErr = joinErrors(resultErr, r.Close())
		}
	}()
	if r.domain.domain == nil {
		return 0, false, nil // exact captured metadata proves no primary sources
	}
	if maxEntries == 0 {
		return 0, true, nil
	}
	scratch, err := r.physicalScratch()
	if err != nil {
		return 0, false, err
	}
	lease, err := r.capture.NativeAllocator().AdmitNativeBytes(memtable.COWAllocationCharge(page.PageSize + 1))
	if err != nil {
		return 0, false, err
	}
	cursor := make([]byte, page.PageSize+1)
	var start []byte
	defer func() {
		clear(cursor)
		cursor, start = nil, nil
		lease.Close()
	}()
	inspect := func() error {
		if inspected == maxEntries {
			return errCollectionIndexScanWorkCap
		}
		inspected++
		return nil
	}
	for {
		if r.closing || r.failure != nil {
			return inspected, false, backenddb.ErrClosed
		}
		// Charge before every source probe, including tombstones, shadowed
		// candidates and exhausted sources. A partially probed merge never
		// reaches fn, and no further source work runs after the cap.
		entry, found, err := r.domain.seek(start, nil, scratch, r.readLeaf, false, inspect)
		if errors.Is(err, errCollectionIndexScanWorkCap) {
			return inspected, true, nil
		}
		if err != nil || !found {
			return inspected, false, err
		}
		if len(entry.Key) >= len(cursor) {
			return inspected, false, memtable.ErrCOWCapacity
		}
		n := copy(cursor, entry.Key)
		cursor[n] = 0
		start = cursor[:n+1]
		if entry.Flags&node.FlagTombstone != 0 {
			continue
		}
		id := bytes.Clone(entry.Key)
		entry = node.LeafEntry{}
		next, err := func() (bool, error) {
			r.mu.Unlock()
			defer r.mu.Lock()
			return fn(id)
		}()
		id = nil
		if err != nil || !next {
			return inspected, false, err
		}
	}
}

// These receipt families require column publication, whose metadata survives
// index removal. Only an exact captured non-column schema proves absence; native
// typed roles remain unsupported here rather than silently losing receipts.
func (c *Collection) nativeNoColumnLogicalState(ctx context.Context) (resultErr error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if c.manager.isClosing() {
		return backenddb.ErrClosed
	}
	read, err := c.nativeJSON.captureWithPrivateLeaseAndRLS(c.name, c.privateStagingLease, c.privateStagingLease != nil || c.RLSEnabled())
	if err != nil {
		return err
	}
	defer func() { resultErr = joinErrors(resultErr, read.Close()) }()
	if columnStoreWriteEnabled(read.meta) {
		return backenddb.ErrNativeSemanticUnsupported
	}
	return nil
}
