package caching

import (
	"bytes"
	"errors"
	"math/bits"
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

// nativeEntryAtRoot shares only physical decoding/traversal, never logical
// visibility. The caller's original cut retains this basis through copy-out.
func (b *cowBackendBasis) nativeEntryAtRoot(cache *cowCache, provider cowDictionaryReadProvider, root uint64, key []byte, copyValue bool) (node.LeafEntry, error) {
	return b.nativeEntryAtRootInto(cache, provider, root, key, copyValue, nil, false)
}

func (b *cowBackendBasis) nativeEntryAtRootAdmitted(cache *cowCache, provider cowDictionaryReadProvider, root uint64, key []byte, admitOutput func(uint64) error) (node.LeafEntry, error) {
	return b.nativeEntryAtRootWithAdmit(cache, provider, root, key, true, nil, false, 0, admitOutput)
}

func (b *cowBackendBasis) nativeEntryAtRootBounded(cache *cowCache, provider cowDictionaryReadProvider, root uint64, key []byte, maxInlineBytes uint64) (node.LeafEntry, error) {
	return b.nativeEntryAtRootWithAdmit(cache, provider, root, key, true, nil, false, maxInlineBytes, nil)
}

func (b *cowBackendBasis) nativeEntryAtRootInto(cache *cowCache, provider cowDictionaryReadProvider, root uint64, key []byte, copyValue bool, dst []byte, useDst bool) (node.LeafEntry, error) {
	return b.nativeEntryAtRootWithAdmit(cache, provider, root, key, copyValue, dst, useDst, 0, nil)
}

func (b *cowBackendBasis) nativeEntryAtRootWithAdmit(cache *cowCache, provider cowDictionaryReadProvider, root uint64, key []byte, copyValue bool, dst []byte, useDst bool, maxInlineBytes uint64, admitOutput func(uint64) error) (node.LeafEntry, error) {
	limit := cache.budget.Limits().MaxInFlightBytes
	limits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
	if mu, owner, ok := b.tryLockReadLane(cowReadKeyHash(key)); ok {
		defer mu.Unlock()
		fresh := *owner == nil
		w, err := b.workspaceLockedWithCache(owner, cache, cache.budget, limits)
		if err != nil {
			return node.LeafEntry{}, err
		}
		entry, err := b.readNativeEntryWithWorkspaceAdmitted(cache, w, provider, root, key, copyValue, dst, useDst, maxInlineBytes, admitOutput)
		if err != nil && fresh && *owner == w && w.point == nil && len(w.codecs) == 0 && w.allocations == nil {
			*owner = nil
			w.close()
		}
		return entry, err
	}
	// All basis read lanes are busy: admit a bounded per-call temporary
	// workspace so concurrent readers never serialize.
	w, err := admitCOWReadWorkspaceReclaim(cache, cache.budget, limits)
	if err != nil {
		return node.LeafEntry{}, err
	}
	w.basis = b.snapshot
	defer w.close()
	return b.readNativeEntryWithWorkspaceAdmitted(cache, w, provider, root, key, copyValue, dst, useDst, maxInlineBytes, admitOutput)
}

func (b *cowBackendBasis) readNativeEntryWithWorkspace(cache *cowCache, w *cowReadWorkspace, provider cowDictionaryReadProvider, root uint64, key []byte, copyValue bool, dst []byte, useDst bool) (node.LeafEntry, error) {
	return b.readNativeEntryWithWorkspaceAdmitted(cache, w, provider, root, key, copyValue, dst, useDst, 0, nil)
}

func (w *cowReadWorkspace) cachedLeafReadScratch() []byte {
	if w == nil {
		return nil
	}
	if len(w.codecs) > 0 && w.codecs[0] != nil && cap(w.codecs[0].input) > 0 {
		return w.codecs[0].input[:cap(w.codecs[0].input)]
	}
	if cap(w.input) > 0 {
		return w.input[:cap(w.input)]
	}
	return nil
}

func (b *cowBackendBasis) readNativeEntryWithWorkspaceAdmitted(cache *cowCache, w *cowReadWorkspace, provider cowDictionaryReadProvider, root uint64, key []byte, copyValue bool, dst []byte, useDst bool, maxInlineBytes uint64, admitOutput func(uint64) error) (node.LeafEntry, error) {
	point, err := w.pointScratch()
	if err != nil {
		return node.LeafEntry{}, err
	}
	var independent *cowCacheDictionaryRead
	if provider != nil {
		independent = &cowCacheDictionaryRead{provider: provider, cache: cache}
	}
	point.leafGen++
	var out node.LeafEntry
	// Borrow verified cached leaf pages under a read lock (zero-copy, zero-pread)
	// with a single snapshot read pin while preserving dictionary capability,
	// COWReadLimits, and leafPageCache accounting; any miss or policy mismatch
	// falls back to full inspection.
	err = b.snapshot.GetEntryExactAtRootWithPinnedCOWLeafView(
		root, key, point.key[:], point.leaf[:], w.cachedLeafReadScratch(), w.limits,
		func(shape valuelog.COWRecordShape) bool {
			if shape.DictID != 0 && (independent == nil || independent.provider == nil || independent.cache != cache) {
				return false
			}
			if shape.Compressed && shape.DictID == 0 && !isSupportedNativeBlockCodec(shape.Codec) {
				return false
			}
			return true
		},
		func(ptr page.LeafLogPtr, leafDst []byte, record backenddb.PinnedCOWLeafRead) ([]byte, tree.LeafLogPageReadState, error) {
			return readInspectedPhysicalLeaf(cache, w, ptr, leafDst, true, true, independent, &record)
		},
		func(entry node.LeafEntry) error {
			// End every page alias before unlocking. Caller input and returned output are
			// independent of the admitted workspace; pointer values retain no page bytes.
			entry.Key = nil
			value := entry.Value
			entry.Value = nil
			if copyValue && entry.Flags&(node.FlagPointer|node.FlagTombstone) == 0 {
				if maxInlineBytes > 0 && uint64(len(value)) > maxInlineBytes {
					return valuelog.ErrCOWReadCapacity
				}
				if useDst {
					entry.Value = append(dst[:0], value...)
				} else {
					if admitOutput != nil {
						if err := admitOutput(memtable.COWAllocationCharge(uint64(len(value)))); err != nil {
							return err
						}
					}
					entry.Value = make([]byte, len(value))
					copy(entry.Value, value)
				}
			}
			out = entry
			return nil
		},
	)
	if err != nil {
		return node.LeafEntry{}, err
	}
	return out, nil
}

func (c *cowReadCut) NativeEntryAtRoot(root uint64, key []byte, copyValue bool) (node.LeafEntry, error) {
	if c == nil || c.basis == nil || c.cache == nil {
		return node.LeafEntry{}, backenddb.ErrClosed
	}
	return c.basis.nativeEntryAtRoot(c.cache, c.dictionaryProvider(), root, key, copyValue)
}

func (c *cowReadCut) NativeEntryAtRootInto(root uint64, key, dst []byte) (node.LeafEntry, error) {
	if c == nil || c.basis == nil || c.cache == nil {
		return node.LeafEntry{}, backenddb.ErrClosed
	}
	return c.basis.nativeEntryAtRootInto(c.cache, c.dictionaryProvider(), root, key, true, dst, dst != nil)
}

func (c *cowReadCut) NativeEntryAtRootBounded(root uint64, key []byte, maxInlineBytes uint64) (node.LeafEntry, error) {
	if c == nil || c.basis == nil || c.cache == nil {
		return node.LeafEntry{}, backenddb.ErrClosed
	}
	return c.basis.nativeEntryAtRootBounded(c.cache, c.dictionaryProvider(), root, key, maxInlineBytes)
}

func (c *cowReadCut) NativeValueAtPointer(ptr page.ValuePtr, admitOutput func(uint64) error) ([]byte, error) {
	if c == nil || c.basis == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.basis.nativeValueAtPointer(c.cache, c.dictionaryProvider(), ptr, admitOutput)
}

func (c *cowReadCut) NativeValueAtPointerInto(ptr page.ValuePtr, dst []byte, admitOutput func(uint64) error) ([]byte, error) {
	if c == nil || c.basis == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.basis.nativeValueAtPointerInto(c.cache, c.dictionaryProvider(), ptr, dst, dst != nil, admitOutput)
}

func (c *cowReadCut) NativeValueAtPointerBounded(ptr page.ValuePtr, maxValueBytes uint64, admitOutput func(uint64) error) ([]byte, error) {
	if c == nil || c.basis == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.basis.nativeValueAtPointerWithMaxValueBytes(c.cache, c.dictionaryProvider(), ptr, maxValueBytes, nil, false, admitOutput)
}

func (c *cowReadCut) NativeValueAtPointerBorrowed(ptr page.ValuePtr, fn func([]byte) error) (bool, error) {
	if c == nil || c.basis == nil || c.cache == nil {
		return false, backenddb.ErrClosed
	}
	return c.basis.nativeValueAtPointerBorrowed(c.cache, c.dictionaryProvider(), ptr, fn)
}

func (c *cowReadCut) OpenNativeGroupedValueCursor() backenddb.NativeGroupedValueCursor {
	if c == nil || c.basis == nil || c.cache == nil {
		return nil
	}
	return openCOWGroupedValueCursor(c.basis, c.cache, c.dictionaryProvider())
}

func (c *NativeSemanticCapture) NativeEntryAtRoot(root uint64, key []byte, copyValue bool) (node.LeafEntry, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return node.LeafEntry{}, backenddb.ErrClosed
	}
	return c.cut.basis.nativeEntryAtRoot(c.cache, c.dictionary, root, key, copyValue)
}

func (c *NativeSemanticCapture) NativeEntryAtRootAdmitted(root uint64, key []byte, admitOutput func(uint64) error) (node.LeafEntry, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return node.LeafEntry{}, backenddb.ErrClosed
	}
	return c.cut.basis.nativeEntryAtRootAdmitted(c.cache, c.dictionary, root, key, admitOutput)
}

func (c *NativeSemanticCapture) NativeEntryAtRootInto(root uint64, key, dst []byte) (node.LeafEntry, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return node.LeafEntry{}, backenddb.ErrClosed
	}
	return c.cut.basis.nativeEntryAtRootInto(c.cache, c.dictionary, root, key, true, dst, dst != nil)
}

func (c *NativeSemanticCapture) NativeEntryAtRootBounded(root uint64, key []byte, maxInlineBytes uint64) (node.LeafEntry, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return node.LeafEntry{}, backenddb.ErrClosed
	}
	return c.cut.basis.nativeEntryAtRootBounded(c.cache, c.dictionary, root, key, maxInlineBytes)
}

func (tx *nativeConditionalTxn) NativeEntryAtRoot(root uint64, key []byte, copyValue bool) (node.LeafEntry, error) {
	if tx == nil || tx.nativeClosed {
		return node.LeafEntry{}, backenddb.ErrConditionalTxnClosed
	}
	if err := tx.ensureOpen(); err != nil {
		return node.LeafEntry{}, err
	}
	provider, _ := tx.db.loadDictStore().(cowDictionaryReadProvider)
	return tx.snap.cowCut.basis.nativeEntryAtRoot(tx.db.cow, provider, root, key, copyValue)
}

func (tx *nativeConditionalTxn) NativeEntryAtRootAdmitted(root uint64, key []byte, admitOutput func(uint64) error) (node.LeafEntry, error) {
	if tx == nil || tx.nativeClosed {
		return node.LeafEntry{}, backenddb.ErrConditionalTxnClosed
	}
	if err := tx.ensureOpen(); err != nil {
		return node.LeafEntry{}, err
	}
	provider, _ := tx.db.loadDictStore().(cowDictionaryReadProvider)
	return tx.snap.cowCut.basis.nativeEntryAtRootAdmitted(tx.db.cow, provider, root, key, admitOutput)
}

func (tx *nativeConditionalTxn) NativeEntryAtRootBounded(root uint64, key []byte, maxInlineBytes uint64) (node.LeafEntry, error) {
	if tx == nil || tx.nativeClosed {
		return node.LeafEntry{}, backenddb.ErrConditionalTxnClosed
	}
	if err := tx.ensureOpen(); err != nil {
		return node.LeafEntry{}, err
	}
	provider, _ := tx.db.loadDictStore().(cowDictionaryReadProvider)
	return tx.snap.cowCut.basis.nativeEntryAtRootBounded(tx.db.cow, provider, root, key, maxInlineBytes)
}

// nativeLeafPage uses lane 0 (basis.readMu / basis.reader) when uncontended to
// preserve workspace reuse invariants, and falls back to a bounded per-call
// stack workspace when contended so concurrent leaf readers never serialize or
// retain extra ExternalLeases.
func cowNativeLeafCheckShapeWithProvider(shape valuelog.COWRecordShape) bool {
	return !(shape.Compressed && shape.DictID == 0 && !isSupportedNativeBlockCodec(shape.Codec))
}

func cowNativeLeafCheckShapeNoProvider(shape valuelog.COWRecordShape) bool {
	if shape.DictID != 0 {
		return false
	}
	return !(shape.Compressed && !isSupportedNativeBlockCodec(shape.Codec))
}

func (b *cowBackendBasis) nativeLeafPage(cache *cowCache, provider cowDictionaryReadProvider, ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	limit := cache.budget.Limits().MaxInFlightBytes
	limits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
	// Fast path: serve already-verified cached leaf pages directly from the
	// snapshot's leaf page cache without taking b.readMu, admitting a workspace,
	// or running InspectCOWLeafRecordPinnedInto (which falls back to pread on
	// unmapped segments). Any miss or policy mismatch falls through to full
	// WithPinnedCOWLeafRecord inspection.
	if cap(dst) >= page.PageSize {
		checkShape := cowNativeLeafCheckShapeNoProvider
		if provider != nil {
			checkShape = cowNativeLeafCheckShapeWithProvider
		}
		if data, hit, err := b.snapshot.CopyVerifiedCOWLeafCached(ptr, limits, checkShape, dst); err != nil || hit {
			return data, err
		}
	}
	if b.readMu.TryLock() {
		defer b.readMu.Unlock()
		fresh := b.reader == nil
		w, err := b.physicalWorkspaceLockedWithCache(cache, cache.budget, limits)
		if err != nil {
			return nil, err
		}
		data, err := b.readNativePhysicalLeafWithWorkspace(cache, w, provider, ptr, dst)
		if err != nil && fresh && b.reader == w && w.point == nil && len(w.codecs) == 0 && w.allocations == nil {
			b.reader = nil
			w.close()
		}
		return data, err
	}
	// Lane 0 is busy: admit a bounded per-call temporary workspace on the stack
	// and refund its lease immediately after copy-out into caller dst.
	lease, err := cache.acquireExternalValue(cowReadWorkspaceInspectionCharge())
	if err != nil {
		return nil, err
	}
	w := cowReadWorkspace{basis: b.snapshot, budget: cache.budget, reclaimCache: cache, limits: limits}
	defer func() {
		w.closeValueScratch()
		w.basis, w.budget, w.reclaimCache = nil, nil, nil
		lease.Close()
	}()
	return b.readNativePhysicalLeafWithWorkspace(cache, &w, provider, ptr, dst)
}

// nativeSeekLiveKeyAtRoot performs a non-blocking settled SeekGE skipping
// physical tombstones using a warm basis read lane (or bounded temporary
// fallback) and returns an owned copy of the winning key.
func (b *cowBackendBasis) nativeSeekLiveKeyAtRoot(cache *cowCache, provider cowDictionaryReadProvider, root uint64, start, end []byte) ([]byte, bool, error) {
	limit := cache.budget.Limits().MaxInFlightBytes
	limits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
	if mu, owner, ok := b.tryLockReadLane(cowReadKeyHash(start)); ok {
		defer mu.Unlock()
		fresh := *owner == nil
		w, err := b.workspaceLockedWithCache(owner, cache, cache.budget, limits)
		if err != nil {
			return nil, false, err
		}
		key, found, err := b.seekLiveKeyWithWorkspace(cache, w, provider, root, start, end)
		if err != nil && fresh && *owner == w && w.point == nil && len(w.codecs) == 0 && w.allocations == nil {
			*owner = nil
			w.close()
		}
		return key, found, err
	}
	w, err := admitCOWReadWorkspaceReclaim(cache, cache.budget, limits)
	if err != nil {
		return nil, false, err
	}
	w.basis = b.snapshot
	defer w.close()
	return b.seekLiveKeyWithWorkspace(cache, w, provider, root, start, end)
}

func (b *cowBackendBasis) seekLiveKeyWithWorkspace(cache *cowCache, w *cowReadWorkspace, provider cowDictionaryReadProvider, root uint64, start, end []byte) ([]byte, bool, error) {
	point, err := w.pointScratch()
	if err != nil {
		return nil, false, err
	}
	reader, err := b.snapshot.NativeReaderAtRoot(root)
	if err != nil {
		return nil, false, err
	}
	var independent *cowCacheDictionaryRead
	if provider != nil {
		independent = &cowCacheDictionaryRead{provider: provider, cache: cache}
	}
	checkShape := func(shape valuelog.COWRecordShape) bool {
		if shape.DictID != 0 && (independent == nil || independent.provider == nil || independent.cache != cache) {
			return false
		}
		if shape.Compressed && shape.DictID == 0 && !isSupportedNativeBlockCodec(shape.Codec) {
			return false
		}
		return true
	}
	readLeaf := func(ptr page.LeafLogPtr, leafDst []byte) ([]byte, error) {
		if data, hit, err := b.snapshot.CopyVerifiedCOWLeafCached(ptr, w.limits, checkShape, leafDst); err != nil || hit {
			return data, err
		}
		return b.readNativePhysicalLeafWithWorkspace(cache, w, provider, ptr, leafDst)
	}
	curStart := start
	var nextStartBuf [page.PageSize + 1]byte
	for {
		point.leafGen++
		entry, found, err := reader.SeekGEEntryWithFixedScratch(curStart, end, point.key[:], point.leaf[:], &point.successor, readLeaf)
		if err != nil || !found {
			return nil, false, err
		}
		if entry.Flags&node.FlagTombstone == 0 {
			return bytes.Clone(entry.Key), true, nil
		}
		if len(entry.Key) >= len(nextStartBuf) {
			return nil, false, memtable.ErrCOWCapacity
		}
		n := copy(nextStartBuf[:], entry.Key)
		nextStartBuf[n] = 0
		curStart = nextStartBuf[:n+1]
	}
}

func (c *NativeSemanticCapture) NativeSeekLiveKeyAtRoot(root uint64, start, end []byte) ([]byte, bool, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil, false, backenddb.ErrClosed
	}
	return c.cut.basis.nativeSeekLiveKeyAtRoot(c.cache, c.dictionary, root, start, end)
}

// nativeScanLiveKeysAtRoot streams live keys in [start, end) from a settled
// physical root using a warm lane's reusable OwnedPointerProjectionWorkspace.
// visit MUST be an internal, non-blocking, non-reentrant collector that copies
// any bytes it retains; arbitrary user callbacks MUST NOT run inside visit.
func (b *cowBackendBasis) nativeScanLiveKeysAtRoot(cache *cowCache, provider cowDictionaryReadProvider, root uint64, start, end []byte, visit func(key []byte) (bool, error)) error {
	limit := cache.budget.Limits().MaxInFlightBytes
	limits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
	if mu, owner, ok := b.tryLockReadLane(cowReadKeyHash(start)); ok {
		defer mu.Unlock()
		fresh := *owner == nil
		w, err := b.workspaceLockedWithCache(owner, cache, cache.budget, limits)
		if err != nil {
			return err
		}
		err = b.scanLiveKeysWithWorkspace(cache, w, provider, root, start, end, visit)
		if err != nil && fresh && *owner == w && w.point == nil && w.projectionLease == nil && len(w.codecs) == 0 && w.allocations == nil {
			*owner = nil
			w.close()
		}
		return err
	}
	w, err := admitCOWReadWorkspaceReclaim(cache, cache.budget, limits)
	if err != nil {
		return err
	}
	w.basis = b.snapshot
	defer w.close()
	return b.scanLiveKeysWithWorkspace(cache, w, provider, root, start, end, visit)
}

type cowNativeScanLiveKeysState struct {
	reader      backenddb.SnapshotRootReader
	b           *cowBackendBasis
	cache       *cowCache
	w           *cowReadWorkspace
	provider    cowDictionaryReadProvider
	independent cowCacheDictionaryRead
	hasDict     bool

	checkShapeFn      func(valuelog.COWRecordShape) bool
	readLeafFn        func(page.LeafLogPtr, []byte) ([]byte, error)
	admitProjectionFn func(uint64) error
}

var cowNativeScanLiveKeysStatePool = sync.Pool{
	New: func() any {
		s := new(cowNativeScanLiveKeysState)
		s.checkShapeFn = s.checkShape
		s.readLeafFn = s.readLeaf
		s.admitProjectionFn = s.admitProjection
		return s
	},
}

func (s *cowNativeScanLiveKeysState) checkShape(shape valuelog.COWRecordShape) bool {
	if shape.DictID != 0 && (!s.hasDict || s.independent.provider == nil || s.independent.cache != s.cache) {
		return false
	}
	if shape.Compressed && shape.DictID == 0 && !isSupportedNativeBlockCodec(shape.Codec) {
		return false
	}
	return true
}

func (s *cowNativeScanLiveKeysState) readLeaf(ptr page.LeafLogPtr, leafDst []byte) ([]byte, error) {
	if data, hit, err := s.b.snapshot.CopyVerifiedCOWLeafCached(ptr, s.w.limits, s.checkShapeFn, leafDst); err != nil || hit {
		return data, err
	}
	return s.b.readNativePhysicalLeafWithWorkspace(s.cache, s.w, s.provider, ptr, leafDst)
}

func (s *cowNativeScanLiveKeysState) admitProjection(bytes uint64) error {
	return s.w.admitProjection(bytes)
}

func (s *cowNativeScanLiveKeysState) reset() {
	s.reader = backenddb.SnapshotRootReader{}
	s.b = nil
	s.cache = nil
	s.w = nil
	s.provider = nil
	s.independent = cowCacheDictionaryRead{}
	s.hasDict = false
}

func (b *cowBackendBasis) scanLiveKeysWithWorkspace(cache *cowCache, w *cowReadWorkspace, provider cowDictionaryReadProvider, root uint64, start, end []byte, visit func(key []byte) (bool, error)) error {
	s := cowNativeScanLiveKeysStatePool.Get().(*cowNativeScanLiveKeysState)
	var err error
	s.reader, err = b.snapshot.NativeReaderAtRoot(root)
	if err != nil {
		s.reset()
		cowNativeScanLiveKeysStatePool.Put(s)
		return err
	}
	s.b = b
	s.cache = cache
	s.w = w
	s.provider = provider
	if provider != nil {
		s.independent = cowCacheDictionaryRead{provider: provider, cache: cache}
		s.hasDict = true
	}
	it, err := s.reader.OwnedPointerProjectionIteratorWithWorkspace(start, end, s.readLeafFn, &w.projection, s.admitProjectionFn)
	if err != nil {
		s.reset()
		cowNativeScanLiveKeysStatePool.Put(s)
		return err
	}
	defer func() {
		_ = it.Close()
		w.projection.Reset()
		s.reset()
		cowNativeScanLiveKeysStatePool.Put(s)
	}()
	for ; it.Valid(); it.Next() {
		_, _, flags, _ := iterator.UnsafeEntryWithRevision(it)
		if err := it.Error(); err != nil {
			return err
		}
		if flags&node.FlagTombstone != 0 {
			continue
		}
		cont, err := visit(it.UnsafeKey())
		if err != nil || !cont {
			return err
		}
	}
	return it.Error()
}

func (c *NativeSemanticCapture) NativeScanLiveKeysAtRoot(root uint64, start, end []byte, visit func(key []byte) (bool, error)) error {
	if c == nil || c.cut == nil || c.cache == nil {
		return backenddb.ErrClosed
	}
	return c.cut.basis.nativeScanLiveKeysAtRoot(c.cache, c.dictionary, root, start, end, visit)
}

func (c *cowReadCut) NativeScanLiveKeysAtRoot(root uint64, start, end []byte, visit func(key []byte) (bool, error)) error {
	if c == nil || c.basis == nil || c.cache == nil {
		return backenddb.ErrClosed
	}
	return c.basis.nativeScanLiveKeysAtRoot(c.cache, c.dictionaryProvider(), root, start, end, visit)
}

func (c *NativeSemanticCapture) NativeLeafPage(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.cut.basis.nativeLeafPage(c.cache, c.dictionary, ptr, dst)
}

func (tx *nativeConditionalTxn) NativeLeafPage(ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	if tx == nil || tx.nativeClosed {
		return nil, backenddb.ErrConditionalTxnClosed
	}
	if err := tx.ensureOpen(); err != nil {
		return nil, err
	}
	provider, _ := tx.db.loadDictStore().(cowDictionaryReadProvider)
	return tx.snap.cowCut.basis.nativeLeafPage(tx.db.cow, provider, ptr, dst)
}

// The provider is a synchronous capability from the original capture/txn.
// readPhysicalLeafWithDictionary inspects its exact pinned file before any hit;
// the cache decoder independently owns admitted definition bytes on a miss.
func (b *cowBackendBasis) readNativePhysicalLeafWithWorkspace(cache *cowCache, w *cowReadWorkspace, provider cowDictionaryReadProvider, ptr page.LeafLogPtr, dst []byte) ([]byte, error) {
	var independent *cowCacheDictionaryRead
	if provider != nil {
		independent = &cowCacheDictionaryRead{provider: provider, cache: cache}
	}
	return b.readPhysicalLeafWithDictionary(cache, w, ptr, dst, true, false, independent)
}

// nativeValueAtPointer borrows the exact retained basis file and one of the
// original cache's independently owned decoders. No basis/file/caller scope is
// retained by scratch. Copy-out and retained-output admission finish before the
// lane lock ends.
func (b *cowBackendBasis) nativeValueAtPointer(cache *cowCache, provider cowDictionaryReadProvider, ptr page.ValuePtr, admitOutput func(uint64) error) ([]byte, error) {
	return b.nativeValueAtPointerInto(cache, provider, ptr, nil, false, admitOutput)
}

func cowValuePtrStripe(ptr page.ValuePtr) uint32 {
	x := uint64(ptr.FileID)<<32 ^ ptr.Offset ^ uint64(page.ValuePtrSubIndex(ptr))
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	return uint32(x)
}

func cowNativeValueCheckShapeNoProvider(shape valuelog.COWRecordShape) bool {
	return !(shape.Compressed && shape.DictID != 0)
}

func (b *cowBackendBasis) nativeValueAtPointerInto(cache *cowCache, provider cowDictionaryReadProvider, ptr page.ValuePtr, dst []byte, useDst bool, admitOutput func(uint64) error) ([]byte, error) {
	return b.nativeValueAtPointerWithMaxValueBytes(cache, provider, ptr, 0, dst, useDst, admitOutput)
}

func (b *cowBackendBasis) nativeValueAtPointerWithMaxValueBytes(cache *cowCache, provider cowDictionaryReadProvider, ptr page.ValuePtr, maxValueBytes uint64, dst []byte, useDst bool, admitOutput func(uint64) error) ([]byte, error) {
	limit := cache.budget.Limits().MaxInFlightBytes
	// Keep workspace/dictionary admission on cache-budget limits so a small
	// document compressed with a larger dictionary is never falsely rejected;
	// apply the caller's maxValueBytes cap strictly to value inspection/cache checks.
	cacheLimits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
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
	inspectLimits := valuelog.COWReadLimits{MaxRecordBytes: recordLimit, MaxRawBytes: rawLimit, MaxValueBytes: valLimit}
	// Acquire lane 0 first (preserving single-goroutine lane-0 affinity), then
	// spill to warm/admittable physicalSlots for ALL value-log records (both
	// block-compressed and dictionary-compressed) so concurrent readers reuse
	// pre-admitted decoder workspaces without hammering COWBudget.mu or mheap.
	if mu, slotReader, ok := cache.tryLockPhysicalLane(cowValuePtrStripe(ptr)); ok {
		defer mu.Unlock()
		fresh := *slotReader == nil
		w, err := cache.physicalWorkspaceSlotLocked(slotReader, cacheLimits)
		if err != nil {
			return nil, err
		}
		owned, err := b.readNativeValueWithWorkspaceLimits(cache, w, inspectLimits, provider, ptr, dst, useDst, admitOutput)
		if err != nil && fresh && *slotReader == w && len(w.codecs) == 0 && w.allocations == nil {
			*slotReader = nil
			w.close()
		}
		return owned, err
	}
	// All retained physical lanes are busy (or budget headroom is tight for
	// admitting a new spillover slot): admit a bounded per-call temporary
	// workspace on the stack and refund its lease immediately after copy-out.
	inspectLease, err := cache.acquireExternalValue(cowReadWorkspaceInspectionCharge())
	if err != nil {
		return nil, err
	}
	w := cowReadWorkspace{budget: cache.budget, reclaimCache: cache, limits: cacheLimits}
	defer func() {
		w.closeValueScratch()
		w.budget, w.reclaimCache = nil, nil
		inspectLease.Close()
	}()
	return b.readNativeValueWithWorkspaceLimits(cache, &w, inspectLimits, provider, ptr, dst, useDst, admitOutput)
}

func (b *cowBackendBasis) readNativeValueWithWorkspace(cache *cowCache, w *cowReadWorkspace, provider cowDictionaryReadProvider, ptr page.ValuePtr, dst []byte, useDst bool, admitOutput func(uint64) error) ([]byte, error) {
	return b.readNativeValueWithWorkspaceLimits(cache, w, w.limits, provider, ptr, dst, useDst, admitOutput)
}

func (b *cowBackendBasis) readNativeValueWithWorkspaceLimits(cache *cowCache, w *cowReadWorkspace, inspectLimits valuelog.COWReadLimits, provider cowDictionaryReadProvider, ptr page.ValuePtr, dst []byte, useDst bool, admitOutput func(uint64) error) ([]byte, error) {
	f, _, err := b.snapshot.PinnedValueLogSegment(ptr.FileID)
	if err != nil {
		return nil, err
	}
	if page.ValuePtrIsGrouped(ptr) {
		var checkShape func(valuelog.COWRecordShape) bool
		if provider == nil {
			checkShape = cowNativeValueCheckShapeNoProvider
		}
		if admitOutput == nil {
			if owned, hit := f.CopyVerifiedCOWGroupedValueCached(ptr, inspectLimits, checkShape, dst, useDst, false); hit {
				return owned, nil
			}
		} else {
			// Copy verified bytes into already-admitted workspace output (or a
			// bounded stack buffer when the workspace has no retained output
			// slice yet, such as on the concurrent overflow path) under
			// slot.mu.RLock(), then release the slot lock before invoking
			// admitOutput and allocating caller output. This avoids lock-order
			// inversion with COWBudget.mu, unlock/relock races, cache bypasses
			// under high concurrency, and premature admission on fallback errors.
			var stackScratch [4096]byte
			scratch := w.output
			if cap(scratch) < len(stackScratch) {
				scratch = stackScratch[:0]
			} else {
				scratch = scratch[:0]
			}
			if val, hit := f.CopyVerifiedCOWGroupedValueCached(ptr, inspectLimits, checkShape, scratch, true, true); hit {
				if err := admitOutput(memtable.COWAllocationCharge(uint64(len(val)))); err != nil {
					return nil, err
				}
				if useDst {
					return append(dst[:0], val...), nil
				}
				owned := make([]byte, len(val))
				copy(owned, val)
				return owned, nil
			}
		}
	}
	shape, recordInput, fromMmap, err := f.InspectCOWRecordInto(ptr, inspectLimits, w.cachedLeafReadScratch())
	if err != nil {
		return nil, err
	}
	return b.readInspectedNativeValueWithWorkspace(cache, w, provider, f, ptr, shape, recordInput, fromMmap, dst, useDst, admitOutput)
}

func (b *cowBackendBasis) readInspectedNativeValueWithWorkspace(cache *cowCache, w *cowReadWorkspace, provider cowDictionaryReadProvider, f *valuelog.File, ptr page.ValuePtr, shape valuelog.COWRecordShape, recordInput []byte, fromMmap bool, dst []byte, useDst bool, admitOutput func(uint64) error) ([]byte, error) {
	var definition *cowCacheDictionaryRead
	if shape.Compressed && shape.DictID != 0 {
		if provider == nil {
			return nil, valuelog.ErrCOWReadUnsupported
		}
		definition = &cowCacheDictionaryRead{provider: provider, cache: cache}
	}
	if useDst && admitOutput == nil {
		return w.appendInspectedAndCache(f, ptr, shape, recordInput, fromMmap, dst[:0], definition)
	}
	value, err := w.readInspectedAndCache(f, ptr, shape, recordInput, fromMmap, definition)
	if err != nil {
		return nil, err
	}
	if admitOutput != nil {
		if err = admitOutput(memtable.COWAllocationCharge(uint64(len(value)))); err != nil {
			return nil, err
		}
	}
	if useDst {
		return append(dst[:0], value...), nil
	}
	owned := make([]byte, len(value))
	copy(owned, value)
	return owned, nil
}

func (b *cowBackendBasis) nativeValueAtPointerBorrowed(cache *cowCache, provider cowDictionaryReadProvider, ptr page.ValuePtr, fn func([]byte) error) (bool, error) {
	if fn == nil || !page.ValuePtrIsGrouped(ptr) {
		return false, nil
	}
	limit := cache.budget.Limits().MaxInFlightBytes
	limits := valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
	f, _, err := b.snapshot.PinnedValueLogSegment(ptr.FileID)
	if err != nil {
		return false, err
	}
	var checkShape func(valuelog.COWRecordShape) bool
	if provider == nil {
		checkShape = cowNativeValueCheckShapeNoProvider
	}
	return f.BorrowVerifiedCOWGroupedValueCached(ptr, limits, checkShape, fn)
}

func (c *NativeSemanticCapture) NativeValueAtPointer(ptr page.ValuePtr, admitOutput func(uint64) error) ([]byte, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.cut.basis.nativeValueAtPointer(c.cache, c.dictionary, ptr, admitOutput)
}

func (c *NativeSemanticCapture) NativeValueAtPointerInto(ptr page.ValuePtr, dst []byte, admitOutput func(uint64) error) ([]byte, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.cut.basis.nativeValueAtPointerInto(c.cache, c.dictionary, ptr, dst, dst != nil, admitOutput)
}

func (c *NativeSemanticCapture) NativeValueAtPointerBounded(ptr page.ValuePtr, maxValueBytes uint64, admitOutput func(uint64) error) ([]byte, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil, backenddb.ErrClosed
	}
	return c.cut.basis.nativeValueAtPointerWithMaxValueBytes(c.cache, c.dictionary, ptr, maxValueBytes, nil, false, admitOutput)
}

func (c *NativeSemanticCapture) NativeValueAtPointerBorrowed(ptr page.ValuePtr, fn func([]byte) error) (bool, error) {
	if c == nil || c.cut == nil || c.cache == nil {
		return false, backenddb.ErrClosed
	}
	return c.cut.basis.nativeValueAtPointerBorrowed(c.cache, c.dictionary, ptr, fn)
}

func (c *NativeSemanticCapture) OpenNativeGroupedValueCursor() backenddb.NativeGroupedValueCursor {
	if c == nil || c.cut == nil || c.cache == nil {
		return nil
	}
	return openCOWGroupedValueCursor(c.cut.basis, c.cache, c.dictionary)
}

const (
	cowGroupedValueCursorSlots            = 32
	cowGroupedValueCursorMaxDetachedBytes = 4 << 20
)

type cowGroupedCursorFile struct {
	fileID uint32
	file   *valuelog.File
}

type cowGroupedValueCursor struct {
	basis              *cowBackendBasis
	cache              *cowCache
	provider           cowDictionaryReadProvider
	limits             valuelog.COWReadLimits
	checkShape         func(valuelog.COWRecordShape) bool
	activeMask         uint32
	fileMask           uint32
	detachedCharge     uint64
	maxDetachedBytes   uint64
	admitSlot          uint32
	admitDetachedFn    func(uint64) bool
	files              [cowGroupedValueCursorSlots]cowGroupedCursorFile
	pins               [cowGroupedValueCursorSlots]valuelog.VerifiedCOWGroupedFramePin
	detachedLeases     [cowGroupedValueCursorSlots]memtable.COWExternalLease
	detachedSlotCharge [cowGroupedValueCursorSlots]uint64
	selfLease          memtable.COWExternalLease
	disabled           bool
	closed             bool
}

var cowGroupedValueCursorPool = sync.Pool{
	New: func() any {
		cur := new(cowGroupedValueCursor)
		cur.admitDetachedFn = cur.admitDetachedCurrentSlot
		return cur
	},
}

func openCOWGroupedValueCursor(basis *cowBackendBasis, cache *cowCache, provider cowDictionaryReadProvider) backenddb.NativeGroupedValueCursor {
	if basis == nil || cache == nil {
		return nil
	}
	selfLease, err := cache.acquireExternalValue(memtable.COWAllocationCharge(uint64(unsafe.Sizeof(cowGroupedValueCursor{}))))
	if err != nil {
		return nil
	}
	cur := cowGroupedValueCursorPool.Get().(*cowGroupedValueCursor)
	limit := cache.budget.Limits().MaxInFlightBytes
	maxDetached := uint64(cowGroupedValueCursorMaxDetachedBytes)
	if limit < maxDetached {
		maxDetached = limit
	}
	cur.basis = basis
	cur.cache = cache
	cur.provider = provider
	cur.limits = valuelog.COWReadLimits{MaxRecordBytes: limit, MaxRawBytes: limit, MaxValueBytes: limit}
	if provider == nil {
		cur.checkShape = cowNativeValueCheckShapeNoProvider
	} else {
		cur.checkShape = nil
	}
	cur.activeMask = 0
	cur.fileMask = 0
	cur.detachedCharge = 0
	cur.maxDetachedBytes = maxDetached
	cur.admitSlot = 0
	cur.selfLease = selfLease
	cur.disabled = false
	cur.closed = false
	return cur
}

func (cur *cowGroupedValueCursor) admitDetachedCurrentSlot(capBytes uint64) bool {
	if cur == nil || cur.cache == nil || capBytes == 0 {
		return false
	}
	charge := memtable.COWAllocationCharge(capBytes)
	if charge == 0 || charge > cur.maxDetachedBytes {
		return false
	}
	slot := cur.admitSlot
	if cur.detachedSlotCharge[slot] != 0 {
		cur.releaseSlot(slot)
	}
	if cur.detachedCharge > cur.maxDetachedBytes-charge {
		for off := uint32(1); off < cowGroupedValueCursorSlots && cur.detachedCharge > cur.maxDetachedBytes-charge; off++ {
			idx := (slot + off) & (cowGroupedValueCursorSlots - 1)
			if cur.detachedSlotCharge[idx] != 0 {
				cur.releaseSlot(idx)
			}
		}
		if cur.detachedCharge > cur.maxDetachedBytes-charge {
			return false
		}
	}
	lease, err := cur.cache.acquireExternalValue(charge)
	if err != nil {
		// Global COWBudget is tight; release any other detached pins held by
		// this cursor and retry admission once before falling back cleanly.
		if cur.detachedCharge != 0 {
			for off := uint32(1); off < cowGroupedValueCursorSlots; off++ {
				idx := (slot + off) & (cowGroupedValueCursorSlots - 1)
				if cur.detachedSlotCharge[idx] != 0 {
					cur.releaseSlot(idx)
				}
			}
			lease, err = cur.cache.acquireExternalValue(charge)
		}
		if err != nil {
			return false
		}
	}
	cur.detachedLeases[slot] = lease
	cur.detachedSlotCharge[slot] = charge
	cur.detachedCharge += charge
	return true
}

func (cur *cowGroupedValueCursor) releaseSlot(slot uint32) {
	bit := uint32(1) << slot
	if cur.activeMask&bit != 0 {
		cur.pins[slot].Release()
		cur.activeMask &^= bit
	}
	if slotCharge := cur.detachedSlotCharge[slot]; slotCharge != 0 {
		cur.detachedLeases[slot].Close()
		cur.detachedLeases[slot] = memtable.COWExternalLease{}
		cur.detachedCharge -= slotCharge
		cur.detachedSlotCharge[slot] = 0
	}
}

func cowGroupedValueCursorSlot(fileID uint32) uint32 {
	lane, seq := valuelog.DecodeFileID(fileID)
	// Mix lane (odd multiplier 7 is coprime to 32) with seq so both multi-lane
	// (varying lane, constant seq) and single-lane multi-segment (constant lane,
	// varying seq) strided scans map to distinct slots without thrashing.
	return ((lane * 7) ^ seq) & (cowGroupedValueCursorSlots - 1)
}

func (cur *cowGroupedValueCursor) releaseAllSlots() {
	for m := cur.activeMask; m != 0; m &= m - 1 {
		idx := uint32(bits.TrailingZeros32(m))
		cur.releaseSlot(idx)
	}
	if cur.detachedCharge != 0 {
		for idx := uint32(0); idx < cowGroupedValueCursorSlots; idx++ {
			if cur.detachedSlotCharge[idx] != 0 {
				cur.releaseSlot(idx)
			}
		}
	}
	cur.activeMask = 0
}

func (cur *cowGroupedValueCursor) BorrowGroupedValue(ptr page.ValuePtr) ([]byte, bool, error) {
	if cur == nil || cur.closed || cur.basis == nil || cur.cache == nil {
		return nil, false, backenddb.ErrClosed
	}
	if cur.disabled || !page.ValuePtrIsGrouped(ptr) {
		return nil, false, nil
	}
	// Per-(lane,seq) direct-mapped slot: sequential scans over 16-lane strided
	// value logs keep one pinned frame per active stream without thrashing, so
	// ~127/128 records per frame hit locally with zero locks, zero atomics,
	// zero cache probes, and zero value-log segment lookups.
	slot := cowGroupedValueCursorSlot(ptr.FileID)
	pin := &cur.pins[slot]
	if pin.Match(ptr) {
		val, ok := pin.Value(ptr, cur.limits, cur.checkShape)
		return val, ok, nil
	}
	bit := uint32(1) << slot
	cur.releaseSlot(slot)

	fc := &cur.files[slot]
	f := fc.file
	if f == nil || fc.fileID != ptr.FileID {
		var err error
		f, _, err = cur.basis.snapshot.PinnedValueLogSegment(ptr.FileID)
		if err != nil {
			fc.fileID = 0
			fc.file = nil
			cur.fileMask &^= bit
			return nil, false, err
		}
		fc.fileID = ptr.FileID
		fc.file = f
		cur.fileMask |= bit
	}

	if val, matched, hit := f.PinVerifiedCOWGroupedFrameCached(ptr, cur.limits, cur.checkShape, pin); matched {
		if hit {
			cur.activeMask |= bit
			return val, true, nil
		}
		return nil, false, nil
	}

	cur.admitSlot = slot
	val, ok, err := cur.basis.readNativeGroupedValueAndPin(cur.cache, cur.provider, f, ptr, cur.limits, cur.checkShape, cur.admitDetachedFn, pin)
	if errors.Is(err, memtable.ErrCOWCapacity) && cur.detachedCharge != 0 {
		// Earlier detached pins held by this cursor in other slots may have
		// consumed COWBudget headroom needed for this frame's workspace/decoder.
		// Evict all detached pins on this cursor and retry once.
		for idx := uint32(0); idx < cowGroupedValueCursorSlots; idx++ {
			if cur.detachedSlotCharge[idx] != 0 {
				cur.releaseSlot(idx)
			}
		}
		val, ok, err = cur.basis.readNativeGroupedValueAndPin(cur.cache, cur.provider, f, ptr, cur.limits, cur.checkShape, cur.admitDetachedFn, pin)
	}
	if errors.Is(err, memtable.ErrCOWCapacity) {
		// Still short of COWBudget after evicting detached slots: release all
		// slots and this cursor's own selfLease immediately, disable the
		// cursor, and return (nil, false, nil) so the caller's canonical
		// fallback read gets the full cursor headroom back. The caller's
		// defer Close() still returns cur to cowGroupedValueCursorPool cleanly.
		cur.releaseAllSlots()
		cur.selfLease.Close()
		cur.selfLease = memtable.COWExternalLease{}
		cur.disabled = true
		return nil, false, nil
	}
	if pin.Match(ptr) {
		cur.activeMask |= bit
	} else if cur.detachedSlotCharge[slot] != 0 {
		// Release any detached lease if the pin was discarded (e.g. template or
		// compact-leaf fallback after detached admission).
		cur.releaseSlot(slot)
	}
	return val, ok, err
}

func (cur *cowGroupedValueCursor) Close() {
	if cur == nil || cur.closed {
		return
	}
	cur.releaseAllSlots()
	for m := cur.fileMask; m != 0; m &= m - 1 {
		idx := bits.TrailingZeros32(m)
		cur.files[idx] = cowGroupedCursorFile{}
	}
	cur.fileMask = 0
	cur.basis = nil
	cur.cache = nil
	cur.provider = nil
	cur.limits = valuelog.COWReadLimits{}
	cur.checkShape = nil
	cur.maxDetachedBytes = 0
	cur.admitSlot = 0
	cur.selfLease.Close()
	cur.selfLease = memtable.COWExternalLease{}
	cur.disabled = false
	cur.closed = true
	cowGroupedValueCursorPool.Put(cur)
}

func (b *cowBackendBasis) readNativeGroupedValueAndPin(
	cache *cowCache,
	provider cowDictionaryReadProvider,
	f *valuelog.File,
	ptr page.ValuePtr,
	limits valuelog.COWReadLimits,
	checkShape func(valuelog.COWRecordShape) bool,
	admitDetached func(capBytes uint64) bool,
	dst *valuelog.VerifiedCOWGroupedFramePin,
) ([]byte, bool, error) {
	if mu, slotReader, ok := cache.tryLockPhysicalLane(cowValuePtrStripe(ptr)); ok {
		defer mu.Unlock()
		fresh := *slotReader == nil
		w, err := cache.physicalWorkspaceSlotLocked(slotReader, limits)
		if err != nil {
			return nil, false, err
		}
		val, handled, err := b.readNativeGroupedValueWithWorkspaceAndPin(cache, w, provider, f, ptr, checkShape, admitDetached, dst)
		if err != nil && fresh && *slotReader == w && len(w.codecs) == 0 && w.allocations == nil {
			*slotReader = nil
			w.close()
		}
		return val, handled, err
	}
	inspectLease, err := cache.acquireExternalValue(cowReadWorkspaceInspectionCharge())
	if err != nil {
		return nil, false, err
	}
	w := cowReadWorkspace{budget: cache.budget, reclaimCache: cache, limits: limits}
	defer func() {
		w.closeValueScratch()
		w.budget, w.reclaimCache = nil, nil
		inspectLease.Close()
	}()
	return b.readNativeGroupedValueWithWorkspaceAndPin(cache, &w, provider, f, ptr, checkShape, admitDetached, dst)
}

func (b *cowBackendBasis) readNativeGroupedValueWithWorkspaceAndPin(
	cache *cowCache,
	w *cowReadWorkspace,
	provider cowDictionaryReadProvider,
	f *valuelog.File,
	ptr page.ValuePtr,
	checkShape func(valuelog.COWRecordShape) bool,
	admitDetached func(capBytes uint64) bool,
	dst *valuelog.VerifiedCOWGroupedFramePin,
) ([]byte, bool, error) {
	shape, recordInput, fromMmap, err := f.InspectCOWRecordInto(ptr, w.limits, w.cachedLeafReadScratch())
	if err != nil {
		return nil, false, err
	}
	if !f.CanPinCOWGroupedFrame(ptr, shape) {
		return nil, false, nil
	}
	var definition *cowCacheDictionaryRead
	if shape.Compressed && shape.DictID != 0 {
		if provider == nil {
			return nil, false, valuelog.ErrCOWReadUnsupported
		}
		definition = &cowCacheDictionaryRead{provider: provider, cache: cache}
	}
	return w.readInspectedGroupedAndPin(f, ptr, shape, recordInput, fromMmap, definition, checkShape, admitDetached, dst)
}

func (tx *nativeConditionalTxn) NativeValueAtPointer(ptr page.ValuePtr, admitOutput func(uint64) error) ([]byte, error) {
	if tx == nil || tx.nativeClosed {
		return nil, backenddb.ErrConditionalTxnClosed
	}
	if err := tx.ensureOpen(); err != nil {
		return nil, err
	}
	provider, _ := tx.db.loadDictStore().(cowDictionaryReadProvider)
	return tx.snap.cowCut.basis.nativeValueAtPointer(tx.db.cow, provider, ptr, admitOutput)
}

func (tx *nativeConditionalTxn) NativeValueAtPointerBounded(ptr page.ValuePtr, maxValueBytes uint64, admitOutput func(uint64) error) ([]byte, error) {
	if tx == nil || tx.nativeClosed {
		return nil, backenddb.ErrConditionalTxnClosed
	}
	if err := tx.ensureOpen(); err != nil {
		return nil, err
	}
	provider, _ := tx.db.loadDictStore().(cowDictionaryReadProvider)
	return tx.snap.cowCut.basis.nativeValueAtPointerWithMaxValueBytes(tx.db.cow, provider, ptr, maxValueBytes, nil, false, admitOutput)
}

func (tx *nativeConditionalTxn) OpenNativeGroupedValueCursor() backenddb.NativeGroupedValueCursor {
	if tx == nil || tx.nativeClosed {
		return nil
	}
	if err := tx.ensureOpen(); err != nil {
		return nil
	}
	provider, _ := tx.db.loadDictStore().(cowDictionaryReadProvider)
	return openCOWGroupedValueCursor(tx.snap.cowCut.basis, tx.db.cow, provider)
}
