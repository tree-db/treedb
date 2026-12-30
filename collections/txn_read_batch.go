package collections

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"

	backenddb "treedb.dev/engine/db"
)

// SortedBatchParallelMinIDs is the minimum sorted batch size eligible for
// adaptive parallel sub-range fan-out. Smaller batches always execute strictly
// inline with zero goroutine spawns.
const SortedBatchParallelMinIDs = 1024

// activeBatchReadWorkers bounds concurrent parallel sorted-batch workers across
// the process to runtime.GOMAXPROCS(0) so high-concurrency workloads
// (c=64..1024) stay inline instead of oversubscribing CPU cores.
var activeBatchReadWorkers atomic.Int64

// AcquireSortedBatchWorkers attempts to reserve up to min(numIDs/512, 8)
// worker slots capped by runtime.GOMAXPROCS(0). Returns 0 when numIDs is below
// SortedBatchParallelMinIDs, GOMAXPROCS < 2, or the global token gauge lacks
// headroom for at least 2 workers. Callers receiving k > 0 MUST call
// ReleaseSortedBatchWorkers(k).
func AcquireSortedBatchWorkers(numIDs int) int {
	if numIDs < SortedBatchParallelMinIDs {
		return 0
	}
	maxProcs := runtime.GOMAXPROCS(0)
	if maxProcs < 2 {
		return 0
	}
	desired := numIDs / 512
	if desired > 8 {
		desired = 8
	}
	if desired > maxProcs {
		desired = maxProcs
	}
	if desired <= 1 {
		return 0
	}
	limit := int64(maxProcs)
	for {
		cur := activeBatchReadWorkers.Load()
		avail := limit - cur
		if avail <= 1 {
			return 0
		}
		claim := int64(desired)
		if claim > avail {
			claim = avail
		}
		if activeBatchReadWorkers.CompareAndSwap(cur, cur+claim) {
			return int(claim)
		}
	}
}

// ReleaseSortedBatchWorkers releases k worker tokens previously obtained from
// AcquireSortedBatchWorkers.
func ReleaseSortedBatchWorkers(k int) {
	if k > 0 {
		activeBatchReadWorkers.Add(-int64(k))
	}
}

// VisitSortedBatch visits ids (expected monotonically non-decreasing) against
// this read view's pinned snapshot with RLS enforcement. Native views use
// COWSortedBatchCursor and stateful outer-leaf pinning without per-key mutex
// contention; legacy views fall back to GetIntoWithFormat.
func (v *CollectionReadView) VisitSortedBatch(
	ids [][]byte,
	dst []byte,
	visit func(idx int, id, doc []byte, format DocumentFormat, found bool) error,
) error {
	if len(ids) == 0 {
		return nil
	}
	if v == nil || v.collection == nil {
		return v.visitSortedBatchUnchecked(ids, dst, visit)
	}
	policy := v.collection.RLSPolicy()
	if !policy.Enabled || v.rlsBypass {
		return v.visitSortedBatchUnchecked(ids, dst, visit)
	}
	if !v.rlsEnforce {
		return ErrRLSMissingPrincipal
	}
	var (
		useDst  = dst != nil
		curDst  = dst
		privDst []byte
	)
	if useDst {
		// Read into private scratch and copy into caller's dst only after
		// CheckRLSRead allows the document so denied/errored bytes never leak
		// into caller-owned memory.
		privDst = make([]byte, 0, 256)
	}
	return v.visitSortedBatchUnchecked(ids, privDst, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
		if !found {
			return visit(idx, id, nil, format, false)
		}
		allowed, rlsErr := v.collection.CheckRLSRead(v.rlsCtx, v.rlsPrincipal, policy, doc)
		if rlsErr != nil {
			return rlsErr
		}
		if !allowed {
			return visit(idx, id, nil, format, false)
		}
		out := doc
		if useDst {
			out = append(curDst[:0], doc...)
			if out == nil {
				out = []byte{}
			}
			if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
				curDst = out[:0]
			}
		}
		return visit(idx, id, out, format, true)
	})
}

func (v *CollectionReadView) visitSortedBatchUnchecked(
	ids [][]byte,
	dst []byte,
	visit func(idx int, id, doc []byte, format DocumentFormat, found bool) error,
) error {
	for _, id := range ids {
		if len(id) == 0 {
			return errors.New("collections: document id cannot be empty")
		}
	}
	if v != nil && v.nativeRead != nil {
		if v.closed {
			return backenddb.ErrClosed
		}
		if columnStoreOmitPrimaryKeyIndex(v.nativeRead.meta) {
			return ErrPrimaryKeyIndexOmitted
		}
		return v.nativeRead.VisitSortedBatch(ids, dst, nil, visit)
	}
	curDst := dst
	for i, id := range ids {
		out, format, found, err := v.getIntoWithFormatUnchecked(id, curDst)
		if err != nil {
			return err
		}
		if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
			curDst = out[:0]
		}
		if err := visit(i, id, out, format, found); err != nil {
			return err
		}
	}
	return nil
}

// RunSortedBatchRanges splits ids into up to workers disjoint contiguous ranges
// and executes workerFn concurrently using independent sub-range readers cloned
// over this view's pinned immutable native cut. When workers <= 1, the view is
// RLS-enforced, or the view is non-native, workerFn runs strictly inline with
// workerID == 0.
func (v *CollectionReadView) RunSortedBatchRanges(
	ctx context.Context,
	ids [][]byte,
	workers int,
	workerFn func(workerID, start, end int, readSub func(dst []byte, visit func(localIdx int, id, doc []byte, format DocumentFormat, found bool) error) error) error,
) error {
	if len(ids) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if workers <= 1 || v == nil || v.nativeRead == nil || v.rlsEnforce {
		return workerFn(0, 0, len(ids), func(dst []byte, visit func(localIdx int, id, doc []byte, format DocumentFormat, found bool) error) error {
			return v.VisitSortedBatch(ids, dst, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
				if idx&255 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				return visit(idx, id, doc, format, found)
			})
		})
	}
	if v.closed {
		return backenddb.ErrClosed
	}
	if v.collection != nil {
		policy := v.collection.RLSPolicy()
		if policy.Enabled && !v.rlsBypass {
			return ErrRLSMissingPrincipal
		}
	}
	if columnStoreOmitPrimaryKeyIndex(v.nativeRead.meta) {
		return ErrPrimaryKeyIndexOmitted
	}
	for _, id := range ids {
		if len(id) == 0 {
			return errors.New("collections: document id cannot be empty")
		}
	}
	if workers > len(ids) {
		workers = len(ids)
	}
	subs := make([]nativeSortedBatchSubReader, workers)
	acquired := 0
	defer func() {
		for i := 0; i < acquired; i++ {
			_ = subs[i].release()
		}
	}()
	for i := 0; i < workers; i++ {
		if err := v.nativeRead.initSortedBatchSubReader(&subs[i]); err != nil {
			return err
		}
		acquired++
	}
	return runDisjointSortedBatchWorkers(ctx, ids, workers, func(pctx context.Context, workerID, start, end int) error {
		sub := &subs[workerID]
		subIDs := ids[start:end]
		return workerFn(workerID, start, end, func(dst []byte, visit func(localIdx int, id, doc []byte, format DocumentFormat, found bool) error) error {
			return sub.child.visitSortedBatchOnChild(subIDs, dst, nil, true, func(idx int, id, doc []byte, format DocumentFormat, found bool) error {
				if idx&255 == 0 {
					if err := pctx.Err(); err != nil {
						return err
					}
				}
				return visit(idx, id, doc, format, found)
			})
		})
	})
}

// txnSortedBatchOverlayKind classifies an in-transaction staged/cached override
// captured under tx.mu so worker goroutines never touch tx.mu or mutable maps.
type txnSortedBatchOverlayKind uint8

const (
	txnOverlayNone txnSortedBatchOverlayKind = iota
	txnOverlayDelete
	txnOverlayValue
)

type txnSortedBatchOverlaySlot struct {
	doc  []byte
	kind txnSortedBatchOverlayKind
}

// snapshotSortedBatchOverlayLocked captures detached copies of staged write and
// locked-read-cache overrides for ids while holding tx.mu. Copying prevents
// pooled txnHotScratch.docCloneInline or invalidated lockedReadArena storage
// from mutating or zeroing overlay bytes observed by batch workers. Isolated in
// a single helper so rebasing onto B2's st.staged representation only touches
// this function.
func (tx *Transaction) snapshotSortedBatchOverlayLocked(st *txnCollectionState, ids [][]byte) []txnSortedBatchOverlaySlot {
	hasWrites := len(st.writes) > 0
	hasLockedCache := !st.schemaAltered && len(st.lockedReadCache) > 0 && tx.rowLocks != nil
	if !hasWrites && !hasLockedCache {
		return nil
	}
	var overlay []txnSortedBatchOverlaySlot
	cloneOverlayDoc := func(src []byte) []byte {
		if len(src) == 0 {
			return []byte{}
		}
		dst := make([]byte, len(src))
		copy(dst, src)
		return dst
	}
	for i, id := range ids {
		if hasWrites {
			if w, ok := st.writes[unsafeStringFromBytes(id)]; ok {
				if overlay == nil {
					overlay = make([]txnSortedBatchOverlaySlot, len(ids))
				}
				if w.op == txnOpDelete {
					overlay[i] = txnSortedBatchOverlaySlot{kind: txnOverlayDelete}
				} else {
					overlay[i] = txnSortedBatchOverlaySlot{kind: txnOverlayValue, doc: cloneOverlayDoc(w.document)}
				}
				continue
			}
		}
		if hasLockedCache {
			docKey := unsafeStringFromBytes(id)
			if span, ok := st.lockedReadCache[docKey]; ok {
				if tx.rowLocks[txnKeyID{collection: st.name, docID: docKey}] == RowLockModeUpdate {
					if overlay == nil {
						overlay = make([]txnSortedBatchOverlaySlot, len(ids))
					}
					overlay[i] = txnSortedBatchOverlaySlot{kind: txnOverlayValue, doc: cloneOverlayDoc(st.lockedReadArena[span.start:span.end])}
				}
			}
		}
	}
	return overlay
}

// VisitSortedBatch reads ids (expected monotonically non-decreasing) in this
// transaction, honoring exact RYOW staged overlays and SI read tracking while
// using COWSortedBatchCursor + outer-leaf pinning on the underlying snapshot.
//
// The callback runs while holding the transaction lock and must not call other
// methods on the same Transaction.
func (tx *Transaction) VisitSortedBatch(
	collectionName string,
	ids [][]byte,
	dst []byte,
	visit func(idx int, id, doc []byte, found bool) error,
) error {
	return tx.RunSortedBatchRanges(context.Background(), collectionName, ids, 1, func(_ int, _ int, _ int, readSub func([]byte, func(int, []byte, []byte, bool) error) error) error {
		return readSub(dst, visit)
	})
}

// RunSortedBatchRanges reads ids inside tx, splitting snapshot lookups across
// up to workers independent sub-range readers cloned over the transaction's
// pinned native cut. Staged writes, deletes, locked-read-cache entries, and SI
// read tracking are resolved once under tx.mu before fan-out, and tx.mu stays
// held until every worker finishes and releases its sub-reader so concurrent
// transaction close or snapshot refresh cannot release or mutate tx.nativeCapture
// in place. Legacy/non-native or staged-created collections run strictly inline.
//
// The callback and visitor run while holding the transaction lock and must not
// call other methods on the same Transaction.
func (tx *Transaction) RunSortedBatchRanges(
	ctx context.Context,
	collectionName string,
	ids [][]byte,
	workers int,
	workerFn func(workerID, start, end int, readSub func(dst []byte, visit func(localIdx int, id, doc []byte, found bool) error) error) error,
) error {
	if len(ids) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.closed {
		return ErrTxnClosed
	}
	st, err := tx.ensureCollectionLocked(collectionName)
	if err != nil {
		return err
	}
	trackReads := tx.shouldTrackReadsLocked()
	for _, id := range ids {
		if len(id) == 0 {
			return errors.New("collections: document id cannot be empty")
		}
		if trackReads {
			tx.recordReadLocked(st, id)
		}
	}
	overlay := tx.snapshotSortedBatchOverlayLocked(st, ids)
	noView := st.stagedCreated || st.stagedDropped || st.view == nil
	if noView || st.view.nativeRead == nil {
		// Staged-created, dropped, or legacy non-native collection: resolve
		// strictly inline under tx.mu.
		return workerFn(0, 0, len(ids), func(dst []byte, visit func(localIdx int, id, doc []byte, found bool) error) error {
			curDst := dst
			for i, id := range ids {
				if i&255 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if overlay != nil {
					switch overlay[i].kind {
					case txnOverlayDelete:
						if err := visit(i, id, nil, false); err != nil {
							return err
						}
						continue
					case txnOverlayValue:
						out := append(curDst[:0], overlay[i].doc...)
						if out == nil {
							out = []byte{}
						}
						if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
							curDst = out[:0]
						}
						if err := visit(i, id, out, true); err != nil {
							return err
						}
						continue
					}
				}
				if noView {
					if err := visit(i, id, nil, false); err != nil {
						return err
					}
					continue
				}
				out, found, err := tx.readFromViewUncachedLocked(st, id, curDst)
				if err != nil {
					return err
				}
				if cap(out) > cap(curDst) && cap(out) <= maxSortedBatchReusedDstCap {
					curDst = out[:0]
				}
				if err := visit(i, id, out, found); err != nil {
					return err
				}
			}
			return nil
		})
	}

	if workers < 1 {
		workers = 1
	}
	if workers > len(ids) {
		workers = len(ids)
	}
	nr := st.view.nativeRead
	if columnStoreOmitPrimaryKeyIndex(nr.meta) {
		return ErrPrimaryKeyIndexOmitted
	}
	subs := make([]nativeSortedBatchSubReader, workers)
	acquired := 0
	defer func() {
		for i := 0; i < acquired; i++ {
			_ = subs[i].release()
		}
	}()
	for i := 0; i < workers; i++ {
		if sErr := nr.initSortedBatchSubReader(&subs[i]); sErr != nil {
			return sErr
		}
		acquired++
	}

	return runDisjointSortedBatchWorkers(ctx, ids, workers, func(pctx context.Context, workerID, start, end int) error {
		sub := &subs[workerID]
		subIDs := ids[start:end]
		var subOverlay []txnSortedBatchOverlaySlot
		if overlay != nil {
			subOverlay = overlay[start:end]
		}
		return workerFn(workerID, start, end, func(dst []byte, visit func(localIdx int, id, doc []byte, found bool) error) error {
			return visitTxnSubRangeWithOverlay(&sub.child, subIDs, subOverlay, dst, func(idx int, id, doc []byte, found bool) error {
				if idx&255 == 0 {
					if err := pctx.Err(); err != nil {
						return err
					}
				}
				return visit(idx, id, doc, found)
			})
		})
	})
}

func visitTxnSubRangeWithOverlay(
	child *NativeJSONRead,
	ids [][]byte,
	overlay []txnSortedBatchOverlaySlot,
	dst []byte,
	visit func(localIdx int, id, doc []byte, found bool) error,
) error {
	if overlay == nil {
		return child.visitSortedBatchOnChild(ids, dst, nil, true, func(idx int, id, doc []byte, _ DocumentFormat, found bool) error {
			if found && doc == nil {
				doc = []byte{}
			}
			return visit(idx, id, doc, found)
		})
	}
	// Fast path: collect contiguous runs of txnOverlayNone so snapshot reads
	// preserve the exact same COWSortedBatchCursor + pinned outer-leaf reuse
	// across the whole sub-range.
	var missIDs [][]byte
	var missPos []int
	for i := range ids {
		if overlay[i].kind == txnOverlayNone {
			if missIDs == nil {
				missIDs = make([][]byte, 0, len(ids)-i)
				missPos = make([]int, 0, len(ids)-i)
			}
			missIDs = append(missIDs, ids[i])
			missPos = append(missPos, i)
		}
	}
	if len(missIDs) == 0 {
		for i, id := range ids {
			if overlay[i].kind == txnOverlayDelete {
				if err := visit(i, id, nil, false); err != nil {
					return err
				}
				continue
			}
			out := append(dst[:0], overlay[i].doc...)
			if out == nil {
				out = []byte{}
			}
			if cap(out) > cap(dst) && cap(out) <= maxSortedBatchReusedDstCap {
				dst = out[:0]
			}
			if err := visit(i, id, out, true); err != nil {
				return err
			}
		}
		return nil
	}
	nextIdx := 0
	var overlayDst []byte
	emitOverlayBefore := func(limit int) error {
		for nextIdx < limit {
			id := ids[nextIdx]
			if overlay[nextIdx].kind == txnOverlayDelete {
				if err := visit(nextIdx, id, nil, false); err != nil {
					return err
				}
			} else {
				overlayDst = append(overlayDst[:0], overlay[nextIdx].doc...)
				if overlayDst == nil {
					overlayDst = []byte{}
				}
				if err := visit(nextIdx, id, overlayDst, true); err != nil {
					return err
				}
			}
			nextIdx++
		}
		return nil
	}
	err := child.visitSortedBatchOnChild(missIDs, dst, nil, true, func(mIdx int, id, doc []byte, _ DocumentFormat, found bool) error {
		origIdx := missPos[mIdx]
		if err := emitOverlayBefore(origIdx); err != nil {
			return err
		}
		nextIdx = origIdx + 1
		if found && doc == nil {
			doc = []byte{}
		}
		return visit(origIdx, id, doc, found)
	})
	if err != nil {
		return err
	}
	return emitOverlayBefore(len(ids))
}

func runDisjointSortedBatchWorkers(
	ctx context.Context,
	ids [][]byte,
	workers int,
	run func(pctx context.Context, workerID, start, end int) error,
) error {
	if workers <= 1 {
		if ctx == nil {
			ctx = context.Background()
		}
		return run(ctx, 0, 0, len(ids))
	}
	if ctx == nil {
		ctx = context.Background()
	}
	pctx, cancel := context.WithCancel(ctx)
	var (
		wg          sync.WaitGroup
		errMu       sync.Mutex
		triggerErr  error
		fallbackErr error
	)
	recordErr := func(err error, fromRun bool) {
		if err == nil {
			return
		}
		errMu.Lock()
		if fromRun {
			// Preserve the failure that initiated cancellation rather than a
			// sibling worker's derived context.Canceled error.
			if triggerErr == nil || (errors.Is(triggerErr, context.Canceled) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)) {
				triggerErr = err
			}
		} else if fallbackErr == nil {
			fallbackErr = err
		}
		errMu.Unlock()
		if fromRun {
			cancel()
		}
	}
	// On worker 0 panic, cancel siblings and wait for them to exit before
	// caller defers release sub-readers or SQL worker resources. On normal
	// exit, do NOT cancel pctx before wg.Wait() completes or sibling workers
	// still running will fail spuriously with context.Canceled.
	panicked := true
	defer func() {
		cancel()
		if panicked {
			wg.Wait()
		}
	}()

	total := len(ids)
	wg.Add(workers - 1)
	for w := 1; w < workers; w++ {
		start := (total * w) / workers
		end := (total * (w + 1)) / workers
		go func(workerID, s, e int) {
			defer wg.Done()
			if err := pctx.Err(); err != nil {
				recordErr(err, false)
				return
			}
			if err := run(pctx, workerID, s, e); err != nil {
				recordErr(err, true)
			}
		}(w, start, end)
	}
	if err := pctx.Err(); err != nil {
		recordErr(err, false)
	} else if err := run(pctx, 0, 0, total/workers); err != nil {
		recordErr(err, true)
	}
	wg.Wait()
	panicked = false
	errMu.Lock()
	retErr := triggerErr
	if retErr == nil {
		retErr = fallbackErr
	}
	errMu.Unlock()
	return retErr
}
