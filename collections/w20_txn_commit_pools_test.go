package collections

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"unsafe"
)

func w20IsolateCommitPools(t *testing.T) {
	t.Helper()

	globalTxnKeyIDSlicePool.mu.Lock()
	savedKeyFree := globalTxnKeyIDSlicePool.free
	savedKeyBytes := globalTxnKeyIDSlicePool.bytes
	globalTxnKeyIDSlicePool.free = nil
	globalTxnKeyIDSlicePool.bytes = 0
	globalTxnKeyIDSlicePool.mu.Unlock()

	globalTxnAcquiredUndoSlicePool.mu.Lock()
	savedUndoFree := globalTxnAcquiredUndoSlicePool.free
	savedUndoBytes := globalTxnAcquiredUndoSlicePool.bytes
	globalTxnAcquiredUndoSlicePool.free = nil
	globalTxnAcquiredUndoSlicePool.bytes = 0
	globalTxnAcquiredUndoSlicePool.mu.Unlock()

	globalTxnRebaseOutcomeMapPool.mu.Lock()
	savedRebaseFree := globalTxnRebaseOutcomeMapPool.free
	globalTxnRebaseOutcomeMapPool.free = nil
	globalTxnRebaseOutcomeMapPool.mu.Unlock()

	globalTxnRowLocksLargeMapPool.mu.Lock()
	savedRowLocksFree := globalTxnRowLocksLargeMapPool.free
	globalTxnRowLocksLargeMapPool.free = nil
	globalTxnRowLocksLargeMapPool.mu.Unlock()

	t.Cleanup(func() {
		globalTxnKeyIDSlicePool.mu.Lock()
		globalTxnKeyIDSlicePool.free = savedKeyFree
		globalTxnKeyIDSlicePool.bytes = savedKeyBytes
		globalTxnKeyIDSlicePool.mu.Unlock()

		globalTxnAcquiredUndoSlicePool.mu.Lock()
		globalTxnAcquiredUndoSlicePool.free = savedUndoFree
		globalTxnAcquiredUndoSlicePool.bytes = savedUndoBytes
		globalTxnAcquiredUndoSlicePool.mu.Unlock()

		globalTxnRebaseOutcomeMapPool.mu.Lock()
		globalTxnRebaseOutcomeMapPool.free = savedRebaseFree
		globalTxnRebaseOutcomeMapPool.mu.Unlock()

		globalTxnRowLocksLargeMapPool.mu.Lock()
		globalTxnRowLocksLargeMapPool.free = savedRowLocksFree
		globalTxnRowLocksLargeMapPool.mu.Unlock()
	})
}

func TestW20_TransactionSizeAndPoolConstants(t *testing.T) {
	txSize := unsafe.Sizeof(Transaction{})
	t.Logf("unsafe.Sizeof(Transaction{}) = %d bytes", txSize)
	if txSize > 296 {
		t.Fatalf("unsafe.Sizeof(Transaction{}) = %d, want <= 296", txSize)
	}
	if txnRowLocksMapPoolMaxLen != 256 {
		t.Fatalf("txnRowLocksMapPoolMaxLen = %d, want 256", txnRowLocksMapPoolMaxLen)
	}
	if txnRowLocksLargeMapPoolMaxLen != 8192 {
		t.Fatalf("txnRowLocksLargeMapPoolMaxLen = %d, want 8192", txnRowLocksLargeMapPoolMaxLen)
	}
	if txnRowLocksLargeMapPoolMaxCap != 16 {
		t.Fatalf("txnRowLocksLargeMapPoolMaxCap = %d, want 16", txnRowLocksLargeMapPoolMaxCap)
	}
	if txnKeyIDSlicePoolMaxBytes != 16<<20 {
		t.Fatalf("txnKeyIDSlicePoolMaxBytes = %d, want %d", txnKeyIDSlicePoolMaxBytes, 16<<20)
	}
	if txnKeyIDSlicePoolMinCap != 128 || txnKeyIDSlicePoolMaxCap != 16384 {
		t.Fatalf("txnKeyIDSlicePool cap bounds = [%d, %d], want [128, 16384]", txnKeyIDSlicePoolMinCap, txnKeyIDSlicePoolMaxCap)
	}
	if txnAcquiredUndoSlicePoolMaxBytes != 8<<20 {
		t.Fatalf("txnAcquiredUndoSlicePoolMaxBytes = %d, want %d", txnAcquiredUndoSlicePoolMaxBytes, 8<<20)
	}
	if txnAcquiredUndoSlicePoolMinCap != 128 || txnAcquiredUndoSlicePoolMaxCap != 16384 {
		t.Fatalf("txnAcquiredUndoSlicePool cap bounds = [%d, %d], want [128, 16384]", txnAcquiredUndoSlicePoolMinCap, txnAcquiredUndoSlicePoolMaxCap)
	}
	if txnRebaseOutcomeMapPoolMaxCap != 64 || txnRebaseOutcomeMapPoolMaxLen != 8192 {
		t.Fatalf("txnRebaseOutcomeMapPool bounds = (cap=%d, maxLen=%d), want (64, 8192)", txnRebaseOutcomeMapPoolMaxCap, txnRebaseOutcomeMapPoolMaxLen)
	}
}

func TestW20_TxnKeyIDSliceStrongPool_GCByteCapClearAndNoInlineReturn(t *testing.T) {
	var p txnKeyIDSliceStrongPool

	// 1. Rejection of < minCap and > maxCap.
	p.put(make([]txnKeyID, 0, 4))
	p.put(make([]txnKeyID, 0, txnKeyIDSlicePoolMinCap-1))
	p.put(make([]txnKeyID, 0, txnKeyIDSlicePoolMaxCap+1))
	p.mu.Lock()
	if len(p.free) != 0 || p.bytes != 0 {
		p.mu.Unlock()
		t.Fatalf("expected out-of-range slices rejected, got free=%d bytes=%d", len(p.free), p.bytes)
	}
	p.mu.Unlock()

	// 2. Clear-up-to-cap and GC survival.
	s := p.get(256)
	if cap(s) != 256 || len(s) != 0 {
		t.Fatalf("get(256) len=%d cap=%d, want (0, 256)", len(s), cap(s))
	}
	for i := 0; i < 64; i++ {
		s = append(s, txnKeyID{collection: "c", docID: fmt.Sprintf("k%d", i)})
	}
	ptrBefore := uintptr(unsafe.Pointer(&s[:cap(s)][0]))
	// Slice to [:0] before put to verify put clears up to cap(s), not just len(s).
	p.put(s[:0])

	runtime.GC()
	runtime.GC()

	reused := p.get(200)
	ptrAfter := uintptr(unsafe.Pointer(&reused[:cap(reused)][0]))
	if ptrAfter != ptrBefore {
		t.Fatalf("pooled []txnKeyID did not survive GC: ptrBefore=%#x ptrAfter=%#x", ptrBefore, ptrAfter)
	}
	full := reused[:cap(reused)]
	for i := range full {
		if full[i].collection != "" || full[i].docID != "" {
			t.Fatalf("element %d not cleared before put: %+v", i, full[i])
		}
	}

	// 3. Strict 16 MiB byte cap.
	elemSize := int64(unsafe.Sizeof(txnKeyID{}))
	sliceBytes := int64(txnKeyIDSlicePoolMaxCap) * elemSize
	maxFit := int(txnKeyIDSlicePoolMaxBytes / sliceBytes)
	for i := 0; i < maxFit+8; i++ {
		p.put(make([]txnKeyID, 0, txnKeyIDSlicePoolMaxCap))
	}
	p.mu.Lock()
	gotBytes := p.bytes
	gotLen := len(p.free)
	p.mu.Unlock()
	if gotBytes > txnKeyIDSlicePoolMaxBytes {
		t.Fatalf("pool bytes %d exceeded cap %d", gotBytes, txnKeyIDSlicePoolMaxBytes)
	}
	if gotLen != maxFit {
		t.Fatalf("pool len = %d, want %d (maxFit)", gotLen, maxFit)
	}

	// 4. prep.resetHookState() MUST NEVER return inline hookReservedKeysBuf[:] (cap 4),
	// and MUST return pooled slices (cap >= 128 && cap <= 16384).
	w20IsolateCommitPools(t)
	var prep txnNativeCommitPrep
	prep.hookReservedKeys = append(prep.hookReservedKeysBuf[:0], txnKeyID{collection: "c", docID: "k1"})
	prep.resetHookState()
	globalTxnKeyIDSlicePool.mu.Lock()
	if len(globalTxnKeyIDSlicePool.free) != 0 {
		got := len(globalTxnKeyIDSlicePool.free)
		globalTxnKeyIDSlicePool.mu.Unlock()
		t.Fatalf("inline hookReservedKeysBuf was returned to globalTxnKeyIDSlicePool (free=%d)", got)
	}
	globalTxnKeyIDSlicePool.mu.Unlock()

	pooled := globalTxnKeyIDSlicePool.get(256)
	pooled = append(pooled, txnKeyID{collection: "c", docID: "k2"})
	prep.hookReservedKeys = pooled
	prep.resetHookState()
	runtime.GC()
	globalTxnKeyIDSlicePool.mu.Lock()
	gotFree := len(globalTxnKeyIDSlicePool.free)
	globalTxnKeyIDSlicePool.mu.Unlock()
	if gotFree != 1 {
		t.Fatalf("pooled hookReservedKeys not returned by resetHookState: free=%d, want 1", gotFree)
	}
}

func TestW20_StrongSlicePools_SmallToLargeDisplacement(t *testing.T) {
	t.Run("txnKeyIDSliceStrongPool", func(t *testing.T) {
		var p txnKeyIDSliceStrongPool
		elemSize := int64(unsafe.Sizeof(txnKeyID{}))
		// Put one medium (512) slice, then fill the rest of the 16 MiB cap with
		// small (128) slices so p.bytes == txnKeyIDSlicePoolMaxBytes.
		med := make([]txnKeyID, 0, 512)
		medPtr := uintptr(unsafe.Pointer(&med[:cap(med)][0]))
		p.put(med)
		smallBytes := int64(txnKeyIDSlicePoolMinCap) * elemSize
		remSmall := int((txnKeyIDSlicePoolMaxBytes - int64(512)*elemSize) / smallBytes)
		for i := 0; i < remSmall; i++ {
			p.put(make([]txnKeyID, 0, txnKeyIDSlicePoolMinCap))
		}
		p.mu.Lock()
		if p.bytes != txnKeyIDSlicePoolMaxBytes {
			got := p.bytes
			p.mu.Unlock()
			t.Fatalf("setup bytes=%d, want %d", got, txnKeyIDSlicePoolMaxBytes)
		}
		p.mu.Unlock()

		// Putting a larger (2048) slice must displace smallest-first (cap 128),
		// keeping the cap-512 slice intact and staying <= 16 MiB.
		large := make([]txnKeyID, 0, 2048)
		largePtr := uintptr(unsafe.Pointer(&large[:cap(large)][0]))
		p.put(large)

		p.mu.Lock()
		if p.bytes > txnKeyIDSlicePoolMaxBytes {
			got := p.bytes
			p.mu.Unlock()
			t.Fatalf("post-displacement bytes=%d exceeded cap %d", got, txnKeyIDSlicePoolMaxBytes)
		}
		foundMed := false
		for _, e := range p.free {
			if uintptr(unsafe.Pointer(&e[:cap(e)][0])) == medPtr {
				foundMed = true
				break
			}
		}
		p.mu.Unlock()
		if !foundMed {
			t.Fatalf("smallest-first eviction unexpectedly evicted cap-512 slice while cap-128 slices remained")
		}

		gotLarge := p.get(2048)
		if uintptr(unsafe.Pointer(&gotLarge[:cap(gotLarge)][0])) != largePtr {
			t.Fatalf("displaced large slice was not returned by get(2048)")
		}

		// When filled with maxCap slices, putting a smaller or equal slice must
		// reject without mutating p.free or p.bytes.
		var pFull txnKeyIDSliceStrongPool
		maxSliceBytes := int64(txnKeyIDSlicePoolMaxCap) * elemSize
		maxFit := int(txnKeyIDSlicePoolMaxBytes / maxSliceBytes)
		for i := 0; i < maxFit; i++ {
			pFull.put(make([]txnKeyID, 0, txnKeyIDSlicePoolMaxCap))
		}
		pFull.mu.Lock()
		wantLen, wantBytes := len(pFull.free), pFull.bytes
		pFull.mu.Unlock()
		pFull.put(make([]txnKeyID, 0, 512))
		pFull.put(make([]txnKeyID, 0, txnKeyIDSlicePoolMaxCap))
		pFull.mu.Lock()
		if len(pFull.free) != wantLen || pFull.bytes != wantBytes {
			gotLen, gotBytes := len(pFull.free), pFull.bytes
			pFull.mu.Unlock()
			t.Fatalf("reject mutated full pool: got (len=%d, bytes=%d), want (%d, %d)", gotLen, gotBytes, wantLen, wantBytes)
		}
		pFull.mu.Unlock()
	})

	t.Run("txnAcquiredUndoSliceStrongPool", func(t *testing.T) {
		var p txnAcquiredUndoSliceStrongPool
		elemSize := int64(unsafe.Sizeof(txnAcquiredUndo{}))
		med := make([]txnAcquiredUndo, 0, 512)
		medPtr := uintptr(unsafe.Pointer(&med[:cap(med)][0]))
		p.put(med)
		smallBytes := int64(txnAcquiredUndoSlicePoolMinCap) * elemSize
		remSmall := int((txnAcquiredUndoSlicePoolMaxBytes - int64(512)*elemSize) / smallBytes)
		for i := 0; i < remSmall; i++ {
			p.put(make([]txnAcquiredUndo, 0, txnAcquiredUndoSlicePoolMinCap))
		}

		large := make([]txnAcquiredUndo, 0, 2048)
		largePtr := uintptr(unsafe.Pointer(&large[:cap(large)][0]))
		p.put(large)

		p.mu.Lock()
		if p.bytes > txnAcquiredUndoSlicePoolMaxBytes {
			got := p.bytes
			p.mu.Unlock()
			t.Fatalf("post-displacement bytes=%d exceeded cap %d", got, txnAcquiredUndoSlicePoolMaxBytes)
		}
		foundMed := false
		for _, e := range p.free {
			if uintptr(unsafe.Pointer(&e[:cap(e)][0])) == medPtr {
				foundMed = true
				break
			}
		}
		p.mu.Unlock()
		if !foundMed {
			t.Fatalf("smallest-first eviction unexpectedly evicted cap-512 slice while cap-128 slices remained")
		}

		gotLarge := p.get(2048)
		if uintptr(unsafe.Pointer(&gotLarge[:cap(gotLarge)][0])) != largePtr {
			t.Fatalf("displaced large slice was not returned by get(2048)")
		}

		// When filled with maxCap slices, putting a smaller slice that exceeds
		// the remaining byte slack (or an equal maxCap slice) must reject
		// without mutating p.free or p.bytes.
		var pFull txnAcquiredUndoSliceStrongPool
		maxSliceBytes := int64(txnAcquiredUndoSlicePoolMaxCap) * elemSize
		maxFit := int(txnAcquiredUndoSlicePoolMaxBytes / maxSliceBytes)
		for i := 0; i < maxFit; i++ {
			pFull.put(make([]txnAcquiredUndo, 0, txnAcquiredUndoSlicePoolMaxCap))
		}
		pFull.mu.Lock()
		wantLen, wantBytes := len(pFull.free), pFull.bytes
		pFull.mu.Unlock()
		rejectSmallerCap := int((txnAcquiredUndoSlicePoolMaxBytes-wantBytes)/elemSize) + 1
		if rejectSmallerCap < txnAcquiredUndoSlicePoolMinCap {
			rejectSmallerCap = txnAcquiredUndoSlicePoolMinCap
		}
		if rejectSmallerCap >= txnAcquiredUndoSlicePoolMaxCap {
			t.Fatalf("unexpected rejectSmallerCap=%d >= maxCap=%d", rejectSmallerCap, txnAcquiredUndoSlicePoolMaxCap)
		}
		pFull.put(make([]txnAcquiredUndo, 0, rejectSmallerCap))
		pFull.put(make([]txnAcquiredUndo, 0, txnAcquiredUndoSlicePoolMaxCap))
		pFull.mu.Lock()
		if len(pFull.free) != wantLen || pFull.bytes != wantBytes {
			gotLen, gotBytes := len(pFull.free), pFull.bytes
			pFull.mu.Unlock()
			t.Fatalf("reject mutated full pool: got (len=%d, bytes=%d), want (%d, %d)", gotLen, gotBytes, wantLen, wantBytes)
		}
		pFull.mu.Unlock()
	})
}

func TestW20_AcquireRebaseLocks_LazyCheckoutWhenFullyLocked(t *testing.T) {
	w20IsolateCommitPools(t)
	ctx := context.Background()

	mgr, _ := w13_3_openNativeManager(t, DocumentFormatJSON, "w20_lazy")
	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	defer func() { _ = tx.Abort() }()

	tx.mu.Lock()
	st, err := tx.ensureCollectionLocked("w20_lazy")
	if err != nil {
		tx.mu.Unlock()
		t.Fatalf("ensureCollectionLocked: %v", err)
	}
	st.rebases = map[string]TxnReadCommittedRebaseFunc{
		"ord_1": func(liveDoc []byte) ([]byte, bool, error) { return liveDoc, false, nil },
		"ord_2": func(liveDoc []byte) ([]byte, bool, error) { return liveDoc, false, nil },
	}
	batchHandle := &txnRebaseBatchHandle{}
	st.staged.setWriteString("idx_1", txnStagedWrite{op: txnOpPut, rebaseBatch: batchHandle})
	st.indexedRebaseCount = 1

	tx.ensureRowLocksMapLocked(4)
	tx.setRowLockLocked(txnKeyID{collection: "w20_lazy", docID: "ord_1"}, RowLockModeUpdate)
	tx.setRowLockLocked(txnKeyID{collection: "w20_lazy", docID: "ord_2"}, RowLockModeUpdate)
	tx.setRowLockLocked(txnKeyID{collection: "w20_lazy", docID: "idx_1"}, RowLockModeUpdate)
	tx.hasRowLocks = true

	// Call acquireRebaseLocksForCommitLocked: all ordinary + indexed rebase keys
	// are already exclusively locked, so neither pool may be touched.
	if err := tx.acquireRebaseLocksForCommitLocked(ctx); err != nil {
		tx.mu.Unlock()
		t.Fatalf("acquireRebaseLocksForCommitLocked: %v", err)
	}
	tx.mu.Unlock()

	globalTxnKeyIDSlicePool.mu.Lock()
	keyFree := len(globalTxnKeyIDSlicePool.free)
	globalTxnKeyIDSlicePool.mu.Unlock()
	globalTxnAcquiredUndoSlicePool.mu.Lock()
	undoFree := len(globalTxnAcquiredUndoSlicePool.free)
	globalTxnAcquiredUndoSlicePool.mu.Unlock()
	if keyFree != 0 || undoFree != 0 {
		t.Fatalf("fully-locked tx checked out pooled slices: keyFree=%d undoFree=%d, want (0, 0)", keyFree, undoFree)
	}
}

func TestW20_TxnAcquiredUndoSliceStrongPool_GCByteCapAndClear(t *testing.T) {
	var p txnAcquiredUndoSliceStrongPool

	// Out-of-range caps must be ignored.
	p.put(make([]txnAcquiredUndo, 0, txnAcquiredUndoSlicePoolMinCap-1))
	p.put(make([]txnAcquiredUndo, 0, txnAcquiredUndoSlicePoolMaxCap+1))
	p.mu.Lock()
	if len(p.free) != 0 || p.bytes != 0 {
		p.mu.Unlock()
		t.Fatalf("expected out-of-range slices rejected, got free=%d bytes=%d", len(p.free), p.bytes)
	}
	p.mu.Unlock()

	// GC survival + clear-up-to-cap.
	s := p.get(256)
	for i := 0; i < 32; i++ {
		s = append(s, txnAcquiredUndo{
			key:     txnKeyID{collection: "c", docID: fmt.Sprintf("u%d", i)},
			prev:    RowLockModeUpdate,
			existed: true,
		})
	}
	ptrBefore := uintptr(unsafe.Pointer(&s[:cap(s)][0]))
	p.put(s[:0])

	runtime.GC()
	runtime.GC()

	reused := p.get(128)
	ptrAfter := uintptr(unsafe.Pointer(&reused[:cap(reused)][0]))
	if ptrAfter != ptrBefore {
		t.Fatalf("pooled []txnAcquiredUndo did not survive GC: ptrBefore=%#x ptrAfter=%#x", ptrBefore, ptrAfter)
	}
	full := reused[:cap(reused)]
	for i := range full {
		if full[i].key.collection != "" || full[i].key.docID != "" || full[i].existed || full[i].prev != 0 {
			t.Fatalf("element %d not cleared before put: %+v", i, full[i])
		}
	}

	// Strict 8 MiB byte cap.
	elemSize := int64(unsafe.Sizeof(txnAcquiredUndo{}))
	sliceBytes := int64(txnAcquiredUndoSlicePoolMaxCap) * elemSize
	maxFit := int(txnAcquiredUndoSlicePoolMaxBytes / sliceBytes)
	for i := 0; i < maxFit+6; i++ {
		p.put(make([]txnAcquiredUndo, 0, txnAcquiredUndoSlicePoolMaxCap))
	}
	p.mu.Lock()
	gotBytes := p.bytes
	gotLen := len(p.free)
	p.mu.Unlock()
	if gotBytes > txnAcquiredUndoSlicePoolMaxBytes {
		t.Fatalf("pool bytes %d exceeded cap %d", gotBytes, txnAcquiredUndoSlicePoolMaxBytes)
	}
	if gotLen != maxFit {
		t.Fatalf("pool len = %d, want %d", gotLen, maxFit)
	}
}

func TestW20_TxnRebaseOutcomeMapPool_GCCapClearAndOversizedDrop(t *testing.T) {
	var p txnRebaseOutcomeMapPool

	// GC survival and clear on put.
	m := p.get(32)
	m[txnKeyID{collection: "c", docID: "k1"}] = txnRebaseOutcome{changed: true, doc: []byte(`{"v":1}`)}
	p.put(m)

	runtime.GC()
	runtime.GC()

	p.mu.Lock()
	if len(p.free) != 1 {
		p.mu.Unlock()
		t.Fatalf("expected 1 pooled map after GC, got %d", len(p.free))
	}
	p.mu.Unlock()

	reused := p.get(32)
	if len(reused) != 0 {
		t.Fatalf("reused map not cleared: len=%d", len(reused))
	}

	// Oversized map (> 8192 entries) must drop to GC.
	big := make(map[txnKeyID]txnRebaseOutcome, txnRebaseOutcomeMapPoolMaxLen+1)
	for i := 0; i <= txnRebaseOutcomeMapPoolMaxLen; i++ {
		big[txnKeyID{collection: "c", docID: fmt.Sprintf("b%d", i)}] = txnRebaseOutcome{changed: true}
	}
	p.put(big)
	p.mu.Lock()
	if len(p.free) != 0 {
		p.mu.Unlock()
		t.Fatalf("oversized map was pooled: len(free)=%d", len(p.free))
	}
	p.mu.Unlock()

	// Strict max 16 maps cap.
	for i := 0; i < txnRebaseOutcomeMapPoolMaxCap+10; i++ {
		p.put(make(map[txnKeyID]txnRebaseOutcome, 32))
	}
	p.mu.Lock()
	gotCap := len(p.free)
	p.mu.Unlock()
	if gotCap != txnRebaseOutcomeMapPoolMaxCap {
		t.Fatalf("pool len = %d, want max cap %d", gotCap, txnRebaseOutcomeMapPoolMaxCap)
	}
}

func TestW20_RowLocksLargeMapPool_TiersGCSurvivalAndReleasePath(t *testing.T) {
	w20IsolateCommitPools(t)

	// 1. Direct pool cap & oversized drop check.
	var p txnRowLocksLargeMapPool
	for i := 0; i < txnRowLocksLargeMapPoolMaxCap+8; i++ {
		p.put(make(map[txnKeyID]RowLockMode, 512))
	}
	p.mu.Lock()
	if len(p.free) != txnRowLocksLargeMapPoolMaxCap {
		got := len(p.free)
		p.mu.Unlock()
		t.Fatalf("direct pool len = %d, want %d", got, txnRowLocksLargeMapPoolMaxCap)
	}
	p.mu.Unlock()

	// 2. Tier 1 (hint 512) returned by releaseRowLocksLocked() and survives GC.
	var tx1 Transaction
	tx1.ensureRowLocksMapLocked(512)
	if tx1.rowLocksPoolTier != txnRowLocksPoolTierLarge {
		t.Fatalf("hint=512 tier=%d, want %d", tx1.rowLocksPoolTier, txnRowLocksPoolTierLarge)
	}
	for i := 0; i < 300; i++ {
		tx1.setRowLockLocked(txnKeyID{collection: "c", docID: fmt.Sprintf("k%d", i)}, RowLockModeUpdate)
	}
	tx1.releaseRowLocksLocked()
	if tx1.rowLocks != nil || tx1.rowLocksPoolTier != txnRowLocksPoolTierSmall {
		t.Fatalf("post-release state invalid: rowLocks=%v tier=%d", tx1.rowLocks, tx1.rowLocksPoolTier)
	}
	runtime.GC()
	runtime.GC()
	globalTxnRowLocksLargeMapPool.mu.Lock()
	if len(globalTxnRowLocksLargeMapPool.free) != 1 {
		got := len(globalTxnRowLocksLargeMapPool.free)
		globalTxnRowLocksLargeMapPool.mu.Unlock()
		t.Fatalf("expected 1 tier-1 map in large pool after GC, got %d", got)
	}
	globalTxnRowLocksLargeMapPool.mu.Unlock()

	// Next tier-1 tx reuses that cleared map.
	var tx2 Transaction
	tx2.ensureRowLocksMapLocked(512)
	if len(tx2.rowLocks) != 0 {
		t.Fatalf("reused tier-1 rowLocks map not cleared: len=%d", len(tx2.rowLocks))
	}
	globalTxnRowLocksLargeMapPool.mu.Lock()
	if len(globalTxnRowLocksLargeMapPool.free) != 0 {
		got := len(globalTxnRowLocksLargeMapPool.free)
		globalTxnRowLocksLargeMapPool.mu.Unlock()
		t.Fatalf("expected empty large pool after tx2 acquired map, got %d", got)
	}
	globalTxnRowLocksLargeMapPool.mu.Unlock()
	tx2.releaseRowLocksLocked()

	// 3. Promotion from Tier 0 -> Tier 1 via setRowLockLocked returns to large pool.
	globalTxnRowLocksLargeMapPool.mu.Lock()
	globalTxnRowLocksLargeMapPool.free = nil
	globalTxnRowLocksLargeMapPool.mu.Unlock()
	var tx3 Transaction
	tx3.ensureRowLocksMapLocked(16)
	if tx3.rowLocksPoolTier != txnRowLocksPoolTierSmall {
		t.Fatalf("hint=16 tier=%d, want %d", tx3.rowLocksPoolTier, txnRowLocksPoolTierSmall)
	}
	for i := 0; i < txnRowLocksMapPoolMaxLen+10; i++ {
		tx3.setRowLockLocked(txnKeyID{collection: "c", docID: fmt.Sprintf("p%d", i)}, RowLockModeUpdate)
	}
	if tx3.rowLocksPoolTier != txnRowLocksPoolTierLarge {
		t.Fatalf("promoted tier=%d, want %d", tx3.rowLocksPoolTier, txnRowLocksPoolTierLarge)
	}
	tx3.releaseRowLocksLocked()
	globalTxnRowLocksLargeMapPool.mu.Lock()
	if len(globalTxnRowLocksLargeMapPool.free) != 1 {
		got := len(globalTxnRowLocksLargeMapPool.free)
		globalTxnRowLocksLargeMapPool.mu.Unlock()
		t.Fatalf("promoted tier-1 map not returned to large pool: free=%d", got)
	}
	globalTxnRowLocksLargeMapPool.mu.Unlock()

	// 4. Tier 2 (oversized > 8192) drops to GC even if entries are deleted below 8192.
	globalTxnRowLocksLargeMapPool.mu.Lock()
	globalTxnRowLocksLargeMapPool.free = nil
	globalTxnRowLocksLargeMapPool.mu.Unlock()
	var tx4 Transaction
	tx4.ensureRowLocksMapLocked(txnRowLocksLargeMapPoolMaxLen + 1)
	if tx4.rowLocksPoolTier != txnRowLocksPoolTierOversized {
		t.Fatalf("oversized hint tier=%d, want %d", tx4.rowLocksPoolTier, txnRowLocksPoolTierOversized)
	}
	tx4.setRowLockLocked(txnKeyID{collection: "c", docID: "only_one"}, RowLockModeUpdate)
	tx4.releaseRowLocksLocked()
	globalTxnRowLocksLargeMapPool.mu.Lock()
	if len(globalTxnRowLocksLargeMapPool.free) != 0 {
		got := len(globalTxnRowLocksLargeMapPool.free)
		globalTxnRowLocksLargeMapPool.mu.Unlock()
		t.Fatalf("oversized tier-2 map was pooled: free=%d", got)
	}
	globalTxnRowLocksLargeMapPool.mu.Unlock()
}

func TestW20_BatchDocChunksInternAndRecycleUnderContendedRebaseLock(t *testing.T) {
	w19IsolateBatchChunkPool(t)
	ctx := context.Background()

	mgr, _ := w13_3_openNativeManager(t, DocumentFormatJSON, "w20_intern")

	// Start tx1, stage a multi-row InsertBatch so tx1.hotScratch.batchDocChunks
	// is populated and docIDs are backed by a pooled 64 KiB chunk.
	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	ids, docs := w19MakeBatchFixtures(16, 64, "w20_ch")
	if err := tx1.InsertBatch("w20_intern", ids, docs); err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx1 InsertBatch: %v", err)
	}

	tx1.mu.Lock()
	st1 := tx1.collectionState("w20_intern")
	targetID := string(ids[0])
	w, _ := st1.staged.getWriteString(targetID)
	// Install a synthetic batchDocChunks-backed rebase key in st1.rebases and
	// invoke the actual production acquireRebaseLocksForCommitLocked path.
	chunkBackedKey := unsafeStringFromBytes(w.docID)
	chunkPtr := uintptr(unsafe.Pointer(unsafe.StringData(chunkBackedKey)))
	if st1.rebases == nil {
		st1.rebases = make(map[string]TxnReadCommittedRebaseFunc, 1)
	}
	st1.rebases[chunkBackedKey] = func(liveDoc []byte) ([]byte, bool, error) {
		return liveDoc, false, nil
	}
	numChunks := len(tx1.hotScratch.batchDocChunks)
	if err := tx1.acquireRebaseLocksForCommitLocked(ctx); err != nil {
		tx1.mu.Unlock()
		_ = tx1.Abort()
		t.Fatalf("tx1 acquireRebaseLocksForCommitLocked: %v", err)
	}
	tx1.mu.Unlock()

	// Verify the lock key stored in txnRowLockTable was interned out of
	// batchDocChunks into rowLockKeyScratch (different backing pointer).
	tbl := getRowLockTable(mgr)
	lookupKey := txnKeyID{collection: "w20_intern", docID: targetID}
	shard := &tbl.shards[txnRowLockShardIndex(lookupKey)]
	shard.mu.Lock()
	entryBefore := shard.locks[lookupKey]
	var storedKeyBefore txnKeyID
	for k, v := range shard.locks {
		if v == entryBefore {
			storedKeyBefore = k
			break
		}
	}
	shard.mu.Unlock()
	if entryBefore == nil || entryBefore.owner != tx1 || storedKeyBefore != lookupKey {
		_ = tx1.Abort()
		t.Fatalf("acquireRebaseLocksForCommitLocked did not acquire expected lock: entry=%v storedKey=%+v", entryBefore, storedKeyBefore)
	}
	if uintptr(unsafe.Pointer(unsafe.StringData(storedKeyBefore.docID))) == chunkPtr {
		_ = tx1.Abort()
		t.Fatalf("txnRowLockTable key still aliases batchDocChunks (ptr=%#x)", chunkPtr)
	}

	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	tx2Done := make(chan error, 1)
	go func() {
		acq, lerr := tx2.LockKey(ctx, "w20_intern", ids[0], RowLockModeUpdate, false, false)
		if lerr != nil {
			tx2Done <- lerr
			return
		}
		if !acq {
			tx2Done <- errors.New("tx2 did not acquire handed-off lock")
			return
		}
		tx2Done <- nil
	}()
	for {
		tbl.waitMu.Lock()
		n := len(tbl.waiting)
		tbl.waitMu.Unlock()
		if n > 0 {
			break
		}
		runtime.Gosched()
	}

	globalTxnBatchDocChunkPool.mu.Lock()
	globalTxnBatchDocChunkPool.free = nil
	globalTxnBatchDocChunkPool.mu.Unlock()

	if err := tx1.Abort(); err != nil {
		<-tx2Done
		_ = tx2.Abort()
		t.Fatalf("tx1 Abort: %v", err)
	}
	if err := <-tx2Done; err != nil {
		_ = tx2.Abort()
		t.Fatalf("tx2 LockKey: %v", err)
	}

	recycled := w19SnapshotBatchChunkPoolFree()
	if len(recycled) != numChunks {
		_ = tx2.Abort()
		t.Fatalf("recycled chunks = %d, want %d", len(recycled), numChunks)
	}
	for _, ch := range recycled {
		for i := range ch {
			ch[i] = 0xAA
		}
	}

	shard.mu.Lock()
	entry := shard.locks[lookupKey]
	var storedKeyAfter txnKeyID
	for k, v := range shard.locks {
		if v == entry {
			storedKeyAfter = k
			break
		}
	}
	shard.mu.Unlock()
	if entry == nil || entry.owner != tx2 || storedKeyAfter != lookupKey {
		_ = tx2.Abort()
		t.Fatalf("handed-off lock entry corrupted after poisoning recycled batchDocChunks: entry=%v storedKey=%+v", entry, storedKeyAfter)
	}
	if err := tx2.Abort(); err != nil {
		t.Fatalf("tx2 Abort: %v", err)
	}
}

func TestW20_CommitPools_EndToEndRebaseConflictAndConcurrentRace(t *testing.T) {
	w20IsolateCommitPools(t)
	ctx := context.Background()

	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "w20_e2e")
	col := cols[0]

	const numKeys = 16
	ids := make([][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		ids[i] = []byte(fmt.Sprintf("k%03d", i))
		doc := []byte(fmt.Sprintf(`{"_id":"k%03d","count":0}`, i))
		if _, err := col.Insert(ids[i], doc); err != nil {
			t.Fatalf("seed Insert %d: %v", i, err)
		}
	}

	incCount := func(liveDoc []byte) ([]byte, bool, error) {
		var m map[string]any
		if err := json.Unmarshal(liveDoc, &m); err != nil {
			return nil, false, err
		}
		v, _ := m["count"].(float64)
		m["count"] = int(v) + 1
		out, err := json.Marshal(m)
		if err != nil {
			return nil, false, err
		}
		return out, true, nil
	}

	// Sequential warm-up commit exercising pooled hookReservedKeys, rebase
	// lock slices (keys + acquired), and attemptRebaseUpdates map. Acquire a
	// non-rebase row lock on a dummy key so txWarm takes the per-key lock
	// acquisition path (populating globalTxnAcquiredUndoSlicePool) while the
	// concurrent stress loop below exercises the lock-free fast-rebase epoch path.
	txWarm, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction warm: %v", err)
	}
	if locked, lerr := txWarm.LockKey(ctx, "w20_e2e", []byte("w20_warm_fence"), RowLockModeUpdate, false, false); lerr != nil || !locked {
		_ = txWarm.Abort()
		t.Fatalf("warm LockKey: locked=%v err=%v", locked, lerr)
	}
	for i := 0; i < numKeys; i++ {
		matched, changed, rerr := txWarm.StageReadCommittedRebase("w20_e2e", ids[i], incCount)
		if rerr != nil || !matched || !changed {
			_ = txWarm.Abort()
			t.Fatalf("warm rebase[%d]: matched=%v changed=%v err=%v", i, matched, changed, rerr)
		}
	}
	if err := txWarm.Commit(ctx); err != nil {
		t.Fatalf("warm Commit: %v", err)
	}

	runtime.GC()
	globalTxnKeyIDSlicePool.mu.Lock()
	keyFree := len(globalTxnKeyIDSlicePool.free)
	globalTxnKeyIDSlicePool.mu.Unlock()
	globalTxnAcquiredUndoSlicePool.mu.Lock()
	undoFree := len(globalTxnAcquiredUndoSlicePool.free)
	globalTxnAcquiredUndoSlicePool.mu.Unlock()
	globalTxnRebaseOutcomeMapPool.mu.Lock()
	rebaseFree := len(globalTxnRebaseOutcomeMapPool.free)
	globalTxnRebaseOutcomeMapPool.mu.Unlock()
	if keyFree == 0 || undoFree == 0 || rebaseFree == 0 {
		t.Fatalf("expected commit pools populated after rebase commit+GC: keyFree=%d undoFree=%d rebaseFree=%d", keyFree, undoFree, rebaseFree)
	}

	// Concurrent contended rebase commits across multiple goroutines (-race).
	const workers = 6
	const rounds = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				for attempt := 0; attempt < 20; attempt++ {
					tx, berr := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
					if berr != nil {
						errCh <- fmt.Errorf("worker %d round %d begin: %w", workerID, r, berr)
						return
					}
					for i := 0; i < numKeys; i++ {
						idx := (i + workerID) % numKeys
						matched, changed, rerr := tx.StageReadCommittedRebase("w20_e2e", ids[idx], incCount)
						if rerr != nil || !matched || !changed {
							_ = tx.Abort()
							errCh <- fmt.Errorf("worker %d round %d rebase[%d]: matched=%v changed=%v err=%v", workerID, r, idx, matched, changed, rerr)
							return
						}
					}
					cerr := tx.Commit(ctx)
					if cerr == nil {
						break
					}
					_ = tx.Abort()
					if errors.Is(cerr, ErrTxnConflict) {
						continue
					}
					errCh <- fmt.Errorf("worker %d round %d commit: %w", workerID, r, cerr)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	wantCount := 1 + workers*rounds
	for i := 0; i < numKeys; i++ {
		raw, gerr := col.Get(ids[i])
		if gerr != nil {
			t.Fatalf("col.Get(%q): %v", ids[i], gerr)
		}
		var m map[string]any
		if uerr := json.Unmarshal(raw, &m); uerr != nil {
			t.Fatalf("Unmarshal(%q): %v", ids[i], uerr)
		}
		gotCount := int(m["count"].(float64))
		if gotCount != wantCount {
			t.Fatalf("key %q count = %d, want %d", ids[i], gotCount, wantCount)
		}
	}
}

func BenchmarkW20_CommitPools_WithPeriodicGC(b *testing.B) {
	b.Run("KeyIDSlicePool_512", func(b *testing.B) {
		var p txnKeyIDSliceStrongPool
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i&1023 == 0 {
				runtime.GC()
			}
			s := p.get(512)
			for j := 0; j < 64; j++ {
				s = append(s, txnKeyID{collection: "c", docID: "k"})
			}
			p.put(s)
		}
	})

	b.Run("AcquiredUndoSlicePool_512", func(b *testing.B) {
		var p txnAcquiredUndoSliceStrongPool
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i&1023 == 0 {
				runtime.GC()
			}
			s := p.get(512)
			for j := 0; j < 64; j++ {
				s = append(s, txnAcquiredUndo{key: txnKeyID{collection: "c", docID: "k"}, prev: RowLockModeUpdate, existed: true})
			}
			p.put(s)
		}
	})

	b.Run("RebaseOutcomeMapPool_256", func(b *testing.B) {
		var p txnRebaseOutcomeMapPool
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i&1023 == 0 {
				runtime.GC()
			}
			m := p.get(256)
			m[txnKeyID{collection: "c", docID: "k"}] = txnRebaseOutcome{changed: true}
			p.put(m)
		}
	})

	b.Run("RowLocksLargeMapPool_512", func(b *testing.B) {
		var p txnRowLocksLargeMapPool
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if i&1023 == 0 {
				runtime.GC()
			}
			m := p.get(512)
			m[txnKeyID{collection: "c", docID: "k"}] = RowLockModeUpdate
			p.put(m)
		}
	})
}
