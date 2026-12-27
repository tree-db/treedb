package collections

import (
	"bytes"
	"context"
	"errors"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"

	backenddb "treedb.dev/engine/db"
	"treedb.dev/internal/memtable"
)

func TestW15_2_TransactionSizeAndRowLockScratchDecoupled(t *testing.T) {
	size := unsafe.Sizeof(Transaction{})
	t.Logf("unsafe.Sizeof(Transaction{}) = %d bytes", size)
	if size > 312 {
		t.Fatalf("unsafe.Sizeof(Transaction{}) = %d, want <= 312", size)
	}

	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "accounts")
	col := cols[0]
	keyID := []byte("contended-row-01")
	if _, err := col.Insert(keyID, w13_3_makeDoc("contended-row-01", 1)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	// Disable GC so sync.Pool retains sentinel pointers deterministically.
	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	// Part 1: Verify contended SELECT ... FOR UPDATE wait/handoff STILL returns
	// txnHotScratch (docCloneInline 2048 B + readBuf + docIDBuf) to
	// txnHotScratchPool while dropping only the tiny txnRowLockKeyScratch and
	// preserving handed-off key bytes across aggressive reuse of both pools.
	// Swap txnHotScratchPool.New (never copying sync.Pool) BEFORE spawning tx2
	// so there is zero race on the pool and zero copylocks vet warning. Retry
	// up to 16 rounds because Go's -race runtime intentionally drops ~25% of
	// sync.Pool Put/Get operations.
	var hotPoolNewCalls atomic.Int64
	savedHotNew := txnHotScratchPool.New
	txnHotScratchPool.New = func() any {
		hotPoolNewCalls.Add(1)
		return new(txnHotScratch)
	}
	defer func() { txnHotScratchPool.New = savedHotNew }()

	tbl := getRowLockTable(mgr)
	reusedHotScratch := false
	for attempt := 0; attempt < 16 && !reusedHotScratch; attempt++ {
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin tx1: %v", err)
		}
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			_ = tx1.Abort()
			t.Fatalf("begin tx2: %v", err)
		}

		// Force tx1 to hold a real pooled txnHotScratch and a rowLockKeyScratch.
		tx1.mu.Lock()
		hs1 := tx1.ensureHotScratchLocked()
		tx1.mu.Unlock()
		if acq, err := tx1.LockKey(ctx, "accounts", keyID, RowLockModeUpdate, false, false); err != nil || !acq {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatalf("tx1 LockKey: acq=%v err=%v", acq, err)
		}
		tx1.mu.Lock()
		ks1 := tx1.rowLockKeyScratch
		tx1.mu.Unlock()
		if ks1 == nil {
			_ = tx1.Abort()
			_ = tx2.Abort()
			t.Fatal("expected tx1.rowLockKeyScratch to be allocated")
		}

		// tx2 blocks waiting on tx1's exclusive lock (triggers waitCh != nil and
		// causes tx1's releaseAll to return retained=true for key handoff).
		tx2Done := make(chan error, 1)
		go func() {
			acq, lerr := tx2.LockKey(ctx, "accounts", keyID, RowLockModeUpdate, false, false)
			if lerr != nil {
				tx2Done <- lerr
				return
			}
			if !acq {
				tx2Done <- errors.New("tx2 failed to acquire handed-off lock")
				return
			}
			tx2Done <- nil
		}()

		// Wait until tx2 is actually queued on txnRowLockTable.
		for {
			tbl.waitMu.Lock()
			n := len(tbl.waiting)
			tbl.waitMu.Unlock()
			if n > 0 {
				break
			}
		}

		if err := tx1.Abort(); err != nil {
			<-tx2Done
			_ = tx2.Abort()
			t.Fatalf("tx1 Abort: %v", err)
		}
		// Wait for tx2 to receive the handoff lock.
		if err := <-tx2Done; err != nil {
			_ = tx2.Abort()
			t.Fatalf("tx2 LockKey wait: %v", err)
		}
		tx2.mu.Lock()
		hs2 := tx2.hotScratch
		if hs2 != nil {
			for i := range hs2.docCloneInline {
				hs2.docCloneInline[i] = 0xEE
			}
		}
		tx2.mu.Unlock()
		if hs2 == hs1 {
			reusedHotScratch = true
		}

		// Verify the key inside txnRowLockTable still matches keyID verbatim!
		lookupKey := txnKeyID{collection: "accounts", docID: string(keyID)}
		shard := &tbl.shards[txnRowLockShardIndex(lookupKey)]
		shard.mu.Lock()
		entry := shard.locks[lookupKey]
		shard.mu.Unlock()
		if entry == nil || entry.owner != tx2 {
			_ = tx2.Abort()
			t.Fatalf("handed-off row lock entry corrupted after hotScratch reuse: entry=%v", entry)
		}
		if err := tx2.Abort(); err != nil {
			t.Fatalf("tx2 Abort: %v", err)
		}
		if got := tbl.totalLocks(); got != 0 {
			t.Fatalf("leaked row locks after contended handoff: %d", got)
		}
	}
	if !reusedHotScratch {
		t.Fatalf("contended tx1 did NOT return txnHotScratch to pool across 16 attempts (newCalls=%d)", hotPoolNewCalls.Load())
	}

	// Part 2: Verify stageReadCommittedRebase + acquireRebaseLocksForCommitLocked
	// copies docCloneInline-backed keys into rowLockKeyScratch before entering
	// txnRowLockTable so contended rebase commit never aliases docCloneInline.
	rebaseID := []byte("rebase-inline-key")
	if _, err := col.Insert(rebaseID, w13_3_makeDoc("rebase-inline-key", 1)); err != nil {
		t.Fatalf("seed rebaseID: %v", err)
	}
	txR1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("begin txR1: %v", err)
	}
	if _, _, err := txR1.stageReadCommittedRebase("accounts", rebaseID, func(cur []byte) ([]byte, bool, error) {
		return w13_3_makeDoc("rebase-inline-key", 2), true, nil
	}, true); err != nil {
		_ = txR1.Abort()
		t.Fatalf("stageReadCommittedRebase: %v", err)
	}
	txR1.mu.Lock()
	if err := txR1.acquireRebaseLocksForCommitLocked(ctx); err != nil {
		txR1.mu.Unlock()
		_ = txR1.Abort()
		t.Fatalf("acquireRebaseLocksForCommitLocked: %v", err)
	}
	hsR1 := txR1.hotScratch
	txR1.mu.Unlock()
	if hsR1 == nil {
		_ = txR1.Abort()
		t.Fatal("expected txR1.hotScratch to be non-nil after stageReadCommittedRebase")
	}

	// Hold a competing waiter via txR2 so txR1's releaseAll reports retained=true.
	txR2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = txR1.Abort()
		t.Fatalf("begin txR2: %v", err)
	}
	txR2Done := make(chan error, 1)
	go func() {
		acq, lerr := txR2.LockKey(ctx, "accounts", rebaseID, RowLockModeUpdate, false, false)
		if lerr != nil {
			txR2Done <- lerr
			return
		}
		if !acq {
			txR2Done <- errors.New("txR2 failed to acquire handed-off rebase lock")
			return
		}
		txR2Done <- nil
	}()
	for {
		tbl.waitMu.Lock()
		n := len(tbl.waiting)
		tbl.waitMu.Unlock()
		if n > 0 {
			break
		}
	}
	if err := txR1.Abort(); err != nil {
		_ = txR2.Abort()
		t.Fatalf("txR1 Abort: %v", err)
	}
	// Overwrite hsR1 in pool to catch any aliasing into txnRowLockTable.
	if raw := txnHotScratchPool.Get(); raw != nil {
		hs := raw.(*txnHotScratch)
		for i := range hs.docCloneInline {
			hs.docCloneInline[i] = 0xAA
		}
		txnHotScratchPool.Put(hs)
	}
	if err := <-txR2Done; err != nil {
		_ = txR2.Abort()
		t.Fatalf("txR2 wait: %v", err)
	}
	rKey := txnKeyID{collection: "accounts", docID: string(rebaseID)}
	rShard := &tbl.shards[txnRowLockShardIndex(rKey)]
	rShard.mu.Lock()
	rEntry := rShard.locks[rKey]
	rShard.mu.Unlock()
	if rEntry == nil || rEntry.owner != txR2 {
		_ = txR2.Abort()
		t.Fatalf("rebase lock entry corrupted after docCloneInline overwrite: %v", rEntry)
	}
	if err := txR2.Abort(); err != nil {
		t.Fatalf("txR2 Abort: %v", err)
	}

	// Part 3: Uncontended LockKey returns txnRowLockKeyScratch to pool.
	// Retry up to 16 attempts because Go's -race runtime drops ~25% of sync.Pool items.
	// Pre-drain the pool without copying sync.Pool.
	reusedKS := false
	for attempt := 0; attempt < 16 && !reusedKS; attempt++ {
		txU, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("begin txU: %v", err)
		}
		sentinelKS := new(txnRowLockKeyScratch)
		txnRowLockKeyScratchPool.Put(sentinelKS)
		if acq, err := txU.LockKey(ctx, "accounts", []byte("uncontended-k"), RowLockModeUpdate, false, false); err != nil || !acq {
			_ = txU.Abort()
			t.Fatalf("txU LockKey: acq=%v err=%v", acq, err)
		}
		if err := txU.Abort(); err != nil {
			t.Fatalf("txU Abort: %v", err)
		}
		if got := txnRowLockKeyScratchPool.Get(); got == sentinelKS {
			reusedKS = true
		}
	}
	if !reusedKS {
		t.Fatal("uncontended txU did not return txnRowLockKeyScratch to pool across 16 attempts")
	}
}

func TestW15_2_TemplateValueViewWithTempLeaseParity(t *testing.T) {
	dir := t.TempDir()
	owner, m, c, _ := nativeTemplateV1Fixture(t, dir)

	// Insert a second template with distinct fields so sequential reads force
	// base leaf / scratch lookups across distinct records.
	var enc TemplateV1Encoder
	encoded2, err := enc.EncodeDocument([]string{"alpha", "beta", "gamma", "delta"}, []any{"one", "two", int64(99), true})
	if err != nil {
		t.Fatalf("EncodeDocument 2: %v", err)
	}
	if _, err := c.InsertBatchWithTemplateV1Encoder([][]byte{[]byte("doc2")}, [][]byte{encoded2}, &enc); err != nil {
		t.Fatalf("InsertBatch doc2: %v", err)
	}

	verifyRead := func(label string, read *NativeJSONRead) {
		t.Helper()
		read.mu.Lock()
		defer read.mu.Unlock()

		var leaseView, leaseCopy nativeResizableTempLease
		if err := leaseView.acquire(read.capture.NativeAllocator()); err != nil {
			t.Fatalf("%s acquire leaseView: %v", label, err)
		}
		defer leaseView.close()
		if err := leaseCopy.acquire(read.capture.NativeAllocator()); err != nil {
			t.Fatalf("%s acquire leaseCopy: %v", label, err)
		}
		defer leaseCopy.close()

		// Verify exact byte parity and lease.admit charge parity between
		// templateValueViewWithTempLease and templateValueWithTempLease.
		k1 := templateV1RecordKey(1)
		vView, ptr1, err := read.templateValueViewWithTempLease(k1, &leaseView)
		if ptr1 != nil {
			defer ptr1.Close()
		}
		if err != nil {
			t.Fatalf("%s templateValueViewWithTempLease(1): %v", label, err)
		}
		vCopy, ptr2, err := read.templateValueWithTempLease(k1, &leaseCopy)
		if ptr2 != nil {
			defer ptr2.Close()
		}
		if err != nil {
			t.Fatalf("%s templateValueWithTempLease(1): %v", label, err)
		}
		if !bytes.Equal(vView, vCopy) {
			t.Fatalf("%s template bytes mismatch: view=%x copy=%x", label, vView, vCopy)
		}
		if leaseView.charge != leaseCopy.charge {
			t.Fatalf("%s lease charge mismatch: view=%d copy=%d", label, leaseView.charge, leaseCopy.charge)
		}

		// Verify all 4 zero-clone callers sequentially across templates 1 and 2.
		tpl1, err := read.readTemplateV1WithTempLeaseLocked(1, &leaseView)
		if err != nil {
			t.Fatalf("%s readTemplateV1WithTempLeaseLocked(1): %v", label, err)
		}
		tpl2, err := read.readTemplateV1WithTempLeaseLocked(2, &leaseView)
		if err != nil {
			t.Fatalf("%s readTemplateV1WithTempLeaseLocked(2): %v", label, err)
		}
		byHash1, err := read.readTemplateV1ByHashWithTempLeaseLocked(tpl1.hash, &leaseView)
		if err != nil || byHash1.id != tpl1.id || byHash1.hash != tpl1.hash {
			t.Fatalf("%s readTemplateV1ByHashWithTempLeaseLocked(1): %v", label, err)
		}
		byHash2, err := read.readTemplateV1ByHashWithTempLeaseLocked(tpl2.hash, &leaseView)
		if err != nil || byHash2.id != tpl2.id || byHash2.hash != tpl2.hash {
			t.Fatalf("%s readTemplateV1ByHashWithTempLeaseLocked(2): %v", label, err)
		}
		nextID, err := read.readNextTemplateV1IDWithTempLeaseLocked(&leaseView)
		if err != nil || nextID < 3 {
			t.Fatalf("%s readNextTemplateV1IDWithTempLeaseLocked: nextID=%d err=%v", label, nextID, err)
		}

		// Verify nativeTemplateResolver.readKey path (caller :249).
		res := nativeTemplateResolver{probe: read, tempLease: &leaseView}
		rawKey1, pKey1, err := res.readKey(k1)
		if pKey1 != nil {
			defer pKey1.Close()
		}
		if err != nil || !bytes.Equal(rawKey1, vCopy) {
			t.Fatalf("%s resolver.readKey(1): err=%v match=%v", label, err, bytes.Equal(rawKey1, vCopy))
		}
		// Ensure tpl1's owned fields were not corrupted by subsequent reads using r.scratch.leaf.
		if len(tpl1.fields) != 3 || tpl1.fields[0] != "count" || tpl1.fields[1] != "kind" || tpl1.fields[2] != "tenant" {
			t.Fatalf("%s tpl1 fields corrupted after sequential reads: %v", label, tpl1.fields)
		}
		if len(tpl2.fields) != 4 || tpl2.fields[0] != "alpha" || tpl2.fields[3] != "gamma" {
			t.Fatalf("%s tpl2 fields corrupted: %v", label, tpl2.fields)
		}
	}

	// Pass 1: Memtable inline path.
	readMem, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		t.Fatal(err)
	}
	verifyRead("memtable", readMem)
	_ = readMem.Close()

	// Checkpoint so templates move to persisted base B-tree leaf pages
	// (CollectionManager.FlushAll is a no-op when m.nativeJSON != nil).
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	readBase, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		t.Fatal(err)
	}
	// Assert the lookup genuinely misses memoryEntry and hits persisted baseEntry / r.scratch.leaf.
	readBase.mu.Lock()
	tplDom, ok := readBase.collection.domains.Get("templates")
	if !ok || tplDom == nil || tplDom.baseRoot == 0 {
		readBase.mu.Unlock()
		_ = readBase.Close()
		t.Fatalf("expected persisted templates domain with baseRoot!=0 after Checkpoint (ok=%v)", ok)
	}
	tdBase := nativeDomainRead{domain: tplDom, hasBase: true}
	if _, resolved, memErr := tdBase.memoryEntry(templateV1RecordKey(1)); memErr != nil || resolved {
		readBase.mu.Unlock()
		_ = readBase.Close()
		t.Fatalf("expected template key 1 to resolve from persisted base page after Checkpoint (resolved=%v err=%v)", resolved, memErr)
	}
	readBase.mu.Unlock()
	verifyRead("base", readBase)
	_ = readBase.Close()
}

type w15PtrOnlyAllocator struct {
	backenddb.NativeSemanticAllocator
}

func TestW15_2_NativeMutationCustodyPoolSafety(t *testing.T) {
	dir := t.TempDir()
	owner, m, _, _ := nativeTemplateV1Fixture(t, dir)
	// Checkpoint fixture writes first so background cleanup doesn't race with budget delta checks.
	if err := owner.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	probe, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close()
	alloc := probe.capture.NativeAllocator()
	budget, hasBudget := alloc.(nativeHNSWAdmissionBudget)

	prevGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(prevGC)

	runCycle := func(a backenddb.NativeSemanticAllocator, label string) *nativeMutationCustody {
		t.Helper()
		var before memtable.COWStats
		if hasBudget {
			before = budget.Stats()
		}
		w, err := newNativeMutationCustody(0, 1, a)
		if err != nil {
			t.Fatalf("%s newNativeMutationCustody: %v", label, err)
		}
		rec := w.ReleaseNativeCustody()
		comp, err := rec.Finish()
		if err != nil {
			t.Fatalf("%s Finish: %v", label, err)
		}
		if comp.Refund == nil {
			t.Fatalf("%s expected non-nil Refund", label)
		}
		comp.Complete()
		if hasBudget {
			after := budget.Stats()
			// Only fail on leaked bytes/leases; background cleanup from earlier
			// fixture writes may concurrently decrease ExternalBytes/ExternalLeases.
			if after.ExternalBytes > before.ExternalBytes || after.ExternalLeases > before.ExternalLeases {
				t.Fatalf("%s COW budget leaked: before=%+v after=%+v", label, before, after)
			}
		}
		return w
	}

	// Test both useVal=true (AcquireExternalValue) and useVal=false (AdmitNativeBytes).
	w1 := runCycle(alloc, "useVal=true(1)")
	w2 := runCycle(alloc, "useVal=true(2)")
	if w1 != w2 {
		t.Logf("note: pool returned distinct pointers (%p vs %p)", w1, w2)
	}
	// Verify zero dangling state on pooled custody object.
	if got := nativeMutationCustodyPool.Get().(*nativeMutationCustody); got != nil {
		if got.released.Load() || got.cleanup.Work != nil || got.refund != nil ||
			got.refundStorage.custodyPool != nil || got.refundStorage.lease != nil ||
			got.domains != nil || got.collections != nil {
			t.Fatalf("pooled nativeMutationCustody has leftover state: %+v", got)
		}
		nativeMutationCustodyPool.Put(got)
	}
	_ = runCycle(w15PtrOnlyAllocator{NativeSemanticAllocator: alloc}, "useVal=false(1)")
	_ = runCycle(w15PtrOnlyAllocator{NativeSemanticAllocator: alloc}, "useVal=false(2)")

	// Verify assigned failure path NEVER returns w to pool.
	// Drain and check without copying or replacing nativeMutationCustodyPool.
	wFail, err := newNativeMutationCustody(0, 1, alloc)
	if err != nil {
		t.Fatalf("newNativeMutationCustody fail case: %v", err)
	}
	wFail.RetainAssignedNativeFailure(backenddb.NativeFinalizedPublication{}, errors.New("injected assigned failure"))
	recFail := wFail.ReleaseNativeCustody()
	compFail, err := recFail.Finish()
	if err == nil {
		t.Fatal("expected error from assignedFailure Finish")
	}
	if compFail.Refund != nil {
		t.Fatal("failed Finish must not return Refund")
	}
	// Drain items from nativeMutationCustodyPool to verify wFail was never returned.
	var clean []*nativeMutationCustody
	for i := 0; i < 64; i++ {
		got := nativeMutationCustodyPool.Get().(*nativeMutationCustody)
		if got == wFail {
			t.Fatal("failed nativeMutationCustody was unexpectedly pooled")
		}
		if got.released.Load() {
			t.Fatal("unexpected unreleased/dirty custody in pool")
		}
		clean = append(clean, got)
	}
	for _, c := range clean {
		nativeMutationCustodyPool.Put(c)
	}

	// Concurrent stress test under -race.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 64; i++ {
				var a backenddb.NativeSemanticAllocator = alloc
				if (id+i)%2 == 1 {
					a = w15PtrOnlyAllocator{NativeSemanticAllocator: alloc}
				}
				w, err := newNativeMutationCustody(0, 1, a)
				if err != nil {
					t.Errorf("goroutine %d iter %d: %v", id, i, err)
					return
				}
				rec := w.ReleaseNativeCustody()
				comp, err := rec.Finish()
				if err != nil {
					t.Errorf("goroutine %d iter %d finish: %v", id, i, err)
					return
				}
				comp.Complete()
			}
		}(g)
	}
	wg.Wait()
}

func BenchmarkW15_ContendedRowLockScratchChurn(b *testing.B) {
	ctx := context.Background()
	mgr, cols := w13_3_openNativeManager(b, DocumentFormatJSON, "accounts")
	col := cols[0]
	doc := bytes.Repeat([]byte("x"), 512)
	id := []byte("bench-hot-key")
	if _, err := col.Insert(id, w13_3_makeDoc("bench-hot-key", 1)); err != nil {
		b.Fatalf("seed Insert: %v", err)
	}

	// Warm pools.
	txnHotScratchPool.Put(new(txnHotScratch))
	txnRowLockKeyScratchPool.Put(new(txnRowLockKeyScratch))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			b.Fatal(err)
		}
		// Touch hotScratch (docCloneInline) just like a real read-modify-write txn.
		tx1.mu.Lock()
		_ = tx1.cloneDocBytesLocked(doc)
		tx1.mu.Unlock()
		if _, err := tx1.LockKey(ctx, "accounts", id, RowLockModeUpdate, false, false); err != nil {
			_ = tx1.Abort()
			b.Fatal(err)
		}
		// Simulate retained handoff flag on close (same path as contended SELECT ... FOR UPDATE).
		tx1.mu.Lock()
		tx1.rowLockKeyRetained = true
		tx1.mu.Unlock()
		if err := tx1.Abort(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkW15_TemplateValueViewWithTempLease_BaseInline(b *testing.B) {
	owner, m, _, _ := nativeTemplateV1Fixture(b, b.TempDir())
	if err := owner.Checkpoint(); err != nil {
		b.Fatalf("Checkpoint: %v", err)
	}
	read, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		b.Fatal(err)
	}
	defer read.Close()

	key := templateV1RecordKey(1)
	var lease nativeResizableTempLease
	read.mu.Lock()
	tplDom, ok := read.collection.domains.Get("templates")
	if !ok || tplDom == nil || tplDom.baseRoot == 0 {
		read.mu.Unlock()
		b.Fatalf("expected persisted templates domain with baseRoot!=0 after Checkpoint (ok=%v)", ok)
	}
	tdBase := nativeDomainRead{domain: tplDom, hasBase: true}
	if _, resolved, memErr := tdBase.memoryEntry(key); memErr != nil || resolved {
		read.mu.Unlock()
		b.Fatalf("expected template key 1 to resolve from persisted base page (resolved=%v err=%v)", resolved, memErr)
	}
	if err := lease.acquire(read.capture.NativeAllocator()); err != nil {
		read.mu.Unlock()
		b.Fatal(err)
	}
	defer func() {
		lease.close()
		read.mu.Unlock()
	}()

	b.Run("view", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			lease.charge = 0
			raw, ptrLease, err := read.templateValueViewWithTempLease(key, &lease)
			if ptrLease != nil {
				ptrLease.Close()
			}
			if err != nil {
				b.Fatal(err)
			}
			benchTemplateBytes = raw
		}
	})
	b.Run("clone", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			lease.charge = 0
			raw, ptrLease, err := read.templateValueWithTempLease(key, &lease)
			if ptrLease != nil {
				ptrLease.Close()
			}
			if err != nil {
				b.Fatal(err)
			}
			benchTemplateBytes = raw
		}
	})
}

func BenchmarkW15_NativeMutationCustodyLifecycle(b *testing.B) {
	_, m, _, _ := nativeTemplateV1Fixture(b, b.TempDir())
	probe, err := m.nativeJSON.Capture("docs_tpl")
	if err != nil {
		b.Fatal(err)
	}
	defer probe.Close()
	alloc := probe.capture.NativeAllocator()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w, err := newNativeMutationCustody(0, 1, alloc)
		if err != nil {
			b.Fatal(err)
		}
		rec := w.ReleaseNativeCustody()
		comp, err := rec.Finish()
		if err != nil {
			b.Fatal(err)
		}
		comp.Complete()
	}
}
