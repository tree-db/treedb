package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"unsafe"
)

func w19MakeBatchFixtures(n, payloadBytes int, tag string) ([][]byte, [][]byte) {
	ids := make([][]byte, n)
	docs := make([][]byte, n)
	pad := strings.Repeat("p", payloadBytes)
	for i := 0; i < n; i++ {
		ids[i] = []byte(fmt.Sprintf("%s_k%06d", tag, i))
		docs[i] = []byte(fmt.Sprintf(`{"_id":"%s_k%06d","i":%d,"tag":"%s","payload":"%s"}`, tag, i, i, tag, pad))
	}
	return ids, docs
}

func w19SnapshotBatchChunkPoolFree() [][]byte {
	globalTxnBatchDocChunkPool.mu.Lock()
	defer globalTxnBatchDocChunkPool.mu.Unlock()
	out := make([][]byte, len(globalTxnBatchDocChunkPool.free))
	copy(out, globalTxnBatchDocChunkPool.free)
	return out
}

func w19ChunkPtr(b []byte) uintptr {
	if len(b) == 0 {
		return 0
	}
	return uintptr(unsafe.Pointer(&b[0]))
}

func w19IsolateBatchChunkPool(t *testing.T) {
	t.Helper()
	globalTxnBatchDocChunkPool.mu.Lock()
	savedFree := globalTxnBatchDocChunkPool.free
	globalTxnBatchDocChunkPool.free = nil
	globalTxnBatchDocChunkPool.mu.Unlock()
	t.Cleanup(func() {
		globalTxnBatchDocChunkPool.mu.Lock()
		globalTxnBatchDocChunkPool.free = savedFree
		globalTxnBatchDocChunkPool.mu.Unlock()
	})
}

func TestW19_TransactionSizeAndPoolConstants(t *testing.T) {
	txSize := unsafe.Sizeof(Transaction{})
	t.Logf("unsafe.Sizeof(Transaction{}) = %d bytes", txSize)
	if txSize > 296 {
		t.Fatalf("unsafe.Sizeof(Transaction{}) = %d, want <= 296", txSize)
	}
	if txnInsertBatchDocChunkBytes != 64<<10 {
		t.Fatalf("txnInsertBatchDocChunkBytes = %d, want %d", txnInsertBatchDocChunkBytes, 64<<10)
	}
	if txnInsertBatchDocSlabMaxDocSize != 32<<10 {
		t.Fatalf("txnInsertBatchDocSlabMaxDocSize = %d, want %d", txnInsertBatchDocSlabMaxDocSize, 32<<10)
	}
	if txnBatchDocChunkPoolMaxBytes != 16<<20 {
		t.Fatalf("txnBatchDocChunkPoolMaxBytes = %d, want %d", txnBatchDocChunkPoolMaxBytes, 16<<20)
	}
	if txnBatchDocChunkPoolMaxChunks != 256 {
		t.Fatalf("txnBatchDocChunkPoolMaxChunks = %d, want 256", txnBatchDocChunkPoolMaxChunks)
	}
	if txnBatchDocChunkMaxPerTx != 256 {
		t.Fatalf("txnBatchDocChunkMaxPerTx = %d, want 256", txnBatchDocChunkMaxPerTx)
	}
}

func TestW19_TxnBatchDocChunkPool_ReuseAcrossTxsAndGC(t *testing.T) {
	w19IsolateBatchChunkPool(t)
	ctx := context.Background()

	t.Run("InsertBatch", func(t *testing.T) {
		globalTxnBatchDocChunkPool.mu.Lock()
		globalTxnBatchDocChunkPool.free = nil
		globalTxnBatchDocChunkPool.mu.Unlock()

		mgr, _ := w13_3_openNativeManager(t, DocumentFormatJSON, "w19_ins")
		const n = 1024
		ids1, docs1 := w19MakeBatchFixtures(n, 96, "ins1")
		ids2, docs2 := w19MakeBatchFixtures(n, 96, "ins2")

		// Tx 1 warms the pool.
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		if err := tx1.InsertBatch("w19_ins", ids1, docs1); err != nil {
			_ = tx1.Abort()
			t.Fatalf("tx1 InsertBatch: %v", err)
		}

		tx1.mu.Lock()
		if tx1.hotScratch == nil || len(tx1.hotScratch.batchDocChunks) < 2 {
			got := 0
			if tx1.hotScratch != nil {
				got = len(tx1.hotScratch.batchDocChunks)
			}
			tx1.mu.Unlock()
			_ = tx1.Abort()
			t.Fatalf("expected >= 2 pooled batchDocChunks for n=%d, got %d", n, got)
		}
		wantChunks := len(tx1.hotScratch.batchDocChunks)
		warmPtrs := make(map[uintptr]struct{}, wantChunks)
		for i, ch := range tx1.hotScratch.batchDocChunks {
			if len(ch) != txnInsertBatchDocChunkBytes || cap(ch) != txnInsertBatchDocChunkBytes {
				tx1.mu.Unlock()
				_ = tx1.Abort()
				t.Fatalf("tx1 chunk[%d] len=%d cap=%d, want %d", i, len(ch), cap(ch), txnInsertBatchDocChunkBytes)
			}
			warmPtrs[w19ChunkPtr(ch)] = struct{}{}
		}
		st1 := tx1.collectionState("w19_ins")
		for i := 0; i < n; i++ {
			w, ok := st1.staged.getWriteBytes(ids1[i])
			if !ok {
				tx1.mu.Unlock()
				_ = tx1.Abort()
				t.Fatalf("tx1 missing write %d", i)
			}
			if cap(w.docID) != len(w.docID) {
				tx1.mu.Unlock()
				_ = tx1.Abort()
				t.Fatalf("tx1 docID[%d] not cap-clamped: len=%d cap=%d", i, len(w.docID), cap(w.docID))
			}
			if cap(w.document) != len(w.document) {
				tx1.mu.Unlock()
				_ = tx1.Abort()
				t.Fatalf("tx1 doc[%d] not cap-clamped: len=%d cap=%d", i, len(w.document), cap(w.document))
			}
		}
		tx1.mu.Unlock()

		if err := tx1.Abort(); err != nil {
			t.Fatalf("tx1 Abort: %v", err)
		}
		freeAfterAbort := w19SnapshotBatchChunkPoolFree()
		if len(freeAfterAbort) != wantChunks {
			t.Fatalf("free pool len=%d after tx1 Abort, want %d", len(freeAfterAbort), wantChunks)
		}

		// Force GC twice; strong freelist must retain exact chunk pointers.
		runtime.GC()
		runtime.GC()
		freeAfterGC := w19SnapshotBatchChunkPoolFree()
		if len(freeAfterGC) != wantChunks {
			t.Fatalf("free pool len=%d after GC, want %d", len(freeAfterGC), wantChunks)
		}
		for _, ch := range freeAfterGC {
			if _, ok := warmPtrs[w19ChunkPtr(ch)]; !ok {
				t.Fatalf("chunk pointer changed across GC")
			}
		}

		// Tx 2 must reuse the exact same pooled chunks with zero cross-tx bleed.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx2: %v", err)
		}
		if err := tx2.InsertBatch("w19_ins", ids2, docs2); err != nil {
			_ = tx2.Abort()
			t.Fatalf("tx2 InsertBatch: %v", err)
		}
		tx2.mu.Lock()
		if tx2.hotScratch == nil || len(tx2.hotScratch.batchDocChunks) != wantChunks {
			got := 0
			if tx2.hotScratch != nil {
				got = len(tx2.hotScratch.batchDocChunks)
			}
			tx2.mu.Unlock()
			_ = tx2.Abort()
			t.Fatalf("tx2 chunk count=%d, want %d", got, wantChunks)
		}
		for i, ch := range tx2.hotScratch.batchDocChunks {
			if _, ok := warmPtrs[w19ChunkPtr(ch)]; !ok {
				tx2.mu.Unlock()
				_ = tx2.Abort()
				t.Fatalf("tx2 chunk[%d] was freshly allocated instead of reused", i)
			}
		}
		tx2.mu.Unlock()

		// Cross-tx bleed check + RYOW read check (Transaction.Get returns (nil, nil) when absent).
		if got, err := tx2.Get("w19_ins", ids1[0]); err != nil || got != nil {
			_ = tx2.Abort()
			t.Fatalf("tx2 unexpectedly saw tx1 key %q: got=%q err=%v", ids1[0], got, err)
		}
		for i := 0; i < n; i++ {
			got, err := tx2.Get("w19_ins", ids2[i])
			if err != nil || !bytes.Equal(got, docs2[i]) {
				_ = tx2.Abort()
				t.Fatalf("tx2 Get(%d): err=%v match=%v", i, err, bytes.Equal(got, docs2[i]))
			}
		}
		if err := tx2.Commit(ctx); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}
		if got := len(w19SnapshotBatchChunkPoolFree()); got != wantChunks {
			t.Fatalf("free pool len=%d after tx2 Commit, want %d", got, wantChunks)
		}
	})

	t.Run("ReplaceBatch", func(t *testing.T) {
		globalTxnBatchDocChunkPool.mu.Lock()
		globalTxnBatchDocChunkPool.free = nil
		globalTxnBatchDocChunkPool.mu.Unlock()

		mgr, _ := w13_3_openNativeManager(t, DocumentFormatJSON, "w19_rep")
		const n = 1024
		ids, seedDocs := w19MakeBatchFixtures(n, 96, "rep")
		_, repDocs1 := w19MakeBatchFixtures(n, 96, "rep_v1")
		_, repDocs2 := w19MakeBatchFixtures(n, 96, "rep_v2")

		seedTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction seed: %v", err)
		}
		if err := seedTx.InsertBatch("w19_rep", ids, seedDocs); err != nil {
			_ = seedTx.Abort()
			t.Fatalf("seed InsertBatch: %v", err)
		}
		if err := seedTx.Commit(ctx); err != nil {
			t.Fatalf("seed Commit: %v", err)
		}

		// Reset pool after seed so we observe ReplaceBatch's exact chunk count
		// (baselineChunk + idChunk + docChunk).
		globalTxnBatchDocChunkPool.mu.Lock()
		globalTxnBatchDocChunkPool.free = nil
		globalTxnBatchDocChunkPool.mu.Unlock()

		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		replaced, err := tx1.ReplaceBatch("w19_rep", ids, repDocs1)
		if err != nil || replaced != n {
			_ = tx1.Abort()
			t.Fatalf("tx1 ReplaceBatch: replaced=%d err=%v", replaced, err)
		}
		tx1.mu.Lock()
		wantChunks := len(tx1.hotScratch.batchDocChunks)
		if wantChunks < 3 {
			tx1.mu.Unlock()
			_ = tx1.Abort()
			t.Fatalf("expected >= 3 pooled chunks (baseline+id+doc) for ReplaceBatch n=%d, got %d", n, wantChunks)
		}
		warmPtrs := make(map[uintptr]struct{}, wantChunks)
		for i, ch := range tx1.hotScratch.batchDocChunks {
			if len(ch) != txnInsertBatchDocChunkBytes || cap(ch) != txnInsertBatchDocChunkBytes {
				tx1.mu.Unlock()
				_ = tx1.Abort()
				t.Fatalf("tx1 ReplaceBatch chunk[%d] len=%d cap=%d, want %d", i, len(ch), cap(ch), txnInsertBatchDocChunkBytes)
			}
			warmPtrs[w19ChunkPtr(ch)] = struct{}{}
		}
		st1 := tx1.collectionState("w19_rep")
		for i := 0; i < n; i++ {
			k := string(ids[i])
			w, _ := st1.staged.getWriteString(k)
			if cap(w.docID) != len(w.docID) || cap(w.document) != len(w.document) {
				tx1.mu.Unlock()
				_ = tx1.Abort()
				t.Fatalf("tx1 ReplaceBatch write[%d] not cap-clamped", i)
			}
			b, _ := st1.staged.getBaselineString(k)
			if !b.existed || cap(b.doc) != len(b.doc) || !bytes.Equal(b.doc, seedDocs[i]) {
				tx1.mu.Unlock()
				_ = tx1.Abort()
				t.Fatalf("tx1 ReplaceBatch baseline[%d] invalid: existed=%v len=%d cap=%d", i, b.existed, len(b.doc), cap(b.doc))
			}
		}
		tx1.mu.Unlock()

		if err := tx1.Abort(); err != nil {
			t.Fatalf("tx1 Abort: %v", err)
		}
		runtime.GC()
		runtime.GC()
		if got := len(w19SnapshotBatchChunkPoolFree()); got != wantChunks {
			t.Fatalf("free pool len=%d after ReplaceBatch Abort+GC, want %d", got, wantChunks)
		}

		// Second ReplaceBatch must reuse the exact same pooled chunks.
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx2: %v", err)
		}
		replaced, err = tx2.ReplaceBatch("w19_rep", ids, repDocs2)
		if err != nil || replaced != n {
			_ = tx2.Abort()
			t.Fatalf("tx2 ReplaceBatch: replaced=%d err=%v", replaced, err)
		}
		tx2.mu.Lock()
		if len(tx2.hotScratch.batchDocChunks) != wantChunks {
			got := len(tx2.hotScratch.batchDocChunks)
			tx2.mu.Unlock()
			_ = tx2.Abort()
			t.Fatalf("tx2 ReplaceBatch chunk count=%d, want %d", got, wantChunks)
		}
		for i, ch := range tx2.hotScratch.batchDocChunks {
			if _, ok := warmPtrs[w19ChunkPtr(ch)]; !ok {
				tx2.mu.Unlock()
				_ = tx2.Abort()
				t.Fatalf("tx2 ReplaceBatch chunk[%d] was freshly allocated instead of reused", i)
			}
		}
		tx2.mu.Unlock()

		if err := tx2.Commit(ctx); err != nil {
			t.Fatalf("tx2 Commit: %v", err)
		}
		col, err := mgr.OpenCollection("w19_rep")
		if err != nil {
			t.Fatalf("OpenCollection: %v", err)
		}
		for i := 0; i < n; i++ {
			got, err := col.Get(ids[i])
			if err != nil || !bytes.Equal(got, repDocs2[i]) {
				t.Fatalf("post-commit col.Get(%d) mismatch: err=%v", i, err)
			}
		}
	})

	t.Run("SingleRowAndOversizedBypassChunkPool", func(t *testing.T) {
		globalTxnBatchDocChunkPool.mu.Lock()
		globalTxnBatchDocChunkPool.free = nil
		globalTxnBatchDocChunkPool.mu.Unlock()

		mgr, _ := w13_3_openNativeManager(t, DocumentFormatJSON, "w19_bypass")

		// len(ids) == 1 must stay on cloneDocBytesLocked (0 pooled chunks).
		tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx1: %v", err)
		}
		if err := tx1.InsertBatch("w19_bypass", [][]byte{[]byte("solo")}, [][]byte{[]byte(`{"_id":"solo","v":1}`)}); err != nil {
			_ = tx1.Abort()
			t.Fatalf("InsertBatch solo: %v", err)
		}
		tx1.mu.Lock()
		if tx1.hotScratch != nil && len(tx1.hotScratch.batchDocChunks) != 0 {
			got := len(tx1.hotScratch.batchDocChunks)
			tx1.mu.Unlock()
			_ = tx1.Abort()
			t.Fatalf("len(ids)==1 InsertBatch allocated %d pooled chunks, want 0", got)
		}
		tx1.mu.Unlock()
		if err := tx1.Commit(ctx); err != nil {
			t.Fatalf("tx1 Commit: %v", err)
		}

		// len(ids) == 1 ReplaceBatch must also use cloneDocBytesLocked (0 pooled chunks).
		tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx2: %v", err)
		}
		if n, err := tx2.ReplaceBatch("w19_bypass", [][]byte{[]byte("solo")}, [][]byte{[]byte(`{"_id":"solo","v":2}`)}); err != nil || n != 1 {
			_ = tx2.Abort()
			t.Fatalf("ReplaceBatch solo: n=%d err=%v", n, err)
		}
		tx2.mu.Lock()
		if tx2.hotScratch != nil && len(tx2.hotScratch.batchDocChunks) != 0 {
			got := len(tx2.hotScratch.batchDocChunks)
			tx2.mu.Unlock()
			_ = tx2.Abort()
			t.Fatalf("len(ids)==1 ReplaceBatch allocated %d pooled chunks, want 0", got)
		}
		tx2.mu.Unlock()
		if err := tx2.Abort(); err != nil {
			t.Fatalf("tx2 Abort: %v", err)
		}

		// > 32 KiB docs must be copied independently and not draw from docChunk.
		bigPayload := strings.Repeat("B", txnInsertBatchDocSlabMaxDocSize+1024)
		bigDoc1 := []byte(fmt.Sprintf(`{"_id":"big1","p":"%s"}`, bigPayload))
		bigDoc2 := []byte(fmt.Sprintf(`{"_id":"big2","p":"%s"}`, bigPayload))
		tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction tx3: %v", err)
		}
		if err := tx3.InsertBatch("w19_bypass", [][]byte{[]byte("big1"), []byte("big2")}, [][]byte{bigDoc1, bigDoc2}); err != nil {
			_ = tx3.Abort()
			t.Fatalf("InsertBatch big: %v", err)
		}
		tx3.mu.Lock()
		// Only 1 chunk for the two small IDs; 0 chunks for the > 32 KiB docs.
		if got := len(tx3.hotScratch.batchDocChunks); got != 1 {
			tx3.mu.Unlock()
			_ = tx3.Abort()
			t.Fatalf("oversized docs InsertBatch allocated %d pooled chunks, want 1 (idChunk only)", got)
		}
		tx3.mu.Unlock()
		if err := tx3.Abort(); err != nil {
			t.Fatalf("tx3 Abort: %v", err)
		}
	})
}

func TestW19_TxnBatchDocChunkPool_CapAndOverflow(t *testing.T) {
	var p txnBatchDocChunkPool

	const extra = 64
	total := txnBatchDocChunkPoolMaxChunks + extra
	chunks := make([][]byte, 0, total+2)
	// Include wrong-sized chunks that putAll must ignore.
	chunks = append(chunks, make([]byte, 1024))
	chunks = append(chunks, make([]byte, txnInsertBatchDocChunkBytes*2))
	for i := 0; i < total; i++ {
		chunks = append(chunks, make([]byte, txnInsertBatchDocChunkBytes))
	}

	p.putAll(chunks)

	p.mu.Lock()
	freeLen := len(p.free)
	p.mu.Unlock()
	if freeLen != txnBatchDocChunkPoolMaxChunks {
		t.Fatalf("strong freelist len=%d, want cap %d", freeLen, txnBatchDocChunkPoolMaxChunks)
	}

	// Drain the strong freelist and verify subsequent gets succeed via overflow
	// sync.Pool or fresh allocation with exact 64 KiB len & cap.
	got := make([][]byte, 0, total)
	for i := 0; i < total; i++ {
		ch := p.get()
		if len(ch) != txnInsertBatchDocChunkBytes || cap(ch) != txnInsertBatchDocChunkBytes {
			t.Fatalf("get()[%d] len=%d cap=%d, want %d", i, len(ch), cap(ch), txnInsertBatchDocChunkBytes)
		}
		got = append(got, ch)
	}
	p.mu.Lock()
	if len(p.free) != 0 {
		p.mu.Unlock()
		t.Fatalf("expected empty strong freelist after draining, got %d", len(p.free))
	}
	p.mu.Unlock()

	// Re-putting must again clamp at txnBatchDocChunkPoolMaxChunks.
	p.putAll(got)
	p.mu.Lock()
	freeLen = len(p.free)
	p.mu.Unlock()
	if freeLen != txnBatchDocChunkPoolMaxChunks {
		t.Fatalf("strong freelist len=%d after second putAll, want %d", freeLen, txnBatchDocChunkPoolMaxChunks)
	}
}

func TestW19_TxnBatchDocChunkPool_RowLockKeyRetainedDropsToGC(t *testing.T) {
	w19IsolateBatchChunkPool(t)
	ctx := context.Background()

	mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "w19_rl")
	col := cols[0]
	lockKey := []byte("contended_key_00")
	if _, err := col.Insert(lockKey, w13_3_makeDoc("contended_key_00", 1)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}

	tbl := getRowLockTable(mgr)

	// Start tx1, stage a multi-row InsertBatch so tx1.hotScratch.batchDocChunks
	// holds pooled 64 KiB chunks, then acquire a contended row lock so tx1 sets
	// tx1.rowLockKeyRetained = true on Abort.
	tx1, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx1: %v", err)
	}
	ids, docs := w19MakeBatchFixtures(32, 64, "rl_batch")
	if err := tx1.InsertBatch("w19_rl", ids, docs); err != nil {
		_ = tx1.Abort()
		t.Fatalf("tx1 InsertBatch: %v", err)
	}
	tx1.mu.Lock()
	numChunks := len(tx1.hotScratch.batchDocChunks)
	tx1.mu.Unlock()
	if numChunks < 1 {
		_ = tx1.Abort()
		t.Fatalf("expected >= 1 pooled batchDocChunks in tx1, got %d", numChunks)
	}

	if acq, err := tx1.LockKey(ctx, "w19_rl", lockKey, RowLockModeUpdate, false, false); err != nil || !acq {
		_ = tx1.Abort()
		t.Fatalf("tx1 LockKey: acq=%v err=%v", acq, err)
	}

	tx2, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		_ = tx1.Abort()
		t.Fatalf("BeginTransaction tx2: %v", err)
	}
	tx2Done := make(chan error, 1)
	go func() {
		acq, lerr := tx2.LockKey(ctx, "w19_rl", lockKey, RowLockModeUpdate, false, false)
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

	// Wait until tx2 is queued on the row lock table.
	for {
		tbl.waitMu.Lock()
		n := len(tbl.waiting)
		tbl.waitMu.Unlock()
		if n > 0 {
			break
		}
		runtime.Gosched()
	}

	// Ensure pool is empty before tx1.Abort().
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

	// W20-1 invariant: every tryAcquireCore caller interns row-lock keys via
	// internRowLockKeyLocked or internRowLockKeyIfInDocCloneInlineLocked (which
	// copies out of batchDocChunks into rowLockKeyScratch), so txnRowLockTable
	// never aliases batchDocChunks. Therefore tx1's batchDocChunks MUST be
	// safely recycled even when tx1.rowLockKeyRetained was true.
	recycled := w19SnapshotBatchChunkPoolFree()
	if got := len(recycled); got != numChunks {
		_ = tx2.Abort()
		t.Fatalf("batchDocChunks were not recycled when rowLockKeyRetained=true: free len=%d, want %d", got, numChunks)
	}

	// Poison every byte of every recycled chunk and verify the handed-off lock
	// entry in txnRowLockTable remains completely intact (proving zero aliasing).
	for _, ch := range recycled {
		for i := range ch {
			ch[i] = 0xFE
		}
	}

	// Verify handed-off lock entry in txnRowLockTable is intact.
	lookupKey := txnKeyID{collection: "w19_rl", docID: string(lockKey)}
	shard := &tbl.shards[txnRowLockShardIndex(lookupKey)]
	shard.mu.Lock()
	entry := shard.locks[lookupKey]
	var storedKey txnKeyID
	for k, v := range shard.locks {
		if v == entry {
			storedKey = k
			break
		}
	}
	shard.mu.Unlock()
	if entry == nil || entry.owner != tx2 || storedKey != lookupKey {
		_ = tx2.Abort()
		t.Fatalf("handed-off row lock entry corrupted after chunk poison: entry=%v storedKey=%+v wantKey=%+v", entry, storedKey, lookupKey)
	}
	if err := tx2.Abort(); err != nil {
		t.Fatalf("tx2 Abort: %v", err)
	}
	if got := tbl.totalLocks(); got != 0 {
		t.Fatalf("leaked row locks: %d", got)
	}

	// Contrast: uncontended tx3 with InsertBatch reuses the recycled chunks and
	// returns the same count on Abort.
	tx3, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction tx3: %v", err)
	}
	if err := tx3.InsertBatch("w19_rl", ids, docs); err != nil {
		_ = tx3.Abort()
		t.Fatalf("tx3 InsertBatch: %v", err)
	}
	if err := tx3.Abort(); err != nil {
		t.Fatalf("tx3 Abort: %v", err)
	}
	if got := len(w19SnapshotBatchChunkPoolFree()); got != numChunks {
		t.Fatalf("uncontended tx3 did not recycle batchDocChunks: free len=%d, want %d", got, numChunks)
	}
}

func TestW19_TxnBatchDocChunkPool_TailReuseAcrossStatementsAndPerTxCap(t *testing.T) {
	w19IsolateBatchChunkPool(t)
	ctx := context.Background()

	t.Run("RepeatedSmallReplaceBatchReusesActiveTailChunk", func(t *testing.T) {
		mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "w19_tail")
		col := cols[0]
		ids := [][]byte{[]byte("k0"), []byte("k1")}
		for i, id := range ids {
			if _, err := col.Insert(id, []byte(fmt.Sprintf(`{"_id":"k%d","v":0}`, i))); err != nil {
				t.Fatalf("seed Insert %d: %v", i, err)
			}
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		const stmts = 500
		var lastDocs [2][]byte
		for s := 1; s <= stmts; s++ {
			lastDocs[0] = []byte(fmt.Sprintf(`{"_id":"k0","v":%d}`, s))
			lastDocs[1] = []byte(fmt.Sprintf(`{"_id":"k1","v":%d}`, s))
			if n, err := tx.ReplaceBatch("w19_tail", ids, lastDocs[:]); err != nil || n != 2 {
				_ = tx.Abort()
				t.Fatalf("stmt %d ReplaceBatch: n=%d err=%v", s, n, err)
			}
		}
		tx.mu.Lock()
		gotChunks := len(tx.hotScratch.batchDocChunks)
		tx.mu.Unlock()
		// 500 statements * ~40 B/stmt (~20 KiB total) must reuse the active
		// 64 KiB tail chunk instead of allocating 500+ chunks.
		if gotChunks < 1 || gotChunks > 4 {
			_ = tx.Abort()
			t.Fatalf("expected active tail chunk reuse across %d small ReplaceBatch calls (1..4 chunks), got %d chunks", stmts, gotChunks)
		}
		for i, id := range ids {
			got, err := tx.Get("w19_tail", id)
			if err != nil || !bytes.Equal(got, lastDocs[i]) {
				_ = tx.Abort()
				t.Fatalf("tx.Get(%q) = (%q, %v), want %q", id, got, err, lastDocs[i])
			}
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		for i, id := range ids {
			got, err := col.Get(id)
			if err != nil || !bytes.Equal(got, lastDocs[i]) {
				t.Fatalf("col.Get(%q) = (%q, %v), want %q", id, got, err, lastDocs[i])
			}
		}
	})

	t.Run("PerTxPooledChunkHardCap256", func(t *testing.T) {
		globalTxnBatchDocChunkPool.mu.Lock()
		globalTxnBatchDocChunkPool.free = nil
		globalTxnBatchDocChunkPool.mu.Unlock()

		mgr, cols := w13_3_openNativeManager(t, DocumentFormatJSON, "w19_cap")
		col := cols[0]
		ids := [][]byte{[]byte("c0"), []byte("c1")}
		pad := strings.Repeat("a", 30<<10)
		for i, id := range ids {
			if _, err := col.Insert(id, []byte(fmt.Sprintf(`{"_id":"c%d","v":0,"p":"%s"}`, i, pad))); err != nil {
				t.Fatalf("seed Insert %d: %v", i, err)
			}
		}

		tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
		if err != nil {
			t.Fatalf("BeginTransaction: %v", err)
		}
		// Each ReplaceBatch writes 2 * ~30 KiB (~60 KiB) <= 32 KiB per doc, so
		// > 256 iterations exceeds the 16 MiB (256-chunk) per-tx tracked cap.
		const stmts = txnBatchDocChunkMaxPerTx + 32
		var lastDocs [2][]byte
		for s := 1; s <= stmts; s++ {
			lastDocs[0] = []byte(fmt.Sprintf(`{"_id":"c0","v":%d,"p":"%s"}`, s, pad))
			lastDocs[1] = []byte(fmt.Sprintf(`{"_id":"c1","v":%d,"p":"%s"}`, s, pad))
			if n, err := tx.ReplaceBatch("w19_cap", ids, lastDocs[:]); err != nil || n != 2 {
				_ = tx.Abort()
				t.Fatalf("stmt %d ReplaceBatch: n=%d err=%v", s, n, err)
			}
		}
		tx.mu.Lock()
		trackedChunks := len(tx.hotScratch.batchDocChunks)
		tx.mu.Unlock()
		if trackedChunks != txnBatchDocChunkMaxPerTx {
			_ = tx.Abort()
			t.Fatalf("tracked batchDocChunks = %d, want hard cap %d", trackedChunks, txnBatchDocChunkMaxPerTx)
		}
		for i, id := range ids {
			got, err := tx.Get("w19_cap", id)
			if err != nil || !bytes.Equal(got, lastDocs[i]) {
				_ = tx.Abort()
				t.Fatalf("post-cap tx.Get(%q) mismatch: err=%v len=%d wantLen=%d", id, err, len(got), len(lastDocs[i]))
			}
		}
		if err := tx.Abort(); err != nil {
			t.Fatalf("Abort: %v", err)
		}
		if got := len(w19SnapshotBatchChunkPoolFree()); got != txnBatchDocChunkMaxPerTx {
			t.Fatalf("free pool len=%d after capped tx Abort, want %d", got, txnBatchDocChunkMaxPerTx)
		}
	})
}

func TestW19_TxnBatchDocChunkPool_SavepointRollbackCommitRYOWIsolation(t *testing.T) {
	ctx := context.Background()
	mgr, _ := w13_3_openNativeManager(t, DocumentFormatJSON, "w19_sp")

	ids1, docs1 := w19MakeBatchFixtures(64, 128, "sp_base")
	ids2, docs2 := w19MakeBatchFixtures(64, 128, "sp_after")
	_, repDocs1 := w19MakeBatchFixtures(64, 128, "sp_rep_rb")
	_, repDocsFinal := w19MakeBatchFixtures(64, 128, "sp_rep_ok")

	tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
	if err != nil {
		t.Fatalf("BeginTransaction: %v", err)
	}
	if err := tx.InsertBatch("w19_sp", ids1, docs1); err != nil {
		_ = tx.Abort()
		t.Fatalf("InsertBatch ids1: %v", err)
	}
	if err := tx.Savepoint("sp1"); err != nil {
		_ = tx.Abort()
		t.Fatalf("Savepoint: %v", err)
	}
	if n, err := tx.ReplaceBatch("w19_sp", ids1, repDocs1); err != nil || n != len(ids1) {
		_ = tx.Abort()
		t.Fatalf("ReplaceBatch after sp1: n=%d err=%v", n, err)
	}
	if err := tx.InsertBatch("w19_sp", ids2, docs2); err != nil {
		_ = tx.Abort()
		t.Fatalf("InsertBatch ids2: %v", err)
	}

	// Verify RYOW Get returns copies isolated from chunk backing memory.
	gotRYOW, err := tx.Get("w19_sp", ids1[0])
	if err != nil || !bytes.Equal(gotRYOW, repDocs1[0]) {
		_ = tx.Abort()
		t.Fatalf("RYOW Get before rollback: err=%v", err)
	}
	for i := range gotRYOW {
		gotRYOW[i] = 'X'
	}
	gotRYOW2, err := tx.Get("w19_sp", ids1[0])
	if err != nil || !bytes.Equal(gotRYOW2, repDocs1[0]) {
		_ = tx.Abort()
		t.Fatalf("mutating Get result corrupted staged chunk: got=%q want=%q", gotRYOW2, repDocs1[0])
	}

	// Rollback to sp1: ids1 must revert to docs1, ids2 must disappear.
	if err := tx.RollbackToSavepoint("sp1"); err != nil {
		_ = tx.Abort()
		t.Fatalf("RollbackToSavepoint: %v", err)
	}
	for i := range ids1 {
		got, err := tx.Get("w19_sp", ids1[i])
		if err != nil || !bytes.Equal(got, docs1[i]) {
			_ = tx.Abort()
			t.Fatalf("post-rollback ids1[%d] mismatch: err=%v", i, err)
		}
	}
	for i := range ids2 {
		if got, err := tx.Get("w19_sp", ids2[i]); err != nil || got != nil {
			_ = tx.Abort()
			t.Fatalf("post-rollback ids2[%d] still visible: got=%q err=%v", i, got, err)
		}
	}

	// Stage a final ReplaceBatch and Commit.
	if n, err := tx.ReplaceBatch("w19_sp", ids1, repDocsFinal); err != nil || n != len(ids1) {
		_ = tx.Abort()
		t.Fatalf("final ReplaceBatch: n=%d err=%v", n, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	col, err := mgr.OpenCollection("w19_sp")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	for i := range ids1 {
		got, err := col.Get(ids1[i])
		if err != nil || !bytes.Equal(got, repDocsFinal[i]) {
			t.Fatalf("committed ids1[%d] mismatch: err=%v", i, err)
		}
	}
}

func TestW19_TxnBatchDocChunkPool_ConcurrentRace(t *testing.T) {
	ctx := context.Background()
	mgr, _ := w13_3_openNativeManager(t, DocumentFormatJSON, "w19_race")

	const workers = 8
	const rounds = 16
	const batchN = 64

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				tag := fmt.Sprintf("w%d_r%d", workerID, r)
				ids, docs := w19MakeBatchFixtures(batchN, 96, tag)
				_, repDocs := w19MakeBatchFixtures(batchN, 96, tag+"_rep")

				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					errCh <- fmt.Errorf("worker %d round %d begin: %w", workerID, r, err)
					return
				}
				if err := tx.InsertBatch("w19_race", ids, docs); err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d round %d insert: %w", workerID, r, err)
					return
				}
				if err := tx.Savepoint("sp"); err != nil {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d round %d savepoint: %w", workerID, r, err)
					return
				}
				if n, err := tx.ReplaceBatch("w19_race", ids, repDocs); err != nil || n != batchN {
					_ = tx.Abort()
					errCh <- fmt.Errorf("worker %d round %d replace: n=%d err=%w", workerID, r, n, err)
					return
				}
				if r%2 == 0 {
					if err := tx.RollbackToSavepoint("sp"); err != nil {
						_ = tx.Abort()
						errCh <- fmt.Errorf("worker %d round %d rollback sp: %w", workerID, r, err)
						return
					}
					if err := tx.Abort(); err != nil {
						errCh <- fmt.Errorf("worker %d round %d abort: %w", workerID, r, err)
						return
					}
				} else {
					if err := tx.Commit(ctx); err != nil {
						errCh <- fmt.Errorf("worker %d round %d commit: %w", workerID, r, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkW19_TransactionInsertBatch(b *testing.B) {
	for _, n := range []int{1024, 4096} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			mgr, _ := w13_3_openNativeManager(b, DocumentFormatJSON, "bench_ins")
			ids, docs := w19MakeBatchFixtures(n, 96, "bins")

			// Warm pool once outside timed loop.
			warmTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction warm: %v", err)
			}
			if err := warmTx.InsertBatch("bench_ins", ids, docs); err != nil {
				_ = warmTx.Abort()
				b.Fatalf("warm InsertBatch: %v", err)
			}
			_ = warmTx.Abort()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					b.Fatalf("BeginTransaction: %v", err)
				}
				if err := tx.InsertBatch("bench_ins", ids, docs); err != nil {
					_ = tx.Abort()
					b.Fatalf("InsertBatch: %v", err)
				}
				if err := tx.Abort(); err != nil {
					b.Fatalf("Abort: %v", err)
				}
			}
		})
	}
}

func BenchmarkW19_TransactionReplaceBatch(b *testing.B) {
	ctx := context.Background()
	for _, n := range []int{1024, 4096} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			mgr, _ := w13_3_openNativeManager(b, DocumentFormatJSON, "bench_rep")
			ids, seedDocs := w19MakeBatchFixtures(n, 96, "brep")
			_, repDocs := w19MakeBatchFixtures(n, 96, "brep_v2")

			seedTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction seed: %v", err)
			}
			if err := seedTx.InsertBatch("bench_rep", ids, seedDocs); err != nil {
				_ = seedTx.Abort()
				b.Fatalf("seed InsertBatch: %v", err)
			}
			if err := seedTx.Commit(ctx); err != nil {
				b.Fatalf("seed Commit: %v", err)
			}

			// Warm pool once outside timed loop.
			warmTx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
			if err != nil {
				b.Fatalf("BeginTransaction warm: %v", err)
			}
			if _, err := warmTx.ReplaceBatch("bench_rep", ids, repDocs); err != nil {
				_ = warmTx.Abort()
				b.Fatalf("warm ReplaceBatch: %v", err)
			}
			_ = warmTx.Abort()

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				tx, err := mgr.BeginTransaction(TransactionOptions{Isolation: IsolationReadCommitted})
				if err != nil {
					b.Fatalf("BeginTransaction: %v", err)
				}
				if _, err := tx.ReplaceBatch("bench_rep", ids, repDocs); err != nil {
					_ = tx.Abort()
					b.Fatalf("ReplaceBatch: %v", err)
				}
				if err := tx.Abort(); err != nil {
					b.Fatalf("Abort: %v", err)
				}
			}
		})
	}
}
